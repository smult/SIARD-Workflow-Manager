"""
BlobConvertOperation  —  SIARD BLOB/NBLOB/NCLOB-konvertering
=======================================================================

Arkitektur for ytelse:
1. ZIP ekstraheres til tmpdir med extractall()
2. Alle filer detekteres parallelt              (CPU-bundet, ingen I/O)
3. LibreOffice kjøres i BATCH-modus per worker  (én LO-oppstart per worker,
   konverterer N filer — eliminerer startup-overhead som er ~3s/fil)
4. Ny SIARD pakkes fra filsystem               (streaming, ikke writestr loop)
5. tableX.xml patches                           (inline NBLOB/NCLOB + rename_map)

Pause/stopp: threading.Event via ctx.metadata["stop_event"/"pause_event"]
(trådsikre, ingen dict-race-condition)

Fremdrift via ctx.metadata["progress_cb"]:
    progress("init",       total=N)
    progress("phase",      phase=N, total_phases=M, label=str)
    progress("phase_done")
    progress("file_start", idx=i, filename=str, detected_ext=str, mime=str)
    progress("file_done",  idx=i, filename=str, detected_ext=str,
                           result_ext=str, ok=bool, msg=str, stats=dict)
    progress("error",      file=str, error=str)
    progress("finish",     stats=dict)
    progress("aborted",    stats=dict)
"""

from __future__ import annotations
from siard_workflow.core.fmt import num as _fnum

import concurrent.futures
import struct
import csv
import datetime
import glob
import hashlib
import base64
import bisect
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import zipfile
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path, PurePosixPath

from siard_workflow.core.atomic_write import AtomicFile, replace_file, write_bytes_atomic
from siard_workflow.core.base_operation import BaseOperation, OperationResult
from siard_workflow.core.context import WorkflowContext
from siard_workflow.core import external_lob, xml_stream
from siard_workflow.core.lob_column_types import reconcile_lob_column_types
from siard_workflow.core.blob_progress import (BlobProgress, PersistentRegistry,
                                              progress_path)
from siard_workflow.core.blob_csv_logger import (
    BlobCsvLogger, ConversionErrorLogger, SiegfriedIdLogger,
)
from siard_workflow.core.siard_format import (
    detect_siard_version, siard_version_transform,
    get_target_siard_version, is_siard_xml,
    detect_folder_siard_version, rewrite_siardversion_path,
    sanitize_metadata_schema_names,
    restore_xml_header, find_root_tag_start,
)

# ── Fildeteksjon ──────────────────────────────────────────────────────────────
# Deteksjonsmotor er pluggbar via siard_workflow.core.file_identifier.
# Konstanter og hjelpefunksjoner re-eksporteres fra magic_bytes-modulen for
# bakoverkompatibilitet (brukt andre steder i koden, f.eks. _ole2_tail_is_word).

from siard_workflow.core.file_identifier import get_identifier
from siard_workflow.core.identifiers.magic_bytes import (
    _MAGIC, _OLE2_SUBTYPES, _OOXML_SIGS, _WORD_TAIL_SIGS,
    _detect, _detect_ole2_type, _ole2_tail_is_word,
)

# ── Formatkategorier basert på riksarkivarens forskrift §5-17 ─────────────────

# Konverteres til PDF/A via LibreOffice
def _get_lo_convertible() -> set:
    """Les konverterbare filformater fra config.json. Faller tilbake til innebygd liste."""
    _DEFAULT = {
        "doc", "docx", "dot", "dotx",
        "odt", "ott", "odg",
        "rtf",
        "wpd", "wp", "wp5", "wp6", "wps",
        "wri", "lwp", "sxw", "sdw",
    }
    try:
        import sys as _sys
        from pathlib import Path as _Path
        _root = _Path(__file__).parent.parent.parent
        if str(_root) not in _sys.path:
            _sys.path.insert(0, str(_root))
        from settings import get_config
        lst = get_config("lo_convertible")
        if lst and isinstance(lst, list):
            return {str(e).lower().strip() for e in lst if e}
    except Exception:
        pass
    return _DEFAULT


_LO_CONVERTIBLE = _get_lo_convertible()

# Beholdes som-er (kun rename) — godkjente arkivformater etter §5-17
def _get_rename_only() -> set:
    """Les behold-formater fra config.json. Faller tilbake til innebygd liste."""
    _DEFAULT = {
        "csv",
        "tiff", "tif", "jpg", "jpeg", "png", "gif", "bmp",
        "ppt", "pptx", "pot", "potx", "odp",
        "xls", "xlsx", "xlt", "xltx", "ods",
        "mp3", "wav", "flac", "ogg",
        "mpg", "mpeg", "mp4", "m4v", "avi",
        "sosi", "gml", "ifc", "warc",
        "zip", "tar", "gz", "bz2",
        "msg", "eml",
        "jp2", "jpe", "webp", "svg",
        "exe", "7z", "rar",
    }
    try:
        import sys as _sys
        from pathlib import Path as _Path
        _root = _Path(__file__).parent.parent.parent
        if str(_root) not in _sys.path:
            _sys.path.insert(0, str(_root))
        from settings import get_config
        lst = get_config("rename_only")
        if lst and isinstance(lst, list):
            return {str(e).lower().strip() for e in lst if e}
    except Exception:
        pass
    return _DEFAULT


_RENAME_ONLY_EXTS = _get_rename_only()


def _get_lo_upgrade() -> dict:
    """
    Les oppgraderingstabell fra config.json.
    Returnerer {gammelt_ext: nytt_ext}, f.eks. {"xls": "xlsx", "ppt": "pptx"}.
    """
    _DEFAULT = {
        "xls": "xlsx", "xlt": "xlsx",
        "ppt": "pptx", "pot": "pptx",
    }
    try:
        import sys as _sys
        from pathlib import Path as _Path
        _root = _Path(__file__).parent.parent.parent
        if str(_root) not in _sys.path:
            _sys.path.insert(0, str(_root))
        from settings import get_config
        mapping = get_config("lo_upgrade")
        if mapping and isinstance(mapping, dict):
            return {str(k).lower(): str(v).lower() for k, v in mapping.items()}
    except Exception:
        pass
    return _DEFAULT


_LO_UPGRADE: dict[str, str] = _get_lo_upgrade()

_PDFA_VERSIONS: dict[str, tuple[str, str]] = {
    # label: (SelectPdfVersion, UseTaggedPDF)
    # LibreOffice: 0 = vanlig PDF 1.7, 1 = PDF/A-1b, 2 = PDF/A-2b, 3 = PDF/A-3b,
    # 4 = PDF/A-4. Verifisert med LibreOffice 26.2.6 (2026-10-05): tidligere
    # verdier 6/7/9 ga VANLIG PDF uten PDF/A-identifikasjon. LibreOffice lager
    # bare nivå B — «1a» og «2u» blir derfor PDF/A-1b/-2b (se _PDFA_PRODUCED).
    "PDF/A-1a (ISO 19005-1, level A)": ("1", "true"),
    "PDF/A-1b (ISO 19005-1, level B)": ("1", "false"),
    "PDF/A-2b (ISO 19005-2, level B)": ("2", "false"),
    "PDF/A-2u (ISO 19005-2, level U)": ("2", "false"),
    "PDF/A-3b (ISO 19005-3, level B)": ("3", "false"),
}
# Valg der LibreOffice lager et annet nivå enn navnet sier
_PDFA_PRODUCED: dict[str, str] = {
    "PDF/A-1a (ISO 19005-1, level A)": "PDF/A-1b",
    "PDF/A-2u (ISO 19005-2, level U)": "PDF/A-2b",
}
_PDFA_DEFAULT = "PDF/A-2u (ISO 19005-2, level U)"


def _build_pdfa_filter(version_label: str) -> str:
    """Bygg LibreOffice --convert-to filter-streng for valgt PDF/A-versjon."""
    ver, tagged = _PDFA_VERSIONS.get(version_label, _PDFA_VERSIONS[_PDFA_DEFAULT])
    return (
        f'pdf:writer_pdf_Export:{{"SelectPdfVersion":{{"type":"long","value":"{ver}"}},'
        f'"UseTaggedPDF":{{"type":"boolean","value":"{tagged}"}}}}'
    )

_NS_RE = re.compile(r"\{([^}]+)\}")

_INLINE_TAGS = {
    "nblob", "nclob", "blob", "clob",
    "blobvalue", "clobvalue", "nblobvalue", "nclobvalue",
    "ncharacterlargeobject", "characterlargeobject", "binarylargeobject",
}

_CHECKSUM_TAGS = {
    "md5", "sha1", "sha256", "sha-1", "sha-256", "sha512",
    "digest", "checksum", "hash", "messagedigest",
}


# ── Hjelpefunksjoner ──────────────────────────────────────────────────────────
# Magic-byte-deteksjon (_detect, _detect_ole2_type, _ole2_tail_is_word) er
# flyttet til siard_workflow.core.identifiers.magic_bytes og importeres øverst.


def _wpt_to_rtf(wpt_bytes: bytes) -> bytes:
    """
    Konverter WPTools native format (WPT/XML) til RTF via tekstuttrekk.

    WPT er et proprietært XML-format fra WPCubed. Formatet er ikke offentlig
    dokumentert, men er XML-basert med tekst i element-innhold og attributter.
    Denne funksjonen gjør et best-effort tekstuttrekk og pakker det i gyldig RTF.

    Strukturen vi utnytter:
      - Tekst i <P>-elementer (avsnitt)
      - Tabellceller i <C>-elementer
      - Overskrifter identifisert via style-attributter (f.eks. H1, H2)
      - Inline-tekst i <T>-elementer med attributter for fett/kursiv

    Returnerer RTF-bytes, eller tomt bytes ved parsefeil.
    """
    try:
        raw = wpt_bytes
        # Fjern BOM og WPTools-prosesseringsinstruksjon som ikke er gyldig XML
        # <!WPTools_Format V=N/> er ikke gyldig XML — fjern den
        text = raw.decode("utf-8", errors="replace")
        # Fjern <!WPTools_Format ...?> eller <!WPTools_Format .../>
        text = re.sub(r"<\!WPTools_Format[^>]*/?>", "", text, count=1)
        # Fjern andre ikke-XML-konstruksjoner (processing instructions med !)
        text = re.sub(r"<![A-Z][^>]*>", "", text)
        # Pakk i rot-element hvis mangler
        stripped = text.strip()
        if not stripped.startswith("<"):
            return b""
        if not stripped.startswith("<?xml") and not re.match(r"<[A-Za-z]", stripped):
            return b""
        # Prøv å parse som XML
        try:
            root = ET.fromstring(stripped)
        except ET.ParseError:
            # Forsøk med wrapper-rot
            try:
                root = ET.fromstring(f"<ROOT>{stripped}</ROOT>")
            except ET.ParseError:
                # Siste utvei: ren tekstuttrekk via regex
                return _wpt_raw_text_to_rtf(wpt_bytes)

        paragraphs = _wpt_extract_paragraphs(root)
        return _paragraphs_to_rtf(paragraphs)

    except Exception:
        return _wpt_raw_text_to_rtf(wpt_bytes)


def _wpt_extract_paragraphs(root: ET.Element) -> list[tuple[str, str]]:
    """
    Trekk ut avsnitt fra WPT XML-tre.
    Returnerer liste av (tekst, stil) der stil er "h1","h2","h3","normal","table".
    """
    paragraphs: list[tuple[str, str]] = []

    def _text_of(el: ET.Element) -> str:
        """Rekursivt saml all tekst fra et element."""
        parts = []
        if el.text:
            parts.append(el.text.strip())
        for child in el:
            parts.append(_text_of(child))
            if child.tail:
                parts.append(child.tail.strip())
        return " ".join(p for p in parts if p)

    def _style_of(el: ET.Element) -> str:
        """Gjett stiltype fra attributter."""
        for attr in ("Style", "style", "ParaStyle", "parastyle", "Class", "class"):
            val = el.get(attr, "").lower()
            if "h1" in val or "heading1" in val or "tittel" in val:
                return "h1"
            if "h2" in val or "heading2" in val:
                return "h2"
            if "h3" in val or "heading3" in val:
                return "h3"
        return "normal"

    def _walk(el: ET.Element, in_table: bool = False):
        tag = el.tag.split("}")[-1].upper() if "}" in el.tag else el.tag.upper()

        # Tabellrad/-celle
        if tag in ("TR", "ROW"):
            cells = []
            for child in el:
                ct = child.tag.split("}")[-1].upper() if "}" in child.tag else child.tag.upper()
                if ct in ("TD", "TH", "C", "CELL"):
                    cells.append(_text_of(child))
            if cells:
                paragraphs.append(("  |  ".join(cells), "table"))
            return

        # Avsnitt
        if tag in ("P", "PARA", "PARAGRAPH"):
            txt = _text_of(el)
            if txt:
                paragraphs.append((txt, _style_of(el)))
            return

        # Overskrifter
        if tag in ("H1", "H2", "H3", "H4"):
            txt = _text_of(el)
            if txt:
                paragraphs.append((txt, tag.lower()))
            return

        # Gå ned
        for child in el:
            _walk(child, in_table)

    _walk(root)

    # Fallback: om vi ikke fant noe, gjør flat teksthøsting
    if not paragraphs:
        all_text = " ".join(
            t.strip() for t in root.itertext() if t.strip()
        )
        if all_text:
            # Del opp på punktum+mellomrom som pseudo-avsnitt
            for sentence in re.split(r"(?<=[.!?])\s{2,}", all_text):
                s = sentence.strip()
                if s:
                    paragraphs.append((s, "normal"))

    return paragraphs


def _paragraphs_to_rtf(paragraphs: list[tuple[str, str]]) -> bytes:
    """Pakk avsnittsliste inn i gyldig RTF med enkel formatering."""

    def _rtf_escape(s: str) -> str:
        s = s.replace("\\", "\\\\").replace("{", "\\{").replace("}", "\\}")
        out = []
        for ch in s:
            cp = ord(ch)
            if cp < 128:
                out.append(ch)
            else:
                out.append(f"\\u{cp}?")
        return "".join(out)

    lines = [
        r"{\rtf1\ansi\deff0",
        r"{\fonttbl{\f0\froman\fcharset0 Times New Roman;}{\f1\fswiss Arial;}}",
        r"{\colortbl;\red0\green0\blue0;}",
        r"\paperw11906\paperh16838\margl1800\margr1800\margt1400\margb1400",
    ]

    for txt, stil in paragraphs:
        escaped = _rtf_escape(txt)
        if stil == "h1":
            lines.append(
                r"{\pard\sb240\sa120\b\f1\fs28 " + escaped + r"\par}")
        elif stil == "h2":
            lines.append(
                r"{\pard\sb200\sa80\b\f1\fs24 " + escaped + r"\par}")
        elif stil == "h3":
            lines.append(
                r"{\pard\sb160\sa60\b\f1\fs22 " + escaped + r"\par}")
        elif stil == "table":
            lines.append(
                r"{\pard\sb60\sa60\f0\fs20\li360 " + escaped + r"\par}")
        else:
            lines.append(
                r"{\pard\sb120\sa60\f0\fs22 " + escaped + r"\par}")

    lines.append("}")
    return "\n".join(lines).encode("ascii", errors="replace")


def _wpt_raw_text_to_rtf(wpt_bytes: bytes) -> bytes:
    """
    Siste-utvei: trekk ut synlig tekst fra WPT via regex (uten XML-parsing).
    Fjerner alle tagger og returnerer ren tekst pakket i RTF.
    """
    try:
        text = wpt_bytes.decode("utf-8", errors="replace")
        # Fjern alle XML-tagger
        text = re.sub(r"<[^>]+>", " ", text)
        # Komprimer whitespace
        text = re.sub(r"\s+", " ", text).strip()
        if not text:
            return b""
        paragraphs = []
        for chunk in re.split(r"(?<=[.!?])\s{2,}|\n{2,}", text):
            c = chunk.strip()
            if c:
                paragraphs.append((c, "normal"))
        return _paragraphs_to_rtf(paragraphs)
    except Exception:
        return b""


# Linjer LibreOffice skriver til stderr uten at de er feilen: den innebygde
# Python-tolken finner ikke bibliotekene sine, og Java mangler.
_LO_NOISE = (
    "could not find platform independent libraries",
    "could not find platform dependent libraries",
    "consider setting $pythonhome",
    "javaldx:",
    "warning: failed to read path from javaldx",
)


def _lo_err_text(raw: str) -> str:
    """LibreOffice-utskrift → én linje uten kjent støy («Error: source file …»)."""
    lines = [ln.strip() for ln in (raw or "").splitlines()]
    kept = [ln for ln in lines
            if ln and not any(n in ln.lower() for n in _LO_NOISE)]
    return re.sub(r"\s+", " ", " ".join(kept or [ln for ln in lines if ln])).strip()


def _err_clean(msg: str) -> str:
    """Fjern intern batch-filinformasjon og berik kjente feilmeldinger."""
    if not msg:
        return msg
    msg = _lo_err_text(msg)
    # Fjern "Filer: ..." (interne batch-filnavn)
    idx = msg.find(". Filer: ")
    cleaned = msg[:idx] if idx >= 0 else msg
    # LibreOffice kunne ikke åpne kildefilen. Mulige årsaker er mange — ikke
    # gjett på passord (LO-helsesjekken fanger en ødelagt installasjon).
    if "source file could not be loaded" in cleaned:
        cleaned = cleaned.rstrip(" .") + (
                    ". LibreOffice kunne ikke åpne filen (passordbeskyttet, "
                    "skadet eller format LibreOffice ikke støtter).")
    return cleaned


class LibreOfficeUnavailable(RuntimeError):
    """LibreOffice-installasjonen kan ikke konvertere dokumenter."""


def lo_health_check(lo_bin: str, work_dir: Path, timeout: int = 120) -> "tuple[bool, str]":
    """
    Konverter en liten tekstfil til PDF med isolert profil — to ganger, for å
    teste om gjenbruk av profil henger (se core/lo_runner.py). (True, "") når
    LibreOffice fungerer; ellers (False, feilmelding). Modus for profiler
    (gjenbruk / ny per kall) settes globalt i lo_runner.
    """
    from siard_workflow.core import lo_runner as _lr
    ok, err, _reuse = _lr.health_check(lo_bin, Path(work_dir), timeout=timeout)
    return ok, err


def _strip_rtf_ole_objects(data: bytes) -> bytes:
    """
    Fjern alle {\\object...} grupper fra RTF-binærdata.

    OLE1/OLE2-innebygde objekter (f.eks. Word.Picture.8 fra Word 97/2000) kan
    hindre LibreOffice i å laste RTF-filen. Dersom objektgruppen inneholder en
    {\\result ...} sub-gruppe (visuell fallback-rendering, typisk \\pict/EMF),
    beholdes innholdet i den. Alt annet — inkludert \\objdata-blokken — fjernes.

    Returnerer modifisert RTF, eller originaldata uendret ved feil.
    """
    BS       = 92    # backslash
    OB       = 123   # {
    CB       = 125   # }
    MARKER   = b'{\\object'
    RESULT_M = b'{\\result'
    n        = len(data)

    if MARKER not in data:
        return data

    def _group_end(buf: bytes, start: int) -> int:
        """Returner indeks etter avsluttende } for gruppen som starter på start."""
        depth = 0
        j = start
        while j < len(buf):
            c = buf[j]
            if c == BS and j + 1 < len(buf):
                j += 2
                continue
            if c == OB:
                depth += 1
            elif c == CB:
                depth -= 1
                if depth == 0:
                    return j + 1
            j += 1
        return len(buf)

    def _find_result_content(obj_block: bytes) -> bytes:
        """
        Finn {\\result ...} sub-gruppen i et object-block og returner
        innholdet (uten de ytre klammene). Returnerer b'' om ikke funnet.
        """
        pos = obj_block.find(RESULT_M)
        if pos < 0:
            return b""
        end = _group_end(obj_block, pos)
        inner = obj_block[pos + len(RESULT_M):end - 1]
        return inner.strip()

    out = bytearray()
    i   = 0
    try:
        while i < n:
            if data[i:i + len(MARKER)] == MARKER:
                end        = _group_end(data, i)
                obj_block  = data[i:end]
                result_content = _find_result_content(obj_block)
                if result_content:
                    out.extend(result_content)
                i = end
            else:
                out.append(data[i])
                i += 1
    except Exception:
        return data     # sikker fallback: returner original

    return bytes(out)


def _utf8_candidate(head: bytes) -> bool:
    """
    Billig forsjekk for _try_decode_utf8_binary på filens første 64 kB: minst
    10 ikke-ASCII-bytes i de første 512, og starten er gyldig UTF-8 (et tegn
    som kuttes av vindusgrensen godtas). Usant ⇒ hele filen kan ikke være det.
    """
    if sum(1 for b in head[:512] if b > 127) < 10:
        return False
    try:
        head.decode("utf-8")
        return True
    except UnicodeDecodeError as exc:
        return exc.reason == "unexpected end of data" and exc.start >= len(head) - 3


def _try_decode_utf8_binary(data: bytes) -> bytes | None:
    """
    Forsøk å gjenopprette binærinnhold fra UTF-8-kodet binærdata.

    Noen fagsystemer lagrer binærfiler ved å lese innholdet som Windows-1252
    og deretter skrive det som UTF-8. Resultatet er en gyldig UTF-8-fil uten
    gjenkjennbare magic-bytes i råformat — men gjenvunne bytes kan detekteres
    som kjent binærformat (OLE2, PDF, osv.).

    Kodingen er cp1252 med C1-fallback: Python-cp1252 er undefined for bytene
    0x81, 0x8D, 0x8F, 0x90, 0x9D, men Windows-1252 mapper disse til tilsvarende
    Unicode-kontrollpunkter (U+0081 osv.).  For disse brukes kodepoint-verdien
    direkte.  Tegn utenfor U+0000–U+00FF indikerer at innholdet ikke er binær.

    Returnerer gjenvunne bytes, eller None om innholdet sannsynligvis er
    ren tekst (< 10 ikke-ASCII-bytes i de første 512 bytene) eller inneholder
    tegn utenfor byte-domenet.
    """
    if sum(1 for b in data[:512] if b > 127) < 10:
        return None
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return None

    # Rask sti: cp1252 dekker all innholdet direkte (ingen C1-kontrolltegn)
    try:
        return text.encode("cp1252")
    except (UnicodeEncodeError, UnicodeDecodeError):
        pass

    # Sakte sti: Python-cp1252 mangler 0x81, 0x8D, 0x8F, 0x90, 0x9D.
    # Windows-1252 mapper disse til tilsvarende C1-kontrollpunkter (U+0081 osv.)
    # — bruk kodepoint-verdien direkte for disse.
    # Prosesser teksten i chunks mellom de problematiske tegnene for ytelse.
    _C1_UNDEFINED = frozenset("\x81\x8d\x8f\x90\x9d")
    result  = bytearray()
    start   = 0
    n       = len(text)
    while start < n:
        # Finn neste C1-kontrolltegn eller slutt
        end = start
        while end < n and text[end] not in _C1_UNDEFINED:
            end += 1
        if end > start:
            try:
                result.extend(text[start:end].encode("cp1252"))
            except (UnicodeEncodeError, UnicodeDecodeError):
                return None   # Tegn utenfor byte-domenet → ikke binær
        if end < n:
            result.append(ord(text[end]))   # C1-kontrollpunkt direkte
            end += 1
        start = end
    return bytes(result)


def _count_lines(path: Path) -> int:
    """Tell antall linjer i en fil raskt via chunk-basert newline-telling."""
    count = 0
    try:
        with open(path, "rb") as f:
            buf = memoryview(bytearray(256 * 1024))
            while True:
                n = f.readinto(buf)
                if not n:
                    break
                count += buf[:n].tobytes().count(b"\n")
    except Exception:
        pass
    return max(count, 1)


def _split_after_eol(data: bytes, pos: int) -> int:
    """Returner indeks rett etter et eventuelt linjeskift på `pos`.

    Slik at kommentaren havner på egen linje når det finnes et linjeskift,
    men aldri «sluker» data dersom linjeskift mangler (enkeltlinje-XML).
    """
    if data[pos:pos+2] == b"\r\n":
        return pos + 2
    if data[pos:pos+1] in (b"\n", b"\r"):
        return pos + 1
    return pos


def _inject_conversion_comment(data: bytes) -> bytes:
    """
    Sett inn konverteringskommentar rett ETTER XML-deklarasjonen (?>).

    Kommentaren skal ALDRI havne over <?xml ...?>-linjen. Bruker ?> som anker
    (ikke -->) for å unngå at per-fil inline-kommentarer (<!-- Filinnhold
    konvertert ... -->) i datadelen styrer plasseringen.

    Robust mot:
      • enkeltlinje-XML (ingen \\n etter ?>) — kommentaren legges rett etter ?>
      • manglende XML-deklarasjon — kommentaren legges etter første tag-slutt,
        slik at den fortsatt aldri havner over rot-elementet.
    """
    comment = _conversion_comment()
    pi_end = data.find(b"?>")
    if pi_end != -1:
        insert_at = _split_after_eol(data, pi_end + 2)  # rett etter "?>"
        return data[:insert_at] + comment + data[insert_at:]
    # Ingen XML-deklarasjon — legg etter første tag-slutt (under rot-elementet)
    gt = data.find(b">")
    if gt != -1:
        insert_at = _split_after_eol(data, gt + 1)
        return data[:insert_at] + comment + data[insert_at:]
    # Tomt/uforståelig innhold — siste utvei: aldri øverst, legg bakerst
    return data + comment


# Alias for bakoverkompatibilitet — funksjonene er nå i siard_format.py
_restore_xml_header  = restore_xml_header
_find_root_tag_start = find_root_tag_start


def _conversion_comment(version: str = "?") -> bytes:
    """Bygg konverteringskommentar som bytes."""
    import datetime, socket
    ts       = datetime.datetime.now().strftime("%d.%m.%Y %H:%M:%S")
    hostname = socket.gethostname()
    try:
        from version import VERSION
        version = VERSION
    except ImportError:
        pass
    return (f"<!--Dokumentkonvertering utfort av SIARD Manager v{version}"
            f" / {ts} / {hostname}-->\r\n").encode("utf-8")


from siard_workflow.core.lob_naming import (
    lob_file_stem as _lob_file_stem,
    dbptk_names_enabled as _dbptk_names_enabled,
)


def _get_standardize_bin_ext() -> bool:
    """Les 'standardize_bin_ext' fra config.json (default True)."""
    try:
        from settings import get_config
        val = get_config("standardize_bin_ext", True)
        return bool(val)
    except Exception:
        return True


def _append_xml_comment_to_line(line: bytes, comment: str) -> bytes:
    """Legg XML-kommentar etter node-innholdet, før linjeskift."""
    stripped = line.rstrip(b'\r\n')
    newline  = line[len(stripped):]
    return stripped + f' <!-- {comment} -->'.encode('utf-8') + newline


_REF_MARKERS = (b'file="', b"file='", b'fileName="', b"fileName='",
                b'href="',  b"href='")
_RE_CELL_TAG = re.compile(rb"<c(\d+)\b")
_RE_ATTR_LENGTH = re.compile(rb"(\slength=)([\"'])[^\"']*\2")
_RE_ATTR_DIGEST = re.compile(rb"(\sdigest=)([\"'])[^\"']*\2")


# Lange operasjoner logger fremdrift minst så ofte (sekunder), selv mellom 10 %-stegene
PROGRESS_HEARTBEAT_S = 30 * 60


def _eta_text(t_start: float, now: float, pct: float) -> str:
    """«, 2 t 10 min brukt, ca. 5 t 30 min igjen» ut fra andelen ferdig."""
    used = now - t_start
    if used < 60:
        return ""

    def _fmt(sec: float) -> str:
        h, m = divmod(int(sec) // 60, 60)
        return f"{h} t {m} min" if h else f"{m} min"
    txt = f", {_fmt(used)} brukt"
    if 0.5 <= pct < 100:
        txt += f", ca. {_fmt(used * (100 - pct) / pct)} igjen"
    return txt


def _file_size_md5(path: Path) -> "tuple[bytes, bytes]":
    """(lengde, MD5 i store bokstaver) for en fil — leses i blokker, ikke hele i RAM."""
    import hashlib as _hashlib
    h = _hashlib.md5()
    size = 0
    with open(path, "rb") as f:
        while True:
            chunk = f.read(1 << 20)
            if not chunk:
                break
            h.update(chunk)
            size += len(chunk)
    return str(size).encode(), h.hexdigest().upper().encode()


def _name_suffix(name: str) -> str:
    """Siste endelse i et filnavn — som Path(name).suffix, uten Path-objektet."""
    return os.path.splitext(name)[1]


# Filer per bunke i «Beholdes/omdøpes» (filsystemkallene gjøres parallelt)
_KEEP_BATCH = 2000


def _keep_or_rename(src: str, dst: "str | None") -> "tuple[int, int]":
    """
    Filsystemdelen for én LOB-fil som beholdes: (størrelse før, størrelse
    etter). `dst` er det nye navnet, eller None når fila ikke bytter navn —
    da er ett oppslag nok. Mangler fila, er størrelsen 0; et navnebytte som
    ikke lar seg gjøre hoppes over (fila blir stående med det gamle navnet).
    """
    return _keep_or_rename_full(src, dst)[:2]


def _keep_or_rename_full(src: str, dst: "str | None") -> "tuple[int, int, int]":
    """
    Som _keep_or_rename, og i tillegg når fila sist ble endret (mtime i
    nanosekunder, 0 når fila mangler) — fra det samme oppslaget. Et navnebytte
    endrer ikke tidspunktet. Brukes til å avgjøre om fila er urørt
    (se _UnchangedLobs).
    """
    try:
        st = os.stat(src)
        fra, mtime, found = st.st_size, st.st_mtime_ns, True
    except OSError:
        fra, mtime, found = 0, 0, False
    if dst is None:
        return fra, fra, mtime
    if found:
        try:
            os.rename(src, dst)
        except Exception:
            pass
    try:
        til = os.stat(dst).st_size
    except OSError:
        til = fra
    return fra, til, mtime


def _keep_or_rename_many(jobs) -> list:
    return [_keep_or_rename(src, dst) for src, dst in jobs]


def _keep_or_rename_many_full(jobs) -> list:
    return [_keep_or_rename_full(src, dst) for src, dst in jobs]


def _keep_jobs_depend(jobs) -> bool:
    """
    Sann når rekkefølgen i bunken betyr noe: et navnebytte har som mål et navn
    en annen fil i bunken har (eller skal bort fra), eller to filer skal til
    samme navn. Da avgjør rekkefølgen hvilket navnebytte som lykkes.
    """
    srcs = [src.lower() for src, _dst in jobs]
    src_set = set(srcs)
    seen: set = set()
    for own, (_src, dst) in zip(srcs, jobs):
        if dst is None:
            continue
        d = dst.lower()
        if (d != own and d in src_set) or d in seen:
            return True
        seen.add(d)
    return False


def _keep_or_rename_batch(jobs, pool=None, workers: int = 1,
                          full: bool = False) -> list:
    """
    _keep_or_rename for en bunke filer, svarene i samme rekkefølge som `jobs`.
    Filene behandles parallelt i `pool` — unntatt når navnebyttene i bunken
    avhenger av hverandre; da tas de én og én i rekkefølge, som før.
    Med `full` er hvert svar (størrelse før, størrelse etter, mtime).
    """
    many = _keep_or_rename_many_full if full else _keep_or_rename_many
    if pool is None or len(jobs) < 2 or _keep_jobs_depend(jobs):
        return many(jobs)
    step = max(1, -(-len(jobs) // (max(1, workers) * 2)))
    out: list = []
    for part in pool.map(many,
                         [jobs[k:k + step] for k in range(0, len(jobs), step)]):
        out.extend(part)
    return out


def _file_size(path: Path) -> bytes:
    """Lengden på en fil som i _file_size_md5 — uten å lese innholdet."""
    return str(os.stat(path).st_size).encode()


def _make_ref_lookup(ren_bytes: "dict[bytes, bytes]", ren_paths: "dict[bytes, Path]",
                     col_ren_bytes: "dict[int, dict[bytes, bytes]] | None" = None,
                     col_ren_paths: "dict[int, dict[bytes, Path]] | None" = None):
    """
    Oppslag key (file=-verdi) + kolonne → (nytt filnavn, ny sti, opprinnelig filnavn).
    Rekkefølge: eksakt nøkkel i kolonnens egne omdøpinger, eksakt nøkkel (også
    full sti) globalt, deretter filnavn-delen i kolonnens og så de globale.
    Ingen kopiering av ordbøkene per linje — O(1) per referanse.
    """
    col_ren_bytes = col_ren_bytes or {}
    col_ren_paths = col_ren_paths or {}

    def lookup(key: bytes, col: "int | None"):
        base = key.rsplit(b"/", 1)[-1]
        cb = col_ren_bytes.get(col) if col is not None else None
        if cb is not None and key in cb:
            return cb[key], col_ren_paths[col][key], base
        if key in ren_bytes:
            return ren_bytes[key], ren_paths[key], base
        if base != key:
            if cb is not None and base in cb:
                return cb[base], col_ren_paths[col][base], base
            if base in ren_bytes:
                return ren_bytes[base], ren_paths[base], base
        return None
    return lookup


def _patch_line_refs(line: bytes, lookup,
                     comments: "dict[bytes, str] | None" = None,
                     digests: "dict | None" = None,
                     unchanged: "_UnchangedLobs | None" = None
                     ) -> "tuple[bytes, int, list[str]]":
    """
    Erstatt filnavn, length og digest for hver filreferanse i en XML-linje.

    Hver referanse slås opp direkte (lookup) med kolonnen fra sitt eget
    <cN>-element — også når hele raden står på én linje. length= og digest=
    oppdateres bare i SAMME element, fra den nye filen på disk (eller fra
    `digests` {sti: (lengde, md5)} når de er beregnet på forhånd).
    En fil i `unchanged` er ikke rørt av konverteringen: da rettes bare
    filnavnet (om det er nytt), og length/digest blir stående som de er.
    Returnerer (ny_linje, antall_endringer, konverteringskommentarer).
    """
    n = 0
    notes: list = []
    for marker in _REF_MARKERS:
        pos = 0
        while True:
            idx = line.find(marker, pos)
            if idx == -1:
                break
            start = idx + len(marker)
            end = line.find(marker[-1:], start)
            if end == -1:
                break
            key = line[start:end]
            el_start = line.rfind(b"<", 0, idx)
            m = _RE_CELL_TAG.match(line, el_start) if el_start >= 0 else None
            hit = lookup(key, int(m.group(1)) if m else None)
            if hit is None:
                pos = end + 1
                continue
            new_basename, new_path, orig_base = hit
            new_name = (key.rsplit(b"/", 1)[0] + b"/" + new_basename) if b"/" in key \
                else new_basename
            untouched = unchanged is not None and new_path in unchanged
            if untouched:
                unchanged.count_kept()
                if new_name == key and not (comments and comments.get(orig_base)):
                    # Urørt fil med samme navn: referansen stemmer som den står
                    pos = end + 1
                    continue
            line = line[:start] + new_name + line[end:]
            n += 1
            pos = start + len(new_name) + 1
            el_start = max(el_start, 0)
            el_end = line.find(b">", pos - 1)
            el_end = len(line) if el_end == -1 else el_end + 1
            elem = line[el_start:el_end]
            # Den nye fila åpnes bare når elementet faktisk har noe som skal
            # oppdateres: MD5 krever at hele fila leses, lengden alene bare et
            # oppslag — og uten noen av dem trengs fila ikke i det hele tatt.
            # En urørt fil har fortsatt lengden og kontrollsummen som står der.
            want_digest = not untouched and _RE_ATTR_DIGEST.search(elem) is not None
            want_length = not untouched and _RE_ATTR_LENGTH.search(elem) is not None
            if not (want_digest or want_length):
                pos = el_end
            else:
                try:
                    sd = digests.get(new_path) if digests else None
                    if want_digest:
                        if not sd or sd[1] is None:
                            sd = _file_size_md5(new_path)
                    elif not sd:
                        sd = (_file_size(new_path), None)
                    size, digest = sd
                    elem = _RE_ATTR_LENGTH.sub(lambda a: a[1] + a[2] + size + a[2], elem)
                    if want_digest:
                        elem = _RE_ATTR_DIGEST.sub(
                            lambda a: a[1] + a[2] + digest + a[2], elem)
                    line = line[:el_start] + elem + line[el_end:]
                    pos = el_start + len(elem)
                except OSError:
                    pass   # fil ikke tilgjengelig — behold gammel verdi
            if comments:
                c = comments.get(orig_base)
                if c and c not in notes:
                    notes.append(c)
    return line, n, notes


class _NameConflict(Exception):
    """Målfila for en konvertert LOB finnes allerede og tilhører en annen LOB."""


def _target_taken(target: Path, source: Path) -> bool:
    """Sann når `target` finnes og IKKE er kildefila selv (ville overskrevet en annen LOB)."""
    try:
        return target.exists() and target.resolve() != Path(source).resolve()
    except OSError:
        return True


class _DigestCache:
    """
    Lengde og MD5 for filer som BLOB-konverteringen skrev, registrert når fila
    flyttes på plass — så oppdateringen av tableX.xml slipper å åpne og lese
    alle de nye filene på nytt (på Windows ca. 0,5 ms per fil).

    En verdi brukes bare når fila fortsatt har samme størrelse og endringstid
    (mtime) — er fila endret etterpå (f.eks. Ghostscript-etterbehandling),
    beregnes den på nytt. Kompakt: nøkkel = hash av stien, verdi = 32 byte.
    """

    def __init__(self) -> None:
        self._d: dict = {}
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0

    @staticmethod
    def _key(path) -> int:
        return hash(os.path.normcase(os.fspath(path)))

    def remember(self, path) -> None:
        """Beregn og lagre lengde/MD5 for en ferdig skrevet fil (feil ignoreres)."""
        import hashlib as _hashlib
        try:
            h = _hashlib.md5()
            size = 0
            with open(path, "rb") as f:
                st = os.fstat(f.fileno())
                while True:
                    chunk = f.read(1 << 20)
                    if not chunk:
                        break
                    h.update(chunk)
                    size += len(chunk)
            if size != st.st_size:
                return
            packed = struct.pack("<qq", st.st_size, st.st_mtime_ns) + h.digest()
        except OSError:
            return
        with self._lock:
            self._d[self._key(path)] = packed

    def get(self, path) -> "tuple[bytes, bytes] | None":
        """(lengde, MD5 i store bokstaver) som i _file_size_md5, eller None."""
        packed = self._d.get(self._key(path))
        if packed is None:
            self.misses += 1
            return None
        size, mtime = struct.unpack_from("<qq", packed)
        try:
            st = os.stat(path)
        except OSError:
            self.misses += 1
            return None
        if st.st_size != size or st.st_mtime_ns != mtime:
            self.misses += 1
            return None
        self.hits += 1
        return str(size).encode(), packed[16:].hex().upper().encode()

    def __len__(self) -> int:
        return len(self._d)


def _fs_clock_ns(folder) -> "int | None":
    """
    Klokka slik filsystemet i `folder` ser den akkurat nå (endringstiden på en
    fil som nettopp er laget der), i nanosekunder. Filenes tidspunkt settes av
    filsystemet — på en nettverksdisk av serveren — og kan ikke sammenlignes
    med klokka på denne maskinen.
    """
    try:
        fd, name = tempfile.mkstemp(prefix=".siard_klokke_", dir=str(folder))
    except OSError:
        return None
    try:
        return os.fstat(fd).st_mtime_ns
    except OSError:
        return None
    finally:
        try:
            os.close(fd)
            os.unlink(name)
        except OSError:
            pass


class _UnchangedLobs:
    """
    LOB-filer BLOB-konverteringen ikke har rørt: de ble beholdt (kanskje med
    nytt navn), og ble sist endret før steget startet. For dem står riktig
    lengde og kontrollsum allerede i tableX.xml, så oppdateringen av
    tabellfilene lar de verdiene stå — uten oppslag i filsystemet og uten å
    lese fila. For 1,4 mill. urørte filer tok det ellers et kvarter.

    En fil regnes bare som urørt når den er lagt til med add() — og aldri
    etter touch(), som kalles for alt steget skriver til (konverterte filer,
    Ghostscript-etterbehandling). Kompakt: hash av stien, 8 byte per fil.
    """

    # Filsystemer med grov tidsoppløsning (FAT: 2 s) — filer endret så tett
    # opp til stegets start regnes ikke som urørte
    MARGIN_NS = 2_000_000_000

    def __init__(self, started_ns: int) -> None:
        import array as _array
        self.before_ns = int(started_ns) - self.MARGIN_NS
        self._keys = _array.array("q")
        self._sorted = True
        self._touched: set = set()
        self._lock = threading.Lock()
        self.kept = 0                  # referanser der length/digest ble stående

    @staticmethod
    def _key(path) -> int:
        return hash(os.path.normcase(os.fspath(path)))

    def add(self, path, mtime_ns: int) -> bool:
        """Registrer en beholdt fil. Sann når den regnes som urørt."""
        if not mtime_ns or mtime_ns >= self.before_ns:
            return False
        with self._lock:
            self._keys.append(self._key(path))
            self._sorted = False
        return True

    def touch(self, path) -> None:
        """Fila er (eller blir) skrevet til av steget — ikke lenger urørt."""
        with self._lock:
            self._touched.add(self._key(path))

    def freeze(self) -> None:
        """Gjør klar for oppslag (kalles før tabellfilene oppdateres)."""
        import array as _array
        with self._lock:
            if not self._sorted:
                self._keys = _array.array("q", sorted(self._keys))
                self._sorted = True

    def __contains__(self, path) -> bool:
        if not self._sorted:
            self.freeze()
        k = self._key(path)
        if k in self._touched:
            return False
        keys = self._keys
        i = bisect.bisect_left(keys, k)
        return i < len(keys) and keys[i] == k

    def count_kept(self) -> None:
        with self._lock:
            self.kept += 1

    def __len__(self) -> int:
        return len(self._keys)


def _ref_needs(line: bytes, lookup,
               unchanged: "_UnchangedLobs | None" = None) -> "list[tuple[Path, bool]]":
    """
    Nye filer en linje refererer til (samme oppslag som _patch_line_refs), og
    om elementet har en digest= som krever at fila leses. Uten digest= trengs
    bare lengden — og uten length= ingenting. Filer i `unchanged` er urørt og
    trengs ikke.
    """
    out = []
    for marker in _REF_MARKERS:
        pos = 0
        while True:
            idx = line.find(marker, pos)
            if idx == -1:
                break
            start = idx + len(marker)
            end = line.find(marker[-1:], start)
            if end == -1:
                break
            el_start = line.rfind(b"<", 0, idx)
            m = _RE_CELL_TAG.match(line, el_start) if el_start >= 0 else None
            hit = lookup(line[start:end], int(m.group(1)) if m else None)
            if hit is not None and not (unchanged is not None and hit[1] in unchanged):
                el_end = line.find(b">", end)
                elem = line[max(el_start, 0):len(line) if el_end == -1 else el_end + 1]
                if b"digest=" in elem:
                    out.append((hit[1], True))
                elif b"length=" in elem:
                    out.append((hit[1], False))
            pos = end + 1
    return out


def _ref_targets(line: bytes, lookup) -> "list[Path]":
    """Nye filer en linje trenger lengde eller MD5 fra (se _ref_needs)."""
    return [p for p, _md5 in _ref_needs(line, lookup)]


def _safe_size_md5(path: Path) -> "tuple[bytes, bytes] | None":
    try:
        return _file_size_md5(path)
    except OSError:
        return None


def _safe_size(path: Path) -> "bytes | None":
    try:
        return _file_size(path)
    except OSError:
        return None


# Tråder som leser nye filer og beregner MD5 parallelt (I/O + hashlib slipper GIL)
_HASH_WORKERS = max(2, min(8, (os.cpu_count() or 4)))
_PATCH_BATCH = 2000
# Uten en av disse finnes ingen filreferanse på linja («fileName» har «file» i seg)
_REF_LINE_NEEDLES = (b"file", b"href")


def _prefetch_digests(lines, lookup, pool=None,
                      known: "_DigestCache | None" = None,
                      unchanged: "_UnchangedLobs | None" = None) -> dict:
    """
    {sti: (lengde, MD5 eller None)} for de nye filene `lines` refererer til.
    MD5 hentes fra `known` (registrert under konverteringen) eller beregnes
    parallelt (pool) — men bare for referanser som har en digest=. Referanser
    med bare length= får lengden fra et oppslag, uten at fila leses. Urørte
    filer (`unchanged`) slås ikke opp i det hele tatt.
    """
    cache: dict = {}
    if pool is None and known is None:
        return cache
    need_md5: set = set()
    need_size: set = set()
    for ln in lines:
        for path, md5 in _ref_needs(ln, lookup, unchanged):
            (need_md5 if md5 else need_size).add(path)
    need_size -= need_md5
    if need_md5:
        targets = list(need_md5)
        if known is None:
            found = [None] * len(targets)
        elif pool is not None and len(targets) > 1:
            found = list(pool.map(known.get, targets))     # stat parallelt
        else:
            found = [known.get(t) for t in targets]
        missing = []
        for t, r in zip(targets, found):
            if r:
                cache[t] = r
            else:
                missing.append(t)
        if pool is not None and len(missing) > 1:
            for t, r in zip(missing, pool.map(_safe_size_md5, missing)):
                if r:
                    cache[t] = r
    if pool is not None and len(need_size) > 1:
        sizes = list(need_size)
        for t, r in zip(sizes, pool.map(_safe_size, sizes)):
            if r is not None:
                cache[t] = (r, None)
    return cache


def _patch_lines(lines, lookup, comments=None, pool=None, batch: int = _PATCH_BATCH,
                 known: "_DigestCache | None" = None,
                 unchanged: "_UnchangedLobs | None" = None):
    """
    Gi (linje, antall_endringer) i samme rekkefølge som `lines`. Linjene tas i
    bunter: lengde/MD5 for de nye filene i bunten hentes fra `known` (registrert
    under konverteringen) eller beregnes parallelt (pool), deretter oppdateres
    linjene. Kommentarer legges etter noden.

    Tabellfilene oppdateres med _patch_block, som gir samme resultat uten å ta
    ut hver linje. Denne varianten er fasiten den sammenlignes mot i testene.
    """
    def run(buf):
        cache = _prefetch_digests(
            [ln for ln in buf if b"file" in ln or b"href" in ln],
            lookup, pool, known, unchanged)
        for ln in buf:
            if b"file" in ln or b"href" in ln:
                new, n, notes = _patch_line_refs(ln, lookup, comments, cache, unchanged)
                if n:
                    for note in notes:
                        new = _append_xml_comment_to_line(new, note)
                    yield new, n
                    continue
            yield ln, 0

    buf: list = []
    for ln in lines:
        buf.append(ln)
        if len(buf) >= batch:
            yield from run(buf)
            buf = []
    if buf:
        yield from run(buf)


def _patch_block(buf: bytes, lookup, comments=None, pool=None,
                 batch: int = _PATCH_BATCH,
                 known: "_DigestCache | None" = None,
                 unchanged: "_UnchangedLobs | None" = None) -> "tuple[list, int]":
    """
    Som _patch_lines over hver linje i `buf` (hele linjer), men bare linjene
    som kan ha en filreferanse blir tatt ut og behandlet — resten kopieres som
    de står. Returnerer (biter som til sammen er den nye bufferen, antall
    endringer).

    En tabellfil har typisk én liten celle per linje, og de aller fleste
    linjene har ingen filreferanse. Å gå gjennom dem én og én i Python tok
    15–20 minutter per GB-stor tabell; her finner et bytesøk de aktuelle
    linjene direkte.
    """
    import itertools
    spans = xml_stream.lines_with(buf, _REF_LINE_NEEDLES)
    parts: list = []
    pos = 0
    updates = 0
    while True:
        group = list(itertools.islice(spans, batch))
        if not group:
            break
        lines = [buf[s:e] for s, e in group]
        cache = _prefetch_digests(lines, lookup, pool, known, unchanged)
        for (s, e), ln in zip(group, lines):
            new, n, notes = _patch_line_refs(ln, lookup, comments, cache, unchanged)
            if not n:
                continue
            for note in notes:
                new = _append_xml_comment_to_line(new, note)
            if pos < s:
                parts.append(buf[pos:s])
            parts.append(new)
            pos = e
            updates += n
    if not updates:
        return [buf], 0
    if pos < len(buf):
        parts.append(buf[pos:])
    return parts, updates


def _patch_line_with_digest(
        line: bytes,
        ren_bytes: dict[bytes, bytes],
        ren_paths: dict[bytes, Path]) -> tuple[bytes, int]:
    """
    Erstatt filnavn, length og digest i én XML-linje (se _patch_line_refs).
    Returnerer (ny_linje, antall_endringer).
    """
    new_line, n, _ = _patch_line_refs(line, _make_ref_lookup(ren_bytes, ren_paths))
    return new_line, n


def _unpack_single_file(path: Path) -> tuple[bytes, str] | None:
    """
    Prøv å pakke ut en komprimert fil. Returnerer (innhold, filnavn) hvis
    arkivet inneholder nøyaktig én fil, ellers None.

    Støtter: ZIP, GZ, BZ2, BZ2 med 4-byte størrelses-header, TAR.
    RAR og 7z støttes hvis biblioteker er installert.
    """
    import tarfile

    # ZIP
    try:
        with zipfile.ZipFile(path, "r") as zf:
            members = [m for m in zf.infolist() if not m.filename.endswith("/")]
            if len(members) == 1:
                data = zf.read(members[0].filename)
                return data, members[0].filename
    except Exception:
        pass

    # GZ (single-file gzip)
    try:
        import gzip
        with gzip.open(path, "rb") as gz:
            data = gz.read(64 * 1024 * 1024)
        inner_name = path.stem
        return data, inner_name
    except Exception:
        pass

    # BZ2 — standard og variant med 4-byte størrelses-header
    # Varianten: [4 bytes LE størrelse][BZh...]  brukes av bl.a. norske fagsystemer
    try:
        import bz2
        raw = path.read_bytes()
        # Prøv standard bzip2 direkte
        candidates = [raw]
        # Prøv med 4-byte header strippet (vanlig variant i norske fagsystemer)
        if len(raw) > 8 and raw[4:6] == b"BZ":
            candidates.append(raw[4:])
        for candidate in candidates:
            try:
                data = bz2.decompress(candidate)
                if len(data) > 0:
                    inner_name = path.stem
                    return data, inner_name
            except Exception:
                continue
    except Exception:
        pass

    # TAR / TAR.GZ / TAR.BZ2
    try:
        with tarfile.open(path, "r:*") as tf:
            members = [m for m in tf.getmembers() if m.isfile()]
            if len(members) == 1:
                f = tf.extractfile(members[0])
                if f:
                    data = f.read()
                    return data, members[0].name
    except Exception:
        pass

    # RAR — krever rarfile-bibliotek
    try:
        import rarfile
        with rarfile.RarFile(str(path)) as rf:
            members = [m for m in rf.infolist() if not m.is_dir()]
            if len(members) == 1:
                data = rf.read(members[0].filename)
                return data, members[0].filename
    except Exception:
        pass

    # 7z — krever py7zr-bibliotek
    try:
        import py7zr
        with py7zr.SevenZipFile(str(path), mode="r") as sz:
            all_files = sz.list()
            files = [f for f in all_files if not f.is_directory]
            if len(files) == 1:
                data_dict = sz.read([files[0].filename])
                buf = data_dict.get(files[0].filename)
                if buf:
                    return buf.read(), files[0].filename
    except Exception:
        pass

    return None


def _try_decode_base64(data: bytes) -> bytes | None:
    """
    Prøv å dekode data som base64. Returnerer dekodede bytes eller None.

    Håndterer:
    - Standard base64 (RFC 4648)
    - URL-safe base64 (- og _ i stedet for + og /)
    - MIME-format med linjeskift hver 64 eller 76 tegn
    - Manglende padding (legges til automatisk)

    Krever at ≥99 % av tegn (ekskl. whitespace) er gyldige base64-tegn,
    og at dekodede data er ≥4 bytes. For korte sekvenser (<48 tegn) hoppes over
    for å unngå falske positiver på korte tekster som tilfeldigvis er base64-like.
    """
    # Strip linjeskift (gyldige i MIME base64), behold resten for ratio-sjekk
    clean = data.strip().replace(b'\r\n', b'').replace(b'\n', b'').replace(b'\r', b'')

    if len(clean) < 48:
        return None

    # Sjekk tegn-ratio — standard og URL-safe
    invalid_std = len(re.sub(rb'[A-Za-z0-9+/= ]', b'', clean))
    invalid_url = len(re.sub(rb'[A-Za-z0-9\-_= ]', b'', clean))
    best_invalid = min(invalid_std, invalid_url)
    if best_invalid / len(clean) > 0.01:   # mer enn 1 % ugyldige tegn
        return None

    # Fjern mellomrom og legg til manglende padding
    clean = clean.replace(b' ', b'')
    rem = len(clean) % 4
    if rem:
        clean += b'=' * (4 - rem)

    for decode_fn in (base64.b64decode, base64.urlsafe_b64decode):
        try:
            decoded = decode_fn(clean)
            if len(decoded) >= 4:
                return decoded
        except Exception:
            pass

    return None


def _replace_file_attrs_in_line(
        line: bytes,
        ren_bytes: dict[bytes, bytes],
        markers: tuple) -> tuple[bytes, int]:
    """
    Ekstraher filnavn fra attributt i XML-linje og gjør O(1) dict-oppslag.

    Returnerer (ny_linje, antall_erstatninger).
    Håndterer begge anførselstegn-varianter og flere attributter per linje.
    """
    updates = 0
    for marker in markers:
        pos = 0
        while True:
            idx = line.find(marker, pos)
            if idx == -1:
                break
            start = idx + len(marker)
            quote = marker[-1:]   # b'"' eller b"'"
            end   = line.find(quote, start)
            if end == -1:
                break
            key = line[start:end]
            if key in ren_bytes:
                new_val = ren_bytes[key]
                line    = line[:start] + new_val + line[end:]
                updates += 1
                pos = start + len(new_val) + 1
            else:
                pos = end + 1
    return line, updates


def _fmt_size(n_bytes: int) -> str:
    """Lesbar størrelse: 412 KB, 6,2 MB, 1,3 GB (norsk desimalkomma)."""
    n = float(max(0, n_bytes))
    if n < 1024 * 1024:
        return f"{max(1, round(n / 1024)) if n else 0} KB"
    if n < 1024 ** 3:
        mb = n / 1024 / 1024
        return (f"{mb:.1f}".replace(".", ",") if mb < 10 else f"{mb:.0f}") + " MB"
    return f"{n / 1024 ** 3:.1f}".replace(".", ",") + " GB"


def _xml_patch_extras(col_map: dict, mime_cols: list, digest_cols: list) -> str:
    """Tilleggsinfo for loggen — bare kolonner som faktisk oppdateres."""
    parts = []
    type_cols = sorted({t for v in (col_map or {}).values() for t in (v or [])})
    if type_cols:
        parts.append(("filtypekolonne " if len(type_cols) == 1 else "filtypekolonner ")
                     + ", ".join(type_cols))
    if mime_cols:
        parts.append("MIME-kolonne " + ", ".join(f"c{c}" for c in mime_cols))
    if digest_cols:
        parts.append("sjekksumkolonne " + ", ".join(f"c{c}" for c in digest_cols))
    return f" ({'; '.join(parts)})" if parts else ""


def _build_lob_type_col_map(xml_path: Path,
                             table_blob_list: list[str]
                             ) -> dict[str, list[str]]:
    """
    Skann tableX.xml og finn koblingen {lob_kolonne: [type_kolonner]}.

    For hver rad: hvis c3 har file= og c9 inneholder kjent type-streng,
    registrerer vi at c3 og c9 er koblet. Returnerer f.eks. {"c3": ["c9"]}.

    Dette er applikasjonsspesifikt og kan ikke leses fra SIARD-metadata —
    vi utleder det fra faktisk rad-innhold.
    """
    _KNOWN_TYPES = {
        'RTF','DOC','DOCX','PDF','XLS','XLSX','PPT','PPTX',
        'TXT','HTML','HTM','XML','ODT','ODS','ODP',
        'MSG','EML','TIFF','TIF','JPG','JPEG','PNG','BMP','GIF','ZIP','CSV',
        'WPD','WRI','LWP',
    }
    if not table_blob_list:
        return {}   # uten LOB-filer finnes ingen kobling — ikke les fila
    blob_basenames: set[str] = {PurePosixPath(p).name for p in table_blob_list}
    lob_to_types:  dict[str, set[str]] = {}

    try:
        row_buf: list[bytes] = []
        in_row = False
        n_sampled = 0
        with open(xml_path, "rb") as f:
            for line in f:
                if b"<row>" in line or b"<row " in line:
                    in_row  = True
                    row_buf = [line]
                elif in_row:
                    row_buf.append(line)
                    if b"</row>" in line:
                        in_row = False
                        n_sampled += 1
                        if n_sampled > 2000:
                            break   # nok for å etablere mønsteret
                        row_bytes = b"".join(row_buf)

                        file_cols = re.findall(
                            rb'<(c\d+) [^>]*file="([^"]+)"', row_bytes)
                        if not file_cols:
                            continue

                        type_cols: dict[str, str] = {}
                        for m in re.finditer(
                                rb'<(c\d+)>([A-Za-z]{2,8})</\1>', row_bytes):
                            val = m.group(2).decode("utf-8", errors="ignore").upper()
                            if val in _KNOWN_TYPES:
                                type_cols[m.group(1).decode()] = val

                        for fc_b, fname_b in file_cols:
                            fc    = fc_b.decode()
                            fname = fname_b.decode()
                            if PurePosixPath(fname).name in blob_basenames:
                                if fc not in lob_to_types:
                                    lob_to_types[fc] = set()
                                lob_to_types[fc].update(type_cols.keys())
    except Exception:
        pass

    return {k: sorted(v) for k, v in lob_to_types.items()}


_HINT_FILE_RE = re.compile(rb'file="([^"]+)"')
_HINT_TYPE_RE = re.compile(rb'<c\d+>([A-Za-z]{2,8})</c\d+>')
_HINT_ROW_START_RE = re.compile(rb'<row[ >]')


def _build_type_hints_from_xml(xml_path: Path,
                               table_blob_list: list[str],
                               tick=None) -> dict[str, str]:
    """
    Skann tableX.xml rad for rad og bygg {filnavn: ext}-mapping
    basert på type-kolonner i radene.

    Strategi: for hver rad som har en LOB-kolonne med file="recN.txt",
    søk i andre kolonner etter kjente type-strenger (RTF, DOC, PDF etc.).
    Typen brukes som hint i _detect_one for å overstyre bytes-deteksjon
    når filinnholdet ikke har tydelig magic header.

    Returnerer kun hints for filer som faktisk er i table_blob_list.

    Fila leses i biter og deles på </row>; bare rader med en filreferanse
    undersøkes. Det gir samme svar som å gå linje for linje, men en tabell
    med hundre millioner korte linjer tar sekunder i stedet for mange
    minutter. `tick(posisjon)` kalles for hver bit.
    """
    if not table_blob_list:
        return {}   # uten LOB-filer finnes ingen hint — ikke les fila
    # Kjente type-strenger -> ext
    _TYPE_MAP: dict[str, str] = {
        "RTF": "rtf", "DOC": "doc", "DOCX": "docx",
        "PDF": "pdf", "XLS": "xls", "XLSX": "xlsx",
        "PPT": "ppt", "PPTX": "pptx", "TXT": "txt",
        "HTML": "html", "HTM": "html", "XML": "xml",
        "ODT": "odt", "ODS": "ods", "ODP": "odp",
        "MSG": "msg", "EML": "eml",
        "TIFF": "tiff", "TIF": "tiff",
        "JPG": "jpg", "JPEG": "jpg",
        "PNG": "png", "BMP": "bmp", "GIF": "gif",
        "ZIP": "zip", "CSV": "csv",
    }

    # Filnavn vi leter etter (bare basenavn, uten mappe-prefix)
    blob_basenames: set[str] = {
        PurePosixPath(p).name for p in table_blob_list
    }

    result: dict[str, str] = {}

    def _one_row(row_bytes: bytes) -> None:
        # Finn file="..." i raden
        file_matches = _HINT_FILE_RE.findall(row_bytes)
        if not file_matches:
            return

        # Finn type-verdier: alle tekst-noder som er kjente typer
        row_type: str = ""
        for tv in _HINT_TYPE_RE.findall(row_bytes):
            tv_up = tv.decode("utf-8", errors="ignore").strip().upper()
            if tv_up in _TYPE_MAP:
                row_type = _TYPE_MAP[tv_up]
                break
        if not row_type:
            return

        # Knytt type til alle LOB-filer i raden
        for fname_b in file_matches:
            fname = fname_b.decode("utf-8", errors="ignore")
            basename = PurePosixPath(fname).name
            if basename in blob_basenames:
                result[basename] = row_type

    try:
        carry = b""
        pos = 0
        with open(xml_path, "rb") as f:
            while True:
                block = f.read(xml_stream.CHUNK_SIZE)
                if not block:
                    break
                pos += len(block)
                buf = carry + block if carry else block
                cut = buf.rfind(b"</row>")
                if cut < 0:
                    carry = buf        # raden er ikke ferdig ennå
                    continue
                cut += 6
                carry = buf[cut:]
                done = buf[:cut]
                if b'file="' in done:
                    for seg in done.split(b"</row>"):
                        if b'file="' not in seg:
                            continue
                        # Raden begynner ved <row> — det som står foran
                        # (kommentarer mellom radene) hører ikke til den
                        m = _HINT_ROW_START_RE.search(seg)
                        if m is not None:
                            _one_row(seg[m.start():])
                if tick is not None:
                    tick(pos)

    except Exception:
        pass

    return result


def _unescape_siard(text: str) -> bytes:
    """
    Dekod SIARD unicode-escaped tekst til bytes.

    SIARD bruker \\uXXXX for å escape spesialtegn i tekst-noder,
    f.eks. \\u005c = \\ (backslash). RTF-innhold lagres slik.

    SIARD dobbelt-enkoder noen ganger apostrofer: RTF-sekvensen \\'c5 lagres
    som \\u005c&amp;apos;c5 i XML. ElementTree løser opp &amp; → & men lar
    &apos; stå som literal tekst. Vi resolver derfor XML-entiteter manuelt
    FØRST (i riktig rekkefølge), deretter \\uXXXX-sekvensene.
    """
    import re as _re
    # Steg 1: resolver XML-entiteter som ble igjen etter ElementTree-parsing.
    # &amp; må erstattes FØRST slik at &amp;apos; → &apos; → '
    # og ikke &amp; → & alene (som ville la &apos; stå).
    text = (text
            .replace("&amp;",  "&")    # must be first
            .replace("&apos;", "'")
            .replace("&lt;",   "<")
            .replace("&gt;",   ">")
            .replace("&quot;", '"'))
    # Steg 2: dekod SIARD \\uXXXX-escaping (f.eks. \\u005c → \)
    unescaped = _re.sub(
        r'\\u([0-9a-fA-F]{4})',
        lambda m: chr(int(m.group(1), 16)),
        text
    )
    try:
        return unescaped.encode("latin-1")
    except (UnicodeEncodeError, ValueError):
        return unescaped.encode("utf-8", errors="replace")


def _is_wpt_inline_text(text: str) -> bool:
    """
    Sjekk om tekststrengen er inline RTF lagret i SIARD unicode-escaped format.

    SIARD-formatet bruker \\uXXXX-escaping for spesialtegn:
      backslash \\ → \\u005c  (6 tegn)
    Slik lagres {\\rtf1 som {\\u005crtf1 i XML-tekst-noden.

    Søkemønster er den LITERALE sekvensen '\\u005crtf1' (10 tegn),
    ikke Python-strengen '\\rtf1' (5 tegn med escaped backslash).
    """
    if not text or len(text) < 10:
        return False
    tl = text[:400].lower()
    # Sjekk for SIARD unicode-escaped RTF: '\rtf1' er 10 literale tegn
    # (\, u, 0, 0, 5, c, r, t, f, 1) — matches {\ \rtf1 i XML-tekst
    if "\\u005crtf1" in tl:
        return True
    # Direkte RTF uten unicode-escaping: {\ rtf1 som bytes/tekst
    stripped = text.lstrip()
    if stripped.startswith('{\\rtf1'):
        return True
    return False


# ── Grovsortering før inline-sjekken ─────────────────────────────────────────
# Det som må stå i fila for at _has_inline_candidates skal kunne svare True:
#   • et element med et av _INLINE_TAGS-navnene («<blob», ev. «<ns:blob»)
#   • teksten «rtf1» (inline RTF: «\rtf1» eller «{\rtf1»)
#   • en starttagg for en LOB-kolonne som kan ha tekstinnhold
# Navn som begynner med et annet navn i settet («blobvalue» ⊃ «blob») trenger
# ikke egen søkestreng.
_INLINE_TAG_STEMS = sorted(
    t for t in _INLINE_TAGS
    if not any(t != o and t.startswith(o) for o in _INLINE_TAGS))
_INLINE_NEEDLES = tuple(
    [b"rtf1"] + [p + t.encode("ascii")
                 for t in _INLINE_TAG_STEMS for p in (b"<", b":")])
# Alle navnene inneholder «lob» eller «largeobject»
_INLINE_GATES = (b"rtf1", b"lob", b"largeobject")
_EXTERNAL_REF_ATTR_RE = re.compile(
    rb'\s(?:file|fileName|href)\s*=\s*(?:"[^"]|\'[^\'])')


def _lob_cell_may_have_text(tag: bytes) -> bool:
    """
    Kan denne starttaggen høre til en celle med inline-tekst? Nei når den er
    selvlukkende, eller peker til en ekstern fil (samme tre attributter som
    den nøyaktige sjekken ser etter).
    """
    if tag.endswith(b"/>"):
        return False
    return _EXTERNAL_REF_ATTR_RE.search(tag) is None


def _may_have_inline(xml_source, lob_col_map: dict, tick=None,
                     chunk_size: int = xml_stream.CHUNK_SIZE) -> bool:
    """
    False når tabellfila helt sikkert ikke har inline LOB-innhold, True når
    den må undersøkes nøyere. Se xml_stream.may_contain.
    """
    start_tag_re = None
    if lob_col_map:
        nums = "|".join(str(int(n)) for n in sorted(lob_col_map))
        start_tag_re = re.compile(
            rb"[<:]c(?:" + nums.encode("ascii") + rb")(?=[\s>])")
    return xml_stream.may_contain(
        xml_source, needles=_INLINE_NEEDLES, gates=_INLINE_GATES,
        start_tag_re=start_tag_re, accept_tag=_lob_cell_may_have_text,
        chunk_size=chunk_size, tick=tick)


def _read_col_metadata(metadata_path: Path) -> dict[str, dict]:
    """
    Les metadata.xml og bygg full kolonne-metadata per tabell.

    Returnerer:
    {
      "schema0/table45": {
        "lob_cols":  {6: "schema0/table45/lob6"},   # col_idx -> lob_folder
        "mime_cols": {6: [9]},                        # lob_col_idx -> [mime_col_idx]
        "digest_cols": {6: {"digestType": 8, "digest": 9}},  # hvis digest finnes
        "col_names": {1: "DOK_LOEPENR", 6: "DOK_DOKUMENT", 9: "DOK_MIMETYPE", ...}
      }
    }

    Mime-type-kolonner identifiseres ved:
      - Kolonnenavn inneholder "mime", "mimetype", "contenttype", "mediatype", "filetype", "format"
      - Kolonnetypen er VARCHAR/CHAR/NVARCHAR (tekst, ikke LOB)
      - Kolonnen er i samme tabell som en LOB-kolonne

    digest-kolonner identifiseres ved:
      - Kolonnenavn inneholder "digest", "md5", "sha", "checksum", "hash"
    """
    _MIME_KEYWORDS  = ("mime", "contenttype", "mediatype", "filetype", "format",
                       "doktype", "filformat", "contentformat")
    _DIGEST_KW      = ("digest", "md5", "sha1", "sha256", "checksum", "hash")
    _DIGESTTYPE_KW  = ("digesttype", "hashtype", "checksumtype")

    result: dict[str, dict] = {}

    if not metadata_path.exists():
        return result
    try:
        tree = ET.parse(metadata_path)
        root = tree.getroot()

        for schema in root.iter():
            if _local(schema.tag).lower() != "schema":
                continue
            schema_name = next(
                ((ch.text or "").strip() for ch in schema
                 if _local(ch.tag).lower() == "name"), "")

            for table in schema.iter():
                if _local(table.tag).lower() != "table":
                    continue
                table_name = next(
                    ((ch.text or "").strip() for ch in table
                     if _local(ch.tag).lower() == "name"), "")
                table_key = f"{schema_name}/{table_name}"

                # Samle alle kolonner med index, navn, type, lobFolder
                cols: list[dict] = []
                col_idx = 0
                for col in table.iter():
                    if _local(col.tag).lower() != "column":
                        continue
                    col_idx += 1
                    info: dict = {"idx": col_idx, "name": "", "type": "", "lob_folder": ""}
                    for ch in col:
                        tag = _local(ch.tag).lower()
                        if tag == "name":
                            info["name"] = (ch.text or "").strip()
                        elif tag == "type":
                            info["type"] = (ch.text or "").strip().upper()
                        elif tag == "lobfolder":
                            info["lob_folder"] = (ch.text or "").strip()
                    cols.append(info)

                if not cols:
                    continue

                # Finn LOB-kolonner
                lob_cols: dict[int, str] = {}
                for c in cols:
                    if c["type"] in ("NCLOB","CLOB","NBLOB","BLOB") and c["lob_folder"]:
                        lob_cols[c["idx"]] = c["lob_folder"]

                if not lob_cols:
                    continue

                # Finn mime-type-kolonner (VARCHAR/CHAR med navn som inneholder mime-keywords)
                mime_col_idxs: list[int] = []
                digest_col_idxs: list[int] = []
                digesttype_col_idxs: list[int] = []
                for c in cols:
                    name_lower = c["name"].lower()
                    type_upper = c["type"]
                    is_text = any(t in type_upper for t in ("VARCHAR","CHAR","NCHAR","TEXT","CLOB","NCLOB","STRING"))
                    if is_text and any(kw in name_lower for kw in _MIME_KEYWORDS):
                        mime_col_idxs.append(c["idx"])
                    if any(kw in name_lower for kw in _DIGEST_KW):
                        digest_col_idxs.append(c["idx"])
                    if any(kw in name_lower for kw in _DIGESTTYPE_KW):
                        digesttype_col_idxs.append(c["idx"])

                result[table_key] = {
                    "lob_cols":         lob_cols,
                    "mime_cols":        mime_col_idxs,
                    "digest_cols":      digest_col_idxs,
                    "digesttype_cols":  digesttype_col_idxs,
                    "col_names":        {c["idx"]: c["name"] for c in cols},
                }

    except Exception:
        pass
    return result


def _read_lob_columns(metadata_path: Path) -> dict[str, dict[int, str]]:
    """
    Bakoverkompatibelt wrapper — returnerer {table_key: {col_idx: lob_folder}}.
    Brukes av _extract_inline.
    """
    meta = _read_col_metadata(metadata_path)
    return {k: v["lob_cols"] for k, v in meta.items()}


def _is_hex(s: str) -> bool:
    """Returner True hvis s er en hex-streng (med ev. intern whitespace)."""
    # Fjern all whitespace inkl. linjeskift som noen systemer bruker for chunking
    s = re.sub(r"\s+", "", s)
    return len(s) >= 8 and len(s) % 2 == 0 and bool(re.fullmatch(r"[0-9a-fA-F]+", s))


def _hex_decode(s: str) -> bytes:
    """Dekod hex-streng med intern whitespace."""
    return bytes.fromhex(re.sub(r"\s+", "", s))


def _checksum(data: bytes, algo: str) -> str:
    a = algo.lower().replace("-", "")
    mapping = {"md5": hashlib.md5, "sha1": hashlib.sha1,
               "sha256": hashlib.sha256, "sha512": hashlib.sha512,
               "digest": hashlib.sha256, "checksum": hashlib.md5,
               "hash": hashlib.sha256, "messagedigest": hashlib.sha256}
    fn = mapping.get(a)
    if fn is None:
        try:
            h = hashlib.new(a)
        except ValueError:
            return ""
    else:
        h = fn()
    h.update(data)
    return h.hexdigest()


def _get_stream_inline_threshold_bytes() -> int:
    """
    DOM→streaming-terskel i bytes. Leser `siard_stream_inline_threshold_mb` fra
    config.json; hvis usatt/ugyldig brukes en RAM-basert auto-verdi
    (sysmem.auto_stream_inline_threshold_mb).
    """
    from siard_workflow.core import sysmem
    try:
        from settings import get_config
        val = get_config("siard_stream_inline_threshold_mb")
        mb = int(val)
        if mb > 0:
            return mb * 1024 * 1024
    except (TypeError, ValueError, Exception):
        pass
    return sysmem.auto_stream_inline_threshold_mb() * 1024 * 1024


def _fmt_gb(n: int) -> str:
    return f"{n / (1024 ** 3):.2f} GB"


def _decode_inline_lob_text(text: str) -> "tuple[bytes, str]":
    """
    Dekod inline LOB-tekst til rå bytes. Returnerer (file_bytes, detected_as).

    Støtter samme encodings som før: SIARD \\uXXXX-escaping, hex, base64, og
    direkte UTF-8. Delt av både DOM- og streaming-ekstraksjon slik at logikken
    ikke driver fra hverandre.
    """
    if r"\u" in text and not text.startswith("\\x"):
        return _unescape_siard(text), "unicode-escaped"
    if _is_hex(text):
        try:
            return _hex_decode(text), "hex"
        except Exception:
            return text.encode("utf-8"), "tekst"
    try:
        import base64 as _b64
        return _b64.b64decode(text, validate=True), "base64"
    except Exception:
        return text.encode("utf-8"), "tekst"


def _local(tag: str) -> str:
    # Kommentarer og prosesseringsinstruksjoner har en funksjon som tag
    # (ET.Comment) — de har ikke noe elementnavn
    return _NS_RE.sub("", tag) if isinstance(tag, str) else ""


def _ns_prefix(tag: str) -> str:
    m = _NS_RE.match(tag)
    return "{" + m.group(1) + "}" if m else ""


# Felles, robust deteksjon ligger i siard_workflow.core.libreoffice.
# Beholdt som lokalt navn for bakoverkompatibilitet med kallere.
from siard_workflow.core.libreoffice import find_libreoffice as _find_libreoffice


def suggest_lo_defaults() -> dict:
    """
    Foreslå optimale workers og batch-størrelse basert på maskinvare.

    Workers:
    - LibreOffice bruker ca 300-500 MB RAM per instans ved konvertering
    - Sett maks 60 % av tilgjengelig RAM til LO-instanser
    - Sett maks 75 % av CPU-kjerner (resten trenger OS og GUI)
    - Ta minimum av de to, capped til 16 (anbefalt maks for LO)
    - Minimum 1

    Batch-størrelse:
    - Større batch → færre LO-oppstarter → bedre ytelse
    - Men: feilede filer sendes til retry, så stor batch er OK
    - Skaler fra 25 (lite RAM) til 100 (mye RAM)
    """
    import os
    cpus   = os.cpu_count() or 4
    ram_gb = 8.0  # trygt fallback

    try:
        import psutil
        ram_gb = psutil.virtual_memory().total / (1024 ** 3)
    except Exception:
        # Fallback: Windows native via ctypes, deretter /proc/meminfo på Linux
        try:
            import ctypes
            if sys.platform == "win32":
                class _MEMSTATUS(ctypes.Structure):
                    _fields_ = [
                        ("dwLength",                ctypes.c_ulong),
                        ("dwMemoryLoad",             ctypes.c_ulong),
                        ("ullTotalPhys",             ctypes.c_ulonglong),
                        ("ullAvailPhys",             ctypes.c_ulonglong),
                        ("ullTotalPageFile",         ctypes.c_ulonglong),
                        ("ullAvailPageFile",         ctypes.c_ulonglong),
                        ("ullTotalVirtual",          ctypes.c_ulonglong),
                        ("ullAvailVirtual",          ctypes.c_ulonglong),
                        ("sullAvailExtendedVirtual", ctypes.c_ulonglong),
                    ]
                stat = _MEMSTATUS()
                stat.dwLength = ctypes.sizeof(stat)
                ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat))
                ram_gb = stat.ullTotalPhys / (1024 ** 3)
            else:
                with open("/proc/meminfo") as _f:
                    for _line in _f:
                        if _line.startswith("MemTotal:"):
                            ram_gb = int(_line.split()[1]) / (1024 ** 2)
                            break
        except Exception:
            pass

    lo_ram_mb          = 400           # konservativt estimat per LO-instans
    ram_budget_mb      = ram_gb * 1024 * 0.60
    workers_by_ram     = max(1, int(ram_budget_mb / lo_ram_mb))
    workers_by_cpu     = max(1, int(cpus * 0.75))
    # Cap til 16 — over dette gir LO diminishing returns og økt
    # subprocess-overhead. CPU/RAM-beregningen bestemmer innenfor det.
    workers            = min(workers_by_ram, workers_by_cpu, 16)

    if ram_gb >= 32:
        batch = 100
    elif ram_gb >= 16:
        batch = 75
    elif ram_gb >= 8:
        batch = 50
    else:
        batch = 25

    return {
        "max_workers":   workers,
        "lo_batch_size": batch,
        "_cpus":         cpus,
        "_ram_gb":       round(ram_gb, 1),
    }


# ── Resume-hjelper ────────────────────────────────────────────────────────────

_RESUME_SUFFIX = "_blob_resume.json"


def _resume_json_path(log_dir, siard_stem: str) -> Path:
    return Path(log_dir) / f"{siard_stem}{_RESUME_SUFFIX}"


# Siegfried-resultater fra en avbrutt kjøring (se SiegfriedIdentifier.pre_scan)
_SF_CACHE_SUFFIX = "_siegfried_cache.tsv"


def _sf_cache_path(log_dir, siard_stem: str) -> Path:
    return Path(log_dir) / f"{siard_stem}{_SF_CACHE_SUFFIX}"


def _siard_source_key(siard_path) -> str:
    """Kilde-SIARD (sti, størrelse, endringstid) — annen fil ⇒ cachen gjelder ikke."""
    try:
        st = Path(siard_path).stat()
        return f"{Path(siard_path).resolve()}|{st.st_size}|{st.st_mtime_ns}"
    except Exception:
        return str(siard_path or "")


def _load_resume_done_set(resume_json: Path) -> set[str]:
    """
    Les ..._blob_resume.json og returner settet av zip_sti-er som er
    ferdig behandlet i den avbrutte kjøringen.  Returnerer tomt sett
    ved enhver feil (fil mangler, CSV mangler, parse-feil).
    """
    try:
        data     = json.loads(resume_json.read_text(encoding="utf-8"))
        csv_path = Path(data.get("csv_path", ""))
        if not csv_path.exists():
            return set()
        done: set[str] = set()
        with open(csv_path, encoding="utf-8-sig", newline="") as f:
            reader = csv.reader(f)
            next(reader, None)          # hopp over overskriftsrad
            for row in reader:
                if row:
                    done.add(row[0])    # fra_fil = full zip_sti
        return done
    except Exception:
        return set()


_SCHEMA_DIR_RE = re.compile(r"^schema\d+$", re.IGNORECASE)
_TABLE_DIR_RE  = re.compile(r"^table\d+$",  re.IGNORECASE)


def _scan_content_tree(extract_dir: Path, tick=None) -> "tuple[dict, dict]":
    """
    List filene under ``content/`` i en utpakket SIARD. Returnerer
    (table_blobs, table_xml_map):

      table_blobs    {"schemaN/tableM": [arkivnavn for LOB-filene, …]}
      table_xml_map  {"schemaN/tableM": arkivnavn for tableM.xml}

    Arkivnavn er stier relativt til extract_dir med «/». Uttrekk uten
    schema-nivå (content/tableM/…) får nøkkelen "tableM/tableM".

    Går mappene med os.scandir og bygger navnene som tekst. Før ble treet
    listet med ``list(content_dir.rglob("*"))``: ett Path-objekt per fil som
    ble holdt i minnet gjennom hele steget (ca. 1 KB per fil — 6 GB ved
    6 millioner LOB-filer, des. 2026) og ett stat-kall per fil.

    Rekkefølgen er den samme som rglob("*") gir (Python 3.13+), så filene
    behandles i samme rekkefølge som før: først innholdet i content/, og for
    hver mappe som tas av stabelen (sist lagt på først) listes innholdet i
    undermappene dens, i mapperekkefølge.

    ``tick(antall filer så langt)`` kalles jevnlig — til fremdrift.
    """
    table_blobs:   dict = defaultdict(list)
    table_xml_map: dict = {}
    content_dir = os.path.join(str(extract_dir), "content")
    if not os.path.isdir(content_dir):
        return table_blobs, table_xml_map
    n_files = 0

    def list_dir(dir_path: str, rel: tuple) -> list:
        """Registrer filene i mappa; returner undermappene [(sti, ledd), …]."""
        nonlocal n_files
        subdirs: list = []
        try:
            it = os.scandir(dir_path)
        except OSError:
            return subdirs
        # Hva filene i DENNE mappa er, avgjøres av mappas plass i treet
        depth = len(rel) + 1                        # antall ledd i filenes arkivnavn
        # Standard SIARD: content/schemaX/tableX/...
        in_s = (depth >= 4 and bool(_SCHEMA_DIR_RE.match(rel[1]))
                and bool(_TABLE_DIR_RE.match(rel[2])))
        # No-schema SIARD: content/tableX/...
        in_t = not in_s and depth >= 3 and bool(_TABLE_DIR_RE.match(rel[1]))
        if in_s:
            table_key, xml_depth = f"{rel[1]}/{rel[2]}", 4
        elif in_t:
            table_key, xml_depth = f"{rel[1]}/{rel[1]}", 3
        else:
            table_key, xml_depth = None, 0
        prefix = "/".join(rel) + "/"
        with it:
            for entry in it:
                try:
                    if entry.is_dir(follow_symlinks=False):
                        subdirs.append((entry.path, rel + (entry.name,)))
                        continue
                    if not entry.is_file():
                        continue
                except OSError:
                    continue
                n_files += 1
                if tick is not None and not (n_files & 0x3FF):
                    tick(n_files)
                if table_key is None:
                    continue
                name_lower = entry.name.lower()
                if name_lower.endswith(".xml"):
                    if depth == xml_depth:
                        table_xml_map[table_key] = prefix + entry.name
                elif not name_lower.endswith(".xsd"):
                    table_blobs[table_key].append(prefix + entry.name)
        return subdirs

    stack = [list_dir(content_dir, ("content",))]
    while stack:
        for sub_path, sub_rel in stack.pop():
            stack.append(list_dir(sub_path, sub_rel))
    return table_blobs, table_xml_map


def _exc_text(exc: BaseException) -> str:
    """Feilteksten, eller feiltypen når teksten er tom (MemoryError har ingen)."""
    if isinstance(exc, MemoryError):
        return "for lite ledig minne"
    return str(exc) or type(exc).__name__


def _note_table_problem(stats: "dict | None", xml_sti: str, what: str) -> None:
    """
    Husk at en tabellfil ikke ble fullstendig behandlet. Listen vises i
    oppsummeringen, i sluttsammendraget og i kjørerapporten — en tabell som
    hoppes over skal aldri bare stå som én linje midt i loggen.
    """
    if stats is None:
        return
    item = f"{xml_sti}: {what}"
    items = stats.setdefault("tables_unchecked", [])
    if item not in items:
        items.append(item)


def _collect_external_blobs(
        table_xml_map: dict[str, str],
        extract_dir: Path,
        siard_dir: Path,
        all_blobs: list[str],
        table_blobs: dict,
        w,
        siard_path: "Path | None" = None,
        stats: "dict | None" = None) -> tuple[list[str], dict[str, str],
                    dict[str, list[dict]], dict[str, int]]:
    """
    Skann alle tableX.xml-filer for file="..."-referanser som IKKE ble funnet
    av filsystemskanningen.  Håndterer tre tilfeller:

    1. Intern full-sti ref (DBPT-format): filen ligger i extract_dir men ble
       ikke plukket opp av skannen (f.eks. uvanlig mappestruktur).  Legges
       direkte til listen og table_blobs.

    2. Ekstern ref: filen ligger utenfor SIARD-arkivet.  Løses opp relativt
       til siard_dir, kopieres inn i extract_dir under tableX sin mappe og
       legges til listen og table_blobs.

    3. Manglende: filen finnes hverken på intern eller ekstern sti, eller
       lar seg ikke lese. Refen rapporteres som missing_refs slik at kallsiten
       kan annotere XML, oppdatere err_log og oppsummere i kjørelogg.

    Returnerer (extra_blobs, ext_ref_map, missing_refs, ref_format_counts) der:
      - ext_ref_map er {orig_ref: new_dest_rel} for eksternt kopierte filer
        (brukes til forhånds-patch av XML).
      - missing_refs er {xml_sti: [{ref, reason}, ...]} for filer som ikke
        ble funnet på disk.
      - ref_format_counts er {"basename"|"lob_relative"|"full_relative"|"other": int}
        for alle file=-refs analysert. Brukes til å advare om uvanlige
        formater som kan gi problemer hos noen SIARD-konsumenter.

    Tabellfilene leses i biter (xml_stream), så minnebruken er den samme
    uansett filstørrelse. En tabellfil som ikke lar seg lese, meldes som feil
    og føres opp i stats["tables_unchecked"] — den hoppes aldri over i stillhet.
    """
    _known_basenames = {PurePosixPath(p).name for p in all_blobs}
    _known_paths     = set(all_blobs)
    extra:        list[str]            = []
    ext_ref_map:  dict[str, str]       = {}
    missing_refs: dict[str, list[dict]] = {}
    ref_format_counts: dict[str, int]   = {
        "basename": 0, "lob_relative": 0, "full_relative": 0, "other": 0,
    }

    # Eksternt fillager (ekstern db-nivå <lobFolder>): LOB-ene ligger i en
    # søstermappe, og celle-file= er relative til kolonnens lobFolder under den
    # (f.eks. "seg5/rec1.txt"). Løs opp basen én gang. Brukes når filene IKKE
    # allerede er internalisert i extract_dir (typisk standalone-modus).
    ext_lob_base: "Path | None" = None
    try:
        _meta_p = extract_dir / "header" / "metadata.xml"
        if _meta_p.exists() and siard_path is not None:
            _db = external_lob.read_db_lobfolder(_meta_p.read_bytes())
            if external_lob.is_external_lobfolder(_db):
                _cand = external_lob.resolve_external_base(siard_path, _db)
                if _cand.is_dir():
                    ext_lob_base = _cand
                    w(f"  Eksternt fillager (db-lobFolder): {ext_lob_base}", "info")
    except Exception:
        ext_lob_base = None

    def _add_missing(xml_sti: str, ref: str, reason: str) -> None:
        missing_refs.setdefault(xml_sti, []).append(
            {"ref": ref, "reason": reason})

    def _classify_ref(ref: str) -> str:
        """Klassifiser file=-ref etter format-variant (kun for telling)."""
        if "/" not in ref:
            return "basename"
        parts = ref.split("/")
        if (len(parts) == 2
                and parts[0].lower().startswith("lob")):
            return "lob_relative"
        if parts[0].lower() == "content":
            return "full_relative"
        return "other"

    def _refs_in(xml_file: Path, xml_sti: str):
        # Feil ved lesing av tabellfila fanges her; feil i behandlingen av en
        # referanse (løkka under) går videre som før
        try:
            yield from xml_stream.iter_file_refs(xml_file)
        except (OSError, MemoryError) as exc:
            w(f"  [FEIL] {xml_sti}: filreferansene kunne ikke leses "
              f"({_exc_text(exc)}) — tabellen er IKKE kontrollert mot filene "
              f"på disk.", "feil")
            _note_table_problem(
                stats, xml_sti,
                f"filreferansene ble ikke kontrollert ({_exc_text(exc)})")

    for table_key, xml_sti in table_xml_map.items():
        xml_file = extract_dir / xml_sti
        if not xml_file.exists():
            continue

        for ref_b in _refs_in(xml_file, xml_sti):
            ref = xml_stream.normalize_ref(ref_b)
            basename = PurePosixPath(ref).name

            # Klassifiser ALLE refs (også de som finsystem-scan allerede fant)
            # for fullstendig format-fordelings-rapport
            ref_format_counts[_classify_ref(ref)] += 1

            # Hopp over om allerede funnet (enten full sti eller bare filnavn)
            if ref in _known_paths or basename in _known_basenames:
                continue

            # Verifiser at "basename-treffet" faktisk peker på en eksisterende
            # fil. Hvis filen forventes som relativ ref i samme lob-mappe
            # (vanlig SIARD-pattern), sjekk at filen er på disk.
            #
            # ref-format er typisk én av:
            #   rec1.bin                    (relativ til xml-katalogen)
            #   content/schemaN/tableM/lobK/rec1.bin
            xml_dir = (extract_dir / xml_sti).parent

            # Case 0: relativ ref i samme lob-undermappe (vanligst)
            #   Søk i alle lob*-undermapper under tabellmappen
            found_relative = False
            if "/" not in ref:
                for lob_dir in xml_dir.iterdir():
                    if lob_dir.is_dir() and lob_dir.name.lower().startswith("lob"):
                        cand = lob_dir / ref
                        if cand.exists() and cand.is_file():
                            found_relative = True
                            break
                if found_relative:
                    continue

            # Case 1: intern full-sti — sjekk om filen faktisk finnes
            candidate_internal = extract_dir / ref
            if candidate_internal.exists() and candidate_internal.is_file():
                extra.append(ref)
                _known_paths.add(ref)
                _known_basenames.add(basename)
                if ref not in table_blobs.get(table_key, []):
                    table_blobs[table_key].append(ref)
                w(f"  Intern full-sti blob lagt til: {ref}", "info")
                continue

            # Case 2: ekstern blob — finn kilde via én av to strategier:
            #   (a) relativt til SIARD-mappa (per-celle ../-referanser), eller
            #   (b) eksternt db-nivå lobFolder-lager (søstermappe): filen ligger
            #       under <base>/<schema>/<table>/lob*/<ref> (ref kan ha seg-ledd).
            candidate_external = None

            # (a) legacy: relativt til siard_dir, med sti-sikkerhet
            if siard_dir and siard_dir.is_dir():
                cand_a = (siard_dir / ref).resolve()
                try:
                    cand_a.relative_to(siard_dir.resolve().parent)
                    within = True
                except ValueError:
                    within = False
                if within and cand_a.is_file():
                    candidate_external = cand_a

            # (b) eksternt db-lobFolder-lager
            if candidate_external is None and ext_lob_base is not None:
                _schema, _table = table_key.split("/", 1)
                _tdir = ext_lob_base / _schema / _table
                if _tdir.is_dir():
                    for _lob in sorted(_tdir.iterdir()):
                        if _lob.is_dir() and _lob.name.lower().startswith("lob"):
                            _c = _lob / ref
                            if _c.is_file():
                                candidate_external = _c
                                break

            if candidate_external is None:
                w(f"  Ekstern blob ikke funnet: {ref}", "warn")
                _add_missing(xml_sti, ref,
                              "ikke funnet på intern eller ekstern sti")
                continue

            # Kopier inn i extract_dir under tableX sin innholdsmappe
            schema, table = table_key.split("/", 1)
            dest_rel = f"content/{schema}/{table}/ext_lob/{basename}"
            dest     = extract_dir / dest_rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            try:
                shutil.copy2(str(candidate_external), str(dest))
            except Exception as exc:
                w(f"  Kunne ikke kopiere ekstern blob {ref}: {exc}", "warn")
                _add_missing(xml_sti, ref, f"lesefeil: {exc}")
                continue

            extra.append(dest_rel)
            _known_paths.add(dest_rel)
            _known_basenames.add(basename)
            table_blobs[table_key].append(dest_rel)
            ext_ref_map[ref] = dest_rel
            w(f"  Ekstern blob kopiert inn: {ref} → {dest_rel}", "info")

    return extra, ext_ref_map, missing_refs, ref_format_counts


def _annotate_missing_refs_in_xml(extract_dir: Path,
                                    missing_refs: dict[str, list[dict]],
                                    w) -> int:
    """
    Sett inn en XML-kommentar rett FØR linjer som refererer til
    manglende blob-filer i tableX.xml.

    Format på kommentaren:
        <!-- ADVARSEL: Refererert fil ble ikke funnet på disk: rec12.bin
             (årsak: ikke funnet i lob-mappe på disk) -->

    Returnerer antall annotasjoner skrevet (kan være mindre enn antall
    manglende refs hvis en linje har flere refs eller XML-strukturen er
    uvanlig).
    """
    if not missing_refs:
        return 0
    n_annotated = 0
    for xml_sti, items in missing_refs.items():
        xml_file = extract_dir / xml_sti
        if not xml_file.exists():
            continue

        # Hver referanse annoteres én gang, der den står første gang
        pending: dict[str, str] = {}
        for it in items:
            pending.setdefault(it["ref"], it["reason"])
        n_here = 0

        # Linje for linje fra disk til en midlertidig fil som byttes inn i ett
        # trinn — tabellfila leses aldri inn i minnet
        try:
            with AtomicFile(xml_file) as out:
                with open(xml_file, "rb") as src:
                    for line in src:
                        if pending and b"file=" in line:
                            for m in xml_stream.FILE_REF_RE.finditer(line):
                                ref = xml_stream.normalize_ref(m.group(1))
                                reason = pending.pop(ref, None)
                                if reason is None:
                                    continue
                                # Bevar innrykk fra original-linjen
                                indent = line[:len(line) - len(line.lstrip())]
                                out.write(
                                    indent
                                    + b"<!-- ADVARSEL: Referert fil ble ikke "
                                      b"funnet eller lot seg ikke lese: "
                                    + ref.encode("utf-8", errors="replace")
                                    + b" (aarsak: "
                                    + reason.encode("utf-8", errors="replace")
                                    + b") -->\n")
                                n_here += 1
                                break
                        out.write(line)
                out.commit = n_here > 0
        except (OSError, MemoryError) as exc:
            w(f"  Kunne ikke skrive annotert XML {xml_sti}: {_exc_text(exc)}",
              "warn")
            continue
        n_annotated += n_here

    return n_annotated


def _prepatch_external_refs(
        table_xml_map: dict[str, str],
        extract_dir: Path,
        ext_ref_map: dict[str, str],
        w,
        stats: "dict | None" = None) -> None:
    """
    Erstatt eksterne file-stier med nye interne stier i tableX.xml-filene,
    FØR _convert_all kjøres.

    Dette normaliserer f.eks. file="../../external/record.bin" til
    file="content/schema1/table3/ext_lob/record.bin" slik at standard
    _patch_all_xml og _patch_line_with_digest håndterer resten via
    full-sti-logikken (starter med "content/").

    Tabellfilene leses og skrives i biter (xml_stream.replace_file_refs) og
    byttes inn i ett trinn. Bare file=-attributter endres.
    """
    for xml_sti in table_xml_map.values():
        xml_path = extract_dir / xml_sti
        if not xml_path.exists():
            continue
        try:
            replaced = xml_stream.replace_file_refs(xml_path, ext_ref_map)
        except (OSError, MemoryError) as exc:
            w(f"  [FEIL] Pre-patch av eksterne referanser feilet for {xml_sti}: "
              f"{_exc_text(exc)}", "feil")
            _note_table_problem(
                stats, xml_sti,
                f"eksterne filreferanser ble ikke rettet ({_exc_text(exc)})")
            continue
        for orig in replaced:
            w(f"  Pre-patch ekstern ref: '{orig}' → '{ext_ref_map[orig]}' "
              f"i {xml_sti}", "info")


# ── Hoved-operasjon ───────────────────────────────────────────────────────────

class BlobConvertOperation(BaseOperation):
    """
    Konverterer .bin/.txt-filer og inline NBLOB/NCLOB i SIARD til PDF/A.

    Ytelsesarkitektur:
    - extractall() til tmpdir for rask sekvensiell utpakking
    - Deteksjon parallelt med ThreadPoolExecutor
    - LibreOffice i batch-modus: én LO-oppstart konverterer N filer
    - Ny SIARD pakkes fra filsystem
    """
    operation_id    = "blob_convert"
    label           = "BLOB Konverter til PDF/A"
    description     = (
        "Konverterer .bin/.txt-filer og inline NBLOB/NCLOB til riktige filtyper "
        "og PDF/A. Bruker batch-konvertering for høy ytelse."
    )
    category        = "Innhold"
    status          = 2
    produces_siard  = True
    requires_unpack = True
    modifies_content = True
    premis_event_type  = "Migration"
    premis_event_label = "formatkonvertering"

    def premis_detail(self, result, ctx) -> str:
        """Ta med LOB-kolonner som ble omtypet CLOB → BLOB.

        Konvertering av tegn-LOB-innhold til PDF/A endrer kolonnens
        faktiske innhold fra tegndata til binærdata; typeendringen er en
        direkte følge av konverteringen og hører hjemme i samme event.
        """
        parts = []
        data = result.data or {}
        n_conv = data.get("konvertert") or data.get("converted") or 0
        if n_conv:
            parts.append(f"{n_conv} LOB-fil(er) konvertert til PDF/A")
        gp = data.get("gs_postprocess") or {}
        if gp.get("files"):
            parts.append(
                f"{gp['files']} PDF-fil(er) etterbehandlet med Ghostscript "
                f"{gp.get('gs_version', '')} for mindre lagringsplass "
                f"({_fnum(gp['before'])} → {_fnum(gp['after'])} byte; "
                + ("JPEG-omkoding av bilder tillatt (tapsbeheftet)" if gp.get("allow_jpeg")
                   else "bilder uten tapsbeheftet komprimering")
                + "; tekst, sidetall og utseende kontrollert"
                + (f"; {gp['became_pdfa']} gjort om til PDF/A" if gp.get("became_pdfa") else "")
                + "; signerte PDF-er ikke rørt)")
        details = data.get("lob_type_details") or []
        if details:
            parts.append(
                f"{len(details)} LOB-kolonne(r) omtypet til "
                f"BINARY LARGE OBJECT fordi innholdet nå er binært "
                f"(<typeOriginal> bevart): " + "; ".join(details))
        repairs = data.get("lob_ref_repairs") or []
        if repairs:
            parts.append(
                "file=-referanser pekt tilbake på eksisterende originalfil "
                "(ikke konvertert): " + "; ".join(repairs))
        return "; ".join(parts) or "formatkonvertering utført"
    default_params = {
        "output_suffix":        "_konvertert",
        "libreoffice_bin":      "soffice",
        "lo_timeout":           300,
        "skip_existing_pdf":    True,
        "dry_run":              False,
        "temp_dir":             "",
        "pdfa_version":         _PDFA_DEFAULT,
        # Outlook-e-post (.msg) → én PDF/A: meldingshode + tekst + vedlegg.
        # PDF/A-2b, eller PDF/A-3 med innebygd original når pdfa_version er PDF/A-3.
        "convert_msg":          True,
        # Ghostscript-etterbehandling av PDF/A fra LibreOffice: «spør» (test på
        # utvalg + dialog), «Alltid» eller «Av» (standard). Uten Ghostscript:
        # ingenting. Eldre lagrede verdier «ja»/«nei» godtas fortsatt.
        "gs_postprocess":       "Av",
        "gs_sample_size":       10,
        # Tilvalg: la Ghostscript kode bilder om til JPEG (tapsbeheftet, større
        # besparelse). Av som standard — bilder lagres da tapsfritt.
        "gs_allow_jpeg":        False,
    }

    # Så lenge kan LibreOffice stå stille (ingen CPU-bruk, ingen ny PDF) midt i
    # en batch før batchen avbrytes og fila den sto på, kjøres alene til slutt.
    _LO_BATCH_IDLE = 30

    @staticmethod
    def _user_stopped() -> bool:
        """Overstyres i run() — stoppet brukeren kjøringen?"""
        return False

    def run(self, ctx: WorkflowContext) -> OperationResult:
        log = ctx.metadata.get("file_logger")
        pcb = ctx.metadata.get("progress_cb")
        # Lengde/MD5 for konverterte filer — registreres når de skrives (se _DigestCache)
        self._digest_cache = _DigestCache()

        # Les parallellitet og batch fra globale innstillinger (config.json)
        from settings import get_config as _get_cfg
        self.params["max_workers"]  = max(1, int(_get_cfg("max_workers",  4)  or 4))
        self.params["lo_batch_size"] = max(1, int(_get_cfg("lo_batch_size", 50) or 50))

        # DOM→streaming-terskel for inline-ekstraksjon (config, ellers RAM-auto)
        self._STREAM_INLINE_THRESHOLD = _get_stream_inline_threshold_bytes()

        # Normaliser øvrige int-parametere
        for _key in ("lo_timeout",):
            try:
                self.params[_key] = int(self.params[_key])
            except (ValueError, TypeError):
                self.params[_key] = self.default_params[_key]

        # Meldingsnivåer som vises i GUI-logg
        _GUI_LEVELS = {"step", "ok", "warn", "feil", "error"}
        # Prefiks som aldri sendes til GUI (for høy volum)
        _GUI_SKIP_PREFIX = (
            "    Bisect ",    # bisect-intern splitt-info
            "    Base64",     # per-fil deteksjon
            "    Pakket ut",  # per-fil deteksjon
            "    Enkeltfil forsøk",  # vises separat som warn
        )

        def w(msg, lvl="info"):
            if log:
                log.log(msg, lvl)
            # Send til GUI hvis nivå er relevant og ikke for detaljert
            if lvl in _GUI_LEVELS or lvl == "info":
                if not any(msg.startswith(p) for p in _GUI_SKIP_PREFIX):
                    progress("log", msg=msg, level=lvl)

        def progress(event, **kw):
            if pcb:
                pcb(event, **kw)

        # Hent pause/stopp Events (trådsikre)
        stop_ev  = ctx.metadata.get("stop_event",  threading.Event())
        # Brukerstopp (gui/app.py setter ctx.metadata["stopped"]) skilles fra
        # hjerteslagets stopp av hengende LibreOffice-batcher
        self._user_stopped = lambda: bool(ctx.metadata.get("stopped"))
        # Dialog for Ghostscript-etterbehandling (gui/app.py) — None uten GUI
        self._gs_ask_cb = ctx.metadata.get("ask_gs_postprocess_cb")
        # Ukjent filformat: spørsmål via GUI-callback (kan besvares fra mobilen)
        self._unknown_ask_cb = ctx.metadata.get("ask_unknown_format_cb")
        pause_ev = ctx.metadata.get("pause_event", threading.Event())

        # CSV-detaljlogg og feilogg per kjøring
        log_dir  = ctx.metadata.get("log_dir")   # satt av app.py via ctx
        csv_log  = None
        err_log  = None
        sf_log   = None
        if log_dir:
            siard_name = ctx.siard_path.stem if ctx.siard_path else "blob"
            csv_log = BlobCsvLogger(log_dir, siard_name)
            csv_log.__enter__()
            w(f"  CSV-logg: {csv_log.log_path}", "info")
            ctx.metadata["blob_csv_path"] = str(csv_log.log_path)
            err_log = ConversionErrorLogger(log_dir, siard_name)
            err_log.__enter__()
            # Siegfried-identifikasjonslogg — opprettes alltid, men slettes
            # automatisk hvis ingen rader skrives (når magic-bytes brukes).
            sf_log = SiegfriedIdLogger(log_dir, siard_name)
            sf_log.__enter__()
            # Koble logger til aktiv backend hvis Siegfried er valgt
            try:
                from siard_workflow.core.file_identifier import get_identifier
                ident = get_identifier()
                if getattr(ident, "name", "") == "siegfried":
                    ident.set_logger(sf_log)
                    w(f"  Siegfried-ID-logg: {sf_log.log_path}", "info")
            except Exception:
                pass

        if err_log is None:
            # Uten loggmappe: registeret holdes i minnet (til kjørerapporten)
            err_log = ConversionErrorLogger(None)
            err_log.__enter__()

        w("=" * 56)
        w("  BLOB-KONVERTERING", "step")
        w("=" * 56)

        # ── Resume-sjekkpunkt ─────────────────────────────────────────────────
        # Finn evt. uferdig kjøring fra forrige gang.  Finnes resume-filen betyr
        # det at forrige kjøring ble avbrutt.  Ferdig-settet lastes inn og sendes
        # via ctx.metadata slik at _process_pipeline / _process kan filtrere
        # all_blobs.  Finnes den ikke, opprettes den nå (ny kjøring).
        # Progresjonsfila (core/blob_progress.py) gjelder bare i pipeline-modus:
        # da jobbes det i samme utpakkede mappe, og ferdige filer ligger der
        # allerede konvertert. Uten pipeline pakkes kilden ut på nytt hver gang.
        _resume_json = None   # gammel resume-fil (før progresjonsfila) — ryddes
        _done_set: set[str] = set()
        self._blob_progress = None
        self._resumed_refs: dict = {}
        _pipe_dir = getattr(ctx, "extracted_path", None)
        # Urørte LOB-filer får ikke lengde/MD5 beregnet på nytt (se
        # _UnchangedLobs). Settes når det er sikkert hvilke filer som er urørt.
        self._unchanged_lobs = None
        if log_dir:
            _stem_r = ctx.siard_path.stem if ctx.siard_path else "blob"
            _resume_json = _resume_json_path(log_dir, _stem_r)
            if _resume_json.exists():
                try:
                    _resume_json.unlink()
                except Exception:
                    pass
        if log_dir and _pipe_dir and Path(_pipe_dir).is_dir():
            _bp = BlobProgress(
                progress_path(log_dir, ctx.siard_path.stem if ctx.siard_path else "blob"),
                Path(_pipe_dir),
                {"standardize_bin_ext": _get_standardize_bin_ext(),
                 "dbptk_lob_names": bool(_dbptk_names_enabled())})
            _bp_existed = _bp.path.exists()
            _n_prev = _bp.load()
            # Når ble steget FØRST startet på denne utpakkede mappa? En fil
            # endret før det er urørt av alle kjøringer av steget. Etter et
            # avbrudd gjelder tidspunktet fra progresjonsfila; mangler det
            # (eldre fil, eller fila kunne ikke brukes), regnes ingen filer
            # som urørte og alt beregnes som før.
            if not _bp_existed or _bp.other_folder:
                _started_ns = _fs_clock_ns(_pipe_dir)   # ny mappe: steget starter nå
            elif _bp.started_ns and not _bp.discarded_reason:
                _started_ns = _bp.started_ns
            else:
                _started_ns = None
            if _n_prev:
                _done_set = set(_bp.done)
                self._resumed_refs = _bp.resumed_refs()
                w(f"  Fortsetter der forrige kjøring stoppet: {_fnum(_n_prev)} filer er "
                  f"allerede behandlet og hoppes over ({_bp.path.name})", "info")
            elif _bp.discarded_reason:
                w(f"  Progresjonsfil fra forrige kjøring brukes ikke "
                  f"({_bp.discarded_reason}) — starter på nytt", "warn")
            try:
                _bp.open(append=bool(_n_prev))
                self._blob_progress = _bp
                if _started_ns:
                    if not _n_prev:
                        _bp.record_started(_started_ns)   # ny fil — tidspunktet følger med
                    self._unchanged_lobs = _UnchangedLobs(_started_ns)
                if csv_log is not None:
                    csv_log.on_write = _bp.record_done
            except Exception as exc:
                w(f"  Advarsel: progresjonsfil kan ikke skrives ({exc}) — "
                  f"steget kan ikke fortsettes etter et avbrudd", "warn")
        ctx.metadata["_blob_resume_done"] = _done_set
        if self._blob_progress is not None:
            ctx.metadata["blob_progress_file"] = str(self._blob_progress.path)
        # Siegfried-resultater lagres fortløpende her, så en ny kjøring etter et
        # avbrudd slipper å skanne uendrede filer på nytt (slettes når steget
        # fullfører)
        self._sf_cache_file = (_sf_cache_path(log_dir, ctx.siard_path.stem
                                              if ctx.siard_path else "blob")
                               if log_dir else None)
        self._sf_source_key = _siard_source_key(ctx.siard_path)
        if self._blob_progress is not None and self._sf_cache_file:
            # Ryddes av app.py når «Pakk sammen SIARD» har lykkes
            ctx.metadata["blob_sf_cache_file"] = str(self._sf_cache_file)
        # Identifikasjonslogger fra tidligere kjøringer av samme uttrekk (også fra
        # før den varige cachen fantes) — gjenbrukes for uendrede filer
        self._sf_id_logs = []
        if log_dir:
            _stem = ctx.siard_path.stem if ctx.siard_path else "blob"
            _current = sf_log.log_path if sf_log else None
            try:
                self._sf_id_logs = [
                    p for p in Path(log_dir).glob(
                        f"{glob.escape(_stem)}_*_siegfried_identifikasjon.log")
                    if p != _current and re.fullmatch(
                        re.escape(_stem) + r"_\d{8}_\d{6}_siegfried_identifikasjon\.log",
                        p.name)]
            except Exception:
                self._sf_id_logs = []

        # Pipeline-modus: ikke produser ny SIARD — RepackSiard tar seg av det
        pipeline_mode = bool(
            getattr(ctx, "extracted_path", None)
            and ctx.extracted_path.is_dir())
        if pipeline_mode:
            w("  Pipeline-modus: ingen ny SIARD-fil — repakking via 'Pakk sammen SIARD'",
              "info")
            self.produces_siard = False
        else:
            self.produces_siard = True

        lo_bin = _find_libreoffice(self.params["libreoffice_bin"])
        if not lo_bin:
            msg = "LibreOffice ikke funnet — installer fra https://www.libreoffice.org"
            w(f"  FEIL: {msg}", "feil")
            return self._fail(msg)
        w(f"  LibreOffice : {lo_bin}", "info")
        w(f"  Tråder      : {self.params['max_workers']}", "info")
        w(f"  Batch-størr : {self.params['lo_batch_size']} filer/batch", "info")

        src_path = ctx.siard_path
        dst_path = src_path.with_name(
            src_path.stem + self.params["output_suffix"] + src_path.suffix)

        # Alternativt lagringssted satt av GUI preflight (lite plass ved kilde-fil)
        output_dir_override = ctx.metadata.get("output_dir_override", "").strip() \
            if hasattr(ctx, "metadata") else ""
        if output_dir_override:
            dst_path = Path(output_dir_override) / dst_path.name
            w(f"  Output-mappe: {dst_path.parent}  (alternativt lagringssted)", "info")

        # Pipeline-modus: «Pakk sammen SIARD» bestemmer navnet — ikke vis en
        # destinasjon her som kan avvike (f.eks. _konvertert_4.siard).
        dst_path = self._resolve_dst_path(
            dst_path, w if not getattr(ctx, "extracted_path", None) else (lambda *a, **k: None))

        # Velg temp-mappe: global (fra ctx), ellers finn beste disk automatisk
        td = ctx.metadata.get("temp_dir", "").strip() if hasattr(ctx, "metadata") else ""
        if not td:
            td = self.params.get("temp_dir", "").strip()  # bakoverkompatibilitet
        if td:
            temp_root = Path(td)
            if not temp_root.exists():
                try:
                    temp_root.mkdir(parents=True, exist_ok=True)
                except Exception as exc:
                    w(f"  Advarsel: kan ikke bruke temp_dir={temp_root}, "
                      f"faller tilbake til automatisk valg: {exc}", "warn")
                    temp_root = None
        else:
            temp_root = None

        if temp_root is None:
            try:
                from disk_selector import best_temp_disk, get_disk_candidates, format_bytes
                candidates = get_disk_candidates()
                temp_root  = best_temp_disk(siard_path=src_path)
                w(f"  Temp-disk (auto): {temp_root}", "info")
                if candidates:
                    for c in candidates:
                        w(f"    {'→' if c['path'] == temp_root else ' '} "
                          f"{c['label']}", "info")
            except Exception:
                temp_root = src_path.parent
                w(f"  Temp-disk (fallback SIARD-mappe): {temp_root}", "info")

        w(f"  Temp-mappe  : {temp_root}", "info")

        stats = {
            "detected": 0, "converted": 0, "kept": 0,
            "failed": 0, "xml_updated": 0, "inline_extracted": 0,
        }

        try:
            self._process(ctx, src_path, dst_path, stats, w, progress,
                          lo_bin, stop_ev, pause_ev, csv_log, temp_root,
                          err_log=err_log)
        except Exception as exc:
            import traceback
            if isinstance(exc, LibreOfficeUnavailable):
                w(f"  {exc}", "feil")          # allerede forklart — ingen traceback
            else:
                w(f"  Uventet feil: {exc}\n{traceback.format_exc()}", "feil")
            progress("finish", stats=stats)
            if csv_log:
                csv_log.__exit__(None, None, None)
            if err_log:
                err_log.__exit__(None, None, None)
            if sf_log:
                sf_log.__exit__(None, None, None)
            if getattr(self, "_blob_progress", None) is not None:
                self._blob_progress.close()   # beholdes — neste kjøring fortsetter
            return self._fail(str(exc))
        finally:
            if csv_log:
                try:
                    csv_log.__exit__(None, None, None)
                except Exception:
                    pass
            if err_log:
                try:
                    err_log.__exit__(None, None, None)
                    if err_log.log_path and err_log.count > 0:
                        w(f"  Liste over filer som ikke ble konvertert "
                          f"({err_log.count} fil(er)): {err_log.log_path}", "info")
                        w(f"  Samme liste som regneark: {err_log.csv_path}", "info")
                except Exception:
                    pass
            if sf_log:
                try:
                    sf_log.__exit__(None, None, None)
                    if sf_log.log_path and sf_log.count > 0:
                        w(f"  Siegfried-ID-logg ({sf_log.count} filer): "
                          f"{sf_log.log_path}", "info")
                except Exception:
                    pass

        w("  OPPSUMMERING:", "step")
        STAT_LABELS = {
            "identified":         "Identifisert (alle LOB-filer)",
            "detected":           "Behandlet av LibreOffice",
            "converted":          "Konvertert til PDF/A",
            "kept":               "Beholdt originalformat",
            "failed":             "Konvertering feilet",
            "msg_converted":      "E-post (MSG/EML) → PDF/A",
            "msg_signed_zip":     "  herav ZIP m/ signert PDF",
            "extens_png":         "Extens-bilde (DIB) → PNG",
            "xml_updated":        "XML-noder oppdatert",
            "inline_extracted":   "Inline NBLOB/NCLOB",
            "inline_name_collisions": "  herav nytt navn (navnet fantes)",
            "name_conflicts":     "Ikke konvertert: navnekonflikt",
            "missing_blob_refs":  "Manglende blob-refs i XML",
            "lob_columns_retyped": "LOB-kolonner omtypet til BLOB",
        }
        # Detaljlister vises som egne linjer (kun når de har innhold)
        DETAIL_LISTS = {"lob_type_details": "Omtypet", "lob_ref_repairs": "Referanse rettet"}
        for k, v in stats.items():
            if k in DETAIL_LISTS or isinstance(v, (list, dict)):
                continue
            if k == "lob_columns_retyped" and not v:
                continue
            label = STAT_LABELS.get(k, k)
            if k == "converted" and v:
                lvl = "ok"
            elif k in ("failed", "missing_blob_refs") and v:
                lvl = "warn"
            else:
                lvl = "info"
            w(f"    {label:<28} {v}", lvl)
        for k, title in DETAIL_LISTS.items():
            for item in stats.get(k) or []:
                w(f"    {title}: {item}", "info")
        # Tabellfiler som ikke ble fullstendig behandlet — skal ikke kunne overses
        _unchecked = stats.get("tables_unchecked") or []
        if _unchecked:
            w(f"    AVVIK: {len(_unchecked)} tabellfil(er) ble ikke fullstendig "
              f"behandlet og må følges opp:", "feil")
            for item in _unchecked:
                w(f"      • {item}", "feil")
        # Filer som ikke ble konvertert — per årsak
        if err_log is not None:
            fs = err_log.summary()
            stats["failure_summary"] = fs
            if fs["total"]:
                _kept_keys = set(fs.get("kept_keys") or ())
                _n = lambda v: f"{_fnum(v)}".replace(",", " ")
                if fs.get("failed_total"):
                    w(f"  FEILET — bør følges opp: {_n(fs['failed_total'])} fil(er)", "warn")
                    for key, n in fs["counts"].items():
                        if key not in _kept_keys:
                            w(f"    {fs['labels'][key]:<40} {_n(n)}", "warn")
                    _ident = (fs.get("identical") or {}).get("text")
                    if _ident:
                        w(f"    Like filer: {_ident}", "warn")
                if fs.get("kept_total"):
                    w(f"  Beholdt uendret etter regelen (ikke feil): "
                      f"{_n(fs['kept_total'])} fil(er)", "info")
                    for key, n in fs["counts"].items():
                        if key in _kept_keys:
                            w(f"    {fs['labels'][key]:<40} {_n(n)}", "info")
        _pipeline = bool(getattr(ctx, "extracted_path", None))
        if not self.params["dry_run"]:
            if _pipeline:
                w("    Ny SIARD lages av «Pakk sammen SIARD» (navnet står der)", "info")
            else:
                w(f"    Ny SIARD: {dst_path}", "ok")
        w("=" * 56)

        progress("finish", stats=stats)

        _bp = getattr(self, "_blob_progress", None)
        _n_resumed = len(ctx.metadata.get("_blob_resume_done") or ())
        if _bp is not None:
            if _n_resumed:
                # Fortsatt kjøring: tallene for hele konverteringen, ikke bare
                # restkjøringen, i rapporten
                stats["this_run"] = {k: v for k, v in stats.items()
                                     if isinstance(v, int) and not isinstance(v, bool)}
                _tot = _bp.total_stats(stats["this_run"])
                _bp.record_stats(stats["this_run"])
                stats.update(_tot)
                stats["resumed_files"] = _n_resumed
                stats["runs_combined"] = len(_bp.prior_stats) + 1
                w(f"  Samlet over {stats['runs_combined']} kjøringer: "
                  f"{_fnum(stats.get('converted', 0))} konvertert, "
                  f"{_fnum(stats.get('kept', 0))} beholdt, {_fnum(stats.get('failed', 0))} feil", "info")
            else:
                _bp.record_stats({k: v for k, v in stats.items()
                                  if isinstance(v, int) and not isinstance(v, bool)})
            _bp.close()

        # Stoppet av bruker: steget er AVBRUTT, ikke fullført. Progresjonsfila
        # og Siegfried-cachen beholdes, så neste kjøring fortsetter der det
        # stoppet.
        if stop_ev.is_set():
            w("  BLOB-konverteringen ble avbrutt — kjør arbeidsflyten igjen for å "
              "fortsette der den stoppet", "warn")
            return OperationResult(
                operation_id=self.operation_id, success=False,
                data={**stats, "interrupted": True},
                message=(f"Avbrutt — {stats['converted']} konvertert så langt; "
                         f"fortsetter ved neste kjøring"))

        # Fullført. I pipeline-modus beholdes progresjonsfila og Siegfried-cachen
        # til «Pakk sammen SIARD» har lykkes (app.py rydder): må steget kjøres på
        # nytt før det (f.eks. fordi HEX ble kjørt på nytt), tar det bare nye filer.
        if _bp is None:
            for _cp in (getattr(self, "_sf_cache_file", None),):
                if _cp and _cp.exists():
                    try:
                        _cp.unlink()
                    except Exception:
                        pass

        return self._ok(
            data={**stats, "output_path": str(dst_path)},
            message=(f"{stats['converted']} konvertert, {stats['kept']} beholdt, "
                     f"{stats['inline_extracted']} inline, {stats['failed']} feil"))

    # ── Pipeline-prosessering (utpakket filsystem) ────────────────────────────

    def _process_pipeline(self, ctx, extract_dir: Path,
                          stats: dict, w, progress,
                          lo_bin: str,
                          stop_ev: threading.Event,
                          pause_ev: threading.Event,
                          csv_log=None,
                          err_log=None) -> None:
        """
        Pipeline-modus: kjem rett inn i prosessering-fasene uten å pakke ut
        eller pakke inn ZIP. extract_dir er allerede utpakket av
        UnpackSiardOperation. Repacking gjøres av RepackSiardOperation.
        """
        # scan, inline, deteksjon, konvertering, patch XML (ingen utpakking/repakking)
        PHASES = 5

        def phase(n, label):
            progress("phase", phase=n, total_phases=PHASES, label=label)

        # Radene i fremdriftspanelet for denne flyten (ellers vises standard-
        # tekstene for 6-fase-flyten til hver fase starter)
        progress("phase_plan", labels=[
            "Skanner utpakket filsystem", "Inline-ekstraksjon",
            "Detekterer filer", "Konverterer filer", "Oppdaterer tableX.xml"])

        schema_re = re.compile(r"^schema\d+$", re.IGNORECASE)
        table_re  = re.compile(r"^table\d+$",  re.IGNORECASE)

        # ── Fase 1: Skann filsystemet ─────────────────────────────────────────
        phase(1, "Skanner utpakket filsystem")

        # Versjondeteksjon
        metadata_xml = extract_dir / "header" / "metadata.xml"
        src_version  = "2.1"
        if metadata_xml.exists():
            try:
                src_version = detect_siard_version(metadata_xml.read_bytes())
            except Exception:
                pass
        target_version = get_target_siard_version()
        w(f"  Kilde SIARD: {src_version}  →  Mål SIARD: {target_version}", "info")

        _scan_t0 = time.monotonic()
        _scan_last = {"gui": _scan_t0, "log": _scan_t0}

        def _scan_tick(n_files: int) -> None:
            # Antallet er ukjent til listingen er ferdig — vis hvor langt den er kommet
            now = time.monotonic()
            if now - _scan_last["gui"] >= 1.0:
                _scan_last["gui"] = now
                progress("phase_progress", done=0, total=0,
                         text=f"Lister filer: {_fnum(n_files)} funnet")
            if now - _scan_last["log"] >= 60:
                _scan_last["log"] = now
                w(f"    Lister filer: {_fnum(n_files)} funnet så langt "
                  f"({int(now - _scan_t0) // 60} min) …", "info")

        table_blobs, table_xml_map = _scan_content_tree(extract_dir, _scan_tick)

        all_blobs = [p for paths in table_blobs.values() for p in paths]

        # Supplerer med blob-er referert i tableX.xml men ikke funnet av skannen
        # (intern full-sti / DBPT-format, eller eksternt lagrede blobs)
        _xml_extra, _ext_ref_map, _missing_refs, _ref_fmt = _collect_external_blobs(
            table_xml_map, extract_dir, ctx.siard_path.parent,
            all_blobs, table_blobs, w, siard_path=ctx.siard_path, stats=stats)
        if _xml_extra:
            all_blobs.extend(_xml_extra)
        if _ext_ref_map:
            _prepatch_external_refs(table_xml_map, extract_dir, _ext_ref_map, w,
                                    stats=stats)
        # Rapporter og annoter manglende referanser
        if err_log is not None:
            err_log.attach_siard(extract_dir)
        self._report_missing_refs(_missing_refs, extract_dir,
                                    stats, w, err_log)
        self._report_ref_format_counts(_ref_fmt, w)

        ext_counts: dict = {}
        for p in all_blobs:
            e = PurePosixPath(p).suffix.lstrip(".").lower() or "ingen"
            ext_counts[e] = ext_counts.get(e, 0) + 1
        ext_summary = ", ".join(
            f"{n}×.{e}" for e, n in sorted(ext_counts.items(), key=lambda x: -x[1]))
        w(f"  Fant: {_fnum(len(all_blobs))} blob-filer ({ext_summary}), "
          f"{len(table_xml_map)} tableX.xml", "info")
        progress("phase_done")

        # ── Fase 2: Inline NBLOB/NCLOB ───────────────────────────────────────
        inline_new: dict = {}
        xml_pre:    dict = {}
        col_meta:   dict = {}
        lob_type_map: dict = {}

        if self.params.get("extract_inline"):
            phase(2, "Ekstraherer inline NBLOB/NCLOB")
            col_meta = _read_col_metadata(metadata_xml) if metadata_xml.exists() else {}
            lob_cols = {k: v["lob_cols"] for k, v in col_meta.items()}

            # Store tableX.xml leses i biter fra disk — si fra hvilke
            self._log_streamed_tables(table_xml_map, extract_dir, w)

            for table_key, xml_sti in table_xml_map.items():
                xml_file = extract_dir / xml_sti
                if not xml_file.exists():
                    continue
                try:
                    # None = fila leses i biter fra disk (stor, eller får ikke
                    # plass i minnet) — tabellen hoppes ikke over
                    xml_bytes = self._read_table_xml(xml_file, xml_sti, w)
                except Exception as exc:
                    w(f"  FEIL les {xml_sti}: {_exc_text(exc)}", "feil")
                    _note_table_problem(
                        stats, xml_sti,
                        f"inline-innhold ble ikke kontrollert ({_exc_text(exc)})")
                    continue
                patched, new_files, n = self._extract_inline(
                    xml_bytes, xml_sti, table_key, stats, w, lob_cols=lob_cols,
                    xml_path=xml_file, extract_dir=extract_dir, progress=progress)
                if n > 0:
                    if patched is not None:
                        # DOM-vei: patchet XML i minne + LOB-bytes å skrive
                        xml_pre[xml_sti] = patched
                        inline_new.update(new_files)
                        for lob_sti, lob_data in new_files.items():
                            lob_path = extract_dir / lob_sti
                            lob_path.parent.mkdir(parents=True, exist_ok=True)
                            lob_path.write_bytes(lob_data)
                    else:
                        # Streaming-vei: XML + LOB-er allerede skrevet til disk;
                        # new_files er en liste med lob-stier (kun for all_blobs).
                        for lob_sti in new_files:
                            inline_new[lob_sti] = None
                    w(f"  {table_key}: {n} inline ekstrahert", "ok")

            # Oppdater all_blobs etter inline-ekstraksjon
            if inline_new:
                for lob_sti in inline_new:
                    rel_parts = PurePosixPath(lob_sti).parts
                    if (len(rel_parts) >= 4
                            and schema_re.match(rel_parts[1])
                            and table_re.match(rel_parts[2])):
                        table_key = f"{rel_parts[1]}/{rel_parts[2]}"
                        table_blobs[table_key].append(lob_sti)
                        all_blobs.append(lob_sti)

            # Filtype-hints
            xml_type_hints: dict = {}
            for table_key, xml_sti in table_xml_map.items():
                xml_file = extract_dir / xml_sti
                if not xml_file.exists():
                    continue
                blob_list = table_blobs.get(table_key, [])
                if not blob_list:
                    continue   # ingen LOB-filer i tabellen — ingenting å lese
                hints = _build_type_hints_from_xml(
                    xml_file, blob_list,
                    tick=self._table_tick(progress, w, xml_file, xml_sti,
                                          "leser filtype fra tabellen"))
                if hints:
                    xml_type_hints.update(hints)
                col_map = _build_lob_type_col_map(xml_file, blob_list)
                if col_map:
                    lob_type_map[table_key] = col_map
            progress("phase_done")
        else:
            inline_new = {}
            xml_pre    = {}
            xml_type_hints = {}
            phase(2, "Inline-ekstraksjon hoppet over")
            progress("phase_done")

        # ── WPT/RTF inline-skann (alltid aktiv) ──────────────────────────────
        # Detekterer og ekstraherer inline WPT/RTF-innhold i <cN>-noder
        # uavhengig av 'extract_inline'-parameteren, som et supplement/fallback.
        # Les col_meta hvis den ikke allerede er lest (extract_inline=False-tilfelle)
        if not col_meta and metadata_xml.exists():
            col_meta = _read_col_metadata(metadata_xml)
        _wpt_lob_cols = {k: v["lob_cols"] for k, v in col_meta.items()}

        _wpt_scan_total = 0
        for table_key_wpt, xml_sti_wpt in table_xml_map.items():
            if xml_sti_wpt in xml_pre:
                continue   # allerede behandlet av extract_inline-fasen
            xml_file_wpt = extract_dir / xml_sti_wpt
            if not xml_file_wpt.exists():
                continue
            try:
                # Rask pre-sjekk: finnes inline RTF i fila? Søkes i biter fra
                # disk (ingen parsing, ingen kopi av fila i minnet)
                if not xml_stream.contains_ci(xml_file_wpt, b"\\u005crtf1"):
                    continue
                xml_bytes_wpt = self._read_table_xml(xml_file_wpt, xml_sti_wpt, w)
            except Exception as exc:
                w(f"  FEIL les {xml_sti_wpt}: {_exc_text(exc)}", "feil")
                _note_table_problem(
                    stats, xml_sti_wpt,
                    f"inline WPT/RTF ble ikke kontrollert ({_exc_text(exc)})")
                continue
            w(f"  Fant inline WPT/RTF i {xml_sti_wpt} — ekstraherer ...", "info")
            patched_wpt, new_files_wpt, n_wpt = self._extract_inline(
                xml_bytes_wpt, xml_sti_wpt, table_key_wpt, stats, w,
                lob_cols=_wpt_lob_cols,  # faktiske lob_cols — korrekt lobFolder
                xml_path=xml_file_wpt, extract_dir=extract_dir, progress=progress)
            if n_wpt > 0:
                if patched_wpt is not None:
                    xml_pre[xml_sti_wpt] = patched_wpt
                    inline_new.update(new_files_wpt)
                    for lob_sti_wpt, lob_data_wpt in new_files_wpt.items():
                        lob_path_wpt = extract_dir / lob_sti_wpt
                        lob_path_wpt.parent.mkdir(parents=True, exist_ok=True)
                        lob_path_wpt.write_bytes(lob_data_wpt)
                    _wpt_stis = list(new_files_wpt.keys())
                else:
                    # Streaming: XML + LOB-er allerede på disk; liste av stier
                    _wpt_stis = new_files_wpt
                    for _s in _wpt_stis:
                        inline_new[_s] = None
                for lob_sti_wpt in _wpt_stis:
                    # Registrer i table_blobs/all_blobs for konvertering
                    rel_parts_wpt = PurePosixPath(lob_sti_wpt).parts
                    if (len(rel_parts_wpt) >= 4
                            and schema_re.match(rel_parts_wpt[1])
                            and table_re.match(rel_parts_wpt[2])):
                        tk_wpt = f"{rel_parts_wpt[1]}/{rel_parts_wpt[2]}"
                        table_blobs[tk_wpt].append(lob_sti_wpt)
                        all_blobs.append(lob_sti_wpt)
                _wpt_scan_total += n_wpt
                w(f"  {table_key_wpt}: {n_wpt} WPT/RTF inline ekstrahert", "ok")
            else:
                w(f"  ADVARSEL: Fant \\u005crtf1 i {xml_sti_wpt} "
                  f"men ekstraherte 0 elementer — sjekk log", "warn")
        if _wpt_scan_total > 0:
            w(f"  WPT/RTF inline totalt: {_wpt_scan_total} ekstrahert", "ok")

        if stop_ev.is_set():
            w("  Avbrutt av bruker", "warn")
            progress("aborted", stats=dict(stats))
            return

        # ── Resume-filtrering ─────────────────────────────────────────────────
        _done = ctx.metadata.get("_blob_resume_done", set())
        if _done:
            _before = len(all_blobs)
            all_blobs = [z for z in all_blobs if z not in _done]
            w(f"  Resume: {_fnum(_before - len(all_blobs))} allerede behandlet hoppet over, "
              f"{_fnum(len(all_blobs))} gjenstår", "info")

        # ── Fase 3 og 4: Detekter og konverter blob-filer ─────────────────────
        total = len(all_blobs)
        # Skrives også til progresjonsfila, så XML-en kan rettes for filer
        # konvertert før et avbrudd
        _pipeline_creg: dict = PersistentRegistry(getattr(self, "_blob_progress", None))
        _pipeline_creg_lock = threading.Lock()
        if total == 0:
            w("  Ingen blob-filer å behandle", "info")
            phase(3, "Deteksjon hoppet over (ingen blobs)")
            phase(4, "Konvertering hoppet over (ingen blobs)")
            progress("phase_done")
        else:
            progress("init", total=total)
            self._convert_all(
                all_blobs, extract_dir, stats, w, progress,
                lo_bin, stop_ev, pause_ev, csv_log,
                xml_type_hints=xml_type_hints,
                err_log=err_log,
                conversion_registry=_pipeline_creg,
                creg_lock=_pipeline_creg_lock,
                total_phases=PHASES)   # fase 3 og 4 sendes av _convert_all_run
            progress("phase_done")

        if stop_ev.is_set():
            w("  Konvertering avbrutt av bruker", "warn")
            progress("aborted", stats=dict(stats))
            return

        # ── Fase 5: Patch tableX.xml ──────────────────────────────────────────
        phase(5, "Oppdaterer tableX.xml")
        self._patch_all_xml(
            table_xml_map, table_blobs, extract_dir,
            inline_new, xml_pre, stats, w, progress,
            lob_type_map=lob_type_map,
            col_meta=col_meta,
            conversion_registry=_pipeline_creg)

        # LOB-kolonner som nå inneholder binærdata må også deklareres som
        # binære — ellers krasjer DBPTK-innlastingen (se lob_column_types).
        _lt = reconcile_lob_column_types(extract_dir, w)
        stats["lob_columns_retyped"] = _lt["columns_retyped"]
        stats["lob_type_details"] = _lt["retype_details"]
        stats["lob_ref_repairs"] = _lt["repair_details"]
        # Feiloversikten: rad, primærnøkkel og like filer (tabellfilene er nå oppdatert)
        self._enrich_failures(err_log, extract_dir, w)
        progress("phase_done")

        w("  Pipeline-modus: repakking overlates til 'Pakk sammen SIARD'.", "info")

    # ── Hoved-prosessering ────────────────────────────────────────────────────

    def _resolve_dst_path(self, dst_path: Path, w) -> Path:
        """Finn skrivbart filnavn — bruker faktisk filopprettelse, ikke os.access."""
        def _writable(p: Path) -> bool:
            try:
                with open(p, "ab"):
                    pass
                if p.exists() and p.stat().st_size == 0:
                    try: p.unlink()
                    except Exception: pass
                return True
            except (PermissionError, OSError):
                return False

        w(f"  Destinasjon: {dst_path}", "info")
        if _writable(dst_path):
            return dst_path
        stem, suffix, parent = dst_path.stem, dst_path.suffix, dst_path.parent
        for counter in range(1, 1000):
            candidate = parent / f"{stem}_{counter}{suffix}"
            if _writable(candidate):
                w(f"  OBS: {dst_path.name} ikke skrivbar — "
                  f"skriver til {candidate.name}", "warn")
                return candidate
        w(f"  FEIL: Fant ikke skrivbart filnavn — prøver {dst_path.name}", "feil")
        return dst_path

    def _process(self, ctx, src_path: Path, dst_path: Path,
                 stats: dict, w, progress,
                 lo_bin: str,
                 stop_ev: threading.Event,
                 pause_ev: threading.Event,
                 csv_log=None,
                 temp_root: Path = None,
                 err_log=None) -> None:

        # ── Pipeline-modus: utpakket mappe finnes allerede ───────────────────
        pre_dir = getattr(ctx, "extracted_path", None)
        if pre_dir is not None and pre_dir.is_dir():
            self._process_pipeline(
                ctx, pre_dir, stats, w, progress,
                lo_bin, stop_ev, pause_ev, csv_log, err_log)
            return

        PHASES = 6
        def phase(n, label):
            progress("phase", phase=n, total_phases=PHASES, label=label)

        schema_re = re.compile(r"^schema\d+$", re.IGNORECASE)
        table_re  = re.compile(r"^table\d+$",  re.IGNORECASE)

        # Bruk temp_root for tmpdir — unngår å fylle systemdisken
        with tempfile.TemporaryDirectory(dir=temp_root) as _tmpdir:
            tmpdir = Path(_tmpdir)

            # ── Fase 1: Skann ZIP ─────────────────────────────────────────────
            phase(1, "Skanner SIARD-arkiv")
            try:
                src_zip = zipfile.ZipFile(src_path, "r")
            except Exception as exc:
                raise RuntimeError(f"Kan ikke åpne SIARD: {exc}") from exc

            with src_zip:
                namelist = src_zip.namelist()

                # ── Versjondeteksjon ──────────────────────────────────────────
                _meta_name = next(
                    (n for n in namelist
                     if n.lower().endswith("header/metadata.xml")), None)
                src_version = "2.1"
                if _meta_name:
                    try:
                        src_version = detect_siard_version(
                            src_zip.read(_meta_name))
                    except Exception:
                        pass
                target_version = get_target_siard_version()
                w(f"  Kilde SIARD: {src_version}  →  "
                  f"Mål SIARD: {target_version}", "info")

                table_blobs:   dict[str, list[str]] = defaultdict(list)
                table_xml_map: dict[str, str]        = {}

                n_total_scan = len(namelist)
                SCAN_REPORT  = max(1, n_total_scan // 20)  # 5% intervaller
                for scan_i, name in enumerate(namelist, 1):
                    parts = PurePosixPath(name).parts
                    fname_lower = parts[-1].lower() if parts else ""
                    _c = len(parts) >= 1 and parts[0].lower() == "content"
                    # Standard SIARD: content/schemaX/tableX/...
                    _s = (_c and len(parts) >= 4
                          and schema_re.match(parts[1])
                          and table_re.match(parts[2]))
                    # No-schema SIARD: content/tableX/...
                    _t = (_c and not _s and len(parts) >= 3
                          and table_re.match(parts[1]))
                    if _s:
                        table_key = f"{parts[1]}/{parts[2]}"
                        if len(parts) == 4 and fname_lower.endswith(".xml"):
                            table_xml_map[table_key] = name
                        elif len(parts) >= 4:
                            if not fname_lower.endswith(".xml") and \
                               not fname_lower.endswith(".xsd"):
                                table_blobs[table_key].append(name)
                    elif _t:
                        table_key = f"{parts[1]}/{parts[1]}"
                        if len(parts) == 3 and fname_lower.endswith(".xml"):
                            table_xml_map[table_key] = name
                        elif len(parts) >= 3:
                            if not fname_lower.endswith(".xml") and \
                               not fname_lower.endswith(".xsd"):
                                table_blobs[table_key].append(name)
                    if scan_i % SCAN_REPORT == 0 or scan_i == n_total_scan:
                        progress("phase_progress",
                                 done=scan_i, total=n_total_scan)

                all_blobs = [p for paths in table_blobs.values() for p in paths]
                ext_counts: dict[str, int] = {}
                for p in all_blobs:
                    e = PurePosixPath(p).suffix.lstrip(".").lower() or "ingen"
                    ext_counts[e] = ext_counts.get(e, 0) + 1
                ext_summary = ", ".join(
                    f"{n}×.{e}" for e, n in sorted(ext_counts.items(), key=lambda x: -x[1]))
                w(f"  Fant: {_fnum(len(all_blobs))} blob-filer ({ext_summary}), "
                  f"{len(table_xml_map)} tableX.xml", "info")
                progress("phase_done")

                # ── Fase 2: Pakk ut SIARD til tmpdir ─────────────────────────
                phase(2, "Pakker ut filer til tmpdir")
                extract_dir = tmpdir / "extracted"
                extract_dir.mkdir()
                corrupt_in_zip: set[str] = set()

                n_total = len(namelist)
                n_done  = 0
                EXTRACT_REPORT = max(1, n_total // 40)  # ~2.5% intervaller
                for name in namelist:
                    try:
                        src_zip.extract(name, extract_dir)
                    except Exception as exc:
                        w(f"    [KORRUPT] {name}: {exc}", "feil")
                        progress("error", file=name, error=str(exc))
                        corrupt_in_zip.add(name)
                    n_done += 1
                    if n_done % EXTRACT_REPORT == 0 or n_done == n_total:
                        progress("phase_progress",
                                 done=n_done, total=n_total)
                w(f"  Utpakking fullfort: {_fnum(n_done)} filer", "info")
                # Alt som nå ligger i mappa er som i SIARD-fila. Filer steget
                # ikke skriver til etter dette, er urørt (se _UnchangedLobs).
                _ns = _fs_clock_ns(extract_dir)
                self._unchanged_lobs = _UnchangedLobs(_ns) if _ns else None

                progress("phase_done")

                # ── Fase 2b: Inline NBLOB/NCLOB ──────────────────────────────
                if self.params["extract_inline"]:
                    # Les metadata.xml for å finne LOB/MIME-kolonner per tabell
                    metadata_xml = extract_dir / "header" / "metadata.xml"
                    col_meta  = _read_col_metadata(metadata_xml)
                    lob_cols  = {k: v["lob_cols"] for k, v in col_meta.items()}
                    if lob_cols:
                        n_lob_tables = len(lob_cols)
                        n_lob_cols   = sum(len(v) for v in lob_cols.values())
                        n_mime_tables = sum(1 for v in col_meta.values() if v["mime_cols"])
                        w(f"  LOB-kolonner: {n_lob_cols} i {n_lob_tables} tabeller"
                          + (f", mimetype funnet i {n_mime_tables} tabeller" if n_mime_tables else ""),
                          "info")
                    else:
                        col_meta = {}
                        w("  metadata.xml ikke funnet — bruker kun INLINE_TAGS", "warn")

                    # ── Sjekk for inline HEX i LOB-kolonner ──────────────────
                    # Hvis det finnes HEX-felt som ikke er håndtert av
                    # extract_inline, må HexExtractOperation kjøres først.
                    hex_tables: list[str] = []
                    for table_key, xml_sti in table_xml_map.items():
                        xml_file = extract_dir / xml_sti
                        if not xml_file.exists():
                            continue
                        tbl_lob_cols = lob_cols.get(table_key, {})
                        if not tbl_lob_cols:
                            continue
                        # Les kun første 512 KB for rask sjekk
                        try:
                            with open(xml_file, "rb") as _sf:
                                sample = _sf.read(524288)
                            sample_str = sample.decode("utf-8", errors="replace")
                        except Exception:
                            continue
                        # Enkel heuristikk: lang hex-streng (>16 tegn) uten file=
                        hex_pattern = re.compile(
                            r"<c\d+>([0-9a-fA-F\s]{16,})</c\d+>")
                        if hex_pattern.search(sample_str):
                            hex_tables.append(table_key)

                    if hex_tables:
                        w("", "warn")
                        w("  ╔══════════════════════════════════════════════════╗",
                          "warn")
                        w("  ║  INLINE HEX OPPDAGET — HANDLING NØDVENDIG       ║",
                          "warn")
                        w("  ╠══════════════════════════════════════════════════╣",
                          "warn")
                        w(f"  ║  Tabeller med inline HEX: {len(hex_tables)}",
                          "warn")
                        for t in hex_tables[:10]:
                            w(f"  ║    • {t}", "warn")
                        if len(hex_tables) > 10:
                            w(f"  ║    ... og {len(hex_tables)-10} til", "warn")
                        w("  ╠══════════════════════════════════════════════════╣",
                          "warn")
                        w("  ║  Kjør 'HEX Inline Extract' FØR denne operasjonen║",
                          "warn")
                        w("  ║  for å eksportere HEX-feltene til eksterne filer.║",
                          "warn")
                        w("  ╚══════════════════════════════════════════════════╝",
                          "warn")
                        w("", "warn")
                        w("  Stopper konvertering — legg til HEX Inline Extract "
                          "i workflow og kjør på nytt.", "feil")
                        progress("aborted", stats=dict(stats))
                        return

                    inline_new: dict[str, bytes] = {}
                    xml_pre:    dict[str, bytes]  = {}
                    # Store tableX.xml leses i biter fra disk — si fra hvilke
                    self._log_streamed_tables(table_xml_map, extract_dir, w)
                    for table_key, xml_sti in table_xml_map.items():
                        xml_file = extract_dir / xml_sti
                        if not xml_file.exists():
                            continue
                        try:
                            # None = fila leses i biter fra disk
                            xml_bytes = self._read_table_xml(xml_file, xml_sti, w)
                        except Exception as exc:
                            w(f"  FEIL les {xml_sti}: {_exc_text(exc)}", "feil")
                            _note_table_problem(
                                stats, xml_sti,
                                f"inline-innhold ble ikke kontrollert "
                                f"({_exc_text(exc)})")
                            continue
                        patched, new_files, n = self._extract_inline(
                            xml_bytes, xml_sti, table_key, stats, w,
                            lob_cols=lob_cols, xml_path=xml_file,
                            extract_dir=extract_dir, progress=progress)
                        if n > 0:
                            if patched is not None:
                                xml_pre[xml_sti]  = patched
                                inline_new.update(new_files)
                                for lob_sti, lob_data in new_files.items():
                                    lob_path = extract_dir / lob_sti
                                    lob_path.parent.mkdir(parents=True, exist_ok=True)
                                    lob_path.write_bytes(lob_data)
                            else:
                                # Streaming: XML + LOB-er allerede på disk
                                for lob_sti in new_files:
                                    inline_new[lob_sti] = None
                            w(f"  {table_key}: {n} inline ekstrahert", "ok")
                else:
                    inline_new = {}
                    xml_pre    = {}

                # ── Fase 2c: Bygg filtype-hints og lob→type-kobling fra XML ──
                xml_type_hints: dict[str, str] = {}
                lob_type_map:   dict[str, dict[str, list[str]]] = {}
                for table_key, xml_sti in table_xml_map.items():
                    xml_file = extract_dir / xml_sti
                    if not xml_file.exists():
                        continue
                    blob_list = table_blobs.get(table_key, [])
                    if not blob_list:
                        continue   # ingen LOB-filer i tabellen — ingenting å lese
                    hints = _build_type_hints_from_xml(
                        xml_file, blob_list,
                        tick=self._table_tick(progress, w, xml_file, xml_sti,
                                              "leser filtype fra tabellen"))
                    if hints:
                        xml_type_hints.update(hints)
                        w(f"  {table_key}: {len(hints)} filtype-hint fra XML", "info")
                    col_map = _build_lob_type_col_map(xml_file, blob_list)
                    if col_map:
                        lob_type_map[table_key] = col_map
                        w(f"  {table_key}: kobling {col_map}", "info")

                # Supplerer med blob-er referert i tableX.xml men ikke i ZIP-en
                # (intern full-sti / DBPT-format, eller eksternt lagrede blobs)
                _xml_extra, _ext_ref_map, _missing_refs, _ref_fmt = _collect_external_blobs(
                    table_xml_map, extract_dir, src_path.parent,
                    all_blobs, table_blobs, w, siard_path=src_path, stats=stats)
                if _xml_extra:
                    all_blobs.extend(_xml_extra)
                if _ext_ref_map:
                    _prepatch_external_refs(table_xml_map, extract_dir, _ext_ref_map, w,
                                            stats=stats)
                # Rapporter og annoter manglende referanser
                if err_log is not None:
                    err_log.attach_siard(extract_dir)
                self._report_missing_refs(_missing_refs, extract_dir,
                                            stats, w, err_log)
                self._report_ref_format_counts(_ref_fmt, w)

                # ── Resume-filtrering ─────────────────────────────────────────
                _done = ctx.metadata.get("_blob_resume_done", set())
                if _done:
                    _before = len(all_blobs)
                    all_blobs = [z for z in all_blobs if z not in _done]
                    w(f"  Resume: {_fnum(_before - len(all_blobs))} allerede behandlet hoppet over, "
                      f"{_fnum(len(all_blobs))} gjenstår", "info")

                # ── Fase 3+4: Detekter og konverter .bin/.txt ────────────────
                total = len(all_blobs)
                _standalone_creg: dict = {}
                _standalone_creg_lock = threading.Lock()
                if total == 0:
                    w("  Ingen blob-filer å behandle", "info")
                else:
                    progress("init", total=total)
                    self._convert_all(
                        all_blobs, extract_dir, stats, w, progress,
                        lo_bin, stop_ev, pause_ev, csv_log,
                        xml_type_hints=xml_type_hints,
                        err_log=err_log,
                        conversion_registry=_standalone_creg,
                        creg_lock=_standalone_creg_lock)
                    progress("phase_done")

                if stop_ev.is_set():
                    w("  Konvertering avbrutt av bruker", "warn")
                    progress("aborted", stats=dict(stats))
                    return

                # ── Fase 4: Patch tableX.xml ──────────────────────────────────
                phase(5, "Oppdaterer tableX.xml")
                self._patch_all_xml(
                    table_xml_map, table_blobs, extract_dir,
                    inline_new, xml_pre, stats, w, progress,
                    lob_type_map=lob_type_map,
                    col_meta=col_meta,
                    conversion_registry=_standalone_creg)

                # LOB-kolonner som nå inneholder binærdata må også deklareres
                # som binære — ellers krasjer DBPTK-innlastingen.
                _lt = reconcile_lob_column_types(extract_dir, w)
                stats["lob_columns_retyped"] = _lt["columns_retyped"]
                stats["lob_type_details"] = _lt["retype_details"]
                stats["lob_ref_repairs"] = _lt["repair_details"]
                # Feiloversikten: rad, primærnøkkel og like filer
                self._enrich_failures(err_log, extract_dir, w)
                progress("phase_done")

                # ── Fase 5: Pakk ny SIARD ─────────────────────────────────────
                if not self.params["dry_run"]:
                    phase(6, "Pakker ny SIARD-fil")
                    self._pack_new_zip(extract_dir, namelist, inline_new,
                                       corrupt_in_zip, dst_path,
                                       target_version, w, progress,
                                       src_version=src_version)
                    progress("phase_done")

        # ── Rydd opp temp-mappe ───────────────────────────────────────────────
        # TemporaryDirectory rydder normalt automatisk, men på Windows kan
        # filer bli låst av LO-prosesser. Prøv eksplisitt opprydding.
        try:
            if tmpdir.exists():
                shutil.rmtree(tmpdir, ignore_errors=True)
                if not tmpdir.exists():
                    w(f"  Temp-mappe ryddet: {tmpdir}", "ok")
                else:
                    w(f"  Advarsel: temp-mappe kunne ikke slettes: {tmpdir}", "warn")
        except Exception as exc:
            w(f"  Advarsel: temp-opprydding feilet: {exc}", "warn")

    # ── Parallell konvertering ────────────────────────────────────────────────

    def _convert_all(self, all_blobs: list[str], extract_dir: Path,
                     stats: dict, w, progress,
                     lo_bin: str,
                     stop_ev: threading.Event,
                     pause_ev: threading.Event,
                     csv_log=None,
                     xml_type_hints: dict | None = None,
                     err_log=None,
                     conversion_registry: "dict | None" = None,
                     creg_lock: "threading.Lock | None" = None,
                     total_phases: int = 6) -> None:
        """
        Kjør konverteringen med en egen, unik arbeidsmappe for denne kjøringen
        (LibreOffice-profiler + batch- og retry-mapper), som alltid ryddes.

        I pipeline-modus er extract_dir.parent selve temp-disken (f.eks. E:\\),
        som deles av alle kjøringer. Faste navn der (lo_profiles/workerN, bN)
        gjorde at samtidige kjøringer — flere programinstanser eller parallelle
        køelementer — brukte samme LibreOffice-profil. LibreOffice kjører én
        instans per profil, så kallet ble overlatt til den andre kjøringens
        instans og ga «Ingen PDF produsert»; opprydningen slettet i tillegg den
        andre kjøringens profiler.
        """
        if err_log is not None and hasattr(err_log, "attach_siard"):
            err_log.attach_siard(extract_dir)
        lo_run_root = Path(tempfile.mkdtemp(prefix="siard_lo_", dir=extract_dir.parent))
        try:
            self._convert_all_run(
                all_blobs, extract_dir, stats, w, progress, lo_bin, stop_ev,
                pause_ev, csv_log=csv_log, xml_type_hints=xml_type_hints,
                err_log=err_log, conversion_registry=conversion_registry,
                creg_lock=creg_lock, total_phases=total_phases,
                lo_run_root=lo_run_root)
            # Steg B5: Ghostscript-etterbehandling — etter all konvertering (også
            # når ingenting gikk til LibreOffice), FØR tableX.xml patches
            # (length/digest leses da)
            self._gs_postprocess_collect(stats, w, int(self.params.get("max_workers", 4) or 4),
                                         lo_run_root / "gs_post", stop_ev)
        finally:
            from siard_workflow.core.zip_progress import rmtree_progress
            rmtree_progress(lo_run_root, w, "Rydder LibreOffice-arbeidsmappe")

    def _convert_all_run(self, all_blobs: list[str], extract_dir: Path,
                         stats: dict, w, progress,
                         lo_bin: str,
                         stop_ev: threading.Event,
                         pause_ev: threading.Event,
                         csv_log=None,
                         xml_type_hints: dict | None = None,
                         err_log=None,
                         conversion_registry: "dict | None" = None,
                         creg_lock: "threading.Lock | None" = None,
                         total_phases: int = 6,
                         lo_run_root: "Path | None" = None) -> None:
        """
        Deteksjon parallelt + LO batch-konvertering med unik brukerprofil per instans.
        xml_type_hints: {filnavn: ext} fra type-kolonner i tableX.xml.
        total_phases: antall faser i kallerens flyt (6 alene, 5 i en arbeidsflyt).
            Fase 3 (deteksjon, inkl. forhåndsskann) og fase 4 (alt etter
            deteksjonen: arkiver, omdøping, LibreOffice) sendes herfra.
        """
        progress("phase", phase=3, total_phases=total_phases,
                 label=f"Detekterer {_fnum(len(all_blobs))} filer")
        lock  = threading.Lock()
        max_w = max(1, min(self.params["max_workers"], os.cpu_count() or 2))
        hints = xml_type_hints or {}
        _standardize_bin = _get_standardize_bin_ext()
        # WPT-remap: {rtf_sti → {"orig_zip_sti", "wpt_sti", "src_ext"}}
        # Populeres i Steg C2, leses av _process_file_result (trådsikkert — read-only etter C2)
        _wpt_remap: dict = {}

        # Steg A: Deteksjon parallelt
        _COMPRESSED = {"zip", "gz", "bz2", "tar", "rar", "7z"}

        # Hent aktiv fildeteksjonsmotor (magic-bytes eller Siegfried/PRONOM).
        # Forhåndsskann KUN faktiske blob-filer (all_blobs) — ikke hele
        # extract_dir. Dette unngår at Siegfried bruker tid på tableX.xml,
        # tableX.xsd og header/metadata.* som vi uansett aldri identifiserer.
        _id = get_identifier()
        # Tekststier, ikke Path-objekter: lista lever gjennom hele steget, og et
        # Path-objekt per fil kostet 0,6–0,8 KB (flere GB ved millioner av
        # filer). Stien dannes av pathlib som før — bare teksten beholdes.
        _blob_paths = [str(extract_dir / z) for z in all_blobs]
        _backend = getattr(_id, "name", "magic")

        if _backend == "siegfried" and _blob_paths:
            # Siegfried er treg på store SIARD — logg progress og parallelliser
            import time as _time
            _SF_BATCH = 100
            n_files   = len(_blob_paths)
            n_batches = (n_files + _SF_BATCH - 1) // _SF_BATCH
            w(f"  Forhåndsskanner {_fnum(n_files)} filer med Siegfried "
              f"({_fnum(n_batches)} batcher, {max_w} parallelle) ...", "info")

            _state = {"last_pct": 0.0,
                      "last_log_t": _time.monotonic(),
                      "t0": _time.monotonic()}

            def _scan_progress(done: int, total: int) -> None:
                # Logg hver 5 % ELLER minst hver 30 sek, pluss ved start/slutt
                pct = (done / total) * 100.0 if total else 100.0
                now = _time.monotonic()
                if (done == total
                        or pct - _state["last_pct"] >= 5.0
                        or now - _state["last_log_t"] >= 30):
                    elapsed = now - _state["t0"]
                    w(f"    Forhåndsskann: {_fnum(done)}/{_fnum(total)} batcher "
                      f"({pct:.0f}%, {elapsed:.0f}s)", "info")
                    _state["last_pct"]   = pct
                    _state["last_log_t"] = now

            try:
                _sf_cache = getattr(self, "_sf_cache_file", None)
                _id.pre_scan(extract_dir, files=_blob_paths,
                             max_workers=max_w, progress_cb=_scan_progress,
                             cache_file=_sf_cache,
                             source_key=getattr(self, "_sf_source_key", ""),
                             id_logs=getattr(self, "_sf_id_logs", None))
                _total = _time.monotonic() - _state["t0"]
                _reused = getattr(_id, "prescan_reused", 0)
                if _reused:
                    _from_logs = getattr(_id, "prescan_from_logs", 0)
                    w(f"  Siegfried: {_fnum(_reused)} filer hentet fra forrige (avbrutte) "
                      f"kjøring"
                      + (f" — herav {_fnum(_from_logs)} fra identifikasjonslogg(er) "
                         f"({', '.join(p.name for p in self._sf_id_logs[-3:])})"
                         if _from_logs else "")
                      + f"; {_fnum(getattr(_id, 'prescan_scanned', 0))} skannet nå", "info")
                w(f"  Forhåndsskann ferdig på {_total:.0f}s", "ok")
            except Exception as _exc:
                w(f"  Forhåndsskann feilet: {_exc} — "
                  f"fortsetter uten cache", "warn")
        else:
            # Magic-bytes: no-op, ingen logg trengs
            try:
                _id.pre_scan(extract_dir, files=_blob_paths)
            except Exception:
                pass
        del _blob_paths                 # brukes ikke mer — frigjør lista før deteksjonen

        _utf8_bin_count: list[int] = [0]   # trådsikker teller via GIL-beskyttet int
        _utf8_bin_lock  = threading.Lock()

        # Blob-stier som ble pakket ut fra en komprimert container under deteksjon
        # (zip/gz/bz2/7z/rar/base64/hex). For disse skal det FAKTISKE detekterte
        # formatet eksponeres (f.eks. .xml), også når «Standardiser .bin» er på —
        # hele poenget med utpakkingen er at det opprinnelige binær-formatet
        # forsvinner og det reelle innholds-formatet kommer fram.
        _unpacked_blobs: set[str] = set()
        _unpacked_lock  = threading.Lock()

        def _mark_unpacked(zip_sti: str) -> None:
            with _unpacked_lock:
                _unpacked_blobs.add(zip_sti)

        # Cap for spekulative dekoder-forsøk på .txt-filer. Hex-validering
        # (`bytes.fromhex`) og base64-skanning er O(N) i fil-størrelse, så for
        # filer > 10 MB blir per-fil-kostnaden uforholdsmessig høy. Anta at
        # store .txt-filer er ekte tekst (ikke base64/hex-encoded blob).
        _DECODER_MAX_BYTES = 10 * 1024 * 1024  # 10 MB

        # Strukturkontroll (core/file_integrity.py): skadede kontorfiler sendes
        # ikke til LibreOffice, som ellers lager PDF av binært søppel.
        from siard_workflow.core.file_integrity import (
            check_structure as _check_structure, CHECKED_FORMATS as _CHECKED_FORMATS)
        _damaged: dict[str, str] = {}
        # Skadede Office-pakker (DOCX/XLSX/PPTX): {zip_sti: funn} — se core/lob_damage.py
        from siard_workflow.core.lob_damage import ooxml_damage as _ooxml_damage
        _ooxml_damaged: dict[str, dict] = {}
        # PDF/A-filer laget av LibreOffice i denne kjøringen (Ghostscript-
        # etterbehandling, Steg B5)
        _produced_pdfs: list[Path] = []
        _system_pdfs: list[Path] = []          # eksisterende PDF-er fra systemet
        self._pp_produced, self._pp_system = _produced_pdfs, _system_pdfs
        _damaged_lock = threading.Lock()

        # Typekolonne-hint (se _detect_one_raw): tekstbaserte formater som
        # lesbar tekst kan hintes til, og statistikk for loggen
        _TEXT_HINT_EXTS = {"csv", "html", "htm", "xml"}
        from siard_workflow.core.file_integrity import is_signed_pdf as _is_signed_pdf
        _signed_pdfs: set = set()             # fylles i _detect_one
        _signed_lock = threading.Lock()
        _hint_ignored: dict[str, int] = {}
        _hinted: set = set()
        _hint_lock = threading.Lock()

        def _detect_one(zip_sti: str) -> tuple[str, tuple[str, str, bool]]:
            res = _detect_one_raw(zip_sti)
            ext, _mime, enc = res[1]
            # Signert PDF? Sjekkes her (parallelt) — ikke én og én i
            # kategoriseringen etterpå, som leste hele PDF-mengden i én tråd
            # uten fremdrift (timer ved millioner av filer).
            if ext == "pdf" and _is_signed_pdf(extract_dir / zip_sti):
                with _signed_lock:
                    _signed_pdfs.add(zip_sti)
            if ext == "zip" and not enc:
                # En skadet Office-pakke (DOCX/XLSX/PPTX) gjenkjennes bare
                # som zip. Den skal meldes som et skadet dokument — ikke
                # sendes til arkivutpakkingen, som bare kan si at «arkivet
                # kunne ikke pakkes ut».
                dmg = _ooxml_damage(extract_dir / zip_sti)
                if dmg:
                    with _damaged_lock:
                        _damaged[zip_sti] = dmg["reason"]
                        _ooxml_damaged[zip_sti] = dmg
                    return zip_sti, (dmg["ext"] or "zip", dmg["mime"], False)
            if not enc and ext in _CHECKED_FORMATS:
                reason = _check_structure(extract_dir / zip_sti, ext)
                if reason:
                    # Feil Office-type (f.eks. Word gjenkjent som PowerPoint,
                    # også fra Siegfried)? Avgjør ut fra hele OLE2-katalogen
                    # før filen regnes som skadet.
                    from siard_workflow.core.file_integrity import ole2_office_type
                    full = ole2_office_type(extract_dir / zip_sti)
                    if full and full[0] != ext and (full[2] or full[0] == "msg"
                            or not _check_structure(extract_dir / zip_sti, full[0])):
                        return zip_sti, full
                    if zip_sti in _hinted:
                        # Formatet kom fra typekolonnen, ikke fra innholdet
                        reason = (f"Typekolonnen sier {ext.upper()}, men innholdet er "
                                  f"ikke et gyldig {ext.upper()}-dokument ({reason})")
                    else:
                        # Skadet Office-pakke: si hva som er galt med den
                        dmg = _ooxml_damage(extract_dir / zip_sti)
                        if dmg:
                            reason = dmg["reason"]
                            with _damaged_lock:
                                _ooxml_damaged[zip_sti] = dmg
                    with _damaged_lock:
                        _damaged[zip_sti] = reason
            return res

        def _detect_one_raw(zip_sti: str) -> tuple[str, tuple[str, str, bool]]:
            p = extract_dir / zip_sti
            try:
                with open(p, "rb") as _fh:          # bare starten — ikke hele filen
                    data = _fh.read(65536)
            except Exception as exc:
                if err_log:
                    err_log.write(zip_sti, PurePosixPath(zip_sti).suffix.lstrip(".").lower(),
                                  f"Filen kunne ikke leses: {exc}", "skadet")
                return zip_sti, ("bin", "application/octet-stream", False)
            if not data and err_log:
                err_log.write(zip_sti, PurePosixPath(zip_sti).suffix.lstrip(".").lower(),
                              "Filen er tom (0 byte) — ingenting å konvertere", "tom")

            ext, mime, is_encrypted = _id.identify(data=data, path=p)

            # ── Outlook-MSG ──────────────────────────────────────────────────
            # MSG deler OLE2-container med DOC/XLS/PPT. Både Siegfried og
            # magic-bytes kan feiltolke en MSG med Office-vedlegg som vedleggets
            # format. Sjekk OLE2-katalogen i HELE filen (64 kB-vinduet kan
            # mangle katalogsektoren).
            if ext != "msg" and data[:8] == b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1":
                try:
                    from siard_workflow.core.msg_to_pdf import is_msg_file as _is_msg
                    if _is_msg(p):
                        ext, mime, is_encrypted = "msg", "application/vnd.ms-outlook", False
                except Exception:
                    pass
            elif ext in ("txt", "bin", "html", "xml"):
                try:
                    from siard_workflow.core.msg_to_pdf import is_eml_bytes as _is_eml
                    if _is_eml(data):
                        ext, mime, is_encrypted = "eml", "message/rfc822", False
                except Exception:
                    pass

            # ── Backend-uavhengig container-sjekk ────────────────────────────
            # Hvis den aktive identifieren ikke kjente igjen innholdet (bin/txt),
            # men magic-bytes ser et pakke-/komprimeringsformat, bruk magic-
            # resultatet slik at filen pakkes ut uansett backend. Dette fanger
            # bl.a. Siegfried (som mangler bz2-signatur og ikke matcher .bz2 med
            # 4-byte lengdeprefiks) og .bin-filer som egentlig er zip/gz/bz2.
            if ext in ("bin", "txt"):
                try:
                    m_ext, m_mime, m_enc = _detect(data)
                    if m_ext in _COMPRESSED:
                        ext, mime, is_encrypted = m_ext, m_mime, m_enc
                except Exception:
                    pass

            # ── Extens-bilde (innpakket Windows DIB uten filsignatur) ────────
            # Gjenkjennes på lengdefeltene i starten og BITMAPINFOHEADER til
            # slutt i fila (se core/extens_image.py) — før typekolonne-hint.
            if ext == "bin" and not is_encrypted:
                try:
                    from siard_workflow.core import extens_image as _extens
                    if _extens.analyse(p):
                        ext, mime = _extens.EXT, _extens.MIME
                except Exception:
                    pass

            # Lazy "hele filinnhold" — leses kun én gang selv om flere
            # dekoder-branches trenger det. For txt-filer ble dette tidligere
            # lest TO ganger (én gang i base64-blokken, én gang i UTF-8-blokken),
            # noe som doblet disk-I/O for hver txt-fil.
            full_data = None
            def _get_full() -> bytes:
                nonlocal full_data
                if full_data is None:
                    full_data = p.read_bytes() if len(data) == 65536 else data
                return full_data

            # ── Base64-dekoding ───────────────────────────────────────────────
            # Hvis innholdet er "txt" (ukjent tekst), prøv å tolke det som base64.
            # Gjelder også komprimerte base64-filer (base64 av zip/gz etc.)
            # Vi gjør ingenting hvis dekodingen bare gir txt/bin — da er det
            # sannsynligvis base64 av ren tekst, og originalen er allerede korrekt.
            if ext == "txt":
                full_data = _get_full()
                if len(full_data) > _DECODER_MAX_BYTES:
                    # Stor .txt — sannsynligvis ekte tekst. Hopp over dyre
                    # spekulative dekodere for å holde per-fil-tid forutsigbar.
                    decoded = None
                else:
                    decoded = _try_decode_base64(full_data)
                if decoded is not None:
                    inner_ext, inner_mime, inner_enc = _id.identify(data=decoded[:65536])
                    # Kjør evt. utpakking på dekodede data hvis det er et arkiv
                    if inner_ext in _COMPRESSED:
                        tmp_arc = p.with_suffix(".b64tmp")
                        try:
                            tmp_arc.write_bytes(decoded)
                            unpacked = _unpack_single_file(tmp_arc)
                            if unpacked is not None:
                                unpacked_data, unpacked_name = unpacked
                                inner_ext, inner_mime, inner_enc = _id.identify(data=unpacked_data[:65536])
                                p.write_bytes(unpacked_data)
                                _mark_unpacked(zip_sti)
                                w(f"    Base64+utpakket: {PurePosixPath(zip_sti).name} "
                                  f"({PurePosixPath(unpacked_name).name} → {inner_ext})", "info")
                                return zip_sti, (inner_ext, inner_mime, inner_enc)
                            else:
                                # Arkiv med flere filer — behold dekodert arkiv
                                p.write_bytes(decoded)
                                w(f"    Base64→{inner_ext}: {PurePosixPath(zip_sti).name}", "info")
                                return zip_sti, (inner_ext, inner_mime, inner_enc)
                        except Exception:
                            pass
                        finally:
                            tmp_arc.unlink(missing_ok=True)
                    elif inner_ext not in ("txt", "bin"):
                        # Kjent binærformat etter dekoding — erstatt og re-detekter
                        try:
                            p.write_bytes(decoded)
                            ext          = inner_ext
                            mime         = inner_mime
                            is_encrypted = inner_enc
                            w(f"    Base64→{ext}: {PurePosixPath(zip_sti).name}", "info")
                        except Exception:
                            pass
                    # inner_ext == "txt" eller "bin": dekoding ga ingenting nyttig
                    # — behold original og behandle som vanlig txt

            # ── Hex-dekoding ─────────────────────────────────────────────────
            # Noen fagsystemer lagrer binærfiler som hex-strenger i LOB-felt
            # (f.eks. BZip2-komprimerte dokumenter kodet som ren hex-tekst).
            # Forsøk kun hvis ext fortsatt er txt etter base64-sjekken.
            # `bytes.fromhex` validerer hvert tegn (O(N)) — cap for store filer.
            if ext == "txt" and len(full_data) <= _DECODER_MAX_BYTES:
                raw = full_data.strip()
                # Krav: jevnt antall tegn, minst 32 (= 16 byte dekoded), kun hex
                if len(raw) >= 32 and len(raw) % 2 == 0:
                    try:
                        decoded_hex = bytes.fromhex(raw.decode("ascii"))
                        hex_ext, hex_mime, hex_enc = _id.identify(data=decoded_hex[:65536])
                        if hex_ext in _COMPRESSED:
                            _tmp_hex = p.with_suffix(".hextmp")
                            try:
                                _tmp_hex.write_bytes(decoded_hex)
                                unpacked = _unpack_single_file(_tmp_hex)
                                if unpacked is not None:
                                    unpacked_data, unpacked_name = unpacked
                                    u_ext, u_mime, u_enc = _id.identify(data=unpacked_data[:65536])
                                    p.write_bytes(unpacked_data)
                                    _mark_unpacked(zip_sti)
                                    w(f"    Hex+utpakket: {PurePosixPath(zip_sti).name} "
                                      f"({PurePosixPath(unpacked_name).name} → {u_ext})", "info")
                                    return zip_sti, (u_ext, u_mime, u_enc)
                                else:
                                    p.write_bytes(decoded_hex)
                                    w(f"    Hex→{hex_ext}: {PurePosixPath(zip_sti).name}", "info")
                                    return zip_sti, (hex_ext, hex_mime, hex_enc)
                            except Exception:
                                pass
                            finally:
                                _tmp_hex.unlink(missing_ok=True)
                        elif hex_ext not in ("txt", "bin"):
                            p.write_bytes(decoded_hex)
                            ext          = hex_ext
                            mime         = hex_mime
                            is_encrypted = hex_enc
                            w(f"    Hex→{ext}: {PurePosixPath(zip_sti).name}", "info")
                    except (ValueError, UnicodeDecodeError):
                        pass   # Ikke hex-innhold — vanlig tekst

            # ── Utpakking av komprimerte filer ───────────────────────────────
            elif ext in _COMPRESSED:
                result = _unpack_single_file(p)
                if result is not None:
                    inner_data, inner_name = result
                    inner_ext, inner_mime, inner_enc = _id.identify(data=inner_data[:65536])
                    if inner_ext not in ("bin", "txt") or len(inner_data) > 0:
                        try:
                            p.write_bytes(inner_data)
                            ext          = inner_ext
                            mime         = inner_mime
                            is_encrypted = inner_enc
                            _mark_unpacked(zip_sti)
                            w(f"    Pakket ut: {PurePosixPath(zip_sti).name} "
                              f"({PurePosixPath(inner_name).name} → {inner_ext})", "info")
                        except Exception:
                            pass
                elif ext == "zip":
                    # ZIP med flere filer — sjekk om innholdet er XML/tekst-struktur
                    # (f.eks. kommunal fagsystem som lagrer XML-dokumenter i ZIP)
                    try:
                        import zipfile as _zf
                        with _zf.ZipFile(p, "r") as zf:
                            members = [m for m in zf.infolist()
                                       if not m.filename.endswith("/")]
                            if members:
                                xml_count = 0
                                for m in members:
                                    chunk = zf.read(m.filename)[:512]
                                    member_ext, _, _ = _id.identify(data=chunk)
                                    if member_ext in ("xml", "txt", "html"):
                                        xml_count += 1
                                if xml_count == len(members):
                                    # Alle filer er XML/tekst — behold som zip
                                    # men logg at det er et XML-basert arkiv
                                    w(f"    ZIP(XML-arkiv): {PurePosixPath(zip_sti).name} "
                                      f"({len(members)} XML/tekst-filer) — beholdes som .zip",
                                      "info")
                    except Exception:
                        pass

            # ── UTF-8-kodet binærdata ─────────────────────────────────────────
            # Noen fagsystemer lagrer binærfiler ved å lese som cp1252 og skrive
            # som UTF-8.  Resultatet er en gyldig UTF-8-fil uten synlige magic-bytes
            # i binær form — men magic kan fremdeles matche som ASCII (f.eks. %PDF).
            # Ekte binære PDF-er er ikke gyldig UTF-8 (standard binær-marker
            # %âãÏÓ = \xe2\xe3... er ugyldig UTF-8), så risiko for falsk positiv er
            # minimal.  Kjøres for txt/bin (ingen ASCII-magic) og pdf (ASCII-magic).
            # Hele filen leses bare når starten faktisk er gyldig UTF-8 med nok
            # ikke-ASCII — ellers feiler dekodingen uansett (før ble HELE filen
            # lest for hver PDF over 64 kB).
            if ext in ("txt", "bin", "pdf") and _utf8_candidate(data):
                full_data = _get_full()
                recovered = _try_decode_utf8_binary(full_data)
                if recovered is not None:
                    rec_ext, rec_mime, rec_enc = _id.identify(data=recovered[:65536])
                    if rec_ext not in ("txt", "bin"):
                        try:
                            p.write_bytes(recovered)
                            ext          = rec_ext
                            mime         = rec_mime
                            is_encrypted = rec_enc
                            with _utf8_bin_lock:
                                _utf8_bin_count[0] += 1
                        except Exception:
                            pass

            # ── XML-type-hint fra tabell-metadata ────────────────────────────
            # Typekolonnen (f.eks. «DOC») sier hva systemet MENTE filen var.
            # Den brukes når innholdet ikke er gjenkjent (bin), eller når
            # tekstinnhold hintes som et tekstbasert format. Lesbar tekst blir
            # aldri gjort om til et binært format (DOC/XLS/PDF …): da er
            # typekolonnen feil (ekte tilfelle: SQL-spørringer merket DOC), og
            # LibreOffice/strukturkontrollen ville behandlet teksten som et
            # skadet Word-dokument.
            basename = PurePosixPath(zip_sti).name
            if ext in ("txt", "bin") and basename in hints:
                hint_ext = hints[basename]
                if hint_ext in _LO_CONVERTIBLE or hint_ext in _RENAME_ONLY_EXTS \
                        or hint_ext in ("rtf", "pdf"):
                    if ext == "txt" and hint_ext not in _TEXT_HINT_EXTS:
                        with _hint_lock:
                            _hint_ignored[hint_ext] = _hint_ignored.get(hint_ext, 0) + 1
                    else:
                        ext  = hint_ext
                        mime = f"application/{hint_ext}"
                        with _hint_lock:
                            _hinted.add(zip_sti)

            return zip_sti, (ext, mime, is_encrypted)

        w(f"  Detekterer {_fnum(len(all_blobs))} filer ...", "info")
        det_results: dict[str, tuple[str, str, bool]] = {}
        n_total       = len(all_blobs)
        # Logg-strategi for deteksjonsfremgang:
        #   - Cap antall logg-events til ~50 totalt: DETECT_REPORT = n // 50
        #   - Rate-limit: minst 2 sek mellom logger (unngår spam-burst når
        #     mange fast tasks ferdigstilles samtidig)
        #   - Fallback: logg minst hvert 10. sek selv om fremgang er treig
        DETECT_REPORT     = max(1, n_total // 50)
        MIN_LOG_INTERVAL  = 2.0   # sekunder mellom logger
        MAX_LOG_INTERVAL  = 10.0  # tving fram logg etter så lang stillhet
        n_detected    = 0
        w(f"  Starter parallell deteksjon på {max_w} worker-tråder ...",
          "info")
        import time as _time
        import queue as _queue
        _t0 = _last_log_t = _time.monotonic()

        def _num(v: float) -> str:
            return f"{v:,.0f}".replace(",", " ")

        def _detect_status(_now: float) -> str:
            pct = 100.0 * n_detected / max(1, n_total)
            rate = n_detected / max(0.001, _now - _t0)
            return (f"{_num(n_detected)}/{_num(n_total)} filer ({pct:.0f} %, "
                    f"{_num(rate)} filer/s{_eta_text(_t0, _now, pct)})")

        # Begrenset antall oppgaver i køen om gangen: millioner av Future-
        # objekter på én gang kostet flere GB minne og lang stillhet før
        # første fremdriftsmelding.
        _done_q: "_queue.SimpleQueue" = _queue.SimpleQueue()
        _blob_iter = iter(all_blobs)
        _inflight = 0
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_w) as pool:
            def _submit_next() -> bool:
                z = next(_blob_iter, None)
                if z is None:
                    return False
                pool.submit(_detect_one, z).add_done_callback(_done_q.put)
                return True

            for _ in range(max_w * 256):
                if not _submit_next():
                    break
                _inflight += 1
            while _inflight:
                try:
                    fut = _done_q.get(timeout=MAX_LOG_INTERVAL)
                except _queue.Empty:
                    # Ingen fil ferdig på 10 s (store filer) — si fra likevel
                    _now = _time.monotonic()
                    w(f"  Deteksjon pågår: {_detect_status(_now)} …", "info")
                    _last_log_t = _now
                    continue
                _inflight -= 1
                zip_sti, result = fut.result()
                det_results[zip_sti] = result
                n_detected += 1
                if _submit_next():
                    _inflight += 1
                _now = _time.monotonic()
                _gap = _now - _last_log_t
                # Alltid logg siste; ellers krev både fremgangsterskel og
                # minst MIN_LOG_INTERVAL siden forrige logg; fallback ved stillhet.
                should_log = (
                    n_detected == n_total
                    or (_gap >= MIN_LOG_INTERVAL
                        and (n_detected % DETECT_REPORT == 0
                             or _gap >= MAX_LOG_INTERVAL))
                )
                if should_log:
                    _st = _detect_status(_now)
                    w(f"  Detektert: {_st}", "info")
                    progress("phase_progress", done=n_detected, total=n_total,
                             text=f"Identifiserer filer: {_st}")
                    _last_log_t = _now
        if _signed_pdfs:
            w(f"  Digitalt signerte PDF-er (røres ikke): {_fnum(len(_signed_pdfs))}", "info")

        if _utf8_bin_count[0]:
            w(f"  UTF-8-kodet binærdata: {_fnum(_utf8_bin_count[0])} filer gjenopprettet", "info")

        stats["identified"] = len(det_results)
        if _hint_ignored:
            w("  Typekolonne overstyrt av innhold (lesbar tekst beholdes som tekst): "
              + ", ".join(f"{_fnum(n)} merket {e.upper()}"
                          for e, n in sorted(_hint_ignored.items())), "info")

        # Fase 4 dekker alt etter deteksjonen: arkiver, formatoppgradering,
        # e-post, omdøping og LibreOffice-batchene
        progress("phase", phase=4, total_phases=total_phases,
                 label="Konverterer filer")

        # Steg B: Kategoriser
        to_convert:     list[tuple[int, str, str, str]] = []
        to_upgrade:     list[tuple[int, str, str, str]] = []  # gammel→ny format via LO
        to_rename_only: list[tuple[int, str, str, str]] = []
        to_wpt:         list[tuple[int, str, str, str]] = []  # WPTools native
        to_archive:     list[tuple[int, str, str, str]] = []  # komprimerte flerfil-arkiver
        to_msg:         list[tuple[int, str, str, str]] = []  # Outlook-e-post → PDF/A
        to_extens:      list[tuple[int, str, str, str]] = []  # Extens-bilde (DIB) → PNG
        unknown_items:  dict[str, list] = {}   # ext -> [(idx,zip_sti,ext,mime)]

        # Komprimerte formater som skal behandles spesielt
        _ARCHIVE_EXTS = {"zip", "gz", "bz2", "tar", "rar", "7z"}

        # Last live versjon av upgrade-mappingen
        _upgrade_live = _get_lo_upgrade()

        if _ooxml_damaged:
            # Finnes en uskadd utgave i samme kolonne? Må sjekkes nå — etter
            # konverteringen er den blitt en PDF.
            self._note_intact_originals(_ooxml_damaged, extract_dir, err_log, w)

        # Samme skade på mange filer (kopier av samme dokument): én linje i
        # loggen med antall, ikke én per fil
        _dmg_count: dict[str, int] = {}
        for _r in _damaged.values():
            _dmg_count[_r] = _dmg_count.get(_r, 0) + 1
        _dmg_logged: set = set()

        w(f"  Sorterer {_fnum(n_total)} filer etter behandling …".replace(",", " "), "info")
        _sort_t0 = _sort_log_t = _time.monotonic()
        for idx, zip_sti in enumerate(all_blobs):
            ext, mime, is_encrypted = det_results[zip_sti]
            file_ext  = PurePosixPath(zip_sti).suffix.lstrip(".").lower()
            if idx & 0x3FFF == 0 and _time.monotonic() - _sort_log_t >= MAX_LOG_INTERVAL:
                _sort_log_t = _time.monotonic()
                w(f"    Sortert {_fnum(idx)}/{_fnum(n_total)} …".replace(",", " "), "info")

            # Bevar CSV-ekstensjon: innhold er alltid ren tekst → detektert som "txt",
            # men hvis blob er lagret med .csv-ekstensjon skal den forbli .csv
            if ext == "txt" and file_ext == "csv":
                ext  = "csv"
                mime = "text/csv"

            # Ikke nedgrader .txt til .bin: kildefilen er eksplisitt lagret som
            # tekst, selv om byteinnholdet ikke er gyldig UTF-8 (kan skyldes
            # legacy-encoding, partial korrupsjon, eller spesielt tekstformat).
            # "bin" er catch-all for ukjent binærformat og er strengt dårligere.
            if ext == "bin" and file_ext == "txt":
                ext  = "txt"
                mime = "text/plain"

            # XML-/HTML-innhold i en .txt-fil: behold innholdstypen (xml/html)
            # for identifikasjon og sammendrag, men filendelsen skal IKKE endres
            # til .xml og innholdet ikke konverteres. Filnavnbevaring håndteres i
            # rename-only-løkken (content_ext vs. result_ext).

            # Passordbeskyttede filer: ikke konverter — kopier med riktig endelse
            if is_encrypted:
                to_rename_only.append((idx, zip_sti, ext, mime))
                w(f"  {PurePosixPath(zip_sti).name}: passordbeskyttet "
                  f"({ext.upper()}) — beholdes uten konvertering", "warn")
                if err_log:
                    err_log.write(zip_sti, ext, "Passordbeskyttet — beholdt uten "
                                  "konvertering", "passordbeskyttet")
                continue

            # Signert PDF: røres ALDRI (konvertering gjør signaturen ugyldig)
            if ext == "pdf":
                if zip_sti in _signed_pdfs:          # sjekket i deteksjonen
                    to_rename_only.append((idx, zip_sti, ext, mime))
                    if err_log:
                        err_log.write(zip_sti, ext, "Digitalt signert PDF — beholdt "
                                      "uendret (konvertering ville gjort signaturen "
                                      "ugyldig)", "signert")
                    continue

            # Skadet kontorfil (strukturkontroll ved identifisering): beholdes
            if zip_sti in _damaged:
                to_rename_only.append((idx, zip_sti, ext, mime))
                _r = _damaged[zip_sti]
                if _dmg_count.get(_r, 1) <= 3:
                    w(f"  {PurePosixPath(zip_sti).name}: {_r} — beholdes "
                      f"uten konvertering", "warn")
                elif _r not in _dmg_logged:
                    _dmg_logged.add(_r)
                    w(f"  {_fnum(_dmg_count[_r])} filer (f.eks. {PurePosixPath(zip_sti).name}): "
                      f"{_r} — beholdes uten konvertering. Filene står i feiloversikten.",
                      "warn")
                if err_log:
                    err_log.write(zip_sti, ext, _damaged[zip_sti] + " — original beholdt",
                                  "skadet")
                continue

            if ext == "wpt":
                to_wpt.append((idx, zip_sti, ext, mime))
            elif ext in ("msg", "eml") and self.params.get("convert_msg", True):
                to_msg.append((idx, zip_sti, ext, mime))
            elif ext == "extens_dib":
                to_extens.append((idx, zip_sti, ext, mime))
            elif ext in ("txt", "xml", "bin"):
                to_rename_only.append((idx, zip_sti, ext, mime))
            elif ext == "pdf" and self.params["skip_existing_pdf"]:
                to_rename_only.append((idx, zip_sti, ext, mime))
            elif ext in ("html", "htm"):
                to_rename_only.append((idx, zip_sti, ext, mime))
            elif ext in _ARCHIVE_EXTS:
                to_archive.append((idx, zip_sti, ext, mime))
            elif ext in _upgrade_live:
                # Eldre format som skal oppgraderes til nyere åpent format
                to_upgrade.append((idx, zip_sti, ext, mime))
            elif ext in _RENAME_ONLY_EXTS:
                to_rename_only.append((idx, zip_sti, ext, mime))
            elif ext in _LO_CONVERTIBLE:
                to_convert.append((idx, zip_sti, ext, mime))
            else:
                unknown_items.setdefault(ext, []).append((idx, zip_sti, ext, mime))
        w(f"  Sortert på {_time.monotonic() - _sort_t0:.0f} s", "info")

        # ── Spør bruker om ukjente, gyldige filtyper ─────────────────────────
        # Samle opp alle ukjente, gruppert per ext, og still ett spørsmål per ext
        if unknown_items:
            # Reloader listene slik at tidligere svar i samme sesjon tas hensyn til
            _lo_conv_live  = _get_lo_convertible()
            _rename_live   = _get_rename_only()

            for unk_ext, unk_files in sorted(unknown_items.items()):
                # Dobbeltsjekk at ext ikke ble lagt til av et tidligere svar
                if unk_ext in _lo_conv_live:
                    for item in unk_files:
                        to_convert.append(item)
                    continue
                if unk_ext in _rename_live:
                    for item in unk_files:
                        to_rename_only.append(item)
                    continue

                # Bygg eksempeliste (maks 3 filnavn)
                eks = [PurePosixPath(z).name for _, z, _, _ in unk_files[:3]]
                eks_str = ", ".join(eks)
                if len(unk_files) > 3:
                    eks_str += f" … (+{len(unk_files)-3})"

                svar = self._spor_ukjent_format(
                    ext=unk_ext,
                    antall=len(unk_files),
                    eksempler=eks_str,
                    mime=unk_files[0][3],
                )
                # svar: "konverter", "behold", "hopp_over"
                if svar == "konverter":
                    for item in unk_files:
                        to_convert.append(item)
                    # Legg til i config.json
                    try:
                        from settings import get_config, set_config
                        lst = list(get_config("lo_convertible") or [])
                        if unk_ext not in lst:
                            lst.append(unk_ext)
                            set_config("lo_convertible", lst)
                            w(f"  '{unk_ext}' lagt til i lo_convertible (config.json)", "ok")
                    except Exception:
                        pass
                elif svar == "behold":
                    for item in unk_files:
                        to_rename_only.append(item)
                    # Legg til i config.json
                    try:
                        from settings import get_config, set_config
                        lst = list(get_config("rename_only") or [])
                        if unk_ext not in lst:
                            lst.append(unk_ext)
                            set_config("rename_only", lst)
                            w(f"  '{unk_ext}' lagt til i rename_only (config.json)", "ok")
                    except Exception:
                        pass
                else:
                    # hopp_over — ignorer disse filene
                    w(f"  '{unk_ext}' ({len(unk_files)} filer) hoppet over", "warn")

        w(f"  Til PDF/A    : {_fnum(len(to_convert))}", "info")
        if to_convert:
            fmt_count: dict[str, int] = {}
            for _, _, ext, _ in to_convert:
                fmt_count[ext] = fmt_count.get(ext, 0) + 1
            fmt_str = ", ".join(f"{_fnum(n)} × {e.upper()}"
                                for e, n in sorted(fmt_count.items()))
            w(f"    Formater: {fmt_str}", "info")
            stats["to_pdfa_formats"] = dict(fmt_count)
            if len(to_convert) <= 20:
                for _, zip_sti, ext, _ in to_convert:
                    sz = 0
                    try: sz = (extract_dir / zip_sti).stat().st_size
                    except Exception: pass
                    w(f"    → {PurePosixPath(zip_sti).name}  [{ext.upper()}  {_fnum(sz)} bytes]", "info")

        w(f"  Oppgradering : {_fnum(len(to_upgrade))}", "info")
        if to_upgrade:
            upg_count: dict[str, int] = {}
            for _, _, ext, _ in to_upgrade:
                target = _upgrade_live.get(ext, "?")
                key = f"{ext}→{target}"
                upg_count[key] = upg_count.get(key, 0) + 1
            w(f"    Formater: {', '.join(f'{n}×{k.upper()}' for k,n in sorted(upg_count.items()))}", "info")

        w(f"  Arkiver      : {_fnum(len(to_archive))}", "info")
        if to_archive:
            arc_fmt: dict[str, int] = {}
            for _, _, ext, _ in to_archive:
                arc_fmt[ext] = arc_fmt.get(ext, 0) + 1
            w(f"    Typer: {', '.join(f'{n}×{e.upper()}' for e,n in sorted(arc_fmt.items()))}", "info")

        w(f"  WPTools (wpt): {_fnum(len(to_wpt))}", "info")
        w(f"  E-post (msg/eml): {_fnum(len(to_msg))}", "info")
        if to_extens:
            w(f"  Extens-bilder (DIB) → PNG: {_fnum(len(to_extens))}", "info")

        # Formatdiagram/rapport: e-post og Extens-bilder sender ikke file_done
        # per fil — tell dem her etter innholdstype (som rename-løkken gjør)
        _own_counts: dict[str, int] = {}
        for _, _, _e, _ in to_msg:
            _own_counts[_e] = _own_counts.get(_e, 0) + 1
        if to_extens:
            _own_counts["dib"] = len(to_extens)
        if _own_counts:
            progress("rename_format_counts", counts=_own_counts)
        w(f"  Rename/behold: {_fnum(len(to_rename_only))}", "info")

        # Logg hva .txt-filer faktisk ble detektert som
        txt_blobs = [z for z in all_blobs if z.lower().endswith(".txt")]
        if txt_blobs:
            txt_by_ext: dict[str, int] = {}
            for z in txt_blobs:
                e = det_results[z][0]
                txt_by_ext[e] = txt_by_ext.get(e, 0) + 1
            parts = ", ".join(f"{n}×{e}" for e, n in sorted(txt_by_ext.items()))
            w(f"  .txt-deteksjon: {parts}", "info")

        # Helsesjekk av LibreOffice før noe sendes dit: en ødelagt installasjon
        # skal gi ÉN tydelig melding, ikke én feil per fil.
        if (to_convert or to_upgrade or to_msg or to_archive or to_wpt) \
                and not stop_ev.is_set():
            _hc_dir = Path(tempfile.mkdtemp(prefix="siard_lo_check_", dir=extract_dir))
            try:
                _hc_ok, _hc_err = lo_health_check(lo_bin, _hc_dir)
            finally:
                shutil.rmtree(str(_hc_dir), ignore_errors=True)
            if not _hc_ok:
                w(f"  LibreOffice-helsesjekk FEILET: {_hc_err}", "feil")
                w(f"  {lo_bin} kan ikke konvertere en enkel tekstfil. Ingen filer "
                  f"er konvertert. Reparer eller installer LibreOffice på nytt, og "
                  f"test med:  soffice --headless --convert-to pdf test.txt", "feil")
                raise LibreOfficeUnavailable(
                    f"LibreOffice fungerer ikke ({_hc_err}) — ingen filer konvertert")
            from siard_workflow.core import lo_runner as _lr
            if _lr.profile_reuse_ok():
                w("  LibreOffice-helsesjekk: OK", "info")
            else:
                w("  LibreOffice-helsesjekk: OK, men denne LibreOffice-versjonen "
                  "henger ved gjenbruk av profil — bruker ny profil per kall "
                  "(ca. 5 s ekstra per kall). Vurder en annen LibreOffice-versjon.",
                  "warn")

        # Steg B2: Arkiver — pakk ut, konverter innhold, repakk
        self._pp_archive_files = []     # arkiv-LOB-er med PDF (Steg B5)
        if to_archive and not stop_ev.is_set():
            self._process_archives(
                to_archive, to_convert, to_rename_only, stats,
                extract_dir, lo_bin, stop_ev, pause_ev,
                csv_log, err_log, w, lock, max_workers=max_w)

        # Steg B3: Formatoppgradering — xls→xlsx, ppt→pptx, doc→docx osv.
        if to_upgrade and not stop_ev.is_set():
            self._upgrade_formats(
                to_upgrade, _upgrade_live, stats,
                extract_dir, lo_bin, stop_ev, pause_ev,
                csv_log, err_log, w, lock)

        # Steg B4: Outlook-e-post → PDF/A (meldingshode + tekst + vedlegg)
        if to_msg and not stop_ev.is_set():
            self._convert_msgs(
                to_msg, stats, extract_dir, lo_bin, stop_ev,
                csv_log, err_log, w, lock, max_w,
                conversion_registry, creg_lock, _standardize_bin)

        # Steg B4b: Extens-bilder (Windows DIB uten filsignatur) → PNG
        if to_extens and not stop_ev.is_set():
            self._convert_extens_images(
                to_extens, stats, extract_dir, stop_ev, csv_log, err_log, w, lock,
                conversion_registry, creg_lock, _standardize_bin)

        # Steg C: Rename-bare — behandle uten GUI-event per fil (kan vaere 100k+)
        # Send kun periodiske stats-oppdateringer for å holde GUI responsiv
        REPORT_INTERVAL = 200   # oppdater GUI hver N fil
        rename_ext_counts: dict[str, int] = {}   # teller per detektert ext
        _standardize_bin = _get_standardize_bin_ext()
        _rn_t0 = _rn_log_t = _time.monotonic()   # loggmelding hvert 30. s (store uttrekk)
        # Hver fil trenger størrelsen (og iblant et navnebytte) fra
        # filsystemet. Én og én fil i én tråd ga ca. 450 filer i sekundet —
        # 54 minutter for 1,46 mill. filer som ikke skulle endres. Kallene
        # gjøres derfor i tråder, en bunke om gangen; alt annet (telling,
        # CSV-logg, konverteringsregister) skjer i samme rekkefølge som før.
        _n_keep = len(to_rename_only)
        _unchanged = getattr(self, "_unchanged_lobs", None)
        _ex_str = str(extract_dir)
        _keep_workers = max(2, min(16, 2 * max_w))
        _keep_pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=_keep_workers, thread_name_prefix="keep")
        try:
            for _b0 in range(0, _n_keep, _KEEP_BATCH):
                if stop_ev.is_set():
                    break
                _plans = []
                _jobs = []
                for idx, zip_sti, ext, mime in to_rename_only[_b0:_b0 + _KEEP_BATCH]:
                    src_ext       = PurePosixPath(zip_sti).suffix.lstrip(".").lower()
                    orig_basename = PurePosixPath(zip_sti).name

                    # Sann innholdstype fra identifiseringen — brukes til telling og
                    # rapport uavhengig av hvilken filendelse resultatfila får. Slik
                    # telles f.eks. XML-innhold i en .txt-fil som «xml» i sammendraget,
                    # mens selve fila beholder .txt-endelsen.
                    content_ext = ext

                    _was_unpacked = zip_sti in _unpacked_blobs

                    # Markup-innhold (xml/html) i en .txt-fil skal IKKE omdøpes til
                    # .xml/.html — behold .txt-endelsen. (Dekker tilfellet der
                    # "Standardiser .bin" er AV; med den PÅ håndteres det også nedenfor.)
                    if content_ext in ("xml", "html", "htm") and src_ext == "txt" \
                            and not _was_unpacked:
                        ext = "txt"

                    # Med "Standardiser .bin"-valg PÅ: LOB-filer beholder ALLTID sin
                    # opprinnelige endelse — .bin forblir .bin selv om innholdet er
                    # detektert som .txt, og .txt forblir .txt selv om detektert som
                    # noe annet. Kun originale .txt-filer skal hete .txt i resultatet.
                    #
                    # UNNTAK: filer som ble pakket ut fra en komprimert container under
                    # deteksjon (zip/gz/bz2/base64/hex). Da er det opprinnelige binær-
                    # formatet borte, og det reelle innholdet (f.eks. XML) skal eksponeres
                    # med riktig filendelse slik at formatet kan detekteres som det det er.
                    if _standardize_bin and src_ext in ("bin", "txt") and not _was_unpacked:
                        ext = src_ext

                    if _standardize_bin and src_ext not in ("bin", "txt") and not _was_unpacked:
                        # Standardiser til .bin — bruk rotstamme (alt før første punktum)
                        # for å håndtere multi-extension filnavn korrekt (f.eks. rec1.txt.rtf.pdf)
                        root_stem  = orig_basename.split('.')[0]
                        new_sti    = str(PurePosixPath(zip_sti).parent / f"{root_stem}.bin")
                        result_ext = "bin"
                        _to_bin    = True
                    else:
                        stem       = PurePosixPath(zip_sti).stem
                        new_sti    = str(PurePosixPath(zip_sti).parent / f"{stem}.{ext}")
                        result_ext = ext
                        _to_bin    = False

                    _plans.append((idx, zip_sti, ext, src_ext, orig_basename,
                                   content_ext, new_sti, result_ext, _to_bin))
                    _jobs.append((
                        _ex_str + os.sep + zip_sti.replace("/", os.sep),
                        None if new_sti == zip_sti
                        else _ex_str + os.sep + new_sti.replace("/", os.sep)))

                # Filsystemdelen for hele bunken, parallelt — svarene i samme rekkefølge
                _sizes = _keep_or_rename_batch(_jobs, _keep_pool, _keep_workers,
                                               full=True)

                for _j, (_plan, (fra_sz, til_sz, _mtime)) in enumerate(zip(_plans, _sizes)):
                    (idx, zip_sti, ext, src_ext, orig_basename,
                     content_ext, new_sti, result_ext, _to_bin) = _plan
                    i = _b0 + _j
                    # Sist endret før steget startet, og ikke skrevet om under
                    # deteksjonen: fila er urørt, og lengde/MD5 i tableX.xml
                    # stemmer fortsatt. (Filer deteksjonen pakket ut eller
                    # dekodet har fått ny endringstid og faller utenfor.)
                    if _unchanged is not None and zip_sti not in _unpacked_blobs:
                        _unchanged.add(_jobs[_j][1] or _jobs[_j][0], _mtime)
                    if _to_bin and conversion_registry is not None and creg_lock is not None:
                        comment = (f"Filinnhold : {content_ext} - "
                                   f"Filendelse endret fra .{src_ext} til .bin")
                        with creg_lock:
                            conversion_registry[orig_basename] = (
                                extract_dir / new_sti, comment)

                    with lock:
                        stats["kept"] += 1
                    # Tell etter INNHOLDSTYPE (xml/html/pdf …), ikke filendelsen, slik at
                    # sammendraget gjenspeiler hva filene faktisk er.
                    rename_ext_counts[content_ext] = rename_ext_counts.get(content_ext, 0) + 1

                    if content_ext == "pdf":
                        # Ghostscript-etterbehandling (B5)
                        _system_pdfs.append(extract_dir / new_sti)

                    if csv_log:
                        if result_ext == "bin" and src_ext != "bin":
                            kommentar = f"Detektert som {content_ext} - standardisert til .bin"
                        elif content_ext != result_ext:
                            # Innhold identifisert som noe annet enn filendelsen (f.eks.
                            # XML i .txt): behold endelsen, men rapporter innholdstypen.
                            kommentar = (f"Filinnhold: {content_ext} - "
                                         f".{result_ext}-endelse beholdt")
                        elif ext == src_ext:
                            kommentar = "Beholdt originalformat"
                        elif content_ext == "pdf":
                            kommentar = "Allerede PDF - ingen konvertering"
                        elif src_ext in ("bin", ""):
                            kommentar = f"Detektert som {content_ext} - endret filendelse"
                        else:
                            kommentar = f"Detektert som {content_ext}"
                        csv_log.write(
                            zip_sti, fra_sz, src_ext,
                            new_sti, til_sz, result_ext,
                            kommentar)

                    if (i + 1) % REPORT_INTERVAL == 0 or i == _n_keep - 1:
                        with lock:
                            s = dict(stats)
                        progress("stats_update", stats=s, done=idx + 1)
                        _rn_now = _time.monotonic()
                        if _rn_now - _rn_log_t >= 30 or i == _n_keep - 1:
                            _rn_log_t = _rn_now
                            _pct = 100.0 * (i + 1) / _n_keep
                            w(f"  Beholdes/omdøpes: {_num(i + 1)}/{_num(_n_keep)} filer "
                              f"({_pct:.0f} %{_eta_text(_rn_t0, _rn_now, _pct)})", "info")
        finally:
            _keep_pool.shutdown(wait=True)

        # Advarsel for arkivformater som beholdes ubehandlet
        _ARCHIVE_WARN = {"7z", "rar"}
        for arc_ext in sorted(_ARCHIVE_WARN & set(rename_ext_counts)):
            cnt = rename_ext_counts[arc_ext]
            w(
                f"  ADVARSEL: {cnt} fil(er) med format '.{arc_ext}' ble beholdt ubehandlet "
                f"(rename_only). Innholdet er ikke tilgjengelig uten utpakking og er "
                f"uegnet for langtidsbevaring.",
                "warn",
            )

        # Send aggregert format-teller for rename-only til GUI
        if rename_ext_counts:
            progress("rename_format_counts", counts=dict(rename_ext_counts))

        if not to_convert and not to_wpt:
            return

        # Steg C2: WPTools-filer — rename til .wpt + generer _ext_wpt.rtf,
        # legg RTF i to_convert for viderekonvertering til PDF/A via LO
        if to_wpt:
            w(f"  Behandler {_fnum(len(to_wpt))} WPTools-filer ...", "info")
            wpt_rtf_for_lo: list[tuple[int, str, str, str]] = []

            for idx, zip_sti, ext, mime in to_wpt:
                if stop_ev.is_set():
                    break
                src_file = extract_dir / zip_sti
                fra_sz   = src_file.stat().st_size if src_file.exists() else 0
                src_ext  = PurePosixPath(zip_sti).suffix.lstrip(".").lower()
                stem     = PurePosixPath(zip_sti).stem
                parent   = PurePosixPath(zip_sti).parent

                # 1. Rename original til .wpt
                wpt_sti  = str(parent / f"{stem}.wpt")
                wpt_path = extract_dir / wpt_sti
                if src_file.exists() and str(src_file) != str(wpt_path):
                    try:
                        src_file.rename(wpt_path)
                    except Exception as exc:
                        w(f"    [FEIL] rename {zip_sti}: {exc}", "feil")
                        wpt_path = src_file

                # 2. Generer _ext_wpt.rtf ved siden av
                rtf_sti  = str(parent / f"{stem}_ext_wpt.rtf")
                rtf_path = extract_dir / rtf_sti
                rtf_ok   = False
                try:
                    wpt_bytes = wpt_path.read_bytes()
                    rtf_bytes = _wpt_to_rtf(wpt_bytes)
                    if rtf_bytes:
                        rtf_path.write_bytes(rtf_bytes)
                        w(f"    [WPT] {stem}.wpt → {stem}_ext_wpt.rtf "
                          f"({_fnum(len(rtf_bytes))} bytes) — sendes til PDF/A", "ok")
                        # Legg RTF-filen i kø for LO-konvertering til PDF/A
                        wpt_rtf_for_lo.append((idx, rtf_sti, "rtf",
                                               "application/rtf"))
                        rtf_ok = True
                        kommentar = "WPTools native — RTF tekstuttrekk sendt til PDF/A"
                        # Registrer mapping slik at _process_file_result kan
                        # navngi sluttfil etter originalens rotstamme (rec13.bin)
                        _wpt_remap[rtf_sti] = {
                            "orig_zip_sti": zip_sti,   # f.eks. ".../rec13.txt"
                            "wpt_sti":      wpt_sti,   # f.eks. ".../rec13.wpt"
                            "src_ext":      src_ext,   # f.eks. "txt"
                        }
                    else:
                        w(f"    [WPT] {stem}.wpt — tekstuttrekk tomt", "warn")
                        kommentar = "WPTools native — tekstuttrekk feilet, beholdt original"
                        if err_log:
                            err_log.write(zip_sti, "wpt", "WPTools-dokument: tekstuttrekk "
                                          "ga ingen tekst — original beholdt")
                except Exception as exc:
                    w(f"    [FEIL] WPT-konvertering {stem}: {exc}", "feil")
                    if err_log:
                        err_log.write(zip_sti, "wpt", f"WPTools-konvertering feilet: {exc}")
                    kommentar = f"WPTools native — feil: {exc}"

                with lock:
                    if rtf_ok:
                        pass   # telles som converted etter LO er ferdig
                    else:
                        stats["kept"] += 1
                    s = dict(stats)

                if csv_log:
                    til_sz = rtf_path.stat().st_size if rtf_path.exists() else 0
                    res_name = (f"{stem}.wpt + {stem}_ext_wpt.rtf → PDF/A"
                                if rtf_ok else f"{stem}.wpt")
                    csv_log.write(
                        zip_sti, fra_sz, src_ext,
                        res_name, til_sz, "wpt+rtf→pdf",
                        kommentar)

            # Rapporter WPT-filer til format-diagram
            if to_wpt:
                progress("rename_format_counts", counts={"wpt": len(to_wpt)})

            # Legg WPT-genererte RTF-filer til vanlig konvertering
            if wpt_rtf_for_lo:
                w(f"  {len(wpt_rtf_for_lo)} WPT-RTF-filer legges til batch", "info")
                to_convert = list(to_convert) + wpt_rtf_for_lo

        if not to_convert:
            return

        # Steg D: LO batch-konvertering
        # Smart batch-fordeling: lo_batch_size er MAKS — bruk mindre batcher
        # når filantallet er for lite til å fylle alle workers. F.eks. 149 filer
        # med max=100/workers=8 ville gitt 2 batcher (100+49) = bare 2 workers
        # aktive. Med ceil(149/8) = 19 får vi 8 batcher à ~19 filer = full
        # parallellisme.
        import math as _math
        max_batch     = max(1, self.params["lo_batch_size"])
        n_to_convert  = len(to_convert)
        ideal_batch   = max(1, _math.ceil(n_to_convert / max_w))
        batch_size    = min(max_batch, ideal_batch)
        all_batches   = [to_convert[i:i+batch_size]
                         for i in range(0, n_to_convert, batch_size)]
        # Unik per kjøring (se _convert_all) — aldri delt med andre kjøringer
        if lo_run_root is None:
            lo_run_root = Path(tempfile.mkdtemp(prefix="siard_lo_", dir=extract_dir.parent))
        profiles_root = lo_run_root / "profiles"
        profiles_root.mkdir(exist_ok=True)

        _zip_to_idx = {zip_sti: idx
                       for idx, zip_sti, _, _
                       in to_convert}

        w(f"  LO: {len(all_batches)} batch(er) à ~{batch_size} filer "
          f"(maks {max_batch}), {max_w} parallelle instanser", "info")

        pdfa_version = self.params.get("pdfa_version", _PDFA_DEFAULT)
        pdfa_filter  = _build_pdfa_filter(pdfa_version)
        w(f"  PDF/A-format: {pdfa_version}", "info")
        if pdfa_version in _PDFA_PRODUCED:
            w(f"    LibreOffice lager bare nivå B — filene blir "
              f"{_PDFA_PRODUCED[pdfa_version]}", "info")

        # Opprett et fast antall gjenbrukbare profiler — én per worker.
        # Disse initialiseres én gang og gjenbrukes for alle batches.
        # Unngår at Windows-filsystemet overbelastes av tusenvis av
        # opprett/slett-sykluser som kan korruptere LO-profilen.
        worker_profiles: list[Path] = []
        for wi in range(max_w):
            pd = profiles_root / f"worker{wi}"
            pd.mkdir(exist_ok=True)
            worker_profiles.append(pd)

        # Semaphore-basert tildeling av profil per worker-slot
        import queue as _queue
        profile_pool: _queue.Queue = _queue.Queue()
        for pd in worker_profiles:
            profile_pool.put(pd)

        def _lo_profile_url(profile_dir: Path) -> str:
            return profile_dir.as_uri()

        # ── Vaktpost (core/lo_watchdog.py) ───────────────────────────────────
        # LibreOffice avbrytes bare når den står STILLE (ingen CPU-bruk, ingen
        # lesing/skriving, ingen ny PDF) — ikke fordi en stor fil tar tid.
        # Filer fra `lo_large_file_mb` holdes utenfor batchene og kjøres til
        # slutt, én per LibreOffice. Det samme gjelder fila LibreOffice sto
        # stille på da en batch ble avbrutt (i stedet for å halvere batchen
        # gjentatte ganger rundt samme fil).
        from siard_workflow.core import lo_runner as _lo_runner
        from siard_workflow.core.lo_watchdog import watch_process as _watch_lo
        import time as _time_wd
        _lo_ceiling = _lo_runner.max_active_seconds()
        _lo_block   = _lo_runner.block_external()
        _lo_ignore  = (_lo_runner.sink_port(),) if _lo_block else ()
        _lo_alive   = [_time_wd.monotonic()]    # siste aktivitet i en LO-prosess

        def _lo_touch() -> None:
            _lo_alive[0] = _time_wd.monotonic()

        try:
            from settings import get_config as _get_cfg_lo
            _large_mb = max(0, int(_get_cfg_lo("lo_large_file_mb", 20) or 0))
        except Exception:
            _large_mb = 20
        _large_bytes = _large_mb * 1024 * 1024
        iso_lock: threading.Lock = threading.Lock()
        iso_large: list = []        # store filer
        iso_hung:  list = []        # filer LibreOffice sto stille på
        _iso_seen: set = set()      # zip-stier som alt er satt til side
        _iso_phase = [False]        # True når «alene»-rundene kjører

        def _defer_large(items: list) -> list:
            """Ta store filer ut av en batch — de kjøres alene til slutt."""
            if not _large_bytes or _iso_phase[0]:
                return items
            keep = []
            for it in items:
                try:
                    big = (extract_dir / it[1]).stat().st_size >= _large_bytes
                except OSError:
                    big = False
                if big:
                    with iso_lock:
                        if it[1] not in _iso_seen:      # aldri to ganger
                            _iso_seen.add(it[1])
                            iso_large.append(it)
                else:
                    keep.append(it)
            return keep

        def _set_aside_hung(orig, zip_sti: str) -> None:
            with iso_lock:
                if zip_sti in _iso_seen:
                    return
                _iso_seen.add(zip_sti)
                iso_hung.append(orig)
            w(f"    {PurePosixPath(zip_sti).name}: LibreOffice sto stille på denne "
              f"fila — kjøres alene til slutt", "info")

        if _lo_block:
            w("  Lenket innhold (bilder o.l. på nett/filservere) hentes ikke "
              "under konverteringen", "info")
        if _large_bytes:
            w(f"  Filer fra {_large_mb} MB konverteres til slutt, én per "
              f"LibreOffice", "info")

        def _run_lo_chunk(items: list, batch_tag: str,
                          profile_dir: Path, timeout: int,
                          work_root: Path,
                          activity_timeout: "int | None" = None) -> tuple[bool, str, list[tuple[Path,str,str,str]], bool]:
            """
            Kjør LO på en liste filer. Returnerer (lo_ok, lo_err, input_map, hang).
            input_map = [(batch_file, zip_sti, ext, mime), ...]
            activity_timeout: sekunder LibreOffice kan stå stille (ingen CPU-
            bruk, ingen ny PDF) før den stoppes (vaktposten).
            hang: True når vaktposten avbrøt LibreOffice.
            """
            out_dir = work_root / "out"
            work_root.mkdir(exist_ok=True)
            out_dir.mkdir(exist_ok=True)

            input_map: list[tuple[Path, str, str, str]] = []
            for item_i, (_, zip_sti, ext, mime) in enumerate(items):
                src = extract_dir / zip_sti
                if not src.exists():
                    continue
                dst_name = f"{batch_tag}_{item_i:04d}_{src.stem}.{ext}"
                dst      = work_root / dst_name
                try:
                    shutil.copy2(src, dst)
                    if ext == "rtf":
                        raw      = dst.read_bytes()
                        stripped = _strip_rtf_ole_objects(raw)
                        if stripped != raw:
                            dst.write_bytes(stripped)
                    input_map.append((dst, zip_sti, ext, mime))
                except Exception as exc:
                    w(f"    Kopi feilet {zip_sti}: {exc}", "feil")

            if not input_map:
                return True, "", [], False

            _hung = [False]
            from siard_workflow.core.lo_runner import prepare_profile as _prep
            _prep(profile_dir)      # ny profil per kall hvis gjenbruk henger
            cmd = [
                lo_bin,
                f"-env:UserInstallation={_lo_profile_url(profile_dir)}",
                "--headless", "--norestore", "--nofirststartwizard",
                "--convert-to", pdfa_filter,
                "--outdir", str(out_dir),
            ] + [str(f) for f, _, _, _ in input_map]

            lo_ok  = False
            lo_err = ""

            # Prosesstre avsluttes med core/proc_kill.kill_process_tree: bare EKTE
            # barn (opprettet etter LibreOffice og før den avsluttet) — aldri en
            # gjenbrukt PID, aldri programmet selv (se modulens forklaring).
            from siard_workflow.core.proc_kill import kill_process_tree as _kill_tree

            def _popen(c) -> subprocess.Popen:
                from siard_workflow.core.subproc import hidden_kwargs
                kwargs: dict = dict(
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    **hidden_kwargs(),
                )
                if sys.platform != "win32":
                    kwargs["start_new_session"] = True
                return subprocess.Popen(c, **kwargs)

            def _run_with_timeout(c, t) -> tuple[bool, str]:
                """
                Kjør LO med aktivitetsvakt (core/lo_watchdog.py). Retur når
                LibreOffice er ferdig, eller når den har stått stille i
                ACTIVITY_TIMEOUT sekunder. `t` brukes bare som frist når
                aktivitet ikke kan måles (psutil mangler).
                Reader-tråder er daemon og avsluttes automatisk ved prosess-kill.
                """
                # sekunder stille → kill
                ACTIVITY_TIMEOUT = activity_timeout or self._LO_BATCH_IDLE
                STARTUP_GRACE    = min(15, ACTIVITY_TIMEOUT)
                _hung[0] = False

                stdout_buf: list[str] = []
                stderr_buf: list[str] = []
                stop_read  = threading.Event()
                p          = None

                def _read_pipe(pipe, buf):
                    """Les pipe ikke-blokkerende; stopper når stop_read settes."""
                    try:
                        while not stop_read.is_set():
                            line = pipe.readline()
                            if not line:
                                break
                            buf.append(line)
                    except Exception:
                        pass

                out_dir_watch = work_root / "out"
                def _pdf_count() -> int:
                    try:
                        return sum(1 for f in out_dir_watch.iterdir()
                                   if f.suffix.lower() == ".pdf")
                    except Exception:
                        return 0

                def _kill_and_clean(proc) -> None:
                    """Drep prosess og lukk pipes — alltid ikke-blokkerende."""
                    stop_read.set()
                    if proc is None:
                        return
                    try:
                        # Drep prosessen FØRST — dette sender EOF til pipes og
                        # unblokker readline() slik at pipe.close() ikke henger.
                        # Popen-objektet (ikke PID) — se proc_kill.
                        _kill_tree(proc)
                        # Lukk pipe-handles etter prosessen er drept
                        for pipe in (proc.stdin, proc.stdout, proc.stderr):
                            try:
                                if pipe: pipe.close()
                            except Exception:
                                pass
                    except Exception:
                        pass

                try:
                    p = _popen(c)
                    t_out = threading.Thread(
                        target=_read_pipe, args=(p.stdout, stdout_buf), daemon=True)
                    t_err = threading.Thread(
                        target=_read_pipe, args=(p.stderr, stderr_buf), daemon=True)
                    t_out.start()
                    t_err.start()

                    res = _watch_lo(
                        p, idle_limit=ACTIVITY_TIMEOUT, count_outputs=_pdf_count,
                        ceiling=_lo_ceiling, grace=STARTUP_GRACE,
                        legacy_deadline=t, stop=stop_ev.is_set, note=w,
                        touch=_lo_touch, tag=batch_tag, ignore_ports=_lo_ignore)

                    if res.status == "exited":
                        # LO ferdig — vent maks 1s på reader-tråder
                        t_out.join(timeout=1)
                        t_err.join(timeout=1)
                        ok  = p.returncode == 0
                        err = _lo_err_text("".join(stderr_buf)
                                           or "".join(stdout_buf))
                        return ok, ("" if ok else err[:300])
                    if res.status == "stopped":
                        return False, "Stoppet"

                    # Vaktposten avbrøt: LibreOffice sto stille (eller taket nådd)
                    _hung[0] = True
                    msg = res.message
                    try:
                        if len(input_map) == 1:
                            f0, z0 = input_map[0][0], input_map[0][1]
                            sz = f0.stat().st_size
                            msg += ". Filstørrelse " + (
                                f"{sz / (1024 * 1024):.1f}".replace(".", ",") + " MB"
                                if sz >= 1024 * 1024 else f"{max(1, sz // 1024)} kB")
                            where = PurePosixPath(z0).name
                        else:
                            where = (f"{len(input_map)} filer i batchen, "
                                     f"{_pdf_count()} ferdige")
                    except Exception:
                        where = "(ukjent)"
                    w(f"  [VAKTPOST] {batch_tag}: {msg}. Filer: {where}", "warn")
                    return False, msg

                except Exception as exc:
                    return False, str(exc)
                finally:
                    # Kjør kill i daemon-tråd — maks 2s, aldri blokkerende
                    _kt = threading.Thread(target=_kill_and_clean, args=(p,), daemon=True)
                    _kt.start()
                    _kt.join(timeout=2)
                    if _kt.is_alive():
                        w(f"  [ADVARSEL] Kill-tråd svarte ikke etter 2s — fortsetter", "warn")

            lo_ok, lo_err = _run_with_timeout(cmd, timeout)
            if not lo_ok and lo_err and \
                    ("UserInstallation" in lo_err or "Fatal Error" in lo_err):
                # Korrupt profil — reset og ett nytt forsøk
                shutil.rmtree(profile_dir, ignore_errors=True)
                profile_dir.mkdir(exist_ok=True)
                _prep(profile_dir)      # innstillingene mot eksterne oppslag
                lo_ok, lo_err = _run_with_timeout(cmd, timeout)
                if lo_ok:
                    w("  OK etter profil-tilbakestilling", "ok")

            return lo_ok, lo_err, input_map, _hung[0]

        def _process_file_result(
                batch_file: Path, zip_sti: str, ext: str,
                out_dir: Path, lo_ok: bool, lo_err: str) -> None:
            """Håndter resultatet for én fil: flytt PDF eller behold original."""
            filename      = PurePosixPath(zip_sti).name
            orig_basename = PurePosixPath(zip_sti).name
            _conflict     = False
            pdf_path  = out_dir / (batch_file.stem + ".pdf")
            ok_this   = pdf_path.exists()

            orig_file = extract_dir / zip_sti
            fra_sz    = orig_file.stat().st_size if orig_file.exists() else 0
            src_ext   = PurePosixPath(zip_sti).suffix.lstrip(".").lower()
            pdf_sti   = None  # settes i ok_this-blokken

            # WPT-spesialbehandling: RTF-filen ble generert fra en WPT-kilde
            _wpt_info = _wpt_remap.get(zip_sti) if _standardize_bin else None

            if ok_this:
                stem_base = PurePosixPath(zip_sti).stem

                if _standardize_bin:
                    if _wpt_info:
                        # WPT-konvertert: sluttfil navngis etter ORIGINAL blob-stamme
                        # f.eks. rec13.txt → rec13.bin (ikke rec13_ext_wpt.bin)
                        orig_zip_sti   = _wpt_info["orig_zip_sti"]
                        orig_src_ext   = _wpt_info["src_ext"]
                        creg_basename  = PurePosixPath(orig_zip_sti).name
                        root_stem      = creg_basename.split('.')[0]
                        pdf_sti        = str(PurePosixPath(orig_zip_sti).parent
                                             / f"{root_stem}.bin")
                        _creg_comment  = (f"Filinnhold konvertert : .wpt til .pdf"
                                          f" - Filendelse endret fra .{orig_src_ext}"
                                          f" til .bin")
                    else:
                        # Normal standardize: sluttfil heter <rotstamme>.bin
                        creg_basename  = orig_basename
                        root_stem      = orig_basename.split('.')[0]
                        pdf_sti        = str(PurePosixPath(zip_sti).parent
                                             / f"{root_stem}.bin")
                        if src_ext == "bin":
                            _creg_comment = (f"Filinnhold konvertert : .{ext} til .pdf"
                                             f" - Filendelse (.bin) beholdt")
                        else:
                            _creg_comment = (f"Filinnhold konvertert : .{ext} til .pdf"
                                             f" - Filendelse endret fra .{src_ext} til .bin")
                else:
                    # Standard: record001.bin (doc) → record001.doc.pdf
                    creg_basename  = orig_basename
                    final_stem     = f"{stem_base}.{ext}"
                    pdf_sti        = str(PurePosixPath(zip_sti).parent /
                                         (final_stem + ".pdf"))
                    _creg_comment  = None

                pdf_target = extract_dir / pdf_sti
                pdf_target.parent.mkdir(parents=True, exist_ok=True)
                try:
                    # Aldri over en annen LOB med samme stamme (andre rader)
                    if _target_taken(pdf_target, extract_dir / zip_sti):
                        raise _NameConflict(pdf_target.name)
                    shutil.move(str(pdf_path), str(pdf_target))
                    self._remember_digest(pdf_target)
                    # Slett kildefilen — men ikke hvis den er lik målfilen
                    # (f.eks. _standardize_bin med src_ext=bin: pdf_target == orig)
                    orig = extract_dir / zip_sti
                    if orig.exists() and orig.resolve() != pdf_target.resolve():
                        orig.unlink()
                    # WPT: slett også .wpt-filen slik at kun .bin gjenstår
                    if _wpt_info:
                        _wpt_path = extract_dir / _wpt_info["wpt_sti"]
                        _wpt_path.unlink(missing_ok=True)
                    result_ext = "bin" if _standardize_bin else "pdf"
                    file_ok    = True
                    _produced_pdfs.append(pdf_target)
                    if _standardize_bin and conversion_registry is not None \
                            and creg_lock is not None and _creg_comment:
                        with creg_lock:
                            conversion_registry[creg_basename] = (pdf_target,
                                                                   _creg_comment)
                except _NameConflict as exc:
                    w(f"    NAVNEKONFLIKT {zip_sti}: {exc} finnes allerede og tilhører "
                      f"en annen LOB — ikke konvertert, originalen beholdes uendret",
                      "feil")
                    if err_log:
                        err_log.write(zip_sti, ext,
                                      f"Navnekonflikt: {exc} finnes allerede (annen LOB) "
                                      "— ikke konvertert, original beholdt",
                                      "navnekonflikt")
                    result_ext = ext
                    file_ok    = False
                    _conflict  = True
                except Exception as exc:
                    w(f"    Flytt feilet {filename}: {exc}", "feil")
                    result_ext = ext
                    file_ok    = False
            else:
                result_ext = ext
                file_ok    = False

            with lock:
                if file_ok:
                    stats["converted"] += 1
                elif _conflict:
                    stats["name_conflicts"] = stats.get("name_conflicts", 0) + 1
                else:
                    if _standardize_bin:
                        # Konvertering feilet — omdøp til .bin (rotstamme) uansett
                        _fail_root = orig_basename.split('.')[0]
                        _fail_new  = str(PurePosixPath(zip_sti).parent
                                         / f"{_fail_root}.bin")
                        _fail_old  = extract_dir / zip_sti
                        _fail_tgt  = extract_dir / _fail_new
                        if _fail_old.exists() and _fail_new != zip_sti:
                            try:
                                _fail_old.rename(_fail_tgt)
                            except Exception:
                                pass
                        result_ext = "bin"
                    else:
                        self._rename_file(extract_dir, zip_sti, ext)
                    stats["failed"] += 1
                    w(f"  Konvertering feilet: {filename} — beholder som "
                      f".{'bin' if _standardize_bin else ext}"
                      + (f" ({lo_err[:120]})" if lo_err else ""), "warn")
                    # Loggfør til feilogg
                    if err_log:
                        err_log.write(zip_sti, ext, _err_clean(lo_err or "Ingen PDF produsert"))
            if csv_log:
                if file_ok and pdf_sti:
                    til_file = extract_dir / pdf_sti
                elif _standardize_bin:
                    _r = orig_basename.split('.')[0]
                    til_file = extract_dir / str(PurePosixPath(zip_sti).parent
                                                 / f"{_r}.bin")
                else:
                    til_file = extract_dir / (
                        str(PurePosixPath(zip_sti).parent /
                            (PurePosixPath(zip_sti).stem + f".{result_ext}")))
                til_sz    = til_file.stat().st_size if til_file.exists() else 0
                kommentar = ("Konvertert til PDF/A" if file_ok
                             else f"Konvertering feilet: {lo_err[:120]}" if lo_err
                             else "Ingen PDF produsert — mulig korrupt fil")
                csv_log.write(
                    zip_sti, fra_sz, src_ext,
                    str(PurePosixPath(zip_sti).parent / Path(str(til_file)).name),
                    til_sz, result_ext,
                    kommentar)

            with lock:
                stats["detected"] += 1
                s = dict(stats)

            fidx = _zip_to_idx.get(zip_sti, 0)
            progress("file_done",
                     idx=fidx,
                     filename=filename,
                     detected_ext=ext,
                     result_ext=result_ext,
                     ok=file_ok,
                     msg="konvertert til PDF/A" if file_ok else f"feilet -> .{ext}",
                     stats=s)
            if not file_ok and lo_err:
                progress("error", file=filename, error=lo_err[:120])

        def _run_one_batch(items: list, batch_tag: str,
                           profile_dir: Path, timeout: int,
                           work_root: Path) -> list:
            """
            Kjør én batch. Vellykkede filer flyttes til PDF/A umiddelbart.
            Returnerer liste av items som ikke ble konvertert (for retry).
            Store filer tas ut først (kjøres alene til slutt).
            """
            items = _defer_large(items)
            if not items:
                return []
            lo_ok, lo_err, input_map, hung = _run_lo_chunk(
                items, batch_tag, profile_dir, timeout, work_root)

            failed_items = []
            # LibreOffice tar filene i rekkefølge: den første uten PDF er den
            # som den sto stille på da vaktposten avbrøt.
            suspect = hung and len(input_map) > 1
            for batch_file, zip_sti, ext, mime in input_map:
                if stop_ev.is_set():
                    break
                pdf_exists = (work_root / "out" / (batch_file.stem + ".pdf")).exists()
                if pdf_exists:
                    _process_file_result(
                        batch_file, zip_sti, ext,
                        work_root / "out", True, "")
                else:
                    # Ikke marker som feilet ennå — legg i retry-liste
                    orig = next((it for it in items if it[1] == zip_sti), None)
                    if orig and suspect:
                        suspect = False
                        _set_aside_hung(orig, zip_sti)
                    elif orig:
                        failed_items.append(orig)

            shutil.rmtree(work_root, ignore_errors=True)
            return failed_items

        def _run_batch(batch_idx_and_batch: tuple[int, list]) -> None:
            batch_idx, batch = batch_idx_and_batch

            if stop_ev.is_set():
                return
            while pause_ev.is_set():
                if stop_ev.is_set():
                    return
                import time as _t; _t.sleep(0.1)

            profile_dir = None
            while profile_dir is None:
                if stop_ev.is_set():
                    return
                try:
                    import queue as _queue
                    profile_dir = profile_pool.get(timeout=5)
                except _queue.Empty:
                    continue
            try:
                timeout   = self.params["lo_timeout"]
                work_root = lo_run_root / f"b{batch_idx}"

                w(f"  Batch {batch_idx+1}/{len(all_batches)}: "
                  f"{len(batch)} filer (profil {profile_dir.name})", "info")

                try:
                    failed = _run_one_batch(
                        batch, f"b{batch_idx}", profile_dir, timeout, work_root)
                    if failed:
                        with retry_lock:
                            retry_list.extend(failed)
                except Exception as exc:
                    w(f"  [FEIL] Batch {batch_idx+1} krasjet: {exc} — "
                      f"filer legges til nytt forsøk", "feil")
                    with retry_lock:
                        retry_list.extend(batch)
                    shutil.rmtree(work_root, ignore_errors=True)
            finally:
                profile_pool.put(profile_dir)

        retry_lock: threading.Lock = threading.Lock()
        retry_list: list = []

        # Kjør alle batches parallelt
        indexed    = list(enumerate(all_batches))
        import time as _time_mod
        _hb_stop   = threading.Event()   # dedikert stopp for heartbeat

        with concurrent.futures.ThreadPoolExecutor(max_workers=max_w) as pool:
            fs = {pool.submit(_run_batch, ib): ib[0] for ib in indexed}

            _last_done   = [0]
            _last_report = [_time_mod.monotonic()]

            def _heartbeat():
                while not _hb_stop.is_set():
                    _time_mod.sleep(60)
                    if _hb_stop.is_set():
                        break
                    # Aktivitet i en LibreOffice-prosess (CPU-bruk, ny PDF) er
                    # fremgang selv om ingen batch er ferdig (store dokumenter)
                    elapsed = _time_mod.monotonic() - max(_last_report[0],
                                                           _lo_alive[0])
                    done_now = sum(1 for f in fs if f.done())
                    pending  = sum(1 for f in fs if not f.done())
                    if done_now == _last_done[0] and elapsed >= 55:
                        w(f"  [HJERTESLAG] {done_now}/{len(fs)} ferdig, "
                          f"{pending} venter, ingen fremgang siste {elapsed:.0f}s", "warn")

                        # Dump stack traces for alle aktive tråder
                        if elapsed >= 120:
                            import traceback as _tb
                            frames = []
                            for tid, frame in sys._current_frames().items():
                                # Finn siste relevante frame
                                stack = _tb.extract_stack(frame)
                                relevant = [
                                    f"L{f.lineno} {f.name}() — {f.line}"
                                    for f in stack
                                    if any(k in (f.filename or "")
                                           for k in ("blob_convert", "blob_csv",
                                                     "subprocess", "rmtree"))
                                    and f.line
                                ]
                                if relevant:
                                    frames.append(
                                        f"  Tråd {tid}: " + " → ".join(relevant[-3:]))
                            if frames:
                                w("  [HEARTBEAT] Stack-traces:\n" +
                                  "\n".join(frames[:10]), "warn")

                        # Etter 10 minutter uten fremgang — avbryt
                        if elapsed >= 600:
                            w(f"  [HJERTESLAG] 10 min uten fremgang — avbryter", "feil")
                            stop_ev.set()
                            for f in fs:
                                f.cancel()
                            _hb_stop.set()
                            break
                    elif done_now != _last_done[0]:
                        _last_done[0]   = done_now
                        _last_report[0] = _time_mod.monotonic()

            hb = threading.Thread(target=_heartbeat, daemon=True)
            hb.start()

            for fut in concurrent.futures.as_completed(fs):
                if stop_ev.is_set():
                    for f in fs:
                        f.cancel()
                    break
                try:
                    fut.result()
                except Exception as exc:
                    w(f"  Batch-fremtidsfeil: {exc}", "feil")

        # Stopp heartbeat
        _hb_stop.set()

        # Nullstill stop_ev hvis det var heartbeat som satte den — IKKE ved stopp
        # fra brukeren (da skal steget avsluttes som avbrutt, ikke fortsette med
        # nye forsøk og XML-patching)
        if not pause_ev.is_set() and not self._user_stopped():
            stop_ev.clear()

        # ── Retry: halverende batcher (bisection) ────────────────────────────
        # Ved feil tas filene IKKE rett til enkeltvis behandling. De ukonverterte
        # filene kjøres på nytt i batcher à batch_size/2, og for hver runde
        # halveres størrelsen (… → 1). Slik isoleres den/de problematiske filene
        # gradvis, mens de øvrige filene fortsatt konverteres i effektive batcher.
        # Kun i siste runde (størrelse 1) markeres gjenværende filer som feilet.
        if (retry_list or iso_large or iso_hung) and not stop_ev.is_set():
            # Brukes bare som frist når aktivitet ikke kan måles (psutil mangler)
            retry_timeout = min(60, self.params["lo_timeout"])
            # Siste runde og filer som kjøres alene: LibreOffice avbrytes først
            # når den har stått helt stille så lenge (innstillingen «Maks
            # ventetid uten aktivitet»). Arbeider den, får den fortsette.
            final_timeout = max(self._LO_BATCH_IDLE, self.params["lo_timeout"])
            converted_before = stats.get("converted", 0)
            total_retry = len(retry_list)

            def _run_retry_round(items: list, size: int, final: bool,
                                 workers: "int | None" = None,
                                 tag: str = "retry") -> list:
                """Kjør `items` i batcher à `size` parallelt. Returner filer som
                FORTSATT feilet. final=True → marker gjenværende som endelig
                feilet (stats['failed'] + err_log); ellers samles de til ny runde."""
                rbatches = [items[i:i + size]
                            for i in range(0, len(items), size)]
                still_lock = threading.Lock()
                still: list = []

                def _run_rb(rb_args):
                    rb_idx, rb_items = rb_args
                    local_failed: list = []
                    rb_items = _defer_large(rb_items)   # store filer: alene til slutt
                    if not rb_items:
                        return
                    if stop_ev.is_set():
                        with still_lock:
                            still.extend(rb_items)
                        return
                    while pause_ev.is_set():
                        if stop_ev.is_set():
                            with still_lock:
                                still.extend(rb_items)
                            return
                        import time as _t; _t.sleep(0.1)
                    rb_profile = None
                    while rb_profile is None:
                        if stop_ev.is_set():
                            with still_lock:
                                still.extend(rb_items)
                            return
                        try:
                            import queue as _qr
                            rb_profile = profile_pool.get(timeout=5)
                        except _qr.Empty:
                            continue
                    try:
                        retry_root = lo_run_root / f"{tag}_s{size}_b{rb_idx}"
                        # Siste runde (én fil per kjøring): fila regnes først som
                        # feilet når LibreOffice har stått stille i hele fristen.
                        lo_ok, lo_err, input_map, hung = _run_lo_chunk(
                            rb_items, f"{tag}_s{size}_b{rb_idx}", rb_profile,
                            final_timeout if final else retry_timeout, retry_root,
                            activity_timeout=(final_timeout if final
                                              else self._LO_BATCH_IDLE))
                        expected = {zip_sti: (ext, mime)
                                    for _, zip_sti, ext, mime in rb_items}
                        processed: set = set()
                        suspect = hung and not final and len(input_map) > 1
                        for batch_file, zip_sti, ext, mime in input_map:
                            if stop_ev.is_set():
                                break
                            processed.add(zip_sti)
                            pdf_ok = (retry_root / "out" /
                                      (batch_file.stem + ".pdf")).exists()
                            if pdf_ok:
                                _process_file_result(
                                    batch_file, zip_sti, ext,
                                    retry_root / "out", True, "")
                            elif final:
                                _process_file_result(
                                    batch_file, zip_sti, ext, retry_root / "out",
                                    False, lo_err or "Ingen PDF produsert")
                                # «Konvertering feilet: …» er alt logget for fila
                            else:
                                orig = next((it for it in rb_items
                                             if it[1] == zip_sti), None)
                                if orig and suspect:
                                    suspect = False
                                    _set_aside_hung(orig, zip_sti)
                                elif orig:
                                    local_failed.append(orig)
                        # Filer som ikke kom med i input_map (staging/kopi feilet)
                        for zip_sti, (ext, mime) in expected.items():
                            if zip_sti in processed:
                                continue
                            orig = next((it for it in rb_items
                                         if it[1] == zip_sti), None)
                            if final:
                                self._rename_file(extract_dir, zip_sti, ext)
                                with lock:
                                    stats["failed"] += 1
                                if err_log:
                                    err_log.write(zip_sti, ext, "Retry kopi-feil")
                            elif orig:
                                local_failed.append(orig)
                        shutil.rmtree(retry_root, ignore_errors=True)
                    except Exception as exc:
                        # Bare DENNE retry-batchen feiler — send filene videre til
                        # neste (mindre) runde i stedet for å felle dem.
                        w(f"    Retry-batch (à {size}) krasjet: {exc}", "warn")
                        if final:
                            for _, zip_sti, ext, mime in rb_items:
                                self._rename_file(extract_dir, zip_sti, ext)
                                with lock:
                                    stats["failed"] += 1
                                if err_log:
                                    err_log.write(zip_sti, ext,
                                                  f"Retry-krasj: {exc}")
                        else:
                            local_failed.extend(rb_items)
                    finally:
                        profile_pool.put(rb_profile)
                    if local_failed:
                        with still_lock:
                            still.extend(local_failed)

                with concurrent.futures.ThreadPoolExecutor(
                        max_workers=max(1, workers or max_w)) as rpool:
                    list(rpool.map(_run_rb, enumerate(rbatches)))
                return still

            pending = retry_list
            size = max(1, batch_size // 2)
            round_no = 0
            while pending and not stop_ev.is_set():
                final = (size <= 1)
                round_no += 1
                w(f"  Nytt forsøk (runde {round_no}): {len(pending)} filer i "
                  f"batcher à {size}, {max_w} worker(e) "
                  + (f"(siste runde: avbrytes først etter {final_timeout} s "
                     f"uten aktivitet) ..." if final
                     else f"({self._LO_BATCH_IDLE} s uten aktivitet → fila "
                          f"kjøres alene til slutt) ..."),
                  "info")
                pending = _run_retry_round(pending, size, final)
                if final:
                    break
                size = max(1, size // 2)

            if total_retry:
                retry_ok = stats.get("converted", 0) - converted_before
                w(f"  Nytt forsøk ferdig: {retry_ok}/{total_retry} konvertert "
                  f"i {round_no} runde(r)", "info")

            # ── Filer som kjøres alene: én fil per LibreOffice ───────────────
            # Ingen tidsgrense så lenge LibreOffice arbeider — bare stillstand
            # i `final_timeout` sekunder (eller taket «Maks tid per fil»)
            # avbryter. Feiler fila her, er det endelig.
            _iso_phase[0] = True
            if iso_hung and not stop_ev.is_set():
                _n_before = stats.get("converted", 0)
                _hung_now = list(iso_hung)
                w(f"  {len(_hung_now)} fil(er) som LibreOffice sto stille på, "
                  f"kjøres nå alene (avbrytes først etter {final_timeout} s "
                  f"uten aktivitet) ...", "info")
                _run_retry_round(_hung_now, 1, True, tag="alene")
                w(f"  Kjørt alene: {stats.get('converted', 0) - _n_before}/"
                  f"{len(_hung_now)} konvertert", "info")
            if iso_large and not stop_ev.is_set():
                _n_before = stats.get("converted", 0)

                def _size_of(it) -> int:
                    try:
                        return (extract_dir / it[1]).stat().st_size
                    except OSError:
                        return 0
                _large_now = sorted(iso_large, key=_size_of)   # minste først
                # Store dokumenter kan trenge et par GB hver
                try:
                    from siard_workflow.core import sysmem as _sysmem
                    _avail = _sysmem.available_memory_bytes() or 0
                except Exception:
                    _avail = 0
                large_w = max(1, min(max_w, 4))
                if _avail:
                    large_w = max(1, min(large_w, int(_avail // (3 * 1024 ** 3))))
                w(f"  {len(_large_now)} stor(e) fil(er) (fra {_large_mb} MB) "
                  f"konverteres nå én per LibreOffice, {large_w} om gangen. "
                  f"Ingen tidsgrense så lenge LibreOffice arbeider"
                  + (f" (tak: {int(_lo_ceiling // 60)} min)" if _lo_ceiling else "")
                  + " ...", "info")
                _run_retry_round(_large_now, 1, True, workers=large_w, tag="stor")
                w(f"  Store filer: {stats.get('converted', 0) - _n_before}/"
                  f"{len(_large_now)} konvertert", "info")

        # Rydd profiler ved slutten
        shutil.rmtree(profiles_root, ignore_errors=True)



    def _upgrade_formats(self,
                         to_upgrade:    list,
                         upgrade_map:   dict,
                         stats:         dict,
                         extract_dir:   Path,
                         lo_bin:        str,
                         stop_ev:       threading.Event,
                         pause_ev:      threading.Event,
                         csv_log,
                         err_log,
                         w,
                         lock:          threading.Lock) -> None:
        """
        Oppgrader eldre Office-formater til nyere åpne formater via LibreOffice.

        Konverteringstabellen (fra config.json «lo_upgrade»):
            xls/xlt  → xlsx   (Calc OOXML)
            ppt/pot  → pptx   (Impress OOXML)
            doc/dot  → docx   (Writer OOXML)

        Navngivning: record001.xls → record001.xls.xlsx
        Filer som feiler beholdes i originalformat og telles som «kept».
        """
        # LO filter-strenger per målformat
        _LO_FILTERS: dict[str, str] = {
            "xlsx": "Calc MS Excel 2007 XML",
            "pptx": "Impress MS PowerPoint 2007 XML",
            "docx": "MS Word 2007 XML",
        }

        def _lo_convert(src: Path, target_ext: str, work_dir: Path) -> Path | None:
            """Konverter én fil med LO til target_ext. Returnerer resultat-fil eller None."""
            lo_filter = _LO_FILTERS.get(target_ext)
            if not lo_filter:
                return None
            out_dir = work_dir / "out"
            out_dir.mkdir(parents=True, exist_ok=True)
            filter_str = f"{target_ext}:{lo_filter}"
            try:
                from siard_workflow.core import lo_runner as _lr
                _lr.convert(lo_bin, src, out_dir, filter_str, work_dir / "lo_profile",
                            self.params.get("lo_timeout", 300))
                # LO skriver til out_dir/<stem>.<target_ext>
                expected = out_dir / (src.stem + "." + target_ext)
                if expected.exists() and expected.stat().st_size > 0:
                    return expected
                # Søk etter noen fil med riktig endelse
                for f in out_dir.iterdir():
                    if f.suffix.lower() == "." + target_ext and f.stat().st_size > 0:
                        return f
            except Exception:
                pass
            return None

        max_w = max(1, min(self.params.get("max_workers", 4), os.cpu_count() or 2))
        tmp_base = Path(tempfile.mkdtemp(prefix="siard_upg_", dir=extract_dir))
        n_ok = 0
        n_fail = 0

        try:
            def _process_one(args):
                idx, zip_sti, src_ext, mime = args
                if stop_ev.is_set():
                    return

                blob_path = extract_dir / zip_sti
                if not blob_path.exists():
                    return

                target_ext = upgrade_map.get(src_ext)
                if not target_ext:
                    with lock:
                        stats["kept"] += 1
                    return

                stem_base = PurePosixPath(zip_sti).stem
                orig_suffix = PurePosixPath(zip_sti).suffix.lstrip(".").lower()
                final_stem = f"{stem_base}.{src_ext}"   # alltid dobbel endelse

                work_dir = tmp_base / f"upg_{idx}_{stem_base}"
                work_dir.mkdir(parents=True, exist_ok=True)

                fra_sz = blob_path.stat().st_size

                result_file = _lo_convert(blob_path, target_ext, work_dir)

                if result_file:
                    new_name = f"{final_stem}.{target_ext}"
                    new_path = blob_path.parent / new_name
                    try:
                        if _target_taken(new_path, blob_path):
                            raise _NameConflict(new_name)
                        shutil.move(str(result_file), str(new_path))
                        self._remember_digest(new_path)
                        blob_path.unlink(missing_ok=True)
                        til_sz = new_path.stat().st_size if new_path.exists() else 0
                        with lock:
                            stats["converted"] += 1
                            n_ok_ref[0] += 1
                        w(f"  Oppgradert: {blob_path.name} → {new_name}", "ok")
                        if csv_log:
                            csv_log.write(
                                zip_sti, fra_sz, src_ext,
                                new_name, til_sz, target_ext,
                                f"Oppgradert {src_ext.upper()}→{target_ext.upper()}")
                    except Exception as exc:
                        w(f"  Flytt feilet {blob_path.name}: {exc}", "warn")
                        with lock:
                            stats["kept"] += 1
                            n_fail_ref[0] += 1
                else:
                    # ── Retry: sjekk om filen er en feilidentifisert Word-fil ──
                    # XLS/PPT-upgrade feiler ofte på Word-filer med innebygde
                    # Excel/PPT-objekter (Workbook-strøm tidlig i OLE2 gir
                    # falskt XLS/PPT-treff).  Finn ekte type i filhalen og
                    # prøv Word→DOCX-konvertering i stedet.
                    _retry_ok = False
                    if src_ext in ("xls", "xlt", "ppt", "pot"):
                        try:
                            _file_data = blob_path.read_bytes()
                            if _ole2_tail_is_word(_file_data):
                                _work2 = tmp_base / f"upg_{idx}_{stem_base}_doc"
                                _work2.mkdir(parents=True, exist_ok=True)
                                _retry_file = _lo_convert(blob_path, "docx", _work2)
                                if _retry_file:
                                    _new_name = f"{stem_base}.doc.docx"
                                    _new_path = blob_path.parent / _new_name
                                    if _target_taken(_new_path, blob_path):
                                        raise _NameConflict(_new_name)
                                    shutil.move(str(_retry_file), str(_new_path))
                                    self._remember_digest(_new_path)
                                    blob_path.unlink(missing_ok=True)
                                    _til_sz = _new_path.stat().st_size if _new_path.exists() else 0
                                    with lock:
                                        stats["converted"] += 1
                                        n_ok_ref[0] += 1
                                    w(f"  Re-identifisert som Word: {blob_path.name} "
                                      f"(var {src_ext.upper()}) → {_new_name}", "ok")
                                    if csv_log:
                                        csv_log.write(
                                            zip_sti, fra_sz, src_ext,
                                            _new_name, _til_sz, "docx",
                                            f"Re-identifisert {src_ext.upper()}→DOC"
                                            f" (Word-fil med innebygd {src_ext.upper()}-objekt)")
                                    _retry_ok = True
                        except Exception:
                            pass

                    if not _retry_ok:
                        # Behold original med korrekt endelse
                        self._rename_file(extract_dir, zip_sti, src_ext)
                        with lock:
                            stats["kept"] += 1
                            n_fail_ref[0] += 1
                        w(f"  Oppgradering feilet: {blob_path.name} — beholder .{src_ext}", "warn")
                        if err_log:
                            err_log.write(zip_sti, src_ext,
                                          f"Oppgradering {src_ext}→{target_ext} feilet "
                                          f"— original beholdt", "oppgradering")
                        if csv_log:
                            new_name = f"{stem_base}.{src_ext}"
                            csv_log.write(
                                zip_sti, fra_sz, src_ext,
                                new_name, fra_sz, src_ext,
                                f"Oppgradering {src_ext.upper()}→{target_ext.upper()} feilet")

            # Teller-referanser for bruk i closure
            n_ok_ref   = [0]
            n_fail_ref = [0]

            w(f"  Oppgraderer {_fnum(len(to_upgrade))} filer ({max_w} parallelle tråder) ...", "info")
            with concurrent.futures.ThreadPoolExecutor(max_workers=max_w) as pool:
                futs = [pool.submit(_process_one, item) for item in to_upgrade]
                for fut in concurrent.futures.as_completed(futs):
                    try:
                        fut.result()
                    except Exception as exc:
                        w(f"  [Oppgradering-feil] {exc}", "warn")

            w(f"  Oppgradering ferdig: {n_ok_ref[0]} OK, {n_fail_ref[0]} feil", "info")

        finally:
            shutil.rmtree(str(tmp_base), ignore_errors=True)

    def _gs_postprocess_collect(self, stats: dict, w, workers: int, work_root: Path,
                                stop_ev: threading.Event) -> None:
        """
        Steg B5: samle PDF-er for Ghostscript-etterbehandling — PDF/A fra
        LibreOffice, eksisterende PDF-er fra systemet og PDF-er i arkiver — og
        kjør _gs_postprocess. Signerte PDF-er tas aldri med.
        """
        if stop_ev.is_set():
            return
        # Avslått: ikke les noen PDF-er. Signatursjekken leser HELE filen, og
        # for hundretusenvis av PDF-er tok det timer uten loggmeldinger.
        mode = str(self.params.get("gs_postprocess", "Av") or "Av").strip().lower()
        if mode in ("av", "nei"):
            return
        from siard_workflow.core import ghostscript as _gs
        if not _gs.active_ghostscript():
            w("  Ghostscript-etterbehandling: Ghostscript ikke funnet/aktivert — hoppet over",
              "info")
            return
        from siard_workflow.core import pdf_postprocess as _PP
        from siard_workflow.core.file_integrity import is_signed_pdf as _signed
        from siard_workflow.core.zip_progress import fmt_duration
        items: list = []
        seen: set = set()
        candidates = (len(getattr(self, "_pp_produced", []))
                      + len(getattr(self, "_pp_system", []))
                      + len(getattr(self, "_pp_archive_files", [])))
        w(f"  Ghostscript-etterbehandling: samler PDF-er ({_fnum(candidates)} kandidater, "
          f"signerte holdes utenfor) …", "info")
        t0 = last = time.monotonic()
        n_seen = [0]

        def _add(path: Path, origin: str, member: str = "") -> None:
            nonlocal last
            n_seen[0] += 1
            now = time.monotonic()
            if now - last >= 60:
                last = now
                w(f"    {_fnum(n_seen[0])}/{_fnum(candidates)} kontrollert "
                  f"({fmt_duration(now - t0)} brukt)", "info")
            key = (str(path), member)
            if key in seen or not path.exists():
                return
            if not member and _signed(path):
                return                     # signerte PDF-er røres aldri
            seen.add(key)
            items.append(_PP.PdfItem(path, member, origin))

        for p in getattr(self, "_pp_produced", []):
            _add(p, "libreoffice")
        for p in getattr(self, "_pp_system", []):
            _add(p, "system")
        for p in getattr(self, "_pp_archive_files", []):
            if zipfile.is_zipfile(p):
                for m in _PP.zip_pdf_members(p):
                    _add(p, "arkiv", m)
            elif p.exists() and b"%PDF" in p.read_bytes()[:1024]:
                _add(p, "arkiv")
        w(f"    {_fnum(len(items))} PDF-er funnet ({fmt_duration(time.monotonic() - t0)})", "info")
        if items:
            self._gs_postprocess(items, stats, w, workers, work_root, stop_ev)

    def _gs_postprocess(self, pdfs: "list", stats: dict, w, workers: int,
                        work_root: Path, stop_ev: threading.Event) -> None:
        """
        Steg B5: tilby Ghostscript-etterbehandling av PDF-filene (PdfItem:
        LibreOffice-PDF/A, systemets PDF-er, PDF-er i arkiver — se
        core/pdf_postprocess.py). «spør»: test på et utvalg, vis målt og beregnet
        besparelse, og la brukeren velge. Velger brukeren nei, røres ingen filer.
        """
        from siard_workflow.core import ghostscript as _gs
        from siard_workflow.core import pdf_postprocess as PP
        mode = str(self.params.get("gs_postprocess", "Av") or "Av").strip().lower()
        if mode in ("av", "nei"):
            return
        always = mode in ("alltid", "ja")
        gs = _gs.active_ghostscript()
        if not gs:
            w("  Ghostscript-etterbehandling: Ghostscript ikke funnet/aktivert — hoppet over",
              "info")
            return
        pdfs = list(pdfs)
        if not pdfs:
            return
        # PDF-er som ikke er PDF/A fra før, blir valgt PDF/A-del
        _ver = str(self.params.get("pdfa_version", _PDFA_DEFAULT))
        default_part = 1 if "PDF/A-1" in _ver else 3 if "PDF/A-3" in _ver else 2
        _origins: dict = {}
        for it in pdfs:
            _origins[it.origin] = _origins.get(it.origin, 0) + 1
        allow_jpeg = bool(self.params.get("gs_allow_jpeg", False))
        lossless = not allow_jpeg
        w("  Ghostscript-etterbehandling: bilder "
          + ("kan kodes om til JPEG (tapsbeheftet — valgt i innstillingene)" if allow_jpeg
             else "komprimeres ikke med tap"), "warn" if allow_jpeg else "info")
        ask = getattr(self, "_gs_ask_cb", None)
        if not always and not callable(ask):
            w("  Ghostscript-etterbehandling: ingen dialog tilgjengelig — filene røres ikke "
              "(sett «Ghostscript-etterbehandling» til «Alltid» for å kjøre uten spørsmål)", "info")
            return
        timeout = int(self.params.get("lo_timeout", 300))
        n_sample = max(1, int(self.params.get("gs_sample_size", 10) or 10))
        done: list = []
        try:
            if not always:
                sample = PP.pick_sample(pdfs, n_sample)
                w(f"  Ghostscript-etterbehandling: tester {len(sample)} av {_fnum(len(pdfs))} "
                  f"PDF-filer ("
                  + ", ".join(f"{_fnum(n)} {PP.ORIGIN_LABELS.get(o, o)}" for o, n in _origins.items())
                  + ") …", "step")
                t0 = time.monotonic()
                done = PP.run_many(sample, work_root / "utvalg", gs, workers, timeout, stop_ev,
                                   default_part=default_part, lossless=lossless)
                est = PP.estimate(done, pdfs, time.monotonic() - t0, workers)
                est["gs_version"] = _gs.get_version(gs) or ""
                est["allow_jpeg"] = allow_jpeg
                w(f"    Utvalg: {_fnum(est['sample_before'])} → {_fnum(est['sample_after'])} byte "
                  f"({str(round(est['sample_saving_pct'], 1)).replace('.', ',')} % mindre, "
                  f"{est['n_ok']}/{est['n_sample']} "
                  f"filer forbedret)", "info")
                for reason, n in est["skipped"].items():
                    w(f"    Beholdt i utvalget: {n} — {reason}", "info")
                w(f"    Beregnet for alle {_fnum(est['n_total'])} filer: "
                  f"{_fmt_size(est['total_before'])} → ca. {_fmt_size(est['est_after'])} "
                  f"(spart ca. {_fmt_size(est['est_saved'])}, ca. "
                  f"{max(1, round(est['est_seconds'] / 60))} min)", "info")
                if not ask(est):
                    w("  Ghostscript-etterbehandling: valgt bort — ingen filer endret", "info")
                    return
                w("  Ghostscript-etterbehandling: valgt — behandler alle filene …", "step")
            _done_ids = {id(r.item) for r in done}
            rest = [it for it in pdfs if id(it) not in _done_ids]
            last = [0.0]

            def _prog(k, n):
                if time.monotonic() - last[0] > 5 or k == n:
                    last[0] = time.monotonic()
                    w(f"    Ghostscript: {_fnum(k)}/{_fnum(n)} filer", "info")
            done += PP.run_many(rest, work_root / "alle", gs, workers, timeout, stop_ev, _prog,
                                default_part=default_part, lossless=lossless)
            # Filene som byttes ut er ikke lenger urørt (også systemets egne
            # PDF-er, som ellers ville beholdt gammel lengde/MD5 i tableX.xml)
            _unchanged = getattr(self, "_unchanged_lobs", None)
            if _unchanged is not None:
                for r in done:
                    if r.ok:
                        _unchanged.touch(r.item.path)
            n, before, after = PP.apply(done)
            skipped: dict = {}
            for r in done:
                if not r.ok:
                    skipped[r.reason] = skipped.get(r.reason, 0) + 1
            by_origin: dict = {}
            for r in done:
                if r.ok:
                    by_origin[r.item.origin] = by_origin.get(r.item.origin, 0) + 1
            became = sum(1 for r in done if r.ok and r.became_pdfa)
            stats["gs_postprocess"] = {"files": n, "before": before, "after": after,
                                       "skipped": skipped, "by_origin": by_origin,
                                       "became_pdfa": became,
                                       "allow_jpeg": allow_jpeg,
                                       "gs_version": _gs.get_version(gs) or ""}
            pct = (1 - after / before) * 100 if before else 0
            w(f"  Ghostscript-etterbehandling ferdig: {_fnum(n)} filer, {_fmt_size(before)} → "
              f"{_fmt_size(after)} (spart {_fmt_size(before - after)}, "
              + f"{pct:.1f}".replace(".", ",") + " %)", "ok")
            for origin, k in by_origin.items():
                w(f"    {PP.ORIGIN_LABELS.get(origin, origin)}: {_fnum(k)}", "info")
            if became:
                w(f"    Herav {_fnum(became)} som ikke var PDF/A fra før (nå PDF/A)", "info")
            for reason, k in skipped.items():
                w(f"    Beholdt uendret: {_fnum(k)} — {reason}", "info")
        finally:
            shutil.rmtree(work_root, ignore_errors=True)

    def _convert_msgs(self, to_msg: list, stats: dict, extract_dir: Path,
                      lo_bin: str, stop_ev: threading.Event,
                      csv_log, err_log, w, lock: threading.Lock, max_w: int,
                      conversion_registry: "dict | None",
                      creg_lock: "threading.Lock | None",
                      standardize_bin: bool) -> None:
        """
        Outlook-e-post (.msg) → én PDF/A per fil (se core/msg_to_pdf.py):
        toppside med meldingshode og vedleggsliste, meldingstekst, deretter
        hvert vedlegg konvertert. PDF/A-2b, eller valgt PDF/A-3-nivå med
        original-MSG innebygd. Navngivning som LO-løypa: <rot>.bin med
        «Standardiser .bin», ellers <stamme>.msg.pdf. Ved feil beholdes
        originalen (.msg / .bin).
        """
        from siard_workflow.core.msg_to_pdf import (
            convert_msg_to_pdf, convert_msg_to_zip, DEFAULT_LEVEL)
        chosen = str(self.params.get("pdfa_version", _PDFA_DEFAULT))
        level = chosen if chosen.startswith("PDF/A-3") else DEFAULT_LEVEL
        timeout = int(self.params.get("lo_timeout", 300))
        w(f"  Konverterer {_fnum(len(to_msg))} e-post (MSG/EML) til "
          f"{level.split(' (')[0]}"
          + (" med innebygd original" if level.startswith("PDF/A-3") else "")
          + f" ({max_w} parallelle) ...", "info")

        try:
            from siard_workflow.core import ghostscript as _gs
            _gsb = _gs.active_ghostscript()
        except Exception:
            _gsb = None
        if _gsb:
            w(f"  Ghostscript {_gs.get_version(_gsb) or ''}: PDF/A-normalisering av "
              f"e-post-PDF (også PDF-vedlegg)", "info")
        else:
            w("  Ghostscript ikke funnet/aktivert: PDF-vedlegg tas med uten "
              "PDF/A-kontroll (installer under Innstillinger → Ghostscript)", "info")

        tmp_base = Path(tempfile.mkdtemp(prefix="siard_msg_", dir=extract_dir))
        tls = threading.local()
        counter = {"ok": 0, "fail": 0, "att": 0, "listed": 0}
        n_logged = [0]

        def _profile() -> Path:
            if not getattr(tls, "profile", None):
                tls.profile = tmp_base / f"lo_profile_{threading.get_ident()}"
            return tls.profile

        def _one(item) -> None:
            idx, zip_sti, ext, mime = item
            if stop_ev.is_set():
                return
            src = extract_dir / zip_sti
            if not src.exists():
                return
            fra_sz = src.stat().st_size
            p = PurePosixPath(zip_sti)
            orig_basename = p.name
            root_stem = orig_basename.split(".")[0]
            src_ext = p.suffix.lstrip(".").lower()
            work = tmp_base / f"m{idx}"
            out_pdf = work / "result.pdf"
            res = convert_msg_to_pdf(src, out_pdf, lo_bin, level, timeout,
                                     work_dir=work, profile_dir=_profile())
            out_kind = "pdf"
            if not res.ok and res.signed_attachment:
                # Signert PDF-vedlegg: zip med e-posten som PDF/A + de signerte
                # PDF-ene urørt (signaturen må forbli gyldig)
                out_pdf = work / "result.zip"
                res = convert_msg_to_zip(src, out_pdf, lo_bin, level, timeout,
                                         work_dir=work / "z", profile_dir=_profile())
                out_kind = "zip"
            if res.ok:
                what = ("ZIP (e-post som PDF/A + signert PDF urørt: "
                        + ", ".join(res.zip_members[1:]) + ")") if out_kind == "zip" \
                    else "PDF"
                if standardize_bin:
                    new_sti = str(p.parent / f"{root_stem}.bin")
                    comment = (f"Filinnhold konvertert : .{ext} til .{out_kind} ({res.summary})"
                               + (f" - {what}" if out_kind == "zip" else "")
                               + ("" if src_ext == "bin"
                                  else f" - Filendelse endret fra .{src_ext} til .bin"))
                else:
                    new_sti = str(p.parent / f"{p.stem}.{ext}.{out_kind}")
                    comment = None
                target = extract_dir / new_sti
                try:
                    if _target_taken(target, src):
                        raise _NameConflict(target.name)
                    shutil.move(str(out_pdf), str(target))
                    self._remember_digest(target)
                    if src.exists() and src.resolve() != target.resolve():
                        src.unlink()
                    if standardize_bin and comment and conversion_registry is not None \
                            and creg_lock is not None:
                        with creg_lock:
                            conversion_registry[orig_basename] = (target, comment)
                    with lock:
                        stats["converted"] += 1
                        stats["msg_converted"] = stats.get("msg_converted", 0) + 1
                        if out_kind == "zip":
                            stats["msg_signed_zip"] = stats.get("msg_signed_zip", 0) + 1
                        counter["ok"] += 1
                        counter["att"] += len(res.attachments)
                        counter["listed"] += sum(a.status != "konvertert"
                                                 and a.status != "tatt med (PDF)"
                                                 for a in res.attachments)
                        log_it = n_logged[0] < 40 or out_kind == "zip"
                        n_logged[0] += 1
                    if log_it:
                        w(f"  E-post: {orig_basename} → {PurePosixPath(new_sti).name} "
                          f"({res.summary})"
                          + (f" — {what}" if out_kind == "zip" else ""), "ok")
                    for warn in res.warnings[:3]:
                        w(f"    {orig_basename}: {warn}", "warn")
                    if csv_log:
                        csv_log.write(zip_sti, fra_sz, ext, PurePosixPath(new_sti).name,
                                      target.stat().st_size,
                                      "bin" if standardize_bin else out_kind,
                                      f"{ext.upper()} → {level.split(' (')[0]}: {res.summary}"
                                      + (f"; {what}" if out_kind == "zip" else ""))
                    return
                except Exception as exc:
                    res.error = f"flytt feilet: {exc}"
            # Feil eller signert PDF-vedlegg: behold original (med .msg / .bin
            # som i LO-løypa)
            if standardize_bin:
                tgt = extract_dir / str(p.parent / f"{root_stem}.bin")
                if src.exists() and tgt != src:
                    try:
                        src.rename(tgt)
                    except Exception:
                        pass
            else:
                self._rename_file(extract_dir, zip_sti, ext)
            if res.signed_attachment:
                # Zip-filen kunne ikke lages: originalen beholdes uendret
                with lock:
                    stats["kept"] += 1
                    counter["signed"] = counter.get("signed", 0) + 1
                w(f"  E-post beholdt uendret: {orig_basename} — signert PDF-vedlegg "
                  f"«{res.signed_attachment}», zip kunne ikke lages ({res.error})", "warn")
                if err_log:
                    err_log.write(zip_sti, ext, f"E-post med signert PDF-vedlegg "
                                  f"«{res.signed_attachment}»: zip kunne ikke lages "
                                  f"({res.error}) — beholdt uendret", "signert")
                return
            with lock:
                stats["failed"] += 1
                counter["fail"] += 1
            w(f"  E-post-konvertering feilet: {orig_basename} — beholdes som "
              f"{ext.upper()} ({res.error})", "warn")
            if err_log:
                err_log.write(zip_sti, ext, f"{ext.upper()} → PDF/A feilet: {res.error}")

        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=max_w) as pool:
                futs = [pool.submit(_one, it) for it in to_msg]
                for fut in concurrent.futures.as_completed(futs):
                    try:
                        fut.result()
                    except Exception as exc:
                        w(f"  [E-post-feil] {exc}", "warn")
        finally:
            shutil.rmtree(str(tmp_base), ignore_errors=True)
        if n_logged[0] > 40:
            w(f"  ... og {_fnum(n_logged[0] - 40)} e-post til (ikke listet)", "info")
        if counter.get("signed"):
            w(f"  E-post med signert PDF-vedlegg der zip ikke kunne lages, beholdt "
              f"uendret: {_fnum(counter['signed'])}", "warn")
        if stats.get("msg_signed_zip"):
            w(f"  E-post med signert PDF-vedlegg → ZIP (e-post som PDF/A + signert PDF "
              f"urørt): {_fnum(stats['msg_signed_zip'])}", "info")
        w(f"  E-post ferdig: {_fnum(counter['ok'])} konvertert, {_fnum(counter['fail'])} feilet; "
          f"{_fnum(counter['att'])} vedlegg ({_fnum(counter['listed'])} kun listet/feilet)", "info")

    def _convert_extens_images(self, to_extens: list, stats: dict, extract_dir: Path,
                               stop_ev: threading.Event, csv_log, err_log, w,
                               lock: threading.Lock,
                               conversion_registry: "dict | None",
                               creg_lock: "threading.Lock | None",
                               standardize_bin: bool) -> None:
        """
        Extens-bilder (innpakket Windows DIB, se core/extens_image.py) → PNG.
        Navngivning som de andre konverteringene: <rot>.bin med «Standardiser
        .bin» (innholdet er PNG, kommentar i konverteringsregisteret), ellers
        <stamme>.png. Ved feil beholdes originalen som .bin.
        """
        from siard_workflow.core import extens_image as _extens
        w(f"  Konverterer {_fnum(len(to_extens))} Extens-bilder (Windows DIB) til PNG ...",
          "info")
        n_ok = n_fail = 0
        for idx, zip_sti, ext, mime in to_extens:
            if stop_ev.is_set():
                break
            src = extract_dir / zip_sti
            if not src.exists():
                continue
            fra_sz = src.stat().st_size
            p = PurePosixPath(zip_sti)
            orig_basename = p.name
            root_stem = orig_basename.split(".")[0]
            src_ext = p.suffix.lstrip(".").lower()
            if standardize_bin:
                new_sti = str(p.parent / f"{root_stem}.bin")
                comment = (f"Filinnhold konvertert : {_extens.LABEL} til .png"
                           + (" - Filendelse (.bin) beholdt" if src_ext == "bin"
                              else f" - Filendelse endret fra .{src_ext} til .bin"))
            else:
                new_sti = str(p.parent / f"{p.stem}.png")
                comment = None
            target = extract_dir / new_sti
            try:
                info = _extens.analyse(src)
                png = _extens.to_png(src, info)
                if target != src and _target_taken(target, src):
                    raise _NameConflict(target.name)
                tmp = target.with_name(target.name + ".extens_tmp")
                tmp.write_bytes(png)
                if src.exists() and src.resolve() != target.resolve():
                    src.unlink()
                tmp.replace(target)
                self._remember_digest(target)
                if comment and conversion_registry is not None and creg_lock is not None:
                    with creg_lock:
                        conversion_registry[orig_basename] = (target, comment)
                with lock:
                    stats["converted"] += 1
                    stats["extens_png"] = stats.get("extens_png", 0) + 1
                n_ok += 1
                if n_ok <= 20:
                    w(f"  Extens-bilde: {orig_basename} → {target.name} "
                      f"({info['width']}×{info['height']}, {info['bpp']} bit"
                      + (f", header forskjøvet {info['shift']} byte" if info["shift"] else "")
                      + ")", "ok")
                if csv_log:
                    csv_log.write(zip_sti, fra_sz, "bin", target.name, len(png),
                                  "bin" if standardize_bin else "png",
                                  f"{_extens.LABEL} → PNG ({info['width']}×{info['height']}, "
                                  f"{info['bpp']} bit)")
            except Exception as exc:
                n_fail += 1
                with lock:
                    stats["failed"] += 1
                for leftover in (target.with_name(target.name + ".extens_tmp"),):
                    leftover.unlink(missing_ok=True)
                if src.exists() and not standardize_bin:
                    self._rename_file(extract_dir, zip_sti, "bin")
                kind = "navnekonflikt" if isinstance(exc, _NameConflict) else "konverteringsfeil"
                if isinstance(exc, _NameConflict):
                    with lock:
                        stats["name_conflicts"] = stats.get("name_conflicts", 0) + 1
                w(f"  Extens-bilde ikke konvertert: {orig_basename} — beholdes som .bin "
                  f"({exc})", "warn")
                if err_log:
                    err_log.write(zip_sti, "bin", f"{_extens.LABEL} → PNG feilet: {exc} "
                                  f"— original beholdt", kind)
        if n_ok > 20:
            w(f"  ... og {_fnum(n_ok - 20)} Extens-bilder til (ikke listet)", "info")
        w(f"  Extens-bilder ferdig: {_fnum(n_ok)} konvertert til PNG, {_fnum(n_fail)} feilet",
          "ok" if not n_fail else "warn")

    def _process_archives(self,
                          to_archive:     list,
                          to_convert:     list,
                          to_rename_only: list,
                          stats:          dict,
                          extract_dir:    Path,
                          lo_bin:         str,
                          stop_ev:        threading.Event,
                          pause_ev:       threading.Event,
                          csv_log,
                          err_log,
                          w,
                          lock:           threading.Lock,
                          max_workers:    int = 1) -> None:
        """
        Behandler komprimerte blob-filer (zip/gz/bz2/tar/rar/7z):

        For hvert arkiv:
          - Pakk ut alle filer til en arbeidsmappe
          - Identifiser innholdet (ext per fil) — med samme MSG/EML-kontroll
            som for vanlige LOB-er (full OLE2-katalog, EML i tekstfiler)
          - E-post (MSG/EML) → én PDF/A per melding via core/msg_to_pdf.py
            (toppside, tekst, vedlegg, Ghostscript-normalisering, PDF/A-3 med
            innebygd original når valgt) — som Steg B4
          - Filer i _LO_CONVERTIBLE → PDF/A med LO (valgt PDF/A-versjon)
          - Arkiv i arkiv pakkes ut og behandles på samme måte (maks
            _MAX_NEST nivåer) og legges tilbake som .zip (eller enkeltfil)
          - Pakk innholdet tilbake som .zip HVIS det var mer enn én fil,
            ELLER erstatt blob med den ene utpakkede/konverterte filen.
            Mappestruktur inne i arkivet bevares.
          - Oppdater stats og rename-registrering på disk slik at
            _patch_all_xml finner riktig ny filnavn via stem-oppslag
        """
        import tarfile

        _standardize_bin = _get_standardize_bin_ext()
        _id = get_identifier()
        _ARC_EXTS = {"zip", "gz", "bz2", "tar", "rar", "7z"}
        _MAX_NEST = 3                      # arkiv i arkiv: maks dybde
        _OLE2 = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
        timeout = int(self.params.get("lo_timeout", 300))
        pdfa_label = str(self.params.get("pdfa_version", _PDFA_DEFAULT))
        pdfa_filter = _build_pdfa_filter(pdfa_label)
        convert_mail = bool(self.params.get("convert_msg", True))
        from siard_workflow.core.msg_to_pdf import (
            convert_msg_to_pdf, convert_msg_to_zip, DEFAULT_LEVEL as _MSG_DEFAULT,
            is_msg_file as _is_msg, is_eml_bytes as _is_eml)
        # Samme nivåvalg som Steg B4: PDF/A-3 ⇒ innebygd original, ellers PDF/A-2b
        mail_level = pdfa_label if pdfa_label.startswith("PDF/A-3") else _MSG_DEFAULT

        def _lo_convert_file(src: Path, tmp_work: Path, n: int) -> Path | None:
            """Konverter én fil med LO til valgt PDF/A. Returnerer PDF eller None."""
            try:
                out_dir = tmp_work / f"lo_out_{n}"      # egen mappe per fil
                from siard_workflow.core import lo_runner as _lr
                ok, _err = _lr.convert(lo_bin, src, out_dir, pdfa_filter,
                                       tmp_work / "lo_profile", timeout)
                pdf = out_dir / f"{src.stem}.pdf"
                return pdf if ok and pdf.exists() else None
            except Exception:
                return None

        def _identify_inner(src: Path) -> tuple[str, bool]:
            """Format for en fil i et arkiv — samme regler som for LOB-er."""
            data = src.read_bytes()[:65536]
            ext, _mime, enc = _id.identify(data=data, path=src)
            # MSG deler OLE2-container med DOC/XLS/PPT — sjekk hele katalogen
            if ext != "msg" and data[:8] == _OLE2:
                try:
                    if _is_msg(src):
                        ext, enc = "msg", False
                except Exception:
                    pass
            elif ext in ("txt", "bin", "html", "xml"):
                try:
                    if _is_eml(data):
                        ext, enc = "eml", False
                except Exception:
                    pass
            # Komprimert innhold som backend ikke kjente igjen
            if ext in ("bin", "txt"):
                try:
                    m_ext, _m, m_enc = _detect(data)
                    if m_ext in _ARC_EXTS:
                        ext, enc = m_ext, m_enc
                except Exception:
                    pass
            return ext, bool(enc)

        def _unpack_archive(path: Path, work_dir: Path) -> list[Path]:
            """Pakk ut arkiv til work_dir. Returnerer liste av utpakkede filer."""
            files: list[Path] = []
            # ZIP
            try:
                with zipfile.ZipFile(path, "r") as zf:
                    members = [m for m in zf.infolist() if not m.filename.endswith("/")]
                    for m in members:
                        zf.extract(m, work_dir)
                        files.append(work_dir / m.filename)
                    return files
            except Exception:
                pass
            # GZ
            try:
                import gzip
                out = work_dir / path.stem
                with gzip.open(path, "rb") as gz:
                    out.write_bytes(gz.read())
                return [out]
            except Exception:
                pass
            # BZ2
            try:
                import bz2
                raw = path.read_bytes()
                for candidate in ([raw] + ([raw[4:]] if len(raw) > 8 and raw[4:6] == b"BZ" else [])):
                    try:
                        data = bz2.decompress(candidate)
                        out  = work_dir / path.stem
                        out.write_bytes(data)
                        return [out]
                    except Exception:
                        continue
            except Exception:
                pass
            # TAR
            try:
                with tarfile.open(path, "r:*") as tf:
                    members = [m for m in tf.getmembers() if m.isfile()]
                    for m in members:
                        tf.extract(m, work_dir, set_attrs=False)
                        files.append(work_dir / m.name)
                    return files
            except Exception:
                pass
            # 7z — krever py7zr
            try:
                import py7zr
                with py7zr.SevenZipFile(str(path), mode="r") as sz:
                    sz.extractall(path=str(work_dir))
                    return [f for f in work_dir.rglob("*") if f.is_file()]
            except Exception:
                pass
            # RAR — krever rarfile
            try:
                import rarfile
                with rarfile.RarFile(str(path)) as rf:
                    members = [m for m in rf.infolist() if not m.is_dir()]
                    for m in members:
                        rf.extract(m.filename, work_dir)
                        files.append(work_dir / m.filename)
                    return files
            except Exception:
                pass
            return []

        n_ok   = [0]
        n_fail = [0]
        tmp_base = Path(tempfile.mkdtemp(prefix="siard_arc_", dir=extract_dir))

        def _process_one_archive(args):
            i, (idx, zip_sti, arc_ext, arc_mime) = args
            if stop_ev.is_set():
                return

            blob_path = extract_dir / zip_sti
            if not blob_path.exists():
                return

            stem     = PurePosixPath(zip_sti).stem
            parent   = PurePosixPath(zip_sti).parent
            work_dir = tmp_base / f"arc_{i}_{stem}"
            work_dir.mkdir(parents=True, exist_ok=True)
            lo_work  = work_dir / "lo_tmp"
            lo_work.mkdir(exist_ok=True)

            w(f"  Arkiv [{i+1}/{len(to_archive)}]: {PurePosixPath(zip_sti).name}"
              f" ({arc_ext.upper()})", "info")

            # Pakk ut
            inner_files = _unpack_archive(blob_path, work_dir)
            if not inner_files:
                # Filnavnet står på linja: arkivene behandles parallelt, så
                # «Arkiv [n/N]»-linja over hører ikke nødvendigvis til denne
                w(f"    {PurePosixPath(zip_sti).name}: kunne ikke pakkes ut — "
                  f"beholdes som {arc_ext}", "warn")
                if err_log:
                    err_log.write(zip_sti, arc_ext, "Arkivet kunne ikke pakkes ut (skadet, "
                                  "ufullstendig eller ukjent arkivformat) — beholdt", "skadet")
                with lock:
                    to_rename_only.append((idx, zip_sti, arc_ext, arc_mime))
                    n_fail[0] += 1
                return

            w(f"    Pakket ut: {len(inner_files)} fil(er)", "info")

            # Identifiser og konverter innhold (rekursivt for arkiv i arkiv)
            counter = [0]
            result_files = _process_entries(inner_files, work_dir, lo_work, 0,
                                            zip_sti, counter)

            if not result_files:
                with lock:
                    to_rename_only.append((idx, zip_sti, arc_ext, arc_mime))
                    n_fail[0] += 1
                return

            # Én fil: erstatt blob direkte
            if len(result_files) == 1:
                single = result_files[0][0]
                if _standardize_bin:
                    # Behold original filendelse (.bin/.txt) — innholdet er nå utpakket.
                    target_ext = PurePosixPath(zip_sti).suffix.lstrip(".").lower()
                else:
                    # Bruk faktisk detektert filendelse på utpakket innhold.
                    target_ext, _, _ = _id.identify(
                        data=single.read_bytes()[:65536], path=single)
                new_name = f"{stem}.{target_ext}"
                new_path = blob_path.parent / new_name
                try:
                    shutil.copy2(str(single), str(new_path))
                    if new_path != blob_path:
                        blob_path.unlink(missing_ok=True)
                    w(f"    Enkeltfil → {new_name}", "ok")
                    with lock:
                        self._pp_archive_files.append(new_path)
                    with lock:
                        stats["kept"] += 1
                        n_ok[0] += 1
                except Exception as exc:
                    w(f"    Kopi-feil: {exc}", "warn")
                    with lock:
                        to_rename_only.append((idx, zip_sti, arc_ext, arc_mime))
                        n_fail[0] += 1

            else:
                # Flere filer: pakk som ny zip-container
                if _standardize_bin:
                    # Behold original filendelse (.bin/.txt) — innholdet er en zip.
                    multi_ext = PurePosixPath(zip_sti).suffix.lstrip(".").lower()
                else:
                    multi_ext = "zip"
                new_name = f"{stem}.{multi_ext}"
                new_path = blob_path.parent / new_name
                tmp_zip = work_dir / "ny_container.zip"
                try:
                    _write_zip(result_files, tmp_zip)
                    shutil.move(str(tmp_zip), str(new_path))
                    self._remember_digest(new_path)
                    if new_path != blob_path:
                        blob_path.unlink(missing_ok=True)
                    w(f"    {len(result_files)} filer → {new_name}", "ok")
                    with lock:
                        self._pp_archive_files.append(new_path)
                    with lock:
                        stats["kept"] += 1
                        n_ok[0] += 1
                except Exception as exc:
                    w(f"    ZIP-pakking feilet: {exc} — beholder original", "warn")
                    with lock:
                        to_rename_only.append((idx, zip_sti, arc_ext, arc_mime))
                        n_fail[0] += 1

        def _write_zip(entries: "list[tuple[Path, str]]", target: Path) -> None:
            """Skriv (fil, sti-i-arkivet) til zip; like stier får « (2)» osv."""
            used: set = set()
            with zipfile.ZipFile(target, "w", compression=zipfile.ZIP_DEFLATED) as zout:
                for path, arcname in entries:
                    name = arcname
                    k = 2
                    while name.lower() in used:
                        p = PurePosixPath(arcname)
                        name = str(p.with_name(f"{p.stem} ({k}){p.suffix}"))
                        k += 1
                    used.add(name.lower())
                    zout.write(path, name)

        def _process_entries(files: "list[Path]", root: Path, lo_work: Path,
                             depth: int, arc_label: str,
                             counter: list) -> "list[tuple[Path, str]]":
            """
            Behandle utpakkede filer. Returnerer [(fil, sti i arkivet)] for
            innholdet som skal tilbake i arkivet (konvertert eller original).
            """
            ind = "    " + "  " * depth
            out: "list[tuple[Path, str]]" = []
            for src in files:
                if not src.exists() or not src.is_file():
                    continue
                try:
                    rel = src.relative_to(root).as_posix()
                except ValueError:
                    rel = src.name
                if stop_ev.is_set():
                    out.append((src, rel))
                    continue
                try:
                    inner_ext, inner_enc = _identify_inner(src)
                except Exception:
                    out.append((src, rel))
                    continue
                counter[0] += 1
                n = counter[0]
                rel_p = PurePosixPath(rel)
                if inner_enc:
                    if err_log:
                        err_log.write(f"{arc_label}!{rel}", inner_ext,
                                      "Passordbeskyttet (fil i arkiv) — beholdt uten "
                                      "konvertering", "passordbeskyttet")
                    out.append((src, rel))
                    continue

                # ── E-post → PDF/A (samme løp som Steg B4, inkl. Ghostscript)
                if inner_ext in ("msg", "eml") and not inner_enc and convert_mail:
                    mdir = lo_work / f"mail_{n}"
                    pdf = mdir / "result.pdf"
                    res = convert_msg_to_pdf(src, pdf, lo_bin, mail_level, timeout,
                                             work_dir=mdir / "w",
                                             profile_dir=lo_work / "lo_profile")
                    if res.ok and pdf.exists():
                        out.append((pdf, f"{rel}.pdf"))
                        w(f"{ind}E-post: {rel} → {rel_p.name}.pdf ({res.summary})", "ok")
                        for warn in res.warnings[:3]:
                            w(f"{ind}  {rel_p.name}: {warn}", "warn")
                        with lock:
                            stats["converted"] += 1
                            stats["msg_converted"] = stats.get("msg_converted", 0) + 1
                    elif res.signed_attachment:
                        # Signert PDF-vedlegg → zip (e-post som PDF/A + signert urørt)
                        zpath = mdir / "result.zip"
                        zres = convert_msg_to_zip(src, zpath, lo_bin, mail_level, timeout,
                                                  work_dir=mdir / "z",
                                                  profile_dir=lo_work / "lo_profile")
                        if zres.ok and zpath.exists():
                            out.append((zpath, f"{rel}.zip"))
                            w(f"{ind}E-post: {rel} → {rel_p.name}.zip (e-post som PDF/A + "
                              f"signert PDF urørt: {', '.join(zres.zip_members[1:])})", "ok")
                            with lock:
                                stats["converted"] += 1
                                stats["msg_converted"] = stats.get("msg_converted", 0) + 1
                                stats["msg_signed_zip"] = stats.get("msg_signed_zip", 0) + 1
                        else:
                            out.append((src, rel))
                            w(f"{ind}E-post beholdt uendret: {rel} — signert PDF-vedlegg, "
                              f"zip kunne ikke lages ({zres.error})", "warn")
                            if err_log:
                                err_log.write(f"{arc_label}!{rel}", inner_ext,
                                              f"E-post med signert PDF-vedlegg "
                                              f"«{res.signed_attachment}»: zip kunne ikke "
                                              f"lages ({zres.error}) — beholdt uendret",
                                              "signert")
                    else:
                        out.append((src, rel))
                        w(f"{ind}E-post-konvertering feilet: {rel} — beholdes "
                          f"({res.error})", "warn")
                        with lock:
                            stats["failed"] += 1
                        if err_log:
                            err_log.write(f"{arc_label}!{rel}", inner_ext,
                                          f"{inner_ext.upper()} → PDF/A feilet: {res.error}")
                    continue

                # ── Arkiv i arkiv
                if inner_ext in _ARC_EXTS and not inner_enc:
                    if depth + 1 >= _MAX_NEST:
                        w(f"{ind}Arkiv i arkiv: {rel} — over {_MAX_NEST} nivåer, "
                          f"beholdes uendret", "warn")
                        out.append((src, rel))
                        continue
                    sub = lo_work / f"nest_{n}"
                    sub.mkdir(parents=True, exist_ok=True)
                    inner = _unpack_archive(src, sub)
                    if not inner:
                        w(f"{ind}Arkiv i arkiv: {rel} kunne ikke pakkes ut — beholdes",
                          "warn")
                        if err_log:
                            err_log.write(f"{arc_label}!{rel}", inner_ext,
                                          "Arkivet kunne ikke pakkes ut (skadet eller "
                                          "ukjent arkivformat) — beholdt", "skadet")
                        out.append((src, rel))
                        continue
                    w(f"{ind}Arkiv i arkiv: {rel} ({inner_ext.upper()}, "
                      f"{len(inner)} fil(er))", "info")
                    sub_res = _process_entries(inner, sub, lo_work, depth + 1,
                                               f"{arc_label}!{rel}", counter)
                    parent = rel_p.parent
                    if len(sub_res) == 1:
                        f, name = sub_res[0]
                        out.append((f, str(parent / PurePosixPath(name).name)))
                    elif sub_res:
                        packed = lo_work / f"nest_{n}.zip"
                        _write_zip(sub_res, packed)
                        zname = rel_p.name if rel_p.suffix.lower() == ".zip" \
                            else f"{rel_p.stem}.zip"
                        out.append((packed, str(parent / zname)))
                    else:
                        out.append((src, rel))
                    continue

                # ── Dokument → PDF/A med LibreOffice
                if not inner_enc and inner_ext in _LO_CONVERTIBLE:
                    from siard_workflow.core.file_integrity import check_structure
                    reason = check_structure(src, inner_ext)
                    if reason:
                        w(f"{ind}{rel}: {reason} — beholdes", "warn")
                        out.append((src, rel))
                        if err_log:
                            err_log.write(f"{arc_label}!{rel}", inner_ext,
                                          reason + " — original beholdt", "skadet")
                        continue
                    w(f"{ind}Konverterer: {rel} ({inner_ext.upper()} → "
                      f"{pdfa_label.split(' (')[0]})", "info")
                    pdf = _lo_convert_file(src, lo_work, n)
                    if pdf:
                        out.append((pdf, str(rel_p.with_suffix(".pdf"))))
                        with lock:
                            stats["converted"] += 1
                    else:
                        w(f"{ind}LO-konvertering feilet: {rel} — beholdes", "warn")
                        out.append((src, rel))
                        if err_log:
                            err_log.write(f"{arc_label}!{rel}", inner_ext,
                                          "LibreOffice laget ingen PDF/A (fil i arkiv) — "
                                          "original beholdt")
                        with lock:
                            stats["failed"] += 1
                    continue

                out.append((src, rel))
            return out

        try:
            max_arc_w = max(1, min(max_workers, len(to_archive), os.cpu_count() or 2))
            w(f"  Arkiver: {len(to_archive)} fordelt på {max_arc_w} worker(e) ...", "info")
            with concurrent.futures.ThreadPoolExecutor(max_workers=max_arc_w) as arc_pool:
                list(arc_pool.map(_process_one_archive, enumerate(to_archive)))
        finally:
            shutil.rmtree(str(tmp_base), ignore_errors=True)

        w(f"  Arkiver ferdig: {n_ok[0]} OK, {n_fail[0]} feil", "info")

    def _spor_ukjent_format(self, ext: str, antall: int,
                             eksempler: str, mime: str) -> str:
        """
        Spør bruker via GUI-dialog hva som skal gjøres med ukjent filformat.
        Returnerer: 'konverter', 'behold', eller 'hopp_over'.
        Med GUI-callback (ask_unknown_format_cb, gui/app.py) kan spørsmålet også
        besvares fra mobilen; ellers egen messagebox i hoved-tråden.
        """
        cb = getattr(self, "_unknown_ask_cb", None)
        if cb is not None:
            try:
                svar = cb(ext, antall, eksempler, mime)
                return svar if svar in ("konverter", "behold", "hopp_over") else "behold"
            except Exception:
                return "behold"
        try:
            import tkinter as tk
            from tkinter import messagebox

            tekst = (
                f"Ukjent filformat funnet: .{ext.upper()}\n"
                f"MIME: {mime or 'ukjent'}\n"
                f"Antall filer: {antall}\n"
                f"Eksempler: {eksempler}\n\n"
                f"Hva skal gjøres med .{ext.upper()}-filer?\n\n"
                f"  [Ja]   → Forsøk konvertering til PDF/A\n"
                f"          (legges til i lo_convertible)\n\n"
                f"  [Nei]  → Behold i originalformat\n"
                f"          (legges til i rename_only)\n\n"
                f"  [Avbryt] → Hopp over (ignoreres denne kjøringen)"
            )
            root = tk._default_root
            if root is None:
                # Ingen GUI tilgjengelig — behold som standard
                return "behold"

            # Bruk after + wait_variable for å kjøre i GUI-tråden
            result = tk.StringVar(value="")

            def _vis():
                svar = messagebox.askyesnocancel(
                    f"Ukjent format: .{ext.upper()}",
                    tekst,
                    icon="question",
                    parent=root,
                )
                if svar is True:
                    result.set("konverter")
                elif svar is False:
                    result.set("behold")
                else:
                    result.set("hopp_over")

            root.after(0, _vis)
            # Vent til svar er satt (blokkerer denne tråden, ikke GUI-tråden)
            timeout = 300  # sekunder
            import time as _time
            deadline = _time.monotonic() + timeout
            while result.get() == "" and _time.monotonic() < deadline:
                _time.sleep(0.1)

            return result.get() or "behold"
        except Exception:
            return "behold"

    def _report_missing_refs(self,
                              missing_refs: "dict[str, list[dict]]",
                              extract_dir: Path,
                              stats: dict,
                              w,
                              err_log) -> None:
        """
        Sentral rapportering av blob-referanser som peker på filer som
        ikke finnes på disk. Brukes av begge call-sites for
        `_collect_external_blobs` (pipeline + standalone).

        - Logger antall + per-fil-detalj til kjøreloggen
        - Skriver én rad per manglende fil til err_log (CSV-rapport)
        - Setter en XML-kommentar over hver tilhørende `<cN file="...">`-linje
        - Oppdaterer stats med `missing_blob_refs`
        """
        if not missing_refs:
            return
        total = sum(len(v) for v in missing_refs.values())
        stats["missing_blob_refs"] = stats.get("missing_blob_refs", 0) + total

        w(f"  ADVARSEL: {_fnum(total)} blob-referanse(r) i tableX.xml peker på "
          f"filer som ikke ble funnet på disk.", "warn")

        # Detaljert kjørelogg: hvilke filer i hvilken tableX.xml
        max_logged_per_file = 20
        for xml_sti, items in missing_refs.items():
            w(f"    {xml_sti}: {_fnum(len(items))} fil(er) ikke funnet", "warn")
            for it in items[:max_logged_per_file]:
                w(f"      • {it['ref']}  ({it['reason']})", "warn")
            if len(items) > max_logged_per_file:
                w(f"      … og {len(items) - max_logged_per_file} til "
                  f"(se feillogg)", "warn")

            # Skriv til err_log (CSV) for full sporbarhet
            if err_log:
                for it in items:
                    try:
                        err_log.write(
                            f"{xml_sti}::{it['ref']}",
                            PurePosixPath(str(it['ref'])).suffix.lstrip(".").lower() or "-",
                            f"Referert fil ble ikke funnet eller lot seg "
                            f"ikke lese: {it['reason']}",
                            "mangler",
                        )
                    except Exception:
                        pass

        # Sett XML-kommentarer over linjer med manglende referanser
        try:
            n_annotated = _annotate_missing_refs_in_xml(
                extract_dir, missing_refs, w)
            if n_annotated > 0:
                w(f"  ✓ Annotert {_fnum(n_annotated)} XML-linjer med "
                  f"<!-- ADVARSEL ... --> kommentar", "ok")
        except Exception as exc:
            w(f"  Kunne ikke annotere XML med manglende-kommentarer: {exc}",
              "warn")

    def _report_ref_format_counts(self,
                                    counts: "dict[str, int]",
                                    w) -> None:
        """
        Logg oversikt over file=-attributtenes format-fordeling i tableX.xml.

        Alle tre format (basename / lob-relativ / full-relativ) er gyldige
        iht SIARD 2.x-standarden (file= er xs:anyURI), men noen konsumenter
        — særlig KDRS Søk & Vis — forventer basename-only. Hvis SIARDen
        inneholder noe ANNET enn ren basename, logges en advarsel slik at
        operatør kan vurdere om det er greit for målbruksområdet.
        """
        if not counts:
            return
        total = sum(counts.values())
        if total == 0:
            return

        n_base = counts.get("basename", 0)
        n_lob  = counts.get("lob_relative", 0)
        n_full = counts.get("full_relative", 0)
        n_oth  = counts.get("other", 0)

        # Bygg menneskelig format-tekst med kun de tellingene > 0
        parts = []
        if n_base:  parts.append(f"{_fnum(n_base)} basename")
        if n_lob:   parts.append(f"{_fnum(n_lob)} lob-relative")
        if n_full:  parts.append(f"{_fnum(n_full)} full-relative (content/...)")
        if n_oth:   parts.append(f"{_fnum(n_oth)} annet")
        fmt_str = ", ".join(parts)

        non_basename = n_lob + n_full + n_oth
        if non_basename == 0:
            # Alt er basename — vanlig og kompatibelt
            w(f"  File-refs format: {fmt_str}", "info")
            return

        # Minst én ref er ikke basename — advarsel
        w(f"  File-refs format: {fmt_str}", "warn")
        if n_base > 0:
            w("  ADVARSEL: SIARD har BLANDEDE file-attributt-format "
              "(basename + andre). Noen SIARD-konsumenter (særlig KDRS Søk "
              "& Vis) forventer ensartet basename (file=\"record5.bin\") "
              "og kan ha problemer med uvanlige format.", "warn")
        else:
            w("  ADVARSEL: SIARD bruker ikke basename i file-attributtene. "
              "Noen SIARD-konsumenter (særlig KDRS Søk & Vis) forventer "
              "kun basename (file=\"record5.bin\") og kan ha problemer "
              "med uvanlige format.", "warn")

    def _note_intact_originals(self, damaged: dict, extract_dir: Path, err_log, w) -> None:
        """
        For skadede Office-pakker: finn en hel fil i samme mappe som har
        lengden den skadede selv oppgir og de samme delene (navn og
        kontrollsum). Funnet står i feiloversikten, med raden — da kan
        den som eier kildesystemet se hva dokumentet er laget av.
        Ingen filer endres.
        """
        from siard_workflow.core import lob_damage
        by_dir: dict = {}
        for zip_sti, dmg in damaged.items():
            if dmg.get("expected"):
                by_dir.setdefault(str(PurePosixPath(zip_sti).parent), []).append(zip_sti)
        if not by_dir:
            return
        n_found = 0
        for parent, stis in by_dir.items():
            folder = extract_dir / parent
            sizes = lob_damage.files_with_sizes(
                folder, {damaged[s]["expected"] for s in stis})
            skip = {PurePosixPath(s).name for s in damaged}
            memo: dict = {}
            for sti in stis:
                dmg = damaged[sti]
                key = (dmg["expected"], tuple(sorted(dmg["entries"].items())))
                if key not in memo:
                    memo[key] = lob_damage.find_intact_original(
                        dmg, folder, sizes.get(dmg["expected"], []), skip)
                if memo[key]:
                    n_found += 1
                    if err_log is not None and hasattr(err_log, "set_related"):
                        err_log.set_related(sti, f"{parent}/{memo[key]}")
        w(f"  Skadede Office-dokumenter: {_fnum(len(damaged))}"
          + (f" — for {_fnum(n_found)} finnes en uskadd fil med riktig lengde i samme "
             f"kolonne (står i feiloversikten)" if n_found else ""), "warn")

    def _enrich_failures(self, err_log, extract_dir: Path, w) -> None:
        """Rad, primærnøkkel og like filer i feiloversikten (se ConversionErrorLogger.enrich)."""
        if err_log is None or not hasattr(err_log, "enrich") or not err_log.count:
            return
        try:
            err_log.enrich(extract_dir, w)
        except Exception as exc:
            w(f"  Feiloversikt: rad og like filer kunne ikke slås opp ({exc})", "warn")

    def _remember_digest(self, path) -> None:
        """Registrer lengde/MD5 for en konvertert fil (brukes av XML-oppdateringen)."""
        unchanged = getattr(self, "_unchanged_lobs", None)
        if unchanged is not None:
            unchanged.touch(path)          # skrevet av steget — ikke urørt
        cache = getattr(self, "_digest_cache", None)
        if cache is not None:
            cache.remember(path)

    def _rename_file(self, extract_dir: Path, zip_sti: str,
                     ext: str) -> str:
        """Rename fil i extract_dir fra .bin/.txt til riktig ext. Returnerer ny zip_sti."""
        old_path = extract_dir / zip_sti
        stem     = PurePosixPath(zip_sti).stem
        new_sti  = str(PurePosixPath(zip_sti).parent / f"{stem}.{ext}")
        new_path = extract_dir / new_sti
        if old_path.exists() and new_sti != zip_sti:
            try:
                old_path.rename(new_path)
            except Exception:
                pass
        return new_sti

    # ── Inline NBLOB/NCLOB ───────────────────────────────────────────────────

    @staticmethod
    def _has_inline_candidates(xml_source: "bytes | Path", lob_col_map: dict,
                               tick=None) -> bool:
        """
        Rask, minne-trygg strøm-skann (iterparse) som avgjør om tableX.xml
        inneholder inline LOB-innhold som må ekstraheres. Rader frigjøres
        fortløpende (root.clear()) slik at minnebruken er bundet til én rad —
        i motsetning til full DOM-parsing som skalerer med hele filstørrelsen.

        `xml_source` er enten filinnholdet (bytes) eller stien til fila. Med
        sti leses fila rett fra disk, så en tabellfil på mange GB kan sjekkes
        uten å være i minnet.

        Returnerer True hvis det finnes minst én inline-kandidat (LOB-celle med
        tekstinnhold og uten file=-referanse), ellers False. Ved tvil/feil under
        skanningen returneres True slik at ekstraksjonen får avgjøre.

        `tick(posisjon_i_fila)` kalles jevnlig, så en sjekk som tar minutter
        kan vise fremdrift.
        """
        # Grovsortering med bytesøk først. XML-parseren under går gjennom
        # hvert element i Python (ca. 4 MB/s på tabeller med mange små
        # celler — 37 minutter for en tabellfil på 8,6 GB), bytesøket leser
        # i diskens fart. De fleste tabeller har ingenting å hente, og da er
        # svaret klart uten parsing.
        try:
            if not _may_have_inline(xml_source, lob_col_map, tick):
                return False
        except (OSError, MemoryError):
            pass   # la den nøyaktige sjekken under avgjøre (og melde feil)

        # Fila åpnes og lukkes her — iterparse lukker den ikke når skanningen
        # stopper ved første funn, og Windows nekter å bytte ut en åpen fil
        src = None
        root = None
        try:
            if isinstance(xml_source, (bytes, bytearray, memoryview)):
                src = io.BytesIO(xml_source)
            else:
                src = open(xml_source, "rb")
            context = ET.iterparse(src, events=("start", "end"))
            _event, root = next(context)   # <table>-start
        except (ET.ParseError, StopIteration, MemoryError, Exception):
            if src is not None:
                src.close()
            return True   # kan ikke strøm-skanne — la ekstraksjonen håndtere det

        found = False
        n_rows = 0
        try:
            for event, elem in context:
                if event != "end":
                    continue
                tag = elem.tag
                if isinstance(tag, str):
                    tl = _local(tag).lower()
                    # Allerede ekstern referanse → aldri inline
                    if not (elem.get("file") or elem.get("fileName")
                            or elem.get("href")):
                        text = (elem.text or "").strip()
                        if text:
                            if tl in _INLINE_TAGS:
                                found = True
                            elif (tl.startswith("c") and tl[1:].isdigit()
                                  and int(tl[1:]) in lob_col_map):
                                found = True
                            elif (tl.startswith("c") and tl[1:].isdigit()
                                  and len(text) > 20 and _is_wpt_inline_text(text)):
                                found = True
                    if found:
                        break
                    if tl == "row":
                        root.clear()   # frigi ferdigbehandlede rader
                        n_rows += 1
                        if tick is not None and not n_rows & 1023:
                            tick(src.tell())
        except MemoryError:
            return True   # la ekstraksjonen rapportere/håndtere
        except ET.ParseError:
            return True   # ugyldig XML lenger ut i fila — meldes av ekstraksjonen
        finally:
            try:
                root.clear()
            except Exception:
                pass
            src.close()
        return found

    def _read_table_xml(self, xml_file: Path, xml_sti: str, w) -> "bytes | None":
        """
        Innholdet i en tableX.xml når den er liten nok til å behandles i
        minnet, ellers None — da leser _extract_inline fila i biter fra disk.

        None gis for filer over streaming-terskelen, og for mindre filer som
        likevel ikke får plass i minnet akkurat nå. Tabellen hoppes aldri over
        av minnegrunner. Andre lesefeil (OSError) går videre til kalleren.
        """
        if xml_file.stat().st_size >= self._STREAM_INLINE_THRESHOLD:
            return None
        try:
            return xml_file.read_bytes()
        except MemoryError:
            w(f"    {xml_sti} ({_fmt_gb(xml_file.stat().st_size)}) får ikke plass "
              f"i ledig minne — leses i biter fra disk i stedet", "info")
            return None

    @staticmethod
    def _stream_tick(progress, w, xml_sti: str, size: int, what: str):
        """
        Fremdrift for en tabellfil som leses i biter: fremdriftslinja oppdateres
        hvert sekund, og loggen får en linje i minuttet. Uten dette står
        programmet stille i flere minutter per GB.
        """
        if progress is None or size <= 0:
            return None
        name = PurePosixPath(xml_sti).name
        t0 = time.monotonic()
        last = {"gui": 0.0, "log": t0}

        def tick(pos: int) -> None:
            now = time.monotonic()
            pos = max(0, min(int(pos), size))
            pct = int(pos * 100 / size)
            if now - last["gui"] >= 1.0:
                last["gui"] = now
                progress("phase_progress", done=pos, total=size,
                         text=f"{name} ({_fmt_gb(size)}): {what} — {pct} %")
            if now - last["log"] >= 60:
                last["log"] = now
                w(f"    {xml_sti}: {what} — {pct} % lest "
                  f"({int(now - t0) // 60} min) …", "info")
        return tick

    @classmethod
    def _table_tick(cls, progress, w, xml_file: Path, xml_sti: str, what: str):
        """_stream_tick for en tabellfil på disk (None når størrelsen er ukjent)."""
        try:
            size = Path(xml_file).stat().st_size
        except OSError:
            return None
        return cls._stream_tick(progress, w, xml_sti, size, what)

    def _log_streamed_tables(self, table_xml_map: dict, extract_dir: Path, w) -> None:
        """
        Si fra om tabellfilene som er så store at de leses i biter fra disk.
        De behandles fullt ut, med fast minnebruk — men hver av dem leses
        gjennom flere ganger, og det tar tid.
        """
        big: list[tuple[str, int]] = []
        for _tk, xml_sti in table_xml_map.items():
            try:
                sz = (extract_dir / xml_sti).stat().st_size
            except OSError:
                continue
            if sz >= self._STREAM_INLINE_THRESHOLD:
                big.append((xml_sti, sz))
        if not big:
            return
        big.sort(key=lambda x: -x[1])
        w(f"  {len(big)} stor(e) tabellfil(er) på til sammen "
          f"{_fmt_gb(sum(sz for _s, sz in big))} leses i biter fra disk "
          f"(fast minnebruk uansett størrelse):", "info")
        for xml_sti, sz in big[:10]:
            w(f"    • {xml_sti}: {_fmt_gb(sz)}", "info")
        if len(big) > 10:
            w(f"    … og {len(big) - 10} fil(er) til", "info")

    # Store tableX.xml streames rad-for-rad i stedet for å DOM-parses (som
    # bruker ~5-10× filstørrelsen i minnet). Settes fra config
    # (siard_stream_inline_threshold_mb) / RAM-auto ved run(); denne
    # klasse-verdien er kun fallback (og brukes av tester som overstyrer den).
    _STREAM_INLINE_THRESHOLD = 50 * 1024 * 1024   # 50 MB (fallback)

    def _extract_inline(self, xml_bytes: "bytes | None", xml_sti: str,
                        table_key: str, stats: dict, w,
                        lob_cols: dict | None = None,
                        xml_path: "Path | None" = None,
                        extract_dir: "Path | None" = None,
                        progress=None,
                        ) -> tuple["bytes | None", "dict[str, bytes] | list[str]", int]:
        """
        Ekstraher inline LOB-innhold fra tableX.xml til eksterne filer.

        Returkontrakt (to varianter):
          • DOM-vei (små filer): (patched_bytes, {lob_sti: bytes}, n) — som før.
            Kalleren skriver LOB-ene og legger patched_bytes i xml_pre.
          • Streaming-vei (store filer, xml_path+extract_dir gitt): (None,
            [lob_sti, ...], n) — patchet XML OG LOB-er er allerede skrevet til
            disk. patched=None signaliserer «alt er på disk». Kalleren bruker
            listen kun til å oppdatere all_blobs/table_blobs.

        `xml_bytes=None` betyr at fila ikke er lest inn (se _read_table_xml):
        da leses alt i biter fra `xml_path`, og svaret følger streaming-
        varianten — også når det ikke var noe å hente ((None, [], 0)).

        To strategier kombineres:
        A) _INLINE_TAGS (SIARD 1.0): <nclob>, <blob> etc. med tekstinnhold
        B) lob_cols (SIARD 2.x): <cN>-elementer der kolonnen er NCLOB/BLOB
           i metadata.xml. Nøkkelen er col_idx (1-basert) fra lob_cols.

        Støttede encodings i tekst-noder:
          - \\uXXXX-escaped tekst (SIARD unicode-escaping av RTF etc.)
          - Hex-streng (alle tegn er 0-9a-f)
          - Base64
          - Direkte bytes (UTF-8 eller latin-1)
        """
        # Bygg set av LOB-kolonneindekser for denne tabellen (1-basert)
        # table_key kan være "schema0/table58" eller bare "table58"
        lob_col_map: dict[int, str] = {}
        if lob_cols:
            lob_col_map = lob_cols.get(table_key, {})
            # Prøv også bare tabellnavn uten schema-prefix
            if not lob_col_map:
                short_key = table_key.split("/")[-1] if "/" in table_key else table_key
                for k, v in lob_cols.items():
                    if k.endswith(f"/{short_key}") or k == short_key:
                        lob_col_map = v
                        break

        # ── Minne-trygg forhåndssjekk ─────────────────────────────────────────
        # DOM-parsing (ET.parse) bygger hele treet i minnet — ~5-10× filstørrelsen
        # — og sprenger minnet på store tabeller (hundretusener av rader). Når alle
        # LOB-er allerede er EKSTERNE fil-referanser (file="...") er det ingenting
        # å ekstrahere inline. Strøm-skann derfor først (bundet minne) og hopp helt
        # over DOM-parsing hvis det ikke finnes inline-innhold.
        can_stream = xml_path is not None and extract_dir is not None

        def _tick(what: str):
            # Fremdrift for tabellfiler som leses i biter (tar minutter per GB)
            try:
                size = Path(xml_path).stat().st_size
            except OSError:
                return None
            return self._stream_tick(progress, w, xml_sti, size, what)

        if xml_bytes is None:
            if not can_stream:
                raise ValueError("_extract_inline uten xml_bytes krever xml_path "
                                 "og extract_dir")
            # Sjekken leser fila rett fra disk — ingenting holdes i minnet
            if not self._has_inline_candidates(
                    Path(xml_path), lob_col_map,
                    tick=_tick("ser etter inline-innhold")):
                return None, [], 0
        elif not self._has_inline_candidates(xml_bytes, lob_col_map):
            return xml_bytes, {}, 0
        self._ensure_lob_allocator(extract_dir)

        def _stream():
            new_stis, n = self._extract_inline_streaming(
                Path(xml_path), xml_sti, table_key, stats, w,
                lob_col_map, Path(extract_dir), base_path=str(PurePosixPath(xml_sti).parent),
                tick=_tick("henter ut inline-innhold"))
            return None, new_stis, n

        # ── Store filer: strøm rad-for-rad til disk (konstant minne) ──────────
        # Krever xml_path (kilde på disk) og extract_dir (der LOB-er/patchet XML
        # skrives). patched=None returneres → alt ligger allerede på disk.
        if xml_bytes is None or (
                can_stream and len(xml_bytes) >= self._STREAM_INLINE_THRESHOLD):
            return _stream()

        try:
            # insert_comments=True (Python 3.8+) bevarer <!--...--> i treet
            _parser = ET.XMLParser(target=ET.TreeBuilder(insert_comments=True))
            tree = ET.parse(io.BytesIO(xml_bytes), _parser)
            root = tree.getroot()
        except ET.ParseError as e:
            w(f"    XML-parsefeil {xml_sti}: {e}", "feil")
            return xml_bytes, {}, 0
        except MemoryError:
            if can_stream:
                # Fila var under terskelen, men treet fikk ikke plass likevel —
                # ta den rad for rad fra disk i stedet for å hoppe over tabellen
                w(f"    {xml_sti} får ikke plass i ledig minne — leses i biter "
                  f"fra disk i stedet", "info")
                return _stream()
            w(f"    [MINNE] {xml_sti} er for stor for inline-ekstraksjon i minnet "
              f"— hopper over inline for denne tabellen (eksterne LOB-er behandles "
              f"normalt). Kjør ev. 'HEX Inline Extract' først, eller øk RAM.", "feil")
            _note_table_problem(
                stats, xml_sti, "inline-innhold ble ikke hentet ut (for lite ledig minne)")
            return xml_bytes, {}, 0

        new_files:  dict[str, bytes] = {}
        counter     = [0]
        base_path   = str(PurePosixPath(xml_sti).parent)

        def _write_dom(sti: str, data: bytes) -> None:
            new_files[sti] = data

        # Per-element-behandling er delt med streaming-veien
        # (_extract_lob_from_element) slik at dekod-/navn-/attributt-logikken
        # ikke driver fra hverandre. DOM-veien slår opp parent via _find_parent.
        for elem in root.iter():
            self._extract_lob_from_element(
                elem, (lambda e=elem: self._find_parent(root, e)),
                lob_col_map, base_path, counter, stats, w, xml_sti, _write_dom)

        n_extracted = counter[0]
        if n_extracted == 0:
            return xml_bytes, {}, 0

        # Strip namespace fra alle elementer FØR serialisering — forhindrer at
        # ET skriver ns0:row/ns0:c5 etc. som er inkompatibelt med originalens
        # xmlns="..." på rot-elementet. restore_xml_header beholder originalens
        # fulle <table ...> åpnings-tag, så kroppen trenger ingen ns-prefiks.
        # ET.Comment-noder har ikke str-tag — sjekk isinstance for å unngå feil.
        for elem in root.iter():
            if isinstance(elem.tag, str) and "}" in elem.tag:
                elem.tag = elem.tag.split("}", 1)[1]

        out = io.BytesIO()
        tree.write(out, xml_declaration=True, encoding="utf-8")
        result = _restore_xml_header(xml_bytes, out.getvalue())
        return result, new_files, n_extracted

    def _ensure_lob_allocator(self, extract_dir) -> None:
        """Én navnetildeler per utpakket mappe — kjenner filene som finnes fra før."""
        from siard_workflow.core.lob_naming import LobNameAllocator
        root = Path(extract_dir) if extract_dir else None
        cur = getattr(self, "_lob_alloc", None)
        if cur is not None and getattr(cur, "root", None) == root:
            return

        def _names(lob_dir: str) -> list:
            if root is None:
                return []
            try:
                return [e.name for e in os.scandir(root / lob_dir) if e.is_file()]
            except OSError:
                return []
        alloc = LobNameAllocator(_names)
        alloc.root = root
        self._lob_alloc = alloc

    # ── Delt per-element inline-behandling (DOM + streaming) ──────────────────

    def _extract_lob_from_element(self, elem, get_parent, lob_col_map: dict,
                                  base_path: str, counter: list, stats: dict, w,
                                  xml_sti: str, write_lob) -> "str | None":
        """
        Behandle ETT element: hvis det er et inline LOB-felt (inline-tag,
        metadata-definert LOB-kolonne, eller inline WPT/RTF) uten eksisterende
        file=-referanse, dekod innholdet, skriv LOB-en via `write_lob(sti, data)`,
        sett file=-attributt + oppdater søsken (mimeType/length/digest), og
        returner LOB-stien. Ellers None.

        `get_parent()` gir parent-elementet (for søsken-oppdatering) — DOM slår
        opp via _find_parent, streaming via en parent-map for raden. `counter`
        er en delt muterbar teller ([int]).
        """
        if not isinstance(elem.tag, str):
            return None   # ET.Comment / ProcessingInstruction
        tag_local = _local(elem.tag).lower()

        is_inline_tag = tag_local in _INLINE_TAGS
        is_lob_col    = False
        is_wpt_inline = False
        wpt_col_idx   = 0
        lob_folder    = ""
        if not is_inline_tag and lob_col_map:
            if tag_local.startswith("c") and tag_local[1:].isdigit():
                col_idx = int(tag_local[1:])
                if col_idx in lob_col_map:
                    is_lob_col = True
                    lob_folder = lob_col_map[col_idx]

        if not is_inline_tag and not is_lob_col:
            if tag_local.startswith("c") and tag_local[1:].isdigit():
                _preview = (elem.text or "").strip()
                if len(_preview) > 20 and _is_wpt_inline_text(_preview):
                    is_wpt_inline = True
                    wpt_col_idx   = int(tag_local[1:])
                    w(f"    [{xml_sti}] Detektert inline RTF i <{tag_local}> "
                      f"({len(_preview)} tegn)", "info")

        if not is_inline_tag and not is_lob_col and not is_wpt_inline:
            return None
        if elem.get("file") or elem.get("fileName") or elem.get("href"):
            return None
        text = (elem.text or "").strip()
        if not text:
            return None

        file_bytes, detected_as = _decode_inline_lob_text(text)
        # Filendelsen til den utskrevne fila: magic-bytes i prosessen, ikke den
        # aktive identifikatoren — med Siegfried ble det én sf-prosess per celle
        # (~0,4 s), timer for uttrekk med titusener av inline-celler. Den fulle
        # identifiseringen skjer uansett i forhåndsskanningen etterpå.
        from siard_workflow.core.identifiers.magic_bytes import MagicIdentifier
        ext, mime, _ = MagicIdentifier().identify(data=file_bytes[:65536])

        counter[0] += 1
        lob_counter = counter[0]
        # Filnavn: recordN når dbptk_lob_names er på (DBPTK-validator P_4.2-3),
        # ellers historisk recN / LOBnnnn.
        if lob_folder:
            lob_dir = lob_folder
            stem    = _lob_file_stem(lob_counter, 'rec')
        elif is_wpt_inline:
            lob_dir = f"{base_path}/lob{wpt_col_idx}"
            stem    = _lob_file_stem(lob_counter, 'rec')
        else:
            lob_dir = f"{base_path}/lob{lob_counter}"
            stem    = (f"record{lob_counter}" if _dbptk_names_enabled()
                       else f"LOB{lob_counter:04d}")
        # Stammen må være LEDIG i mappa: konvertering og XML-oppdatering knytter
        # filer sammen på stammen. Mappa kan allerede ha recordN-filer fra
        # originalen (andre rader) — de ville ellers blitt overskrevet.
        alloc = getattr(self, "_lob_alloc", None)
        if alloc is not None:
            free = alloc.take(lob_dir, stem)
            if free != stem:
                n_coll = stats.get("inline_name_collisions", 0) + 1
                stats["inline_name_collisions"] = n_coll
                if n_coll <= 5:
                    w(f"    {lob_dir}: «{stem}» finnes fra før (annen rad) — ny fil "
                      f"heter «{free}.{ext}»", "info")
                stem = free
        filename = f"{stem}.{ext}"
        zip_sti_lob = f"{lob_dir}/{filename}"

        write_lob(zip_sti_lob, file_bytes)
        elem.text = None

        if is_wpt_inline:
            import hashlib as _hashlib
            elem.set("file",       filename)
            elem.set("length",     str(len(file_bytes)))
            elem.set("digestType", "MD5")
            elem.set("digest",     _hashlib.md5(file_bytes).hexdigest().upper())
        else:
            elem.set("file", filename)
            parent = get_parent()
            if parent is not None:
                self._update_sibling(parent, "mimeType",    mime,                 w)
                self._update_sibling(parent, "length",      str(len(file_bytes)), w)
                for cs_tag in _CHECKSUM_TAGS:
                    node = self._find_sibling_tag(parent, cs_tag)
                    if node is not None:
                        node.text = _checksum(file_bytes, cs_tag)

        stats["inline_extracted"] += 1
        w(f"    {xml_sti} <{tag_local}>: {detected_as} → {ext} "
          f"({_fnum(len(file_bytes))} bytes) → {zip_sti_lob}", "info")
        return zip_sti_lob

    # ── Streaming inline-ekstraksjon for enormt store tableX.xml ──────────────

    @staticmethod
    def _read_xml_header_prefix(xml_path: Path) -> bytes:
        """Les bytes fra start av fila fram til første <row (prolog + <table …>)."""
        buf = bytearray()
        with open(xml_path, "rb") as f:
            while True:
                chunk = f.read(65536)
                if not chunk:
                    break
                buf += chunk
                i = buf.find(b"<row")
                if i != -1:
                    return bytes(buf[:i])
        return bytes(buf)

    def _extract_inline_streaming(self, xml_path: Path, xml_sti: str,
                                  table_key: str, stats: dict, w,
                                  lob_col_map: dict, extract_dir: Path,
                                  base_path: str,
                                  tick=None) -> "tuple[list[str], int]":
        """
        Minne-trygg inline-ekstraksjon: strømmer tableX.xml rad-for-rad
        (ET.iterparse), skriver ekstraherte LOB-er OG den patchede XML-en rett
        til disk, og erstatter originalen atomisk. Minnebruken er bundet til én
        rad uansett filstørrelse. Alle XML-endringer er rad-lokale (file=,
        mimeType/length/digest), så per-rad-behandling er ekvivalent med DOM-veien.

        Returnerer (liste_over_lob_stier, antall_ekstrahert).
        """
        self._ensure_lob_allocator(extract_dir)   # ledige filnavn i lob-mappene
        header = self._read_xml_header_prefix(xml_path)
        tmp_path = xml_path.with_suffix(xml_path.suffix + ".tmp_inline")

        new_stis: list[str] = []
        counter  = [0]

        def _write_lob(sti: str, data: bytes) -> None:
            p = extract_dir / sti
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(data)
            new_stis.append(sti)

        # Åpne kilde-fila eksplisitt slik at vi kan lukke handtaket FØR os.replace
        # (ET.iterparse lukker ikke fila når vi bryter ut av loopen tidlig, og
        # Windows nekter å erstatte/rydde en åpen fil).
        src = None
        try:
            src = open(xml_path, "rb")
            with open(tmp_path, "wb") as out:
                out.write(header)
                # Kommentarer skal overleve (som i DOM-veien): advarsler om
                # manglende filer og «Filinnhold»-merknader står som kommentarer
                # mellom radene. insert_comments tar med dem som står inne i en
                # rad; de mellom radene skrives ut her, der de står.
                context = ET.iterparse(
                    src, events=("start", "end", "comment"),
                    parser=ET.XMLParser(target=ET.TreeBuilder(insert_comments=True)))
                root = None
                for _ev, _el in context:
                    if _ev == "start":             # <table> (kommentarer før den
                        root = _el                 # ligger alt i `header`)
                        break
                if root is None:
                    raise ET.ParseError("fant ikke rotelementet")
                rootname  = _local(root.tag)
                depth = 1
                n_rows = 0
                for ev, elem in context:
                    if ev == "comment":
                        # Før første rad: allerede med i `header`. Inne i en
                        # rad: følger raden når den skrives ut.
                        if depth == 1 and n_rows:
                            elem.tail = None
                            out.write(ET.tostring(elem, encoding="unicode").encode("utf-8"))
                            out.write(b"\n")
                        continue
                    if ev == "start":
                        depth += 1
                        continue
                    depth -= 1
                    if depth == 1:
                        # En direkte barn av <table> (typisk <row>) er ferdig.
                        parent_map = {c: p for p in elem.iter() for c in p}
                        for cell in list(elem.iter()):
                            self._extract_lob_from_element(
                                cell, (lambda c=cell: parent_map.get(c)),
                                lob_col_map, base_path, counter, stats, w,
                                xml_sti, _write_lob)
                        # Strip namespace-prefiks før serialisering (som DOM-veien)
                        for e in elem.iter():
                            if isinstance(e.tag, str) and "}" in e.tag:
                                e.tag = e.tag.split("}", 1)[1]
                        elem.tail = None
                        out.write(ET.tostring(elem, encoding="unicode").encode("utf-8"))
                        out.write(b"\n")
                        elem.clear()
                        root.clear()      # frigi ferdigbehandlede rader
                        n_rows += 1
                        if tick is not None and not n_rows & 511:
                            tick(src.tell())
                    elif depth == 0:
                        break
                out.write(b"</" + rootname.encode("utf-8") + b">\n")
        except Exception as exc:
            if src is not None:
                src.close()
                src = None
            tmp_path.unlink(missing_ok=True)
            w(f"    FEIL streaming inline {xml_sti}: {exc}", "feil")
            _note_table_problem(
                stats, xml_sti,
                f"inline-innhold ble ikke hentet ut ({str(exc) or type(exc).__name__})")
            return [], 0
        finally:
            if src is not None:
                src.close()

        n = counter[0]
        if n == 0:
            tmp_path.unlink(missing_ok=True)
            return [], 0

        replace_file(tmp_path, xml_path)   # nye forsøk om antivirus holder fila
        w(f"  {xml_sti}: {n} inline ekstrahert (streaming, konstant minne)", "ok")
        return new_stis, n

    # ── Patch tableX.xml ─────────────────────────────────────────────────────

    def _patch_all_xml(self, table_xml_map: dict, table_blobs: dict,
                       extract_dir: Path,
                       inline_new: dict, xml_pre: dict,
                       stats: dict, w, progress,
                       lob_type_map: dict | None = None,
                       col_meta: dict | None = None,
                       conversion_registry: "dict | None" = None) -> None:
        """
        Patch alle tableX.xml parallelt.
        lob_type_map:        {table_key: {lob_col: [type_cols]}} fra XML-analyse.
        col_meta:            {table_key: {mime_cols, digest_cols, ...}} fra metadata.xml.
        conversion_registry: {orig_basename: (new_path, comment)} fra konverteringsfasene.
        """
        n_xml_total = len(table_xml_map)
        if n_xml_total == 0:
            return

        lock        = threading.Lock()
        n_xml_done  = 0
        n_started   = 0
        xml_updated = 0
        max_w       = max(1, min(self.params["max_workers"], os.cpu_count() or 2))
        _lob_type_map = lob_type_map or {}
        _col_meta     = col_meta or {}

        sorted_items = sorted(
            table_xml_map.items(),
            key=lambda kv: len(table_blobs.get(kv[0], [])),
            reverse=True)

        w(f"  Patcher {n_xml_total} tableX.xml ({max_w} parallelle tråder) ...", "info")
        _unch = getattr(self, "_unchanged_lobs", None)
        if _unch is not None:
            _unch.freeze()
            if len(_unch):
                w(f"    {_fnum(len(_unch))} LOB-filer er urørt av konverteringen — lengde "
                  f"og MD5 for dem blir stående som de er", "info")

        def _patch_one(args):
            nonlocal n_xml_done, n_started, xml_updated
            table_key, xml_sti = args

            old_blobs = table_blobs.get(table_key, [])
            renames: dict[str, Path] = {}
            # Kolonnespesifikke renames for filnavn som finnes i flere lob-mapper
            col_renames: dict[int, dict[str, Path]] = {}

            if old_blobs:
                from collections import defaultdict

                # Detekter filnavn-kollisjoner: samme filnavn i flere lob-mapper
                _fname_count: dict[str, int] = {}
                for _sti in old_blobs:
                    _fn = PurePosixPath(_sti).name
                    _fname_count[_fn] = _fname_count.get(_fn, 0) + 1
                collision_names = {fn for fn, cnt in _fname_count.items() if cnt > 1}

                # Gruppert på mappe-STRENGEN: én Path per mappe, ikke per fil
                by_parent_s: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
                for zip_sti in old_blobs:
                    p   = PurePosixPath(zip_sti)
                    by_parent_s[str(p.parent)].append((p.stem, p.name, zip_sti))

                for parent_s, stem_names in by_parent_s.items():
                    parent_dir = extract_dir / parent_s
                    try:
                        # Ett mappeoppslag for hele mappa. Tidligere ble hver
                        # uendret fil i tillegg sjekket med et eget «finnes
                        # den?»-kall — 1,3 mill. kall for én tabell, og mens
                        # andre tabeller ble oppdatert samtidig tok det en
                        # halvtime før tabellen i det hele tatt ble påbegynt.
                        dir_names = os.listdir(parent_dir)
                    except OSError:
                        continue
                    present = set(dir_names)
                    # Bygg oppslag: rot-stamme (før første punktum) → filnavn
                    # Dette håndterer både:
                    #   record001.pdf       → rot-stamme "record001"
                    #   record001.doc.pdf   → rot-stamme "record001"
                    #   record001.docx      → rot-stamme "record001"
                    stem_to_name: dict[str, str] = {}
                    for name in dir_names:
                        suffix = _name_suffix(name).lower()
                        if suffix in (".bin", ".txt"):
                            continue
                        # Rot-stamme: ta hele navnet og fjern alle endelser
                        # slik at "record001.doc.pdf" → "record001"
                        rot = name.split(".")[0]
                        # Foretrekk filer med kortere navn (mer spesifikk fil
                        # ikke allerede registrert, eller erstatt .bin/.txt-rester)
                        if rot not in stem_to_name:
                            stem_to_name[rot] = name
                        else:
                            # Foretrekk PDF over andre formater
                            existing = stem_to_name[rot]
                            if suffix == ".pdf" and _name_suffix(existing).lower() != ".pdf":
                                stem_to_name[rot] = name
                    del dir_names

                    for stem, orig_name, zip_sti in stem_names:
                        if stem in stem_to_name:
                            new_path = parent_dir / stem_to_name[stem]
                        elif orig_name in present:
                            new_path = parent_dir / orig_name
                        else:
                            # Ikke i mappelista med nøyaktig samme navn —
                            # spør filsystemet (annen bruk av store/små
                            # bokstaver, eller fila mangler)
                            orig = parent_dir / orig_name
                            new_path = orig if orig.exists() else None
                        if new_path is None:
                            continue
                        if orig_name in collision_names:
                            # Filnavnet er ikke unikt på tvers av lob-mapper — bruk
                            # kolonne-indeks fra lob-mappenavnet (lob12 → col 12)
                            _m = re.match(r'lob(\d+)$',
                                          PurePosixPath(zip_sti).parent.name,
                                          re.IGNORECASE)
                            if _m:
                                col_renames.setdefault(
                                    int(_m.group(1)), {})[orig_name] = new_path
                            else:
                                renames[orig_name] = new_path   # fallback
                        else:
                            renames[orig_name] = new_path
                        # Registrer ALLTID full sti som alternativ key —
                        # full-sti-refs (file="content/.../record5.bin") får
                        # da entydig oppslag i _patch_line_with_digest og
                        # leser korrekt fil for length/digest. zip_sti er
                        # garantert unik per fil, så ingen overskriving.
                        renames[zip_sti] = new_path

            # Supplement / overstyr renames fra konverteringsregisteret
            # (håndterer bl.a. standardize_bin der alle sluttfiler er .bin)
            line_comments: dict[str, str] = {}
            if conversion_registry and old_blobs:
                for zip_sti_old in old_blobs:
                    orig_name = PurePosixPath(zip_sti_old).name
                    if orig_name in conversion_registry:
                        new_path, comment = conversion_registry[orig_name]
                        renames[orig_name] = new_path
                        # Full-sti-key for entydig oppslag ved full-sti-refs
                        renames[zip_sti_old] = new_path
                        line_comments[orig_name] = comment

            # Filer konvertert i en tidligere (avbrutt) kjøring har allerede
            # nytt navn på disk, mens XML-en peker på det gamle
            _resumed = (getattr(self, "_resumed_refs", None) or {}).get(table_key, ())
            if _resumed:
                _rn_count: dict[str, int] = {}
                for _on, _zs, _np, _cm in _resumed:
                    _rn_count[_on] = _rn_count.get(_on, 0) + 1
                for _on, _zs, _np, _cm in _resumed:
                    renames.setdefault(_zs, _np)
                    _mm = re.match(r'lob(\d+)$', PurePosixPath(_zs).parent.name,
                                   re.IGNORECASE)
                    if _rn_count[_on] > 1 and _mm:
                        col_renames.setdefault(int(_mm.group(1)), {}).setdefault(_on, _np)
                    else:
                        renames.setdefault(_on, _np)
                    if _cm:
                        line_comments.setdefault(_on, _cm)

            # Finn type-kolonne-kobling for denne tabellen
            col_map  = _lob_type_map.get(table_key, {})
            tbl_meta = _col_meta.get(table_key, {})
            mime_cols    = tbl_meta.get("mime_cols",       [])
            digest_cols  = tbl_meta.get("digest_cols",     [])
            digesttype_cols = tbl_meta.get("digesttype_cols", [])

            if not renames and not col_renames and not line_comments and xml_sti not in xml_pre:
                with lock:
                    n_started  += 1
                    n_xml_done += 1
                    progress("phase_progress", done=n_xml_done, total=n_xml_total)
                return

            xml_file_path = extract_dir / xml_sti
            sz_bytes = xml_file_path.stat().st_size if xml_file_path.exists() else 0
            with lock:
                # Egen teller for påbegynte tabeller: «ferdige + 1» ga samme
                # nummer til flere tabeller som ble oppdatert samtidig
                n_started += 1
                pos = n_started
            # Én omdøpt fil står i `renames` både med filnavn og full sti —
            # tell filer (unike mål), ikke nøkler
            _uniq = {id(p): p for p in renames.values()}
            for m in (col_renames or {}).values():
                for p in m.values():
                    _uniq[id(p)] = p
            n_files = len({str(p) for p in _uniq.values()})
            del _uniq
            extras = _xml_patch_extras(col_map, mime_cols, digest_cols)
            head = f"  [{pos}/{n_xml_total}] {xml_sti} ({_fmt_size(sz_bytes)})"

            # Patch
            SIZE_THRESHOLD = 50 * 1024 * 1024

            if xml_sti not in xml_pre and sz_bytes >= SIZE_THRESHOLD:
                # Stor fil: oppdateres direkte på disk og tar tid — vis start
                # og fremdrift (resultatet skrives av _patch_xml_file_inplace)
                w(f"{head}: oppdaterer referanser til {_fnum(n_files)} fil(er) direkte "
                  f"på disk{extras} …", "info")
                n = self._patch_xml_file_inplace(xml_file_path, renames, w,
                                                  col_map=col_map,
                                                  mime_col_idxs=mime_cols,
                                                  digest_col_idxs=digest_cols,
                                                  lob_col_idxs=list(tbl_meta.get("lob_cols", {}).keys()),
                                                  col_renames=col_renames,
                                                  line_comments=line_comments)
                with lock:
                    xml_updated += n
                    n_xml_done  += 1
                    progress("phase_progress", done=n_xml_done, total=n_xml_total)
                return

            # Liten/middels fil eller pre-patchet: les inn (store filer over leses
            # aldri inn i minnet — de strømmes linje for linje)
            if xml_sti in xml_pre:
                xml_bytes = xml_pre[xml_sti]
            else:
                try:
                    xml_bytes = xml_file_path.read_bytes()
                except Exception as exc:
                    w(f"  FEIL les {xml_sti}: {exc}", "feil")
                    with lock:
                        n_xml_done += 1
                        progress("phase_progress", done=n_xml_done, total=n_xml_total)
                    return

            # Patch, skriv tilbake
            patched, n = self._patch_xml_bytes(xml_bytes, xml_sti, renames,
                                               extract_dir, w,
                                               col_renames=col_renames,
                                               line_comments=line_comments)

            # Skriv tilbake
            if n > 0 or xml_sti in xml_pre:
                xml_out = extract_dir / xml_sti
                try:
                    # Byttes inn i ett trinn — aldri en halvskrevet tabellfil
                    write_bytes_atomic(xml_out, patched)
                except Exception as exc:
                    w(f"  FEIL skriv {xml_sti}: {exc}", "feil")
                    n = 0

            if n:
                w(f"{head}: {_fnum(n)} filreferanse{'r' if n != 1 else ''} "
                  f"oppdatert{extras}", "ok")
            else:
                w(f"{head}: ingen filreferanser endret", "info")
            with lock:
                xml_updated += n
                n_xml_done  += 1
                progress("phase_progress", done=n_xml_done, total=n_xml_total)

        with concurrent.futures.ThreadPoolExecutor(max_workers=max_w) as pool:
            list(pool.map(_patch_one, sorted_items))

        with lock:
            stats["xml_updated"] += xml_updated

        w(f"  XML ferdig: {_fnum(xml_updated)} filreferanse{'r' if xml_updated != 1 else ''} oppdatert", "info")
        _dc = getattr(self, "_digest_cache", None)
        _kept = _unch.kept if _unch is not None else 0
        if (_dc is not None and (_dc.hits or _dc.misses)) or _kept:
            w(f"    Lengde/MD5: {_fnum(_dc.hits if _dc else 0)} fra konverteringen, "
              f"{_fnum(_dc.misses if _dc else 0)} beregnet under XML-oppdateringen"
              + (f", {_fnum(_kept)} urørte filer ikke beregnet på nytt" if _kept else ""),
              "info")

    def _patch_xml_bytes(self, xml_bytes: bytes, xml_sti: str,
                          renames: dict[str, Path],
                          extract_dir: Path, w,
                          col_renames: "dict[int, dict[str, Path]] | None" = None,
                          line_comments: "dict[str, str] | None" = None,
                          ) -> tuple[bytes, int]:
        """
        Patch tableX.xml for omdøpte blob-filer.

        Bruker bytes-streaming for begge størrelser — bevarer kommentarer,
        BOM, CRLF og original namespace/XML-deklarasjon intakt.
        mimeType/length/checksum oppdateres kun for filer < 50 MB via ET,
        men skrives tilbake med bevart header.
        """
        SIZE_THRESHOLD = 50 * 1024 * 1024

        if len(xml_bytes) >= SIZE_THRESHOLD:
            return self._patch_xml_streaming(xml_bytes, xml_sti, renames, w,
                                             col_renames=col_renames,
                                             line_comments=line_comments)

        # Bytes-streaming for rename-referanser (bevarer alt originalt innhold)
        patched, updates = self._patch_xml_streaming(xml_bytes, xml_sti, renames, w,
                                                     col_renames=col_renames,
                                                     line_comments=line_comments)

        if updates == 0:
            return xml_bytes, 0

        return patched, updates

    def _parent_file_match_fast(
            self,
            parent_map: dict,
            elem,
            renames: dict[str, Path]) -> "Path | None":
        """Slår opp parent via ferdigbygd parent-map — O(1) i stedet for O(n)."""
        parent = parent_map.get(elem)
        if parent is None:
            return None
        for child in parent:
            for attr in ("file", "fileName", "href"):
                val = child.get(attr)
                if val:
                    if val in renames:
                        return renames[val]
                    for old, new_path in renames.items():
                        if new_path.name == val:
                            return new_path
            if child.text and child.text.strip() in renames:
                return renames[child.text.strip()]
        return None

    def _patch_xml_streaming(
            self,
            xml_bytes: bytes,
            xml_sti: str,
            renames: dict[str, Path],
            w,
            col_renames: "dict[int, dict[str, Path]] | None" = None,
            line_comments: "dict[str, str] | None" = None,
    ) -> tuple[bytes, int]:
        """
        Linje-for-linje patch av XML-bytes.
        Oppdaterer file=, length= og digest= i filreferanse-noder.
        col_renames:   {col_idx: {orig_name: new_path}} for filnavn som
                       kolliderer på tvers av lob-mapper.
        line_comments: {orig_name: comment_str} — legg XML-kommentar etter
                       noden når en referanse oppdateres (inkl. same-name digest-update).
        """
        if not renames and not col_renames:
            return xml_bytes, 0

        # Inkluder ALLE renames (også same-name) slik at length/digest
        # oppdateres selv om filnavnet ikke endrer seg (standardize_bin-modus)
        ren_bytes = {k.encode("utf-8"): v.name.encode("utf-8")
                     for k, v in renames.items()}
        ren_paths = {k.encode("utf-8"): v
                     for k, v in renames.items()}

        # Pre-bygg per-kolonne bytes-dicts for kollisjons-oppslag
        col_ren_bytes: dict[int, dict[bytes, bytes]] = {}
        col_ren_paths: dict[int, dict[bytes, Path]]  = {}
        if col_renames:
            for col_idx, cr in col_renames.items():
                col_ren_bytes[col_idx] = {k.encode("utf-8"): v.name.encode("utf-8")
                                          for k, v in cr.items()}
                col_ren_paths[col_idx] = {k.encode("utf-8"): v
                                          for k, v in cr.items()}

        if not ren_bytes and not col_ren_bytes:
            return xml_bytes, 0

        # Pre-bygg bytes-versjon av line_comments for effektivt oppslag
        _lc_bytes: dict[bytes, str] = {}
        if line_comments:
            for orig_name, cmt in line_comments.items():
                _lc_bytes[orig_name.encode("utf-8")] = cmt

        # Kolonnebevisst O(1)-oppslag per referanse (se _patch_line_refs)
        lookup = _make_ref_lookup(ren_bytes, ren_paths, col_ren_bytes, col_ren_paths)
        with concurrent.futures.ThreadPoolExecutor(max_workers=_HASH_WORKERS) as pool:
            parts, updates = _patch_block(
                xml_bytes, lookup, _lc_bytes, pool,
                known=getattr(self, "_digest_cache", None),
                unchanged=getattr(self, "_unchanged_lobs", None))

        if updates == 0:
            return xml_bytes, 0

        result = _inject_conversion_comment(b"".join(parts))
        return result, updates

    def _patch_xml_file_inplace(
            self,
            xml_path: Path,
            renames: dict[str, Path],
            w,
            col_renames: "dict[int, dict[str, Path]] | None" = None,
            line_comments: "dict[str, str] | None" = None,
            chunk_size: int = xml_stream.CHUNK_SIZE,
            **kwargs) -> int:
        """
        Patch stor tableX.xml direkte på disk.
        Oppdaterer i filreferanse-noden:
          - file="recN.bin"   → file="recN.pdf"
          - length="GAMMEL"   → length="NY" (fra ny PDF-fil)
          - digest="GAMMEL"   → digest="NY MD5" (beregnet fra ny PDF-fil)
        Fila leses i biter av hele linjer, ingen full fil i RAM. Bare linjene
        med en filreferanse blir behandlet (se _patch_block); resten kopieres.
        col_renames:   {col_idx: {orig_name: new_path}} for kollisjons-filnavn.
        line_comments: {orig_name: comment_str} — legg XML-kommentar etter noden.
        """
        # Inkluder ALLE renames (inkl. same-name) for digest-oppdatering
        ren_bytes: dict[bytes, bytes] = {
            k.encode("utf-8"): v.name.encode("utf-8")
            for k, v in renames.items()
        }
        ren_paths: dict[bytes, Path] = {
            k.encode("utf-8"): v
            for k, v in renames.items()
        }

        col_ren_bytes: dict[int, dict[bytes, bytes]] = {}
        col_ren_paths: dict[int, dict[bytes, Path]]  = {}
        if col_renames:
            for _ci, _cr in col_renames.items():
                col_ren_bytes[_ci] = {k.encode("utf-8"): v.name.encode("utf-8")
                                      for k, v in _cr.items()}
                col_ren_paths[_ci] = {k.encode("utf-8"): v
                                      for k, v in _cr.items()}

        if not ren_bytes and not col_ren_bytes:
            return 0

        _lc_bytes: dict[bytes, str] = {}
        if line_comments:
            for orig_name, cmt in line_comments.items():
                _lc_bytes[orig_name.encode("utf-8")] = cmt

        tmp_path    = xml_path.with_suffix(".tmp_patch")
        updates     = 0
        line_no     = 0
        file_sz     = xml_path.stat().st_size
        total_lines = _count_lines(xml_path)
        REPORT      = max(1, total_lines // 10)
        lookup      = _make_ref_lookup(ren_bytes, ren_paths, col_ren_bytes, col_ren_paths)
        import time as _time
        t_start = t_last = _time.monotonic()
        next_report = REPORT
        known = getattr(self, "_digest_cache", None)
        unchanged = getattr(self, "_unchanged_lobs", None)

        try:
            comment_written = False
            comment_bytes   = _conversion_comment()

            with open(xml_path, "rb") as src, \
                 open(tmp_path, "wb", buffering=256 * 1024) as dst, \
                 concurrent.futures.ThreadPoolExecutor(max_workers=_HASH_WORKERS) as pool:
                for buf in xml_stream.iter_line_blocks(src, chunk_size):
                    parts, n = _patch_block(buf, lookup, _lc_bytes, pool, known=known,
                                            unchanged=unchanged)
                    updates += n
                    line_no += buf.count(b"\n")
                    if not buf.endswith(b"\n"):
                        line_no += 1              # siste linje uten linjeskift

                    for part in parts:
                        if not comment_written:
                            # Konverteringskommentaren rett etter linja med
                            # XML-deklarasjonen (første linje som har «?>»)
                            k = part.find(b"?>")
                            if k >= 0:
                                comment_written = True
                                le = part.find(b"\n", k)
                                le = len(part) if le < 0 else le + 1
                                dst.write(part[:le])
                                dst.write(comment_bytes)
                                dst.write(part[le:])
                                continue
                        dst.write(part)

                    # Fremdrift hver 10 % — og uansett hver halvtime (lange filer)
                    now = _time.monotonic()
                    if (line_no >= next_report or line_no >= total_lines
                            or now - t_last >= PROGRESS_HEARTBEAT_S):
                        t_last = now
                        while next_report <= line_no:
                            next_report += REPORT
                        pct = src.tell() / file_sz * 100 if file_sz else 0
                        msg = (f"    {xml_path.name}: "
                               f"{_fnum(line_no)}/{_fnum(total_lines)} linjer "
                               f"({pct:.0f}%), {_fnum(updates)} filreferanse{'r' if updates != 1 else ''} oppdatert"
                               + _eta_text(t_start, t_last, pct))
                        w(msg, "info")

            replace_file(tmp_path, xml_path)   # nye forsøk om antivirus holder fila
            done_msg = (f"    Ferdig: {xml_path.name} ({_fmt_size(xml_path.stat().st_size)}), "
                        f"{_fnum(line_no)} linjer, {_fnum(updates)} filreferanse{'r' if updates != 1 else ''} oppdatert")
            w(done_msg, "ok")

        except Exception as exc:
            tmp_path.unlink(missing_ok=True)
            w(f"    FEIL: {xml_path.name}: {exc}", "feil")
            return 0

        return updates

    # ── Pakk ny ZIP ──────────────────────────────────────────────────────────

    def _pack_new_zip(self, extract_dir: Path, orig_namelist: list[str],
                      inline_new: dict, corrupt_files: set[str],
                      dst_path: Path, target_version: str,
                      w, progress,
                      src_version: str = "") -> None:
        w(f"  Pakker: {dst_path.name}", "step")
        # Samle alle filer fra extract_dir
        all_files = list(extract_dir.rglob("*"))
        n_written = 0
        n_skipped = 0
        n_transformed = 0

        # Finn den faktiske versjonen i siardversion-mappa fra ZIP-listen.
        # Bruker mapper-stien direkte (f.eks. header/siardversion/2.2/) i stedet
        # for å stole på detect_siard_version fra XML-innholdet, som kan ha
        # blitt transformert av et tidligere steg til generisk /2/-namespace.
        _folder_version = detect_folder_siard_version(
            orig_namelist, src_version)
        if _folder_version != target_version:
            w(f"  Versjonsmarkør header/siardversion/: "
              f"{_folder_version} → {target_version}", "info")

        # Hjelpefunksjon: erstatt versjon i siardversion-mappa i header-stier.
        def _ver_path(name: str) -> str:
            return rewrite_siardversion_path(name, target_version)

        # Katalogoppføringer fra original ZIP (f.eks. header/siardversion/).
        # Disse er påkrevd for korrekt SIARD-validering, men filtreres bort
        # av is_file()-sjekken nedenfor. Gjenopprettes eksplisitt fra orig_namelist.
        orig_dir_entries = sorted(n for n in orig_namelist if n.endswith("/"))

        def _unique_arc_name(name: str, seen: set[str]) -> str:
            """Returnerer name uendret, eller name med løpenummer hvis duplikat."""
            if name not in seen:
                return name
            # Skill ut katalogdel, stamme og endelse
            slash = name.rfind("/")
            prefix = name[:slash + 1] if slash >= 0 else ""
            tail   = name[slash + 1:]
            dot    = tail.rfind(".")
            if dot >= 0:
                base, ext_part = tail[:dot], tail[dot:]
            else:
                base, ext_part = tail, ""
            counter = 2
            while True:
                candidate = f"{prefix}{base}_{counter}{ext_part}"
                if candidate not in seen:
                    w(f"    Duplikat i ZIP: {name!r} → {candidate!r}", "warn")
                    return candidate
                counter += 1

        written_names: set[str] = set()

        # Hent global kompresjons-innstilling for SIARD-pakking
        from siard_workflow.core.siard_format import (
            get_zip_compresslevel as _get_lvl,
            get_smart_skip_enabled as _get_skip,
            is_precompressed_bytes as _is_pre,
        )
        _level     = _get_lvl()
        _smartskip = _get_skip()
        _compress  = zipfile.ZIP_STORED if _level == 0 else zipfile.ZIP_DEFLATED
        _comp_lvl  = _level if _level > 0 else None

        with zipfile.ZipFile(dst_path, "w", _compress,
                             allowZip64=True,
                             compresslevel=_comp_lvl) as zf:
            # 1. Skriv katalogoppføringer (tomme mapper) fra original ZIP,
            #    med versjonstreng transformert i header-stier.
            for dir_entry in orig_dir_entries:
                dir_entry_out = _ver_path(dir_entry)
                dir_entry_out = _unique_arc_name(dir_entry_out, written_names)
                written_names.add(dir_entry_out)
                dir_info = zipfile.ZipInfo(dir_entry_out)
                zf.writestr(dir_info, b"")
                n_written += 1
            if orig_dir_entries:
                w(f"  Kataloger: {len(orig_dir_entries)} oppføringer "
                  f"({', '.join(e for e in orig_dir_entries[:4])}"
                  f"{'…' if len(orig_dir_entries) > 4 else ''})", "info")

            # 2. Skriv alle filer fra extract_dir
            for file_path in sorted(all_files):
                if not file_path.is_file():
                    continue
                arc_name = str(file_path.relative_to(extract_dir)).replace("\\", "/")
                arc_name = _ver_path(arc_name)
                arc_name = _unique_arc_name(arc_name, written_names)
                written_names.add(arc_name)
                try:
                    if is_siard_xml(arc_name):
                        data = file_path.read_bytes()
                        if arc_name.lower().endswith("header/metadata.xml"):
                            data = sanitize_metadata_schema_names(data)
                        data = siard_version_transform(data, target_version)
                        zf.writestr(arc_name, data)
                        n_transformed += 1
                    else:
                        # Smart-skip basert på MAGIC-bytes (ikke filendelse)
                        if _level > 0 and _smartskip:
                            try:
                                head = file_path.open("rb").read(16)
                            except Exception:
                                head = b""
                            if head and _is_pre(head):
                                zf.write(file_path, arc_name,
                                         compress_type=zipfile.ZIP_STORED)
                            else:
                                zf.write(file_path, arc_name)
                        else:
                            zf.write(file_path, arc_name)
                    n_written += 1
                except Exception as exc:
                    w(f"    FEIL skriv {arc_name}: {exc}", "feil")
                    progress("error", file=arc_name, error=str(exc))
                    n_skipped += 1
        if n_transformed:
            w(f"  SIARD-versjon: {n_transformed} XML-filer transformert "
              f"til versjon {target_version}", "info")

        sz = dst_path.stat().st_size
        w(f"  Ferdig: {_fnum(n_written)} filer  {_fnum(sz)} bytes", "ok")
        if n_skipped:
            w(f"  OBS: {n_skipped} filer hoppet over", "warn")

    # ── XML-hjelpere ─────────────────────────────────────────────────────────

    def _find_parent(self, root: ET.Element, child: ET.Element) -> ET.Element | None:
        for p in root.iter():
            if child in list(p):
                return p
        return None

    def _find_sibling_tag(self, parent: ET.Element, tag: str) -> ET.Element | None:
        for child in parent:
            if _local(child.tag).lower() == tag.lower():
                return child
        return None

    def _update_sibling(self, parent: ET.Element, tag: str, value: str, w) -> None:
        node = self._find_sibling_tag(parent, tag)
        if node is not None and node.text != value:
            old = node.text or ""
            node.text = value
            w(f"      {tag}: {old} -> {value}", "ok")

    def _parent_file_match(self, root: ET.Element, elem: ET.Element,
                            renames: dict[str, Path]) -> Path | None:
        parent = self._find_parent(root, elem)
        if parent is None:
            return None
        for child in parent:
            for attr in ("file", "fileName", "href"):
                val = child.get(attr)
                if val:
                    # Sjekk gammelt navn
                    if val in renames:
                        return renames[val]
                    # Sjekk nytt navn
                    for old, new_path in renames.items():
                        if new_path.name == val:
                            return new_path
            if child.text and child.text.strip() in renames:
                return renames[child.text.strip()]
        return None
