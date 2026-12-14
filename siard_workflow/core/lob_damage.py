"""siard_workflow/core/lob_damage.py

Diagnose av LOB-filer som ikke lar seg konvertere fordi de er skadet FØR
uttrekket — slik at feiloversikten kan si hva som er galt, og ikke bare at
konverteringen feilet.

Bakgrunn (Visma HsPro, Kristiansand, 2026-12-11): dokumenter opprettet fra mal
var tekstbehandlet av fagsystemet («|…|» → mellomrom, «"» → «'», tabulator og
linjeskift fjernet). For RTF er det nesten ufarlig, men en DOCX (zip) mister
nær halvparten av innholdet. Programmet meldte «Arkivet kunne ikke pakkes ut»
for 41 filer som i virkeligheten var tre ødelagte Word-dokumenter i mange
kopier, og «source file could not be loaded» for 25 kopier av én RTF-fil med
en gruppe uten avslutning.

  ooxml_damage(path)          -> None (ikke en skadet OOXML-pakke) | dict
  rtf_problem(path)           -> None | årsak (str)
  find_intact_original(d, dir) -> filnavn | None
  file_md5(path)              -> (størrelse, MD5 i store bokstaver)

Ingenting her endrer filer.
"""
from __future__ import annotations

import hashlib
import os
import re
import struct
import zipfile
from pathlib import Path

from siard_workflow.core import fmt

# Første del i en OOXML-pakke (Word/Excel/PowerPoint skriver denne først)
_OOXML_FIRST = (b"[Content_Types].xml", b"_rels/.rels")
_KINDS = (
    (b"word/", "docx", "Word-dokument (DOCX)",
     "application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
    (b"xl/", "xlsx", "Excel-regneark (XLSX)",
     "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
    (b"ppt/", "pptx", "PowerPoint-presentasjon (PPTX)",
     "application/vnd.openxmlformats-officedocument.presentationml.presentation"),
)
_MAX_READ = 256 << 20          # større filer vurderes ikke byte for byte
_TEXT_MIN_BYTES = 3000         # ikke-null byte som må til før «mangler helt» sier noe


def file_md5(path) -> "tuple[int, str]":
    """(størrelse, MD5 i store bokstaver) — fila leses i blokker."""
    h = hashlib.md5()
    size = 0
    with open(path, "rb") as f:
        while True:
            chunk = f.read(1 << 20)
            if not chunk:
                break
            h.update(chunk)
            size += len(chunk)
    return size, h.hexdigest().upper()


def first_zip_entry(head: bytes) -> "bytes | None":
    """Navnet i det første lokale filhodet, eller None når dette ikke er en zip."""
    if len(head) < 30 or head[:4] != b"PK\x03\x04":
        return None
    nlen = struct.unpack_from("<H", head, 26)[0]
    return head[30:30 + nlen]


def text_filtered(data: bytes) -> bool:
    """
    Sann når binærdata ser ut til å ha gått gjennom tekstbehandling: linjeskift
    (0A) finnes ikke i det hele tatt, og heller ikke tabulator (09) eller
    anførselstegn (22). I komprimerte data forekommer hver byteverdi omtrent
    like ofte — at én mangler helt i 3 000 byte skjer ved tilfeldighet i ca.
    1 av 100 000 filer, to samtidig i praksis aldri.
    """
    if len(data) - data.count(b"\x00") < _TEXT_MIN_BYTES:
        return False
    if b"\n" in data:
        return False
    return b"\t" not in data or b'"' not in data


def central_entries(data: bytes) -> dict:
    """
    {navn: CRC-32} for postene i sentralkatalogen som fortsatt lar seg lese —
    også i en skadet pakke, der katalogen ikke ligger der den skal.
    """
    out: dict = {}
    p = data.find(b"PK\x01\x02")
    while p >= 0 and p + 46 <= len(data):
        crc, _cs, _us, nlen = struct.unpack_from("<IIIH", data, p + 16)
        name = data[p + 46:p + 46 + nlen]
        if 0 < nlen < 200 and all(0x20 <= c < 0x7F for c in name):
            out[name] = crc
        p = data.find(b"PK\x01\x02", p + 4)
    return out


def _expected_length(data: bytes) -> "int | None":
    """Lengden pakken selv oppgir (fra sluttposten i zip-katalogen)."""
    eo = data.rfind(b"PK\x05\x06")
    if eo < 0 or eo + 22 > len(data):
        return None
    n_tot, cd_size, cd_off, clen = struct.unpack_from("<HIIH", data, eo + 10)
    if not n_tot or cd_off >= 0xFFFFFFFF:
        return None
    return cd_off + cd_size + 22 + clen


def _kind(names) -> "tuple[str, str, str]":
    for prefix, ext, label, mime in _KINDS:
        if any(n.startswith(prefix) for n in names):
            return ext, label, mime
    return "", "Office-dokument (OOXML)", "application/zip"


def ooxml_damage(path) -> "dict | None":
    """
    Er dette en Office-pakke (DOCX/XLSX/PPTX) som er skadet?

    None når fila ikke er en OOXML-pakke, eller når pakken er hel. Ellers:
      ext, label, mime   hva slags dokument det er («docx», «Word-dokument (DOCX)»)
      size, expected     faktisk lengde og lengden pakken selv oppgir (eller None)
      text_filtered      binærinnholdet er tekstbehandlet (se text_filtered)
      entries            {navn: CRC-32} fra det som er igjen av katalogen
      reason             årsak til feiloversikten (norsk)
    """
    path = Path(path)
    try:
        with open(path, "rb") as f:
            head = f.read(64)
            if head[:4] != b"PK\x03\x04":
                return None
            size = os.fstat(f.fileno()).st_size
    except OSError:
        return None
    # Navnet på første del står rett etter filhodet — i en skadet pakke kan
    # det ha flyttet seg noen byte, så det letes etter i stedet for å regnes ut
    quick = any(n in head for n in _OOXML_FIRST)
    try:
        with zipfile.ZipFile(path) as z:
            names = z.namelist()
            if not quick and "[Content_Types].xml" not in names:
                return None                    # vanlig zip — ikke en Office-pakke
            try:
                bad = z.testzip()
            except Exception:
                bad = ""                       # en del lar seg ikke pakke ut
        if bad is None:
            return None                        # hel pakke — ikke vår sak
        ext, label, mime = _kind([n.encode("utf-8", "replace") for n in names])
        return {"ext": ext, "label": label, "mime": mime, "size": size,
                "expected": None, "text_filtered": False, "entries": {},
                "reason": (f"Skadet {label}: innholdet i delen «{bad}» stemmer ikke "
                           f"med kontrollsummen i pakken" if bad else
                           f"Skadet {label}: innholdet i pakken lar seg ikke pakke ut")}
    except Exception:
        pass
    if size > _MAX_READ:
        if not quick:
            return None
        return {"ext": "", "label": "Office-dokument (OOXML)", "mime": "application/zip",
                "size": size, "expected": None, "text_filtered": False, "entries": {},
                "reason": "Skadet Office-dokument (OOXML): pakken (zip) kan ikke leses"}
    try:
        data = path.read_bytes()
    except OSError:
        return None
    if not quick and b"[Content_Types].xml" not in data:
        return None                            # skadet zip, men ikke en Office-pakke
    entries = central_entries(data)
    # Navn fra katalogen og fra de lokale filhodene som er igjen
    names = list(entries)
    p = data.find(b"PK\x03\x04")
    while p >= 0 and p + 30 <= len(data) and len(names) < 400:
        nlen = struct.unpack_from("<H", data, p + 26)[0]
        nm = data[p + 30:p + 30 + nlen]
        if 0 < nlen < 200 and all(0x20 <= c < 0x7F for c in nm):
            names.append(nm)
        p = data.find(b"PK\x03\x04", p + 4)
    ext, label, mime = _kind(names)
    expected = _expected_length(data)
    filtered = text_filtered(data)
    reason = f"Skadet {label}"
    if expected and expected > size:
        reason += f": {fmt.num(size)} av opprinnelig {fmt.num(expected)} byte"
    elif expected and expected < size:
        reason += (f": {fmt.num(size)} byte, {fmt.num(size - expected)} flere enn "
                   f"pakken selv oppgir")
    if filtered:
        reason += (", innholdet er tekstbehandlet i kildesystemet (tabulator, linjeskift "
                   "og anførselstegn finnes ikke i fila) og kan ikke repareres")
    else:
        reason += (", pakken (zip) kan ikke leses" if ":" in reason
                   else ": pakken (zip) kan ikke leses")
    return {"ext": ext, "label": label, "mime": mime, "size": size,
            "expected": expected if expected and expected != size else None,
            "text_filtered": filtered, "entries": entries, "reason": reason}


def files_with_sizes(folder, sizes) -> dict:
    """{størrelse: [filnavn]} for filene i `folder` som har en av størrelsene."""
    out: dict = {}
    wanted = set(sizes)
    if not wanted:
        return out
    try:
        with os.scandir(folder) as it:
            for e in it:
                try:
                    sz = e.stat().st_size      # fra mappelista på Windows — ikke eget kall
                except OSError:
                    continue
                if sz in wanted and e.is_file():
                    out.setdefault(sz, []).append(e.name)
    except OSError:
        pass
    return out


def is_intact_original(candidate, damage: dict) -> bool:
    """
    Er `candidate` den uskadde utgaven av den skadde pakken? Den må være en hel
    pakke (alle deler lar seg pakke ut), og delene som fortsatt kan leses i den
    skaddes katalog må finnes med samme kontrollsum.
    """
    want = damage.get("entries") or {}
    if len(want) < 3:
        return False
    try:
        with zipfile.ZipFile(candidate) as z:
            have = {i.filename.encode("utf-8", "replace"): i.CRC for i in z.infolist()}
            same = sum(1 for n, crc in want.items() if have.get(n) == crc)
            if same < max(3, (len(want) + 1) // 2):
                return False
            return z.testzip() is None
    except Exception:
        return False


def find_intact_original(damage: dict, folder, names=None, skip=()) -> "str | None":
    """
    Navnet på en uskadd fil i `folder` som den skadde pakken er laget av, eller
    None. `names` er filene med riktig lengde (fra files_with_sizes) — uten
    den listes mappa her.
    """
    expected = damage.get("expected")
    if not expected:
        return None
    if names is None:
        names = files_with_sizes(folder, {expected}).get(expected, [])
    for name in list(names)[:25]:
        if name in skip:
            continue
        if is_intact_original(Path(folder) / name, damage):
            return name
    return None


# ── RTF ───────────────────────────────────────────────────────────────────────

_RTF_TOKEN = re.compile(rb"\\bin(\d+) ?|\\[\\{}]|[{}]")


def rtf_balance(path, max_bytes: int = 64 << 20) -> "tuple[int, int] | None":
    """
    (dybde ved filslutt, laveste dybde) for krøllparentesene i en RTF-fil, eller
    None når fila ikke er RTF (eller er for stor). En hel RTF-fil ender på
    dybde 0 og går aldri under 0.
    """
    try:
        if os.path.getsize(path) > max_bytes:
            return None
        data = Path(path).read_bytes()
    except OSError:
        return None
    if data[:5] != b"{\\rtf":
        return None
    depth = low = 0
    pos = 0
    while True:
        m = _RTF_TOKEN.search(data, pos)
        if m is None:
            break
        tok = m.group(0)
        pos = m.end()
        if tok == b"{":
            depth += 1
        elif tok == b"}":
            depth -= 1
            low = min(low, depth)
        elif m.group(1) is not None:
            pos += int(m.group(1))             # \binN: N byte rådata følger
    return depth, low


def rtf_problem(path) -> "str | None":
    """Årsak når RTF-strukturen er ubalansert, ellers None."""
    bal = rtf_balance(path)
    if bal is None:
        return None
    depth, low = bal
    if depth > 0:
        return (f"RTF-strukturen er skadet: {fmt.num(depth)} "
                f"gruppe{'r' if depth != 1 else ''} uten avslutning")
    if low < 0 or depth < 0:
        return "RTF-strukturen er skadet: avslutning uten tilhørende gruppe"
    return None
