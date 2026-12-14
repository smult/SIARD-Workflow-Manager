"""
siard_workflow/operations/xml_cleaner_operation.py

XmlCleanerOperation — rensning av tekstfelter i tableX.xml-filer.

Tilbyr avskruelig regler for rensing av paddet/redundant innhold i
tableX.xml.  Foreløpig én regel:

  - Padding-spaces: erstatt sekvenser av \\u0020 (SIARD-escaped space)
    med ett mellomrom i midten av tekstfelt, og fjern dem helt på
    slutten av tekstfelt (der de fungerer som padding).

Eksempler (\\u0020 vises i tableX.xml som de literale 6 tegnene \\,u,0,0,2,0):

  Før: <c13>Innkalling\\u0020\\u0020\\u0020\\u0020</c13>
  Etter: <c13>Innkalling</c13>

  Før: <c5>Hello\\u0020World</c5>
  Etter: <c5>Hello World</c5>

  Før: <c5>Hello\\u0020\\u0020\\u0020World</c5>
  Etter: <c5>Hello World</c5>

Operasjonen jobber på rå XML-bytes (regex-erstatning) for ytelse — siden
\\u0020 er ren ASCII kan det ikke kollidere med UTF-8-flerbytetegn eller
attributtinnhold (gyldig SIARD-XML har ikke literal "\\u0020" som
attributtverdi).
"""
from __future__ import annotations
from siard_workflow.core.fmt import num as _fnum

import concurrent.futures
import os
import re
import shutil
import tempfile
import threading
import zipfile
from pathlib import Path

from siard_workflow.core import xml_stream
from siard_workflow.core.atomic_write import AtomicFile
from siard_workflow.core.base_operation import BaseOperation


# ── Regex-mønstre ─────────────────────────────────────────────────────────────

# Trailing: ett eller flere   rett før lukke-tag </...>.
# Bruker bytes-regex så vi kan gjøre raskt søk i UTF-8-bytes uten dekoding.
_RE_TRAILING_PADDING = re.compile(rb"(?:\\u0020)+(?=</)")

# Inline: ett eller flere   et annet sted i tekstinnhold.
# Vi fanger generelt — kjøres ETTER trailing-fjerning så det som er igjen
# er kun "internt" innhold.
_RE_INLINE_PADDING = re.compile(rb"(?:\\u0020)+")


def _clean_padding_spaces(xml_bytes: bytes) -> tuple[bytes, int]:
    """
    Rens \\u0020-padding i tekstfelter.
    Returnerer (renset_bytes, antall_erstatninger).

    Strategi:
      1. Fjern trailing-sekvenser (rett før </tag>) helt.
      2. Kollaps gjenværende inline-sekvenser til ett vanlig mellomrom.

    Bruker `re.subn` med rene bytes-erstatninger (ingen Python-callback per
    match) — i ren C og dramatisk raskere enn callback-basert sub() for filer
    med mange matcher. En 100 MB-fil med 50 000+ matcher prosesseres på ms
    i stedet for sekunder.
    """
    cleaned, n_trailing = _RE_TRAILING_PADDING.subn(b"",  xml_bytes)
    cleaned, n_inline   = _RE_INLINE_PADDING.subn(b" ", cleaned)
    return cleaned, n_trailing + n_inline


_PAD = b"\\u0020"


def _hold_back(buf: bytes) -> int:
    """
    Hvor en bit må deles for at rensingen skal gi samme svar som over hele
    fila: alt før returverdien kan renses nå, resten venter på neste bit.

    Det som holdes tilbake er en padding-sekvens helt på slutten (vi vet ikke
    ennå om den fortsetter, eller om «</» følger), en påbegynt «\\u0020» og
    en avsluttende «<».
    """
    pos = len(buf)
    if buf.endswith(b"<"):
        pos -= 1
    else:
        for k in range(len(_PAD) - 1, 0, -1):
            if buf.endswith(_PAD[:k]):
                pos -= k
                break
    n = len(_PAD)
    while pos >= n and buf[pos - n:pos] == _PAD:
        pos -= n
    return pos


def clean_padding_file(path, dry_run: bool = False,
                       chunk_size: int = xml_stream.CHUNK_SIZE) -> tuple[int, int]:
    """
    Rens \\u0020-padding i én tableX.xml uten å ha hele fila i minnet.
    Returnerer (antall erstatninger, bytes spart) — samme tall og samme
    innhold som _clean_padding_spaces over hele filinnholdet.

    Fila leses i biter og skrives til en midlertidig fil som byttes inn i ett
    trinn. En fil uten padding leses bare gjennom og røres ikke.
    """
    path = Path(path)
    if not xml_stream.may_contain(path, needles=(_PAD,), chunk_size=chunk_size):
        return 0, 0

    totals = [0, 0]   # erstatninger, bytes spart

    def _run(write) -> None:
        carry = b""
        with open(path, "rb") as src:
            while True:
                block = src.read(chunk_size)
                if not block:
                    break
                buf = carry + block if carry else block
                cut = _hold_back(buf)
                carry = buf[cut:]
                if cut:
                    cleaned, n = _clean_padding_spaces(buf[:cut])
                    totals[0] += n
                    totals[1] += cut - len(cleaned)
                    write(cleaned)
            if carry:
                cleaned, n = _clean_padding_spaces(carry)
                totals[0] += n
                totals[1] += len(carry) - len(cleaned)
                write(cleaned)

    if dry_run:
        _run(lambda _data: None)
    else:
        with AtomicFile(path) as out:
            _run(out.write)
            out.commit = totals[0] > 0
    return totals[0], totals[1]


def _process_one_xml(args: tuple) -> tuple:
    """
    Worker-funksjon for parallell rensing. MÅ være modulnivå for at
    `ProcessPoolExecutor` skal kunne pickle den til subprosesser.

    args: (rel_sti, abs_path_str, dry_run)
    Returnerer (rel_sti, n_repl, bytes_saved, error_str_or_None).
    """
    rel_sti, abs_path_str, dry_run = args
    try:
        n_repl, saved = clean_padding_file(abs_path_str, dry_run=dry_run)
        return (rel_sti, n_repl, saved, None)
    except MemoryError:
        return (rel_sti, 0, 0, "for lite ledig minne")
    except Exception as exc:
        return (rel_sti, 0, 0, str(exc) or type(exc).__name__)


# ── Filsystem-iterator ────────────────────────────────────────────────────────

def _iter_table_xmls(extract_dir: Path):
    """Yield (relativ_sti_str, absolutt_sti) for alle tableX.xml under content/."""
    content_dir = extract_dir / "content"
    if not content_dir.is_dir():
        return
    for table_xml in content_dir.rglob("*.xml"):
        # Forventet sti: content/{schema}/{table}/{table}.xml
        # (sjekker stem == folder for å unngå XSD-filer eller andre xml-er)
        if table_xml.stem == table_xml.parent.name:
            yield str(table_xml.relative_to(extract_dir)), table_xml


# ── Operasjon ─────────────────────────────────────────────────────────────────

class XmlCleanerOperation(BaseOperation):
    """
    Renser tableX.xml-filer i SIARD-arkiver for paddet/redundant innhold.
    Kjøres etter Pakk ut SIARD og før Pakk sammen SIARD.
    """

    operation_id    = "xml_cleaner"
    label           = "XML-renser"
    category        = "Innhold"
    status          = 2
    produces_siard  = True
    requires_unpack = True
    modifies_content = True
    premis_event_type  = "Adjustment"
    premis_event_label = "XML-rensing"

    default_params = {
        "clean_padding_spaces": True,   #  -padding (SIARD-escape) renses
        "dry_run":              False,
    }

    @property
    def description(self) -> str:
        return ("Renser tekstfelter i tableX.xml: fjerner \\u0020-padding "
                "(SIARD-escaped mellomrom) på slutten av tekstfelter og "
                "kollapser inline-sekvenser til ett mellomrom.")

    # ── run ──────────────────────────────────────────────────────────────────

    def premis_should_record(self, result, ctx) -> bool:
        return bool(result.success) and result.data.get("padding_removed", 0) > 0

    def run(self, ctx) -> object:
        log = ctx.metadata.get("file_logger")
        pcb = ctx.metadata.get("progress_cb")

        def w(msg, lvl="info"):
            if log: log.log(msg, lvl)
            if pcb: pcb("log", msg=msg, level=lvl)

        def progress(event, **kw):
            if pcb: pcb(event, **kw)

        w("=" * 56)
        w("  XML-RENSER", "step")
        w("=" * 56)

        clean_padding = bool(self.params.get("clean_padding_spaces", True))
        dry_run       = bool(self.params.get("dry_run", False))

        if not clean_padding:
            w("  Ingen rensereregler aktivert — operasjonen er en no-op.", "info")
            progress("finish", stats={})
            return self._ok({}, "Ingen aktive renseregler")

        stats: dict = {
            "tables_scanned":   0,
            "tables_modified":  0,
            "padding_removed":  0,   # totalt antall  -sekvenser erstattet
            "bytes_saved":      0,
        }

        # ── Pipeline-modus: jobb direkte på utpakket filsystem ───────────────
        extract_dir = getattr(ctx, "extracted_path", None)
        if extract_dir and extract_dir.is_dir():
            w(f"  Pipeline-modus: bruker utpakket mappe {extract_dir}", "info")
            try:
                self._process_filesystem(extract_dir, stats, w, progress,
                                         dry_run=dry_run)
            except Exception as exc:
                import traceback as _tb
                w(f"  Feil: {exc}\n{_tb.format_exc()}", "feil")
                progress("finish", stats=stats)
                return self._fail(str(exc), stats)

            self._summary(w, stats, dry_run)
            progress("finish", stats=stats)
            self.produces_siard = False
            n_failed = len(stats.get("tables_unchecked") or [])
            return self._ok(stats,
                            f"{_fnum(stats['padding_removed'])} padding-sekvenser fjernet"
                            f", {_fnum(stats['bytes_saved'])} bytes spart"
                            + (f"; {n_failed} tabellfil(er) ble IKKE renset"
                               if n_failed else ""))

        # ── Standalone-modus: les inn SIARD, skriv ny SIARD ──────────────────
        self.produces_siard = True
        src_path = ctx.siard_path
        suffix   = "_xml_renset"
        dst_path = src_path.with_name(src_path.stem + suffix + src_path.suffix)
        c = 1
        while dst_path.exists():
            dst_path = src_path.with_name(
                src_path.stem + suffix + f"_{c}" + src_path.suffix)
            c += 1

        try:
            self._process_zip(src_path, dst_path, stats, w, progress,
                              dry_run=dry_run)
        except Exception as exc:
            import traceback as _tb
            w(f"  Feil: {exc}\n{_tb.format_exc()}", "feil")
            progress("finish", stats=stats)
            return self._fail(str(exc), stats)

        self._summary(w, stats, dry_run)
        if not dry_run:
            w(f"    Ny SIARD: {dst_path}", "ok")
        progress("finish", stats=stats)
        return self._ok(
            {**stats, "output_path": str(dst_path)},
            f"{_fnum(stats['padding_removed'])} padding-sekvenser fjernet"
            f", {_fnum(stats['bytes_saved'])} bytes spart")

    # ── Implementasjon ───────────────────────────────────────────────────────

    def _process_filesystem(self, extract_dir: Path, stats: dict,
                            w, progress, *, dry_run: bool) -> None:
        """
        Rens alle tableX.xml in-place i extract_dir.

        Hver tableX.xml prosesseres uavhengig — perfekt for parallellisering.
        Vi bruker ProcessPoolExecutor i stedet for ThreadPoolExecutor fordi
        Python's regex-modul ikke slipper GIL: tråder gir ingen reell CPU-
        parallellisme for bytes-regex på store filer. Med separate prosesser
        får hver worker sin egen GIL og full CPU-utnyttelse.
        """
        tables = list(_iter_table_xmls(extract_dir))
        if not tables:
            w("  Ingen tableX.xml-filer funnet under content/.", "info")
            return

        # Antall workers — hent fra global config, cap ved cpu_count og
        # antall filer for å unngå degenerert pool.
        try:
            from settings import get_config
            cfg_workers = int(get_config("max_workers", 4) or 4)
        except Exception:
            cfg_workers = 4
        max_w = max(1, min(cfg_workers, os.cpu_count() or 4, len(tables)))

        # For svært små filsett: hopp over prosess-pool (startup-overhead
        # ~100-500 ms per prosess på Windows). Kjør sekvensielt.
        if len(tables) <= 4 or max_w == 1:
            self._process_sequential(tables, stats, w, progress,
                                     dry_run=dry_run)
            return

        progress("phase", phase=1, total_phases=1,
                 label=f"Renser {len(tables)} tableX.xml-filer "
                       f"({max_w} parallelle prosesser)")
        w(f"  Starter parallell rensing av {len(tables)} tableX.xml-filer "
          f"på {max_w} worker-prosesser ...", "info")

        # Bygg argumenter (kun picklable objekter: str + bool). Største fil
        # først: de tar lengst tid, og da holder ikke én stor tabell igjen
        # resten til slutt.
        def _size(ap) -> int:
            try:
                return ap.stat().st_size
            except OSError:
                return 0
        tables = sorted(tables, key=lambda t: -_size(t[1]))
        worker_args = [(rs, str(ap), dry_run) for rs, ap in tables]

        n_done = 0
        try:
            with concurrent.futures.ProcessPoolExecutor(
                    max_workers=max_w) as pool:
                # Resultatene tas imot etter hvert som tabellene blir ferdige,
                # så loggen og fremdriftslinja følger med underveis
                futures = [pool.submit(_process_one_xml, a) for a in worker_args]
                for fut in concurrent.futures.as_completed(futures):
                    rel_sti, n_repl, saved, err = fut.result()
                    n_done += 1
                    stats["tables_scanned"] += 1
                    if err is not None:
                        self._note_failure(stats, w, rel_sti, err)
                    elif n_repl > 0:
                        stats["tables_modified"] += 1
                        stats["padding_removed"] += n_repl
                        stats["bytes_saved"]     += saved
                        w(f"    {rel_sti}: {_fnum(n_repl)} sekvenser, "
                          f"{_fnum(saved)} bytes spart", "info")
                    progress("phase_progress",
                             done=n_done, total=len(tables))
        except Exception as exc:
            # Hvis ProcessPoolExecutor feiler (f.eks. pickling-feil),
            # fall tilbake til sekvensiell prosessering.
            w(f"  Parallell pool feilet ({exc}) — fortsetter sekvensielt.",
              "warn")
            self._process_sequential(tables, stats, w, progress,
                                     dry_run=dry_run, start_n=n_done)
            return

        progress("phase_done")

    @staticmethod
    def _note_failure(stats: dict, w, rel_sti: str, err: str) -> None:
        """
        En tabellfil som ikke lot seg rense: meldes som feil og føres opp, så
        den vises som avvik i sluttsammendraget og kjørerapporten.
        """
        sti = str(rel_sti).replace("\\", "/")
        w(f"    [FEIL] {sti}: {err} — tabellen er IKKE renset", "feil")
        stats.setdefault("tables_unchecked", []).append(
            f"{sti}: \\u0020-padding ble ikke renset ({err})")

    def _process_sequential(self, tables: list, stats: dict, w, progress,
                            *, dry_run: bool, start_n: int = 0) -> None:
        """Sekvensiell fallback / liten-filsett-prosessering."""
        progress("phase", phase=1, total_phases=1,
                 label=f"Renser {len(tables)} tableX.xml-filer (sekvensiell)")
        if start_n == 0:
            w(f"  Starter sekvensiell rensing av {len(tables)} tableX.xml-filer ...",
              "info")
        n_done = start_n
        for rel_sti, abs_path in tables:
            rs, n_repl, saved, err = _process_one_xml(
                (rel_sti, str(abs_path), dry_run))
            n_done += 1
            stats["tables_scanned"] += 1
            if err is not None:
                self._note_failure(stats, w, rs, err)
            elif n_repl > 0:
                stats["tables_modified"] += 1
                stats["padding_removed"] += n_repl
                stats["bytes_saved"]     += saved
                w(f"    {rs}: {_fnum(n_repl)} sekvenser, "
                  f"{_fnum(saved)} bytes spart", "info")
            progress("phase_progress", done=n_done, total=len(tables))
        progress("phase_done")

    def _process_zip(self, src_path: Path, dst_path: Path, stats: dict,
                     w, progress, *, dry_run: bool) -> None:
        """Les SIARD-ZIP, skriv ny ZIP med rensede tableX.xml."""
        with zipfile.ZipFile(src_path, "r", allowZip64=True) as zin:
            # Identifiser alle tableX.xml (content/{schema}/{table}/{table}.xml)
            table_xml_names = set()
            for name in zin.namelist():
                parts = name.split("/")
                # content/schemaN/tableM/tableM.xml — siste to like stems
                if (len(parts) >= 3 and parts[0] == "content"
                        and parts[-1].endswith(".xml")):
                    stem_parent = parts[-2]
                    stem_file   = parts[-1][:-len(".xml")]
                    if stem_parent == stem_file:
                        table_xml_names.add(name)

            progress("phase", phase=1, total_phases=1,
                     label=f"Renser {len(table_xml_names)} tableX.xml-filer")

            if dry_run:
                # Bare tell og rapporter — ikke skriv ny SIARD
                for name in table_xml_names:
                    stats["tables_scanned"] += 1
                    src_bytes = zin.read(name)
                    cleaned, n_repl = _clean_padding_spaces(src_bytes)
                    if n_repl == 0:
                        continue
                    stats["tables_modified"] += 1
                    stats["padding_removed"] += n_repl
                    stats["bytes_saved"]     += len(src_bytes) - len(cleaned)
                    w(f"    {name}: {_fnum(n_repl)} sekvenser, "
                      f"{_fnum(len(src_bytes) - len(cleaned))} bytes (dry-run)",
                      "info")
                progress("phase_done")
                return

            # Skriv ny SIARD med rensede tableX.xml
            from siard_workflow.core.siard_format import (
                get_zip_compresslevel as _get_lvl,
                get_smart_skip_enabled as _get_skip,
                is_precompressed_bytes as _is_pre,
            )
            _level     = _get_lvl()
            _smartskip = _get_skip()
            _compress  = zipfile.ZIP_STORED if _level == 0 else zipfile.ZIP_DEFLATED
            _comp_lvl  = _level if _level > 0 else None

            tmp_fd, tmp_name = tempfile.mkstemp(suffix=".siard")
            import os as _os
            _os.close(tmp_fd)
            tmp_path = Path(tmp_name)
            try:
                with zipfile.ZipFile(tmp_path, "w",
                                     compression=_compress,
                                     allowZip64=True,
                                     compresslevel=_comp_lvl) as zout:
                    n_done = 0
                    for info in zin.infolist():
                        data = zin.read(info.filename)
                        if info.filename in table_xml_names:
                            stats["tables_scanned"] += 1
                            cleaned, n_repl = _clean_padding_spaces(data)
                            if n_repl > 0:
                                stats["tables_modified"] += 1
                                stats["padding_removed"] += n_repl
                                stats["bytes_saved"]     += len(data) - len(cleaned)
                                w(f"    {info.filename}: {_fnum(n_repl)} sekvenser, "
                                  f"{_fnum(len(data) - len(cleaned))} bytes spart",
                                  "info")
                                data = cleaned
                            n_done += 1
                            progress("phase_progress",
                                     done=n_done, total=len(table_xml_names))
                        # Bestem compress_type per fil:
                        # - level=0 → STORED for alle
                        # - level>0 + smart-skip + magic-match → STORED for denne
                        # - ellers → bruk valgt level (arvet fra ZipFile)
                        if (_level > 0 and _smartskip
                                and _is_pre(data[:16])):
                            info.compress_type = zipfile.ZIP_STORED
                        else:
                            info.compress_type = _compress
                        zout.writestr(info, data)

                shutil.move(str(tmp_path), str(dst_path))
            finally:
                try:
                    tmp_path.unlink(missing_ok=True)
                except Exception:
                    pass

            progress("phase_done")

    # ── Oppsummering ─────────────────────────────────────────────────────────

    def _summary(self, w, stats: dict, dry_run: bool) -> None:
        w("  OPPSUMMERING:", "step")
        labels = {
            "tables_scanned":  "Tabeller skannet",
            "tables_modified": "Tabeller endret",
            "padding_removed": "\\u0020-sekvenser fjernet",
            "bytes_saved":     "Bytes spart",
        }
        for k in ("tables_scanned", "tables_modified",
                  "padding_removed", "bytes_saved"):
            v = stats.get(k, 0)
            w(f"    {labels[k]:<28} {_fnum(v)}", "info")
        failed = stats.get("tables_unchecked") or []
        if failed:
            w(f"  AVVIK: {len(failed)} tabellfil(er) ble ikke renset og må "
              f"følges opp:", "feil")
            for note in failed:
                w(f"    • {note}", "feil")
        if dry_run:
            w("    (TØRKJØRING — ingen filer skrevet)", "warn")
        w("=" * 56)
