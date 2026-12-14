"""
Raskere gjennomlesing av store tableX.xml — samme svar som før.

Bakgrunn (Kristiansand HsPro, kjøring 9.–10. desember 2026, 30 GB tabellfiler
med én liten celle per linje):
  • forhåndssjekken for inline-innhold brukte 2 t 27 min og fant ingenting
    (XML-parseren går på ca. 4 MB/s på slike filer)
  • lesingen av filtype fra tabellene sto stille i 39 min
  • referanseoppdateringen i «Standardiser filendelser» sto stille i 30 min
    og skrev alle 231 tabellfiler på nytt, også de uten filreferanser
  • XML-renseren ga MemoryError på to tabeller, og steget ble likevel «OK»

Verifiserer:
  1. may_contain svarer aldri False når det den leter etter finnes, uansett
     hvor bitgrensene faller.
  2. Forhåndssjekken for inline-innhold gir samme svar med grovsorteringen
     som uten, og grovsorteringen avgjør tabeller uten inline-innhold alene.
  3. Filtype-lesingen gir samme svar som linje-for-linje-varianten.
  4. Referanseoppdateringen gir samme fil som linje-for-linje-varianten, og
     rører ikke tabeller uten filreferanser.
  5. XML-renseren gir samme innhold og samme tall når fila leses i biter,
     og en tabell som feiler gir avvik i sammendrag og rapport.

Alt er syntetisk. Kjør:  python -X utf8 tests/test_table_scan_speed.py
"""
from __future__ import annotations

import random
import re
import sys
import tempfile
import time
from pathlib import Path, PurePosixPath

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from siard_workflow.core import xml_stream
from siard_workflow.operations import blob_convert_operation as bco
from siard_workflow.operations import standardize_ext_operation as seo
from siard_workflow.operations import xml_cleaner_operation as xco
from siard_workflow.operations.blob_convert_operation import BlobConvertOperation

_HEAD = (b'<?xml version="1.0" encoding="UTF-8"?>\n'
         b'<table xmlns="http://www.bar.admin.ch/xmlns/siard/2/table.xsd">\n')
_TAIL = b'</table>\n'
_CHUNKS = (1, 2, 3, 5, 7, 16, 31, 64, 257, 4096)


def _ok(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)
    print(f"  ✓ {msg}")


class _Log:
    def __init__(self):
        self.lines: list = []

    def __call__(self, msg, lvl="info"):
        self.lines.append((lvl, msg))

    def has(self, lvl: str, text: str) -> bool:
        return any(l == lvl and text in m for l, m in self.lines)


def _table(rows: list, per_line: bool = True) -> bytes:
    """rows: liste av lister med celler (bytes). Én celle per linje som i de
    ekte uttrekkene, eller hele raden på én linje."""
    sep = b"\n" if per_line else b""
    body = b"".join(b"<row>" + sep + sep.join(r) + sep + b"</row>\n" for r in rows)
    return _HEAD + body + _TAIL


def _plain_rows(n: int, with_ref: bool = True) -> list:
    rows = []
    for i in range(n):
        r = [b"<c1>%d</c1>" % i, b"<c2>Tekst med noen ord</c2>",
             b"<c3>2004-03-05T12:00:00Z</c3>"]
        if with_ref:
            r.append(b'<c8 file="record%d.bin" length="12"/>' % i)
        rows.append(r)
    return rows


# ── 1. may_contain ───────────────────────────────────────────────────────────

def test_may_contain(tmp: Path) -> None:
    print("\n[1] may_contain: False er sikkert, uansett bitgrenser")
    data = _table(_plain_rows(30))
    f = tmp / "mc.xml"
    f.write_bytes(data)

    for cs in _CHUNKS:
        assert not xml_stream.may_contain(f, needles=(b"rtf1", b"<blob"), chunk_size=cs)
        assert xml_stream.may_contain(f, needles=(b"record29.bin",), chunk_size=cs)
        assert xml_stream.may_contain(f, needles=(b"RECORD0.BIN",), chunk_size=cs)
        assert xml_stream.may_contain(data, needles=(b"</table>",), chunk_size=cs)
        assert not xml_stream.may_contain(data, needles=(b"finnes-ikke",), chunk_size=cs)
    _ok(True, f"delstrenger finnes over bitgrenser for {len(_CHUNKS)} bitstørrelser, "
              f"fra fil og fra bytes, uavhengig av store/små bokstaver")

    # gates: uten treff på en port hoppes søket over — svaret er det samme
    for cs in _CHUNKS:
        assert xml_stream.may_contain(f, needles=(b"record7.bin",),
                                      gates=(b"record",), chunk_size=cs)
        assert not xml_stream.may_contain(f, needles=(b"<blob",),
                                          gates=(b"lob",), chunk_size=cs)
    _ok(True, "porter («gates») endrer ikke svaret")

    # Starttagger: selvlukkende og eksterne referanser teller ikke
    tag_re = re.compile(rb"[<:]c(?:8)(?=[\s>])")
    for cs in _CHUNKS:
        assert not xml_stream.may_contain(
            f, start_tag_re=tag_re, accept_tag=bco._lob_cell_may_have_text,
            chunk_size=cs)
    data2 = data.replace(b'<c8 file="record17.bin" length="12"/>',
                         b'<c8 length="12">48656c6c6f</c8>')
    f2 = tmp / "mc2.xml"
    f2.write_bytes(data2)
    for cs in _CHUNKS:
        assert xml_stream.may_contain(
            f2, start_tag_re=tag_re, accept_tag=bco._lob_cell_may_have_text,
            chunk_size=cs)
    _ok(True, "starttagg delt over bitgrenser blir vurdert som én tagg")

    # En tagg som aldri avsluttes gir «kanskje», ikke False
    f3 = tmp / "mc3.xml"
    f3.write_bytes(_HEAD + b"<row><c8 " + b"x" * (xml_stream._MAX_CARRY + 500))
    _ok(xml_stream.may_contain(f3, start_tag_re=tag_re, chunk_size=4096),
        "starttagg uten slutt gir «kanskje» (bufferen vokser ikke uten grense)")

    # UTF-16: bytesøk er ikke til å stole på → «kanskje»
    f4 = tmp / "mc4.xml"
    f4.write_bytes('<?xml version="1.0" encoding="UTF-16"?><table/>'.encode("utf-16"))
    _ok(xml_stream.may_contain(f4, needles=(b"finnes-ikke",)),
        "UTF-16-fil gir «kanskje» i stedet for et svar bytesøket ikke kan gi")
    _ok(xml_stream.is_ascii_compatible(_HEAD)
        and xml_stream.is_ascii_compatible(b'<?xml version="1.0" encoding="ISO-8859-1"?>')
        and xml_stream.is_ascii_compatible(b"<table>")
        and not xml_stream.is_ascii_compatible(
            b'<?xml version="1.0" encoding="UTF-16"?>'),
        "tegnkodingen leses fra XML-deklarasjonen")

    ticks: list = []
    xml_stream.may_contain(f, needles=(b"finnes-ikke",), chunk_size=64,
                           tick=ticks.append)
    _ok(ticks and ticks == sorted(ticks) and ticks[-1] == len(data),
        "fremdrift meldes for hver bit, til og med siste byte")


# ── 2. Forhåndssjekken for inline-innhold ────────────────────────────────────

def _inline_cases() -> list:
    """(navn, innhold, lob_col_map) — med og uten inline-innhold."""
    rtf_esc = b"{\\u005crtf1\\u005cansi Hei}"
    cases = []

    def add(name, rows, lob=None, per_line=True):
        cases.append((name, _table(rows, per_line), lob or {}))

    add("bare eksterne referanser", _plain_rows(40))
    add("bare eksterne referanser, rad på én linje", _plain_rows(40), per_line=False)
    add("ingen LOB i det hele tatt", _plain_rows(40, with_ref=False))
    add("LOB-kolonne, bare eksterne", _plain_rows(40), lob={8: "lob8"})
    add("LOB-kolonne, tom selvlukkende celle",
        _plain_rows(5) + [[b"<c1>9</c1>", b"<c8/>"]], lob={8: "lob8"})
    add("LOB-kolonne, tom celle med start- og slutt-tagg",
        _plain_rows(5) + [[b"<c1>9</c1>", b"<c8></c8>"]], lob={8: "lob8"})
    add("LOB-kolonne, ekstern referanse med slutt-tagg",
        _plain_rows(5) + [[b'<c8 file="record9.bin" length="3"></c8>']],
        lob={8: "lob8"})
    add("ordet lob i mappenavn",
        [[b'<c8 file="lob8/record%d.bin" length="3"/>' % i] for i in range(20)])
    add("tekst som nevner blob og clob uten tagg",
        _plain_rows(5) + [[b"<c2>en blob og en clob i teksten</c2>"]])

    add("SIARD 1.0-tagg <blob>", _plain_rows(5) + [[b"<blob>48656c6c6f</blob>"]])
    add("SIARD 1.0-tagg <nclob>", _plain_rows(5) + [[b"<nclob>Hei</nclob>"]])
    add("SIARD 1.0-tagg <BLOBVALUE>",
        _plain_rows(5) + [[b"<BLOBVALUE>48656c6c6f</BLOBVALUE>"]])
    add("SIARD 1.0-tagg <characterLargeObject>",
        _plain_rows(5) + [[b"<characterLargeObject>Hei</characterLargeObject>"]])
    add("LOB-kolonne med inline-tekst",
        _plain_rows(5) + [[b"<c1>9</c1>", b"<c8>48656c6c6f</c8>"]], lob={8: "lob8"})
    add("LOB-kolonne med inline-tekst og attributt",
        _plain_rows(5) + [[b'<c8 length="5">48656c6c6f</c8>']], lob={8: "lob8"})
    add("LOB-kolonne med tom file-attributt og tekst",
        _plain_rows(5) + [[b'<c8 file="">48656c6c6f</c8>']], lob={8: "lob8"})
    add("LOB-kolonne med FILE= (store bokstaver) og tekst",
        _plain_rows(5) + [[b'<c8 FILE="record1.bin">48656c6c6f</c8>']], lob={8: "lob8"})
    add("LOB-kolonne c12, ikke c1",
        _plain_rows(5) + [[b"<c12>48656c6c6f</c12>"]], lob={12: "lob12"})
    add("LOB-kolonne c1 — c12 teller ikke",
        [[b"<c12>48656c6c6f</c12>"], [b'<c1 file="record0.bin"/>']], lob={1: "lob1"})
    add("inline RTF (escapet)", _plain_rows(5) + [[b"<c2>" + rtf_esc + b"</c2>"]])
    add("inline RTF (store bokstaver)",
        _plain_rows(5) + [[b"<c2>{\\U005CRTF1 Hei og enda litt tekst}</c2>"]])
    add("inline RTF (uescapet)",
        _plain_rows(5) + [[b"<c2>{\\rtf1\\ansi Hei og enda litt tekst}</c2>"]])
    add("ordet rtf1 i vanlig tekst",
        _plain_rows(5) + [[b"<c2>filen het notat.rtf1 den gangen</c2>"]])
    return cases


def test_inline_precheck(tmp: Path) -> None:
    print("\n[2] Forhåndssjekken for inline-innhold: samme svar, uten parsing")
    cases = _inline_cases()
    real_prefilter = bco._may_have_inline

    exact: dict = {}
    bco._may_have_inline = lambda *a, **k: True     # bare den nøyaktige sjekken
    try:
        for name, data, lob in cases:
            exact[name] = BlobConvertOperation._has_inline_candidates(data, lob)
    finally:
        bco._may_have_inline = real_prefilter
    n_true = sum(1 for v in exact.values() if v)
    _ok(0 < n_true < len(cases),
        f"{len(cases)} tilfeller: {n_true} med inline-innhold, "
        f"{len(cases) - n_true} uten")

    decided = 0
    for name, data, lob in cases:
        f = tmp / "case.xml"
        f.write_bytes(data)
        for src in (data, f):
            got = BlobConvertOperation._has_inline_candidates(src, lob)
            assert got == exact[name], f"{name}: {got} != {exact[name]}"
        for cs in _CHUNKS:
            maybe = real_prefilter(f, lob, chunk_size=cs)
            # False fra grovsorteringen må aldri skjule et funn
            assert maybe or not exact[name], f"{name}: skjult funn (bit {cs})"
        if not real_prefilter(f, lob):
            decided += 1
    _ok(True, "svaret er det samme med og uten grovsortering, fra fil og fra bytes")
    _ok(True, f"grovsorteringen skjuler aldri et funn ({len(_CHUNKS)} bitstørrelser)")
    n_false = len(cases) - n_true
    _ok(decided >= n_false - 2,
        f"{decided} av {n_false} tabeller uten inline-innhold avgjøres uten parsing")

    # Parseren kalles ikke når grovsorteringen sier nei
    calls = []
    real_iterparse = bco.ET.iterparse

    def _spy(*a, **k):
        calls.append(1)
        return real_iterparse(*a, **k)
    bco.ET.iterparse = _spy
    try:
        f = tmp / "stor.xml"
        f.write_bytes(_table(_plain_rows(2000)))
        res = BlobConvertOperation._has_inline_candidates(f, {8: "lob8"})
    finally:
        bco.ET.iterparse = real_iterparse
    _ok(res is False and not calls,
        "tabell med bare eksterne referanser: XML-parseren startes ikke")

    # Fremdrift også fra grovsorteringen
    ticks: list = []
    BlobConvertOperation._has_inline_candidates(f, {}, tick=ticks.append)
    _ok(bool(ticks) and ticks[-1] == f.stat().st_size,
        "fremdrift meldes mens fila leses")

    # Fila kan byttes ut etterpå (ingen åpne håndtak)
    f.replace(tmp / "flyttet.xml")
    _ok((tmp / "flyttet.xml").exists(), "fila holdes ikke åpen etter sjekken")

    # Hastighet på en fil formet som de ekte (én liten celle per linje)
    big = tmp / "fart.xml"
    row = [b"<c%d>%d</c%d>" % (c, c * 37, c) for c in range(1, 60)]
    row.append(b'<c60 file="record1.bin" length="12"/>')
    big.write_bytes(_table([row] * 20000))
    mb = big.stat().st_size / 1024 / 1024
    t0 = time.perf_counter()
    assert BlobConvertOperation._has_inline_candidates(big, {}) is False
    t_new = time.perf_counter() - t0
    bco._may_have_inline = lambda *a, **k: True
    try:
        t0 = time.perf_counter()
        assert BlobConvertOperation._has_inline_candidates(big, {}) is False
        t_old = time.perf_counter() - t0
    finally:
        bco._may_have_inline = real_prefilter
    _ok(t_new * 5 < t_old,
        f"{mb:.0f} MB: {t_new:.2f} s med grovsortering mot {t_old:.1f} s med "
        f"parsing ({t_old / max(t_new, 1e-6):.0f}× raskere)")


# ── 3. Filtype fra tabellen ──────────────────────────────────────────────────

def _old_type_hints(xml_path: Path, table_blob_list: list) -> dict:
    """Linje-for-linje-varianten som ble brukt før (referanse)."""
    type_map = {"RTF": "rtf", "DOC": "doc", "DOCX": "docx", "PDF": "pdf",
                "XLS": "xls", "XLSX": "xlsx", "PPT": "ppt", "PPTX": "pptx",
                "TXT": "txt", "HTML": "html", "HTM": "html", "XML": "xml",
                "ODT": "odt", "ODS": "ods", "ODP": "odp", "MSG": "msg",
                "EML": "eml", "TIFF": "tiff", "TIF": "tiff", "JPG": "jpg",
                "JPEG": "jpg", "PNG": "png", "BMP": "bmp", "GIF": "gif",
                "ZIP": "zip", "CSV": "csv"}
    names = {PurePosixPath(p).name for p in table_blob_list}
    result: dict = {}
    row_buf: list = []
    in_row = False
    with open(xml_path, "rb") as f:
        for line in f:
            if b"<row>" in line or b"<row " in line:
                in_row = True
                row_buf = [line]
            elif in_row:
                row_buf.append(line)
            if in_row and b"</row>" in line:
                in_row = False
                row_bytes = b"".join(row_buf)
                file_matches = re.findall(rb'file="([^"]+)"', row_bytes)
                if not file_matches:
                    continue
                row_type = ""
                for tv in re.findall(rb'<c\d+>([A-Za-z]{2,8})</c\d+>', row_bytes):
                    tv_up = tv.decode("utf-8", errors="ignore").strip().upper()
                    if tv_up in type_map:
                        row_type = type_map[tv_up]
                        break
                if not row_type:
                    continue
                for fname_b in file_matches:
                    base = PurePosixPath(fname_b.decode("utf-8", errors="ignore")).name
                    if base in names:
                        result[base] = row_type
    return result


def test_type_hints(tmp: Path) -> None:
    print("\n[3] Filtype fra tabellen: samme svar som linje for linje")
    rnd = random.Random(7)
    types = [b"RTF", b"doc", b"Pdf", b"UKJENT", b"", b"TXT", b"xlsx", b"Notat"]
    rows = []
    blobs = []
    for i in range(400):
        r = [b"<c1>%d</c1>" % i]
        t = rnd.choice(types)
        if t:
            r.append(b"<c2>" + t + b"</c2>")
        if rnd.random() < 0.7:
            name = b"record%d.bin" % i
            ref = name if rnd.random() < 0.5 else b"lob4/" + name
            r.append(b'<c4 file="' + ref + b'" length="9"/>')
            if rnd.random() < 0.9:
                blobs.append("content/schema0/table1/lob4/" + name.decode())
        if rnd.random() < 0.2:
            r.append(b"<c5>PDF</c5>")
        rows.append(r)

    saved = xml_stream.CHUNK_SIZE
    try:
        for per_line in (True, False):
            data = _table(rows, per_line)
            # Kommentar mellom radene (som advarselen om manglende fil)
            data = data.replace(
                b"</row>\n<row>",
                b'</row>\n<!-- ADVARSEL: file="record3.bin" finnes ikke -->\n<row>', 3)
            f = tmp / "hints.xml"
            f.write_bytes(data)
            want = _old_type_hints(f, blobs)
            assert want, "testdata uten hint"
            for cs in (64, 257, 1000, 4096, saved):
                xml_stream.CHUNK_SIZE = cs
                got = bco._build_type_hints_from_xml(f, blobs)
                assert got == want, f"bit {cs}, per_line={per_line}"
            _ok(True, f"{len(want)} hint, like for 5 bitstørrelser "
                      f"({'én celle per linje' if per_line else 'én rad per linje'})")
    finally:
        xml_stream.CHUNK_SIZE = saved

    _ok(bco._build_type_hints_from_xml(tmp / "finnes-ikke.xml", []) == {}
        and bco._build_lob_type_col_map(tmp / "finnes-ikke.xml", []) == {},
        "tabell uten LOB-filer leses ikke")
    ticks: list = []
    bco._build_type_hints_from_xml(f, blobs, tick=ticks.append)
    _ok(bool(ticks) and ticks[-1] == f.stat().st_size, "fremdrift meldes underveis")


# ── 4. Referanseoppdateringen i «Standardiser filendelser» ───────────────────

def _old_patch_xml_file(xml_file: Path, rename_map_bytes: dict) -> tuple:
    """Linje-for-linje-varianten som ble brukt før (referanse)."""
    out = []
    updates = 0
    with open(xml_file, "rb") as src:
        for line in src:
            if b"file" in line or b"href" in line:
                new_line = seo._patch_xml_line(line, rename_map_bytes)
                if new_line is not line and new_line != line:
                    updates += 1
                    line = new_line
            out.append(line)
    return b"".join(out), updates


def test_standardize_refs(tmp: Path) -> None:
    print("\n[4] Referanseoppdateringen: samme fil som linje for linje")
    rnd = random.Random(11)
    rename = {}
    rows = []
    for i in range(300):
        r = [b"<c1>%d</c1>" % i, b"<c2>en profile og et href i teksten</c2>"]
        old = b"dok%d.dat" % i
        if rnd.random() < 0.6:
            rename[old] = (b"record%d.bin" % i,
                           "omdøpt fra %s" % old.decode() if rnd.random() < 0.5 else "")
        kind = rnd.random()
        if kind < 0.5:
            r.append(b'<c4 file="' + old + b'" length="9"/>')
        elif kind < 0.7:
            r.append(b"<c4 file='content/schema0/table1/lob4/" + old + b"' length='9'/>")
        elif kind < 0.8:
            r.append(b'<c4 fileName="' + old + b'"/><c5 href="' + old + b'"/>')
        elif kind < 0.85:
            r.append(b'<c4 file="' + old)          # uavsluttet verdi på linja
            r.append(b'" length="9"/>')
        rows.append(r)

    log = _Log()
    saved = xml_stream.CHUNK_SIZE
    try:
        for per_line in (True, False):
            for ending in (b"\n", b"\r\n"):
                data = _table(rows, per_line).replace(b"\n", ending)
                if ending == b"\r\n":
                    data = data.rstrip(b"\r\n")     # siste linje uten linjeskift
                ref = tmp / "ref.xml"
                ref.write_bytes(data)
                want, want_n = _old_patch_xml_file(ref, rename)
                assert want_n > 0 and want != data
                for cs in (17, 64, 257, 4096, saved):
                    xml_stream.CHUNK_SIZE = cs
                    f = tmp / "patch.xml"
                    f.write_bytes(data)
                    read = []
                    n = seo.StandardizeExtOperation._patch_xml_file(
                        f, rename, log, on_bytes=read.append)
                    assert n == want_n, f"antall {n} != {want_n} (bit {cs})"
                    assert f.read_bytes() == want, f"innhold avviker (bit {cs})"
                    assert sum(read) == len(data), "fremdriften teller ikke hele fila"
        _ok(True, "samme innhold og samme antall for 5 bitstørrelser, LF og CRLF, "
                  "én celle per linje og én rad per linje")
    finally:
        xml_stream.CHUNK_SIZE = saved
    _ok(not log.lines, "ingen feilmeldinger")

    # Tabell uten filreferanser: leses, men skrives ikke på nytt
    f = tmp / "uten.xml"
    f.write_bytes(_table(_plain_rows(200, with_ref=False)))
    before = f.stat()
    read = []
    n = seo.StandardizeExtOperation._patch_xml_file(f, rename, log,
                                                    on_bytes=read.append)
    after = f.stat()
    _ok(n == 0 and after.st_mtime_ns == before.st_mtime_ns
        and sum(read) == before.st_size,
        "tabell uten filreferanser røres ikke, og fremdriften teller hele fila")

    # Referanser som ikke skal omdøpes: fila står urørt
    f = tmp / "andre.xml"
    f.write_bytes(_table(_plain_rows(50)))
    before = f.stat()
    n = seo.StandardizeExtOperation._patch_xml_file(f, rename, log)
    _ok(n == 0 and f.stat().st_mtime_ns == before.st_mtime_ns
        and not list(tmp.glob("*.tmp_stdext")),
        "tabell der ingen referanse skal endres står urørt, uten midlertidig fil")

    # Logglinje i minuttet fra fremdriften
    lines: list = []
    pp = seo._PhaseProgress(lambda *a, **k: None, 1000, log=lines.append,
                            what="Oppdaterer filreferanser")
    pp._last_log -= 61
    pp.add(400)
    pp.add(100)
    _ok(len(lines) == 1 and "40 %" in lines[0] and "Oppdaterer filreferanser" in lines[0],
        "fremdriften gir en logglinje i minuttet, ikke for hver bit")


# ── 5. XML-renseren ──────────────────────────────────────────────────────────

def test_xml_cleaner(tmp: Path) -> None:
    print("\n[5] XML-renseren: i biter, samme resultat, feil gir avvik")
    P = xco._PAD
    rnd = random.Random(3)
    pieces = [P, P * 2, P * 7, b"</c1>", b"<c1>", b"tekst", b"<", b"</", b"\\", b"\\u",
              b"\\u00", b"\\u002", b"\\u0021", b"\\u00e5", b"\\\\", b"u0020", b" ",
              b"\n", b"</row>\n<row>", P + b"</c2>", P + b"<c2>", P * 3 + b"x"]
    datasets = [
        b"<c1>Innkalling" + P * 4 + b"</c1>",
        b"<c5>Hello" + P + b"World</c5>",
        b"<c5>Hello" + P * 3 + b"World</c5>" + P,
        P * 40 + b"</c1>" + P * 40,
        b"<c1>" + P * 5 + b"<" + P * 5 + b"</c1>" + P[:3],
        b"ingen padding her",
        b"",
    ]
    for _ in range(40):
        datasets.append(b"".join(rnd.choice(pieces) for _ in range(rnd.randint(5, 80))))

    n_checked = 0
    for data in datasets:
        want, want_n = xco._clean_padding_spaces(data)
        for cs in (1, 2, 3, 5, 6, 7, 11, 13, 64, 4096):
            f = tmp / "clean.xml"
            f.write_bytes(data)
            n, saved_b = xco.clean_padding_file(f, chunk_size=cs)
            assert n == want_n, f"antall {n} != {want_n} (bit {cs}): {data[:60]!r}"
            assert f.read_bytes() == want, f"innhold avviker (bit {cs}): {data[:60]!r}"
            assert saved_b == len(data) - len(want)
            n_checked += 1
    _ok(True, f"{len(datasets)} datasett × 10 bitstørrelser gir samme innhold, "
              f"samme antall og samme innsparing ({n_checked} sammenligninger)")
    _ok(not list(tmp.glob("*.tmp_write")), "ingen midlertidige filer ligger igjen")

    # Uten padding: fila røres ikke
    f = tmp / "ren.xml"
    f.write_bytes(_table(_plain_rows(100)))
    before = f.stat().st_mtime_ns
    _ok(xco.clean_padding_file(f) == (0, 0) and f.stat().st_mtime_ns == before,
        "tabell uten padding røres ikke")

    # Tørrkjøring teller uten å skrive
    data = b"<c1>Innkalling" + P * 4 + b"</c1>"
    f.write_bytes(data)
    _ok(xco.clean_padding_file(f, dry_run=True) == (1, 24) and f.read_bytes() == data,
        "tørrkjøring teller uten å endre fila")

    # Arbeidsfunksjonen: feil kommer tilbake som tekst
    rel, n, s, err = xco._process_one_xml(("content/s/t/t.xml", str(tmp / "mangler.xml"), False))
    _ok(n == 0 and err, "lesefeil meldes tilbake med årsak")
    real = xco.clean_padding_file

    def _boom(*a, **k):
        raise MemoryError()
    xco.clean_padding_file = _boom
    try:
        _r, _n, _s, err = xco._process_one_xml(("x", str(f), False))
    finally:
        xco.clean_padding_file = real
    _ok(err == "for lite ledig minne", "for lite minne meldes i klartekst")

    # Hele steget på en liten utpakket mappe, med én tabell som ikke kan leses
    root = tmp / "uttrekk"
    for i in (1, 2, 3):
        d = root / "content" / "schema0" / f"table{i}"
        d.mkdir(parents=True)
    (root / "content/schema0/table1/table1.xml").write_bytes(
        _table([[b"<c1>Navn" + P * 6 + b"</c1>", b"<c2>a" + P * 2 + b"b</c2>"]] * 20))
    (root / "content/schema0/table2/table2.xml").write_bytes(_table(_plain_rows(20)))
    (root / "content/schema0/table3/table3.xml").mkdir()   # kan ikke leses som fil

    op = xco.XmlCleanerOperation()
    stats = {"tables_scanned": 0, "tables_modified": 0,
             "padding_removed": 0, "bytes_saved": 0}
    log = _Log()
    op._process_sequential(list(xco._iter_table_xmls(root)), stats, log,
                           lambda *a, **k: None, dry_run=False)
    _ok(stats["tables_scanned"] == 3 and stats["tables_modified"] == 1
        and stats["padding_removed"] == 40,
        "tre tabeller lest, én renset (40 sekvenser)")
    _ok(b"\\u0020" not in (root / "content/schema0/table1/table1.xml").read_bytes(),
        "paddingen er borte fra tabellfila")
    unchecked = stats.get("tables_unchecked") or []
    _ok(len(unchecked) == 1
        and unchecked[0].startswith("content/schema0/table3/table3.xml: ")
        and log.has("feil", "tabellen er IKKE renset"),
        "tabellen som ikke kunne leses er meldt som feil og ført opp som avvik")
    op._summary(log, stats, dry_run=False)
    _ok(log.has("feil", "AVVIK: 1 tabellfil(er) ble ikke renset"),
        "avviket står i stegets oppsummering")

    # Avviket når sluttsammendraget og kjørerapporten
    from siard_workflow.core.run_summary import overall_status, unchecked_tables
    from siard_workflow.operations.workflow_report_operation import follow_up_items
    results = {"xml_cleaner": stats,
               "blob_convert": {"tables_unchecked": ["content/a.xml: inline ikke hentet ut"]}}
    notes = unchecked_tables(results)
    _ok(len(notes) == 2 and notes[0] == unchecked[0],
        "unchecked_tables samler avvik fra XML-renseren og BLOB-konverteringen")
    status = overall_status([{"success": True}], unchecked=notes)
    status_text = " ".join(str(x) for x in status) if isinstance(status, (list, tuple)) else str(status)
    _ok("AVVIK" in status_text, "samlet status blir «… MED AVVIK»")
    items, _n = follow_up_items(
        [{"id": "xml_cleaner", "label": "XML-renser", "success": True, "data": stats}], {})
    _ok(any("i XML-renseren" in i and "table3.xml" in i for i in items),
        "kjørerapporten fører opp tabellen under «bør følges opp»")


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="siard_scan_speed_") as d:
        tmp = Path(d)
        test_may_contain(tmp)
        test_inline_precheck(tmp)
        test_type_hints(tmp)
        test_standardize_refs(tmp)
        test_xml_cleaner(tmp)
    print("\nAlle tester bestått.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
