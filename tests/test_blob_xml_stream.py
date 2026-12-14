"""
Store tableX.xml leses i biter i BLOB-steget — ingen tabell hoppes over.

Bakgrunn (Kristiansand HsPro, desember 2026): fire tabellfiler fikk ikke plass
i minnet og ble hoppet over i inline-kontrollen, og referansekontrollen hoppet
over én tabell (858 515 referanser) uten å si fra.

Verifiserer:
  1. iter_file_refs gir samme treff som et søk over hele fila, uansett hvor
     bitgrensene faller.
  2. contains_ci finner merket over bitgrenser, uavhengig av store/små bokstaver.
  3. replace_file_refs bytter bare file=-attributter, og rører ikke fila når
     ingenting treffer.
  4. Referansekontrollen leser alle tabeller og melder en tabell som ikke lar
     seg lese — den hoppes aldri over i stillhet.
  5. Manglende referanser annoteres linje for linje, og fila byttes inn helt.
  6. Inline-uttrekk fra en fil som ikke er lest inn gir samme resultat som
     DOM-veien; for lite minne gir bitvis lesing i stedet for at tabellen
     droppes.
  7. Minnebruken følger ikke filstørrelsen.
  8. Tabeller som ikke ble behandlet, gir avvik i sammendrag og rapport.
  9. Hele BLOB-steget gir samme resultat når tabellfilene leses i biter som
     når de leses inn i minnet.

Alt er syntetisk. Kjør:  python -X utf8 tests/test_blob_xml_stream.py
"""
from __future__ import annotations

import io
import random
import sys
import tempfile
import tracemalloc
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from siard_workflow.core import xml_stream
from siard_workflow.core.atomic_write import TMP_SUFFIX
from siard_workflow.operations import blob_convert_operation as bco
from siard_workflow.operations.blob_convert_operation import (
    BlobConvertOperation, _annotate_missing_refs_in_xml, _collect_external_blobs,
    _prepatch_external_refs)

_HEAD = (b'<?xml version="1.0" encoding="UTF-8"?>\n'
         b'<table xmlns="http://www.bar.admin.ch/xmlns/siard/2/table.xsd">\n')
_TAIL = b'</table>\n'
_XML_STI = "content/schema0/table1/table1.xml"
_TABLE_KEY = "schema0/table1"
_LOB_COLS = {_TABLE_KEY: {2: "content/schema0/table1/lob2"}}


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


def _no_tmp_left(folder: Path) -> bool:
    return not [p for p in folder.rglob("*") if p.name.endswith(TMP_SUFFIX)
                or p.name.endswith(".tmp_inline")]


# ── 1–3: bitvis lesing ───────────────────────────────────────────────────────

_TRICKY = (
    b'<row><c1>1</c1><c2 file="record1.bin" length="3"/></row>\n'
    b"<row><c2 file='lob2/record2.txt'/><c3 profile=\"x\"/></row>\n"
    b'<row><c2 file=""/><c3>tekst med file= og file="</c3></row>\n'
    b'<row><c2 file="content/schema0/table1/lob2/record3.pdf" digest="AB"/></row>\n'
    b'<row><c2 file="a file=\'b"/><c4 file="..\\ext\\record4.bin"/></row>\n'
    b'<row><c2>ffffffffile fil fi f</c2><c5 file="siste.bin"/></row>\n'
)


def test_iter_file_refs(tmp: Path) -> None:
    print("\n[1] iter_file_refs = søk over hele fila, uansett bitgrenser")
    rnd = random.Random(7)
    rows = [b'<row><c1>%d</c1><c2 file="record%d.bin" length="%d"/></row>\n'
            % (i, i, rnd.randint(1, 10 ** 6)) for i in range(400)]
    data = _HEAD + _TRICKY + b"".join(rows) + _TRICKY + _TAIL + b'<x file="uavsluttet'
    p = tmp / "t.xml"
    p.write_bytes(data)
    expected = xml_stream.FILE_REF_RE.findall(data)
    _ok(len(expected) > 400, f"testdata har {len(expected)} referanser")
    for size in (1, 2, 3, 5, 7, 16, 61, 64, 257, 4096, len(data), len(data) + 10):
        got = list(xml_stream.iter_file_refs(p, chunk_size=size))
        if got != expected:
            raise AssertionError(f"bitstørrelse {size}: {len(got)} treff, "
                                 f"ventet {len(expected)}")
    _ok(True, "samme treff og rekkefølge for 12 bitstørrelser (1 byte … hele fila)")
    _ok(list(xml_stream.iter_file_refs(p)) == expected, "samme treff med standard bitstørrelse")

    empty = tmp / "tom.xml"
    empty.write_bytes(b"")
    _ok(list(xml_stream.iter_file_refs(empty)) == [], "tom fil gir ingen treff")


def test_contains_ci(tmp: Path) -> None:
    print("\n[2] contains_ci over bitgrenser")
    needle = b"\\u005crtf1"
    p = tmp / "c.xml"
    for pos in (0, 1, 9, 10, 63, 64, 65, 1000):
        body = b"x" * pos + b"{\\U005CRTF1\\ansi" + b"y" * 300
        p.write_bytes(body)
        for size in (1, 4, 10, 16, 64, 4096):
            if not xml_stream.contains_ci(p, needle, chunk_size=size):
                raise AssertionError(f"ikke funnet: pos {pos}, bit {size}")
    _ok(True, "merket finnes uansett plassering, bitstørrelse og store/små bokstaver")
    p.write_bytes(b"\\u005crtf" * 500 + b"\\u005crt f1")
    _ok(not any(xml_stream.contains_ci(p, needle, chunk_size=s) for s in (1, 7, 64, 4096)),
        "nesten-treff gir ikke treff")
    p.write_bytes(b"")
    _ok(not xml_stream.contains_ci(p, needle), "tom fil gir ikke treff")


def test_replace_file_refs(tmp: Path) -> None:
    print("\n[3] replace_file_refs bytter bare file=-attributter")
    mapping = {"../ext/record7.bin": "content/schema0/table1/ext_lob/record7.bin",
               "../ext/record4.bin": "content/schema0/table1/ext_lob/record4.bin"}
    rows = b"".join(
        b'<row><c1>%d</c1><c2 file="../ext/record%d.bin" length="5"/></row>\n' % (i, i)
        for i in range(1, 11))
    extra = (b'<row><c2 file="..\\ext\\record4.bin"/>'
             b'<c3>omtale av ../ext/record7.bin i tekst</c3></row>\n')
    data = _HEAD + rows + extra + _TAIL
    want = (data
            .replace(b'file="../ext/record7.bin"',
                     b'file="content/schema0/table1/ext_lob/record7.bin"')
            .replace(b'file="../ext/record4.bin"',
                     b'file="content/schema0/table1/ext_lob/record4.bin"')
            .replace(b'file="..\\ext\\record4.bin"',
                     b'file="content/schema0/table1/ext_lob/record4.bin"'))
    p = tmp / "r.xml"
    for size in (1, 3, 17, 64, 4096, xml_stream.CHUNK_SIZE):
        p.write_bytes(data)
        replaced = xml_stream.replace_file_refs(p, mapping, chunk_size=size)
        if p.read_bytes() != want:
            raise AssertionError(f"feil resultat med bitstørrelse {size}")
        if replaced != {"../ext/record7.bin": 1, "../ext/record4.bin": 2}:
            raise AssertionError(f"feil telling med bitstørrelse {size}: {replaced}")
    _ok(True, "riktig resultat for 6 bitstørrelser; teksten utenfor attributtene er urørt")
    _ok(b"omtale av ../ext/record7.bin i tekst" in p.read_bytes(),
        "samme tekst i celleinnhold er ikke endret")
    ET.fromstring(p.read_bytes())
    _ok(True, "resultatet er gyldig XML")

    p.write_bytes(data)
    before = p.stat().st_mtime_ns
    _ok(xml_stream.replace_file_refs(p, {"finnes/ikke.bin": "x"}) == {}
        and p.stat().st_mtime_ns == before and p.read_bytes() == data,
        "fila røres ikke når ingen verdier treffer")
    _ok(_no_tmp_left(tmp), "ingen midlertidige filer ligger igjen")

    # Samme vei som BLOB-steget bruker
    tdir = tmp / "content" / "schema0" / "table1"
    tdir.mkdir(parents=True)
    (tdir / "table1.xml").write_bytes(data)
    log = _Log()
    _prepatch_external_refs({_TABLE_KEY: _XML_STI}, tmp, mapping, log)
    _ok((tdir / "table1.xml").read_bytes() == want
        and log.has("info", "Pre-patch ekstern ref: '../ext/record7.bin'"),
        "_prepatch_external_refs gir samme resultat og logger hver referanse")


# ── 4: referansekontrollen ───────────────────────────────────────────────────

def test_collect_refs(tmp: Path) -> None:
    print("\n[4] Referansekontrollen leser alle tabeller og sier fra om feil")
    table_xml_map, table_blobs, all_blobs = {}, defaultdict(list), []
    n_rows = 3000
    for t in (1, 2):
        tdir = tmp / "content" / "schema0" / f"table{t}"
        lob = tdir / "lob2"
        lob.mkdir(parents=True)
        rows = []
        for i in range(1, n_rows + 1):
            rows.append(b'<row><c1>%d</c1><c2 file="record%d.bin" length="1"/></row>\n'
                        % (i, i))
            if not (t == 2 and i in (17, 2999)):          # to filer mangler i tabell 2
                (lob / f"record{i}.bin").write_bytes(b"x")
                rel = f"content/schema0/table{t}/lob2/record{i}.bin"
                table_blobs[f"schema0/table{t}"].append(rel)
                all_blobs.append(rel)
        (tdir / f"table{t}.xml").write_bytes(_HEAD + b"".join(rows) + _TAIL)
        table_xml_map[f"schema0/table{t}"] = f"content/schema0/table{t}/table{t}.xml"
    # Tabell 3: «fila» lar seg ikke åpne (en mappe med tabellfilas navn)
    bad = tmp / "content" / "schema0" / "table3" / "table3.xml"
    bad.mkdir(parents=True)
    table_xml_map["schema0/table3"] = "content/schema0/table3/table3.xml"

    # record17/record2999 finnes i tabell 1 — fjern dem fra «kjente» navn ved
    # å gi tabell 2 egne navn på de to som mangler
    t2 = tmp / "content" / "schema0" / "table2" / "table2.xml"
    t2.write_bytes(t2.read_bytes()
                   .replace(b'file="record17.bin"', b'file="mangler17.bin"')
                   .replace(b'file="record2999.bin"', b'file="mangler2999.bin"'))

    log, stats = _Log(), {}
    extra, ext_map, missing, fmt_counts = _collect_external_blobs(
        table_xml_map, tmp, tmp, all_blobs, table_blobs, log,
        siard_path=tmp / "x.siard", stats=stats)
    _ok(fmt_counts["basename"] == 2 * n_rows,
        f"alle {2 * n_rows} referanser i begge tabellene er lest")
    got = sorted(it["ref"] for it in missing.get("content/schema0/table2/table2.xml", []))
    _ok(got == ["mangler17.bin", "mangler2999.bin"] and len(missing) == 1,
        "de to manglende filene er funnet, og bare de")
    _ok(log.has("feil", "table3.xml: filreferansene kunne ikke leses")
        and log.has("feil", "IKKE kontrollert"),
        "tabellen som ikke lar seg lese meldes som feil")
    _ok(len(stats.get("tables_unchecked", [])) == 1
        and stats["tables_unchecked"][0].startswith("content/schema0/table3/table3.xml: "),
        "… og føres opp som avvik i stats")
    return missing


# ── 5: annotering ────────────────────────────────────────────────────────────

def test_annotate(tmp: Path) -> None:
    print("\n[5] Manglende referanser annoteres linje for linje")
    tdir = tmp / "content" / "schema0" / "table1"
    tdir.mkdir(parents=True)
    rows = b"".join(
        b'  <row><c1>%d</c1><c2 file="record%d.bin" length="1"/></row>\n' % (i, i)
        for i in range(1, 2001))
    # record5.bin står to ganger — annoteres bare første gang
    data = _HEAD + rows + b'  <row><c2 file="record5.bin"/></row>\n' + _TAIL
    xml = tdir / "table1.xml"
    xml.write_bytes(data)
    other = tdir / "urort.xml"
    other.write_bytes(data)
    mtime_other = other.stat().st_mtime_ns

    missing = {_XML_STI: [{"ref": "record5.bin", "reason": "ikke funnet"},
                          {"ref": "record5.bin", "reason": "ikke funnet"},
                          {"ref": "record1999.bin", "reason": "lesefeil: æøå"},
                          {"ref": "finnes-ikke-i-xml.bin", "reason": "x"}],
               "content/schema0/table1/urort.xml": [{"ref": "ukjent.bin", "reason": "x"}]}
    log = _Log()
    n = _annotate_missing_refs_in_xml(tmp, missing, log)
    out = xml.read_bytes()
    _ok(n == 2, f"to linjer annotert (fikk {n})")
    lines = out.split(b"\n")
    i5 = lines.index(b'  <row><c1>5</c1><c2 file="record5.bin" length="1"/></row>')
    _ok(lines[i5 - 1] == (b"  <!-- ADVARSEL: Referert fil ble ikke funnet eller lot seg "
                          b"ikke lese: record5.bin (aarsak: ikke funnet) -->"),
        "kommentaren står rett over linja, med samme innrykk")
    _ok(out.count(b"<!-- ADVARSEL") == 2 and "lesefeil: æøå".encode() in out,
        "hver referanse annoteres én gang")
    stripped = b"\n".join(l for l in lines if not l.lstrip().startswith(b"<!-- ADVARSEL"))
    _ok(stripped == data, "resten av fila er byte for byte som før")
    ET.fromstring(out)
    _ok(True, "resultatet er gyldig XML")
    _ok(other.stat().st_mtime_ns == mtime_other and other.read_bytes() == data,
        "en tabellfil uten treff røres ikke")
    _ok(_no_tmp_left(tmp), "ingen midlertidige filer ligger igjen")


# ── 6: inline-uttrekk uten innlesing ─────────────────────────────────────────

def _inline_xml(nrows: int) -> bytes:
    rows = b"".join(
        b'<row><c1>%d</c1><c2>Inline LOB innhold for rad %d med litt tekst</c2></row>\n'
        % (i, i) for i in range(1, nrows + 1))
    return _HEAD + rows + _TAIL


def _external_xml(nrows: int) -> bytes:
    rows = b"".join(
        b'<row><c1>%d</c1><c2 file="record%d.bin" length="9"/></row>\n' % (i, i)
        for i in range(1, nrows + 1))
    return _HEAD + rows + _TAIL


def _c2_files(xml_bytes: bytes) -> list:
    return [c.get("file") or "" for row in ET.fromstring(xml_bytes) for c in row
            if c.tag.split("}")[-1] == "c2"]


def _setup(tmp: Path, name: str, data: bytes) -> "tuple[Path, Path]":
    root = tmp / name
    tdir = root / "content" / "schema0" / "table1"
    tdir.mkdir(parents=True)
    xml = tdir / "table1.xml"
    xml.write_bytes(data)
    return root, xml


def test_inline_from_file(tmp: Path) -> None:
    print("\n[6] Inline-uttrekk fra fil som ikke er lest inn")
    data = _inline_xml(40)

    # Fasit: DOM-veien
    op_dom = BlobConvertOperation()
    root_d, xml_d = _setup(tmp, "dom", data)
    patched, files_dom, n_dom = op_dom._extract_inline(
        data, _XML_STI, _TABLE_KEY, {"inline_extracted": 0}, _Log(),
        lob_cols=_LOB_COLS, xml_path=xml_d, extract_dir=root_d)
    _ok(patched is not None and n_dom == 40, "fasit: DOM-veien henter ut 40")

    # Over terskelen: fila leses aldri inn
    op = BlobConvertOperation()
    op._STREAM_INLINE_THRESHOLD = 100
    root_s, xml_s = _setup(tmp, "stream", data)
    log, stats = _Log(), {"inline_extracted": 0}
    _ok(op._read_table_xml(xml_s, _XML_STI, log) is None,
        "fil over terskelen leses ikke inn i minnet")
    real_read = Path.read_bytes
    calls = []

    def _spy(self):
        if self.name == "table1.xml":
            calls.append(str(self))
        return real_read(self)

    Path.read_bytes = _spy
    try:
        res = op._extract_inline(None, _XML_STI, _TABLE_KEY, stats, log,
                                 lob_cols=_LOB_COLS, xml_path=xml_s, extract_dir=root_s)
    finally:
        Path.read_bytes = real_read
    _ok(res[0] is None and res[2] == 40 and not calls,
        "40 hentet ut uten at tabellfila ble lest inn")
    _ok(sorted(res[1]) == sorted(files_dom)
        and all((root_s / s).read_bytes() == files_dom[s] for s in res[1]),
        "samme LOB-filer med samme innhold som DOM-veien")
    _ok(_c2_files(xml_s.read_bytes()) == _c2_files(patched),
        "samme file=-referanser per rad som DOM-veien")
    _ok(not stats.get("tables_unchecked") and _no_tmp_left(root_s),
        "ingen avvik, ingen midlertidige filer")

    # Bare eksterne referanser: ingenting å hente, fila står urørt
    ext = _external_xml(40)
    root_e, xml_e = _setup(tmp, "ext", ext)
    before = xml_e.stat().st_mtime_ns
    res = op._extract_inline(None, _XML_STI, _TABLE_KEY, {"inline_extracted": 0},
                             _Log(), lob_cols=_LOB_COLS, xml_path=xml_e, extract_dir=root_e)
    _ok(res == (None, [], 0) and xml_e.stat().st_mtime_ns == before
        and xml_e.read_bytes() == ext,
        "tabell med bare eksterne referanser: (None, [], 0), fila urørt")
    # Fila skal kunne byttes ut etterpå (ikke holdt åpen av forhåndssjekken)
    xml_e.replace(xml_e.with_name("flyttet.xml"))
    _ok(True, "forhåndssjekken holder ikke fila åpen")

    print("\n[6b] For lite minne gir bitvis lesing, ikke droppet tabell")
    op2 = BlobConvertOperation()               # standard terskel: fila er «liten»
    root_m, xml_m = _setup(tmp, "mem", data)
    log = _Log()

    def _no_mem(self):
        if self.name == "table1.xml":
            raise MemoryError()
        return real_read(self)

    Path.read_bytes = _no_mem
    try:
        got = op2._read_table_xml(xml_m, _XML_STI, log)
    finally:
        Path.read_bytes = real_read
    _ok(got is None and log.has("info", "leses i biter fra disk"),
        "MemoryError ved innlesing → fila tas i biter (med melding)")
    stats = {"inline_extracted": 0}
    res = op2._extract_inline(got, _XML_STI, _TABLE_KEY, stats, log,
                              lob_cols=_LOB_COLS, xml_path=xml_m, extract_dir=root_m)
    _ok(res[0] is None and res[2] == 40 and not stats.get("tables_unchecked"),
        "… og alle 40 hentes ut likevel")

    # DOM-treet får ikke plass → samme utvei
    op3 = BlobConvertOperation()
    root_p, xml_p = _setup(tmp, "parse", data)
    real_parse = bco.ET.parse

    def _parse_no_mem(*a, **k):
        raise MemoryError()

    bco.ET.parse = _parse_no_mem
    try:
        log, stats = _Log(), {"inline_extracted": 0}
        res = op3._extract_inline(data, _XML_STI, _TABLE_KEY, stats, log,
                                  lob_cols=_LOB_COLS, xml_path=xml_p, extract_dir=root_p)
    finally:
        bco.ET.parse = real_parse
    _ok(res[0] is None and res[2] == 40 and not stats.get("tables_unchecked")
        and not any(lvl == "feil" for lvl, _m in log.lines),
        "MemoryError i DOM-parsingen → bitvis lesing, 40 hentet ut, ingen feil")

    print("\n[6c] Ødelagt tabellfil gir synlig avvik")
    op4 = BlobConvertOperation()
    op4._STREAM_INLINE_THRESHOLD = 100
    broken = _inline_xml(40)[:-40]             # avkuttet midt i en rad
    root_b, xml_b = _setup(tmp, "broken", broken)
    log, stats = _Log(), {"inline_extracted": 0}
    res = op4._extract_inline(None, _XML_STI, _TABLE_KEY, stats, log,
                              lob_cols=_LOB_COLS, xml_path=xml_b, extract_dir=root_b)
    _ok(res == (None, [], 0) and xml_b.read_bytes() == broken,
        "ingenting hentet ut, tabellfila står urørt")
    _ok(log.has("feil", "FEIL streaming inline")
        and len(stats.get("tables_unchecked", [])) == 1
        and "inline-innhold ble ikke hentet ut" in stats["tables_unchecked"][0],
        "feilen meldes og føres opp som avvik")
    _ok(_no_tmp_left(root_b), "ingen midlertidige filer ligger igjen")


def test_comments_survive(tmp: Path) -> None:
    print("\n[6d] Kommentarer i tabellfila overlever radvis uttrekk")
    import re
    head = (b'<?xml version="1.0" encoding="UTF-8"?>\n<!--prolog-->\n'
            b'<table xmlns="http://www.bar.admin.ch/xmlns/siard/2/table.xsd">\n'
            b'<!--for rad 1-->\n')
    rows = (b'<row><c1>1</c1><c2>Inline tekst nummer en som er lang nok</c2></row>\n'
            b'  <!-- ADVARSEL: Referert fil ble ikke funnet: record9.bin -->\n'
            b'<row><c1>2</c1><!--inne i rad 2--><c2>Inline tekst nummer to, lang nok</c2>'
            b'</row> <!-- Filinnhold : png -->\n'
            b'<row><c1>3</c1><c2 file="record9.bin"/></row>\n<!--siste-->\n')
    data = head + rows + _TAIL
    want = re.findall(rb"<!--.*?-->", data)

    op = BlobConvertOperation()
    op._STREAM_INLINE_THRESHOLD = 10
    root, xml = _setup(tmp, "kommentar", data)
    log, stats = _Log(), {"inline_extracted": 0}
    res = op._extract_inline(None, _XML_STI, _TABLE_KEY, stats, log,
                             lob_cols=_LOB_COLS, xml_path=xml, extract_dir=root)
    out = xml.read_bytes()
    _ok(res[2] == 2 and not stats.get("tables_unchecked"),
        "begge inline-feltene hentet ut (også i raden med kommentar inni)")
    _ok(re.findall(rb"<!--.*?-->", out) == want,
        f"alle {len(want)} kommentarene står igjen, i samme rekkefølge")
    pos = [out.index(b"<c1>1</c1>"), out.index(b"ADVARSEL"), out.index(b"<c1>2</c1>"),
           out.index(b"Filinnhold"), out.index(b"<c1>3</c1>"), out.index(b"siste")]
    _ok(pos == sorted(pos), "kommentarene står mellom de samme radene som før")
    ET.fromstring(out)
    _ok(True, "resultatet er gyldig XML")

    # DOM-veien tåler også en kommentar inne i en rad
    patched, _files, n = BlobConvertOperation()._extract_inline(
        data, _XML_STI, _TABLE_KEY, {"inline_extracted": 0}, _Log(), lob_cols=_LOB_COLS)
    _ok(n == 2 and re.findall(rb"<!--.*?-->", patched) == want,
        "DOM-veien: samme uttrekk og samme kommentarer")


# ── 7: minne ─────────────────────────────────────────────────────────────────

def test_memory(tmp: Path) -> None:
    print("\n[7] Minnebruken følger ikke filstørrelsen")
    n = 300_000
    p = tmp / "stor.xml"
    with open(p, "wb") as f:
        f.write(_HEAD)
        for i in range(n):
            f.write(b'<row><c1>%d</c1><c2 file="record%d.bin" length="123456" '
                    b'digestType="MD5" digest="0123456789ABCDEF0123456789ABCDEF"/>'
                    b'</row>\n' % (i, i))
        f.write(_TAIL)
    size = p.stat().st_size
    chunk = 256 * 1024                          # liten bit → tydelig forskjell

    tracemalloc.start()
    count = sum(1 for _ in xml_stream.iter_file_refs(p, chunk_size=chunk))
    _, peak_refs = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    _ok(count == n, f"{n:,} referanser lest fra {size / 1e6:.0f} MB".replace(",", " "))
    _ok(peak_refs < size / 20,
        f"referanselesing: topp {peak_refs / 1e6:.2f} MB mot {size / 1e6:.0f} MB fil")

    tracemalloc.start()
    found = xml_stream.contains_ci(p, b"\\u005crtf1", chunk_size=chunk)
    _, peak_ci = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    _ok(not found and peak_ci < size / 20,
        f"RTF-søk: topp {peak_ci / 1e6:.2f} MB")

    tracemalloc.start()
    has = BlobConvertOperation._has_inline_candidates(p, {2: "content/schema0/table1/lob2"})
    _, peak_pre = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    # Grovsorteringen holder noen få biter à 4 MB om gangen — fast, uansett
    # hvor stor fila er
    _ok(not has and peak_pre < 6 * xml_stream.CHUNK_SIZE,
        f"forhåndssjekk fra fil: topp {peak_pre / 1e6:.2f} MB (fast, noen få biter)")

    print("\n[7b] Fremdrift mens en stor tabellfil leses")
    seen: list = []
    BlobConvertOperation._has_inline_candidates(
        p, {2: "content/schema0/table1/lob2"}, tick=seen.append)
    # Grovsorteringen melder for hver bit på 4 MB den har lest
    _ok(len(seen) >= size // xml_stream.CHUNK_SIZE and seen == sorted(seen)
        and 0 < seen[-1] <= size,
        f"forhåndssjekken melder posisjon underveis ({len(seen)} ganger, stigende)")
    # … og den nøyaktige sjekken (når grovsorteringen sier «kanskje») for hver
    # 1024. rad
    seen_exact: list = []
    _real = bco._may_have_inline
    bco._may_have_inline = lambda *a, **k: True
    try:
        BlobConvertOperation._has_inline_candidates(
            p, {2: "content/schema0/table1/lob2"}, tick=seen_exact.append)
    finally:
        bco._may_have_inline = _real
    _ok(len(seen_exact) >= n // 1024 - 1 and seen_exact == sorted(seen_exact)
        and 0 < seen_exact[-1] <= size,
        f"den nøyaktige sjekken melder også posisjon ({len(seen_exact)} ganger)")
    events, log = [], _Log()
    tick = BlobConvertOperation._stream_tick(
        lambda ev, **kw: events.append((ev, kw)), log,
        "content/schema0/table1/table1.xml", size, "ser etter inline-innhold")
    tick(size // 2)
    tick(size // 2 + 1)                         # innen samme sekund → ingen ny linje
    _ok(len(events) == 1 and events[0][0] == "phase_progress"
        and events[0][1]["done"] == size // 2 and events[0][1]["total"] == size
        and "table1.xml" in events[0][1]["text"] and "50 %" in events[0][1]["text"],
        f"fremdriftslinja: «{events[0][1]['text']}»")
    _ok(BlobConvertOperation._stream_tick(None, log, "x", size, "y") is None,
        "uten fremdriftsmottaker: ingen ekstra arbeid")


# ── 8: avvik i sammendrag og rapport ─────────────────────────────────────────

def test_deviation_reporting() -> None:
    print("\n[8] Tabeller som ikke ble behandlet gir avvik")
    from siard_workflow.core.run_summary import (
        build_run_summary, overall_status, unchecked_tables)
    from siard_workflow.operations.workflow_report_operation import follow_up_items

    note = ("content/schema0/table145/table145.xml: filreferansene ble ikke "
            "kontrollert (for lite ledig minne)")
    results = {"blob_convert": {"converted": 5, "tables_unchecked": [note]}}
    steps = [{"index": 0, "id": "blob_convert", "label": "BLOB Konverter til PDF/A",
              "success": True, "elapsed": 10, "data": results["blob_convert"]}]
    _ok(unchecked_tables(results) == [note] and unchecked_tables({}) == []
        and unchecked_tables({"blob_convert": {"converted": 1}}) == [],
        "unchecked_tables leser listen fra BLOB-resultatet")
    lvl, text = overall_status(steps, unchecked=[note])
    _ok(lvl == "warn" and text.startswith("FULLFØRT MED AVVIK — 1 tabellfil(er)"),
        f"sluttstatus: {text}")
    _ok(overall_status(steps, failed_files=3)[1]
        == "FULLFØRT MED AVVIK — 3 fil(er) kunne ikke konverteres og bør følges opp",
        "teksten for ikke-konverterte filer er som før")
    both = overall_status(steps, failed_files=3, unchecked=[note])[1]
    _ok("3 fil(er)" in both and "1 tabellfil(er)" in both, "begge deler nevnes sammen")
    _ok(overall_status(steps) == ("success", "FULLFØRT uten feil"), "uten avvik: som før")
    lines = build_run_summary(steps, total_s=10, unchecked=[note])
    _ok(any(l == "warn" and "AVVIK:" in t and "table145.xml" in t for l, t in lines),
        "sammendraget har en egen AVVIK-linje per tabell")
    items, _failed = follow_up_items(steps, results)
    _ok(any("table145.xml" in i and "ikke fullstendig behandlet" in i for i in items),
        "kjørerapporten får punktet under «bør følges opp»")


# ── 9: hele BLOB-steget, i minnet mot i biter ────────────────────────────────

_META = (
    '<?xml version="1.0"?><siardArchive xmlns="http://www.bar.admin.ch/xmlns/siard/2/metadata.xsd">'
    '<lobFolder>content</lobFolder><schemas><schema><name>schema0</name><folder>schema0</folder><tables>'
    '<table><name>table0</name><folder>table0</folder><columns>'
    '<column><name>id</name><type>INTEGER</type></column>'
    '<column><name>b</name><lobFolder>content/schema0/table0/lob2</lobFolder><type>BLOB</type></column>'
    '</columns><rows>{n0}</rows></table>'
    '<table><name>table1</name><folder>table1</folder><columns>'
    '<column><name>id</name><type>INTEGER</type></column>'
    '<column><name>b</name><lobFolder>content/schema0/table1/lob2</lobFolder><type>BLOB</type></column>'
    '</columns><rows>{n1}</rows></table>'
    '</tables></schema></schemas></siardArchive>')


def _png(shade: int) -> bytes:
    from PIL import Image
    b = io.BytesIO()
    Image.new("RGB", (8, 8), (shade % 256, 40, 90)).save(b, "PNG")
    return b.getvalue()


def _build_extract(root: Path) -> None:
    """table0: 20 inline (hex) + 10 filreferanser, én av dem mangler.
    table1: bare filreferanser."""
    (root / "header").mkdir(parents=True)
    (root / "header" / "metadata.xml").write_text(
        _META.format(n0=30, n1=25), "utf-8")
    t0 = root / "content" / "schema0" / "table0"
    (t0 / "lob2").mkdir(parents=True)
    rows = []
    for i in range(1, 31):
        if i % 3 == 0:
            name = "mangler9.bin" if i == 9 else f"record{i}.bin"
            if i != 9:
                (t0 / "lob2" / name).write_bytes(_png(i))
            rows.append(f'<row><c1>{i}</c1><c2 file="{name}" length="1"/></row>\n')
        else:
            rows.append(f'<row><c1>{i}</c1><c2>{_png(i).hex().upper()}</c2></row>\n')
    (t0 / "table0.xml").write_bytes(_HEAD + "".join(rows).encode() + _TAIL)
    t1 = root / "content" / "schema0" / "table1"
    (t1 / "lob2").mkdir(parents=True)
    rows = []
    for i in range(1, 26):
        (t1 / "lob2" / f"record{i}.bin").write_bytes(_png(100 + i))
        rows.append(f'<row><c1>{i}</c1><c2 file="record{i}.bin" length="1"/></row>\n')
    (t1 / "table1.xml").write_bytes(_HEAD + "".join(rows).encode() + _TAIL)


def _snapshot(root: Path) -> "tuple[dict, dict]":
    """(LOB-filer {sti: innhold}, tabeller {sti: [rad → [(celle, attributter, tekst)]]})."""
    files, tables = {}, {}
    for p in sorted((root / "content").rglob("*")):
        if not p.is_file():
            continue
        rel = p.relative_to(root).as_posix()
        if p.suffix == ".xml":
            raw = p.read_bytes()
            tables[rel] = (
                [[(c.tag.split("}")[-1], sorted(c.attrib.items()), (c.text or "").strip())
                  for c in row] for row in ET.fromstring(raw)],
                raw.count(b"<!-- ADVARSEL"))
        else:
            files[rel] = p.read_bytes()
    return files, tables


def test_whole_step(tmp: Path) -> None:
    print("\n[9] Hele BLOB-steget: i minnet mot i biter")
    import threading
    from siard_workflow.core.context import WorkflowContext

    def run(name: str, threshold: "int | None"):
        root = tmp / name
        _build_extract(root)
        logs: list = []
        ctx = WorkflowContext(siard_path=tmp / f"{name}.siard", metadata={
            "file_logger": None,
            "progress_cb": lambda ev, **k: logs.append(k.get("msg", "")) if ev == "log" else None,
            "stop_event": threading.Event(), "pause_event": threading.Event()})
        ctx.extracted_path = root
        real = bco._get_stream_inline_threshold_bytes
        if threshold is not None:
            bco._get_stream_inline_threshold_bytes = lambda: threshold
        try:
            op = BlobConvertOperation()
            op.params["extract_inline"] = True      # standard i arbeidsflyten
            res = op.run(ctx)
        finally:
            bco._get_stream_inline_threshold_bytes = real
        return res, "\n".join(str(m) for m in logs), _snapshot(root), root

    res_m, log_m, snap_m, _root_m = run("minne", None)
    res_s, log_s, snap_s, root_s = run("biter", 200)
    _ok(res_m.success and res_s.success, "begge kjøringene fullfører")
    _ok("streaming, konstant minne" in log_s and "streaming, konstant minne" not in log_m,
        "med lav terskel leses tabellfilene i biter (logget), ellers i minnet")
    d_m, d_s = res_m.data or {}, res_s.data or {}
    _ok(d_m.get("inline_extracted") == d_s.get("inline_extracted") == 20,
        "20 inline-felt hentet ut i begge")
    _ok(d_m.get("missing_blob_refs") == d_s.get("missing_blob_refs") == 1,
        "den manglende filen er funnet i begge")
    _ok(not d_m.get("tables_unchecked") and not d_s.get("tables_unchecked"),
        "ingen tabeller står som ikke behandlet")
    files_m, tables_m = snap_m
    files_s, tables_s = snap_s
    _ok(sorted(files_m) == sorted(files_s) and len(files_s) == 20 + 9 + 25,
        f"samme {len(files_s)} LOB-filer med samme navn")
    _ok(files_m == files_s, "samme innhold i alle LOB-filene")
    _ok(tables_m == tables_s, "tabellfilene har samme rader, referanser og attributter")
    rows0, n_comments = tables_s["content/schema0/table0/table0.xml"]
    _ok(n_comments == 1 and len(rows0) == 30
        and all(c[1] and not c[2] for row in rows0 for c in row if c[0] == "c2"),
        "30 rader, alle LOB-celler har filreferanse, den manglende er annotert")
    _ok(_no_tmp_left(root_s), "ingen midlertidige filer ligger igjen")


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="xmlstream_") as td:
        base = Path(td)
        for name, fn in (("a", test_iter_file_refs), ("b", test_contains_ci),
                         ("c", test_replace_file_refs), ("d", test_collect_refs),
                         ("e", test_annotate), ("f", test_inline_from_file),
                         ("f2", test_comments_survive),
                         ("g", test_memory), ("h", test_whole_step)):
            sub = base / name
            sub.mkdir()
            fn(sub)
    test_deviation_reporting()
    print("\nAlle tester OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
