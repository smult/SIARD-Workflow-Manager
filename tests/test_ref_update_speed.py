"""
Raskere oppdatering og kontroll av filreferanser etter BLOB-konverteringen,
og raskere «Beholdes/omdøpes» — med samme resultat som før.

Bakgrunn (Kristiansand HsPro, 9.–10. des. 2026, 1,6 mill. LOB-filer):

  • «Beholdes/omdøpes» tok 54 minutter for 1,46 mill. filer som ikke skulle
    endres: fem filsystemkall per fil, én fil om gangen.
  • Oppdateringen av tableX.xml tok 40 minutter. Tabellen med flest filer
    ventet en halvtime før den ble påbegynt, fordi hver uendret fil ble
    sjekket med et eget «finnes den?»-kall mens andre tråder gikk gjennom
    GB-store tabeller linje for linje. Deretter ble 1,4 mill. filer lest for
    å beregne MD5 — også der cellen ikke har noen digest=.
  • Kontrollen av LOB-referanser og kolonnetyper tok 36 minutter: tabellfila
    ble lest én gang per LOB-kolonne, linje for linje, og hver referanse ga
    ett filsystemkall.

Verifiserer (alt på syntetiske data):
  1. biter av hele linjer og linjesøk gir det samme som linjevis lesing
  2. tabellfila oppdateres likt som før — sammenlignet med den gamle
     fremgangsmåten over mange bitstørrelser, begge radoppsett, LF/CRLF
  3. den nye fila leses bare når cellen har digest=, og slås bare opp når
     den har length=
  4. forarbeidet per tabell bruker mappelista, ikke ett kall per fil
  5. referansekontrollen: samme funn som før, én gjennomlesing, ingen kall
     per fil eller per referanse som finnes
  6. «Beholdes/omdøpes»: samme CSV-rader i samme rekkefølge uansett
     bunkestørrelse, ett oppslag per fil som ikke bytter navn
  7. fart på en tabell med ekte form (én liten celle per linje)

Kjør:  python -X utf8 tests/test_ref_update_speed.py
"""
from __future__ import annotations

import concurrent.futures as cf
import hashlib
import os
import random
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from siard_workflow.core import lob_column_types as L          # noqa: E402
from siard_workflow.core import xml_stream                     # noqa: E402
from siard_workflow.operations import blob_convert_operation as B   # noqa: E402

_COMMENT = b"<!--Dokumentkonvertering (test)-->\r\n"
B._conversion_comment = lambda version="?": _COMMENT    # ellers klokkeslett i fila


def _ok(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)
    print(f"  ✓ {msg}")


# ── Den gamle fremgangsmåten (fasit) ─────────────────────────────────────────

def _old_patch_line_refs(line, lookup, comments=None):
    """_patch_line_refs slik den var: fila leses for hver referanse som treffer."""
    n = 0
    notes: list = []
    for marker in B._REF_MARKERS:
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
            m = B._RE_CELL_TAG.match(line, el_start) if el_start >= 0 else None
            hit = lookup(key, int(m.group(1)) if m else None)
            if hit is None:
                pos = end + 1
                continue
            new_basename, new_path, orig_base = hit
            new_name = (key.rsplit(b"/", 1)[0] + b"/" + new_basename) if b"/" in key \
                else new_basename
            line = line[:start] + new_name + line[end:]
            n += 1
            pos = start + len(new_name) + 1
            el_start = max(el_start, 0)
            el_end = line.find(b">", pos - 1)
            el_end = len(line) if el_end == -1 else el_end + 1
            try:
                size, digest = B._file_size_md5(new_path)
                elem = line[el_start:el_end]
                elem = B._RE_ATTR_LENGTH.sub(lambda a: a[1] + a[2] + size + a[2], elem)
                elem = B._RE_ATTR_DIGEST.sub(lambda a: a[1] + a[2] + digest + a[2], elem)
                line = line[:el_start] + elem + line[el_end:]
                pos = el_start + len(elem)
            except OSError:
                pass
            if comments:
                c = comments.get(orig_base)
                if c and c not in notes:
                    notes.append(c)
    return line, n, notes


def _old_patch_file(xml_path: Path, lookup, comments) -> "tuple[bytes, int]":
    """Linje for linje, som _patch_xml_file_inplace var: (nytt innhold, antall)."""
    out = []
    updates = 0
    comment_written = False
    with open(xml_path, "rb") as src:
        for line in src:
            if b"file" in line or b"href" in line:
                new, n, notes = _old_patch_line_refs(line, lookup, comments)
                if n:
                    for note in notes:
                        new = B._append_xml_comment_to_line(new, note)
                    line = new
                    updates += n
            out.append(line)
            if not comment_written and b"?>" in line:
                comment_written = True
                out.append(_COMMENT)
    return b"".join(out), updates


def _old_scan_refs(table_xml: Path, col_index: int) -> list:
    refs = []
    with open(table_xml, "rb") as fh:
        for line in fh:
            for m in L._CELL_FILE_RE.finditer(line):
                if int(m.group("idx")) == col_index:
                    refs.append(m.group("ref").decode("utf-8", errors="replace"))
    return refs


def _old_scan_extensions(table_xml: Path) -> dict:
    per_col: dict = {}
    with open(table_xml, "rb") as fh:
        for line in fh:
            for m in L._CELL_FILE_RE.finditer(line):
                ref = m.group("ref").decode("utf-8", errors="replace")
                ext = ref.rsplit(".", 1)[-1].lower() if "." in ref else ""
                per_col.setdefault(int(m.group("idx")), set()).add(ext)
    return per_col


def _old_rewrite(table_xml: Path, sub) -> bytes:
    with open(table_xml, "rb") as src:
        return b"".join(L._CELL_FILE_RE.sub(sub, line) for line in src)


# ── Syntetiske tabeller ──────────────────────────────────────────────────────

def _rows(n: int, one_line: bool, eol: str, seed: int = 1) -> str:
    """Rader med alle varianter av filreferanser — og tekst som ligner."""
    rnd = random.Random(seed)
    out = []
    for i in range(n):
        cells = [
            f"<c1>{i}</c1>",
            f"<c2>Notat {i}: filen ligger i profilen, se href i teksten</c2>",
            # length + digest
            f'<c3 file="record{i}.bin" length="{rnd.randint(1, 999)}" '
            f'digestType="MD5" digest="{rnd.randint(0, 9)}ABC"/>',
            # bare length, relativ sti
            f'<c4 file="lob4/record{i}.txt" length="3"/>',
            # ingen length/digest, enkle anførselstegn, fileName
            f"<c5 fileName='record{i}.bin'/>",
            # full sti
            f'<c6 file="content/schema0/table1/lob6/record{i}.bin" length="1"/>',
            f"<c7>{'x' * rnd.randint(0, 40)}</c7>",
            # href-attributt og en referanse som ikke er i tabellen over omdøpinger
            f'<c8 href="ukjent{i}.bin" length="9"/>',
        ]
        if i % 7 == 0:
            cells.append("<c9>file=uten anførselstegn og file=\"ikke en celle</c9>")
        if one_line:
            out.append("<row>" + "".join(cells) + "</row>" + eol)
        else:
            out.append("<row>" + eol + "".join(c + eol for c in cells) + "</row>" + eol)
    return "".join(out)


def _table(n: int, one_line: bool, eol: str = "\n", decl: bool = True,
           final_eol: bool = True, seed: int = 1) -> bytes:
    head = ('<?xml version="1.0" encoding="utf-8"?>' + eol if decl else "") + "<table>" + eol
    tail = "</table>" + (eol if final_eol else "")
    return (head + _rows(n, one_line, eol, seed) + tail).encode("utf-8")


def _targets(tmp: Path, n: int) -> "tuple[dict, dict, dict]":
    """
    Nye filer på disk og tabellene over omdøpinger: (renames, col_renames,
    line_comments) slik _patch_all_xml lager dem.
    """
    d = tmp / "nye"
    d.mkdir(exist_ok=True)
    renames: dict = {}
    col5: dict = {}
    comments: dict = {}
    for i in range(n):
        if i % 3 == 2:
            continue                                   # ikke omdøpt
        new_ext = "pdf" if i % 3 == 0 else "bin"       # konvertert / uendret navn
        f = d / f"record{i}.{new_ext}"
        if i % 11 != 5:                                # noen mangler på disk
            f.write_bytes(bytes([65 + i % 20]) * (i % 37 + 1))
        renames[f"record{i}.bin"] = f
        g = d / f"record{i}.c4.txt"
        g.write_bytes(b"t" * (i % 5 + 1))
        renames[f"record{i}.txt"] = g
        full = d / f"record{i}.full.pdf"
        full.write_bytes(b"F" * (i % 9 + 1))
        renames[f"content/schema0/table1/lob6/record{i}.bin"] = full
        if i % 4 == 0:                                 # samme filnavn i to lob-mapper
            h = d / f"record{i}.c5.pdf"
            h.write_bytes(b"5" * (i % 13 + 1))
            col5[f"record{i}.bin"] = h
        if i % 3 == 0:
            comments[f"record{i}.bin"] = f"Filinnhold konvertert : .doc til .pdf ({i})"
    return renames, ({5: col5} if col5 else {}), comments


def _lookup(renames: dict, col_renames: dict):
    rb = {k.encode(): v.name.encode() for k, v in renames.items()}
    rp = {k.encode(): v for k, v in renames.items()}
    cb = {c: {k.encode(): v.name.encode() for k, v in m.items()} for c, m in col_renames.items()}
    cp = {c: {k.encode(): v for k, v in m.items()} for c, m in col_renames.items()}
    return B._make_ref_lookup(rb, rp, cb, cp)


# ── 1 ────────────────────────────────────────────────────────────────────────

def test_line_blocks() -> None:
    print("\n[1] Biter av hele linjer og linjesøk")
    import io
    rnd = random.Random(7)
    datasets = [
        b"", b"\n", b"a", b"a\n", b"a\nb", b"\n\n\n", b"a\r\nb\r\n",
        b"x" * 5000 + b"\n" + b"y" * 3 + b"\n",
        b"".join(bytes(rnd.choice(b"abfile hr\n") for _ in range(rnd.randint(0, 60))) + b"\n"
                 for _ in range(400)),
        _table(40, False), _table(40, True), _table(15, False, "\r\n", final_eol=False),
    ]
    n_checked = 0
    for data in datasets:
        for cs in (1, 2, 3, 7, 16, 64, 1000, 4096, 1 << 20):
            blocks = list(xml_stream.iter_line_blocks(io.BytesIO(data), cs))
            assert b"".join(blocks) == data, (cs, data[:40])
            assert all(b.endswith(b"\n") for b in blocks[:-1]), cs
            assert all(blocks), "ingen tomme biter"
            n_checked += 1
    _ok(True, f"bitene satt sammen er filinnholdet, og hver bit slutter på linjeskift "
              f"({n_checked} kombinasjoner av innhold og bitstørrelse)")

    needles = (b"file", b"href")
    for data in datasets:
        want = []
        pos = 0
        for line in io.BytesIO(data):
            if any(nd in line for nd in needles):
                want.append((pos, pos + len(line)))
            pos += len(line)
        got = list(xml_stream.lines_with(data, needles))
        assert got == want, (data[:60], got[:3], want[:3])
    _ok(True, "linjene med treff er de samme som ved linjevis lesing (start og slutt)")
    _ok(list(xml_stream.lines_with(b"file file href\nx\nhref", needles)) == [(0, 15), (17, 21)],
        "flere treff på samme linje gir linja én gang; siste linje uten linjeskift tas med")


# ── 2 ────────────────────────────────────────────────────────────────────────

def test_patch_equivalence(tmp: Path) -> None:
    print("\n[2] Tabellfila oppdateres likt som med den gamle fremgangsmåten")
    n = 120
    renames, col_renames, comments = _targets(tmp, n)
    lookup = _lookup(renames, col_renames)
    lc_bytes = {k.encode(): v for k, v in comments.items()}
    op = B.BlobConvertOperation()
    variants = [
        ("én celle per linje", _table(n, False)),
        ("rad på én linje", _table(n, True)),
        ("CRLF", _table(n, False, "\r\n")),
        ("uten XML-deklarasjon", _table(n, False, decl=False)),
        ("siste linje uten linjeskift", _table(n, True, final_eol=False)),
        ("ingen referanser", b'<?xml version="1.0"?>\n<table>\n'
                             + b"<row><c1>filen og href</c1></row>\n" * 300 + b"</table>\n"),
    ]
    sizes = (64, 257, 1024, 4096, 30_000, 1 << 22)
    total = 0
    for name, data in variants:
        ref_file = tmp / "ref.xml"
        ref_file.write_bytes(data)
        want, want_n = _old_patch_file(ref_file, lookup, lc_bytes)
        for cs in sizes:
            f = tmp / "ny.xml"
            f.write_bytes(data)
            msgs: list = []
            got_n = op._patch_xml_file_inplace(
                f, renames, lambda m, lvl="info": msgs.append((lvl, m)),
                col_renames=col_renames, line_comments=comments, chunk_size=cs)
            assert not [m for lvl, m in msgs if lvl == "feil"], msgs
            assert got_n == want_n, (name, cs, got_n, want_n)
            assert f.read_bytes() == want, (name, cs)
            assert not f.with_suffix(".tmp_patch").exists()
            total += 1
        # varianten som holder fila i minnet (små tabeller)
        mem, mem_n = op._patch_xml_streaming(data, "t.xml", renames, lambda *a, **k: None,
                                             col_renames=col_renames, line_comments=comments)
        if want_n:
            assert mem_n == want_n and mem == B._inject_conversion_comment(
                b"".join(ln for ln in _old_lines(ref_file, lookup, lc_bytes))), name
        else:
            assert mem_n == 0 and mem is data, name
    _ok(True, f"identisk fil og samme antall oppdateringer i {total} kombinasjoner "
              f"({len(variants)} tabellvarianter × {len(sizes)} bitstørrelser)")
    _ok(True, "varianten for små tabeller (i minnet) gir også samme resultat")

    # _patch_block mot _patch_lines direkte, med og uten tråder og lager
    data = _table(n, False)
    cache = B._DigestCache()
    for p in set(renames.values()):
        if p.exists() and p.suffix == ".pdf":
            cache.remember(p)
    with cf.ThreadPoolExecutor(4) as pool:
        for kw in ({}, {"pool": pool}, {"pool": pool, "known": cache}, {"known": cache}):
            import io
            want = b"".join(ln for ln, _n in B._patch_lines(
                io.BytesIO(data), lookup, lc_bytes, batch=50, **kw))
            parts, _n = B._patch_block(data, lookup, lc_bytes, batch=50, **kw)
            assert b"".join(parts) == want, kw.keys()
    _ok(True, "_patch_block = _patch_lines med og uten tråder og lagrede MD5-verdier")


def _old_lines(xml_path: Path, lookup, comments):
    """Linjene fra den gamle fremgangsmåten, uten konverteringskommentaren."""
    with open(xml_path, "rb") as src:
        for line in src:
            if b"file" in line or b"href" in line:
                new, n, notes = _old_patch_line_refs(line, lookup, comments)
                if n:
                    for note in notes:
                        new = B._append_xml_comment_to_line(new, note)
                    line = new
            yield line


# ── 3 ────────────────────────────────────────────────────────────────────────

def test_lazy_file_access(tmp: Path) -> None:
    print("\n[3] Den nye fila åpnes bare når cellen har noe som skal oppdateres")
    d = tmp / "lat"
    d.mkdir()
    files = {}
    for i in range(300):
        f = d / f"r{i}.pdf"
        f.write_bytes(b"%PDF" + bytes([i % 250]) * (i + 1))
        files[f"r{i}.bin".encode()] = f
    lookup = B._make_ref_lookup({k: v.name.encode() for k, v in files.items()}, files)
    md5_reads: list = []
    size_reads: list = []
    orig_md5, orig_size = B._file_size_md5, B._file_size
    B._file_size_md5 = lambda p: (md5_reads.append(p), orig_md5(p))[1]
    B._file_size = lambda p: (size_reads.append(p), orig_size(p))[1]
    try:
        cases = {
            "uten length og digest": [f'<c2 file="r{i}.bin"/>\n'.encode() for i in range(300)],
            "bare length": [f'<c2 file="r{i}.bin" length="1"/>\n'.encode() for i in range(300)],
            "length og digest": [f'<c2 file="r{i}.bin" length="1" digestType="MD5" digest="X"/>\n'
                                 .encode() for i in range(300)],
            "bare digest": [f'<c2 file="r{i}.bin" digest="X"/>\n'.encode() for i in range(300)],
        }
        want_reads = {"uten length og digest": (0, 0), "bare length": (0, 300),
                      "length og digest": (300, 0), "bare digest": (300, 0)}
        with cf.ThreadPoolExecutor(4) as pool:
            for name, lines in cases.items():
                data = b"".join(lines)
                B._file_size_md5, B._file_size = orig_md5, orig_size
                want = b"".join(_old_patch_line_refs(ln, lookup)[0] for ln in lines)
                B._file_size_md5 = lambda p: (md5_reads.append(p), orig_md5(p))[1]
                B._file_size = lambda p: (size_reads.append(p), orig_size(p))[1]
                for kw in ({}, {"pool": pool}):
                    md5_reads.clear(); size_reads.clear()
                    parts, n = B._patch_block(data, lookup, **kw)
                    assert b"".join(parts) == want and n == 300, (name, kw.keys())
                    got = (len(md5_reads), len(size_reads))
                    assert got == want_reads[name], (name, kw.keys(), got)
                _ok(True, f"{name}: samme resultat som før — {want_reads[name][0]} filer lest "
                          f"for MD5, {want_reads[name][1]} slått opp for lengde")
    finally:
        B._file_size_md5, B._file_size = orig_md5, orig_size

    # rad på én linje med ulike celler: hver celle får sitt
    line = (b'<row><c2 file="r1.bin"/><c3 file="r2.bin" length="0"/>'
            b'<c4 file="r3.bin" length="0" digest="X"/></row>\n')
    want = _old_patch_line_refs(line, lookup)[0]
    got, n, _ = B._patch_line_refs(line, lookup)
    _ok(got == want and n == 3, "rad på én linje: length og digest bare der de finnes")


# ── 4 ────────────────────────────────────────────────────────────────────────

def test_table_preparation(tmp: Path) -> None:
    print("\n[4] Forarbeidet per tabell bruker mappelista")
    root = tmp / "prep"
    tables = {}
    blobs = {}
    n_files = 400
    for t in (1, 2, 3):
        lob = root / f"content/schema0/table{t}/lob2"
        lob.mkdir(parents=True)
        rows = []
        stis = []
        for i in range(n_files):
            sti = f"content/schema0/table{t}/lob2/record{i}.bin"
            stis.append(sti)
            rows.append(f'<row>\n<c1>{i}</c1>\n<c2 file="record{i}.bin" length="1"/>\n</row>\n')
            if i % 10 == 0:
                (lob / f"record{i}.pdf").write_bytes(b"%PDF" + b"p" * i)    # konvertert
            elif i % 10 == 9:
                pass                                                         # mangler helt
            else:
                (lob / f"record{i}.bin").write_bytes(b"b" * (i + 1))         # uendret
        xml = root / f"content/schema0/table{t}/table{t}.xml"
        xml.write_text('<?xml version="1.0"?>\n<table>\n' + "".join(rows) + "</table>\n", "utf-8")
        tables[f"schema0/table{t}"] = f"content/schema0/table{t}/table{t}.xml"
        blobs[f"schema0/table{t}"] = stis

    exists_calls: list = []
    orig_exists = Path.exists

    def _counting_exists(self, *a, **k):
        if "lob2" in self.parts:
            exists_calls.append(self.name)
        return orig_exists(self, *a, **k)

    op = B.BlobConvertOperation()
    op.params["max_workers"] = 4
    stats = {"xml_updated": 0}
    msgs: list = []
    Path.exists = _counting_exists
    try:
        op._patch_all_xml(tables, blobs, root, {}, {}, stats,
                          lambda m, lvl="info": msgs.append(m), lambda *a, **k: None)
    finally:
        Path.exists = orig_exists

    n_missing = n_files // 10
    _ok(len(exists_calls) <= 3 * (n_missing + 1),
        f"«finnes fila?» spørres bare for filer som ikke står i mappelista: "
        f"{len(exists_calls)} kall for {3 * n_files} filer (før: ett per uendret fil)")
    for t in (1, 2, 3):
        x = (root / f"content/schema0/table{t}/table{t}.xml").read_text("utf-8")
        assert x.count("<!--Dokumentkonvertering (test)-->") == 1
        for i in (0, 10, 390):
            assert f'<c2 file="record{i}.pdf" length="{4 + i}"/>' in x, (t, i)
        for i in (1, 2, 398):
            assert f'<c2 file="record{i}.bin" length="{i + 1}"/>' in x, (t, i)
        for i in (9, 399):
            assert f'<c2 file="record{i}.bin" length="1"/>' in x, (t, i)
    _ok(True, "konvertert fil → nytt navn og ny lengde; uendret fil → riktig lengde; "
              "manglende fil → referansen urørt")
    _ok(stats["xml_updated"] == 3 * (n_files - n_missing),
        f"antall oppdaterte referanser: {stats['xml_updated']}")
    import re
    nums = [int(m.group(1)) for s in msgs for m in [re.search(r"\[(\d+)/3\] ", s)] if m]
    _ok(sorted(nums) == [1, 2, 3], f"hver tabell får sitt eget nummer i loggen: {sorted(nums)}")


# ── 5 ────────────────────────────────────────────────────────────────────────

_META = '''<?xml version="1.0" encoding="UTF-8"?>
<siardArchive xmlns="http://www.bar.admin.ch/xmlns/siard/2/metadata.xsd" version="2.1">
<lobFolder>content</lobFolder>
<schemas><schema><name>s</name><folder>schema0</folder><tables><table>
<name>T</name><folder>table1</folder><columns>
<column><name>id</name><type>INTEGER</type></column>
<column><name>a</name><type>CLOB</type><lobFolder>schema0/table1/lob2</lobFolder></column>
<column><name>b</name><type>BLOB</type><lobFolder>schema0/table1/lob3</lobFolder></column>
<column><name>c</name><type>CLOB</type><lobFolder>schema0/table1/lob4</lobFolder></column>
</columns></table></tables></schema></schemas>
</siardArchive>
'''


def _build_lob_case(root: Path, n: int, one_line: bool) -> Path:
    (root / "header").mkdir(parents=True)
    (root / "header/metadata.xml").write_text(_META, "utf-8")
    tdir = root / "content/schema0/table1"
    for lob in ("lob2", "lob3", "lob4"):
        (tdir / lob).mkdir(parents=True)
    rows = []
    for i in range(n):
        # c2: konvertert til .bin — men hver 20. konvertering «skjedde ikke»:
        #     referansen sier .bin, fila heter fortsatt .txt (hengende)
        ref2 = f"record{i}.bin"
        (tdir / "lob2" / (f"record{i}.txt" if i % 20 == 0 else ref2)).write_bytes(b"2" * 3)
        # c3: full sti, annen bruk av store bokstaver hver 15. (finnes likevel)
        name3 = f"record{i}.bin"
        (tdir / "lob3" / name3).write_bytes(b"3")
        ref3 = "content/schema0/table1/lob3/" + (name3.upper() if i % 15 == 0 else name3)
        # c4: ren tekst, hver 25. referanse mangler helt (ingen kandidat)
        ref4 = f"record{i}.txt"
        if i % 25 != 0:
            (tdir / "lob4" / ref4).write_bytes(b"4")
        cells = [f"<c1>{i}</c1>",
                 f'<c2 file="{ref2}" length="3"/>',
                 f"<c3 fileName='{ref3}' length=\"1\"/>",
                 f'<c4 href="{ref4}"/>',
                 "<c5>tekst om filen record1.bin og file=\"x\" uten celle</c5>"]
        rows.append("<row>" + "".join(cells) + "</row>\n" if one_line
                    else "<row>\n" + "".join(c + "\n" for c in cells) + "</row>\n")
    # to rader som peker på samme fil (navnekollisjon), med og uten full sti
    rows.append('<row><c2 file="record1.bin"/></row>\n')
    rows.append('<row><c2 file="content/schema0/table1/lob2/record1.bin"/></row>\n')
    txml = tdir / "table1.xml"
    txml.write_text('<?xml version="1.0"?>\n<table>\n' + "".join(rows) + "</table>\n", "utf-8")
    return txml


def test_lob_reference_check(tmp: Path) -> None:
    print("\n[5] Kontroll av LOB-referanser og kolonnetyper")
    n = 300
    for one_line in (False, True):
        root = tmp / f"lob_{int(one_line)}"
        txml = _build_lob_case(root, n, one_line)

        by_col = L.scan_table_lob_refs_by_column(txml, (2, 3, 4))
        assert all(by_col[c] == _old_scan_refs(txml, c) for c in (2, 3, 4))
        assert L.scan_table_lob_refs(txml, 3) == _old_scan_refs(txml, 3)
        assert L.scan_table_lob_extensions(txml) == _old_scan_extensions(txml)
        for cs in (50, 333, 4096, 1 << 20):
            got = [(m.group("idx"), m.group("ref")) for m in L._iter_cell_refs(txml, cs)]
            want = []
            with open(txml, "rb") as fh:
                for line in fh:
                    want += [(m.group("idx"), m.group("ref"))
                             for m in L._CELL_FILE_RE.finditer(line)]
            assert got == want, cs
    _ok(True, "referanser per kolonne og filendelser: samme som linjevis lesing "
              "(begge radoppsett, fire bitstørrelser, file/fileName/href)")

    lead = tmp / "lead.xml"
    lead.write_text('<table>\n<c07 file="a.bin"/>\n<c7 file="b.txt"/>\n<c70 file="c.bin"/>\n</table>\n',
                    "utf-8")
    _ok(L.scan_table_lob_refs(lead, 7) == _old_scan_refs(lead, 7) == ["a.bin", "b.txt"],
        "ledende null i cellenavnet (c07) er samme kolonne som c7")

    # omskriving: samme bytes som linje for linje
    root = tmp / "lob_0"
    txml = root / "content/schema0/table1/table1.xml"

    def _to_bin(m):
        if int(m.group("idx")) != 4:
            return m.group(0)
        whole, ref = m.group(0), m.group("ref")
        return whole.replace(ref, ref[:-4] + b".bin") if ref.endswith(b".txt") else whole
    want = _old_rewrite(txml, _to_bin)
    for cs in (64, 1000, 1 << 20):
        f = tmp / "rw.xml"
        shutil.copyfile(txml, f)
        L._rewrite_cell_refs(f, _to_bin, ".t.tmp", cs)
        assert f.read_bytes() == want, cs
        assert not f.with_name(f.name + ".t.tmp").exists()
    _ok(True, "omskriving av referanser gir samme fil som linje for linje (tre bitstørrelser)")

    # hele reparasjonen: funn som før, uten kall per fil / per referanse
    is_file_calls: list = []
    exists_calls: list = []
    orig_is_file, orig_exists = Path.is_file, Path.exists
    Path.is_file = lambda self, *a, **k: (is_file_calls.append(1), orig_is_file(self, *a, **k))[1]

    def _counting_exists(self, *a, **k):
        if self.suffix in (".bin", ".txt", ".BIN"):
            exists_calls.append(self.name)
        return orig_exists(self, *a, **k)
    Path.exists = _counting_exists
    warns: list = []
    opened: list = []
    orig_iter = L._iter_cell_refs
    L._iter_cell_refs = lambda p, *a, **k: (opened.append(p), orig_iter(p, *a, **k))[1]
    try:
        st = L.repair_dangling_lob_refs(root, lambda m, lvl="info": warns.append((lvl, m)))
    finally:
        Path.is_file, Path.exists = orig_is_file, orig_exists
        L._iter_cell_refs = orig_iter
    n_dangling = len(range(0, n, 20))          # c2: .bin-referanse, fila heter .txt
    n_missing = len(range(0, n, 25))           # c4: ingen kandidat
    n_case = len(range(0, n, 15))              # c3: annen bruk av store bokstaver
    _ok(st["refs_repaired"] == n_dangling and st["unresolved"] == n_missing,
        f"{n_dangling} hengende referanser pekt tilbake, {n_missing} uløste meldt")
    x = txml.read_text("utf-8")
    _ok('<c2 file="record0.txt" length="3"/>' in x and '<c2 file="record1.bin" length="3"/>' in x
        and "lob3/RECORD0.BIN'" in x,
        "bare de hengende referansene er endret (annen bruk av store bokstaver er ikke hengende)")
    _ok(st["shared_files"] == 1 and any("brukes av flere rader" in m and "× 3" in m
                                        for _l, m in warns),
        "samme fil referert med filnavn og med full sti telles som én fil (navnekollisjon meldt)")
    _ok(not is_file_calls, "mappene listes uten ett filsystemkall per fil")
    _ok(len(exists_calls) == n_dangling + n_missing + n_case,
        f"«finnes fila?» spørres bare når navnet ikke står i mappelista: "
        f"{len(exists_calls)} kall for {3 * n + 2} referanser")
    _ok(len(opened) == 1, f"tabellfila leses én gang for alle tre LOB-kolonner ({len(opened)})")

    # hele kontrollen: kolonnen med .bin-referanser omtypes, blandet kolonne gjøres homogen
    st2 = L.reconcile_lob_column_types(root)
    meta = (root / "header/metadata.xml").read_text("utf-8")
    _ok(st2["columns_retyped"] == 1 and "<name>a</name><type>BINARY LARGE OBJECT</type>" in meta
        and "<name>c</name><type>CLOB</type>" in meta,
        "CLOB-kolonnen med .bin-filer omtypes; ren tekstkolonne urørt")
    lob2 = sorted(p.suffix for p in (root / "content/schema0/table1/lob2").iterdir())
    _ok(set(lob2) == {".bin"} and st2["files_renamed"] == n_dangling
        and st2["refs_rewritten"] == n_dangling,
        f"blandet kolonne gjort homogen: {st2['files_renamed']} filer og referanser .txt → .bin")
    _ok(L.find_inconsistent_lob_columns(root) == [], "ingen avvik igjen etter rettingen")


# ── 6 ────────────────────────────────────────────────────────────────────────

class _Csv:
    def __init__(self):
        self.rows: list = []
        self.on_write = None

    def write(self, *row):
        self.rows.append(row)

    def __bool__(self):
        return True


def _png() -> bytes:
    import struct
    import zlib

    def chunk(kind: bytes, data: bytes) -> bytes:
        return (struct.pack(">I", len(data)) + kind + data
                + struct.pack(">I", zlib.crc32(kind + data) & 0xFFFFFFFF))
    raw = b"".join(b"\x00" + b"\xff\x00\x00" * 8 for _ in range(8))
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", 8, 8, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(raw)) + chunk(b"IEND", b""))


def _build_keep_case(root: Path, n: int) -> list:
    lob = root / "content/schema0/table0/lob3"
    lob.mkdir(parents=True)
    rels = []
    png = _png()
    for i in range(n):
        kind = i % 4
        if kind == 0:
            p, data = lob / f"record{i}.txt", f"Notat {i}: bare vanlig tekst.\n".encode() * (i + 1)
        elif kind == 1:
            p, data = lob / f"record{i}.bin", f"Tekst i en bin-fil, nummer {i}.\n".encode() * 3
        elif kind == 2:
            p, data = lob / f"record{i}.png", png
        else:
            p, data = (lob / f"record{i}.txt",
                       f'<?xml version="1.0"?>\n<rot><a>{i}</a></rot>\n'.encode())
        p.write_bytes(data)
        rels.append(p.relative_to(root).as_posix())
    return rels


def _run_keep(root: Path, rels: list, standardize: bool, batch: int) -> "tuple[list, dict, dict]":
    op = B.BlobConvertOperation()
    op.params["max_workers"] = 4
    stats = {"detected": 0, "converted": 0, "kept": 0, "failed": 0,
             "xml_updated": 0, "inline_extracted": 0, "missing_blob_refs": 0}
    csv = _Csv()
    registry: dict = {}
    old_std, old_batch = B._get_standardize_bin_ext, B._KEEP_BATCH
    B._get_standardize_bin_ext = lambda: standardize
    B._KEEP_BATCH = batch
    try:
        op._convert_all(
            list(rels), root, stats, lambda m, lvl="info": None, lambda ev, **kw: None,
            "soffice", threading.Event(), threading.Event(),
            csv_log=csv, xml_type_hints=None, err_log=None,
            conversion_registry=registry, creg_lock=threading.Lock(), total_phases=5)
    finally:
        B._get_standardize_bin_ext, B._KEEP_BATCH = old_std, old_batch
    return csv.rows, stats, registry


def test_keep_or_rename(tmp: Path) -> None:
    print("\n[6] «Beholdes/omdøpes»")
    d = tmp / "keep_unit"
    d.mkdir()
    a = d / "a.bin"; a.write_bytes(b"12345")
    b = d / "b.bin"; b.write_bytes(b"123")
    c = d / "c.txt"; c.write_bytes(b"1234567")
    stat_calls: list = []
    orig_stat = os.stat

    def _counting_stat(path, *args, **kw):
        if isinstance(path, str) and path.startswith(str(d)):
            stat_calls.append(path)
        return orig_stat(path, *args, **kw)
    os.stat = _counting_stat
    try:
        _ok(B._keep_or_rename(str(a), None) == (5, 5) and len(stat_calls) == 1,
            "fil som ikke bytter navn: størrelsen fra ett oppslag (før: fem)")
        _ok(B._keep_or_rename(str(d / "mangler.bin"), None) == (0, 0), "manglende fil → 0")
    finally:
        os.stat = orig_stat
    _ok(B._keep_or_rename(str(b), str(d / "b.pdf")) == (3, 3)
        and not b.exists() and (d / "b.pdf").read_bytes() == b"123", "navnebytte utført")
    _ok(B._keep_or_rename(str(a), str(c)) == (5, 7) and a.exists()
        and c.read_bytes() == b"1234567",
        "opptatt målnavn: ingen fil overskrives, og størrelsen er målfilas (som før)")
    _ok(B._keep_or_rename(str(d / "mangler.bin"), str(d / "ny.bin")) == (0, 0)
        and not (d / "ny.bin").exists(), "manglende fil med nytt navn → 0, ingenting opprettet")

    # Navnebytter som avhenger av hverandre tas i rekkefølge, som før
    with cf.ThreadPoolExecutor(8) as pool:
        for rnd in range(20):
            dd = d / f"kjede{rnd}"
            dd.mkdir()
            (dd / "x.bin").write_bytes(b"11")
            (dd / "x.txt").write_bytes(b"2222")
            jobs = [(str(dd / "x.bin"), str(dd / "x.txt")),      # opptatt når den tas først
                    (str(dd / "x.txt"), str(dd / "x.csv"))]      # gjør navnet ledig etterpå
            assert B._keep_jobs_depend(jobs)
            got = B._keep_or_rename_batch(jobs, pool, 8)
            assert got == [(2, 4), (4, 4)], got
            assert sorted(p.name for p in dd.iterdir()) == ["x.bin", "x.csv"], rnd
        _ok(True, "kjede av navnebytter (a→b mens b→c): samme utfall som én og én i rekkefølge, "
                  "20 av 20 ganger")
        dd = d / "uavhengig"
        dd.mkdir()
        jobs = []
        for i in range(500):
            (dd / f"f{i}.bin").write_bytes(b"z" * (i + 1))
            jobs.append((str(dd / f"f{i}.bin"), str(dd / f"f{i}.pdf") if i % 2 else None))
        _ok(not B._keep_jobs_depend(jobs)
            and B._keep_or_rename_batch(jobs, pool, 8) == [(i + 1, i + 1) for i in range(500)]
            and len(list(dd.glob("*.pdf"))) == 250,
            "uavhengige filer behandles parallelt, svarene i samme rekkefølge")
        _ok(B._keep_jobs_depend([("a/x.bin", "a/y.bin"), ("a/z.bin", "a/Y.BIN")])
            and not B._keep_jobs_depend([("a/x.BIN", "a/x.bin"), ("a/z.bin", None)]),
            "to filer til samme navn er avhengige; bytte av bare store/små bokstaver er det ikke")

    n = 41
    results = {}
    for standardize in (True, False):
        for batch in (3, 1000):
            root = tmp / f"keep_{int(standardize)}_{batch}"
            rels = _build_keep_case(root, n)
            rows, stats, registry = _run_keep(root, rels, standardize, batch)
            files = sorted(p.name for p in (root / "content/schema0/table0/lob3").iterdir())
            reg = {k: (v[0].relative_to(root).as_posix(), v[1]) for k, v in registry.items()}
            results[(standardize, batch)] = (rows, stats["kept"], files, reg)
    for standardize in (True, False):
        small, big = results[(standardize, 3)], results[(standardize, 1000)]
        _ok(small == big and small[1] == n and len(small[0]) == n,
            f"«Standardiser .bin» {'på' if standardize else 'av'}: samme CSV-rader i samme "
            f"rekkefølge, samme filer og register med bunker på 3 og 1000 ({n} filer)")

    rows, kept, files, reg = results[(True, 1000)]
    by_file = {r[0].rsplit("/", 1)[-1]: r for r in rows}
    size = lambda name: (tmp / "keep_1_1000/content/schema0/table0/lob3" / name).stat().st_size
    r = by_file["record0.txt"]
    _ok(r[1] == r[4] == size("record0.txt") and r[3] == r[0] and r[5] == "txt"
        and r[6] == "Beholdt originalformat", f"tekstfil beholdt: {r[1:]}")
    r = by_file["record1.bin"]
    _ok(r[3] == r[0] and r[5] == "bin" and r[1] == r[4] == size("record1.bin")
        and r[6] == "Filinnhold: txt - .bin-endelse beholdt", f"tekst i .bin beholder endelsen: {r[1:]}")
    r = by_file["record2.png"]
    _ok(r[3].endswith("/record2.bin") and r[5] == "bin" and r[1] == r[4] == size("record2.bin")
        and "record2.png" not in files and "record2.bin" in files
        and r[6] == "Detektert som png - standardisert til .bin"
        and reg["record2.png"] == (r[3], "Filinnhold : png - Filendelse endret fra .png til .bin"),
        f"bilde med egen endelse standardiseres til .bin og registreres: {r[1:]}")
    r = by_file["record3.txt"]
    _ok(r[3] == r[0] and r[6] == "Filinnhold: xml - .txt-endelse beholdt",
        f"XML i .txt beholder endelsen: {r[1:]}")

    rows, kept, files, reg = results[(False, 1000)]
    by_file = {r[0].rsplit("/", 1)[-1]: r for r in rows}
    r = by_file["record1.bin"]
    _ok(r[3].endswith("/record1.txt") and r[5] == "txt" and "record1.txt" in files
        and "record1.bin" not in files and r[1] == r[4] > 0
        and r[6] == "Detektert som txt - endret filendelse",
        f"«Standardiser .bin» av: tekst i .bin omdøpes til .txt: {r[1:]}")
    r = by_file["record2.png"]
    _ok(r[3] == r[0] and r[6] == "Beholdt originalformat" and not reg,
        f"«Standardiser .bin» av: bildet beholder navnet: {r[1:]}")


# ── 7 ────────────────────────────────────────────────────────────────────────

def test_speed(tmp: Path) -> None:
    print("\n[7] Fart på en tabell med ekte form (én liten celle per linje)")
    d = tmp / "fart"
    d.mkdir()
    n_rows, n_refs = 60_000, 600
    step = n_rows // n_refs
    renames = {}
    for i in range(n_refs):
        f = d / f"record{i * step}.pdf"
        f.write_bytes(b"%PDF" + b"x" * (i % 50))
        renames[f"record{i * step}.bin"] = f
    filler = "".join(f"<c{c}>{c * 37 % 1000}</c{c}>\n" for c in range(3, 60))
    xml = d / "table1.xml"
    with open(xml, "wb") as out:
        out.write(b'<?xml version="1.0" encoding="utf-8"?>\n<table>\n')
        for i in range(n_rows):
            cell = (f'<c2 file="record{i}.bin" length="1"/>\n' if i % step == 0
                    else "<c2>0</c2>\n")
            out.write(f"<row>\n<c1>{i}</c1>\n{cell}{filler}</row>\n".encode())
        out.write(b"</table>\n")
    mb = xml.stat().st_size / 1e6
    n_lines = B._count_lines(xml)
    lookup = _lookup(renames, {})

    t = time.perf_counter()
    want, want_n = _old_patch_file(xml, lookup, {})
    t_old = time.perf_counter() - t
    # Samme arbeid uten skriving til disk (diskens fart varierer for mye til
    # å måle på): les fila og finn og oppdater referansene
    t = time.perf_counter()
    parts_all = []
    got_n = 0
    comment_written = False
    with open(xml, "rb") as src:
        for buf in xml_stream.iter_line_blocks(src):
            parts, k = B._patch_block(buf, lookup, {})
            got_n += k
            for part in parts:
                i = -1 if comment_written else part.find(b"?>")
                if i >= 0:
                    comment_written = True
                    le = part.find(b"\n", i) + 1
                    parts_all += [part[:le], _COMMENT, part[le:]]
                else:
                    parts_all.append(part)
    t_new = time.perf_counter() - t
    _ok(got_n == want_n == n_refs and b"".join(parts_all) == want,
        f"samme innhold ({mb:.0f} MB, {n_lines:,} linjer, {n_refs} referanser)".replace(",", " "))
    _ok(t_new * 5 < t_old,
        f"gjennomgang og oppdatering (uten diskskriving): {mb / t_old:.0f} → "
        f"{mb / t_new:.0f} MB/s ({t_old / t_new:.0f}× raskere)")
    f = d / "ny.xml"
    shutil.copyfile(xml, f)
    t = time.perf_counter()
    file_n = B.BlobConvertOperation()._patch_xml_file_inplace(
        f, renames, lambda *a, **k: None)
    t_file = time.perf_counter() - t
    _ok(file_n == want_n and f.read_bytes() == want,
        f"samme fil når den skrives på disk ({mb / t_file:.0f} MB/s medregnet skriving)")

    t = time.perf_counter()
    old_refs = _old_scan_refs(xml, 2)
    old_ext = _old_scan_extensions(xml)
    t_old = time.perf_counter() - t
    t = time.perf_counter()
    new_refs = L.scan_table_lob_refs_by_column(xml, (2,))[2]
    new_ext = L.scan_table_lob_extensions(xml)
    t_new = time.perf_counter() - t
    _ok(new_refs == old_refs and new_ext == old_ext and len(new_refs) == n_refs,
        "referansekontrollen finner de samme referansene")
    _ok(t_new * 3 < t_old,
        f"lesing av referanser: {2 * mb / t_old:.0f} → {2 * mb / t_new:.0f} MB/s "
        f"({t_old / t_new:.0f}× raskere)")


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="refupd_") as td:
        tmp = Path(td)
        test_line_blocks()
        test_patch_equivalence(tmp)
        test_lazy_file_access(tmp)
        test_table_preparation(tmp)
        test_lob_reference_check(tmp)
        test_keep_or_rename(tmp)
        test_speed(tmp)
    print("\nAlle tester OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
