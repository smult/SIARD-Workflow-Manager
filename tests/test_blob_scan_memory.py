"""
BLOB-steget: fillisting uten ett Path-objekt per fil (des. 2026).

Bakgrunn: med 6 millioner LOB-filer brukte BLOB-steget 10–12 GB før
identifiseringen startet, og programmet forsvant da Windows gikk tom for minne.
To lister holdt ett Path-objekt per fil gjennom hele steget
(``list(content_dir.rglob("*"))`` og ``[extract_dir / z for z in all_blobs]``)
— målt til ca. 1,75 KB per fil.

Verifiserer (kun syntetiske data):
  1. _scan_content_tree gir nøyaktig samme table_blobs / table_xml_map — også
     rekkefølgen — som den gamle rglob-løkka, på et tre med alle variantene
     (schema-nivå, uten schema-nivå, seg-mapper, .xml/.xsd i LOB-mapper, andre
     mapper, blandet store/små bokstaver)
  2. resultatet er ren tekst, og fremdrift meldes underveis
  3. minnet per fil er en brøkdel av det den gamle løkka holdt
  4. Siegfried-forhåndsskannet tar tekststier som de er (ingen kopi per fil) og
     gir samme resultat som med Path-objekter

Kjør:  python -X utf8 tests/test_blob_scan_memory.py
"""
from __future__ import annotations

import re
import sys
import tempfile
import tracemalloc
from collections import defaultdict
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from siard_workflow.operations import blob_convert_operation as bc      # noqa: E402


def _ok(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)
    print(f"  ✓ {msg}")


def _reference_scan(extract_dir: Path) -> "tuple[dict, dict, list]":
    """Løkka slik den var i _process_pipeline til og med v1.5.4 (uendret)."""
    schema_re = re.compile(r"^schema\d+$", re.IGNORECASE)
    table_re  = re.compile(r"^table\d+$",  re.IGNORECASE)
    table_blobs:   dict = defaultdict(list)
    table_xml_map: dict = {}
    all_paths: list = []
    content_dir = extract_dir / "content"
    if content_dir.exists():
        all_paths = list(content_dir.rglob("*"))
        for fp in all_paths:
            if not fp.is_file():
                continue
            rel_parts  = fp.relative_to(extract_dir).parts
            fname_lower = fp.name.lower()
            arc_name   = str(fp.relative_to(extract_dir)).replace("\\", "/")
            _c = len(rel_parts) >= 1 and rel_parts[0].lower() == "content"
            _s = (_c and len(rel_parts) >= 4
                  and schema_re.match(rel_parts[1])
                  and table_re.match(rel_parts[2]))
            _t = (_c and not _s and len(rel_parts) >= 3
                  and table_re.match(rel_parts[1]))
            if _s:
                table_key = f"{rel_parts[1]}/{rel_parts[2]}"
                if len(rel_parts) == 4 and fname_lower.endswith(".xml"):
                    table_xml_map[table_key] = arc_name
                elif not fname_lower.endswith(".xml") and not fname_lower.endswith(".xsd"):
                    table_blobs[table_key].append(arc_name)
            elif _t:
                table_key = f"{rel_parts[1]}/{rel_parts[1]}"
                if len(rel_parts) == 3 and fname_lower.endswith(".xml"):
                    table_xml_map[table_key] = arc_name
                elif not fname_lower.endswith(".xml") and not fname_lower.endswith(".xsd"):
                    table_blobs[table_key].append(arc_name)
    return table_blobs, table_xml_map, all_paths


def _touch(root: Path, rel: str) -> None:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(b"x")


def _build_tree(root: Path) -> None:
    for t in (0, 1, 2, 10, 11, 100):
        base = f"content/schema0/table{t}"
        _touch(root, f"{base}/table{t}.xml")
        _touch(root, f"{base}/table{t}.xsd")
        for lob in (1, 2, 12):
            for i in (1, 2, 3, 10, 21, 100):
                _touch(root, f"{base}/lob{lob}/record{i}.{'bin' if i % 2 else 'txt'}")
    _touch(root, "content/schema0/table1/lob2/record7.xml")          # XML som LOB: ikke med
    _touch(root, "content/schema0/table1/lob2/record8.xsd")          # heller ikke
    _touch(root, "content/schema0/table1/lob2/record9.XML")
    _touch(root, "content/schema0/table1/lob2/UtenEndelse")
    _touch(root, "content/schema0/table1/løs_fil.dat")               # fil rett i tabellmappa
    _touch(root, "content/schema0/table2/lob1/seg0/record500.bin")   # SIARD 2.2-segmenter
    _touch(root, "content/schema0/table2/lob1/seg1/record501.bin")
    _touch(root, "content/schema0/table2/lob1/seg1/dypt/record502.bin")
    _touch(root, "content/schema0/table2/ext_lob/eksternt dokument.pdf")
    _touch(root, "content/Schema1/TABLE3/Table3.xml")                # store bokstaver
    _touch(root, "content/Schema1/TABLE3/LOB4/Record1.BIN")
    _touch(root, "content/schema0/annet/fil.bin")                    # ikke en tabellmappe
    _touch(root, "content/schema0/fil_i_schema.bin")
    _touch(root, "content/fil_i_content.bin")
    _touch(root, "content/table5/table5.xml")                        # uten schema-nivå
    _touch(root, "content/table5/table5.xsd")
    _touch(root, "content/table5/lob1/rec1.bin")
    _touch(root, "content/table5/lob1/seg0/rec2.bin")
    _touch(root, "content/annet/lob1/rec3.bin")
    (root / "content/schema0/table0/tom_mappe").mkdir()
    _touch(root, "header/metadata.xml")                              # utenfor content/


def test_same_as_rglob(tmp: Path) -> None:
    print("test_same_as_rglob")
    root = tmp / "tre"
    _build_tree(root)
    ref_blobs, ref_xml, _paths = _reference_scan(root)
    ticks: list = []
    new_blobs, new_xml = bc._scan_content_tree(root, ticks.append)
    n = sum(len(v) for v in ref_blobs.values())
    _ok(dict(new_xml) == dict(ref_xml) and len(ref_xml) == 8,
        f"table_xml_map lik den gamle løkka ({len(ref_xml)} tabellfiler)")
    _ok({k: sorted(v) for k, v in new_blobs.items()} == {k: sorted(v) for k, v in ref_blobs.items()},
        f"table_blobs har de samme {n} filene per tabell")
    if sys.version_info >= (3, 13):
        _ok(list(new_blobs.items()) == list(ref_blobs.items())
            and list(new_xml.items()) == list(ref_xml.items()),
            "samme rekkefølge på tabeller og filer som rglob ga")
    flat = [p for v in new_blobs.values() for p in v]
    _ok("content/schema0/table2/lob1/seg1/dypt/record502.bin" in flat
        and "content/table5/lob1/seg0/rec2.bin" in new_blobs["table5/table5"]
        and "content/Schema1/TABLE3/LOB4/Record1.BIN" in new_blobs["Schema1/TABLE3"]
        and "content/schema0/table1/løs_fil.dat" in flat
        and not any(p.lower().endswith((".xml", ".xsd")) for p in flat)
        and not any("annet" in p or "fil_i_" in p for p in flat),
        "seg-mapper, uttrekk uten schema-nivå og store bokstaver med; XML/XSD og andre mapper ikke")
    _ok(all(type(p) is str for p in flat) and all(type(v) is str for v in new_xml.values()),
        "resultatet er ren tekst (ingen Path-objekter)")
    empty_blobs, empty_xml = bc._scan_content_tree(tmp / "finnes_ikke")
    _ok(not empty_blobs and not empty_xml, "uten content-mappe: tomt resultat, ingen feil")


def test_memory_and_ticks(tmp: Path) -> None:
    print("test_memory_and_ticks")
    root = tmp / "mange"
    lob = root / "content/schema0/table0/lob1"
    lob.mkdir(parents=True)
    n = 6000
    for i in range(n):
        (lob / f"record{i}.txt").touch()
    (root / "content/schema0/table0/table0.xml").write_bytes(b"<table/>")

    tracemalloc.start()
    base = tracemalloc.get_traced_memory()[0]
    old = _reference_scan(root)                       # holder også all_paths, som før
    old_bytes = tracemalloc.get_traced_memory()[0] - base
    old_n = len(old[0]["schema0/table0"])
    del old
    base = tracemalloc.get_traced_memory()[0]
    ticks: list = []
    new = bc._scan_content_tree(root, ticks.append)
    new_bytes = tracemalloc.get_traced_memory()[0] - base
    tracemalloc.stop()
    _ok(old_n == n == len(new[0]["schema0/table0"]), f"begge fant {n} filer")
    _ok(new_bytes * 3 < old_bytes,
        f"minne per fil: {new_bytes / n:.0f} byte nå, {old_bytes / n:.0f} byte før")
    _ok(ticks and ticks == sorted(ticks) and ticks[-1] <= n + 1,
        f"fremdrift meldt {len(ticks)} ganger underveis")


def test_siegfried_text_paths(tmp: Path) -> None:
    print("test_siegfried_text_paths")
    from siard_workflow.core.identifiers import siegfried as SF
    d = tmp / "sf"
    d.mkdir()
    files = []
    for i in range(5):
        p = d / f"record{i}.txt"
        p.write_bytes(b"tekst")
        files.append(p)

    seen: list = []

    class _Proc:
        returncode = 0

        def __init__(self, chunk):
            import json
            self.stdout = json.dumps({"files": [
                {"filename": c, "matches": [{"id": "x-fmt/111", "format": "Plain Text File",
                                             "mime": "text/plain", "basis": "test", "warning": ""}]}
                for c in chunk]})

    def fake_run(cmd, **_kw):
        chunk = cmd[4:]
        seen.extend(chunk)
        return _Proc(chunk)

    def scan(paths):
        ident = SF.SiegfriedIdentifier.__new__(SF.SiegfriedIdentifier)
        ident.__dict__.update(_cache={}, _stat={}, _match_info={}, logger=None,
                              sf_exe="sf", prescan_reused=0, prescan_scanned=0,
                              prescan_from_logs=0)
        orig = SF.subprocess.run
        SF.subprocess.run = fake_run
        try:
            ident._scan_file_list(list(paths), max_workers=2,
                                  stats=ident._stat_map(paths))
        finally:
            SF.subprocess.run = orig
        return ident

    as_text = [str(p) for p in files]
    seen.clear()
    i_text = scan(as_text)
    passed_same_objects = all(any(s is t for t in as_text) for s in seen)
    seen.clear()
    i_path = scan(files)
    _ok(passed_same_objects and len(i_text._cache) == 5,
        "tekststier sendes til Siegfried som de er — ingen ny kopi per fil")
    _ok(i_text._cache == i_path._cache and i_text._stat == i_path._stat
        and sorted(seen) == sorted(as_text),
        "samme resultat og samme stier som med Path-objekter")


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="blobscan_") as td:
        tmp = Path(td)
        test_same_as_rglob(tmp)
        test_memory_and_ticks(tmp)
        test_siegfried_text_paths(tmp)
    print("\nAlle tester OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
