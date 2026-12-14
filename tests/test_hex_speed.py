"""
HEX Inline Extract — rask filskriving (des. 2026).

Bakgrunn: 5,17 millioner hex-felt tok 8 t 34 min (ca. 170 filer/s). Steget leste
config.json og sjekket mappa for hver fil, og skrev én fil om gangen. Nå leses
innstillingen én gang per tabell og filene skrives bunkevis i en trådgruppe.

Verifiserer (kun syntetiske data):
  1. bunkevis skriving: hver rad får riktig fil/innhold, radrekkefølgen holder,
     ingen kollisjon med filer som finnes, antall nye filer = eksporterte felt
  2. en fil som ikke lar seg skrive: cellen beholder hex-verdien, feilen logges,
     resten av bunken skrives
  3. config.json leses ikke per felt
  4. fremdrift: on_progress kalles, og logglinja har formen kjøreloggen tynner
  5. stopp mellom tabeller: ferdig tabell er endret og omtypet, neste er urørt;
     en tabell som feiler, omtypes ikke
  6. kontrollen etterpå varsler når antall nye filer er lavere enn antall felt

Kjør:  python -X utf8 tests/test_hex_speed.py
"""
from __future__ import annotations

import hashlib
import re
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import settings                                                        # noqa: E402
from siard_workflow.operations import hex_extract_operation as hx      # noqa: E402

_META_NS = "http://www.bar.admin.ch/xmlns/siard/2/metadata.xsd"


def _ok(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)
    print(f"  ✓ {msg}")


def _text(i: int, words: int) -> str:
    return " ".join(f"ord{i}æ{k}" for k in range(words))


def _info(folder: str = "table0", blob: bool = False) -> dict:
    t = "BLOB" if blob else "CLOB"
    return {"schema_folder": "schema0", "folder": folder, "name": folder.upper(),
            "clob_columns": [2], "blob_columns": [2] if blob else [],
            "column_types": {2: t}, "column_names": {2: "notat"},
            "column_orig_types": {}, "column_lob_folders": {}, "db_lob_folder": ""}


def _table(root: Path, rows: list, folder: str = "table0") -> Path:
    t = root / "content" / "schema0" / folder
    t.mkdir(parents=True, exist_ok=True)
    (t / f"{folder}.xml").write_text(
        '<?xml version="1.0" encoding="utf-8"?>\n<table>\n'
        + "".join(f"<row><c1>{i}</c1>{c2}</row>\n" for i, c2 in enumerate(rows, 1))
        + "</table>\n", "utf-8")
    return t


def _rows(xml_path: Path) -> list:
    return list(ET.parse(xml_path).getroot().iter("row"))


def test_batches(tmp: Path) -> None:
    print("test_batches")
    root = tmp / "bunker"
    expected: dict = {}
    cells = []
    for i in range(1, 501):
        if i % 10 == 0:                       # ekstern fil fra originalen: recN+1-kollisjon
            cells.append(f'<c2 file="record{i + 1}.txt" length="8"/>')
            expected[i] = ("orig", f"record{i + 1}.txt")
        elif i % 7 == 0:                      # kort → dekodes inline
            cells.append(f"<c2>{_text(i, 1).encode().hex()}</c2>")
            expected[i] = ("inline", _text(i, 1))
        else:                                 # lang → fil
            cells.append(f"<c2>{_text(i, 30).encode().hex().upper()}</c2>")
            expected[i] = ("file", _text(i, 30).encode())
    t = _table(root, cells)
    (t / "lob2").mkdir()
    for i, (kind, name) in expected.items():
        if kind == "orig":
            (t / "lob2" / name).write_bytes(b"ORIGINAL")
    old = (hx._BATCH_MAX_FILES, hx._BATCH_MAX_ROWS)
    hx._BATCH_MAX_FILES, hx._BATCH_MAX_ROWS = 37, 61       # mange bunker, ujevne grenser
    try:
        stats: dict = {}
        n = hx._process_table_fs(root, _info(), lambda m, lvl="info": None, stats,
                                 min_text_length=30)
    finally:
        hx._BATCH_MAX_FILES, hx._BATCH_MAX_ROWS = old
    rows = _rows(t / "table0.xml")
    _ok([r.findtext("c1") for r in rows] == [str(i) for i in range(1, 501)],
        "500 rader i samme rekkefølge")
    seen, wrong = set(), []
    for i, r in enumerate(rows, 1):
        c2 = r.find("c2")
        kind, val = expected[i]
        if kind == "inline":
            if c2.text != val or c2.get("file"):
                wrong.append(i)
        elif kind == "orig":
            if c2.get("file") != val or (t / "lob2" / val).read_bytes() != b"ORIGINAL":
                wrong.append(i)
        else:
            name = c2.get("file") or ""
            data = (t / "lob2" / name).read_bytes() if name else b""
            if (data != val or c2.get("length") != str(len(val))
                    or c2.get("digest") != hashlib.md5(val).hexdigest().upper()
                    or name in seen or c2.text):
                wrong.append(i)
            seen.add(name)
    n_file = sum(1 for k, _ in expected.values() if k == "file")
    _ok(not wrong, f"hver rad har riktig innhold, lengde og MD5 (avvik: {wrong[:5]})")
    _ok(n == n_file == len(seen) == stats["hex_exported"]
        and len(list((t / "lob2").iterdir())) == n_file + 50,
        f"{n_file} felt → {n_file} nye filer; de 50 fra originalen er urørt")
    _ok(not list(t.glob("*.tmp_hex")), "ingen midlertidig tabellfil igjen")


def test_write_failure(tmp: Path) -> None:
    print("test_write_failure")
    root = tmp / "feil"
    hexes = [_text(i, 30).encode().hex() for i in range(1, 41)]
    t = _table(root, [f"<c2>{h}</c2>" for h in hexes])
    (t / "lob2").mkdir()
    (t / "lob2" / "record5.txt").mkdir()          # en mappe der fila skulle stått
    log: list = []
    stats: dict = {}
    n = hx._process_table_fs(root, _info(), lambda m, lvl="info": log.append((lvl, m)),
                             stats, min_text_length=30)
    rows = _rows(t / "table0.xml")
    c5 = rows[4].find("c2")
    _ok(c5.text == hexes[4] and not c5.attrib,
        "rad 5: fila lot seg ikke skrive → cellen har fortsatt hex-verdien")
    _ok(n == 39 and stats["hex_exported"] == 39
        and all(r.find("c2").get("file") for i, r in enumerate(rows) if i != 4),
        "de 39 andre radene i bunken er eksportert")
    _ok(any(lvl == "feil" and "rad 5/c2" in m for lvl, m in log), "feilen er logget med rad og kolonne")


def test_config_read_once(tmp: Path) -> None:
    print("test_config_read_once")
    root = tmp / "config"
    t = _table(root, [f"<c2>{_text(i, 30).encode().hex()}</c2>" for i in range(1, 301)])
    calls = {"n": 0}
    orig = settings.load_config

    def counting():
        calls["n"] += 1
        return orig()
    settings.load_config = counting
    try:
        n = hx._process_table_fs(root, _info(), lambda m, lvl="info": None, {},
                                 min_text_length=30)
    finally:
        settings.load_config = orig
    _ok(n == 300 and calls["n"] <= 3,
        f"300 filer skrevet med {calls['n']} lesing(er) av config.json (før: én per fil)")
    _ok(len(list((t / "lob2").iterdir())) == 300, "alle 300 filene finnes")


def test_progress(tmp: Path) -> None:
    print("test_progress")
    from siard_workflow.core import file_logger as FL
    root = tmp / "fremdrift"
    _table(root, [f"<c2>{_text(i, 30).encode().hex()}</c2>" for i in range(1, 1001)])
    old = (hx._PROGRESS_GUI_S, hx._PROGRESS_LOG_S)
    hx._PROGRESS_GUI_S = hx._PROGRESS_LOG_S = 0
    seen: list = []
    log: list = []
    try:
        hx._process_table_fs(root, _info(), lambda m, lvl="info": log.append(m), {},
                             min_text_length=30,
                             on_progress=lambda f, text, eta: seen.append((f, text, eta)))
    finally:
        hx._PROGRESS_GUI_S, hx._PROGRESS_LOG_S = old
    _ok(seen and all(0 <= f <= 1 for f, _, _ in seen)
        and [f for f, _, _ in seen] == sorted(f for f, _, _ in seen)
        and "TABLE0: " in seen[-1][1] and "/1 000 rader" in seen[-1][1],
        f"on_progress kalt {len(seen)} ganger med stigende andel og «n/1 000 rader»")
    lines = [m for m in log if "brukt)" in m]
    m = FL._RE_PROGRESS.search(lines[0]) if lines else None
    _ok(bool(m) and m.group(3) == "rader" and FL._to_int(m.group(2)) == 1000
        and re.search(r"TABLE0: \d+ % — ", lines[0]) is not None,
        f"logglinja tynnes av kjøreloggen: «{lines[0].strip() if lines else ''}»")


def _metadata(root: Path, tables: list) -> None:
    """tables: [(mappe, type for kolonne 2)]"""
    (root / "header").mkdir(parents=True, exist_ok=True)
    tabs = "".join(
        f"<table><name>{f.upper()}</name><folder>{f}</folder><columns>"
        f"<column><name>id</name><type>INTEGER</type></column>"
        f"<column><name>notat</name><type>{typ}</type><typeOriginal>{typ.lower()}</typeOriginal>"
        f"</column></columns></table>" for f, typ in tables)
    (root / "header" / "metadata.xml").write_text(
        f'<?xml version="1.0" encoding="utf-8"?>\n<siardArchive xmlns="{_META_NS}" version="2.1">'
        f"<schemas><schema><name>dbo</name><folder>schema0</folder><tables>{tabs}</tables>"
        f"</schema></schemas></siardArchive>", "utf-8")


def _col_type(root: Path, folder: str) -> str:
    ns = {"n": _META_NS}
    for tab in ET.parse(root / "header" / "metadata.xml").getroot().iterfind(".//n:table", ns):
        if tab.findtext("n:folder", namespaces=ns) == folder:
            return tab.findall("n:columns/n:column", ns)[1].findtext("n:type", namespaces=ns)
    return ""


def test_stop_and_retypes(tmp: Path) -> None:
    print("test_stop_and_retypes")
    cells = [f"<c2>{_text(i, 30).encode().hex()}</c2>" for i in range(1, 21)]

    # a) stopp etter første tabell
    root = tmp / "stopp"
    _metadata(root, [("table0", "BLOB"), ("table1", "BLOB")])
    t0, t1 = _table(root, cells, "table0"), _table(root, cells, "table1")
    before1 = (t1 / "table1.xml").read_bytes()
    op = hx.HexExtractOperation()
    op.params = {**op.default_params, "min_text_length": 30}
    op._rowversion_details = []
    calls = {"n": 0}

    def stop():
        calls["n"] += 1
        return calls["n"] > 1                     # første tabell slipper gjennom
    log: list = []
    stats = {"hex_exported": 0, "tables_patched": 0, "hex_skipped": 0}
    try:
        op._process_filesystem(root, stats, lambda m, lvl="info": log.append(m),
                               lambda *a, **k: None, stop)
        stopped = None
    except hx._HexStopped as exc:
        stopped = str(exc)
    _ok(bool(stopped) and "etter 1 av 2 tabeller" in stopped, f"stoppet mellom tabellene: «{stopped}»")
    _ok(len(list((t0 / "lob2").iterdir())) == 20 and (t1 / "table1.xml").read_bytes() == before1
        and not (t1 / "lob2").exists(), "tabell 1 er ferdig (20 filer), tabell 2 er urørt")
    _ok(_col_type(root, "table0") == "CLOB" and _col_type(root, "table1") == "BLOB",
        "den ferdige tabellens tekstkolonne er omtypet BLOB → CLOB, den urørte er ikke")

    # b) tabell 2 feiler (ufullstendig XML): tabell 1 omtypes likevel, tabell 2 ikke
    root = tmp / "feiler"
    _metadata(root, [("table0", "BLOB"), ("table1", "BLOB")])
    _table(root, cells, "table0")
    t1 = _table(root, cells, "table1")
    xml1 = (t1 / "table1.xml").read_bytes()
    (t1 / "table1.xml").write_bytes(xml1[:len(xml1) // 2])        # avkuttet
    op = hx.HexExtractOperation()
    op.params = {**op.default_params, "min_text_length": 30}
    op._rowversion_details = []
    try:
        op._process_filesystem(root, {"hex_exported": 0, "tables_patched": 0, "hex_skipped": 0},
                               lambda m, lvl="info": None, lambda *a, **k: None, None)
        failed = False
    except RuntimeError:
        failed = True
    _ok(failed and _col_type(root, "table0") == "CLOB" and _col_type(root, "table1") == "BLOB",
        "feil i tabell 2: tabell 1 (ferdig) er omtypet, tabell 2 (urørt) er ikke")


def test_growth_check(tmp: Path) -> None:
    print("test_growth_check")
    root = tmp / "kontroll"
    _metadata(root, [("table0", "CLOB")])
    _table(root, [f"<c2>{_text(i, 30).encode().hex()}</c2>" for i in range(1, 11)])
    op = hx.HexExtractOperation()
    op.params = {**op.default_params, "min_text_length": 30}
    op._rowversion_details = []
    log: list = []
    stats = {"hex_exported": 0, "tables_patched": 0, "hex_skipped": 0}
    op._process_filesystem(root, stats, lambda m, lvl="info": log.append((lvl, m)),
                           lambda *a, **k: None, None)
    _ok(any(lvl == "ok" and "LOB-validering OK: 0 → 10" in m for lvl, m in log)
        and "lob_missing" not in stats, "10 felt → 10 nye filer: validering OK")

    # Simuler overskriving: to felt havner på samme filnavn (som i v1.4.15)
    root = tmp / "kontroll2"
    _metadata(root, [("table0", "CLOB")])
    _table(root, [f"<c2>{_text(i, 30).encode().hex()}</c2>" for i in range(1, 11)])
    orig = hx.LobNameAllocator.take
    hx.LobNameAllocator.take = lambda self, d, stem: "record1" if stem in ("record2", "record3") else stem
    log = []
    stats = {"hex_exported": 0, "tables_patched": 0, "hex_skipped": 0}
    try:
        op._process_filesystem(root, stats, lambda m, lvl="info": log.append((lvl, m)),
                               lambda *a, **k: None, None)
    finally:
        hx.LobNameAllocator.take = orig
    _ok(stats.get("lob_missing") == 2
        and any(lvl == "warn" and "2 fil(er) mangler" in m for lvl, m in log),
        "10 felt, men bare 8 nye filer → advarsel om 2 filer som mangler")


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="hexfart_") as td:
        tmp = Path(td)
        test_batches(tmp)
        test_write_failure(tmp)
        test_config_read_once(tmp)
        test_progress(tmp)
        test_stop_and_retypes(tmp)
        test_growth_check(tmp)
    print("\nAlle tester OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
