"""
Feiloversikt som kan følges opp, og lengde/MD5 bare for filer som er rørt.

Bakgrunn (Kristiansand, Visma HsPro, des. 2026): 66 filer lot seg ikke
konvertere. Det var fire unike filer i mange kopier — tre Word-dokumenter og
én RTF-fil som fagsystemet hadde tekstbehandlet da de ble laget fra mal
(«|…|» → mellomrom, «"» → «'», tabulator og linjeskift fjernet). Programmet
meldte «Arkivet kunne ikke pakkes ut» og «source file could not be loaded»,
uten rad eller nøkkel å slå opp på. I samme kjøring ble lengde og MD5 beregnet
på nytt for 1,4 mill. filer som ikke var rørt.

Verifiserer (alt på syntetiske data):
  1. skadet Office-pakke gjenkjennes og beskrives; hel pakke og vanlig zip ikke
  2. uskadd utgave med riktig lengde finnes igjen i samme mappe
  3. RTF: gruppe uten avslutning / avslutning uten gruppe
  4. rad og primærnøkkel slås opp i tabellfila
  5. feiloversikten: like filer (MD5), rad, nøkkel, RTF-årsak, merknad —
     i registeret, regnearket og loggen
  6. urørte filer: length/digest blir stående, fila slås ikke opp; rørte
     filer beregnes som før
  7. progresjonsfila husker når steget først startet — også etter «start på nytt»
  8. hele BLOB-steget på et lite uttrekk (krever LibreOffice), med kjørerapport
  9. en beholdt PDF som Ghostscript bytter ut får ny lengde/MD5 (krever Ghostscript)

Kjør:  python -X utf8 tests/test_failure_diagnosis.py
"""
from __future__ import annotations

import csv
import hashlib
import io
import os
import random
import re
import sys
import tempfile
import threading
import time
import zipfile
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))


def _ok(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)
    print(f"  ✓ {msg}")


def _hspro(data: bytes) -> bytes:
    """Tekstbehandlingen som ødela filene: «|…|» → mellomrom, «"» → «'», TAB/LF bort."""
    data = re.sub(rb"\|[^|]*\|", b" ", data)
    return data.replace(b'"', b"'").replace(b"\t", b"").replace(b"\n", b"")


_WORDS = ("vedtak sak bruker tiltak dato melding journal notat plan avtale kommune "
          "tjeneste søknad klage svar vurdering oppfølging kontakt samtale rapport").split()


def _xml(rnd: random.Random, n: int) -> bytes:
    return ("<?xml version=\"1.0\"?>\n<w:doc>\n" + "".join(
        f"\t<w:p id=\"{rnd.randrange(10**6)}\">{' '.join(rnd.choices(_WORDS, k=9))}</w:p>\n"
        for _ in range(n)) + "</w:doc>\n").encode("utf-8")


# Tolv deler: antallet står i sluttposten, og 9 (TAB) eller 10 (LF) ville blitt
# fjernet av tekstbehandlingen — da er lengden pakken oppgir ikke lenger lesbar
_PARTS = ("[Content_Types].xml", "_rels/.rels", "word/document.xml", "word/styles.xml",
          "word/settings.xml", "word/fontTable.xml", "word/theme/theme1.xml",
          "word/webSettings.xml", "word/numbering.xml", "word/_rels/document.xml.rels",
          "docProps/core.xml", "docProps/app.xml")


def _fake_docx(seed: int, parts=_PARTS) -> bytes:
    rnd = random.Random(seed)
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w", zipfile.ZIP_DEFLATED) as z:
        for name in parts:
            z.writestr(name, _xml(rnd, 60 if name == "word/document.xml" else 12))
    return b.getvalue()


def _damaged_pair(make=_fake_docx):
    """(hel pakke, skadet kopi) der sluttposten og nok av katalogen har overlevd."""
    from siard_workflow.core import lob_damage as D
    for seed in range(400):
        whole = make(seed)
        bad = _hspro(whole)
        if D._expected_length(bad) != len(whole) or not D.text_filtered(bad):
            continue
        with zipfile.ZipFile(io.BytesIO(whole)) as z:
            crc = {i.filename.encode(): i.CRC for i in z.infolist()}
        ent = D.central_entries(bad)
        same = sum(1 for n, c in ent.items() if crc.get(n) == c)
        if len(ent) >= 3 and same >= max(3, (len(ent) + 1) // 2):
            return whole, bad
    raise AssertionError("fant ingen syntetisk pakke der katalogen overlever skaden")


# ── 1–2. Skadet Office-pakke ─────────────────────────────────────────────────

def test_ooxml_damage(tmp: Path) -> None:
    print("test_ooxml_damage")
    from siard_workflow.core import lob_damage as D
    whole, bad = _damaged_pair()
    d = tmp / "ooxml"
    d.mkdir()
    (d / "record0.bin").write_bytes(whole)
    (d / "record1.bin").write_bytes(bad)
    (d / "record2.bin").write_bytes(bad)
    _ok(D.ooxml_damage(d / "record0.bin") is None, "hel pakke: ingen skade")
    dmg = D.ooxml_damage(d / "record1.bin")
    _ok(dmg is not None and dmg["ext"] == "docx" and dmg["text_filtered"]
        and dmg["expected"] == len(whole) and dmg["size"] == len(bad),
        f"skadet pakke gjenkjent som Word, {len(bad)} av {len(whole)} byte")
    _ok(dmg["reason"].startswith("Skadet Word-dokument (DOCX): ")
        and "av opprinnelig" in dmg["reason"] and "tekstbehandlet i kildesystemet" in dmg["reason"]
        and "kan ikke repareres" in dmg["reason"], f"årsak: {dmg['reason'][:90]}…")

    # Avkuttet (ikke tekstbehandlet): ingen sluttpost
    (d / "kutt.bin").write_bytes(whole[:len(whole) // 2])
    cut = D.ooxml_damage(d / "kutt.bin")
    _ok(cut is not None and not cut["text_filtered"] and cut["expected"] is None
        and cut["reason"] == "Skadet Word-dokument (DOCX): pakken (zip) kan ikke leses",
        f"avkuttet pakke: {cut and cut['reason']}")
    # Feil i innholdet, men lesbar katalog
    pos = whole.find(b"word/document.xml") + 60
    (d / "crc.bin").write_bytes(whole[:pos] + bytes([whole[pos] ^ 0x55]) + whole[pos + 1:])
    crc = D.ooxml_damage(d / "crc.bin")
    _ok(crc is not None and crc["ext"] == "docx" and "Skadet Word-dokument" in crc["reason"],
        f"feil i en del: {crc and crc['reason'][:80]}")
    # Regneark gjenkjennes som regneark
    x_whole, x_bad = _damaged_pair(lambda s: _fake_docx(s, tuple(
        p.replace("word/", "xl/") for p in _PARTS)))
    (d / "x.bin").write_bytes(x_bad)
    _ok(D.ooxml_damage(d / "x.bin")["ext"] == "xlsx", "skadet XLSX gjenkjent som regneark")
    # Vanlig zip (ikke Office) er ikke vår sak — heller ikke når den er skadet
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("a.txt", "hei " * 4000)
    (d / "zip.bin").write_bytes(b.getvalue()[:300])
    (d / "tekst.bin").write_bytes(b"ikke en zip")
    _ok(D.ooxml_damage(d / "zip.bin") is None and D.ooxml_damage(d / "tekst.bin") is None
        and D.ooxml_damage(d / "finnes-ikke") is None, "vanlig zip og andre filer: None")

    # Uskadd utgave i samme mappe
    (d / "annen.bin").write_bytes(_fake_docx(9999)[:len(whole)].ljust(len(whole), b"x"))
    sizes = D.files_with_sizes(d, {len(whole)})
    _ok(sorted(sizes.get(len(whole), [])) == ["annen.bin", "crc.bin", "record0.bin"],
        "filer med lengden pakken selv oppgir finnes med ett mappeoppslag")
    _ok(D.find_intact_original(dmg, d, sizes[len(whole)],
                               skip={"record1.bin", "record2.bin"}) == "record0.bin",
        "uskadd utgave funnet (samme deler og kontrollsummer) — ikke en tilfeldig eller "
        "skadet fil med samme lengde")
    _ok(D.find_intact_original(cut, d) is None, "uten oppgitt lengde: ingen leting")
    size, md5 = D.file_md5(d / "record1.bin")
    _ok(size == len(bad) and md5 == hashlib.md5(bad).hexdigest().upper(), "file_md5")


# ── 3. RTF ───────────────────────────────────────────────────────────────────

def test_rtf(tmp: Path) -> None:
    print("test_rtf")
    from siard_workflow.core import lob_damage as D
    good = (rb"{\rtf1\ansi{\fonttbl{\f0 Arial;}}{\header\pard topp\par}"
            rb"\pard tekst med \{ og \} og \\ \bin5 {{{{{\par}")
    cases = {
        "ok.rtf": (good, None),
        "aapen.rtf": (good.replace(rb"topp\par}", rb"topp\par"), "1 gruppe uten avslutning"),
        "to.rtf": (good[:-1].replace(rb"topp\par}", rb"topp\par"), "2 grupper uten avslutning"),
        "lukket.rtf": (good + b"}", "avslutning uten tilhørende gruppe"),
        "tidlig.rtf": (good.replace(rb"topp\par}", rb"topp\par}}") + b"{", "avslutning uten"),
        "tekst.rtf": (b"ikke rtf {{{", None),
    }
    for name, (data, want) in cases.items():
        (tmp / name).write_bytes(data)
        got = D.rtf_problem(tmp / name)
        _ok((got is None) if want is None else (got is not None and want in got),
            f"{name}: {got or 'i orden'}")
    _ok(D.rtf_balance(tmp / "ok.rtf") == (0, 0) and D.rtf_balance(tmp / "tekst.rtf") is None,
        "\\{, \\} og \\binN-data telles ikke som grupper")


# ── 4. Rad og primærnøkkel ───────────────────────────────────────────────────

_META = ('<?xml version="1.0"?><siardArchive xmlns="http://www.bar.admin.ch/xmlns/siard/2/metadata.xsd">'
         '<lobFolder>content</lobFolder><schemas><schema><name>dbo</name><folder>schema0</folder>'
         '<tables><table><name>DavItem</name><folder>table0</folder><columns>'
         '<column><name>ItemId</name><type>INTEGER</type></column>'
         '<column><name>Content</name><lobFolder>schema0/table0/lob2</lobFolder><type>BLOB</type></column>'
         '<column><name>Tittel</name><type>VARCHAR(50)</type></column>'
         '<column><name>Vedlegg</name><lobFolder>schema0/table0/lob4</lobFolder><type>BLOB</type></column>'
         '</columns><primaryKey><name>PK</name><column>ItemId</column></primaryKey>'
         '<rows>9</rows></table>'
         '<table><name>Uten</name><folder>table1</folder><columns>'
         '<column><name>a</name><type>INTEGER</type></column>'
         '<column><name>b</name><lobFolder>schema0/table1/lob2</lobFolder><type>BLOB</type></column>'
         '</columns><rows>2</rows></table>'
         '</tables></schema></schemas></siardArchive>')


def _siard(root: Path) -> Path:
    (root / "header").mkdir(parents=True)
    (root / "header/metadata.xml").write_text(_META, "utf-8")
    for d in ("table0/lob2", "table0/lob4", "table1/lob2"):
        (root / "content/schema0" / d).mkdir(parents=True)
    return root / "content/schema0/table0/lob2"


def _digest_attrs(data: bytes) -> str:
    return (f'length="{len(data)}" digestType="MD5" '
            f'digest="{hashlib.md5(data).hexdigest().upper()}"')


def test_row_lookup(tmp: Path) -> None:
    print("test_row_lookup")
    from siard_workflow.core import lob_rows as R
    root = tmp / "rader"
    _siard(root)
    rows = []
    for i in range(1, 2001):
        key = 5000 + i
        if i % 2:           # hele raden på én linje, bare filnavn
            rows.append(f'<row><c1>{key}</c1><c2 file="record{i - 1}.bin" length="3"/>'
                        f'<c3>a &amp; b</c3><c4 file="record{i - 1}.bin" length="1"/></row>\n')
        else:               # én celle per linje, full sti
            rows.append(f'<row>\n<c1>{key}</c1>\n'
                        f'<c2 file="content/schema0/table0/lob2/record{i - 1}.docx" length="3"/>\n'
                        f'<c3>x</c3>\n</row>\n')
    xml = root / "content/schema0/table0/table0.xml"
    xml.write_text('<?xml version="1.0"?>\n<table>\n' + "".join(rows) + "</table>\n", "utf-8")
    (root / "content/schema0/table1/table1.xml").write_text(
        '<table>\n<row><c1>1</c1><c2 file="record0.bin"/></row>\n'
        '<row><c1>2</c1><c2 file="record1.bin"/></row>\n</table>\n', "utf-8")

    info = R.table_info(root)
    _ok(info["schema0/table0"].name == "dbo.DavItem" and info["schema0/table0"].pk_cols == [1]
        and info["schema0/table1"].pk_cols == [], "primærnøkkel-kolonner fra metadata.xml")
    paths = ["content/schema0/table0/lob2/record0.bin",        # rad 1
             "content/schema0/table0/lob2/record1999.docx",    # rad 2000 (full sti i XML)
             "content/schema0/table0/lob4/record0.bin",        # samme navn, annen kolonne
             "content/schema0/table0/lob4/record1234.bin",     # rad 1235
             "content/schema0/table0/lob2/record777.docx",     # rad 778
             "content/schema0/table0/lob2/finnes-ikke.bin",
             "content/schema0/table1/lob2/record1.bin",        # tabell uten primærnøkkel
             "header/metadata.xml"]
    for chunk in (64, 4096, 1 << 20):
        found = R.scan_table(xml, {"record0.bin": {"lob2", "lob4"}, "record1999.docx": {"lob2"},
                                   "record1234.bin": {"lob4"}}, info["schema0/table0"], chunk)
        _ok(found == {("lob2", "record0.bin"): (1, "ItemId=5001"),
                      ("lob4", "record0.bin"): (1, "ItemId=5001"),
                      ("lob2", "record1999.docx"): (2000, "ItemId=7000"),
                      ("lob4", "record1234.bin"): (1235, "ItemId=6235")},
            f"rad og nøkkel riktig med biter på {chunk} byte")
    got = R.lookup_rows(root, paths)
    _ok(got[paths[0]] == ("dbo.DavItem", 1, "ItemId=5001")
        and got[paths[1]] == ("dbo.DavItem", 2000, "ItemId=7000")
        and got[paths[2]] == ("dbo.DavItem", 1, "ItemId=5001")
        and got[paths[3]] == ("dbo.DavItem", 1235, "ItemId=6235")
        and got[paths[4]] == ("dbo.DavItem", 778, "ItemId=5778"),
        "lookup_rows: begge radoppsett, filnavn og full sti, to LOB-kolonner med samme filnavn")
    _ok(got[paths[6]] == ("dbo.Uten", 2, "") and paths[5] not in got and paths[7] not in got,
        "tabell uten primærnøkkel gir bare radnummer; ukjente filer er ikke med")


# ── 5. Feiloversikten ────────────────────────────────────────────────────────

def test_enrich(tmp: Path) -> None:
    print("test_enrich")
    from siard_workflow.core.blob_csv_logger import ConversionErrorLogger as L
    from siard_workflow.operations.depot_reports import _read_error_log
    root = tmp / "feil"
    lob = _siard(root)
    whole, bad = _damaged_pair()
    rtf = rb"{\rtf1\ansi{\header\pard topp\par\pard tekst\par}"        # én gruppe åpen
    doc = b"\xd0\xcf\x11\xe0" + b"x" * 500
    # Slik mappa ser ut ETTER konverteringen: den hele pakken er blitt PDF,
    # de som ikke lot seg konvertere har fått riktig filendelse
    files = {"record0.pdf": b"%PDF-1.4 konvertert", "record1.docx": bad, "record2.docx": bad,
             "record3.docx": bad, "record4.rtf": rtf, "record5.rtf": rtf, "record6.doc": doc,
             "record7.pdf": b"%PDF signert"}
    for name, data in files.items():
        (lob / name).write_bytes(data)
    (root / "content/schema0/table0/table0.xml").write_text(
        "<table>\n" + "".join(
            f'<row><c1>{900 + i}</c1><c2 file="{name}" {_digest_attrs(data)}/></row>\n'
            for i, (name, data) in enumerate(files.items())) + "</table>\n", "utf-8")
    P = "content/schema0/table0/lob2/"
    lo_err = "Error: source file could not be loaded"
    log = L(tmp / "feil_logg", "Test")
    log.__enter__()
    log.attach_siard(root)
    dmg_reason = "Skadet Word-dokument (DOCX): 1 av opprinnelig 2 byte"
    for i in (1, 2, 3):
        log.write(P + f"record{i}.bin", "docx", dmg_reason + " — original beholdt", "skadet")
        log.set_related(P + f"record{i}.bin", P + "record0.bin")
    log.write(P + "record4.bin", "rtf", lo_err)                       # → skadet (klassifisert)
    log.write(P + "record5.bin", "rtf", "Ingen PDF produsert")        # → konverteringsfeil
    log.write(P + "record6.bin", "doc", "tidsavbrudd etter 300 s")
    log.write(P + "record7.pdf", "pdf", "Digitalt signert PDF — beholdt uendret", "signert")
    log.write("content/schema0/table0/table0.xml::record99.bin", "bin", "finnes ikke", "mangler")
    log.write(P + "record8.zip!a/b.doc", "doc", "Ingen PDF produsert")
    before = {p.name: p.read_bytes() for p in lob.iterdir()}
    msgs: list = []
    res = log.enrich(root, lambda m, lvl="info": msgs.append(m))
    _ok({p.name: p.read_bytes() for p in lob.iterdir()} == before, "ingen filer i SIARD-en endret")
    _ok(res["files"] == 6 and res["unique"] == 3
        and res["text"] == "6 filer – 3 unike (3 + 2 kopier, 1 enkeltfil)",
        f"like filer gruppert på MD5: {res['text']}")
    log.write(P + "record9.bin", "doc", "Ingen PDF produsert")        # etter enrich: fortsatt mulig
    sm = log.summary()
    by = {e["fil"].split("/")[-1]: e for e in sm["entries"]}
    _ok([by[f"record{i}.bin"]["rad"] for i in (1, 2, 3, 4, 5, 6)] == [2, 3, 4, 5, 6, 7]
        and by["record1.bin"]["nokkel"] == "ItemId=901"
        and by["record6.bin"]["nokkel"] == "ItemId=906",
        "hver fil har radnummer og primærnøkkel (også når fila har byttet endelse)")
    _ok(by["record2.bin"]["md5"] == hashlib.md5(bad).hexdigest().upper()
        and by["record2.bin"]["like"] == 3 and by["record6.bin"]["like"] == 1,
        "MD5 og antall like per fil")
    r4, r5 = by["record4.bin"], by["record5.bin"]
    _ok(r4["arsak"] == f"RTF-strukturen er skadet: 1 gruppe uten avslutning — {lo_err}"
        and r5["arsak"].startswith("RTF-strukturen er skadet: 1 gruppe uten avslutning — ")
        and r4["kategori"] == r5["kategori"] == "skadet",
        "RTF med gruppe uten avslutning: årsaken står først, kategori «skadet»")
    _ok(sm["counts"] == {"konverteringsfeil": 2, "tidsavbrudd": 1, "skadet": 5, "mangler": 1,
                         "signert": 1} and sm["total"] == 10 and sm["failed_total"] == 9,
        f"opptellingen følger med ({sm['counts']})")
    _ok("record0.pdf (rad 1)" in by["record1.bin"]["merknad"]
        and "Uskadd fil" in by["record1.bin"]["merknad"]
        and "Én av 3 like filer" in by["record1.bin"]["merknad"],
        f"merknad: {by['record1.bin']['merknad']}")
    _ok("rad" not in by["record7.pdf"] and "md5" not in by["record7.pdf"]
        and "rad" not in by["record8.zip!a"] if "record8.zip!a" in by else True,
        "signerte PDF-er og filer i arkiver slås ikke opp")
    g = sm["identical"]["groups"]
    _ok([x["antall"] for x in g] == [3, 2, 1] and g[0]["rader"] == [2, 3, 4]
        and g[0]["format"] == "docx" and g[0]["merknad"].startswith("Uskadd fil")
        and g[0]["merknad"].endswith("record0.pdf (rad 1)") and g[1]["merknad"] == "",
        "gruppene: antall, rader og merknad")
    log.__exit__(None, None, None)

    with open(sm["csv_path"], encoding="utf-8-sig", newline="") as f:
        rows = list(csv.reader(f, delimiter=";"))
    _ok(rows[0] == L.CSV_HEADER and len(rows) == 11 and all(len(r) == 10 for r in rows),
        "regnearket: alle rader, ti kolonner — også raden skrevet etterpå")
    c = {r[0].split("/")[-1]: r for r in rows[1:]}
    _ok(c["record2.bin"][5:9] == ["3", "ItemId=902", hashlib.md5(bad).hexdigest().upper(), "3"]
        and c["record4.bin"][3] == "Skadet fil / kan ikke åpnes"
        and c["record4.bin"][4].startswith("RTF-strukturen er skadet")
        and c["record6.bin"][5:9] == ["7", "ItemId=906", hashlib.md5(doc).hexdigest().upper(), ""]
        and c["record7.pdf"][5:] == [""] * 5 and c["record9.bin"][5:] == [""] * 5,
        "regnearket: rad, primærnøkkel, MD5, antall like og ny RTF-årsak")
    text = Path(sm["log_path"]).read_text("utf-8")
    _ok("RAD I TABELLEN OG LIKE FILER — 6 filer – 3 unike (3 + 2 kopier, 1 enkeltfil)" in text
        and "3 like filer  ·  DOCX" in text and "dbo.DavItem.Content — rad 2, 3, 4" in text
        and "ItemId=" not in text, "loggen: oversikt over like filer med rader (nøkler bare i regnearket)")
    _ok(text.index("RAD I TABELLEN") < text.index("OPPSUMMERING"), "oppsummeringen står sist")
    parsed = _read_error_log(Path(sm["log_path"]))
    _ok(len(parsed) == 10 and sum("RTF-strukturen" in p["msg"] for p in parsed) == 2
        and sum(p["msg"].startswith("skadet") for p in parsed) == 5,
        "depotrapportene leser fortsatt loggen: ti linjer, RTF-linjene rettet")
    _ok(L.identical_text(66, [31, 25, 7, 3]) == "66 filer – 4 unike (31 + 25 + 7 + 3 kopier)",
        "66 filer – 4 unike (31 + 25 + 7 + 3 kopier)")
    mem = L(None)
    mem.__enter__(); mem.write("a/b.doc", "doc", "x")
    _ok(mem.enrich() == {} and mem.summary()["identical"] == {},
        "uten utpakket SIARD: ingenting å slå opp")


# ── 6. Urørte filer ──────────────────────────────────────────────────────────

def test_unchanged(tmp: Path) -> None:
    print("test_unchanged")
    import siard_workflow.operations.blob_convert_operation as B
    d = tmp / "urort"
    d.mkdir()
    now_fs = B._fs_clock_ns(d)
    _ok(now_fs is not None and abs(now_fs - time.time_ns()) < 5e9 and not list(d.iterdir()),
        "filsystemets klokke leses uten å etterlate filer")
    old = time.time() - 3600
    data = {"a.bin": b"A" * 10, "b.docx": b"B" * 20, "c.pdf": b"C" * 30, "d.pdf": b"D" * 40,
            "e.txt": b"E" * 50}
    for name, content in data.items():
        (d / name).write_bytes(content)
        if name != "e.txt":
            os.utime(d / name, (old, old))
    (d / "b.bin").write_bytes(data["b.docx"])
    os.utime(d / "b.bin", (old, old))
    (d / "b.docx").unlink()

    # Beholdt-løkka: mtime fra det samme oppslaget, navnebytte endrer det ikke
    jobs = [(str(d / "a.bin"), None), (str(d / "b.bin"), str(d / "b.docx")),
            (str(d / "e.txt"), None), (str(d / "mangler.bin"), None)]
    full = B._keep_or_rename_batch(jobs, full=True)
    _ok([r[:2] for r in full] == [(10, 10), (20, 20), (50, 50), (0, 0)]
        and B._keep_or_rename_batch([(str(d / "a.bin"), None)]) == [(10, 10)]
        and (d / "b.docx").exists(), "størrelser som før; navnebyttet gjort")
    un = B._UnchangedLobs(now_fs)
    added = [un.add(j[1] or j[0], r[2]) for j, r in zip(jobs, full)]
    _ok(added == [True, True, False, False],
        "urørt = endret før steget startet; ny fil og manglende fil er ikke urørt")
    un.add(str(d / "d.pdf"), os.stat(d / "d.pdf").st_mtime_ns)
    un.touch(d / "d.pdf")                       # Ghostscript har byttet den ut
    un.freeze()
    _ok((d / "a.bin") in un and str(d / "b.docx") in un and (d / "A.BIN") in un
        and (d / "d.pdf") not in un and (d / "c.pdf") not in un and (d / "e.txt") not in un,
        "oppslag på sti; en fil steget har skrevet til er aldri urørt")

    wrong = 'length="999" digestType="MD5" digest="' + "0" * 32 + '"'
    lines = [
        f'<row><c1>1</c1><c2 file="a.bin" {wrong}/></row>',            # urørt, samme navn
        f'<row><c1>2</c1><c2 file="b.bin" {wrong}/></row>',            # urørt, nytt navn
        f'<row><c1>3</c1><c2 file="c.doc" {wrong}/></row>',            # konvertert
        f'<row><c1>4</c1><c2 file="d.pdf" {wrong}/></row>',            # beholdt, men byttet ut
        f'<row><c1>5</c1><c2 file="e.txt" {wrong}/></row>',            # beholdt, endret nylig
    ]
    buf = ("<table>\n" + "\n".join(lines) + "\n</table>\n").encode()
    targets = {"a.bin": "a.bin", "b.bin": "b.docx", "c.doc": "c.pdf", "d.pdf": "d.pdf",
               "e.txt": "e.txt"}
    ren_b = {k.encode(): v.encode() for k, v in targets.items()}
    ren_p = {k.encode(): d / v for k, v in targets.items()}
    lookup = B._make_ref_lookup(ren_b, ren_p)

    # Urørte filer skal ikke engang slås opp — fjern dem fra disk
    hidden = tmp / "gjemt"
    hidden.mkdir()
    for name in ("a.bin", "b.docx"):
        os.replace(d / name, hidden / name)
    parts, n = B._patch_block(buf, lookup, unchanged=un)
    out = b"".join(parts).decode().splitlines()
    _ok(out[1] == lines[0], "urørt fil med samme navn: linja står som den var")
    _ok(out[2] == lines[1].replace("b.bin", "b.docx"),
        "urørt fil med nytt navn: bare filnavnet rettes, length/digest står")
    for i, name in ((3, "c.pdf"), (4, "d.pdf"), (5, "e.txt")):
        _ok(_digest_attrs(data[name]) in out[i] and f'file="{name}"' in out[i],
            f"{name}: rørt eller ny → lengde og MD5 beregnet")
    _ok(n == 4 and un.kept == 2, "fire referanser oppdatert, to urørte ikke beregnet")
    _ok(B._ref_needs(buf, lookup, un) == [(d / "c.pdf", True), (d / "d.pdf", True),
                                          (d / "e.txt", True)],
        "forhåndsberegningen ber bare om filene som er rørt")
    ref = [ln for ln, _n in B._patch_lines(buf.split(b"\n"), lookup, unchanged=un)]
    _ok(b"\n".join(ref) == b"".join(parts), "_patch_lines gir det samme")
    # Uten registeret: alt beregnes som før (de urørte filene må da finnes)
    for name in ("a.bin", "b.docx"):
        os.replace(hidden / name, d / name)
    parts0, n0 = B._patch_block(buf, lookup)
    out0 = b"".join(parts0).decode()
    _ok(n0 == 5 and all(_digest_attrs(data[t]) in out0 for t in targets.values()),
        "uten registeret: alle fem beregnes, som før")


# ── 7. Progresjonsfila ───────────────────────────────────────────────────────

def test_progress_start(tmp: Path) -> None:
    print("test_progress_start")
    from siard_workflow.core.blob_progress import BlobProgress, forget
    ex = tmp / "utpakket"
    ex.mkdir()
    pp = tmp / "x_blob_progress.tsv"
    bp = BlobProgress(pp, ex, {"a": 1})
    _ok(bp.load() == 0 and bp.started_ns is None, "ingen fil: ny start")
    bp.open(append=False)
    bp.record_started(1234567890123)
    bp.record_done("content/schema0/table0/lob2/record1.bin", "x.pdf", "ok")
    bp.close()
    bp2 = BlobProgress(pp, ex, {"a": 1})
    _ok(bp2.load() == 1 and bp2.started_ns == 1234567890123, "fortsettelse: første start huskes")
    _ok(forget(pp) and pp.exists(), "«start på nytt» beholder fila")
    bp3 = BlobProgress(pp, ex, {"a": 1})
    _ok(bp3.load() == 0 and bp3.started_ns == 1234567890123 and not bp3.discarded_reason,
        "… uten ferdige filer, men med tidspunktet for første start")
    other = BlobProgress(pp, tmp / "annen", {"a": 1})
    _ok(other.load() == 0 and other.other_folder and other.started_ns is None,
        "annen utpakket mappe: fila gjelder ikke")
    changed = BlobProgress(pp, ex, {"a": 2})
    _ok(changed.load() == 0 and changed.discarded_reason and not changed.other_folder
        and changed.started_ns is None, "endrede innstillinger: ingen tidspunkt å stole på")
    old = tmp / "gammel_blob_progress.tsv"
    bo = BlobProgress(old, ex, {})
    bo.open(append=False)
    bo.record_done("content/schema0/table0/lob2/record1.bin")
    bo.close()
    _ok(forget(old) and not old.exists() and not forget(old),
        "fil uten tidspunkt (eldre versjon) slettes som før")


# ── 8. Hele steget ───────────────────────────────────────────────────────────

def test_blob_step(tmp: Path) -> None:
    print("test_blob_step")
    import settings
    settings.set_config = lambda k, v: None
    from siard_workflow.core.libreoffice import find_libreoffice
    lo = find_libreoffice(settings.get_config("lo_executable", "") or "soffice")
    if not lo:
        print("  (LibreOffice ikke funnet — hele steget hoppet over)")
        return
    import docx

    def real_docx(seed: int) -> bytes:
        rnd = random.Random(seed)
        d = docx.Document()
        for _ in range(60):
            d.add_paragraph(" ".join(rnd.choices(_WORDS, k=14)))
        b = io.BytesIO()
        d.save(b)
        return b.getvalue()

    whole, bad = _damaged_pair(real_docx)
    root = tmp / "steg"
    lob = _siard(root)
    texts = {i: (f"notat {i} " * 40).encode() for i in (4, 5, 6, 7)}
    files = {"record0.bin": whole, "record1.bin": bad, "record2.bin": bad, "record3.bin": bad}
    files.update({f"record{i}.txt": t for i, t in texts.items()})
    old = time.time() - 3600
    for name, data in files.items():
        (lob / name).write_bytes(data)
        if name != "record7.txt":                    # record7 er «nettopp endret»
            os.utime(lob / name, (old, old))
    wrong = 'length="1" digestType="MD5" digest="' + "F" * 32 + '"'
    attrs = {n: _digest_attrs(d) for n, d in files.items()}
    attrs["record5.txt"] = wrong                     # urørt: skal stå som den er
    attrs["record7.txt"] = wrong                     # endret nylig: skal rettes
    xml = root / "content/schema0/table0/table0.xml"
    xml.write_text("<table>\n" + "".join(
        f'<row><c1>{700 + i}</c1><c2 file="{name}" {attrs[name]}/></row>\n'
        for i, name in enumerate(files)) + "</table>\n", "utf-8")

    logs: list = []
    logdir = tmp / "steg_logg"
    from siard_workflow.core.context import WorkflowContext
    from siard_workflow.operations.blob_convert_operation import BlobConvertOperation
    ctx = WorkflowContext(siard_path=tmp / "Steg.siard", metadata={
        "file_logger": None, "log_dir": logdir,
        "progress_cb": lambda ev, **k: logs.append(k.get("msg", "")) if ev == "log" else None,
        "stop_event": threading.Event(), "pause_event": threading.Event()})
    ctx.extracted_path = root
    op = BlobConvertOperation()
    op.params["libreoffice_bin"] = lo
    r = op.run(ctx)
    text = "\n".join(logs)
    _ok(r.success, f"BLOB-konvertering kjørt ({r.message})")
    fs = r.data.get("failure_summary") or {}
    _ok(fs.get("counts") == {"skadet": 3} and fs["failed_total"] == 3,
        f"de tre skadede dokumentene er registrert som skadet ({fs.get('counts')})")
    e = sorted(fs["entries"], key=lambda x: x["fil"])
    _ok(all(x["arsak"].startswith("Skadet Word-dokument (DOCX): ") and "av opprinnelig" in x["arsak"]
            and "tekstbehandlet i kildesystemet" in x["arsak"] for x in e)
        and "Arkivet kunne ikke pakkes ut" not in text,
        f"meldt som skadet Word-dokument, ikke som arkiv ({e[0]['arsak'][:60]}…)")
    _ok([x["rad"] for x in e] == [2, 3, 4] and [x["nokkel"] for x in e] ==
        ["ItemId=701", "ItemId=702", "ItemId=703"] and all(x["like"] == 3 for x in e),
        "rad, primærnøkkel og antall like i oversikten")
    _ok(all("Uskadd fil" in x["merknad"]
            and re.search(r"record0\.(pdf|bin) \(rad 1\)", x["merknad"]) for x in e),
        f"uskadd utgave i samme kolonne er funnet ({e[0]['merknad'][-60:]})")
    _ok("Like filer: 3 filer – 1 unike (3 kopier)" in text
        and "Skadede Office-dokumenter: 3" in text, "kjøreloggen: like filer og skadede dokumenter")
    _ok(text.count("beholdes uten konvertering") == 3, "få like skader: én linje per fil")

    out = xml.read_text("utf-8")
    row = {int(m.group(1)): m.group(0) for m in re.finditer(r"<row><c1>(\d+)</c1>.*?</row>", out)}
    names = {p.name.split(".")[0]: p for p in lob.iterdir()}
    pdf = names["record0"]
    _ok(pdf.suffix in (".pdf", ".bin") and pdf.read_bytes()[:4] == b"%PDF"
        and _digest_attrs(pdf.read_bytes()) in row[700] and f'file="{pdf.name}"' in row[700],
        "den hele pakken er konvertert; lengde og MD5 er beregnet for den nye fila")
    for i in (1, 2, 3):
        p = names[f"record{i}"]
        _ok(p.read_bytes() == bad and f'file="{p.name}"' in row[700 + i]
            and attrs[f"record{i}.bin"] in row[700 + i],
            f"record{i}: skadet fil beholdt uendret ({p.name}), length/digest står")
    _ok(wrong in row[705], "urørt fil: length/digest i tabellfila er ikke beregnet på nytt")
    _ok(_digest_attrs(texts[7]) in row[707], "fil endret etter stegets start: beregnet på nytt")
    _ok(attrs["record4.txt"] in row[704] and attrs["record6.txt"] in row[706],
        "øvrige urørte filer: verdiene står")
    m = re.search(r"Lengde/MD5: .*?(\d+) urørte filer ikke beregnet på nytt", text)
    _ok("LOB-filer er urørt av konverteringen" in text and m is not None and int(m.group(1)) == 6,
        f"kjøreloggen sier hvor mange som ikke ble beregnet ({m and m.group(0)})")
    pp = logdir / "Steg_blob_progress.tsv"
    _ok(pp.exists() and re.search(r"^T\t\d{18,}$", pp.read_text("utf-8"), re.M) is not None,
        "progresjonsfila har tidspunktet steget startet")
    with open(fs["csv_path"], encoding="utf-8-sig", newline="") as f:
        rows = list(csv.reader(f, delimiter=";"))
    _ok(len(rows) == 4 and rows[1][5:7] == ["2", "ItemId=701"] and rows[1][8] == "3",
        "regnearket har rad, primærnøkkel og antall like")

    # Kjørerapporten
    from siard_workflow.operations.workflow_report_operation import WorkflowReportOperation
    (tmp / "Steg.siard").write_bytes(b"x")
    ctx.metadata["step_results"] = [{"id": "blob_convert", "label": "BLOB-konvertering",
                                     "success": True, "elapsed": 3.0, "message": r.message,
                                     "category": "Innhold"}]
    ctx.results["blob_convert"] = r.data
    rr = WorkflowReportOperation().run(ctx)
    _ok(rr.success, f"kjørerapport laget ({rr.message})")
    import fitz
    with fitz.open(rr.data["report_path"]) as doc_:
        pdf_text = " ".join(" ".join(p.get_text() for p in doc_).split())
    _ok("Like filer: 3 filer – 1 unike (3 kopier)" in pdf_text and "3 like filer" in pdf_text
        and "rad 2, 3, 4" in pdf_text and "Skadet Word-dokument" in pdf_text
        and "Uskadd fil" in pdf_text and "ItemId=70" not in pdf_text,
        "rapporten: like filer på én linje med rader og merknad — uten nøkkelverdier")


def test_gs_replaced_file(tmp: Path) -> None:
    """En beholdt PDF som Ghostscript bytter ut er ikke lenger urørt."""
    print("test_gs_replaced_file")
    import settings
    settings.set_config = lambda k, v: None
    from siard_workflow.core import ghostscript
    if not ghostscript.active_ghostscript():
        print("  (Ghostscript ikke funnet/aktivert — hoppet over)")
        return
    sys.path.insert(0, str(_ROOT / "tests"))
    from test_gs_postprocess import _image_pdf
    img = _image_pdf()
    note = b"et notat " * 50
    root = tmp / "gs"
    lob = _siard(root)
    old = time.time() - 3600
    for name, data in (("record0.bin", img), ("record1.txt", note)):
        (lob / name).write_bytes(data)
        os.utime(lob / name, (old, old))
    wrong = 'length="1" digestType="MD5" digest="' + "F" * 32 + '"'
    xml = root / "content/schema0/table0/table0.xml"
    xml.write_text(f'<table>\n<row><c1>1</c1><c2 file="record0.bin" {wrong}/></row>\n'
                   f'<row><c1>2</c1><c2 file="record1.txt" {wrong}/></row>\n</table>\n', "utf-8")
    logs: list = []
    from siard_workflow.core.context import WorkflowContext
    from siard_workflow.operations.blob_convert_operation import BlobConvertOperation
    ctx = WorkflowContext(siard_path=tmp / "Gs.siard", metadata={
        "file_logger": None, "log_dir": tmp / "gs_logg",
        "progress_cb": lambda ev, **k: logs.append(k.get("msg", "")) if ev == "log" else None,
        "stop_event": threading.Event(), "pause_event": threading.Event()})
    ctx.extracted_path = root
    op = BlobConvertOperation()
    op.params.update(gs_postprocess="ja")
    r = op.run(ctx)
    _ok(r.success and (r.data.get("gs_postprocess") or {}).get("files") == 1,
        f"Ghostscript har byttet ut den beholdte PDF-en ({r.message})")
    pdf = next(q for q in lob.iterdir() if q.name.startswith("record0"))
    out = xml.read_text("utf-8")
    _ok(pdf.stat().st_size < len(img) and _digest_attrs(pdf.read_bytes()) in out,
        "PDF-en var urørt da den ble beholdt, men er byttet ut: lengde og MD5 beregnet på nytt")
    _ok(out.count(wrong) == 1 and "1 urørte filer ikke beregnet på nytt" in "\n".join(logs),
        "tekstfila ved siden av er urørt: verdiene står")


def main() -> int:
    cfg = _ROOT / "config.json"
    before = cfg.read_bytes() if cfg.exists() else None
    with tempfile.TemporaryDirectory(prefix="feildiag_") as td:
        tmp = Path(td)
        test_ooxml_damage(tmp)
        test_rtf(tmp)
        test_row_lookup(tmp)
        test_enrich(tmp)
        test_unchanged(tmp)
        test_progress_start(tmp)
        test_blob_step(tmp)
        test_gs_replaced_file(tmp)
    after = cfg.read_bytes() if cfg.exists() else None
    _ok(before == after, "config.json er urørt")
    print("\nAlle tester OK")
    os._exit(0)


if __name__ == "__main__":
    main()
