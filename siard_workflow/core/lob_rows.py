"""siard_workflow/core/lob_rows.py

Finn raden (radnummer og primærnøkkel) som en LOB-fil hører til.

Feiloversikten etter BLOB-konverteringen lister filer. For å følge opp en
skadet fil hos den som eier kildesystemet trengs raden: «rad 10 531 i
dbo.DavItem, ItemId = …». Her leses bare tabellfilene som har slike filer, og
bare linjene med en filreferanse blir sett på (bytesøk — en tabellfil på flere
GB tar sekunder, ikke minutter).

  table_info(root)                 -> {«schema0/table26»: TableInfo}
  lookup_rows(root, stier, w)      -> {sti: (tabellnavn, rad, nøkkel)}

Radnummer er 1-basert (første rad = 1), som ellers i kjøreloggen.
"""
from __future__ import annotations

import html
import re
import time
from pathlib import Path

from siard_workflow.core import fmt

CHUNK = 8 << 20
_MAX_CARRY = 512 << 20         # en «rad» større enn dette: gi opp tabellen
_KEY_MAX = 120                 # tegn av nøkkelverdien som tas med
_RE_CELL = re.compile(rb"<c(\d+)\b")


class TableInfo:
    __slots__ = ("name", "xml", "pk_names", "pk_cols")

    def __init__(self, name: str, xml: Path, pk_names: list, pk_cols: list):
        self.name, self.xml, self.pk_names, self.pk_cols = name, xml, pk_names, pk_cols


def table_info(root) -> dict:
    """{«schemaMappe/tabellMappe»: TableInfo} fra header/metadata.xml."""
    out: dict = {}
    root = Path(root)
    meta = root / "header" / "metadata.xml"
    if not meta.exists():
        return out
    try:
        import xml.etree.ElementTree as ET

        def ln(el):
            return el.tag.rsplit("}", 1)[-1]

        def child(el, name):
            return next((c for c in el if ln(c) == name), None)

        def text(el, name):
            c = child(el, name)
            return (c.text or "").strip() if c is not None else ""

        for sch in ET.parse(meta).getroot().iter():
            if ln(sch) != "schema":
                continue
            s_name, s_folder = text(sch, "name"), text(sch, "folder")
            tables = child(sch, "tables")
            for tab in (tables if tables is not None else []):
                t_name, t_folder = text(tab, "name"), text(tab, "folder")
                cols = child(tab, "columns")
                col_names = [text(c, "name") for c in (cols if cols is not None else [])]
                pk = child(tab, "primaryKey")
                pk_names = [(c.text or "").strip() for c in (pk if pk is not None else [])
                            if ln(c) == "column"]
                pk_cols = [col_names.index(n) + 1 for n in pk_names if n in col_names]
                if len(pk_cols) != len(pk_names):
                    pk_names, pk_cols = [], []
                out[f"{s_folder}/{t_folder}"] = TableInfo(
                    f"{s_name}.{t_name}" if s_name else t_name,
                    root / "content" / s_folder / t_folder / f"{t_folder}.xml",
                    pk_names, pk_cols)
    except Exception:
        pass
    return out


def split_lob_path(path: str) -> "tuple[str, str, str] | None":
    """«content/schema0/table26/lob8/record5.bin» → («schema0/table26», «lob8», «record5.bin»)."""
    m = re.search(r"(schema[^/\\]+)[/\\](table[^/\\]+)[/\\](?:([^/\\]+)[/\\])?([^/\\]+)$",
                  path or "")
    if not m:
        return None
    s, t, lob, name = m.groups()
    return f"{s}/{t}", lob or "", name


def _cell_text(row: bytes, idx: int) -> str:
    m = re.search(rb"<c%d(?:\s[^>]*)?>(.*?)</c%d>" % (idx, idx), row, re.S)
    if not m:
        return ""
    val = html.unescape(m.group(1).decode("utf-8", "replace")).strip()
    val = " ".join(val.split())
    return val if len(val) <= _KEY_MAX else val[:_KEY_MAX - 1] + "…"


def scan_table(xml_path, wanted: dict, info: "TableInfo | None" = None,
               chunk: int = CHUNK) -> dict:
    """
    {(lob-mappe, filnavn): (radnummer, nøkkeltekst)} for filreferansene i én
    tabellfil. `wanted` er {filnavn: {lob-mapper}} — filnavnet slik det står i
    referansen (uten mapper).
    """
    found: dict = {}
    n_wanted = sum(len(v) for v in wanted.values())
    if not n_wanted:
        return found
    wanted_b = {k.encode("utf-8"): v for k, v in wanted.items()}
    pk_cols = list(info.pk_cols) if info else []
    pk_names = list(info.pk_names) if info else []
    rows_before = 0
    carry = b""
    with open(xml_path, "rb") as f:
        while len(found) < n_wanted:
            block = f.read(chunk)
            if not block:
                break
            buf = carry + block if carry else block
            cut = buf.rfind(b"</row>")
            if cut < 0:
                if len(buf) > _MAX_CARRY:
                    break
                carry = buf
                continue
            cut += 6
            carry = buf[cut:]
            counted_pos = 0
            counted = 0
            pos = buf.find(b"file=", 0, cut)
            while pos >= 0:
                q = buf[pos + 5:pos + 6]
                start = pos + 6
                end = buf.find(q, start, cut) if q in (b'"', b"'") else -1
                if end < 0:
                    pos = buf.find(b"file=", pos + 5, cut)
                    continue
                val = buf[start:end]
                base = val.replace(b"\\", b"/").rsplit(b"/", 1)[-1]
                lobs = wanted_b.get(base)
                if lobs is not None:
                    el = buf.rfind(b"<", 0, pos)
                    cm = _RE_CELL.match(buf, el) if el >= 0 else None
                    col_lob = f"lob{int(cm.group(1))}" if cm else ""
                    parts = val.replace(b"\\", b"/").split(b"/")
                    dir_lob = parts[-2].decode("utf-8", "replace") if len(parts) > 1 else ""
                    if dir_lob in lobs:
                        lob = dir_lob
                    elif col_lob in lobs:
                        lob = col_lob
                    elif len(lobs) == 1 and not dir_lob:
                        # Mappa heter ikke lobN etter kolonnen — stammen er
                        # entydig i tabellen, så referansen er denne fila
                        lob = next(iter(lobs))
                    else:
                        lob = None
                    key = (lob, base.decode("utf-8", "replace"))
                    if lob is not None and key not in found:
                        counted += buf.count(b"</row>", counted_pos, pos)
                        counted_pos = pos
                        key_txt = ""
                        if pk_cols:
                            rs = buf.rfind(b"<row", 0, pos)
                            re_ = buf.find(b"</row>", pos, cut)
                            row = buf[max(rs, 0):re_ if re_ >= 0 else cut]
                            vals = [(n, _cell_text(row, c)) for n, c in zip(pk_names, pk_cols)]
                            key_txt = "; ".join(f"{n}={v}" for n, v in vals if v)
                        found[key] = (rows_before + counted + 1, key_txt)
                        if len(found) >= n_wanted:
                            break
                pos = buf.find(b"file=", end, cut)
            rows_before += buf.count(b"</row>", 0, cut)
    return found


def lookup_rows(root, paths, w=None) -> dict:
    """
    {sti: (tabellnavn, radnummer, nøkkeltekst)} for LOB-stiene i `paths`
    (relative i SIARD-en). Stier som ikke ligger i en tabellmappe, eller som
    ingen rad viser til, er ikke med i svaret.
    """
    by_table: dict = {}
    for p in paths:
        sp = split_lob_path(p)
        if sp is None or "!" in p:
            continue
        table, lob, name = sp
        by_table.setdefault(table, {}).setdefault(name, set()).add(lob)
    if not by_table:
        return {}
    infos = table_info(root)
    out: dict = {}
    for table, wanted in sorted(by_table.items()):
        info = infos.get(table)
        xml = info.xml if info else Path(root) / "content" / table / f"{table.split('/')[-1]}.xml"
        try:
            size = xml.stat().st_size
        except OSError:
            continue
        n = sum(len(v) for v in wanted.values())
        big = size >= (200 << 20)
        t0 = time.monotonic()
        if w and big:
            w(f"    Slår opp rader for {fmt.num(n)} fil(er) i {table} "
              f"({fmt.size(size)}) …", "info")
        try:
            found = scan_table(xml, wanted, info)
        except OSError:
            continue
        if w and big:
            w(f"    {table}: {fmt.num(len(found))} av {fmt.num(n)} rader funnet "
              f"({fmt.duration(time.monotonic() - t0)})", "info")
        name = info.name if info else table
        for p in paths:
            sp = split_lob_path(p)
            if sp and sp[0] == table and (sp[1], sp[2]) in found:
                row, key = found[(sp[1], sp[2])]
                out[p] = (name, row, key)
    return out
