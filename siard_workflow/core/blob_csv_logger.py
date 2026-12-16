"""
siard_workflow/core/blob_csv_logger.py
CSV-logg for BLOB-konverteringsdetaljer, og feil-logg for konverteringsfeil.

Format per linje (CSV):
  fra_fil, fra_størrelse, fra_ext, til_fil, til_størrelse, til_ext, kommentar
"""
from __future__ import annotations
import csv
import datetime
import re
from pathlib import Path


import threading as _threading

class BlobCsvLogger:
    """
    Skriver én CSV-rad per behandlet fil.
    Åpnes med __enter__ / __exit__ (kontekstmanager).
    """

    HEADER = [
        "fra_fil", "fra_storrelse", "fra_ext",
        "til_fil",  "til_storrelse",  "til_ext",
        "kommentar",
    ]

    def __init__(self, log_dir: Path, siard_name: str = ""):
        self.log_dir    = Path(log_dir)
        self.siard_name = siard_name
        self._path: Path | None = None
        self._fh   = None
        self._writer = None
        self._lock   = _threading.Lock()   # beskytt mot parallell skriving
        # Kalles for hver rad (fra_fil, til_fil, kommentar) — progresjonsfila
        # for gjenopptakelse (core/blob_progress.py)
        self.on_write = None

    def __enter__(self) -> "BlobCsvLogger":
        self.log_dir.mkdir(parents=True, exist_ok=True)
        ts   = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        stem = self.siard_name or "blob"
        self._path   = self.log_dir / f"{stem}_{ts}_blob_konvertering.csv"
        self._fh     = open(self._path, "w", encoding="utf-8-sig", newline="")
        self._writer = csv.writer(self._fh, delimiter=";", quoting=csv.QUOTE_MINIMAL)
        self._writer.writerow(self.HEADER)
        self._fh.flush()
        return self

    def __exit__(self, *_):
        if self._fh:
            self._fh.close()

    @property
    def log_path(self) -> Path | None:
        return self._path

    def write(self,
              fra_fil:       str,
              fra_storrelse: int,
              fra_ext:       str,
              til_fil:       str,
              til_storrelse: int,
              til_ext:       str,
              kommentar:     str = "") -> None:
        if self.on_write is not None:
            try:
                self.on_write(fra_fil, til_fil, kommentar)
            except Exception:
                pass
        if not self._writer:
            return
        with self._lock:
            self._writer.writerow([
                fra_fil, fra_storrelse, fra_ext,
                til_fil, til_storrelse, til_ext,
                kommentar,
            ])
            self._fh.flush()


class ConversionErrorLogger:
    """
    Samlet register over filer som IKKE ble konvertert som forventet, med
    kategori og årsak. Brukes av alle løp i BLOB-konverteringen (LibreOffice-
    batcher, e-post, formatoppgradering, arkiver, manglende referanser …).

    Filer (når log_dir er satt):
      {siard_stem}_{ts}_konvertering_feil.log   lesbar logg + oppsummering
      {siard_stem}_{ts}_konvertering_feil.csv   komplett liste (Excel, «;»)

    Uten log_dir holdes registeret bare i minnet (kjørerapporten bruker
    `summary()` uansett).

    Logglinje:  [TID]  filsti  |  ext  |  kategori  |  feilmelding
    """

    # Rekkefølgen er visningsrekkefølgen i logg og rapport
    CATEGORIES: dict = {
        "konverteringsfeil": "Konverteringsfeil",
        "tidsavbrudd":       "Tidsavbrudd under konvertering",
        "skadet":            "Skadet fil / kan ikke åpnes",
        "tom":               "Tom fil (0 byte)",
        "passordbeskyttet":  "Passordbeskyttet (ikke konvertert)",
        "mangler":           "Manglende fil (referert, finnes ikke)",
        "oppgradering":      "Formatoppgradering feilet",
        "signert":           "Signert PDF (beholdt uendret)",
    }
    # Beholdt uendret etter regelen — ikke feil. Signerte PDF-er røres aldri,
    # og passordbeskyttede filer kan ikke åpnes for konvertering.
    KEPT_BY_RULE = ("passordbeskyttet", "signert")
    # De fem første kolonnene skrives fortløpende. Resten fylles ut av
    # enrich() når konverteringen er ferdig (rad i tabellen, like filer).
    CSV_HEADER = ["fil", "plassering", "format", "kategori", "arsak",
                  "rad", "primarnokkel", "md5", "antall_like", "merknad"]
    MAX_ENTRIES_IN_MEMORY = 20000
    # Kategorier der fila finnes og er verdt å se nærmere på i enrich()
    _DIAGNOSED = ("konverteringsfeil", "tidsavbrudd", "skadet", "oppgradering")
    MAX_ROWS_PER_GROUP_IN_LOG = 40

    _DAMAGED_HINTS = ("could not be loaded", "kunne ikke åpne", "kunne ikke leses",
                      "kunne ikke pakkes ut", "kunne ikke tolkes", "korrupt",
                      "skadet", "not an ole2", "olefileerror", "badzipfile",
                      "bad magic", "truncated", "unexpected end")

    def __init__(self, log_dir: "Path | None", siard_name: str = ""):
        self.log_dir    = Path(log_dir) if log_dir else None
        self.siard_name = siard_name
        self._path: Path | None = None
        self._csv_path: Path | None = None
        self._fh   = None
        self._csv_fh = None
        self._csv = None
        self._lock  = _threading.Lock()
        self._count = 0
        self._counts: dict = {}
        self._entries: list = []
        self._seen: set = set()
        self._root: Path | None = None
        self._names: "dict | None" = None
        # {fil: annen fil i SIARD-en som hører sammen med den} — se set_related
        self._related: dict = {}
        self._identical: dict = {}

    # ── filer ────────────────────────────────────────────────────────────────

    def __enter__(self) -> "ConversionErrorLogger":
        if not self.log_dir:
            return self
        self.log_dir.mkdir(parents=True, exist_ok=True)
        ts         = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        stem       = self.siard_name or "blob"
        self._path = self.log_dir / f"{stem}_{ts}_konvertering_feil.log"
        self._csv_path = self.log_dir / f"{stem}_{ts}_konvertering_feil.csv"
        self._fh   = open(self._path, "w", encoding="utf-8", newline="")
        self._fh.write(
            f"# Konverteringsfeil — {stem} — {datetime.datetime.now()}\n"
            f"# Format: [TID]  filsti (relativ i SIARD)  |  ext  |  kategori  |  feilmelding\n"
            f"# Komplett liste i regneark: {self._csv_path.name}\n"
            f"# {'='*60}\n")
        self._fh.flush()
        self._csv_fh = open(self._csv_path, "w", encoding="utf-8-sig", newline="")
        self._csv = csv.writer(self._csv_fh, delimiter=";", quoting=csv.QUOTE_MINIMAL)
        self._csv.writerow(self.CSV_HEADER)
        return self

    def __exit__(self, *_):
        with self._lock:
            fh, cfh = self._fh, self._csv_fh
            self._fh = self._csv_fh = self._csv = None
        if fh:
            try:
                if self._count == 0:
                    fh.close()
                    self._path.unlink(missing_ok=True)
                    self._path = None
                else:
                    fh.write(f"# {'='*60}\n# OPPSUMMERING — {self._count} fil(er):\n")
                    for key, label in self.CATEGORIES.items():
                        if self._counts.get(key):
                            fh.write(f"#   {label:<40} {self._counts[key]:>7,}\n")
                    fh.close()
            except Exception:
                pass
        if cfh:
            try:
                cfh.close()
                if self._count == 0:
                    self._csv_path.unlink(missing_ok=True)
                    self._csv_path = None
            except Exception:
                pass

    @property
    def log_path(self) -> Path | None:
        return self._path

    @property
    def csv_path(self) -> Path | None:
        return self._csv_path

    @property
    def count(self) -> int:
        return self._count

    # ── plassering (schema.tabell.kolonne) ───────────────────────────────────

    def attach_siard(self, root: Path) -> None:
        """Utpakket SIARD-mappe: gir tabell-/kolonnenavn i registeret."""
        self._root = Path(root)
        self._names = None

    def _name_map(self) -> dict:
        if self._root is None:
            return {}
        if self._names is not None:
            return self._names
        names: dict = {}
        try:
            import xml.etree.ElementTree as ET
            meta = self._root / "header" / "metadata.xml" if self._root else None
            if meta and meta.exists():
                def ln(el):
                    return el.tag.rsplit("}", 1)[-1]

                def child(el, name):
                    return next((c for c in el if ln(c) == name), None)

                def text(el, name):
                    c = child(el, name)
                    return (c.text or "").strip() if c is not None else ""

                root = ET.parse(meta).getroot()
                for sch in root.iter():
                    if ln(sch) != "schema":
                        continue
                    s_name, s_folder = text(sch, "name"), text(sch, "folder")
                    tables = child(sch, "tables")
                    for tab in (tables if tables is not None else []):
                        t_name, t_folder = text(tab, "name"), text(tab, "folder")
                        key = f"{s_folder}/{t_folder}"
                        names[key] = f"{s_name}.{t_name}" if s_name else t_name
                        cols = child(tab, "columns")
                        for col in (cols if cols is not None else []):
                            lf = text(col, "lobFolder").strip("/")
                            if lf:
                                last = lf.split("/")[-1]
                                names[f"{key}/{last}"] = f"{names[key]}.{text(col, 'name')}"
        except Exception:
            pass
        self._names = names
        return names

    def location(self, path: str) -> str:
        m = re.search(r"(schema[^/\\]+)[/\\](table[^/\\]+)(?:[/\\](lob[^/\\]+))?", path or "")
        if not m:
            return ""
        s, t, lob = m.groups()
        names = self._name_map()
        if lob and f"{s}/{t}/{lob}" in names:
            return names[f"{s}/{t}/{lob}"]
        return names.get(f"{s}/{t}", f"{s}/{t}" + (f"/{lob}" if lob else ""))

    # ── registrering ─────────────────────────────────────────────────────────

    @classmethod
    def classify(cls, error_msg: str) -> str:
        m = (error_msg or "").lower()
        if ("tidsavbrudd" in m or "timeout" in m or "timed out" in m
                or "ingen aktivitet" in m or "sto stille" in m):
            return "tidsavbrudd"
        if any(h in m for h in cls._DAMAGED_HINTS):
            return "skadet"
        return "konverteringsfeil"

    def write(self, filename: str, ext: str, error_msg: str,
              category: "str | None" = None) -> None:
        """Registrer én fil som ikke ble konvertert (kategori utledes ellers)."""
        msg = (error_msg or "ukjent feil").replace("\n", " ").strip()
        cat = category if category in self.CATEGORIES else self.classify(msg)
        loc = self.location(filename)
        ts  = datetime.datetime.now().strftime("%H:%M:%S")
        with self._lock:
            key = (filename, cat)
            if key in self._seen:          # samme fil, samme kategori: én gang
                return
            self._seen.add(key)
            self._count += 1
            self._counts[cat] = self._counts.get(cat, 0) + 1
            if len(self._entries) < self.MAX_ENTRIES_IN_MEMORY:
                self._entries.append({"fil": filename, "plassering": loc,
                                      "format": ext, "kategori": cat, "arsak": msg})
            if self._fh:
                self._fh.write(self._log_line(ts, filename, ext, cat, msg))
                self._fh.flush()
            if self._csv:
                self._csv.writerow([filename, loc, ext, self.CATEGORIES[cat], msg,
                                    "", "", "", "", ""])
                self._csv_fh.flush()

    @staticmethod
    def _log_line(ts: str, filename: str, ext: str, cat: str, msg: str) -> str:
        return f"[{ts}]  {filename:<60}  |  {ext:<8}  |  {cat:<17}  |  {msg}\n"

    def set_related(self, filename: str, related: str) -> None:
        """
        Knytt en annen fil i SIARD-en til en fil i registeret — brukt når en
        uskadd utgave av et skadet dokument finnes i samme kolonne. enrich()
        slår opp raden og skriver en merknad.
        """
        if filename and related:
            with self._lock:
                self._related[filename] = related

    # ── rad i tabellen og like filer ─────────────────────────────────────────

    @staticmethod
    def identical_text(files: int, sizes: list) -> str:
        """«66 filer – 4 unike (31 + 25 + 7 + 3 kopier)» — sizes = filer per unike fil."""
        from siard_workflow.core import fmt
        copies = sorted((s for s in sizes if s > 1), reverse=True)
        singles = sum(1 for s in sizes if s == 1)
        txt = f"{fmt.num(files)} filer – {fmt.num(len(sizes))} unike"
        if not copies:
            return txt
        part = " + ".join(fmt.num(c) for c in copies[:8])
        if len(copies) > 8:
            part += " + …"
        part += " kopier"
        if singles:
            part += f", {fmt.num(singles)} enkeltfil{'er' if singles != 1 else ''}"
        return f"{txt} ({part})"

    def _current_files(self, root: Path, wanted) -> dict:
        """
        {sti i registeret: fila slik den heter nå}. En fil som ikke ble
        konvertert kan ha fått riktig filendelse (record5.bin → record5.rtf),
        og da finnes den ikke lenger under navnet som ble registrert.
        """
        from pathlib import PurePosixPath
        import os
        cur: dict = {}
        by_dir: dict = {}
        for fil in wanted:
            p = root / fil
            try:
                if p.is_file():
                    cur[fil] = p
                    continue
            except OSError:
                pass
            by_dir.setdefault(str(PurePosixPath(fil).parent), []).append(fil)
        for d, fils in by_dir.items():
            roots = {PurePosixPath(f).name.split(".")[0] for f in fils}
            names: dict = {}
            try:
                with os.scandir(root / d) as it:      # ett mappeoppslag, ikke ett per fil
                    for de in it:
                        r = de.name.split(".", 1)[0]
                        if r in roots:
                            names.setdefault(r, []).append(de.name)
            except OSError:
                continue
            for fil in fils:
                base = PurePosixPath(fil).name
                stem = base.rsplit(".", 1)[0]
                cands = names.get(base.split(".")[0], [])
                same = [n for n in cands if n.rsplit(".", 1)[0] == stem] or cands
                if len(same) > 1:
                    same = [n for n in same if n.lower().endswith(".pdf")] or same
                if len(same) == 1:
                    cur[fil] = root / d / same[0]
        return cur

    def enrich(self, root=None, w=None) -> dict:
        """
        Gjør feiloversikten mulig å følge opp — kalles når konverteringen er
        ferdig og tabellfilene er oppdatert, mens den utpakkede SIARD-en finnes:

          • like filer grupperes på MD5 («66 filer – 4 unike»)
          • RTF som LibreOffice avviste får årsaken når strukturen er skadet
          • hver fil får radnummer og primærnøkkel fra tabellen
          • merknad når en uskadd utgave finnes i samme kolonne (set_related)

        Ingen filer i SIARD-en endres. Returnerer {"files", "unique", "text",
        "groups"} (tom dict når det ikke er noe å se på).
        """
        import time
        from pathlib import PurePosixPath
        from siard_workflow.core import fmt, lob_damage, lob_rows

        root = Path(root) if root else self._root
        if root is None:
            return {}
        with self._lock:
            todo = [e for e in self._entries
                    if e["kategori"] in self._DIAGNOSED
                    and "!" not in e["fil"] and "::" not in e["fil"]]
            related = dict(self._related)
        if not todo:
            return {}
        t0 = t_log = time.monotonic()
        if w and len(todo) >= 200:
            w(f"  Feiloversikt: slår opp rad og like filer for {fmt.num(len(todo))} "
              f"fil(er) …", "info")

        # 1. Filene slik de heter nå, lengde og MD5
        rel_files = {related[e["fil"]] for e in todo if e["fil"] in related}
        cur = self._current_files(root, {e["fil"] for e in todo} | rel_files)
        info: dict = {}                       # fil → (lengde, md5)
        for i, e in enumerate(todo):
            p = cur.get(e["fil"])
            if p is None:
                continue
            try:
                size, md5 = lob_damage.file_md5(p)
            except OSError:
                continue
            if size:
                info[e["fil"]] = (size, md5)
            if w and time.monotonic() - t_log >= 30:
                t_log = time.monotonic()
                w(f"    Feiloversikt: {fmt.num(i + 1)}/{fmt.num(len(todo))} filer lest", "info")
        groups: dict = {}                     # md5 → [oppføringer]
        for e in todo:
            if e["fil"] in info:
                groups.setdefault(info[e["fil"]][1], []).append(e)

        # 2. RTF som ikke lot seg åpne: er strukturen skadet? (én gang per unike fil)
        new_reason: dict = {}                 # md5 → årsak
        for md5, members in groups.items():
            e = next((m for m in members
                      if m["kategori"] in ("konverteringsfeil", "skadet")), None)
            if e is None or "RTF-strukturen" in e["arsak"]:
                continue
            p = cur[e["fil"]]
            try:
                with open(p, "rb") as f:
                    is_rtf = f.read(5) == b"{\\rtf"
            except OSError:
                continue
            if is_rtf:
                problem = lob_damage.rtf_problem(p)
                if problem:
                    new_reason[md5] = problem

        # 3. Rad og primærnøkkel
        def rel(p: Path) -> str:
            try:
                return p.relative_to(root).as_posix()
            except ValueError:
                return ""
        paths: set = set()
        for fil in {e["fil"] for e in todo} | rel_files:
            paths.add(fil)
            if fil in cur:
                paths.add(rel(cur[fil]))
        paths.discard("")
        try:
            rows = lob_rows.lookup_rows(root, sorted(paths), w)
        except Exception:
            rows = {}

        def row_of(fil: str):
            r = rows.get(rel(cur[fil])) if fil in cur else None
            return r or rows.get(fil)

        # 4. Skriv inn i registeret
        changed: dict = {}                    # (fil, gammel kategori) → oppføring
        with self._lock:
            for e in todo:
                old_cat = e["kategori"]
                fil = e["fil"]
                notes = []
                if fil in info:
                    md5 = info[fil][1]
                    e["storrelse"] = info[fil][0]
                    e["md5"] = md5
                    e["like"] = len(groups[md5])
                    if e["like"] > 1:
                        notes.append(f"Én av {fmt.num(e['like'])} like filer (samme MD5)")
                    if md5 in new_reason and old_cat in ("konverteringsfeil", "skadet") \
                            and "RTF-strukturen" not in e["arsak"]:
                        e["arsak"] = f"{new_reason[md5]} — {e['arsak']}"
                        if old_cat != "skadet":
                            e["kategori"] = "skadet"
                            self._counts[old_cat] = self._counts.get(old_cat, 1) - 1
                            self._counts["skadet"] = self._counts.get("skadet", 0) + 1
                            self._seen.add((fil, "skadet"))
                r = row_of(fil)
                if r:
                    e["tabell"], e["rad"], e["nokkel"] = r
                if fil in related:
                    other = related[fil]
                    # Navnet fila har nå (den kan være konvertert siden)
                    name = cur[other].name if other in cur else PurePosixPath(other).name
                    rr = row_of(other)
                    e["merknad_original"] = (
                        "Uskadd fil med lengden dokumentet selv oppgir og samme deler "
                        f"finnes i samme kolonne: {name}"
                        + (f" (rad {fmt.num(rr[1])})" if rr else ""))
                    notes.append(e["merknad_original"])
                if notes:
                    e["merknad"] = ". ".join(notes)
                changed[(fil, self.CATEGORIES[old_cat])] = e

            sizes = sorted((len(m) for m in groups.values()), reverse=True)
            out_groups = []
            for md5, members in sorted(groups.items(),
                                       key=lambda kv: (-len(kv[1]), kv[1][0]["fil"])):
                first = members[0]
                out_groups.append({
                    "md5": md5, "antall": len(members),
                    "storrelse": info[first["fil"]][0],
                    "format": first.get("format", ""),
                    "kategori": first["kategori"],
                    "plassering": first.get("plassering", ""),
                    "arsak": first["arsak"],
                    "merknad": next((m["merknad_original"] for m in members
                                     if m.get("merknad_original")), ""),
                    "rader": sorted(m["rad"] for m in members if m.get("rad")),
                    "filer": [m["fil"] for m in members[:3]],
                })
            n_files = sum(sizes)
            self._identical = {
                "files": n_files, "unique": len(sizes),
                "text": (self.identical_text(n_files, sizes)
                         if n_files > len(sizes) else ""),
                "groups": out_groups[:500],
            } if sizes else {}
            self._rewrite_files(changed, out_groups)
            result = dict(self._identical)
        if w and (len(todo) >= 200 or time.monotonic() - t0 >= 10):
            w(f"    Feiloversikt ferdig ({fmt.duration(time.monotonic() - t0)})", "info")
        return result

    def _csv_row(self, e: dict) -> list:
        return [e["fil"], e.get("plassering", ""), e.get("format", ""),
                self.CATEGORIES.get(e["kategori"], e["kategori"]), e["arsak"],
                e.get("rad", ""), e.get("nokkel", ""), e.get("md5", ""),
                e.get("like", "") if e.get("like", 0) > 1 else "",
                e.get("merknad", "")]

    def _rewrite_files(self, changed: dict, groups: list) -> None:
        """Skriv de utfylte opplysningene til regnearket og loggen (låsen holdes)."""
        import os
        from siard_workflow.core import fmt
        # Regnearket: samme rader, med kolonnene fra enrich() fylt ut
        if self._csv_fh and self._csv_path:
            tmp = self._csv_path.with_name(self._csv_path.name + ".tmp")
            try:
                self._csv_fh.close()
                with open(self._csv_path, encoding="utf-8-sig", newline="") as src, \
                        open(tmp, "w", encoding="utf-8-sig", newline="") as dst:
                    out = csv.writer(dst, delimiter=";", quoting=csv.QUOTE_MINIMAL)
                    for i, row in enumerate(csv.reader(src, delimiter=";")):
                        if i == 0:
                            out.writerow(self.CSV_HEADER)
                            continue
                        e = changed.get((row[0], row[3])) if len(row) > 3 else None
                        out.writerow(self._csv_row(e) if e else
                                     row + [""] * (len(self.CSV_HEADER) - len(row)))
                os.replace(tmp, self._csv_path)
            except Exception:
                try:
                    tmp.unlink(missing_ok=True)
                except Exception:
                    pass
            try:
                self._csv_fh = open(self._csv_path, "a", encoding="utf-8", newline="")
                self._csv = csv.writer(self._csv_fh, delimiter=";",
                                       quoting=csv.QUOTE_MINIMAL)
            except Exception:
                self._csv_fh = self._csv = None
        # Loggen: linjene med ny årsak rettes, og oversikten legges til sist
        if self._fh and self._path:
            try:
                self._fh.close()
                by_fil = {}
                for (fil, old_label), e in changed.items():
                    old_cat = next((k for k, v in self.CATEGORIES.items()
                                    if v == old_label), "")
                    by_fil[(fil, old_cat)] = e
                lines = self._path.read_text(encoding="utf-8").splitlines(keepends=True)
                for i, line in enumerate(lines):
                    if line.startswith("#") or "  |  " not in line:
                        continue
                    parts = line.rstrip("\r\n").split("  |  ", 3)
                    if len(parts) < 4 or "]  " not in parts[0]:
                        continue
                    ts, fil = parts[0].split("]  ", 1)
                    e = by_fil.get((fil.strip(), parts[2].strip()))
                    if e is not None and (e["kategori"] != parts[2].strip()
                                          or e["arsak"] != parts[3]):
                        lines[i] = self._log_line(ts.lstrip("["), fil.strip(),
                                                  parts[1].strip(), e["kategori"],
                                                  e["arsak"])
                with open(self._path, "w", encoding="utf-8", newline="") as f:
                    f.writelines(lines)
            except Exception:
                pass
            try:
                self._fh = open(self._path, "a", encoding="utf-8", newline="")
                if groups:
                    ident = self._identical
                    self._fh.write(
                        f"# {'='*60}\n"
                        f"# RAD I TABELLEN OG LIKE FILER — "
                        f"{ident.get('text') or fmt.num(ident.get('files', 0)) + ' fil(er)'}\n"
                        f"# Radnummer er radens plass i tabellfila (første rad = 1). "
                        f"Primærnøkkel per fil står i regnearket.\n")
                    for g in groups:
                        cap = self.MAX_ROWS_PER_GROUP_IN_LOG
                        rows = ", ".join(fmt.num(r) for r in g["rader"][:cap])
                        if len(g["rader"]) > cap:
                            rows += f" … og {fmt.num(len(g['rader']) - cap)} til (se regnearket)"
                        n = g["antall"]
                        self._fh.write(
                            f"#\n#   {fmt.num(n)} {'like filer' if n > 1 else 'fil'}  ·  "
                            f"{(g['format'] or '-').upper()}  ·  {fmt.num(g['storrelse'])} byte"
                            f"  ·  MD5 {g['md5']}\n"
                            f"#     {g['arsak']}\n"
                            f"#     {g['plassering'] or g['filer'][0]}"
                            + (f" — rad {rows}" if rows else f" — f.eks. {g['filer'][0]}")
                            + "\n")
                        if g["merknad"]:
                            self._fh.write(f"#     {g['merknad']}\n")
                self._fh.flush()
            except Exception:
                self._fh = None

    def summary(self, max_entries: int = 1000) -> dict:
        """Til kjørerapport/resultat: antall per kategori + (begrenset) liste."""
        with self._lock:
            kept = sum(self._counts.get(k, 0) for k in self.KEPT_BY_RULE)
            # Reelle feil først, så de aldri faller utenfor den begrensede lista
            entries = sorted(self._entries,
                             key=lambda e: e["kategori"] in self.KEPT_BY_RULE)
            return {
                "total":    self._count,
                "failed_total": self._count - kept,
                "kept_total":   kept,
                "kept_keys":    list(self.KEPT_BY_RULE),
                "counts":   {k: self._counts[k] for k in self.CATEGORIES if self._counts.get(k)},
                "labels":   dict(self.CATEGORIES),
                "entries":  entries[:max_entries],
                "truncated": max(0, self._count - min(max_entries, len(self._entries))),
                "log_path": str(self._path) if self._path else "",
                "csv_path": str(self._csv_path) if self._csv_path else "",
                # Like filer (MD5) blant dem som ikke lot seg konvertere — se enrich()
                "identical": dict(self._identical),
            }


class SiegfriedIdLogger:
    """
    Loggfører Siegfried/PRONOM-identifikasjon per fil.

    Navnmønster: {siard_stem}_{ts}_siegfried_identifikasjon.log
    CSV-format (semikolon-separert):
        filnavn ; ext ; mime ; PUID ; format ; basis ; warning
    """

    HEADER = ["filnavn", "ext", "mime", "puid", "format", "basis", "warning"]

    def __init__(self, log_dir: Path, siard_name: str = ""):
        self.log_dir    = Path(log_dir)
        self.siard_name = siard_name
        self._path: Path | None = None
        self._fh = None
        self._writer = None
        self._lock  = _threading.Lock()
        self._count = 0

    def __enter__(self) -> "SiegfriedIdLogger":
        self.log_dir.mkdir(parents=True, exist_ok=True)
        ts   = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        stem = self.siard_name or "siard"
        self._path = self.log_dir / f"{stem}_{ts}_siegfried_identifikasjon.log"
        self._fh   = open(self._path, "w", encoding="utf-8-sig", newline="")
        self._writer = csv.writer(self._fh, delimiter=";",
                                   quoting=csv.QUOTE_MINIMAL)
        self._writer.writerow(self.HEADER)
        self._fh.flush()
        return self

    def __exit__(self, *_):
        if self._fh:
            if self._count == 0:
                try:
                    self._fh.close()
                    if self._path:
                        self._path.unlink(missing_ok=True)
                    self._path = None
                    return
                except Exception:
                    pass
            self._fh.close()

    @property
    def log_path(self) -> Path | None:
        return self._path

    @property
    def count(self) -> int:
        return self._count

    def write(self, filename: str, ext: str, mime: str,
              puid: str = "", format_name: str = "",
              basis: str = "", warning: str = "") -> None:
        if not self._writer:
            return
        # Normaliser linjeskift i lange feltverdier
        def _clean(s: str) -> str:
            return (s or "").replace("\n", " ").replace("\r", " ")
        with self._lock:
            self._writer.writerow([
                _clean(filename), _clean(ext), _clean(mime),
                _clean(puid), _clean(format_name),
                _clean(basis), _clean(warning),
            ])
            self._fh.flush()
            self._count += 1
