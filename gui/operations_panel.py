from __future__ import annotations
from typing import Callable
import csv
import datetime
import io
import json
import sys
import threading
import tkinter as tk
from pathlib import Path
import customtkinter as ctk

sys.path.insert(0, str(Path(__file__).parent.parent))

from gui.styles import COLORS, FONTS, cat_color
from gui import dialog_fit
from siard_workflow.operations import (
    SHA256Operation, BlobConvertOperation,
    HexExtractOperation, XmlCleanerOperation, SchemaSelectorOperation,
    AnonymizeOperation,
    XMLValidationOperation, MetadataExtractOperation,
    VirusScanOperation, ConditionalOperation,
    UnpackSiardOperation, RepackSiardOperation,
    WorkflowReportOperation, DiasPackageOperation,
    LobFolderFixOperation, SegFolderFixOperation, SiardMapperOperation,
    StandardizeExtOperation, DepotReportsOperation,
    MetadataQualityOperation, XsdTypeFixOperation, DateSpanOperation,
)
from siard_workflow.systemspecific_operations import CosDocMailMergeOperation
from settings import save_op_params, save_config, get_config, _SETTINGS_FILE


# ─────────────────────────────────────────────────────────────────────────────
# Autocomplete-datakilder
# ─────────────────────────────────────────────────────────────────────────────

import app_paths as _app_paths
_SOURCES_DIR        = _app_paths.resource("siard_workflow", "sources")
_KOMMUNENUMMER_CSV  = _SOURCES_DIR / "kommunenummer.csv"
# Pakket program: ressursmappa er skrivebeskyttet — cachen skrives i datamappa,
# og den medfølgende cachen brukes til første oppdatering (også uten nett)
_KILDESYSTEM_SEED   = _SOURCES_DIR / "kildesystem_cache.json"
_KILDESYSTEM_CACHE  = (_app_paths.data_dir() / "kildesystem_cache.json"
                       if _app_paths.FROZEN else _KILDESYSTEM_SEED)
_SHEETS_URL         = ("https://docs.google.com/spreadsheets/d/"
                       "1JJr_MBt97aZasAInCnvhGmyTcv7OizrYApQCkQOjyLw/export?format=csv")

_kommunenummer_list: list[str] | None = None
_kildesystem_list:   list[str] | None = None


def _get_kommunenummer() -> list[str]:
    global _kommunenummer_list
    if _kommunenummer_list is not None:
        return _kommunenummer_list
    result = []
    try:
        with open(_KOMMUNENUMMER_CSV, encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f, delimiter=";")
            for row in reader:
                kode = row.get("Kodeverdi", "").strip()
                navn = row.get("Navn", "").strip()
                if kode and navn:
                    label = f"{kode} - {navn} kommune"
                    if label not in result:
                        result.append(label)
        result.sort()
    except Exception:
        pass
    _kommunenummer_list = result
    return result


def _get_kildesystem() -> list[str]:
    global _kildesystem_list
    if _kildesystem_list is not None:
        return _kildesystem_list

    # Forsøk cache først
    cached = _load_kildesystem_cache()
    if cached is not None:
        _kildesystem_list = cached
        _refresh_kildesystem_async()   # oppdater i bakgrunnen
        return cached

    # Ingen cache — hent synkront (første gang)
    fetched = _fetch_kildesystem()
    _kildesystem_list = fetched if fetched is not None else []
    return _kildesystem_list


def _load_kildesystem_cache() -> list[str] | None:
    for path in (_KILDESYSTEM_CACHE, _KILDESYSTEM_SEED):
        try:
            if path.exists():
                data = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(data, list) and data:
                    return data
        except Exception:
            pass
    return None


def _fetch_kildesystem() -> list[str] | None:
    try:
        import urllib.request
        with urllib.request.urlopen(_SHEETS_URL, timeout=8) as resp:
            raw = resp.read().decode("utf-8")
        result = []
        reader = csv.DictReader(io.StringIO(raw))
        for row in reader:
            navn = (row.get("Navn") or "").strip()
            lev  = (row.get("Leverandør") or "").strip()
            if navn:
                result.append(f"{navn} ({lev})" if lev else navn)
        result.sort()
        try:
            _KILDESYSTEM_CACHE.write_text(
                json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception:
            pass
        return result
    except Exception:
        return None


def _refresh_kildesystem_async():
    def _worker():
        global _kildesystem_list
        fetched = _fetch_kildesystem()
        if fetched:
            _kildesystem_list = fetched
    threading.Thread(target=_worker, daemon=True).start()


def _get_autocomplete_list(source: str) -> list[str]:
    if source == "kommunenummer":
        return _get_kommunenummer()
    if source == "kildesystem":
        return _get_kildesystem()
    return []


# ── SIARD-metadata-forslag ────────────────────────────────────────────────────

_current_siard_path: "Path | None" = None
_current_upstream_op_ids: list = []


def set_current_siard_path(path: "Path | None") -> None:
    global _current_siard_path
    _current_siard_path = path
    # Les metadata.xml i bakgrunnen med en gang, så forslagene er klare når
    # et felt med forslag åpnes
    _siard_meta(path)


def set_upstream_op_ids(ids: list) -> None:
    global _current_upstream_op_ids
    _current_upstream_op_ids = list(ids)


# Feltene i metadata.xml som brukes til forslag (små bokstaver)
_SIARD_META_TAGS = ("databaseorigin", "dborigin", "archivename",
                    "producerapplication", "databaseproduct")
# (sti, endret, størrelse) → {felt: tekst}. Leses ÉN gang per SIARD-fil, i en
# bakgrunnstråd: å åpne en SIARD med mange LOB-filer tar sekunder (hele
# innholdslista må leses), og før ble det gjort på nytt for hvert tastetrykk.
_siard_meta_cache:   dict = {}
_siard_meta_loading: set = set()
_siard_meta_lock = threading.Lock()


def _read_siard_meta(path) -> dict:
    """Leser forslagsfeltene fra metadata.xml i SIARD-fila (kan ta tid)."""
    import zipfile
    import xml.etree.ElementTree as ET
    found: dict = {}

    def _scan(f) -> None:
        # Feltene står foran <schemas> — resten (kan være mange MB) leses ikke
        for event, el in ET.iterparse(f, events=("start", "end")):
            tag = el.tag.rsplit("}", 1)[-1].lower()
            if event == "start":
                if tag == "schemas":
                    break
            elif tag in _SIARD_META_TAGS and tag not in found:
                found[tag] = (el.text or "").strip()

    # Rask vei: bare metadata.xml leses. Å åpne arkivet med zipfile bygger
    # hele innholdslista i Python — sekunder med full last for store uttrekk,
    # og brukergrensesnittet blir tregt imens selv om det skjer i en bakgrunnstråd.
    from siard_workflow.core.zip_progress import read_member_fast
    got = read_member_fast(path, ("header/metadata.xml",))
    if got is not None:
        try:
            _scan(io.BytesIO(got[1]))
            return found
        except ET.ParseError:
            found.clear()
    with zipfile.ZipFile(path, "r") as zf:
        try:
            member = zf.getinfo("header/metadata.xml")
        except KeyError:
            member = next((i for i in zf.infolist()
                           if i.filename.lower().endswith("metadata.xml")), None)
            if member is None:
                return found
        with zf.open(member) as f:
            _scan(f)
    return found


def _siard_meta(path) -> "dict | None":
    """
    Forslagsfeltene for SIARD-fila, eller None mens de leses i bakgrunnen
    (og når fila ikke finnes). Blokkerer aldri.
    """
    if path is None:
        return None
    try:
        import os
        st = os.stat(path)
        key = (str(path), st.st_mtime_ns, st.st_size)
    except OSError:
        return None
    with _siard_meta_lock:
        if key in _siard_meta_cache:
            return _siard_meta_cache[key]
        if key in _siard_meta_loading:
            return None
        _siard_meta_loading.add(key)

    def _worker():
        try:
            meta = _read_siard_meta(path)
        except Exception:
            meta = {}
        with _siard_meta_lock:
            # Bare siste versjon av hver fil beholdes
            for k in [k for k in _siard_meta_cache if k[0] == key[0]]:
                del _siard_meta_cache[k]
            _siard_meta_cache[key] = meta
            _siard_meta_loading.discard(key)

    threading.Thread(target=_worker, daemon=True,
                     name="siard-meta-forslag").start()
    return None


def _get_siard_suggestions(source: str) -> list[str]:
    """
    Forslag ut fra metadata.xml i aktiv SIARD-fil. Kalles for hvert
    tastetrykk og må derfor svare straks: metadata leses i bakgrunnen, og
    fram til de er klare gis ingen SIARD-forslag.
    """
    meta = _siard_meta(_current_siard_path)
    if not meta:
        return []
    try:
        def _text(tag: str) -> str:
            return meta.get(tag.lower(), "")

        if source == "kommunenummer":
            origin = _text("databaseOrigin") or _text("dbOrigin") or _text("archiveName")
            if not origin:
                return []
            full = _get_kommunenummer()
            low = origin.lower()
            # Treff på navn-del (etter " - ")
            return [x for x in full if low in x.split(" - ", 1)[-1].lower()][:10]

        if source == "kildesystem":
            app = _text("producerApplication") or _text("databaseProduct")
            if not app:
                return []
            full = _get_kildesystem()
            low = app.lower()
            return [x for x in full if low in x.lower()][:10]

    except Exception:
        pass
    return []


# ── Autocomplete-widget ───────────────────────────────────────────────────────

class _AutocompleteEntry(ctk.CTkFrame):
    """CTkEntry med nedtrekksliste (Listbox-popup) for autocomplete."""

    MIN_CHARS = 3
    MAX_ITEMS = 60

    def __init__(self, master, full_list: list[str], variable: ctk.StringVar,
                 siard_source: str = "", width: int = 280, **kwargs):
        super().__init__(master, fg_color="transparent", width=width, height=32)
        self._full   = full_list
        self._var    = variable
        self._source = siard_source
        self._popup  = None
        self._lb     = None
        self._skip_focusout = False

        self._entry = ctk.CTkEntry(
            self, textvariable=variable, width=width,
            fg_color=COLORS["bg"],
            font=ctk.CTkFont(family=FONTS["mono"], size=11),
        )
        self._entry.pack(fill="x", expand=True)
        self._entry.bind("<KeyRelease>", self._on_key)
        self._entry.bind("<FocusOut>",   self._on_focusout)
        self._entry.bind("<Down>",       self._focus_list)
        self._entry.bind("<Escape>",     lambda e: self._close())
        self._entry.bind("<Return>",     lambda e: self._close())

    # ── Filtrering ───────────────────────────────────────────────────────────

    def _filtered(self) -> list[str]:
        text = self._var.get().lower()
        if not text:
            return []
        matches = [x for x in self._full if text in x.lower()]
        # SIARD-forslag øverst (uthevet med "★ ")
        if self._source:
            siard = _get_siard_suggestions(self._source)
            top = [x for x in siard if text in x.lower()]
            for x in top:
                if x in matches:
                    matches.remove(x)
            prefixed = [f"★  {x}" for x in top]
            matches  = prefixed + matches
        return matches[:self.MAX_ITEMS]

    # ── Tastatur-hendelser ───────────────────────────────────────────────────

    def _on_key(self, event):
        if len(self._var.get()) >= self.MIN_CHARS:
            items = self._filtered()
            if items:
                self._show(items)
                return
        self._close()

    def _focus_list(self, event):
        if self._lb and self._lb.winfo_exists() and self._lb.size() > 0:
            self._lb.focus_set()
            self._lb.selection_set(0)
            self._lb.activate(0)

    # ── Popup ────────────────────────────────────────────────────────────────

    def _show(self, items: list[str]):
        inner = self._entry._entry          # underliggende tk.Entry
        x  = inner.winfo_rootx()
        y  = inner.winfo_rooty() + inner.winfo_height() + 2
        w  = inner.winfo_width()
        n  = min(len(items), 8)
        lh = 19

        if self._popup is None or not self._popup.winfo_exists():
            self._popup = tk.Toplevel(self._entry)
            self._popup.wm_overrideredirect(True)
            self._popup.configure(bg=COLORS["border"])

            sb = tk.Scrollbar(self._popup, width=12,
                              troughcolor=COLORS["panel"],
                              bg=COLORS["border"])
            sb.pack(side="right", fill="y")

            self._lb = tk.Listbox(
                self._popup,
                yscrollcommand=sb.set,
                bg=COLORS["panel"],
                fg=COLORS["text"],
                selectbackground=COLORS["accent"],
                selectforeground="#ffffff",
                font=("Courier New", 10),
                bd=0, highlightthickness=0,
                activestyle="none",
                relief="flat",
            )
            self._lb.pack(side="left", fill="both", expand=True)
            sb.config(command=self._lb.yview)
            self._lb.bind("<<ListboxSelect>>", self._on_select)
            self._lb.bind("<FocusOut>",        self._on_focusout)
            self._lb.bind("<Escape>",          lambda e: self._close())
            self._lb.bind("<Return>",          self._on_select)

        self._popup.geometry(f"{w}x{n * lh + 4}+{x}+{y}")
        self._popup.lift()
        self._lb.delete(0, "end")
        for item in items:
            self._lb.insert("end", item)

    def _close(self):
        if self._popup and self._popup.winfo_exists():
            self._popup.destroy()
        self._popup = None
        self._lb    = None

    # ── Valg ─────────────────────────────────────────────────────────────────

    def _on_select(self, event):
        if not self._lb:
            return
        sel = self._lb.curselection()
        if sel:
            val = self._lb.get(sel[0])
            # Fjern "★  "-prefiks fra SIARD-forslag
            if val.startswith("★  "):
                val = val[3:]
            self._var.set(val)
            self._skip_focusout = True
            self._close()
            self._entry.focus_set()

    # ── Fokus ─────────────────────────────────────────────────────────────────

    def _on_focusout(self, event):
        if self._skip_focusout:
            self._skip_focusout = False
            return
        self.after(120, self._check_focus)

    def _check_focus(self):
        try:
            focused = self.focus_get()
            if self._lb and focused is self._lb:
                return
            if hasattr(self._entry, "_entry") and focused is self._entry._entry:
                return
            self._close()
        except Exception:
            self._close()


# ─────────────────────────────────────────────────────────────────────────────

class _ToolTip:
    """Balloon-tooltip for tkinter/CustomTkinter-widgets."""

    def __init__(self, widget, text: str, delay: int = 500):
        self._widget  = widget
        self._text    = text
        self._delay   = delay
        self._tip_win = None
        self._job_id  = None
        widget.bind("<Enter>",       self._schedule, add="+")
        widget.bind("<Leave>",       self._hide,     add="+")
        widget.bind("<ButtonPress>", self._hide,     add="+")

    def _schedule(self, _=None):
        self._cancel()
        self._job_id = self._widget.after(self._delay, self._show)

    def _cancel(self):
        if self._job_id:
            self._widget.after_cancel(self._job_id)
            self._job_id = None

    def _show(self):
        if self._tip_win:
            return
        x = self._widget.winfo_rootx() + 8
        y = self._widget.winfo_rooty() + self._widget.winfo_height() + 4
        self._tip_win = tw = tk.Toplevel(self._widget)
        tw.wm_overrideredirect(True)
        tw.wm_geometry(f"+{x}+{y}")
        tk.Label(
            tw, text=self._text,
            justify="left",
            background=COLORS["panel"],
            foreground=COLORS["text"],
            font=("Courier New", 11),
            relief="solid", borderwidth=1,
            wraplength=300, padx=8, pady=5,
        ).pack()

    def _hide(self, _=None):
        self._cancel()
        if self._tip_win:
            self._tip_win.destroy()
            self._tip_win = None


def _dim(hex_color, factor=0.3):
    h = hex_color.lstrip("#")
    r, g, b = int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16)
    bg_r, bg_g, bg_b = 0x19, 0x1d, 0x28
    r2 = int(r * factor + bg_r * (1 - factor))
    g2 = int(g * factor + bg_g * (1 - factor))
    b2 = int(b * factor + bg_b * (1 - factor))
    return "#{:02x}{:02x}{:02x}".format(r2, g2, b2)


# Rekkefølgen på operasjonsfanene
CATEGORY_ORDER = [
    "Pipeline",
    "Integritet",
    "Sikkerhet",
    "Kompatibilitet",
    "Innhold",
    "Systemspesifikt",
    "Metadata",
    "Rapport",
    "SIP/AIP-pakking",
]

OP_DEFS = [
        # ── Pipeline-operasjoner ─────────────────────────────────────────────────
    {
        "cls": UnpackSiardOperation,
        "label": "Pakk ut SIARD",
        "category": "Pipeline",
        "desc": (
            "Pakker ut SIARD-arkivet til en midlertidig mappe én gang. "
            "Etterfølgende operasjoner (Virusskan, HEX Extract, BLOB Konverter) "
            "jobber direkte på filsystemet uten å åpne ZIP-filen på nytt. "
            "Bruk alltid 'Pakk sammen SIARD' som siste operasjon."
        ),
        "status": UnpackSiardOperation.status,
        "params": [],
    },
    {
        "cls": RepackSiardOperation,
        "label": "Pakk sammen SIARD",
        "category": "Pipeline",
        "desc": (
            "Pakker den utpakkede SIARD-strukturen til en ny .siard-fil og "
            "rydder temp-mappen. Bruk alltid som siste operasjon etter "
            "'Pakk ut SIARD' i pipeline-arbeidsflyten."
        ),
        "status": RepackSiardOperation.status,
        "params": [
            {"key": "output_suffix", "label": "Suffix ny SIARD-fil",
             "type": "str", "default": "_konvertert"},
            {"key": "lob_storage", "label": "LOB-fillager i resultat",
             "type": "choice", "choices": ["intern", "ekstern"],
             "default": "intern"},
            {"key": "keep_temp", "label": "Behold temp-mappe",
             "type": "bool", "default": False},
            {"key": "compress_level",
             "label": "ZIP-kompresjon 0-9 (tom = bruk global)",
             "type": "str", "default": ""},
        ],
    },
    # ── Standard operasjoner ─────────────────────────────────────────────────
    {
        "cls": SHA256Operation,
        "label": "SHA-256 Sjekksum",
        "category": "Integritet",
        "desc": "Beregner SHA-256 sjekksum for hele SIARD-filen.",
        "status": SHA256Operation.status,
        "params": [
            {"key": "save_to_file", "label": "Lagre .sha256-fil", "type": "bool", "default": True},
            {"key": "chunk_size",   "label": "Chunk-storrelse (bytes)", "type": "int", "default": 8192},
        ],
    },
    {
        "cls": VirusScanOperation,
        "label": "Virusskan",
        "category": "Sikkerhet",
        "desc": (
            "Kjører valgfritt antivirus mot SIARD-filen eller utpakket innhold. "
            "Bruk {FILE} i argumentfeltet som plassholder for skannemålet. "
            "Tom exe-felt = auto-detect (Windows Defender / clamscan). "
            "Eksempel args Windows Defender: scan /ScanType:3 /File:{FILE}  "
            "Eksempel clamscan: --recursive --infected {FILE}"
        ),
        "status": VirusScanOperation.status,
        "params": [
            {"key": "scan_target",   "label": "Skannemål",
             "type": "choice", "choices": ["file", "folder"],
             "default": "file",
             "hint": "file = SIARD-fila direkte  |  folder = pakk ut til temp-mappe først"},
            {"key": "av_executable", "label": "AV-program (sti)",
             "type": "str",  "default": "",
             "hint": "Tom = hent fra Innstillinger / auto-detect"},
            {"key": "av_args",       "label": "AV-argumenter",
             "type": "str",  "default": "",
             "hint": "Bruk {FILE} som plassholder. Eks: --recursive --infected {FILE}"},
            {"key": "av_infected_rc","label": "Infisert returkode",
             "type": "str",  "default": "",
             "hint": "Tom = hent fra Innstillinger (standard: 1)"},
            {"key": "keep_temp",     "label": "Behold utpakket mappe",
             "type": "bool", "default": False},
        ],
    },
    {
        "cls": DateSpanOperation,
        "label": "Estimer datospenn (fra–til)",
        "category": "Innhold",
        "desc": (
            "Finner uttrekkets første og siste dato (fra–til). Oppgir metadata.xml et "
            "datospenn (dataOriginTimespan), brukes det uten estimering. Ellers estimeres "
            "spennet fra første nivå med datoer: sak-/journaltabeller → person-/klient-/"
            "barnetabeller (opprettet-/registrert-dato) → LOB-tabeller (rader med fil). "
            "Kjørerapporten viser fra–til per tabell, og avvikende tabeller holdes utenfor. "
            "Fødselsdatoer og frister utelates, og enkeltstående "
            "feilregistreringer (1900-01-01 o.l.) avgjør ikke spennet. Et estimat merkes som "
            "ESTIMAT. Når et spenn er funnet, velger du om det skal skrives inn i "
            "metadata.xml (med XML-kommentar om at verdien er estimert) og brukes videre — "
            "i rapportene og som periode i DIAS-pakken — eller forkastes. Legg operasjonen "
            "tidlig, rett etter 'Pakk ut SIARD', "
            "og før 'Metadata-uttrekk' og 'Kjørerapport'."
        ),
        "status": DateSpanOperation.status,
        "params": [
            {"key": "trim_percent", "label": "Ytterår med under (%) av datoene regnes som avvik",
             "type": "float", "default": 0.05},
            {"key": "use_estimate",
             "label": "Bruk funnet datospenn (skriv til metadata.xml og DIAS-pakke)",
             "type": "choice", "choices": ["Spør", "Ja", "Nei"], "default": "Spør"},
        ],
    },
    {
        "cls": BlobConvertOperation,
        "label": "BLOB Konverter til PDF/A",
        "category": "Innhold",
        "desc": "Identifiserer blob-filer (.bin/.txt/andre), konverterer dokumenter til PDF/A, ekstraher inline NBLOB/NCLOB. Filer som er ren tekst, XML eller ukjent format beholdes. Oppdaterer SIARD-arkivet.",
        "status": BlobConvertOperation.status,
        "params": [
            {"key": "output_suffix",      "label": "Suffix ny SIARD-fil",          "type": "str",    "default": "_konvertert"},
            {"key": "pdfa_version",       "label": "PDF/A-versjon",                 "type": "choice",
             "default": get_config("pdfa_version") or "PDF/A-2u (ISO 19005-2, level U)",
             "choices": [
                 "PDF/A-1a (ISO 19005-1, level A)",
                 "PDF/A-1b (ISO 19005-1, level B)",
                 "PDF/A-2b (ISO 19005-2, level B)",
                 "PDF/A-2u (ISO 19005-2, level U)",
                 "PDF/A-3b (ISO 19005-3, level B)",
             ]},
            {"key": "lo_timeout",         "label": "Maks ventetid uten aktivitet (s)", "type": "int", "default": 300},
            {"key": "skip_existing_pdf",  "label": "Hopp over eksist. PDF",         "type": "bool",   "default": True},
            {"key": "convert_msg",        "label": "E-post (MSG) → PDF/A m/ vedlegg", "type": "bool",   "default": True},
            {"key": "gs_postprocess",     "label": "Ghostscript-etterbehandling",   "type": "choice",
             "default": "Av", "choices": ["Av", "Spør", "Alltid"]},
            {"key": "gs_sample_size",     "label": "Testutvalg (antall filer)",     "type": "int",    "default": 10},
            {"key": "gs_allow_jpeg",      "label": "Tillat JPEG-omkoding av bilder", "type": "bool",   "default": False},
            {"key": "extract_inline",     "label": "Ekstraher inline NBLOB/NCLOB",  "type": "bool",   "default": True},
            {"key": "dry_run",            "label": "Tørkjøring (ikke skriv)",       "type": "bool",   "default": False},
        ],
    },
    {
        "cls": HexExtractOperation,
        "label": "HEX Inline Extract",
        "category": "Innhold",
        "desc": ("Dekoder all inline HEX i LOB-kolonner (tableX.xml). Tekst kortere enn "
                 "min. tekstlengde dekodes inline, lengre tekst eksporteres til .txt-filer. "
                 "BLOB-kolonner med bare tekst omtypes til CLOB; i binære/blandede "
                 "BLOB-kolonner dekodes alle felt til .bin-filer uansett størrelse "
                 "(en BLOB-celle kan ikke holde dekodet tekst). Kjøres før BLOB Konverter."),
        "status": HexExtractOperation.status,
        "params": [
            {"key": "min_text_length", "label": "Min. tekstlengde (tegn)",    "type": "int",  "default": 200},
            {"key": "dry_run",         "label": "Tørkjøring (ikke skriv)",     "type": "bool", "default": False},
        ],
    },
    {
        "cls": XmlCleanerOperation,
        "label": "XML-renser",
        "category": "Innhold",
        "desc": ("Renser tekstfelter i tableX.xml. Fjerner \\u0020-padding "
                 "(SIARD-escaped mellomrom) på slutten av tekstfelter og "
                 "kollapser inline-sekvenser til ett mellomrom."),
        "status": XmlCleanerOperation.status,
        "params": [
            {"key": "clean_padding_spaces", "label": "Rens \\u0020-padding",  "type": "bool", "default": True},
            {"key": "dry_run",              "label": "Tørkjøring (ikke skriv)", "type": "bool", "default": False},
        ],
    },
    {
        "cls": SchemaSelectorOperation,
        "label": "Schema-velger",
        "category": "Innhold",
        "desc": ("Viser dialog der operatør velger hvilke schemas som skal være "
                 "med i resultat-SIARD. Schemas som ikke velges fjernes fra "
                 "metadata.xml og content/."),
        "status": SchemaSelectorOperation.status,
        "params": [
            {"key": "auto_select_all", "label": "Behold alle uten å spørre", "type": "bool", "default": False},
            {"key": "dry_run",         "label": "Tørkjøring (ikke skriv)",   "type": "bool", "default": False},
        ],
    },
    {
        "cls": AnonymizeOperation,
        "label": "SIARD Anonymisering",
        "category": "Innhold",
        "desc": ("Finner personidentifiserende informasjon (fnr, navn, adresse, "
                 "postnr, telefon, e-post) og erstatter med deterministiske "
                 "fiktive verdier (samme verdi → samme fake, bevarer relasjoner). "
                 "BLOB/CLOB/filer byttes til dummy-innhold (Lorem Ipsum-PDF/RTF/"
                 "tekst eller media-stub). Bruker valgfritt LOKAL Ollama for økt "
                 "treffsikkerhet på fritekst — aldri sky."),
        "status": AnonymizeOperation.status,
        "params": [
            {"key": "output_suffix",        "label": "Suffix ny SIARD-fil",          "type": "str",  "default": "_anonymisert"},
            {"key": "use_ollama",           "label": "Bruk lokal Ollama (hvis kjører)", "type": "bool", "default": True},
            {"key": "replace_lobs",         "label": "Bytt BLOB/CLOB/filer til dummy", "type": "bool", "default": True},
            {"key": "replace_binary_media", "label": "Bytt også bilde/lyd/video",     "type": "bool", "default": True},
            {"key": "anonymize_kommune",    "label": "Kommunenavn → Fiktiv… (alle tekstfelt)", "type": "bool", "default": True},
            {"key": "scan_all_text",        "label": "Skann alle tekstfelt for innebygd PII (navn/fnr/e-post/tlf/adresse)", "type": "bool", "default": True},
            {"key": "show_preview",         "label": "Vis forhåndsvisning før endring", "type": "bool", "default": True},
            {"key": "preview_rows",         "label": "Antall eksempelrader i visning", "type": "int",  "default": 5},
            {"key": "analysis_rows",        "label": "Rader Ollama analyserer per tabell", "type": "int", "default": 20},
            {"key": "subset_enabled",       "label": "Reduser datamengde (subset, inntil N rader)", "type": "bool", "default": False},
            {"key": "subset_rows",          "label": "  Rader per tabell (subset)",    "type": "int",  "default": 300},
            {"key": "subset_table_mode",    "label": "  Velg viktige tabeller",        "type": "choice",
             "choices": ["ollama", "heuristic", "manual"], "default": "ollama"},
            {"key": "subset_important_tables", "label": "  Viktige tabeller (manuelt, komma)", "type": "str", "default": ""},
            {"key": "subset_include_children", "label": "  Ta med relaterte barnerader", "type": "bool", "default": True},
            {"key": "dry_run",              "label": "Tørkjøring (ikke skriv)",        "type": "bool", "default": False},
        ],
    },
    # ── Systemspesifikke operasjoner ─────────────────────────────────────────
    {
        "cls": CosDocMailMergeOperation,
        "label": "Acos (CosDoc/Barnevern m.fl.): "
        "Lås opp og flett dokumenter",
        "category": "Systemspesifikt",
        "desc": (
            "Acos (CosDoc/Barnevern m.fl.): Lås opp og flett passordbeskyttede dokumenter i "
            "<prefix>_ElFiler-tabellen og utfører mailmerge for dokumentpar "
            "(SeqNr 1+2 med samme EveID). "
            "Passord utledes av filnavnet (R + omvendt filstamme). "
            "Krever: msoffcrypto-tool (pip) og docx-mailmerge2 (pip)."
        ),
        "status": CosDocMailMergeOperation.status,
        "params": [
            {"key": "output_suffix", "label": "Suffix ny SIARD-fil",      "type": "str",  "default": "_cosdoc"},
            {"key": "table_name",    "label": "Tabellnavn (tom = auto)",   "type": "str",  "default": ""},
            {"key": "lo_timeout",     "label": "LO timeout per fil (s)",    "type": "int",  "default": 120},
            {"key": "dry_run",        "label": "Tørkjøring (ikke skriv)",   "type": "bool", "default": False},
        ],
    },
    # ── Kompatibilitet ───────────────────────────────────────────────────────
    {
        "cls": LobFolderFixOperation,
        "label": "Korriger lobFolder (SCFC→DBPTK)",
        "category": "Kompatibilitet",
        "desc": (
            "Retter tre lobFolder-inkompatibiliteter i SCFC-produserte SIARD-filer "
            "som hindrer LOB-indeksering i DBPTK (issue #1 / DBPTK #749): "
            "legger til database-nivå <lobFolder>content</lobFolder>, "
            "fjerner 'content/'-prefiks og avsluttende '/' fra kolonne-nivå lobFolder. "
            "VALG — ENTEN KDRS Søk & Vis ELLER DBPTK-validering (begge går ikke): "
            "«KDRS Søk & Vis» (standard) beholder filnavnet i file=, slik Søk & Vis "
            "krever — DBPTK-validatoren melder da «not found external lob». "
            "«DBPTK-validering» skriver full sti (file=\"content/schemaN/tableM/lobK/"
            "recordN.ext\") slik DBPTK-validatoren (A_M_5.6-1-2) krever — da finner "
            "KDRS Søk & Vis ikke filene. "
            "I pipeline-modus: modifiserer metadata.xml (og tableX.xml) i den utpakkede mappen. "
            "Standalone: skriver ny <original>_lobfix.siard."
        ),
        "status": LobFolderFixOperation.status,
        "params": [
            {"key": "ref_target",
             "label": "Filreferanser tilpasses (enten/eller)",
             "type": "choice",
             "choices": [LobFolderFixOperation.default_params["ref_target"],
                         "DBPTK-validering (full sti)"],
             "default": LobFolderFixOperation.default_params["ref_target"]},
        ],
    },
    {
        "cls": XsdTypeFixOperation,
        "label": "Rett tableX.xsd (DBPTK P_4.3-3 / T_6.3-1)",
        "category": "Kompatibilitet",
        "desc": (
            "Retter tableX.xsd slik DBPTK-validatoren krever. P_4.3-3: type=\"…\" "
            "som ikke stemmer med kolonnetypen i metadata.xml, typisk FLOAT(53) med "
            "xs:float → xs:double; kun tapsfrie utvidelser (xs:float→xs:double, "
            "heltallsvarianter→xs:integer/xs:decimal). T_6.3-1: minInclusive/"
            "maxExclusive på dateType og dateTimeType settes til DBPTKs eksakte "
            "verdier (år 0001–9999; SCFC skriver 9999-12-31Z som avvises). "
            "Andre avvik rapporteres for manuell vurdering. T_6.0-2: tidspunkt "
            "uten tidssone helt inntil grensen (f.eks. 9999-12-31T23:59:59) kan "
            "ikke avgjøres mot fasetten; de merkes som UTC med «Z» i tableX.xml "
            "(sifrene endres ikke, andre verdier røres ikke). metadata.xml røres "
            "ikke. Legges automatisk til etter 'Pakk ut SIARD' "
            "dersom rettbare avvik oppdages. Standalone: skriver ny "
            "<original>_xsdfix.siard."
        ),
        "status": XsdTypeFixOperation.status,
        "params": [
            {"key": "output_suffix", "label": "Suffix ny SIARD-fil (standalone)",
             "type": "str", "default": "_xsdfix"},
            {"key": "mark_boundary_datetimes",
             "label": "Merk tidspunkt ved grensen som UTC («Z», T_6.0-2)",
             "type": "bool", "default": True},
        ],
    },
    {
        "cls": SegFolderFixOperation,
        "label": "Fjern LOB-segmentering (SIARD 2.2→2.1)",
        "category": "Kompatibilitet",
        "desc": (
            "Fjerner SIARD 2.2 LOB-segmentering (seg_N-mapper) som ikke støttes "
            "av SIARD 2.1: flytter LOB-filene opp ut av seg-mappene og patcher "
            "file=-referansene i tableX.xml tilsvarende. "
            "Kjører kun når mål-versjon (siard_output_version) er 2.1 — ellers "
            "trygt no-op. Legges automatisk til etter 'Pakk ut SIARD' dersom "
            "segmentering oppdages. Støtter pipeline-modus og standalone-modus."
        ),
        "status": SegFolderFixOperation.status,
        "params": [
            {"key": "output_suffix", "label": "Suffix ny SIARD-fil",
             "type": "str", "default": "_segfix"},
        ],
    },
    {
        "cls": MetadataQualityOperation,
        "label": "Rett metadata-kvalitet (dbname/datospenn)",
        "category": "Kompatibilitet",
        "desc": (
            "Retter to innholdsfeil i metadata.xml fra filbaserte uttrekk (typisk SC Full Convert): "
            "filsti i <dbname> (f.eks. 'Data.Q:\\Ikava\\...\\Data' → 'Data') og <dataOriginTimespan> "
            "med sluttdato før startdato. Normaliserer også datospennet til ISO-datoer. "
            "Merk: dette er metadatakvalitet, ikke DBPTK-kompatibilitet — begge feltene er "
            "fri tekst i SIARD-skjemaet og hindrer ikke innlasting. <connection> røres ikke. "
            "Legges automatisk til etter 'Pakk ut SIARD' dersom problemer oppdages. "
            "Støtter pipeline-modus og standalone-modus."
        ),
        "status": MetadataQualityOperation.status,
        "params": [
            {"key": "dbname", "label": "Nytt dbname (tom = utled fra sti)",
             "type": "str", "default": ""},
            {"key": "normalize_dates", "label": "Skriv datospenn som ISO-datoer",
             "type": "bool", "default": True},
            {"key": "output_suffix", "label": "Suffix ny SIARD-fil",
             "type": "str", "default": "_metafix"},
        ],
    },
    {
        "cls": StandardizeExtOperation,
        "label": "Standardiser filendelser",
        "category": "Kompatibilitet",
        "desc": (
            "Omdøper alle LOB-filer med ikke-standard endelser til .bin i SIARD-strukturen "
            "og oppdaterer XML-referansene tilsvarende med XML-kommentarer. "
            "Med «Standardiser LOB-filnavn til recordN» (globale innstillinger) omdøpes også "
            "recN/xrecN/LOBnnnn til recordN slik DBPTK-validatoren (P_4.2-3) krever. "
            "Legges automatisk til etter 'Pakk ut SIARD' dersom slike filer oppdages. "
            "Gjør ingenting hvis begge innstillingene er deaktivert. "
            "Støtter pipeline-modus og standalone-modus."
        ),
        "status": StandardizeExtOperation.status,
        "params": [
            {"key": "output_suffix", "label": "Suffix ny SIARD-fil",
             "type": "str", "default": "_stdext"},
        ],
    },
    {
        "cls": XMLValidationOperation,
        "label": "XML-validering",
        "category": "Integritet",
        "desc": "Validerer metadata.xml og tabellskjemaer.",
        "status": XMLValidationOperation.status,
        "params": [
            {"key": "check_table_xsd", "label": "Sjekk tableX.xsd", "type": "bool", "default": True},
            {"key": "check_column_types",
             "label": "tableX.xsd: kolonnetyper (P_4.3-3) og datofasetter (T_6.3-1)",
             "type": "bool", "default": True},
            {"key": "check_lob_refs",
             "label": "LOB-referanser slik DBPTK-validatoren slår dem opp (A_M_5.6-1-2)",
             "type": "bool", "default": True},
        ],
    },
    {
        "cls": MetadataExtractOperation,
        "label": "Metadata-uttrekk",
        "category": "Rapport",
        "desc": "Henter komplett metadata og genererer PDF-rapport med tabelloversikt, ER-diagram og kolonnedetaljer.",
        "status": MetadataExtractOperation.status,
        "params": [
            {"key": "generate_pdf",        "label": "Generer PDF-rapport",  "type": "bool", "default": True},
            {"key": "generate_er_diagram", "label": "Inkluder ER-diagram",  "type": "bool", "default": True},
            {"key": "pdf_suffix",          "label": "PDF-filsuffiks",        "type": "str",  "default": "_metadata_rapport"},
        ],
    },
    {
        "cls":           SiardMapperOperation,
        "custom_dialog": "SiardMapperParamDialog",
        "label": "Berik SIARD-metadata (SIARDMapper)",
        "category": "Metadata",
        "desc": (
            "Beriker header/metadata.xml med tabell- og kolonnebeskrivelser fra en "
            "JSON-mal produsert av KDRS SIARDMapper-verktøyet. "
            "I pipeline-modus oppdateres metadata.xml direkte. "
            "Uten «Pakk ut SIARD» skrives ny <original>_beriket.siard — eller, "
            "om du velger det, direkte i SIARD-fila. Krever lxml>=4.9.0."
        ),
        "status": SiardMapperOperation.status,
        "params": [
            {"key": "json_template",      "label": "JSON-malfil (sti)",
             "type": "str", "default": ""},
            {"key": "overwrite_existing", "label": "Overstyr eksisterende beskrivelser",
             "type": "bool", "default": False},
            {"key": "standalone_write",   "label": "Uten utpakking: skriv til",
             "type": "choice", "choices": ["ny_fil", "direkte"], "default": "ny_fil",
             "hint": "ny_fil = <original>_beriket.siard (full kopi)  |  "
                     "direkte = i selve SIARD-fila (endrer originalen)"},
        ],
    },
    # ── Pakking ──────────────────────────────────────────────────────────────
    {
        "cls":           DiasPackageOperation,
        "custom_dialog": "DiasParamDialog",
        "label":         "DIAS-pakking (SIP/AIC)",
        "category":      "SIP/AIP-pakking",
        "desc": (
            "Pakker den ferdigbehandlede SIARD-filen inn i et DIAS-pakkeformat "
            "i henhold til METS- og DIAS_PREMIS-standardene, klar for innsending "
            "til langtidsbevaringsplatform (ESSArch). Produserer en AIC-mappe med "
            "SIP, mets.xml, premis.xml, log.xml og komprimert tar-arkiv."
        ),
        "status": DiasPackageOperation.status,
        "params": [
            {"key": "submission_agreement", "label": "Submission Agreement",           "type": "str",    "default": DiasPackageOperation.default_params["submission_agreement"]},
            {"key": "label",                "label": "Pakketittel",                    "type": "str",    "default": DiasPackageOperation.default_params["label"]},
            {"key": "system",               "label": "Kildesystem",                    "type": "autocomplete", "source": "kildesystem", "default": DiasPackageOperation.default_params["system"]},
            {"key": "system_version",       "label": "Systemversjon",                  "type": "str",    "default": DiasPackageOperation.default_params["system_version"]},
            {"key": "archivist_type",       "label": "Arkivtype",
             "type": "choice", "default": DiasPackageOperation.default_params["archivist_type"],
             "choices": ["SIARD", "NOARK-5", "Postjournaler", "Annet"]},
            {"key": "period_start",         "label": "Periodens start (ÅÅÅÅ-MM-DD)",   "type": "str",    "default": DiasPackageOperation.default_params["period_start"]},
            {"key": "period_end",           "label": "Periodens slutt (ÅÅÅÅ-MM-DD)",   "type": "str",    "default": DiasPackageOperation.default_params["period_end"]},
            {"key": "owner_org",            "label": "Eierorganisasjon",               "type": "autocomplete", "source": "kommunenummer", "default": DiasPackageOperation.default_params["owner_org"]},
            {"key": "archivist_org",        "label": "Arkivorganisasjon",              "type": "str",    "default": DiasPackageOperation.default_params["archivist_org"]},
            {"key": "submitter_org",        "label": "Avleverende organisasjon",       "type": "str",    "default": DiasPackageOperation.default_params["submitter_org"]},
            {"key": "submitter_person",     "label": "Avleverende person",             "type": "str",    "default": DiasPackageOperation.default_params["submitter_person"]},
            {"key": "producer_org",         "label": "Produsent (org)",                "type": "str",    "default": DiasPackageOperation.default_params["producer_org"]},
            {"key": "producer_person",      "label": "Produsent (person)",             "type": "str",    "default": DiasPackageOperation.default_params["producer_person"]},
            {"key": "producer_software",    "label": "Produsent (programvare)",        "type": "str",    "default": DiasPackageOperation.default_params["producer_software"]},
            {"key": "creator",              "label": "Skaper",                         "type": "str",    "default": DiasPackageOperation.default_params["creator"]},
            {"key": "preserver",            "label": "Bevaringsansvarlig",             "type": "str",    "default": DiasPackageOperation.default_params["preserver"]},
            {"key": "output_dir",           "label": "Utdatamappe (tom = SIARD-mappe)","type": "str",    "default": DiasPackageOperation.default_params["output_dir"]},
            {"key": "confirm_before_packing",
             "label": "Vis dette vinduet når DIAS-pakkingen starter",
             "type": "bool", "default": DiasPackageOperation.default_params["confirm_before_packing"]},
        ],
    },
        # ── Rapport ──────────────────────────────────────────────────────────────
    {
        "cls": WorkflowReportOperation,
        "label": "Kjørerapport (PDF)",
        "category": "Rapport",
        "desc": (
            "Genererer en PDF-sluttrapport med oversikt over alle utførte steg, "
            "resultater og grafisk fremstilling av nøkkeltall. "
            "Rapporten lagres automatisk i mappen der kilde-SIARD-filen befinner seg. "
            "Legg denne operasjonen sist i workflowen for best resultat."
        ),
        "status": WorkflowReportOperation.status,
        "params": [
            {"key": "report_suffix",   "label": "Filsuffiks rapport",     "type": "str",  "default": "_workflow_rapport"},
            {"key": "include_charts",  "label": "Inkluder kakediagrammer", "type": "bool", "default": True},
            {"key": "include_details", "label": "Inkluder detaljseksjoner","type": "bool", "default": True},
        ],
    },
    {
        "cls": DepotReportsOperation,
        "label": "Depotrapporter (PDF)",
        "category": "Rapport",
        "desc": (
            "Genererer et sett depot-PDF-rapporter (Arkivinformasjon, "
            "Konverteringsrapport, Filorganisering og Behandlingssammendrag). "
            "Hvilke rapporter som lages velges automatisk ut fra hvilke "
            "operasjoner som ble kjørt. Legg operasjonen sist i workflowen "
            "(før DIAS-pakking — rapportene tas med i pakken)."
        ),
        "status": DepotReportsOperation.status,
        "params": [
            {"key": "report_subdir",             "label": "Undermappe (tom = SIARD-mappe)", "type": "str",  "default": "depotrapporter"},
            {"key": "include_archive_info",      "label": "Arkivinformasjon",        "type": "bool", "default": True},
            {"key": "include_conversion",        "label": "Konverteringsrapport",    "type": "bool", "default": True},
            {"key": "include_file_organization", "label": "Filorganisering",         "type": "bool", "default": True},
            {"key": "include_summary",           "label": "Behandlingssammendrag",   "type": "bool", "default": True},
            {"key": "open_folder",               "label": "Åpne mappen etterpå",     "type": "bool", "default": True},
        ],
    },
    #{
    #    "cls": None,
    #    "label": "Betinget (IF-flagg)",
    #    "category": "Kontroll",
    #    "desc": "Kjorer en operasjon kun hvis et kontekstflagg er True/False.",
    #    "status": 2,
    #    "params": [],
    #    "special": "conditional",
    #},
]


class ParamDialog(ctk.CTkToplevel):
    def __init__(self, parent, op_def, on_confirm, on_saved=None):
        super().__init__(parent)
        self.title("Konfigurer: " + op_def["label"])
        self.configure(fg_color=COLORS["surface"])
        self.grab_set()
        self._op_def    = op_def
        self._on_confirm = on_confirm
        self._on_saved   = on_saved   # kalles med (operation_id, params, settings_path)
        self._vars       = {}
        self._validators: list = []
        # Bredden følger innholdet: brede felt eller lang beskrivelse gir et
        # bredere vindu. Høyden regnes ut fra innholdet etter at det er bygget
        # (se dialog_fit) — beskrivelsen og parameterne ligger i én rullbar
        # kropp, og knappene er festet nederst, så de er alltid synlige også
        # med stor skrift (Ctrl +) eller på en liten/skalert skjerm.
        has_wide = any(p.get("type") in ("hw_int", "autocomplete") or p.get("key") == "temp_dir"
                       for p in op_def.get("params", []))
        self._width = 640 if (has_wide or len(op_def.get("desc") or "") > 240) else 520
        self._param_frame = None
        self._build()
        self.resizable(True, True)
        self._fit(parent)

    _PANEL_PAD = 64      # rullefelt og marger rundt parameterpanelet
    _GROW_MAX = 980      # så bredt får vinduet bli før feltene legges under ledeteksten

    def _fit(self, parent) -> None:
        """
        Bredde ut fra parameterpanelet og høyde ut fra innholdet, aldri større
        enn skjermen. Ledetekst og felt står ved siden av hverandre; blir de
        for brede (stor skrift, liten skjerm), ble feltet før klemt sammen til
        det forsvant — nå utvides vinduet, og rekker ikke det, legges feltet
        under ledeteksten.
        """
        max_w, _ = dialog_fit.max_size(self, parent)
        w = dialog_fit.width_for(self, self._width, self._btns, parent=parent)
        frm = self._param_frame
        if frm is not None:
            need = dialog_fit.content_width(self, frm, pad=self._PANEL_PAD)
            if need > min(max_w, self._GROW_MAX):
                self._stack_params(frm, w - self._PANEL_PAD - 24)
                need = dialog_fit.content_width(self, frm, pad=self._PANEL_PAD)
            w = min(max(w, need), max_w)
        self._desc_label.configure(wraplength=w - 76)
        dialog_fit.fit_to_content(self, w, scroll=self._body, parent=parent,
                                  min_height=220, min_w=420, min_h=220)

    @staticmethod
    def _stack_params(frm, wrap: int) -> None:
        """Legger hvert felt under ledeteksten sin (i stedet for ved siden av)."""
        rows: dict = {}
        for ch in frm.winfo_children():
            try:
                info = ch.grid_info()
            except Exception:
                info = None
            if info:
                rows.setdefault(int(info["row"]), {})[int(info["column"])] = ch
        frm.grid_columnconfigure(0, weight=1)
        frm.grid_columnconfigure(1, weight=0)
        for n, (_row, cells) in enumerate(sorted(rows.items())):
            lbl, ctl = cells.get(0), cells.get(1)
            if lbl is not None:
                try:
                    lbl.configure(wraplength=max(200, wrap), justify="left")
                except Exception:
                    pass
                lbl.grid(row=2 * n, column=0, columnspan=2, padx=12,
                         pady=(8, 2 if ctl is not None else 8), sticky="w")
            if ctl is not None:
                ctl.grid(row=2 * n + 1, column=0, columnspan=2, padx=12,
                         pady=(0, 8), sticky="w")

    def _build(self):
        self.grid_columnconfigure(0, weight=1)
        self.grid_rowconfigure(1, weight=1)   # den rullbare kroppen vokser/krymper
        self.grid_rowconfigure(10, weight=0)  # knapper forblir nederst
        ctk.CTkLabel(self, text=self._op_def["label"],
                     font=ctk.CTkFont(family=FONTS["mono"], size=14, weight="bold"),
                     text_color=COLORS["accent"]).grid(row=0, column=0, padx=20, pady=(18,4), sticky="w")
        body = ctk.CTkScrollableFrame(
            self, fg_color="transparent", corner_radius=0,
            scrollbar_button_color=COLORS["border"])
        body.grid(row=1, column=0, padx=(12, 4), pady=(0, 10), sticky="nsew")
        body.grid_columnconfigure(0, weight=1)
        self._body = body
        self._desc_label = ctk.CTkLabel(
            body, text=self._op_def["desc"],
            font=ctk.CTkFont(family=FONTS["mono"], size=11),
            text_color=COLORS["muted"], justify="left", anchor="w",
            wraplength=self._width - 76)
        self._desc_label.grid(row=0, column=0, padx=8, pady=(0, 12), sticky="w")
        dialog_fit.follow_width(self._desc_label, body, pad=24)
        params = self._op_def.get("params", [])
        if not params:
            ctk.CTkLabel(body, text="Ingen parametere.",
                         font=ctk.CTkFont(family=FONTS["mono"], size=11),
                         text_color=COLORS["text_sub"]).grid(row=1, column=0, padx=8, pady=16)
        else:
            frm = ctk.CTkFrame(body, fg_color=COLORS["panel"], corner_radius=8)
            frm.grid(row=1, column=0, padx=(4, 8), pady=(0, 4), sticky="ew")
            frm.grid_columnconfigure(1, weight=1)
            self._param_frame = frm
            for i, p in enumerate(params):
                ctk.CTkLabel(frm, text=p["label"],
                             font=ctk.CTkFont(family=FONTS["mono"], size=11),
                             text_color=COLORS["text"]).grid(row=i, column=0, padx=12, pady=8, sticky="w")
                if p["type"] == "bool":
                    var = ctk.BooleanVar(value=p["default"])
                    ctk.CTkSwitch(frm, text="", variable=var,
                                  onvalue=True, offvalue=False,
                                  button_color=COLORS["accent"]).grid(row=i, column=1, padx=12, sticky="e")
                    self._vars[p["key"]] = (var, "bool")
                    continue
                elif p["type"] == "choice":
                    var = ctk.StringVar(value=str(p["default"]))
                    ctk.CTkOptionMenu(
                        frm,
                        variable=var,
                        values=p.get("choices", [p["default"]]),
                        fg_color=COLORS["bg"],
                        button_color=COLORS["accent"],
                        button_hover_color=COLORS["accent_dim"],
                        text_color=COLORS["text"],
                        dropdown_fg_color=COLORS["panel"],
                        dropdown_text_color=COLORS["text"],
                        font=ctk.CTkFont(family=FONTS["mono"], size=10),
                        width=280,
                    ).grid(row=i, column=1, padx=12, sticky="e")
                    self._vars[p["key"]] = (var, "choice")
                elif p["type"] == "int":
                    var = ctk.StringVar(value=str(p["default"]))
                    ctk.CTkEntry(frm, textvariable=var, width=100, fg_color=COLORS["bg"],
                                 font=ctk.CTkFont(family=FONTS["mono"], size=11)).grid(row=i, column=1, padx=12, sticky="e")
                elif p["type"] == "hw_int":
                    # Int-felt med Auto-knapp som foreslår basert på maskinvare
                    var = ctk.StringVar(value=str(p["default"]))
                    cell = ctk.CTkFrame(frm, fg_color="transparent")
                    cell.grid(row=i, column=1, padx=12, sticky="e")
                    ctk.CTkEntry(cell, textvariable=var, width=80,
                                 fg_color=COLORS["bg"],
                                 font=ctk.CTkFont(family=FONTS["mono"], size=11)
                                 ).pack(side="left", padx=(0, 4))

                    def _auto_hw(v=var):
                        try:
                            from siard_workflow.operations.blob_convert_operation \
                                import suggest_lo_defaults
                            hw = suggest_lo_defaults()
                            v.set(str(hw["max_workers"]))
                            if "lo_batch_size" in self._vars:
                                self._vars["lo_batch_size"][0].set(str(hw["lo_batch_size"]))
                            save_config({
                                "max_workers":   hw["max_workers"],
                                "lo_batch_size": hw["lo_batch_size"],
                            })
                            from tkinter import messagebox
                            messagebox.showinfo(
                                "Maskinvare-forslag",
                                f"Prosessor: {hw['_cpus']} kjerner\n"
                                f"RAM: {hw['_ram_gb']} GB\n\n"
                                f"Tråder satt til: {hw['max_workers']}\n"
                                f"Batch-størrelse satt til: {hw['lo_batch_size']}",
                                parent=self)
                        except Exception as exc:
                            from tkinter import messagebox
                            messagebox.showerror("Feil", str(exc), parent=self)

                    ctk.CTkButton(cell, text="Auto", width=52,
                                  fg_color=COLORS["accent"], hover_color=COLORS["accent_dim"], text_color=COLORS["on_accent"],
                                  font=ctk.CTkFont(family=FONTS["mono"], size=10),
                                  command=_auto_hw).pack(side="left")
                    self._vars[p["key"]] = (var, "int")
                elif p["key"] == "temp_dir":
                    # Spesialbehandling: tekstfelt + Bla-knapp + Auto-knapp
                    var = ctk.StringVar(value=str(p["default"]))
                    cell = ctk.CTkFrame(frm, fg_color="transparent")
                    cell.grid(row=i, column=1, padx=12, sticky="e")
                    entry = ctk.CTkEntry(cell, textvariable=var, width=160,
                                         fg_color=COLORS["bg"],
                                         font=ctk.CTkFont(family=FONTS["mono"], size=10))
                    entry.pack(side="left", padx=(0, 4))

                    def _browse_temp(v=var):
                        from tkinter import filedialog
                        d = filedialog.askdirectory(title="Velg temp-mappe")
                        if d:
                            v.set(d)

                    def _auto_temp(v=var):
                        try:
                            from disk_selector import get_disk_candidates, format_bytes
                            cands = get_disk_candidates()
                            if cands:
                                best = cands[0]
                                v.set(str(best["path"]))
                                # Vis alle kandidater i en popup-label
                                info = "\n".join(
                                    f"{'✓' if j==0 else ' '} {c['label']}"
                                    for j, c in enumerate(cands))
                                from tkinter import messagebox
                                messagebox.showinfo(
                                    "Tilgjengelige disker", info, parent=self)
                            else:
                                v.set("")
                                from tkinter import messagebox
                                messagebox.showwarning(
                                    "Ingen disk",
                                    "Ingen disk med nok ledig plass funnet.\n"
                                    "Legg inn mappe manuelt.", parent=self)
                        except Exception as exc:
                            from tkinter import messagebox
                            messagebox.showerror("Feil", str(exc), parent=self)

                    ctk.CTkButton(cell, text="Bla…", width=46,
                                  fg_color=COLORS["btn"], hover_color=COLORS["btn_hover"], text_color=COLORS["btn_text"], border_color=COLORS["btn_border"], border_width=1,
                                  font=ctk.CTkFont(family=FONTS["mono"], size=10),
                                  command=_browse_temp).pack(side="left", padx=(0, 4))
                    ctk.CTkButton(cell, text="Auto", width=46,
                                  fg_color=COLORS["accent"], hover_color=COLORS["accent_dim"], text_color=COLORS["on_accent"],
                                  font=ctk.CTkFont(family=FONTS["mono"], size=10),
                                  command=_auto_temp).pack(side="left")
                elif p["type"] == "autocomplete":
                    var = ctk.StringVar(value=str(p["default"]))
                    ac = _AutocompleteEntry(
                        frm,
                        full_list=_get_autocomplete_list(p.get("source", "")),
                        variable=var,
                        siard_source=p.get("source", ""),
                        width=280,
                    )
                    ac.grid(row=i, column=1, padx=12, sticky="e")
                    self._vars[p["key"]] = (var, "str")
                    continue
                else:
                    _default = str(p["default"])
                    var = ctk.StringVar(value=_default)
                    _entry = ctk.CTkEntry(frm, textvariable=var, width=200, fg_color=COLORS["bg"],
                                         font=ctk.CTkFont(family=FONTS["mono"], size=11))
                    _entry.grid(row=i, column=1, padx=12, sticky="e")
                    if p["key"] in ("period_start", "period_end"):
                        def _make_validator(e=_entry, v=var, key=p["key"]):
                            def _validate():
                                val = v.get().strip()
                                ok = not val
                                if not ok:
                                    try:
                                        datetime.datetime.strptime(val, "%Y-%m-%d")
                                        ok = True
                                    except ValueError:
                                        try:
                                            datetime.datetime.strptime(val, "%Y")
                                            suffix = "-01-01" if key == "period_start" else "-12-31"
                                            v.set(val + suffix)
                                            ok = True
                                        except ValueError:
                                            pass
                                e.configure(border_color=COLORS["border"] if ok else COLORS["red"])
                                return ok
                            return _validate
                        _fn = _make_validator()
                        self._validators.append(_fn)
                        _entry.bind("<FocusOut>", lambda _, f=_fn: f())
                self._vars[p["key"]] = (var, p["type"])
        btns = ctk.CTkFrame(self, fg_color="transparent")
        btns.grid(row=10, column=0, padx=16, pady=(0,16), sticky="e")
        self._btns = btns
        ctk.CTkButton(btns, text="Avbryt", width=90,
                      fg_color=COLORS["btn"], hover_color=COLORS["btn_hover"], text_color=COLORS["btn_text"], border_color=COLORS["btn_border"], border_width=1,
                      font=ctk.CTkFont(family=FONTS["mono"], size=11),
                      command=self.destroy).pack(side="left", padx=(0,8))
        ctk.CTkButton(btns, text="Legg til", width=110,
                      fg_color=COLORS["accent"], hover_color=COLORS["accent_dim"], text_color=COLORS["on_accent"],
                      font=ctk.CTkFont(family=FONTS["mono"], size=11, weight="bold"),
                      command=self._confirm).pack(side="left")

    def _confirm(self):
        if not all(fn() for fn in self._validators):
            return
        kwargs = {}
        for key, (var, typ) in self._vars.items():
            val = var.get()
            if typ == "int":
                try: val = int(val)
                except ValueError: val = 0
            elif typ == "bool":
                val = bool(val)
            kwargs[key] = val

        op_cls = self._op_def.get("cls")
        op     = op_cls(**kwargs) if op_cls else None

        # Lagre innstillinger permanent til settings.json
        if op and op.operation_id:
            try:
                save_op_params(op.operation_id, kwargs)
                # Lagre format-innstillinger til config.json
                _config_keys = {"pdfa_version"}
                _config_updates = {k: kwargs[k] for k in _config_keys if k in kwargs}
                if _config_updates:
                    save_config(_config_updates)
                if self._on_saved:
                    self._on_saved(op.operation_id, kwargs, _SETTINGS_FILE)
            except Exception as e:
                if self._on_saved:
                    self._on_saved(op.operation_id, kwargs, None,
                                   error=str(e))

        self._on_confirm(op)
        self.destroy()


class _ConditionalDialog(ctk.CTkToplevel):
    _FLAG_OPTS = ["has_blobs", "virus_found"]

    def __init__(self, parent, on_add):
        super().__init__(parent)
        self.title("Betinget operasjon")
        self.geometry("420x320")
        self.configure(fg_color=COLORS["surface"])
        self.grab_set()
        self._on_add = on_add
        self._build()

    def _build(self):
        ctk.CTkLabel(self, text="Konfigurer IF-operasjon",
                     font=ctk.CTkFont(family=FONTS["mono"], size=13, weight="bold"),
                     text_color=COLORS["accent"]).pack(padx=20, pady=(18,4), anchor="w")
        frm = ctk.CTkFrame(self, fg_color=COLORS["panel"], corner_radius=8)
        frm.pack(padx=16, pady=8, fill="x")
        frm.grid_columnconfigure(1, weight=1)
        ctk.CTkLabel(frm, text="Flagg:", font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["text"]).grid(row=0, column=0, padx=12, pady=8, sticky="w")
        self._flag_var = ctk.StringVar(value=self._FLAG_OPTS[0])
        ctk.CTkOptionMenu(frm, values=self._FLAG_OPTS, variable=self._flag_var,
                          fg_color=COLORS["bg"], button_color=COLORS["accent"],
                          font=ctk.CTkFont(family=FONTS["mono"], size=11),
                          width=180).grid(row=0, column=1, padx=12, sticky="e")
        ctk.CTkLabel(frm, text="Kjor nar:", font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["text"]).grid(row=1, column=0, padx=12, pady=8, sticky="w")
        self._when_var = ctk.StringVar(value="True")
        ctk.CTkOptionMenu(frm, values=["True", "False"], variable=self._when_var,
                          fg_color=COLORS["bg"], button_color=COLORS["accent"],
                          font=ctk.CTkFont(family=FONTS["mono"], size=11),
                          width=180).grid(row=1, column=1, padx=12, sticky="e")
        ctk.CTkLabel(frm, text="Operasjon:", font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["text"]).grid(row=2, column=0, padx=12, pady=8, sticky="w")
        inner_ops = [d["label"] for d in OP_DEFS if d.get("cls") and not d.get("special")]
        self._inner_var = ctk.StringVar(value=inner_ops[0])
        ctk.CTkOptionMenu(frm, values=inner_ops, variable=self._inner_var,
                          fg_color=COLORS["bg"], button_color=COLORS["accent"],
                          font=ctk.CTkFont(family=FONTS["mono"], size=11),
                          width=180).grid(row=2, column=1, padx=12, sticky="e")
        btns = ctk.CTkFrame(self, fg_color="transparent")
        btns.pack(padx=16, pady=12, anchor="e")
        ctk.CTkButton(btns, text="Avbryt", width=90,
                      fg_color=COLORS["btn"], hover_color=COLORS["btn_hover"], text_color=COLORS["btn_text"], border_color=COLORS["btn_border"], border_width=1,
                      font=ctk.CTkFont(family=FONTS["mono"], size=11),
                      command=self.destroy).pack(side="left", padx=(0,8))
        ctk.CTkButton(btns, text="Legg til", width=110,
                      fg_color=COLORS["accent"], hover_color=COLORS["accent_dim"], text_color=COLORS["on_accent"],
                      font=ctk.CTkFont(family=FONTS["mono"], size=11, weight="bold"),
                      command=self._confirm).pack(side="left")

    def _confirm(self):
        flag     = self._flag_var.get()
        run_when = self._when_var.get() == "True"
        inner_d  = next(d for d in OP_DEFS if d["label"] == self._inner_var.get())
        op = ConditionalOperation(inner_d["cls"](), flag=flag, run_when=run_when)
        self._on_add(op)
        self.destroy()


class OperationCard(ctk.CTkFrame):
    def __init__(self, parent, op_def, on_add, on_saved=None, get_workflow_ops=None):
        self._get_workflow_ops = get_workflow_ops
        color = cat_color(op_def["category"])
        super().__init__(parent,
                         fg_color=COLORS["panel"],
                         corner_radius=8,
                         border_color=_dim(color, 0.5),
                         border_width=1)
        self.grid_columnconfigure(0, weight=1)

        top = ctk.CTkFrame(self, fg_color="transparent")
        top.grid(row=0, column=0, padx=6, pady=(6, 6), sticky="ew")
        top.grid_columnconfigure(1, weight=1)

        ctk.CTkFrame(top, width=4, height=4, corner_radius=2,
                     fg_color=color).grid(row=0, column=0, padx=(0, 5), sticky="ns")

        lbl = ctk.CTkLabel(top, text=op_def["label"],
                           font=ctk.CTkFont(family=FONTS["mono"], size=11,
                                            weight="bold"),
                           text_color=COLORS["text"], anchor="w",
                           wraplength=300)
        lbl.grid(row=0, column=1, sticky="ew")

        # "+"-knapp: bruk full kategorifarge som bg og hvit tekst — gir god
        # kontrast i både lyst og mørkt tema (tidligere _dim-variant ble
        # uleselig i light-mode).
        btn = ctk.CTkButton(top, text="+", width=24, height=24, corner_radius=5,
                            fg_color=color,
                            hover_color=_dim(color, 0.85),
                            text_color="#ffffff",
                            font=ctk.CTkFont(size=14, weight="bold"),
                            command=lambda: self._clicked(op_def, on_add, on_saved))
        btn.grid(row=0, column=2, padx=(4, 0))

        # Beskrivelsen vises som balloon-tooltip ved hover
        for widget in (self, top, lbl, btn):
            _ToolTip(widget, op_def["desc"])

    def _clicked(self, op_def, on_add, on_saved=None):
        if op_def.get("special") == "conditional":
            _ConditionalDialog(self, on_add)
        elif op_def.get("custom_dialog") == "DiasParamDialog":
            from gui.dias_dialog import DiasParamDialog
            if self._get_workflow_ops:
                set_upstream_op_ids(
                    [op.operation_id for op in self._get_workflow_ops()])
            # Nytt steg: felt krysset av for «Husk» fylles inn fra innstillingene
            DiasParamDialog(self, {**op_def, "apply_remembered": True},
                            on_confirm=on_add, on_saved=on_saved)
        elif op_def.get("custom_dialog") == "SiardMapperParamDialog":
            from gui.siardmapper_param_dialog import SiardMapperParamDialog
            SiardMapperParamDialog(self, op_def, on_confirm=on_add, on_saved=on_saved)
        elif op_def.get("params"):
            ParamDialog(self, op_def, on_confirm=on_add, on_saved=on_saved)
        else:
            op = op_def["cls"]()
            on_add(op)


class OperationsPanel(ctk.CTkFrame):
    def __init__(self, parent, on_add, on_saved=None, get_workflow_ops=None):
        super().__init__(parent, fg_color=COLORS["surface"], corner_radius=10)
        self._on_add          = on_add
        self._on_saved        = on_saved
        self._get_workflow_ops = get_workflow_ops
        self.grid_columnconfigure(0, weight=1)
        self._build()

    def _build(self):
        hdr = ctk.CTkFrame(self, fg_color="transparent")
        hdr.grid(row=0, column=0, sticky="ew", padx=12, pady=(10,6))
        ctk.CTkLabel(hdr, text="TILGJENGELIGE OPERASJONER",
                     font=ctk.CTkFont(family=FONTS["mono"], size=10, weight="bold"),
                     text_color=COLORS["muted"]).pack(side="left")

        # Filtrer operasjoner basert på min_operation_status fra config.json.
        # 0 = vis alle, 1 = vis beta + ok, 2 = vis kun ok/releaset (standard).
        # NB: bruk eksplisitt None-sjekk — «get_config(...) or 2» ville tolket
        # nivå 0 som falsy og falt tilbake til 2 (slik at «vis alle» ikke virket).
        _mn = get_config("min_operation_status")
        try:
            min_status = int(_mn) if _mn is not None else 2
        except (TypeError, ValueError):
            min_status = 2
        visible = [d for d in OP_DEFS if d.get("status", 2) >= min_status]

        # Bygg kun kategorier som har minst én synlig operasjon, i fast
        # rekkefølge (CATEGORY_ORDER); ukjente kategorier legges bakerst
        categories = sorted(dict.fromkeys(d["category"] for d in visible),
                            key=lambda c: (CATEGORY_ORDER.index(c)
                                           if c in CATEGORY_ORDER else len(CATEGORY_ORDER)))
        self._tabs = ctk.CTkTabview(
            self, height=90,
            fg_color=COLORS["panel"],
            segmented_button_fg_color=COLORS["tab_bar_bg"],
            segmented_button_unselected_color=COLORS["tab_unselected_bg"],
            segmented_button_unselected_hover_color=COLORS["tab_unselected_hover"],
            segmented_button_selected_color=COLORS["tab_selected_bg"],
            segmented_button_selected_hover_color=COLORS["tab_selected_hover"],
            text_color=COLORS["tab_text"],
            text_color_disabled=COLORS["muted"],
        )
        # Fanetekst ("Pipeline", "Integritet" …) skal skalere med +/-.
        # CTkTabview tar ikke `font`, så vi setter en registrert CTkFont direkte
        # på den interne segmentknappen (auto-registreres i FontRegistry og
        # følger dermed fontjusteringen som resten av GUI-et).
        try:
            self._tabs._segmented_button.configure(
                font=ctk.CTkFont(family=FONTS["mono"], size=12))
        except Exception:
            pass
        self._tabs.grid(row=1, column=0, sticky="ew", padx=10, pady=(0,10))

        for cat in categories:
            tab = self._tabs.add(cat)
            tab.grid_columnconfigure((0, 1, 2), weight=1)
            ops = [d for d in visible if d["category"] == cat]
            for i, op_def in enumerate(ops):
                OperationCard(tab, op_def,
                              on_add=self._on_add,
                              on_saved=self._on_saved,
                              get_workflow_ops=self._get_workflow_ops).grid(
                    row=i // 3, column=i % 3, padx=4, pady=4, sticky="ew")
