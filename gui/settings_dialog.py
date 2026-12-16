"""
gui/settings_dialog.py — Global innstillinger-dialog for SIARD Workflow Manager

Viser og redigerer config.json i program-mappen.
"""
from __future__ import annotations
import sys
from pathlib import Path
from tkinter import filedialog
import customtkinter as ctk

sys.path.insert(0, str(Path(__file__).parent.parent))
from gui.styles import COLORS, FONTS
from gui import dialog_fit


class SettingsDialog(ctk.CTkToplevel):
    """
    Modal dialog for globale innstillinger:
      - Temp-mappe
      - Antivirus-program (sti til exe)
      - Max parallelle LO-instanser
      - Batch-størrelse
      - LO-timeout
    """

    def __init__(self, parent, on_save=None):
        super().__init__(parent)
        self.title("Globale innstillinger")
        self.configure(fg_color=COLORS["surface"])
        self.grab_set()
        self.resizable(True, True)
        self._on_save = on_save
        self._vars: dict[str, ctk.Variable] = {}
        self._build()
        # Klemt til skjermen (logiske piksler — se gui/dialog_fit.py); innholdet
        # ruller, tittel og knapper står fast.
        dialog_fit.clamp(self, 780, 650, parent, min_w=780, min_h=540)

    def _build(self):
        from settings import load_config, _CONFIG_FILE
        cfg = load_config()

        self.grid_columnconfigure(0, weight=1)
        self.grid_rowconfigure(1, weight=1)

        # Tittel
        hdr = ctk.CTkFrame(self, fg_color=COLORS["bg"], corner_radius=0)
        hdr.grid(row=0, column=0, sticky="ew")
        hdr.grid_columnconfigure(0, weight=1)
        ctk.CTkLabel(hdr, text="Globale innstillinger",
                     font=ctk.CTkFont(family=FONTS["mono"], size=13, weight="bold"),
                     text_color=COLORS["accent"]).grid(
                         row=0, column=0, padx=20, pady=12, sticky="w")
        ctk.CTkLabel(hdr, text=f"Lagres i: {_CONFIG_FILE}",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=1, column=0, padx=20, pady=(0, 10), sticky="w")
        ctk.CTkButton(hdr, text="Programvare og avhengigheter …",
                      fg_color=COLORS["btn"], hover_color=COLORS["btn_hover"],
                      text_color=COLORS["btn_text"], border_color=COLORS["btn_border"],
                      border_width=1, font=ctk.CTkFont(family=FONTS["mono"], size=11),
                      command=self._open_dependencies,
                      ).grid(row=0, column=1, rowspan=2, padx=20, sticky="e")

        # Innhold
        frm = ctk.CTkScrollableFrame(self, fg_color=COLORS["panel"],
                                      corner_radius=8,
                                      scrollbar_button_color=COLORS["border"])
        frm.grid(row=1, column=0, padx=16, pady=(8, 8), sticky="nsew")
        frm.grid_columnconfigure(1, weight=1)

        def _seksjon(tekst: str, row: int):
            ctk.CTkLabel(frm, text=tekst,
                         font=ctk.CTkFont(family=FONTS["mono"], size=12,
                                          weight="bold"),
                         text_color=COLORS["accent"]).grid(
                             row=row, column=0, columnspan=2,
                             padx=12, pady=(14, 4), sticky="w")

        def _rad(label: str, key: str, typ: str, row: int,
                 default="", browse_dir=False, browse_file=False):
            ctk.CTkLabel(frm, text=label,
                         font=ctk.CTkFont(family=FONTS["mono"], size=11),
                         text_color=COLORS["text"],
                         anchor="w").grid(row=row, column=0,
                                          padx=(12, 8), pady=6, sticky="w")
            if typ == "bool":
                var = ctk.BooleanVar(value=bool(cfg.get(key, default)))
                ctk.CTkSwitch(frm, text="", variable=var,
                              onvalue=True, offvalue=False,
                              button_color=COLORS["accent"]).grid(
                                  row=row, column=1, padx=12, pady=6, sticky="e")
            else:
                var = ctk.StringVar(value=str(cfg.get(key, default)))
                if browse_dir or browse_file:
                    cell = ctk.CTkFrame(frm, fg_color="transparent")
                    cell.grid(row=row, column=1, padx=12, pady=6, sticky="ew")
                    cell.grid_columnconfigure(0, weight=1)
                    ctk.CTkEntry(cell, textvariable=var, width=340,
                                 fg_color=COLORS["bg"],
                                 font=ctk.CTkFont(family=FONTS["mono"], size=12)
                                 ).grid(row=0, column=0, sticky="ew")

                    def _browse(v=var, d=browse_dir):
                        if d:
                            p = filedialog.askdirectory(title="Velg mappe",
                                                        initialdir=v.get() or ".")
                        else:
                            p = filedialog.askopenfilename(
                                title="Velg program",
                                filetypes=[("Exe", "*.exe"), ("Alle", "*.*")])
                        if p:
                            v.set(p)

                    ctk.CTkButton(cell, text="Bla…", width=52,
                                  fg_color=COLORS["btn"], hover_color=COLORS["btn_hover"], text_color=COLORS["btn_text"], border_color=COLORS["btn_border"], border_width=1,
                                  font=ctk.CTkFont(family=FONTS["mono"], size=12),
                                  command=_browse).grid(
                                      row=0, column=1, padx=(4, 0))
                else:
                    ctk.CTkEntry(frm, textvariable=var, width=160,
                                 fg_color=COLORS["bg"],
                                 font=ctk.CTkFont(
                                     family=FONTS["mono"], size=11)).grid(
                                         row=row, column=1, padx=12,
                                         pady=6, sticky="e")
            self._vars[key] = var

        r = 0
        _seksjon("Temp-mappe", r);         r += 1
        _rad("Temp-mappe", "global_temp_dir", "str", r,
             default="", browse_dir=True);  r += 1
        ctk.CTkLabel(frm,
                     text="Tom = auto-velg raskeste disk ved filvalg",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        _seksjon("Logg-mappe", r);         r += 1
        _rad("Logg-mappe", "log_dir", "str", r,
             default="", browse_dir=True);  r += 1
        ctk.CTkLabel(frm,
                     text="Kjørelogg, konverterings-CSV, feillogg, Siegfried-logg og PREMIS.\n"
                          "Tom = samme mappe som SIARD-fila",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"], justify="left").grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        r = self._build_notify_section(frm, cfg, _seksjon, _rad, r)

        _seksjon("SIARDMapper", r);        r += 1
        _rad("JSON-mal-mappe", "json_template_dir", "str", r,
             default="", browse_dir=True);  r += 1
        ctk.CTkLabel(frm,
                     text="Mappe med JSON-mal-filer for metadata-berikelse",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        _seksjon("Antivirus", r);          r += 1
        _rad("Sti til AV-program", "av_executable", "str", r,
             default="", browse_file=True); r += 1
        ctk.CTkLabel(frm,
                     text="Eks: C:\\Program Files\\ClamAV\\clamscan.exe  (tom = autodetekter)",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1
        _rad("Returkode ved funn",    "av_infected_rc", "int", r, default=1);  r += 1
        _rad("Tidsavbrudd skan (s)",  "av_timeout",     "int", r, default=300);r += 1
        # av_args som kommaseparert tekst
        ctk.CTkLabel(frm, text="AV-argumenter",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["text"],
                     anchor="w").grid(row=r, column=0,
                                      padx=(12, 8), pady=6, sticky="w")
        raw_args = cfg.get("av_args", [])
        if isinstance(raw_args, list):
            init_args = " ".join(raw_args)
        else:
            init_args = str(raw_args)
        args_var = ctk.StringVar(value=init_args)
        self._vars["av_args"] = args_var
        ctk.CTkEntry(frm, textvariable=args_var, width=420,
                     fg_color=COLORS["bg"],
                     font=ctk.CTkFont(family=FONTS["mono"], size=12)).grid(
                         row=r, column=1, padx=12, pady=6, sticky="ew"); r += 1
        ctk.CTkLabel(frm,
                     text="Tom = auto. Eks: --recursive --infected {scan_path}",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        _seksjon("LibreOffice", r); r += 1
        ctk.CTkLabel(frm, text="LibreOffice-sti (soffice)",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["text"],
                     anchor="w").grid(row=r, column=0,
                                      padx=(12, 8), pady=6, sticky="w")
        lo_var = ctk.StringVar(value=str(cfg.get("lo_executable", "")))
        self._vars["lo_executable"] = lo_var
        lo_cell = ctk.CTkFrame(frm, fg_color="transparent")
        lo_cell.grid(row=r, column=1, padx=12, pady=6, sticky="ew")
        lo_cell.grid_columnconfigure(0, weight=1)
        ctk.CTkEntry(lo_cell, textvariable=lo_var, width=260,
                     fg_color=COLORS["bg"],
                     font=ctk.CTkFont(family=FONTS["mono"], size=12)
                     ).grid(row=0, column=0, sticky="ew")

        def _browse_lo(v=lo_var):
            from siard_workflow.core.libreoffice import verify_libreoffice_path
            import tkinter.messagebox as _mb
            p = filedialog.askdirectory(
                title="Velg LibreOffice-mappe (installasjonsrot eller program-mappe)",
                initialdir=v.get() or ".")
            if not p:
                return
            verified = verify_libreoffice_path(p)
            if verified:
                v.set(verified)
            else:
                _mb.showwarning(
                    "Ugyldig mappe",
                    "Fant ingen soffice-binær i den valgte mappen.\n\n"
                    "Velg installasjonsmappen for LibreOffice — typisk\n"
                    r"C:\Program Files\LibreOffice (eller undermappen \program).",
                    parent=self)

        def _detect_lo(v=lo_var):
            from siard_workflow.core.libreoffice import find_libreoffice
            import tkinter.messagebox as _mb
            found = find_libreoffice("")
            if found:
                v.set(found)
                _mb.showinfo("LibreOffice funnet",
                             f"Fant LibreOffice:\n{found}", parent=self)
            else:
                _mb.showwarning(
                    "Ikke funnet",
                    "Fant ikke LibreOffice automatisk. Velg mappen manuelt med «Bla…».",
                    parent=self)

        ctk.CTkButton(lo_cell, text="Bla…", width=52,
                      fg_color=COLORS["btn"], hover_color=COLORS["btn_hover"], text_color=COLORS["btn_text"], border_color=COLORS["btn_border"], border_width=1,
                      font=ctk.CTkFont(family=FONTS["mono"], size=12),
                      command=_browse_lo).grid(row=0, column=1, padx=(4, 0))
        ctk.CTkButton(lo_cell, text="Detekter", width=72,
                      fg_color=COLORS["btn"], hover_color=COLORS["btn_hover"], text_color=COLORS["btn_text"], border_color=COLORS["btn_border"], border_width=1,
                      font=ctk.CTkFont(family=FONTS["mono"], size=12),
                      command=_detect_lo).grid(row=0, column=2, padx=(4, 0))
        r += 1
        ctk.CTkLabel(frm,
                     text="Tom = autodetekteres ved oppstart. Pek til installasjonsmappen eller soffice direkte.",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        _seksjon("Parallellisering (LibreOffice — gjelder alle operasjoner)", r); r += 1

        # max_workers med Auto-knapp
        ctk.CTkLabel(frm, text="Parallelle LO-instanser",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["text"],
                     anchor="w").grid(row=r, column=0, padx=(12, 8), pady=6, sticky="w")
        mw_var  = ctk.StringVar(value=str(cfg.get("max_workers", 4)))
        lbs_var = ctk.StringVar(value=str(cfg.get("lo_batch_size", 50)))
        self._vars["max_workers"]  = mw_var
        self._vars["lo_batch_size"] = lbs_var
        mw_cell = ctk.CTkFrame(frm, fg_color="transparent")
        mw_cell.grid(row=r, column=1, padx=12, pady=6, sticky="e")
        ctk.CTkEntry(mw_cell, textvariable=mw_var, width=80,
                     fg_color=COLORS["bg"],
                     font=ctk.CTkFont(family=FONTS["mono"], size=11)
                     ).pack(side="left", padx=(0, 4))

        def _auto_hw():
            try:
                from siard_workflow.operations.blob_convert_operation import suggest_lo_defaults
                hw = suggest_lo_defaults()
                mw_var.set(str(hw["max_workers"]))
                lbs_var.set(str(hw["lo_batch_size"]))
                from tkinter import messagebox
                messagebox.showinfo(
                    "Maskinvare-forslag",
                    f"Prosessor: {hw['_cpus']} kjerner\n"
                    f"RAM: {hw['_ram_gb']} GB\n\n"
                    f"Tråder foreslått: {hw['max_workers']}\n"
                    f"Batch-størrelse foreslått: {hw['lo_batch_size']}",
                    parent=self)
            except Exception as exc:
                from tkinter import messagebox
                messagebox.showerror("Feil", str(exc), parent=self)

        ctk.CTkButton(mw_cell, text="Auto", width=52,
                      fg_color=COLORS["accent"], hover_color=COLORS["accent_dim"], text_color=COLORS["on_accent"],
                      font=ctk.CTkFont(family=FONTS["mono"], size=10),
                      command=_auto_hw).pack(side="left")
        r += 1

        ctk.CTkLabel(frm, text="Filer per batch",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["text"],
                     anchor="w").grid(row=r, column=0, padx=(12, 8), pady=6, sticky="w")
        ctk.CTkEntry(frm, textvariable=lbs_var, width=160,
                     fg_color=COLORS["bg"],
                     font=ctk.CTkFont(family=FONTS["mono"], size=11)
                     ).grid(row=r, column=1, padx=12, pady=6, sticky="e")
        r += 1

        # LibreOffice avbrytes bare når den står stille (ingen CPU-bruk, ingen
        # ny PDF) så lenge — ikke fordi et stort dokument tar tid.
        _rad("Maks ventetid uten aktivitet (s)", "lo_timeout", "int", r, default=300); r += 1
        _rad("Maks tid per fil i arbeid (min, 0 = ingen)",
             "lo_max_active_min", "int", r, default=0); r += 1
        _rad("Store filer til slutt, fra (MB, 0 = av)",
             "lo_large_file_mb", "int", r, default=20); r += 1
        _rad("Ikke hent lenket innhold (nett/filserver)",
             "lo_block_external", "bool", r, default=True); r += 1

        # ── Inline-ekstraksjon: DOM→streaming-terskel (minne) ──────────────────
        ctk.CTkLabel(frm, text="Inline DOM→streaming-terskel (MB)",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["text"],
                     anchor="w").grid(row=r, column=0, padx=(12, 8), pady=6, sticky="w")
        _thr_cfg = cfg.get("siard_stream_inline_threshold_mb")
        if _thr_cfg:
            _thr_default = str(_thr_cfg)
        else:
            try:
                from siard_workflow.core import sysmem
                _thr_default = str(sysmem.auto_stream_inline_threshold_mb())
            except Exception:
                _thr_default = "50"
        thr_var = ctk.StringVar(value=_thr_default)
        self._vars["siard_stream_inline_threshold_mb"] = thr_var
        thr_cell = ctk.CTkFrame(frm, fg_color="transparent")
        thr_cell.grid(row=r, column=1, padx=12, pady=6, sticky="e")
        ctk.CTkEntry(thr_cell, textvariable=thr_var, width=80,
                     fg_color=COLORS["bg"],
                     font=ctk.CTkFont(family=FONTS["mono"], size=11)
                     ).pack(side="left", padx=(0, 4))

        def _auto_threshold():
            try:
                from siard_workflow.core import sysmem
                mb = sysmem.auto_stream_inline_threshold_mb()
                thr_var.set(str(mb))
                total = sysmem.total_memory_bytes()
                avail = sysmem.available_memory_bytes()
                from tkinter import messagebox
                messagebox.showinfo(
                    "Minne-forslag",
                    f"Installert RAM: "
                    f"{round(total / 1024**3, 1) if total else '?'} GB\n"
                    f"Ledig RAM: "
                    f"{round(avail / 1024**3, 1) if avail else '?'} GB\n\n"
                    f"Anbefalt terskel: {mb} MB\n\n"
                    f"Filer under denne størrelsen behandles med DOM (raskt), "
                    f"større filer streames rad-for-rad (konstant minne).",
                    parent=self)
            except Exception as exc:
                from tkinter import messagebox
                messagebox.showerror("Feil", str(exc), parent=self)

        ctk.CTkButton(thr_cell, text="Auto", width=52,
                      fg_color=COLORS["accent"], hover_color=COLORS["accent_dim"],
                      text_color=COLORS["on_accent"],
                      font=ctk.CTkFont(family=FONTS["mono"], size=10),
                      command=_auto_threshold).pack(side="left")
        r += 1
        ctk.CTkLabel(frm,
                     text="Filer over terskelen leses rad-for-rad (streaming) for å "
                          "unngå MemoryError; mindre filer bruker DOM (raskere). "
                          "Auto = ~1 % av installert RAM.",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"],
                     wraplength=560, justify="left").grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        # lo_convertible som kommaseparert tekstfelt
        ctk.CTkLabel(frm, text="Formater til PDF/A",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["text"],
                     anchor="w").grid(row=r, column=0,
                                      padx=(12, 8), pady=6, sticky="w")
        raw_list = cfg.get("lo_convertible", [])
        init_val = ", ".join(raw_list) if isinstance(raw_list, list) else str(raw_list)
        conv_var = ctk.StringVar(value=init_val)
        self._vars["lo_convertible"] = conv_var
        ctk.CTkEntry(frm, textvariable=conv_var, width=420,
                     fg_color=COLORS["bg"],
                     font=ctk.CTkFont(family=FONTS["mono"], size=12)).grid(
                         row=r, column=1, padx=12, pady=6, sticky="ew"); r += 1
        ctk.CTkLabel(frm,
                     text="Kommaseparert, f.eks: doc, docx, rtf, odt, txt",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        # rename_only som kommaseparert tekstfelt
        ctk.CTkLabel(frm, text="Formater beholdt uendret",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["text"],
                     anchor="w").grid(row=r, column=0,
                                      padx=(12, 8), pady=6, sticky="w")
        raw_rename = cfg.get("rename_only", [])
        init_rename = ", ".join(raw_rename) if isinstance(raw_rename, list) \
                      else str(raw_rename)
        rename_var = ctk.StringVar(value=init_rename)
        self._vars["rename_only"] = rename_var
        ctk.CTkEntry(frm, textvariable=rename_var, width=420,
                     fg_color=COLORS["bg"],
                     font=ctk.CTkFont(family=FONTS["mono"], size=12)).grid(
                         row=r, column=1, padx=12, pady=6, sticky="ew"); r += 1
        ctk.CTkLabel(frm,
                     text="Kommaseparert, f.eks: jpg, png, xlsx, pptx, mp3",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        # lo_upgrade som nøkkel=verdi-streng
        ctk.CTkLabel(frm, text="Formatoppgradering (gammel=ny)",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["text"],
                     anchor="w").grid(row=r, column=0,
                                      padx=(12, 8), pady=6, sticky="w")
        raw_upg = cfg.get("lo_upgrade", {})
        init_upg = ", ".join(f"{k}={v}" for k, v in raw_upg.items()) \
                   if isinstance(raw_upg, dict) else str(raw_upg)
        upg_var = ctk.StringVar(value=init_upg)
        self._vars["lo_upgrade"] = upg_var
        ctk.CTkEntry(frm, textvariable=upg_var, width=420,
                     fg_color=COLORS["bg"],
                     font=ctk.CTkFont(family=FONTS["mono"], size=12)).grid(
                         row=r, column=1, padx=12, pady=6, sticky="ew"); r += 1
        ctk.CTkLabel(frm,
                     text="Kommaseparert, f.eks: xls=xlsx, ppt=pptx, doc=docx",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        _seksjon("SIARD-format", r);          r += 1
        ctk.CTkLabel(frm, text="SIARD eksportversjon",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["text"],
                     anchor="w").grid(row=r, column=0,
                                      padx=(12, 8), pady=6, sticky="w")
        siard_ver_var = ctk.StringVar(
            value=str(cfg.get("siard_output_version", "2.1")))
        self._vars["siard_output_version"] = siard_ver_var
        ctk.CTkOptionMenu(
            frm,
            variable=siard_ver_var,
            values=["2.1", "2.2"],
            fg_color=COLORS["bg"],
            button_color=COLORS["accent"],
            button_hover_color=COLORS["accent_dim"],
            text_color=COLORS["text"],
            dropdown_fg_color=COLORS["panel"],
            dropdown_text_color=COLORS["text"],
            font=ctk.CTkFont(family=FONTS["mono"], size=11),
            width=120,
        ).grid(row=r, column=1, padx=12, pady=6, sticky="e"); r += 1
        ctk.CTkLabel(frm,
                     text="Versjon for eksportert SIARD-arkiv etter blob-konvertering",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        _seksjon("BLOB-filendelser", r); r += 1
        _rad("Standardiser .bin som filetternavn",
             "standardize_bin_ext", "bool", r, default=True); r += 1
        ctk.CTkLabel(frm,
                     text="Konverterte og omdøpte LOB-filer lagres med .bin-endelse (anbefalt for KDRS Søk & Vis)",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1
        _rad("Standardiser LOB-filnavn til recordN",
             "dbptk_lob_names", "bool", r, default=True); r += 1
        ctk.CTkLabel(frm,
                     text="Nye og omdøpte LOB-filer navngis recordN.bin/.txt — krav i DBPTK-validatoren (P_4.2-3)",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        # ── SIARD-pakking (ZIP-kompresjon) ──────────────────────────────────
        _seksjon("SIARD-pakking", r); r += 1
        _rad("ZIP-kompresjonsnivå (0-9)",
             "siard_compress_level", "str", r, default="6"); r += 1
        ctk.CTkLabel(frm,
                     text=("0 = ingen (rask, størst SIARD)   "
                           "6 = balansert (default)   "
                           "9 = maks (treg, minst SIARD)"),
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1
        _rad("Hopp over rekomprimering av allerede komprimerte filer",
             "siard_compress_smart_skip", "bool", r, default=True); r += 1
        ctk.CTkLabel(frm,
                     text="jpg, png, zip-baserte OOXML/ODF, mp3/mp4 osv. — sparer CPU-tid ved å ikke pakke om allerede komprimerte filer",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        # ── Filidentifisering ───────────────────────────────────────────────
        _seksjon("Filidentifisering", r); r += 1
        _rad("Bruk Siegfried/PRONOM (Avskrudd = python-magic-bytes)",
             "use_siegfried", "bool", r, default=False); r += 1
        _rad("Sti til Siegfried (sf.exe)", "sf_executable", "str", r,
             default="", browse_file=True); r += 1

        # Status-linje + installer-knapp
        self._sf_status_lbl = ctk.CTkLabel(
            frm, text=self._siegfried_status_text(),
            font=ctk.CTkFont(family=FONTS["mono"], size=11),
            text_color=COLORS["muted"], anchor="w")
        self._sf_status_lbl.grid(row=r, column=0, columnspan=2,
                                  padx=14, pady=(0, 4), sticky="w"); r += 1

        ctk.CTkButton(
            frm, text="Installer / Oppdater Siegfried",
            fg_color=COLORS["btn"], hover_color=COLORS["btn_hover"], text_color=COLORS["btn_text"], border_color=COLORS["btn_border"], border_width=1,
            font=ctk.CTkFont(family=FONTS["mono"], size=11),
            command=self._install_siegfried,
        ).grid(row=r, column=1, padx=12, pady=(0, 4), sticky="e"); r += 1
        ctk.CTkLabel(frm,
                     text="PRONOM-filidentifisering. Installeres fra GitHub ved klikk på knappen ovenfor.",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        # ── Ghostscript (PDF/A-normalisering, valgfritt) ─────────────────────
        _seksjon("Ghostscript (PDF/A-normalisering)", r); r += 1
        _rad("Bruk Ghostscript når den finnes", "use_ghostscript", "bool", r,
             default=True); r += 1
        _rad("Sti til Ghostscript (gswin64c.exe, tom = finn selv)", "ghostscript_bin",
             "str", r, default="", browse_file=True); r += 1
        self._gs_status_lbl = ctk.CTkLabel(
            frm, text=self._ghostscript_status_text(),
            font=ctk.CTkFont(family=FONTS["mono"], size=11),
            text_color=COLORS["muted"], anchor="w")
        self._gs_status_lbl.grid(row=r, column=0, columnspan=2,
                                 padx=14, pady=(0, 4), sticky="w"); r += 1
        ctk.CTkButton(
            frm, text="Installer / Oppdater Ghostscript",
            fg_color=COLORS["btn"], hover_color=COLORS["btn_hover"], text_color=COLORS["btn_text"], border_color=COLORS["btn_border"], border_width=1,
            font=ctk.CTkFont(family=FONTS["mono"], size=11),
            command=self._install_ghostscript,
        ).grid(row=r, column=1, padx=12, pady=(0, 4), sticky="e"); r += 1
        ctk.CTkLabel(frm,
                     text=("Gjør e-post-PDF-er (også PDF-vedlegg) om til gyldig PDF/A. Valgfritt — "
                           "uten Ghostscript brukes LibreOffice alene. Lastes ned fra Artifex "
                           "(GitHub, ca. 65 MB) og installeres i din brukermappe. AGPL-lisens."),
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"], wraplength=640, justify="left").grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        # ── Ollama (lokal PII-deteksjon for anonymisering) ──────────────────
        _seksjon("Ollama (lokal PII-deteksjon)", r); r += 1
        _rad("Bruk lokal Ollama", "ollama_enabled", "bool", r, default=True); r += 1
        _rad("Vert (host)", "ollama_host", "str", r, default="127.0.0.1"); r += 1
        _rad("Port", "ollama_port", "int", r, default=11434); r += 1
        _rad("Modell (tom = auto)", "ollama_model", "str", r, default=""); r += 1
        _rad("Tidsavbrudd (s)", "ollama_timeout", "int", r, default=30); r += 1

        self._ollama_status_lbl = ctk.CTkLabel(
            frm, text="Status: ikke testet",
            font=ctk.CTkFont(family=FONTS["mono"], size=11),
            text_color=COLORS["muted"], anchor="w")
        self._ollama_status_lbl.grid(row=r, column=0, columnspan=2,
                                     padx=14, pady=(0, 4), sticky="w"); r += 1
        ctk.CTkButton(
            frm, text="Test Ollama-tilkobling",
            fg_color=COLORS["btn"], hover_color=COLORS["btn_hover"], text_color=COLORS["btn_text"], border_color=COLORS["btn_border"], border_width=1,
            font=ctk.CTkFont(family=FONTS["mono"], size=11),
            command=self._test_ollama,
        ).grid(row=r, column=1, padx=12, pady=(0, 4), sticky="e"); r += 1
        ctk.CTkLabel(frm,
                     text="Kjøres lokalt — data sendes ALDRI til sky. Tom modell = auto (foretrekker Gemma).",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        _seksjon("Operasjoner-synlighet (0-2)", r); r += 1
        ctk.CTkLabel(frm, text="Vis operasjoner med status over ",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["text"],
                     anchor="w").grid(row=r, column=0,
                                      padx=(12, 8), pady=6, sticky="w")
        op_status_var = ctk.StringVar(
            value=str(cfg.get("min_operation_status", 2)))
        self._vars["min_operation_status"] = op_status_var
        ctk.CTkOptionMenu(
            frm,
            variable=op_status_var,
            values=["0", "1", "2"],
            fg_color=COLORS["bg"],
            button_color=COLORS["accent"],
            button_hover_color=COLORS["accent_dim"],
            text_color=COLORS["text"],
            dropdown_fg_color=COLORS["panel"],
            dropdown_text_color=COLORS["text"],
            font=ctk.CTkFont(family=FONTS["mono"], size=11),
            width=120,
        ).grid(row=r, column=1, padx=12, pady=6, sticky="e"); r += 1
        ctk.CTkLabel(frm,
                     text="0 = alle (under utvikling og test)  |  1 = beta + ok  |  2 = kun ok/stabil",
                     font=ctk.CTkFont(family=FONTS["mono"], size=11),
                     text_color=COLORS["muted"]).grid(
                         row=r, column=0, columnspan=2,
                         padx=14, pady=(0, 4), sticky="w"); r += 1

        # Knapper
        btns = ctk.CTkFrame(self, fg_color="transparent")
        btns.grid(row=2, column=0, padx=16, pady=(0, 14), sticky="e")
        ctk.CTkButton(btns, text="Avbryt", width=90,
                      fg_color=COLORS["btn"], hover_color=COLORS["btn_hover"], text_color=COLORS["btn_text"], border_color=COLORS["btn_border"], border_width=1,
                      font=ctk.CTkFont(family=FONTS["mono"], size=11),
                      command=self.destroy).pack(side="left", padx=(0, 8))
        ctk.CTkButton(btns, text="Lagre", width=110,
                      fg_color=COLORS["accent"], hover_color=COLORS["accent_dim"], text_color=COLORS["on_accent"],
                      font=ctk.CTkFont(family=FONTS["mono"], size=11,
                                       weight="bold"),
                      command=self._save).pack(side="left")

    def _build_notify_section(self, frm, cfg: dict, _seksjon, _rad, r: int) -> int:
        """Varsling til mobil (ntfy-appen og/eller Teams) — se core/remote_notify."""
        from siard_workflow.core.remote_notify import new_topic
        _muted = dict(font=ctk.CTkFont(family=FONTS["mono"], size=11),
                      text_color=COLORS["muted"])

        def _hint(text: str) -> None:
            nonlocal r
            ctk.CTkLabel(frm, text=text, justify="left", wraplength=700, **_muted).grid(
                row=r, column=0, columnspan=2, padx=14, pady=(0, 4), sticky="w")
            r += 1

        def _entry(label: str, key: str, value: str, width: int = 420, show: str = "") -> None:
            nonlocal r
            ctk.CTkLabel(frm, text=label, font=ctk.CTkFont(family=FONTS["mono"], size=11),
                         text_color=COLORS["text"], anchor="w").grid(
                row=r, column=0, padx=(12, 8), pady=6, sticky="w")
            var = ctk.StringVar(value=value)
            ctk.CTkEntry(frm, textvariable=var, width=width, show=show,
                         fg_color=COLORS["bg"],
                         font=ctk.CTkFont(family=FONTS["mono"], size=12)).grid(
                row=r, column=1, padx=12, pady=6, sticky="ew")
            self._vars[key] = var
            r += 1

        _seksjon("Varsling til mobil", r); r += 1
        _hint("Få beskjed på mobilen om hvordan en jobb går, og svar på spørsmål "
              "(f.eks. DIAS-kontroll) uten å være ved PC-en. Meldingene inneholder "
              "bare tekniske opplysninger: filnavn, steg og spørsmålstekst.")
        _rad("Send varsler til mobil", "notify_enabled", "bool", r, default=False); r += 1
        _rad("ntfy-appen (varsler og svar)", "ntfy_enabled", "bool", r, default=True); r += 1
        _entry("ntfy-emne", "ntfy_topic", str(cfg.get("ntfy_topic") or new_topic()))
        _entry("ntfy-server", "ntfy_server", str(cfg.get("ntfy_server") or "https://ntfy.sh"))
        _entry("Tilgangsnøkkel (valgfri)", "ntfy_token", str(cfg.get("ntfy_token") or ""),
               show="•")
        _entry("Teams-lenke (Workflows)", "teams_webhook_url",
               str(cfg.get("teams_webhook_url") or ""))
        _rad("Skjul filnavn i meldingene", "notify_hide_filenames", "bool", r,
             default=False); r += 1
        _rad("Varsle for hvert ferdige steg", "notify_each_step", "bool", r,
             default=False); r += 1
        _rad("Livstegn hver halvtime", "notify_heartbeat", "bool", r, default=True); r += 1
        ctk.CTkButton(frm, text="Koble til mobil og test …",
                      fg_color=COLORS["accent"], hover_color=COLORS["accent_dim"],
                      text_color=COLORS["on_accent"],
                      font=ctk.CTkFont(family=FONTS["mono"], size=11, weight="bold"),
                      command=self._open_remote_setup).grid(
            row=r, column=0, columnspan=2, padx=12, pady=(6, 4), sticky="w")
        r += 1
        _hint("Emnet virker som et passord: alle som kjenner det, kan lese "
              "meldingene og svare. Del det ikke.")
        return r

    def _open_remote_setup(self) -> None:
        from gui.remote_setup_dialog import RemoteSetupDialog
        RemoteSetupDialog(self, self._vars)

    def _save(self):
        cfg: dict = {}
        int_keys  = {"max_workers", "lo_batch_size", "lo_timeout",
                     "lo_max_active_min", "lo_large_file_mb",
                     "av_infected_rc", "av_timeout", "min_operation_status",
                     "siard_compress_level", "ollama_port", "ollama_timeout",
                     "siard_stream_inline_threshold_mb"}
        list_keys = {"lo_convertible", "rename_only"}
        args_keys = {"av_args"}
        dict_keys = {"lo_upgrade"}  # kommaseparert nøkkel=verdi → dict
        for key, var in self._vars.items():
            val = var.get()
            if key in int_keys:
                try:    val = int(val)
                except ValueError: val = 0
            elif key in list_keys:
                val = [e.strip().lower() for e in val.split(",") if e.strip()]
            elif key in args_keys:
                val = [e.strip() for e in val.split() if e.strip()]
            elif key in dict_keys:
                # "xls=xlsx, ppt=pptx" → {"xls": "xlsx", "ppt": "pptx"}
                result = {}
                for pair in val.split(","):
                    pair = pair.strip()
                    if "=" in pair:
                        k, _, v = pair.partition("=")
                        k, v = k.strip().lower(), v.strip().lower()
                        if k and v:
                            result[k] = v
                val = result
            cfg[key] = val

        # LibreOffice-sti: verifiser at den faktisk peker på soffice.
        # Normaliser (mappe → soffice-binær). Tom = autodetekteres ved oppstart.
        lo_path = (cfg.get("lo_executable") or "").strip()
        if lo_path:
            from siard_workflow.core.libreoffice import verify_libreoffice_path
            verified = verify_libreoffice_path(lo_path)
            if verified:
                cfg["lo_executable"] = verified
            else:
                import tkinter.messagebox as _mb
                if not _mb.askyesno(
                        "Ugyldig LibreOffice-sti",
                        "Stien til LibreOffice peker ikke på en gyldig soffice-binær.\n\n"
                        "Lagre likevel? (tom sti ville la programmet autodetektere "
                        "ved neste oppstart)",
                        parent=self):
                    return

        # Siegfried slått på men ikke installert → spør om installasjon
        if cfg.get("use_siegfried"):
            from siard_workflow.core.identifiers import installer as _sf_inst
            sf_path = (cfg.get("sf_executable") or "").strip()
            if not sf_path or not Path(sf_path).exists():
                import tkinter.messagebox as _mb
                yes = _mb.askyesno(
                    "Installer Siegfried?",
                    "Siegfried/PRONOM er aktivert, men sf-binæren mangler.\n\n"
                    "Vil du laste den ned nå? (~30 MB)",
                    parent=self,
                )
                if yes:
                    try:
                        from siard_workflow.core import components as _C
                        sf = _C.install("siegfried")   # medfølgende fil, ellers nedlasting
                        cfg["sf_executable"] = str(sf)
                    except Exception as exc:
                        _mb.showerror(
                            "Installasjon feilet",
                            f"Kunne ikke installere Siegfried:\n{exc}\n\n"
                            "Sjekk internett-tilkobling, eller skriv inn sti manuelt.",
                            parent=self)
                        return
                else:
                    # Avbryt — slå av igjen så vi ikke får dead-state
                    cfg["use_siegfried"] = False

        if self._on_save:
            self._on_save(cfg)
        # Reset cached identifier slik at neste deteksjon bruker valgt backend
        try:
            from siard_workflow.core.file_identifier import reset_identifier
            reset_identifier()
        except Exception:
            pass
        self.destroy()

    # ── Ollama-test ──────────────────────────────────────────────────────────

    def _test_ollama(self):
        """Test tilkobling til lokal Ollama med gjeldende felt-verdier."""
        host = (self._vars.get("ollama_host").get()
                if "ollama_host" in self._vars else "127.0.0.1") or "127.0.0.1"
        try:
            port = int(self._vars.get("ollama_port").get())
        except Exception:
            port = 11434
        model = (self._vars.get("ollama_model").get()
                 if "ollama_model" in self._vars else "") or ""
        try:
            timeout = int(self._vars.get("ollama_timeout").get())
        except Exception:
            timeout = 30
        try:
            from siard_workflow.core.anonymize.ollama_client import OllamaClient
            client = OllamaClient(host=host, port=port, model=model, timeout=timeout)
            if not client.is_alive():
                self._ollama_status_lbl.configure(
                    text=f"Status: ingen kontakt med {host}:{port} "
                         f"(anonymisering bruker da regex/heuristikk)",
                    text_color=COLORS["muted"])
                return
            models = client.list_models()
            chosen = client.pick_model() or "?"
            self._ollama_status_lbl.configure(
                text=f"Status: tilkoblet — {len(models)} modell(er), bruker «{chosen}»",
                text_color=COLORS["accent"])
        except Exception as exc:
            self._ollama_status_lbl.configure(
                text=f"Status: feil ved test ({exc})", text_color=COLORS["muted"])

    # ── Programvare-oversikt ─────────────────────────────────────────────────

    def _open_dependencies(self):
        """Status for alle Python-pakker og eksterne programmer (dependencies.py)."""
        import dependencies as _deps
        from gui.dependencies_dialog import DependenciesDialog
        dlg = DependenciesDialog(self, _deps.check_all(include_tools=False), mode="overview",
                                 app=self.master, autocheck=True)
        self.wait_window(dlg)
        try:
            self.grab_set()                  # tilbake til innstillingsvinduet
        except Exception:
            pass
        # Installasjoner i oversikten kan ha endret status her
        for attr, fn in (("_gs_status_lbl", self._ghostscript_status_text),
                         ("_sf_status_lbl", self._siegfried_status_text)):
            try:
                getattr(self, attr).configure(text=fn())
            except Exception:
                pass

    # ── Ghostscript-status + installasjon ────────────────────────────────────

    def _ghostscript_status_text(self) -> str:
        try:
            from siard_workflow.core import ghostscript as _gs
            gs = _gs.find_ghostscript()
        except Exception:
            gs = None
        if not gs:
            return "Status: ikke funnet"
        return f"Status: Ghostscript {_gs.get_version(gs) or '?'} — {gs}"

    def _install_ghostscript(self):
        from siard_workflow.core import ghostscript as _gs
        import tkinter.messagebox as _mb
        import threading

        existing = _gs.find_ghostscript()
        if existing and not _mb.askyesno(
                "Ghostscript finnes",
                f"Ghostscript {_gs.get_version(existing) or ''} er allerede funnet:\n"
                f"{existing}\n\nVil du laste ned og installere siste versjon likevel?",
                parent=self):
            return

        prog = ctk.CTkToplevel(self)
        prog.title("Installerer Ghostscript")
        prog.configure(fg_color=COLORS["surface"])
        prog.transient(self)
        prog.grab_set()
        prog.resizable(False, False)
        dialog_fit.clamp(prog, 460, 150, self)
        msg_var = ctk.StringVar(value="Forbereder...")
        ctk.CTkLabel(prog, textvariable=msg_var,
                     font=ctk.CTkFont(family=FONTS["mono"], size=12),
                     wraplength=420, justify="left"
                     ).pack(padx=20, pady=20, anchor="w", fill="x")
        result: dict = {"path": None, "err": None}

        def _worker():
            try:
                from siard_workflow.core import components as _C
                result["path"] = str(_C.install(          # medfølgende fil, ellers nedlasting
                    "ghostscript", lambda m: prog.after(0, lambda: msg_var.set(m))))
            except Exception as exc:
                result["err"] = str(exc)
            prog.after(0, _done)

        def _done():
            prog.grab_release()
            prog.destroy()
            if result["err"]:
                _mb.showerror("Installasjon feilet", result["err"], parent=self)
                return
            self._gs_status_lbl.configure(text=self._ghostscript_status_text())
            if result["path"] and "ghostscript_bin" in self._vars:
                try:
                    self._vars["ghostscript_bin"].set(result["path"])
                except Exception:
                    pass
            _mb.showinfo("Ferdig", "Ghostscript er klar til bruk.", parent=self)

        threading.Thread(target=_worker, daemon=True).start()

    # ── Siegfried-status + installasjon ──────────────────────────────────────

    def _siegfried_status_text(self) -> str:
        from siard_workflow.core.identifiers import installer as _sf_inst
        if not _sf_inst.is_installed():
            return "Status: ikke installert"
        ver = _sf_inst.get_version() or "ukjent versjon"
        return f"Status: {ver}"

    def _install_siegfried(self):
        from siard_workflow.core.identifiers import installer as _sf_inst
        import tkinter.messagebox as _mb
        import threading

        # Progress-vindu (modal)
        prog = ctk.CTkToplevel(self)
        prog.title("Installerer Siegfried")
        prog.configure(fg_color=COLORS["surface"])
        prog.transient(self)
        prog.grab_set()
        prog.resizable(False, False)
        dialog_fit.clamp(prog, 420, 140, self)
        msg_var = ctk.StringVar(value="Forbereder...")
        ctk.CTkLabel(prog, textvariable=msg_var,
                     font=ctk.CTkFont(family=FONTS["mono"], size=12),
                     wraplength=380, justify="left"
                     ).pack(padx=20, pady=20, anchor="w", fill="x")

        result: dict = {"ok": False, "err": None, "path": None}

        def _worker():
            try:
                if _sf_inst.is_installed():
                    # Bare oppdater signaturer
                    _sf_inst.update_signatures(
                        lambda m: prog.after(0, lambda: msg_var.set(m)))
                    result["ok"] = True
                else:
                    from siard_workflow.core import components as _C
                    sf = _C.install(                  # medfølgende fil, ellers nedlasting
                        "siegfried", lambda m: prog.after(0, lambda: msg_var.set(m)))
                    result["ok"] = True
                    result["path"] = str(sf)
            except Exception as exc:
                result["err"] = str(exc)
            prog.after(0, _done)

        def _done():
            prog.grab_release()
            prog.destroy()
            if result["err"]:
                _mb.showerror("Installasjon feilet",
                              result["err"], parent=self)
                return
            # Oppdater status-label og evt. sti-felt
            self._sf_status_lbl.configure(text=self._siegfried_status_text())
            if result["path"] and "sf_executable" in self._vars:
                try:
                    self._vars["sf_executable"].set(result["path"])
                except Exception:
                    pass
            _mb.showinfo("Ferdig",
                         "Siegfried er klar til bruk.", parent=self)

        threading.Thread(target=_worker, daemon=True).start()
