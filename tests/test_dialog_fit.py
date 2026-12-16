"""
Dialoger: innhold og knapper skal aldri havne utenfor vinduet eller skjermen.

Bakgrunn: konfigurasjonsdialogen for «Estimer datospenn (fra–til)» fikk høyde
ut fra antall parametere (300 px), mens den lange beskrivelsen lå utenfor
rulleområdet — knappene forsvant, særlig med stor skrift (Ctrl +). Andre
dialoger regnet høyden i fysiske piksler og sendte den til geometry(), som
ganger med vindusskaleringen — på skalerte skjermer ble vinduet høyere enn
skjermen.

Testen åpner dialogene med vanlig og største skrift, og med 100 % og 150 %
skalering, og kontrollerer at vinduet ligger innenfor skjermens arbeidsområde
og at knappene ligger innenfor vinduet. Bare syntetisk innhold; ingen
skjermbilder.

Kjør:  python -u -X utf8 tests/test_dialog_fit.py
"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

_fail = 0


def _ok(cond: bool, text: str) -> None:
    global _fail
    print(("  OK   " if cond else "  FEIL ") + text)
    if not cond:
        _fail += 1


def _buttons(widget, out=None) -> list:
    """Alle CTkButton under `widget` (også inne i rammer)."""
    import customtkinter as ctk
    out = [] if out is None else out
    for ch in widget.winfo_children():
        if isinstance(ch, ctk.CTkButton):
            out.append(ch)
        elif not isinstance(ch, (ctk.CTkToplevel,)):
            _buttons(ch, out)
    return out


def _rect(w) -> tuple[int, int, int, int]:
    return (w.winfo_rootx(), w.winfo_rooty(),
            w.winfo_rootx() + w.winfo_width(), w.winfo_rooty() + w.winfo_height())


def _inside(inner, outer, slack: int = 2) -> bool:
    return (inner[0] >= outer[0] - slack and inner[1] >= outer[1] - slack
            and inner[2] <= outer[2] + slack and inner[3] <= outer[3] + slack)


def _settle(root, dlg, seconds: float = 0.5) -> None:
    """CTkToplevel skjules og vises igjen de første ~200 ms (tittellinjefarge);
    vent til vinduet er vist og lagt ut."""
    import time
    end = time.monotonic() + 3.0
    while time.monotonic() < end and not dlg.winfo_viewable():
        root.update()
        time.sleep(0.02)
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        root.update()
        time.sleep(0.02)


def _check(root, dlg, what: str, buttons: list | None = None,
           texts: tuple = ()) -> None:
    """Vinduet innenfor arbeidsområdet, og knappene innenfor vinduet."""
    from gui import dialog_fit
    _settle(root, dlg)
    win = _rect(dlg)
    area = dialog_fit.work_area(dlg)
    _ok(_inside(win, area, slack=10),
        f"{what}: vinduet er innenfor skjermen "
        f"({win[2] - win[0]}×{win[3] - win[1]} av {area[2] - area[0]}×{area[3] - area[1]})")
    btns = buttons if buttons is not None else [
        b for b in _buttons(dlg) if (not texts or b.cget("text") in texts)]
    if texts:
        btns = [b for b in btns if b.cget("text") in texts]
        _ok(len(btns) >= len(texts), f"{what}: fant knappene {', '.join(texts)}")
    bad = [b.cget("text") for b in btns
           if not b.winfo_viewable() or not _inside(_rect(b), win)]
    _ok(bool(btns) and not bad,
        f"{what}: {len(btns)} knapp(er) synlige i vinduet"
        + (f" — utenfor: {bad}" if bad else ""))


def _scaled(scale: float):
    import customtkinter as ctk
    ctk.set_widget_scaling(scale)
    ctk.set_window_scaling(scale)


# ── Selve hjelperen ───────────────────────────────────────────────────────────

def test_helper(root) -> None:
    print("test_helper")
    import customtkinter as ctk
    from gui import dialog_fit
    left, top, right, bottom = dialog_fit.work_area(root)
    _ok(right - left > 600 and bottom - top > 400,
        f"arbeidsområdet leses ({right - left}×{bottom - top} fysiske piksler)")
    # Feil i 1.5.5: work_area() satte restype på den DELTE ctypes.windll.user32.
    # customtkinter fikk da hele 64-bit-håndtaket fra samme funksjon, og med et
    # skjermhåndtak over 31 bit krasjet opprettelsen av neste vindu.
    import ctypes
    shared = ctypes.windll.user32.MonitorFromWindow
    _ok(shared.restype is ctypes.c_int and shared.argtypes is None,
        "work_area() endrer ikke den delte Windows-funksjonen customtkinter bruker")
    for scale in (1.0, 1.5):
        _scaled(scale)
        win = ctk.CTkToplevel(root)
        try:
            ws = dialog_fit.window_scaling(win)
            max_w, max_h = dialog_fit.max_size(win)
            _ok(max_w * ws <= (right - left) and max_h * ws <= (bottom - top),
                f"skalering {scale}: største størrelse {max_w}×{max_h} logiske piksler "
                f"er innenfor skjermen")
            w, h = dialog_fit.place(win, 5000, 5000, min_w=9000, min_h=9000)
            root.update()
            _ok((w, h) == (max_w, max_h), "for stort vindu klemmes til skjermen")
            _ok(_inside(_rect(win), (left, top, right, bottom), slack=10),
                "og plasseres innenfor arbeidsområdet")
            # Rullbar ramme: innholdshøyden skal telle, ikke rammens standard 200
            body = ctk.CTkScrollableFrame(win)
            body.pack(fill="both", expand=True)
            lbl = ctk.CTkLabel(body, text="x", height=20)
            lbl.pack()
            low = dialog_fit.content_height(win, body)
            lbl.configure(height=900)
            high = dialog_fit.content_height(win, body)
            _ok(low < 120 and 880 <= high - low <= 900,
                f"innholdshøyde følger innholdet i rullbar ramme ({low} → {high})")
        finally:
            win.destroy()
            root.update()
    _scaled(1.0)


# ── Konfigurasjonsdialogen (ParamDialog) ──────────────────────────────────────

def _fields_ok(dlg, what: str) -> None:
    """Innskrivingsfeltene er ikke klemt sammen og ligger innenfor vinduet."""
    frm = dlg._param_frame
    if frm is None:
        return
    win = _rect(dlg)
    fields = [c for c in frm.winfo_children()
              if c.winfo_manager() == "grid"
              and (int(c.grid_info()["column"]) == 1 or int(c.grid_info()["row"]) % 2 == 1
                   and int(c.grid_info().get("columnspan", 1)) == 2)]
    bad = [c.winfo_class() for c in fields
           if c.winfo_width() < c.winfo_reqwidth() - 2
           or c.winfo_rootx() < win[0] - 2
           or c.winfo_rootx() + c.winfo_width() > win[2] + 2]
    _ok(bool(fields) and not bad,
        f"{what}: {len(fields)} felt i full bredde innenfor vinduet"
        + (f" — klemt/utenfor: {len(bad)}" if bad else ""))


def test_param_dialog(root) -> None:
    print("test_param_dialog")
    import customtkinter as ctk
    from gui.styles import FontRegistry
    from gui.operations_panel import OP_DEFS, ParamDialog
    from gui import dialog_fit

    by_label = {d["label"]: d for d in OP_DEFS}
    span = next(d for d in OP_DEFS if d["label"].startswith("Estimer datospenn"))
    _ok(len(span["desc"]) > 500, f"beskrivelsen er lang ({len(span['desc'])} tegn)")
    plain = [d for d in OP_DEFS
             if d.get("cls") and not d.get("custom_dialog") and not d.get("special")]
    most = max(plain, key=lambda d: len(d.get("params", [])))
    none = next((d for d in plain if not d.get("params")), None)

    for scale in (1.0, 1.5):
        for offset in (0, 8):
            _scaled(scale)
            FontRegistry.set_offset(offset)
            tag = f"skalering {scale}, skrift +{offset}"
            for d in [span, most] + ([none] if none else []):
                dlg = ParamDialog(root, d, on_confirm=lambda op: None)
                try:
                    _check(root, dlg, f"«{d['label']}» ({tag})",
                           texts=("Avbryt", "Legg til"))
                    _fields_ok(dlg, f"«{d['label']}» ({tag})")
                    if d is span:
                        ws = dialog_fit.window_scaling(dlg)
                        body = dlg._body
                        fits = body.winfo_reqheight() <= body._parent_canvas.winfo_height() + 2
                        max_h = dialog_fit.max_size(dlg, root)[1]
                        full = dlg.winfo_height() >= int(max_h * ws) - 4
                        _ok(fits or full,
                            f"«Estimer datospenn» ({tag}): hele teksten vises, eller vinduet "
                            f"er så høyt som skjermen tillater og teksten ruller")
                        _ok(dlg._desc_label.winfo_reqwidth()
                            <= body._parent_canvas.winfo_width() + 2,
                            f"«Estimer datospenn» ({tag}): teksten brytes innenfor bredden")
                finally:
                    dlg.destroy()
                    root.update()
    FontRegistry.set_offset(0)
    _scaled(1.0)

    # Liten skjerm + største skrift: feltene legges under ledeteksten
    orig_max = dialog_fit.max_size
    dialog_fit.max_size = lambda win, parent=None: (700, 520)
    FontRegistry.set_offset(8)
    try:
        for d in (span, most):
            dlg = ParamDialog(root, d, on_confirm=lambda op: None)
            try:
                tag = f"«{d['label']}» (skjerm 700×520, skrift +8)"
                _check(root, dlg, tag, texts=("Avbryt", "Legg til"))
                ws = dialog_fit.window_scaling(dlg)
                _ok(dlg.winfo_width() <= 700 * ws + 2 and dlg.winfo_height() <= 520 * ws + 2,
                    f"{tag}: vinduet holder seg innenfor den lille skjermen "
                    f"({dlg.winfo_width()}×{dlg.winfo_height()} px)")
                _fields_ok(dlg, tag)
                rows = {int(c.grid_info()["row"]) for c in dlg._param_frame.winfo_children()
                        if c.winfo_manager() == "grid"}
                _ok(len(rows) > len(d["params"]),
                    f"{tag}: feltene står under ledetekstene ({len(rows)} rader "
                    f"for {len(d['params'])} parametere)")
            finally:
                dlg.destroy()
                root.update()
    finally:
        dialog_fit.max_size = orig_max
        FontRegistry.set_offset(0)

    # Lite vindu: knappene blir stående, kroppen ruller
    dlg = ParamDialog(root, span, on_confirm=lambda op: None)
    try:
        root.update()
        dlg.geometry("520x260")
        _check(root, dlg, "«Estimer datospenn» krympet til 520×260",
               texts=("Avbryt", "Legg til"))
        body = dlg._body
        _ok(body.winfo_reqheight() > body._parent_canvas.winfo_height(),
            "innholdet er høyere enn vinduet → rullefeltet brukes")
    finally:
        dlg.destroy()
        root.update()


# ── Meldingsdialoger og øvrige dialoger ───────────────────────────────────────

_LONG = " ".join(
    f"Dette er setning {i} i en lang, syntetisk melding som skal fylle dialogen."
    for i in range(1, 80))


def _each(root, make, what: str, texts: tuple = (), combos=None) -> None:
    """Åpner dialogen for hver kombinasjon av skalering og skrift."""
    from gui.styles import FontRegistry
    for scale, offset in (combos or ((1.0, 0), (1.0, 8), (1.5, 0), (1.5, 8))):
        _scaled(scale)
        FontRegistry.set_offset(offset)
        dlg = make()
        try:
            _check(root, dlg, f"{what} (skalering {scale}, skrift +{offset})", texts=texts)
        finally:
            try:
                dlg.grab_release()
            except Exception:
                pass
            dlg.destroy()
            root.update()
    FontRegistry.set_offset(0)
    _scaled(1.0)


def test_message_dialogs(root) -> None:
    print("test_message_dialogs")
    import gui.app as A
    from gui.many_files_dialog import ManyFilesDialog

    _each(root, lambda: A._PipelineSuggestionDialog(
              root, "Kort melding.", heading="Datospenn mangler"),
          "spørsmål, kort tekst", texts=("Ja, legg til automatisk", "Nei, kjør uten", "Avbryt"))
    _each(root, lambda: A._PipelineSuggestionDialog(
              root, _LONG, heading="Datospenn funnet",
              yes_text="Ja, bruk estimatet og skriv det til metadata.xml",
              no_text="Nei, behold perioden som står der nå"),
          "spørsmål, lang tekst og lange knapper",
          texts=("Ja, bruk estimatet og skriv det til metadata.xml",
                 "Nei, behold perioden som står der nå", "Avbryt"))
    _each(root, lambda: A._LibreOfficeWarningDialog(root, "LibreOffice-advarsel", _LONG),
          "LibreOffice-advarsel",
          texts=("Stopp kjøringen", "Åpne nedlastingsside", "Fortsett likevel"))
    _each(root, lambda: ManyFilesDialog(
              root, _LONG, "Svært mange filer", short_names=True, drive="E:",
              commands=["fsutil 8dot3name set E: 1"],
              run_elevated=lambda c: (True, ""), recheck=lambda: False),
          "mange filer (8.3-navn)", texts=("Fortsett", "Fortsett, ikke vis igjen", "Avbryt"))

    # Høyden følger innholdet: kort tekst gir et lavt vindu, lang tekst ruller
    short = A._PipelineSuggestionDialog(root, "Kort melding.")
    long_ = A._PipelineSuggestionDialog(root, _LONG)
    try:
        _settle(root, long_)
        from gui import dialog_fit
        ws = dialog_fit.window_scaling(short)
        _ok(short.winfo_height() < 260 * ws,
            f"kort melding → lavt vindu ({short.winfo_height()} px)")
        _ok(long_.winfo_height() > short.winfo_height() * 2,
            f"lang melding → høyere vindu ({long_.winfo_height()} px)")
    finally:
        for d in (short, long_):
            d.destroy()
        root.update()


def test_other_dialogs(root) -> None:
    print("test_other_dialogs")
    import dependencies as D
    from gui.operations_panel import OP_DEFS
    from gui.siardmapper_param_dialog import SiardMapperParamDialog
    from gui.settings_dialog import SettingsDialog
    from gui.dependencies_dialog import DependenciesDialog
    from gui.schema_selector_dialog import SchemaSelectorDialog
    from gui.anonymize_preview_dialog import AnonymizePreviewDialog
    from gui.empty_schema_name_dialog import EmptySchemaNameDialog

    mapper = next(d for d in OP_DEFS if d.get("custom_dialog") == "SiardMapperParamDialog")

    def _mapper():
        d = SiardMapperParamDialog(root, mapper, on_confirm=lambda op: None)
        d._prompt_template_dir = lambda: None       # ingen spørsmål i testen
        return d
    _each(root, _mapper, "SIARDMapper-innstillinger", texts=("OK", "Avbryt"))

    _each(root, lambda: SettingsDialog(root), "Globale innstillinger",
          texts=("Avbryt", "Lagre"), combos=((1.0, 0), (1.5, 8)))

    def _st(key, level, ok, kind="pakke"):
        return D.DepStatus(key, kind, key, level, ok, in_use=True, detail="x",
                           affects=f"{key}-funksjon", ops=(), blocking_ops=(),
                           action="pip", pip_spec=f"{key}>=1")
    statuses = [_st(f"pakke{i}", D.STANDARD, i % 2 == 0) for i in range(12)]
    _each(root, lambda: DependenciesDialog(root, statuses, mode="overview"),
          "Programvare og avhengigheter", texts=("Lukk", "Sjekk på nytt"),
          combos=((1.0, 0), (1.5, 8)))

    schemas = [{"name": f"skjema{i}", "folder": f"schema{i}", "tables": [{"name": "t1", "rows": 3}],
                "size_bytes": 1000 * i, "file_count": i} for i in range(30)]
    _each(root, lambda: SchemaSelectorDialog(root, schemas, on_confirm=lambda sel: None),
          "Velg schemas", texts=("Velg alle", "Velg ingen", "Avbryt", "OK"),
          combos=((1.0, 0), (1.5, 8)))
    _each(root, lambda: EmptySchemaNameDialog(
              root, [{"index": i, "folder": f"schema{i}"} for i in range(8)],
              existing_names={"dbo"}, on_confirm=lambda fixes: None),
          "Manglende schema-navn", texts=("Avbryt", "OK"),
          combos=((1.0, 0), (1.5, 8)))
    _each(root, lambda: AnonymizePreviewDialog(root, {"columns": [], "lob_columns": []},
                                               on_confirm=lambda ok: None),
          "Forhåndsvisning av anonymisering", texts=("Avbryt", "Anonymiser"),
          combos=((1.0, 0), (1.5, 8)))


def test_remaining_dialogs(root) -> None:
    print("test_remaining_dialogs")
    import customtkinter as ctk
    from gui.update_checker import UpdateDialog
    from gui.remote_setup_dialog import RemoteSetupDialog
    from gui.batch_panel import BatchWindow
    from gui.siardmapper_dialog import SiardMapperDialog

    combos = ((1.0, 0), (1.5, 8))
    _each(root, lambda: UpdateDialog(root, "1.0.0", "9.9.9", "Syntetisk utgivelse",
                                     _LONG, "https://example.invalid"),
          "Ny versjon tilgjengelig", texts=("Lukk",), combos=combos)
    _each(root, lambda: RemoteSetupDialog(root, {}), "Koble til mobil",
          texts=("Lukk",), combos=combos)
    _each(root, lambda: BatchWindow(root, lambda: [], None), "Batch-behandling",
          texts=("+ Legg til filer", "▶ Kjor alle"), combos=combos)

    # «Rediger mal-metadata» (åpnes fra SIARDMapper-vinduet) — metoden trenger
    # bare et vindu med mal-sti, overstyringer og autolagring.
    def _meta():
        host = ctk.CTkToplevel(root)
        host.geometry("500x300")
        host._json_path = None
        host._meta_overrides = {"name": "Syntetisk mal", "description": _LONG[:400],
                                **{f"ekstra{i}": f"verdi {i}" for i in range(12)}}
        host._autosave = lambda: None
        _settle(root, host, 0.3)
        SiardMapperDialog._edit_meta(host)
        win = next(c for c in host.winfo_children() if isinstance(c, ctk.CTkToplevel))
        win._host = host
        return win

    from gui.styles import FontRegistry
    for scale, offset in combos:
        _scaled(scale)
        FontRegistry.set_offset(offset)
        win = _meta()
        try:
            _check(root, win, f"Rediger mal-metadata (skalering {scale}, skrift +{offset})",
                   texts=("OK", "Avbryt"))
        finally:
            win._host.destroy()
            root.update()
    FontRegistry.set_offset(0)
    _scaled(1.0)


def main() -> None:
    import settings
    tmp = Path(tempfile.mkdtemp(prefix="dialog_fit_"))
    orig = (settings._CONFIG_FILE, settings._SETTINGS_FILE)
    settings._CONFIG_FILE = tmp / "config.json"       # ikke brukerens innstillinger
    settings._SETTINGS_FILE = tmp / "settings.json"
    import customtkinter as ctk
    root = ctk.CTk()
    root.geometry("700x500+40+40")
    root.update()
    try:
        test_helper(root)
        test_param_dialog(root)
        test_message_dialogs(root)
        test_other_dialogs(root)
        test_remaining_dialogs(root)
    finally:
        try:
            root.destroy()
        except Exception:
            pass
        settings._CONFIG_FILE, settings._SETTINGS_FILE = orig
        shutil.rmtree(tmp, ignore_errors=True)
    print("\nAlle tester OK" if not _fail else f"\n{_fail} FEIL")
    sys.stdout.flush()
    os._exit(1 if _fail else 0)


if __name__ == "__main__":
    main()
