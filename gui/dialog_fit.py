"""
Størrelse og plassering av dialogvinduer.

Problemet dette løser: innhold og knapper som havner utenfor vinduet, eller
vinduer som blir større enn skjermen.

  * CTkToplevel.geometry()/minsize() ganger bredde og høyde med
    vindusskaleringen (125 %, 150 % …), mens winfo_reqheight() og
    winfo_screenheight() er fysiske piksler. En høyde regnet ut fra
    winfo_reqheight() og sendt rett til geometry() blir derfor for stor på
    skalerte skjermer — og knappene nederst havner utenfor skjermen.
  * Faste størrelser («520x300») tar ikke hensyn til tekstmengde eller
    skriftstørrelse (Ctrl +/−).

Alt regnes her i logiske piksler (det geometry() forventer). Mønsteret for en
dialog som aldri mister knappene:

    topp (fast)  –  knapperad (festet nederst)  –  rullbar kropp imellom

og så `fit_to_content(...)`, som gir vinduet høyden innholdet trenger, men
aldri mer enn skjermens arbeidsområde — da ruller kroppen i stedet.
"""
from __future__ import annotations

import math
import sys
import tkinter as tk

import customtkinter as ctk

# Andel av arbeidsområdet (skjermen uten oppgavelinja) et vindu får bruke.
# Resten er tittellinje, rammer og litt luft.
MAX_W_FRAC = 0.94
MAX_H_FRAC = 0.90
_TITLEBAR = 40      # tittellinje + ramme, logiske piksler


def window_scaling(win) -> float:
    try:
        return float(ctk.ScalingTracker.get_window_scaling(win)) or 1.0
    except Exception:
        return 1.0


def widget_scaling(win) -> float:
    try:
        return float(ctk.ScalingTracker.get_widget_scaling(win)) or 1.0
    except Exception:
        return 1.0


def work_area(win) -> tuple[int, int, int, int]:
    """
    Arbeidsområdet (venstre, topp, høyre, bunn) i fysiske piksler for skjermen
    vinduet står på — uten oppgavelinja. Faller tilbake til hele
    hovedskjermen hvis Windows-kallet ikke er tilgjengelig.
    """
    if sys.platform.startswith("win"):
        try:
            import ctypes
            from ctypes import wintypes

            class _MI(ctypes.Structure):
                _fields_ = [("cbSize", wintypes.DWORD),
                            ("rcMonitor", wintypes.RECT),
                            ("rcWork", wintypes.RECT),
                            ("dwFlags", wintypes.DWORD)]

            # EGEN instans — aldri ctypes.windll.user32: den er delt med alle
            # andre i prosessen, og en restype satt der endrer hva
            # customtkinter får tilbake fra samme funksjon. Med et stort
            # skjermhåndtak (over 31 bit, f.eks. i en fjernøkt) krasjet da
            # opprettelsen av neste vindu («int too long to convert»).
            user32 = ctypes.WinDLL("user32")
            user32.MonitorFromWindow.restype = wintypes.HANDLE
            user32.MonitorFromWindow.argtypes = [wintypes.HWND, wintypes.DWORD]
            user32.GetMonitorInfoW.argtypes = [wintypes.HANDLE, ctypes.c_void_p]
            mon = user32.MonitorFromWindow(win.winfo_id(), 2)   # nærmeste skjerm
            mi = _MI()
            mi.cbSize = ctypes.sizeof(_MI)
            if mon and user32.GetMonitorInfoW(mon, ctypes.byref(mi)):
                r = mi.rcWork
                if r.right - r.left > 200 and r.bottom - r.top > 200:
                    return int(r.left), int(r.top), int(r.right), int(r.bottom)
        except Exception:
            pass
    return 0, 0, int(win.winfo_screenwidth()), int(win.winfo_screenheight())


def _anchor(win, parent):
    """Vinduet størrelsen måles mot: forelderen når den er synlig, ellers vinduet."""
    try:
        if parent is not None and parent.winfo_exists():
            top = parent.winfo_toplevel()      # et panel → vinduet det står i
            if top.winfo_viewable():
                return top
    except Exception:
        pass
    return win


def max_size(win, parent=None) -> tuple[int, int]:
    """Største bredde og høyde (logiske piksler) et vindu bør ha på skjermen."""
    ws = window_scaling(win)
    left, top, right, bottom = work_area(_anchor(win, parent))
    max_w = int((right - left) / ws * MAX_W_FRAC)
    max_h = int(min((bottom - top) / ws * MAX_H_FRAC,
                    (bottom - top) / ws - _TITLEBAR - 8))
    return max(320, max_w), max(200, max_h)


def content_height(win, scroll=None) -> int:
    """
    Høyden (logiske piksler) vinduet trenger for å vise alt uten å rulle.

    winfo_reqheight() for vinduet tar med den rullbare rammens *ønskede* høyde
    (200 som standard), ikke innholdet i den. `scroll` — én eller flere
    CTkScrollableFrame — byttes derfor ut med den faktiske innholdshøyden.
    """
    win.update_idletasks()
    need = win.winfo_reqheight()
    frames = scroll if isinstance(scroll, (list, tuple)) else ([scroll] if scroll is not None else [])
    for fr in frames:
        try:
            need += fr.winfo_reqheight() - fr._parent_canvas.winfo_reqheight()
        except Exception:
            pass
    return int(math.ceil(need / window_scaling(win))) + 2


def content_width(win, *widgets, pad: int = 40) -> int:
    """Bredden (logiske piksler) de oppgitte elementene trenger, f.eks. en knapperad."""
    win.update_idletasks()
    need = 0
    for wdg in widgets:
        try:
            need = max(need, wdg.winfo_reqwidth())
        except Exception:
            pass
    return int(math.ceil(need / window_scaling(win))) + pad if need else 0


def width_for(win, width: int, *wide, parent=None, pad: int = 40) -> int:
    """
    Bredden (logiske piksler) vinduet bør ha: ønsket bredde, men bred nok til
    elementene i `wide` (knapperad med stor skrift) og aldri bredere enn
    skjermen. Brukes før tekstbrytingen settes, så teksten fyller bredden.
    """
    max_w, _ = max_size(win, parent)
    return int(min(max(int(width), content_width(win, *wide, pad=pad)), max_w))


def place(win, w: int, h: int, parent=None, *, min_w: int | None = None,
          min_h: int | None = None, top_frac: float = 0.5) -> tuple[int, int]:
    """
    Setter størrelse (logiske piksler, klemt til skjermen) og plasserer vinduet
    midt over `parent` — eller midt på skjermen — slik at hele vinduet er
    synlig. Returnerer størrelsen som ble brukt.
    """
    ws = window_scaling(win)
    max_w, max_h = max_size(win, parent)
    w = int(max(200, min(w, max_w)))
    h = int(max(120, min(h, max_h)))
    if min_w is not None or min_h is not None:
        try:
            win.minsize(int(min(min_w or 200, max_w, w)), int(min(min_h or 120, max_h, h)))
        except Exception:
            pass

    anchor = _anchor(win, parent)
    left, top, right, bottom = work_area(anchor)
    pw, ph = int(w * ws), int(h * ws)             # fysisk størrelse
    title = int(_TITLEBAR * ws)
    if anchor is not win:
        x = anchor.winfo_rootx() + (anchor.winfo_width() - pw) // 2
        y = anchor.winfo_rooty() + int((anchor.winfo_height() - ph) * top_frac) - title // 2
    else:
        x = left + (right - left - pw) // 2
        y = top + int((bottom - top - ph - title) * top_frac)
    # Hele vinduet innenfor arbeidsområdet (posisjonen skaleres ikke av CTk)
    x = max(left, min(x, right - pw - int(16 * ws)))
    y = max(top, min(y, bottom - ph - title))
    win.geometry(f"{w}x{h}+{int(x)}+{int(y)}")
    return w, h


def fit_to_content(win, width: int, *, scroll=None, parent=None,
                   min_height: int = 0, max_height: int | None = None,
                   wide=(), min_w: int | None = None, min_h: int | None = None,
                   top_frac: float = 0.5) -> tuple[int, int]:
    """
    Gir vinduet høyden innholdet trenger — aldri mer enn det er plass til på
    skjermen. Blir innholdet høyere enn det, ruller `scroll`.

    width       ønsket bredde (logiske piksler)
    scroll      CTkScrollableFrame (eller liste) som inneholder det som kan rulle
    wide        elementer vinduet må være bredt nok til (knapperad o.l.)
    max_height  øvre grense utover skjermgrensen (None = bare skjermen)
    """
    max_w, max_h = max_size(win, parent)
    w = max(int(width), content_width(win, *wide))
    w = min(w, max_w)
    h = max(int(min_height), content_height(win, scroll))
    if max_height is not None:
        h = min(h, int(max_height))
    return place(win, w, h, parent, min_w=min_w, min_h=min_h, top_frac=top_frac)


def clamp(win, w: int, h: int, parent=None, *, min_w: int | None = None,
          min_h: int | None = None) -> tuple[int, int]:
    """Fast ønsket størrelse, klemt til skjermen og plassert over `parent`."""
    return place(win, w, h, parent, min_w=min_w, min_h=min_h)


def follow_width(label, container, pad: int = 24, min_wrap: int = 160) -> None:
    """
    Lar tekstbrytingen i `label` følge bredden på `container`, slik at teksten
    brytes om når vinduet gjøres bredere eller smalere (i stedet for å bli
    stående med fast linjelengde eller bli kuttet).
    """
    state = {"wrap": None}

    def _on_configure(event=None):
        try:
            # Før vinduet er vist har rammen bare en foreløpig bredde (standard
            # 200) — å bryte teksten etter den gir en altfor høy tekst, og
            # dermed feil høyde på vinduet.
            if not label.winfo_toplevel().winfo_viewable():
                return
            width = container.winfo_width()
            if width <= 1:
                return
            wrap = max(min_wrap, int(width / widget_scaling(label)) - pad)
            if state["wrap"] is None or abs(wrap - state["wrap"]) >= 4:
                state["wrap"] = wrap
                label.configure(wraplength=wrap)
        except (tk.TclError, AttributeError):
            pass

    try:
        container.bind("<Configure>", _on_configure, add="+")
    except Exception:
        pass
