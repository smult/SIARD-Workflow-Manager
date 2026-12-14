"""
siard_workflow/core/sysmem.py — plattform-uavhengige systemminne-hjelpere.

Beste-innsats (psutil hvis installert, ellers OS-API) deteksjon av total og
ledig fysisk RAM, samt en anbefalt terskel for når inline-LOB-ekstraksjon skal
bytte fra DOM-parsing (rask, men ~5–10× filstørrelse i minnet) til streaming
(konstant minne). Ingen tredjeparts-avhengighet påkrevd.
"""
from __future__ import annotations

import os
import sys


def _psutil(attr: str) -> "int | None":
    try:
        import psutil  # type: ignore
        return int(getattr(psutil.virtual_memory(), attr))
    except Exception:
        return None


def _windows_mem() -> "tuple[int, int] | None":
    """(total, available) via GlobalMemoryStatusEx, eller None."""
    if not sys.platform.startswith("win"):
        return None
    try:
        import ctypes

        class _MEMSTAT(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        ms = _MEMSTAT()
        ms.dwLength = ctypes.sizeof(_MEMSTAT)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(ms)):
            return int(ms.ullTotalPhys), int(ms.ullAvailPhys)
    except Exception:
        pass
    return None


def total_memory_bytes() -> "int | None":
    """Total installert fysisk RAM (bytes), eller None hvis ukjent."""
    v = _psutil("total")
    if v:
        return v
    win = _windows_mem()
    if win:
        return win[0]
    try:
        return int(os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE"))
    except (ValueError, OSError, AttributeError):
        return None


def available_memory_bytes() -> "int | None":
    """Ledig fysisk RAM (bytes), eller None hvis ukjent."""
    v = _psutil("available")
    if v:
        return v
    win = _windows_mem()
    if win:
        return win[1]
    try:
        return int(os.sysconf("SC_AVPHYS_PAGES") * os.sysconf("SC_PAGE_SIZE"))
    except (ValueError, OSError, AttributeError):
        return None


# ── Minnestatus før kjøring (preflight «Minne») ──────────────────────────────
#
# Bakgrunn (des. 2026): en kjøring forsvant etter 11 timer fordi Windows gikk
# tom for minne — WSL (vmmem) holdt 17 GB, og det var 2–3 GB ledig av 32 GB
# allerede da kjøringen startet. Programmet dør da uten feilmelding
# («stack overflow» i krasjloggen), så det må sies fra FØR start.

_GB = 1024 ** 3
LOW_AVAILABLE_MAX = 4 * _GB      # varsle under dette (eller 25 % av RAM hvis det er mindre)
LOW_COMMIT_MAX    = 8 * _GB      # tilsvarende for ledig «commit» (RAM + sidefil)

# Prosessnavn som ikke sier hva de er — forklaring og hva som frigjør minnet
PROCESS_HINTS = {
    "vmmem":     "WSL/Docker/virtuelle maskiner — «wsl --shutdown» frigjør minnet "
                 "(stopper alt som kjører i WSL, også Docker Desktop)",
    "vmmemwsl":  "WSL/Docker — «wsl --shutdown» frigjør minnet (stopper alt som kjører i WSL)",
    "vmwp":      "Hyper-V virtuell maskin — slå av maskinen for å frigjøre minnet",
}


def _windows_commit() -> "tuple[int, int] | None":
    """(grense, ledig) for systemets commit — RAM + sidefil — eller None."""
    if not sys.platform.startswith("win"):
        return None
    try:
        import ctypes

        class _MEMSTAT(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        ms = _MEMSTAT()
        ms.dwLength = ctypes.sizeof(_MEMSTAT)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(ms)):
            return int(ms.ullTotalPageFile), int(ms.ullAvailPageFile)
    except Exception:
        pass
    return None


def memory_status() -> "dict | None":
    """
    {'total', 'available', 'commit_limit', 'commit_available'} i byte, eller
    None når fysisk minne ikke lar seg lese. Commit-verdiene er None utenfor
    Windows.
    """
    total, avail = total_memory_bytes(), available_memory_bytes()
    if not total or avail is None:
        return None
    commit = _windows_commit()
    return {"total": total, "available": avail,
            "commit_limit": commit[0] if commit else None,
            "commit_available": commit[1] if commit else None}


def low_memory_reasons(status: dict) -> "list[str]":
    """
    Grunner til å varsle før en lang kjøring — tom liste når det er nok minne.
    Grensene er 4 GB ledig RAM og 8 GB ledig commit, men aldri mer enn 25 % av
    installert RAM (en maskin med 8 GB skal ikke varsle hver gang).
    """
    def gb(n) -> str:
        return f"{n / _GB:.1f}".replace(".", ",")
    total = status["total"]
    out = []
    need = min(LOW_AVAILABLE_MAX, total // 4)
    if status["available"] < need:
        out.append(f"Bare {gb(status['available'])} GB av {gb(total)} GB minne er ledig "
                   f"(bør være minst {gb(need)} GB).")
    c_avail, c_limit = status.get("commit_available"), status.get("commit_limit")
    if c_avail is not None and c_limit:
        need_c = min(LOW_COMMIT_MAX, total // 4)
        if c_avail < need_c:
            out.append(f"Bare {gb(c_avail)} GB av {gb(c_limit)} GB virtuelt minne (RAM + sidefil) "
                       f"er ledig (bør være minst {gb(need_c)} GB).")
    return out


def top_memory_processes(n: int = 4) -> "list[tuple[str, int, int]]":
    """
    Programmene som holder mest minne nå: [(navn, byte, antall prosesser)],
    størst først. Prosesser med samme navn slås sammen (en nettleser er mange
    prosesser). På Windows brukes «private bytes» — det som teller mot grensen
    for virtuelt minne (vmmem viser nesten ingenting som arbeidssett). Krever
    psutil; tom liste ellers.
    """
    try:
        import psutil  # type: ignore
    except Exception:
        return []
    own = os.getpid()
    sums: dict = {}
    for p in psutil.process_iter(["name", "pid"]):
        try:
            if p.info["pid"] in (0, own):
                continue
            mi = p.memory_info()
            used = int(getattr(mi, "private", 0) or mi.rss)
        except Exception:
            continue
        name = (p.info.get("name") or "?")
        if name.lower().endswith(".exe"):
            name = name[:-4]
        b, c = sums.get(name, (0, 0))
        sums[name] = (b + used, c + 1)
    ranked = sorted(((name, b, c) for name, (b, c) in sums.items()),
                    key=lambda t: t[1], reverse=True)
    return ranked[:n]


# Grenser for auto-terskelen (MB)
AUTO_THRESHOLD_MIN_MB = 50
AUTO_THRESHOLD_MAX_MB = 500
_DEFAULT_THRESHOLD_MB = 50   # fallback når RAM ikke lar seg fastslå


def auto_stream_inline_threshold_mb() -> int:
    """
    Anbefalt DOM→streaming-terskel (MB) ut fra installert RAM.

    Under terskelen brukes DOM-parsing (som bruker ~5–10× filstørrelsen i
    minnet); over terskelen brukes streaming (konstant minne). Vi setter derfor
    terskelen til ~1 % av total RAM — da bruker DOM av en terskel-stor fil rundt
    10 % av RAM, med god margin til OS/LibreOffice/andre tråder. Klemt til
    [50, 500] MB.

    Eks: 8 GB→~80 MB, 16 GB→~160 MB, 32 GB→~320 MB, 64 GB→500 MB (tak).
    """
    total = total_memory_bytes()
    if not total:
        return _DEFAULT_THRESHOLD_MB
    mb = int(total / (100 * 1024 * 1024))   # ~1 % av total RAM, i MB
    return max(AUTO_THRESHOLD_MIN_MB, min(AUTO_THRESHOLD_MAX_MB, mb))
