"""
Forhåndskontroll «Minne (ledig RAM)» — core/sysmem.py og App._memory_preflight.

Bakgrunn (des. 2026): en kjøring forsvant etter 11 timer fordi Windows gikk tom
for minne. WSL (vmmem) holdt 17 GB, og bare 2–3 GB av 32 GB var ledig da
kjøringen startet. Nå sier preflight fra før start.

Verifiserer:
  1. memory_status / top_memory_processes svarer med fornuftige tall
  2. low_memory_reasons: grensene (4 GB RAM / 8 GB virtuelt, maks 25 % av RAM)
  3. preflight: nok minne → ingen dialog; lite minne → dialog som navngir
     programmene og forklarer vmmem; «Sjekk på nytt», «Fortsett likevel», «Avbryt»

Kjør:  python -X utf8 tests/test_memory_preflight.py
"""
from __future__ import annotations

import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from siard_workflow.core import sysmem as SM   # noqa: E402

GB = 1024 ** 3


def _ok(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)
    print(f"  ✓ {msg}")


def test_status() -> None:
    print("test_status")
    st = SM.memory_status()
    _ok(st is not None and 0 < st["available"] <= st["total"],
        f"fysisk minne: {st['available'] / GB:.1f} av {st['total'] / GB:.1f} GB ledig")
    if sys.platform == "win32":
        _ok(st["commit_limit"] >= st["total"] and 0 <= st["commit_available"] <= st["commit_limit"],
            f"virtuelt minne: {st['commit_available'] / GB:.1f} av {st['commit_limit'] / GB:.1f} GB ledig")
    top = SM.top_memory_processes(3)
    _ok(len(top) == 3 and top[0][1] >= top[1][1] >= top[2][1] > 0
        and all(not n.lower().endswith(".exe") and c >= 1 for n, _b, c in top),
        f"tre største programmer, størst først: {[(n, round(b / GB, 1), c) for n, b, c in top]}")


def test_reasons() -> None:
    print("test_reasons")
    def st(total, avail, c_limit=None, c_avail=None):
        return {"total": total * GB, "available": int(avail * GB),
                "commit_limit": c_limit * GB if c_limit else None,
                "commit_available": int(c_avail * GB) if c_avail is not None else None}
    _ok(SM.low_memory_reasons(st(32, 12, 90, 40)) == [], "32 GB, 12 ledig: ingen varsel")
    r = SM.low_memory_reasons(st(31.7, 2.6, 91.1, 30))
    _ok(len(r) == 1 and "2,6 GB av 31,7 GB" in r[0] and "minst 4,0 GB" in r[0],
        f"32 GB, 2,6 ledig (kjøringen 8.12): «{r[0]}»")
    r = SM.low_memory_reasons(st(32, 10, 91, 5))
    _ok(len(r) == 1 and "virtuelt minne" in r[0] and "minst 8,0 GB" in r[0],
        "nok RAM, men 5 GB virtuelt minne ledig → varsel")
    _ok(len(SM.low_memory_reasons(st(32, 2, 91, 3))) == 2, "begge under grensen → to grunner")
    _ok(SM.low_memory_reasons(st(8, 2.5, 12, 4)) == []
        and len(SM.low_memory_reasons(st(8, 1.5, 12, 4))) == 1,
        "8 GB-maskin: grensen er 2 GB (25 %), ikke 4 GB")
    _ok(SM.low_memory_reasons(st(16, 6)) == [], "uten commit-tall (ikke Windows): bare RAM vurderes")


class _Clicker:
    """Svarer automatisk i dialogene, i rekkefølge, og husker teksten."""
    def __init__(self, root, answers: list):
        self.root, self.answers = root, list(answers)
        self.seen: list = []

    def arm(self):
        import customtkinter as ctk

        def click():
            tops = [w for w in self.root.winfo_children()
                    if isinstance(w, ctk.CTkToplevel) and w.winfo_exists()]
            if not tops:
                self.root.after(100, click)
                return
            d = tops[0]
            self.seen.append(" ".join(_texts(d)))
            answer = self.answers.pop(0)
            getattr(d, "_on_" + answer)()
            if self.answers:
                self.root.after(200, click)
        self.root.after(300, click)


def _texts(widget) -> list:
    out = []
    for w in widget.winfo_children():
        try:
            t = w.cget("text")
            if t:
                out.append(str(t))
        except Exception:
            pass
        out.extend(_texts(w))
    return out


def test_preflight() -> None:
    print("test_preflight")
    import customtkinter as ctk
    from gui.app import App
    root = ctk.CTk()
    root.withdraw()
    saved = (SM.memory_status, SM.top_memory_processes)
    low = {"total": int(31.7 * GB), "available": int(2.6 * GB),
           "commit_limit": int(91.1 * GB), "commit_available": int(11.3 * GB)}
    fine = dict(low, available=14 * GB)
    try:
        class Op:
            def __init__(self, oid):
                self.operation_id = oid
        f = root
        f.logs = []
        f._pf_status = ""

        def pf(m):
            f._pf_status = m
            f.logs.append(m)
        f._pf = pf
        f._update_status_right = lambda *_a, **_k: None
        pre = App._memory_preflight.__get__(f)
        heavy = [Op("unpack_siard"), Op("hex_extract"), Op("blob_convert")]
        SM.top_memory_processes = lambda n=4: [("vmmem", int(17.2 * GB), 1),
                                               ("chrome", 3 * GB, 23), ("Code", 2 * GB, 9)]

        SM.memory_status = lambda: low
        _ok(pre([Op("sha256")]) is True and "ikke aktuelt" in f.logs[-1],
            "bare SHA-256: ikke aktuelt, ingen dialog")

        SM.memory_status = lambda: fine
        _ok(pre(heavy) is True and f.logs[-1].startswith("14,0 GB ledig av 31,7 GB")
            and f.logs[-1].endswith("— nok"), f"nok minne: «{f.logs[-1]}», ingen dialog")

        SM.memory_status = lambda: low
        c = _Clicker(root, ["nei"])
        c.arm()
        _ok(pre(heavy) is True and f.logs[-1].startswith("ADVARSEL: lite minne")
            and f.logs[-1].endswith("→ fortsetter likevel"), "«Fortsett likevel» → kjøringen fortsetter")
        text = c.seen[0]
        _ok("2,6 GB av 31,7 GB" in text and "vmmem: 17,2 GB" in text
            and "chrome: 3,0 GB (23 prosesser)" in text and "wsl --shutdown" in text
            and "forsvinner programmet uten feilmelding" in text,
            "dialogen viser ledig minne, programmene og hva vmmem er")
        _ok("vmmem 17,2 GB" in f.logs[-1], f"loggen navngir de største: «{f.logs[-1][:90]}…»")

        c = _Clicker(root, ["avbryt"])
        c.arm()
        _ok(pre(heavy) is False and f.logs[-1].endswith("→ avbrutt av operatør"),
            "«Avbryt» → kjøringen startes ikke")

        # «Sjekk på nytt» etter at minne er frigjort → fortsetter uten ny dialog
        states = [low, fine]
        SM.memory_status = lambda: states.pop(0) if len(states) > 1 else states[0]
        c = _Clicker(root, ["ja"])
        c.arm()
        _ok(pre(heavy) is True and f.logs[-1].endswith("— nok etter ny sjekk") and len(c.seen) == 1,
            "«Sjekk på nytt» med frigjort minne → fortsetter")

        # … og fortsatt for lite → dialogen kommer igjen
        SM.memory_status = lambda: low
        c = _Clicker(root, ["ja", "nei"])
        c.arm()
        _ok(pre(heavy) is True and len(c.seen) == 2, "«Sjekk på nytt» uten endring → dialogen vises igjen")
    finally:
        SM.memory_status, SM.top_memory_processes = saved
        root.destroy()


def main() -> int:
    test_status()
    test_reasons()
    test_preflight()
    print("\nAlle tester OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
