"""
Vaktposten for LibreOffice: avbryt bare når konverteringen står stille.

Bakgrunn (Visma Profil, des. 2026): fem Word-dokumenter på 67–88 MB ble
avbrutt som «Ingen aktivitet på 180 s» selv om LibreOffice arbeidet hele tiden
(756 s for én fil). Og omvendt: dokumenter med lenker til servere som ikke
svarer, kan holde LibreOffice hengende på ubestemt tid.

  1. ActivityWatch: arbeid (CPU/lesing/skriving/ny PDF) holder vakten våken,
     stillstand avbryter, valgfritt tak, frist når aktivitet ikke kan måles.
  2. watch_process: simulert tid — lange jobber får gå, logglinjer, stopp.
  3. Ekte prosesser: en som arbeider, en som sover, en som venter på en
     server som ikke svarer (forbindelsen navngis i årsaken).
  4. Profilinnstillingene som hindrer eksterne oppslag (lo_runner).
  5. Batch-konverteringen med en liksom-LibreOffice: stor fil til slutt, fil
     som arbeider lenge avbrytes ikke, hengende fil kjøres alene og ender
     som «Tidsavbrudd».
  6. Ekte LibreOffice (hoppes over når den ikke finnes): .doc med lenket
     bilde mot en lokal lytter som aldri svarer.

Alt er syntetisk; lytteren står på 127.0.0.1.

Kjør:  python -u -X utf8 tests/test_lo_watchdog.py
"""
from __future__ import annotations

import hashlib
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import zipfile
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from siard_workflow.core import lo_watchdog as W            # noqa: E402
from siard_workflow.core import lo_runner as R              # noqa: E402

_N = [0]


def _ok(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)
    _N[0] += 1
    print(f"  ✓ {msg}")


# ── 1. Ren logikk ────────────────────────────────────────────────────────────

def test_activity_watch() -> None:
    print("test_activity_watch")
    S = W.Sample
    # Arbeider i 20 minutter uten ny PDF: aldri avbrutt
    st = W.ActivityWatch(30, now=0)
    cpu = 0.0
    for t in range(1, 1201):
        cpu += 0.98
        st.feed(t, S(cpu, 0, 10))
        if st.expired(t):
            break
    _ok(st.expired(1200) == "" and st.busy, "20 min med CPU-bruk og ingen ny PDF: ikke avbrutt")

    # … og står så stille: avbrytes etter 30 s
    hit = None
    for t in range(1201, 1300):
        st.feed(t, S(cpu, 0, 10))
        if st.expired(t):
            hit = t
            break
    _ok(hit == 1230, f"stillstand avbryter etter 30 s (fikk {hit})")
    msg = st.message("idle", hit)
    _ok(msg.startswith("Tidsavbrudd") and "sto stille i 30 s (ingen CPU-bruk)" in msg,
        f"årsak: {msg}")
    st.counts_outputs = True
    _ok("(ingen CPU-bruk, ingen ny PDF)" in st.message("idle", hit), "… med «ingen ny PDF» når PDF-er telles")

    # Lesing/skriving uten CPU er også arbeid
    st = W.ActivityWatch(30, now=0)
    io = 0
    for t in range(1, 200):
        io += 5 * 1024 * 1024
        st.feed(t, S(0.0, io, 10))
    _ok(st.expired(199) == "", "lesing/skriving alene holder vakten våken")

    # Småtikk (under 5 % av en kjerne) er ikke arbeid
    st = W.ActivityWatch(30, now=0)
    cpu = 0.0
    for t in range(1, 60):
        cpu += 0.016
        st.feed(t, S(cpu, 0, 10))
    _ok(st.expired(59) == "idle", "en ventende prosess med småtikk regnes som stille")

    # Ny PDF nullstiller
    st = W.ActivityWatch(30, now=0)
    st.feed(1, S(0, 0, 0)); st.feed(25, S(0, 0, 0)); st.output(25); st.feed(50, S(0, 0, 0))
    _ok(st.expired(50) == "" and st.expired(56) == "idle", "ny PDF regnes som aktivitet")

    # Tak (valgfritt): arbeider, men over taket
    st = W.ActivityWatch(30, now=0, ceiling=600)
    cpu = 0.0
    for t in range(1, 601):
        cpu += 1
        st.feed(t, S(cpu, 0, 0))
    _ok(st.expired(599) == "" and st.expired(600) == "ceiling", "taket avbryter en prosess som arbeider")
    _ok("arbeidet fortsatt etter 10 min" in st.message("ceiling", 600), "årsak ved tak")

    # Uten målinger (psutil mangler): den gamle fristen gjelder, og «ingen ny PDF»
    st = W.ActivityWatch(30, now=0, legacy_deadline=300)
    st.output(290)
    _ok(st.expired(299) == "" and st.expired(300) == "deadline", "uten målinger: fristen gjelder")
    st = W.ActivityWatch(30, now=0, legacy_deadline=300)
    _ok(st.expired(31) == "idle" and "ingen ny PDF" in st.message("idle", 31)
        and "CPU" not in st.message("idle", 31), "uten målinger: 30 s uten ny PDF avbryter")

    # Ventet på ekstern server → står i årsaken, og kategorien blir tidsavbrudd
    st = W.ActivityWatch(30, now=0)
    st.feed(1, S(1.0, 0, 0))
    for t in range(2, 40):
        st.feed(t, S(1.0, 0, 0, (("10.1.2.3:80", "ESTABLISHED"),)))
    msg = st.message("idle", 39)
    _ok("Ventet på ekstern server 10.1.2.3:80 (tilkoblet, men får ikke svar)" in msg, f"årsak: {msg}")
    from siard_workflow.core.blob_csv_logger import ConversionErrorLogger as L
    _ok(L.classify(msg) == "tidsavbrudd" and L.classify(st.message("ceiling", 39)) == "tidsavbrudd",
        "årsaken havner i kategorien «Tidsavbrudd»")
    _ok(L.classify("Ingen aktivitet på 180s — avbrutt") == "tidsavbrudd",
        "den gamle meldingen regnes også som tidsavbrudd")
    st = W.ActivityWatch(30, now=0)
    st.feed(1, S(1.0, 0, 0)); st.feed(10, S(1.0, 0, 0)); st.note_file_servers(["192.0.2.1"])
    _ok("trolig filserver 192.0.2.1" in st.message("idle", 40), "filserver-hint i årsaken")
    st.feed(41, S(9.0, 0, 0))
    _ok(st.waiting_text() == "", "hintet fjernes når prosessen arbeider igjen")


# ── 2. watch_process med simulert tid ────────────────────────────────────────

class _Clock:
    def __init__(self): self.t = 0.0
    def now(self): return self.t
    def sleep(self, s): self.t += s


class _FakeProc:
    def __init__(self, clock, ends_at=None): self.c, self.ends = clock, ends_at; self.pid = 0
    def poll(self): return 0 if (self.ends is not None and self.c.t >= self.ends) else None


class _FakeSampler:
    available = True

    def __init__(self, clock, busy_until=0.0, conns=(), servers=()):
        self.c, self.busy_until, self.conns, self.servers = clock, busy_until, conns, servers
        self.cpu = 0.0
        self.last = 0.0

    def sample(self, with_conns=False):
        if self.c.t <= self.busy_until:
            self.cpu += self.c.t - self.last
        self.last = self.c.t
        return W.Sample(self.cpu, 0, 2 * 1024 ** 3, tuple(self.conns) if with_conns else ())

    def pending_file_servers(self): return list(self.servers)


def test_watch_process() -> None:
    print("test_watch_process")
    c = _Clock(); notes: list = []; touched = [0]
    res = W.watch_process(_FakeProc(c, ends_at=756), idle_limit=30, count_outputs=lambda: 0,
                          sampler=_FakeSampler(c, busy_until=9999), clock=c.now, sleep=c.sleep,
                          note=lambda m, l: notes.append(m), tag="b1",
                          touch=lambda: touched.__setitem__(0, touched[0] + 1))
    _ok(res.status == "exited" and not res.aborted and 755 <= res.elapsed <= 757,
        "756 s arbeid uten ny PDF: får gå til den er ferdig")
    still = [m for m in notes if "arbeider fortsatt" in m]
    _ok(len(still) == 3 and "b1:" in still[0] and "minne 2,0 GB" in still[0]
        and "2 min uten ny PDF" in still[0],
        f"«arbeider fortsatt» etter 2 min og hvert 5. min ({len(still)} linjer)")
    _ok(touched[0] > 700, "aktivitet meldes videre (hjerteslaget regner det som fremgang)")

    c = _Clock(); notes = []
    res = W.watch_process(_FakeProc(c), idle_limit=30, count_outputs=lambda: 0,
                          sampler=_FakeSampler(c, busy_until=100), clock=c.now, sleep=c.sleep,
                          note=lambda m, l: notes.append(m))
    _ok(res.status == "idle" and 129 <= res.elapsed <= 132,
        f"arbeid i 100 s, så stille: avbrutt 30 s senere ({res.elapsed:.0f} s)")

    c = _Clock(); notes = []
    res = W.watch_process(_FakeProc(c), idle_limit=60, sampler=_FakeSampler(
        c, busy_until=3, conns=[("203.0.113.9:443", "SYN_SENT")]), clock=c.now, sleep=c.sleep,
        note=lambda m, l: notes.append(m), tag="alene_s1_b0")
    _ok(res.status == "idle" and "ekstern server 203.0.113.9:443 (får ikke kontakt)" in res.message,
        f"hengende oppslag står i årsaken: {res.message}")
    _ok(sum("venter på ekstern server 203.0.113.9:443" in m for m in notes) == 1,
        "loggen sier én gang hvilken server LibreOffice venter på")

    c = _Clock(); notes = []
    res = W.watch_process(_FakeProc(c), idle_limit=60, sampler=_FakeSampler(
        c, busy_until=3, servers=["192.0.2.1"]), clock=c.now, sleep=c.sleep,
        note=lambda m, l: notes.append(m))
    _ok("trolig filserver 192.0.2.1" in res.message
        and sum("filserver 192.0.2.1" in m for m in notes) == 1, "filserver-oppslag (SMB) vises som hint")

    c = _Clock(); stop = [False]

    def _sleep(s):
        c.sleep(s)
        if c.t > 40:
            stop[0] = True
    res = W.watch_process(_FakeProc(c), idle_limit=30, sampler=_FakeSampler(c, busy_until=9999),
                          clock=c.now, sleep=_sleep, stop=lambda: stop[0])
    _ok(res.status == "stopped" and res.elapsed < 42, "Stopp avbryter ventingen på en fil som arbeider")

    class _NoSampler:
        available = False
    c = _Clock()
    res = W.watch_process(_FakeProc(c), idle_limit=30, count_outputs=lambda: int(c.t // 20),
                          legacy_deadline=300, sampler=_NoSampler(), clock=c.now, sleep=c.sleep)
    _ok(res.status == "deadline" and "Tidsavbrudd (>300s)" in res.message,
        "uten psutil: som før (ny PDF holder liv, frist på 300 s)")


# ── 3. Ekte prosesser ────────────────────────────────────────────────────────

class _Listener:
    """Tar imot forbindelser på 127.0.0.1 og svarer aldri."""

    def __init__(self):
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(16)
        self.port = self.sock.getsockname()[1]
        self.hits = 0
        self._keep: list = []
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            self.hits += 1
            self._keep.append(conn)

    def close(self):
        for c in self._keep:
            try: c.close()
            except OSError: pass
        self.sock.close()


def _py(code: str, *args) -> subprocess.Popen:
    return subprocess.Popen([sys.executable, "-c", code, *map(str, args)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def test_real_processes() -> None:
    print("test_real_processes")
    if W._psutil() is None:
        print("  (psutil mangler — hoppet over)")
        return
    burn = "import time\nt=time.time()\nwhile time.time()-t<7: sum(range(20000))\n"
    p = _py(burn)
    t0 = time.monotonic()
    res = W.watch_process(p, idle_limit=2, grace=0)
    _ok(res.status == "exited" and time.monotonic() - t0 > 6 and res.cpu > 4,
        f"prosess som arbeider i 7 s med 2 s grense: ikke avbrutt (CPU {res.cpu:.1f} s)")

    p = _py("import time; time.sleep(60)")
    t0 = time.monotonic()
    res = W.watch_process(p, idle_limit=2, grace=0)
    el = time.monotonic() - t0
    R.kill_tree(p)
    _ok(res.status == "idle" and 1.9 <= el < 6 and res.message.startswith("Tidsavbrudd"),
        f"prosess som sover: avbrutt etter {el:.1f} s")

    lis = _Listener()
    try:
        code = ("import socket,sys\ns=socket.create_connection(('127.0.0.1',int(sys.argv[1])))\n"
                "s.sendall(b'GET /logo.png HTTP/1.1\\r\\n\\r\\n')\ns.recv(100)\n")
        p = _py(code, lis.port)
        notes: list = []
        res = W.watch_process(p, idle_limit=8, grace=0, note=lambda m, l: notes.append(m), tag="t")
        R.kill_tree(p)
        want = f"ekstern server 127.0.0.1:{lis.port} (tilkoblet, men får ikke svar)"
        _ok(res.status == "idle" and want in res.message and lis.hits == 1,
            f"prosess som venter på en server som ikke svarer: {res.message}")
        _ok(any(f"venter på ekstern server 127.0.0.1:{lis.port}" in m for m in notes),
            "… og loggen sier det mens den venter")
        # Samme port i ignore_ports (programmets egen «avvis alt»-port) vises ikke
        p = _py(code, lis.port)
        res = W.watch_process(p, idle_limit=6, grace=0, ignore_ports=(lis.port,))
        R.kill_tree(p)
        _ok(res.status == "idle" and "ekstern server" not in res.message, "ignore_ports utelates")
    finally:
        lis.close()

    # run_lo_watched: dreper prosessen og gir årsaken
    t0 = time.monotonic()
    rc, _o, _e, watch = R.run_lo_watched([sys.executable, "-c", "import time; time.sleep(60)"], 2)
    _ok(watch is not None and watch.status == "idle" and time.monotonic() - t0 < 12,
        "run_lo_watched: stillstand → avbrutt og drept")
    rc, out, _e, watch = R.run_lo_watched([sys.executable, "-c", burn + "print('ferdig')"], 2)
    _ok(watch is None and rc == 0 and b"ferdig" in out, "run_lo_watched: arbeid får gå, utskrift bevart")
    # run_lo (Ghostscript m.m.) har fortsatt en ren tidsgrense
    t0 = time.monotonic()
    rc, _o, _e, to = R.run_lo([sys.executable, "-c", burn], 2)
    _ok(to and time.monotonic() - t0 < 6, "run_lo: uendret (ren tidsgrense)")


# ── 4. Profilinnstillinger mot eksterne oppslag ──────────────────────────────

def test_network_policy(tmp: Path) -> None:
    print("test_network_policy")
    port = R.sink_port()
    _ok(port == R.sink_port() and port > 0, "«avvis alt»-porten er den samme hele økten")
    t0 = time.monotonic()
    refused = False
    try:
        socket.create_connection(("127.0.0.1", port), timeout=5).close()
    except (ConnectionRefusedError, socket.timeout, OSError) as exc:
        refused = isinstance(exc, ConnectionRefusedError)
    _ok(refused and time.monotonic() - t0 < 4, "porten avviser forbindelser med en gang")

    prof = tmp / "prof_ny"
    _ok(R.apply_network_policy(prof, True) is True, "ny profil: innstillingene skrives")
    f = prof / "user" / "registrymodifications.xcu"
    txt = f.read_text("utf-8")
    _ok('oor:name="BlockUntrustedRefererLinks" oor:op="fuse"><value>true</value>' in txt
        and f'oor:name="ooInetHTTPProxyPort" oor:op="fuse"><value>{port}</value>' in txt
        and f'oor:name="ooInetHTTPSProxyPort" oor:op="fuse"><value>{port}</value>' in txt
        and 'oor:name="ooInetProxyType" oor:op="fuse"><value>2</value>' in txt
        and txt.rstrip().endswith("</oor:items>"), "blokkering + proxy mot «avvis alt»-porten")
    import xml.dom.minidom
    xml.dom.minidom.parseString(txt.encode("utf-8"))
    _ok(True, "fila er gyldig XML")

    # Eksisterende profil: andre innstillinger beholdes, gammel port byttes
    other = ('<item oor:path="/org.openoffice.Setup/Product"><prop oor:name="ooSetupLastVersion" '
             'oor:op="fuse"><value>26.2</value></prop></item>\n')
    old = txt.replace(f"<value>{port}</value>", "<value>9</value>").replace(
        "</oor:items>", other + "</oor:items>")
    f.write_text(old, "utf-8")
    R.apply_network_policy(prof, True)
    txt2 = f.read_text("utf-8")
    _ok("ooSetupLastVersion" in txt2 and "<value>9</value>" not in txt2
        and txt2.count("ooInetHTTPProxyPort") == 1 and txt2.count("BlockUntrustedRefererLinks") == 1,
        "eksisterende profil: andre innstillinger urørt, ingen dubletter, porten oppdatert")
    before = f.read_bytes()
    R.apply_network_policy(prof, True)
    _ok(f.read_bytes() == before, "samme innstillinger skrives ikke på nytt")

    R.apply_network_policy(prof, False)
    txt3 = f.read_text("utf-8")
    _ok("ooSetupLastVersion" in txt3 and "ooInet" not in txt3 and "BlockUntrusted" not in txt3,
        "avslått: innstillingene fjernes, resten beholdes")
    prof2 = tmp / "prof_av"
    R.apply_network_policy(prof2, False)
    _ok(not (prof2 / "user").exists(), "avslått på ny profil: ingenting skrives")

    # prepare_profile bruker innstillingen
    orig = R.block_external
    try:
        R.block_external = lambda: True
        p3 = R.prepare_profile(tmp / "prof_prep")
        _ok("BlockUntrustedRefererLinks" in (p3 / "user" / "registrymodifications.xcu").read_text("utf-8"),
            "prepare_profile skriver innstillingene")
    finally:
        R.block_external = orig


# ── 5. Batch-konverteringen med liksom-LibreOffice ───────────────────────────

_FAKE = r'''
import sys, time, pathlib
a = sys.argv[1:]
out = pathlib.Path(a[a.index('--outdir') + 1]); out.mkdir(parents=True, exist_ok=True)
files = [pathlib.Path(x) for x in a[a.index('--outdir') + 2:]]
log = pathlib.Path(__file__).with_name('kall.log')
for f in files:
    head = f.read_bytes()[:64].decode('latin-1')
    with open(log, 'a', encoding='utf-8') as fh:
        fh.write(f"{len(files)} {f.name}\n")
    if 'HANG' in head:
        time.sleep(600)
    if 'FAIL' in head:
        continue
    if 'BUSY:' in head:
        n = float(head.split('BUSY:')[1].split()[0])
        t = time.time()
        while time.time() - t < n:
            sum(range(20000))
    (out / (f.stem + '.pdf')).write_bytes(b'%PDF-1.4 liksom')
'''


def _fake_soffice(tmp: Path) -> str:
    script = tmp / "fake_soffice.py"
    script.write_text(_FAKE, "utf-8")
    if sys.platform == "win32":
        cmd = tmp / "fake_soffice.cmd"
        cmd.write_text(f'@"{sys.executable}" "{script}" %*\r\n', "utf-8")
        return str(cmd)
    sh = tmp / "fake_soffice.sh"
    sh.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{script}" "$@"\n', "utf-8")
    sh.chmod(0o755)
    return str(sh)


class _RtfIdentifier:
    name = "stub"

    def identify(self, data=None, path=None):
        if data is None and path:
            with open(path, "rb") as fh:
                data = fh.read(16)
        if (data or b"").startswith(b"{\\rtf"):
            return ("rtf", "application/rtf", False)
        return ("bin", "application/octet-stream", False)

    def pre_scan(self, *a, **k):
        return None


def test_batch_conversion(tmp: Path) -> None:
    print("test_batch_conversion")
    if W._psutil() is None:
        print("  (psutil mangler — hoppet over)")
        return
    import settings
    import siard_workflow.core.file_identifier as fid
    from siard_workflow.operations.blob_convert_operation import BlobConvertOperation
    from siard_workflow.core.blob_csv_logger import ConversionErrorLogger

    work = tmp / "batch"
    ext_dir = work / "siard_pipeline_x"
    lob = ext_dir / "content" / "schema0" / "table0" / "lob0"
    lob.mkdir(parents=True)
    fake = _fake_soffice(work)

    def rtf(name: str, marker: str = "", size: int = 0) -> str:
        body = b"{\\rtf1\\ansi " + marker.encode() + b" Syntetisk tekst\\par "
        body += b" " * max(0, size - len(body) - 1) + b"}"
        (lob / name).write_bytes(body)
        return (lob / name).relative_to(ext_dir).as_posix()

    rels = [rtf(f"record{i}.bin") for i in range(6)]
    rels.insert(2, rtf("record100.bin", "BUSY:9"))            # arbeider 9 s (grense 3 s)
    rels.insert(5, rtf("record200.bin", "HANG"))              # står stille for alltid
    rels.insert(7, rtf("record300.bin", "FAIL"))              # gir aldri PDF
    rels.append(rtf("record400.bin", "BUSY:5", 1_300_000))    # stor: til slutt, alene

    over = {"lo_large_file_mb": 1, "lo_block_external": True, "lo_max_active_min": 0,
            "standardize_bin_ext": False, "max_workers": 2, "lo_batch_size": 5}
    og, os_ = settings.get_config, settings.set_config
    settings.get_config = lambda k, d=None: over[k] if k in over else og(k, d)
    settings.set_config = lambda k, v: None
    old_active = fid._active
    fid._active = _RtfIdentifier()
    logs: list = []
    try:
        class Op(BlobConvertOperation):
            _LO_BATCH_IDLE = 3
        op = Op()
        op.params.update({"max_workers": 2, "lo_batch_size": 5, "lo_timeout": 4})
        stats = {"detected": 0, "converted": 0, "kept": 0, "failed": 0,
                 "xml_updated": 0, "inline_extracted": 0, "missing_blob_refs": 0}
        err = ConversionErrorLogger(None, "T")
        t0 = time.monotonic()
        op._convert_all(
            rels, ext_dir, stats, lambda m, lvl="info": logs.append(m), lambda *a, **k: None,
            fake, threading.Event(), threading.Event(),
            csv_log=None, xml_type_hints=None, err_log=err,
            conversion_registry={}, creg_lock=threading.Lock(), total_phases=5)
        el = time.monotonic() - t0
    finally:
        settings.get_config, settings.set_config = og, os_
        fid._active = old_active

    text = "\n".join(logs)
    calls = [ln.split(" ", 1) for ln in (work / "kall.log").read_text("utf-8").splitlines()]

    def attempts(stem: str) -> list:
        return [int(n) for n, name in calls if f"_{stem}." in name]

    names = sorted(p.name for p in lob.iterdir())
    pdfs = [n for n in names if n.endswith(".pdf")]
    _ok(stats["converted"] == 8 and stats["failed"] == 2,
        f"8 konvertert, 2 feilet på {el:.0f} s ({stats['converted']}/{stats['failed']}) — {names}")
    _ok(len(pdfs) == 8 and "record100.rtf.pdf" in pdfs and "record400.rtf.pdf" in pdfs,
        "fila som arbeidet lenge og den store fila er konvertert")
    _ok(attempts("record100") and len(attempts("record100")) == 1 and attempts("record100")[0] > 1,
        f"fila som arbeidet 9 s (grense 3 s) ble ferdig i batchen sin — ett forsøk {attempts('record100')}")
    _ok(attempts("record400") == [1],
        f"den store fila ble holdt utenfor batchene og kjørt én gang, alene {attempts('record400')}")
    h = attempts("record200")
    _ok(len(h) == 2 and h[0] > 1 and h[1] == 1,
        f"fila LibreOffice sto stille på: én gang i batchen, så alene — ikke halvering rundt den {h}")
    _ok("record200.bin: LibreOffice sto stille på denne fila — kjøres alene til slutt" in text,
        "loggen sier hvilken fil som settes til side")
    _ok("stor(e) fil(er) (fra 1 MB) konverteres nå én per LibreOffice" in text
        and "Store filer: 1/1 konvertert" in text and "Kjørt alene: 0/1 konvertert" in text,
        "loggen oppsummerer rundene for store filer og filer kjørt alene")
    _ok("Lenket innhold" in text and "hentes ikke" in text, "loggen sier at lenket innhold ikke hentes")
    ent = {Path(e["fil"]).name: e for e in err.summary()["entries"]}
    hang = next((e for n, e in ent.items() if "record200" in n), None)
    fail = next((e for n, e in ent.items() if "record300" in n), None)
    _ok(hang is not None and hang["kategori"] == "tidsavbrudd"
        and "LibreOffice sto stille" in hang["arsak"] and "Filstørrelse" in hang["arsak"],
        f"hengende fil: kategori Tidsavbrudd — {hang and hang['arsak']}")
    _ok(fail is not None and fail["kategori"] == "konverteringsfeil",
        f"fil uten PDF: fortsatt Konverteringsfeil — {fail and fail['arsak']}")
    _ok(not any(p.name.startswith("siard_lo_") for p in work.iterdir()),
        "arbeidsmappa for LibreOffice er ryddet")


# ── 6. Ekte LibreOffice ──────────────────────────────────────────────────────

_CT = ('<?xml version="1.0" encoding="UTF-8"?>'
       '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
       '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
       '<Default Extension="xml" ContentType="application/xml"/>'
       '<Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-'
       'officedocument.wordprocessingml.document.main+xml"/></Types>')
_RELS = ('<?xml version="1.0" encoding="UTF-8"?>'
         '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
         '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/'
         'relationships/officeDocument" Target="word/document.xml"/></Relationships>')
_DOC = ('<?xml version="1.0" encoding="UTF-8"?>'
        '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships" '
        'xmlns:wp="http://schemas.openxmlformats.org/drawingml/2006/wordprocessingDrawing" '
        'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main" '
        'xmlns:pic="http://schemas.openxmlformats.org/drawingml/2006/picture">'
        '<w:body><w:p><w:r><w:t>Syntetisk testdokument</w:t></w:r></w:p>'
        '<w:p><w:r><w:drawing><wp:inline><wp:extent cx="952500" cy="952500"/>'
        '<wp:docPr id="1" name="Bilde 1"/>'
        '<a:graphic><a:graphicData uri="http://schemas.openxmlformats.org/drawingml/2006/picture">'
        '<pic:pic><pic:nvPicPr><pic:cNvPr id="1" name="logo.png"/><pic:cNvPicPr/></pic:nvPicPr>'
        '<pic:blipFill><a:blip r:link="rId5"/><a:stretch><a:fillRect/></a:stretch></pic:blipFill>'
        '<pic:spPr><a:xfrm><a:off x="0" y="0"/><a:ext cx="952500" cy="952500"/></a:xfrm>'
        '<a:prstGeom prst="rect"><a:avLst/></a:prstGeom></pic:spPr></pic:pic>'
        '</a:graphicData></a:graphic></wp:inline></w:drawing></w:r></w:p></w:body></w:document>')


def _linked_docx(path: Path, target: str) -> None:
    rel = ('<?xml version="1.0" encoding="UTF-8"?>'
           '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
           '<Relationship Id="rId5" Type="http://schemas.openxmlformats.org/officeDocument/2006/'
           f'relationships/image" Target="{target}" TargetMode="External"/></Relationships>')
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("[Content_Types].xml", _CT)
        z.writestr("_rels/.rels", _RELS)
        z.writestr("word/document.xml", _DOC)
        z.writestr("word/_rels/document.xml.rels", rel)


def test_real_libreoffice(tmp: Path) -> None:
    print("test_real_libreoffice")
    from siard_workflow.core.libreoffice import find_libreoffice
    lo = find_libreoffice("")
    if not lo or W._psutil() is None:
        print("  (LibreOffice eller psutil mangler — hoppet over)")
        return
    work = tmp / "lo"
    work.mkdir()
    lis = _Listener()
    orig_block, orig_reuse = R.block_external, R.profile_reuse_ok
    R.profile_reuse_ok = lambda: True          # ikke rør økt-/config-tilstand
    try:
        src = work / "lenket.docx"
        _linked_docx(src, f"http://127.0.0.1:{lis.port}/logo.png")

        # Blokkert (standard): ingen oppslag, vanlig tid — også for .doc
        R.block_external = lambda: True
        t0 = time.monotonic()
        ok, err = R.convert(lo, src, work / "o1", "pdf", work / "p1", 60)
        _ok(ok and lis.hits == 0, f".docx med lenket bilde, blokkert: konvertert uten oppslag "
                                  f"({time.monotonic() - t0:.0f} s) {err}")
        ok, err = R.convert(lo, src, work, "doc:MS Word 97", work / "p2", 60)
        doc = work / "lenket.doc"
        _ok(ok and doc.exists(), f"laget .doc med samme lenke {err}")
        t0 = time.monotonic()
        ok, err = R.convert(lo, doc, work / "o3", "pdf", work / "p3", 60)
        _ok(ok and lis.hits == 0, f".doc med lenket bilde, blokkert: konvertert uten oppslag "
                                  f"({time.monotonic() - t0:.0f} s) {err}")

        # Tillatt: .doc henger på serveren som ikke svarer → avbrutt med årsak
        R.block_external = lambda: False
        t0 = time.monotonic()
        ok, err = R.convert(lo, doc, work / "o4", "pdf", work / "p4", 15)
        el = time.monotonic() - t0
        _ok(not ok and lis.hits >= 1 and err.startswith("Tidsavbrudd")
            and f"ekstern server 127.0.0.1:{lis.port} (tilkoblet, men får ikke svar)" in err,
            f".doc med lenket bilde, tillatt: henger, avbrutt etter {el:.0f} s — {err}")
    finally:
        R.block_external, R.profile_reuse_ok = orig_block, orig_reuse
        lis.close()


def main() -> None:
    cfg = _ROOT / "config.json"
    before = hashlib.md5(cfg.read_bytes()).hexdigest() if cfg.exists() else ""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        test_activity_watch()
        test_watch_process()
        test_real_processes()
        test_network_policy(tmp)
        test_batch_conversion(tmp)
        test_real_libreoffice(tmp)
    after = hashlib.md5(cfg.read_bytes()).hexdigest() if cfg.exists() else ""
    _ok(before == after, "config.json er urørt av testene")
    print(f"\nAlle tester OK ({_N[0]} kontroller)")
    sys.stdout.flush()
    os._exit(0)


if __name__ == "__main__":
    main()
