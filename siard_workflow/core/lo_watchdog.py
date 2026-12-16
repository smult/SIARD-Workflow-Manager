"""siard_workflow/core/lo_watchdog.py

Aktivitetsvakt for LibreOffice: skiller «arbeider» fra «henger».

Bakgrunn (des. 2026, Visma Profil): fem Word-dokumenter på 67–88 MB (flettede
massebrev, ca. 2 400 sider) ble avbrutt som «Ingen aktivitet på 180 s». Den
gamle vaktposten så bare etter NY PDF. LibreOffice arbeidet hele tiden (én
kjerne på 100 %) og ble ferdig etter 756 s da fila fikk kjøre alene.

Regelen her: LibreOffice avbrytes bare når den står stille — verken ny utfil,
CPU-bruk eller lesing/skriving — lenger enn `idle_limit`. En prosess som
arbeider, får fortsette (valgfritt tak: `ceiling`, 0 = ingen grense).

Eksterne oppslag (målt 2026-12-16 med LibreOffice 26.2 og syntetiske filer):
lenkede bilder hentes under konvertering. En server som tar imot forbindelsen,
men aldri svarer, holdt et .doc hengende på ubestemt tid; en filserver-adresse
som ikke svarer (UNC), kostet 47 s per lenke. Slike ventetider gjenkjennes her:
LibreOffice sine egne forbindelser (HTTP/HTTPS/FTP) leses per prosess, mens
filserver-oppslag (SMB) går via Windows selv (pid 4) og bare kan vises som et
hint. Selve blokkeringen av oppslag ligger i lo_runner.prepare_profile().
"""
from __future__ import annotations

import time
from typing import Callable, NamedTuple

CPU_SHARE = 0.05            # andel av én kjerne som regnes som arbeid
IO_BYTES = 256 * 1024       # lest+skrevet per måling som regnes som arbeid
SAMPLE_EVERY = 1.0          # sekunder mellom målinger
POLL = 0.25                 # sekunder mellom hver sjekk av prosess/utfiler
NET_AFTER = 4.0             # stille så lenge før nettforbindelser leses
NOTE_FIRST = 120.0          # «arbeider fortsatt» første gang etter så lenge
NOTE_EVERY = 300.0          # … og deretter så ofte
_SMB_PORTS = (445, 139)


def _psutil():
    try:
        import psutil  # type: ignore
        return psutil
    except Exception:
        return None


class Sample(NamedTuple):
    cpu: float              # CPU-sekunder (bruker + system) i prosesstreet
    io: int                 # byte lest + skrevet
    rss: int                # minne i bruk
    conns: tuple = ()       # ((endepunkt, tilstand), …) prosesstreets egne


class TreeSampler:
    """CPU-tid, I/O, minne og nettforbindelser for en prosess med barn
    (soffice.exe → soffice.bin). Uten psutil: `available` er False."""

    def __init__(self, proc, ignore_ports: "tuple[int, ...]" = ()):
        self._ps = _psutil()
        self._root = None
        self._kids: list = []
        self._n = 0
        self._ignore = set(ignore_ports)
        if self._ps is not None:
            try:
                self._root = self._ps.Process(proc.pid)
            except Exception:
                self._root = None

    @property
    def available(self) -> bool:
        return self._root is not None

    def _procs(self) -> list:
        # Barna leses på nytt til de finnes, deretter hver femte måling
        if not self._kids or self._n % 5 == 0:
            try:
                self._kids = self._root.children(recursive=True)
            except Exception:
                self._kids = []
        self._n += 1
        return [self._root] + self._kids

    def sample(self, with_conns: bool = False) -> "Sample | None":
        if self._root is None:
            return None
        cpu, io, rss, conns, seen = 0.0, 0, 0, [], False
        for p in self._procs():
            try:
                ct = p.cpu_times()
                cpu += ct.user + ct.system
                seen = True
                try:
                    c = p.io_counters()
                    io += c.read_bytes + c.write_bytes
                except Exception:
                    pass
                try:
                    rss += p.memory_info().rss
                except Exception:
                    pass
                if with_conns:
                    conns.extend(self._conns(p))
            except Exception:
                continue            # prosessen er avsluttet
        if not seen:
            return None
        return Sample(cpu, io, rss, tuple(conns))

    def _conns(self, p) -> list:
        fn = getattr(p, "net_connections", None) or getattr(p, "connections", None)
        out = []
        try:
            for c in fn(kind="inet"):
                if not c.raddr:
                    continue
                port = getattr(c.raddr, "port", None)
                if port in self._ignore:
                    continue
                out.append((f"{c.raddr.ip}:{port}", str(c.status)))
        except Exception:
            pass
        return out

    def pending_file_servers(self) -> "list[str]":
        """Filserver-adresser Windows forsøker å nå akkurat nå (SMB, ubesvart).
        Gjelder hele maskinen — kan ikke knyttes til én LibreOffice-prosess."""
        ps = self._ps
        if ps is None:
            return []
        out = []
        try:
            for c in ps.net_connections(kind="tcp"):
                if (c.status == "SYN_SENT" and c.raddr
                        and getattr(c.raddr, "port", None) in _SMB_PORTS
                        and c.pid in (0, 4, None)):
                    if c.raddr.ip not in out:
                        out.append(c.raddr.ip)
        except Exception:
            pass
        return out


def fmt_duration(seconds: float) -> str:
    s = int(max(0, seconds))
    if s < 120:
        return f"{s} s"
    m = s // 60
    if m < 120:
        return f"{m} min"
    return f"{m // 60} t {m % 60} min"


def _conn_text(status: str) -> str:
    if status == "SYN_SENT":
        return "får ikke kontakt"
    if status == "ESTABLISHED":
        return "tilkoblet, men får ikke svar"
    return status.lower()


class ActivityWatch:
    """Tilstanden i vakten — ren logikk (testbar uten prosesser).

    feed() får en måling, output() meldes ved ny utfil. expired() svarer
    "" (fortsett), "idle" (stått stille for lenge), "ceiling" (taket nådd)
    eller "deadline" (ingen målinger tilgjengelig og den gamle fristen ute).
    """

    def __init__(self, idle_limit: float, *, now: float, ceiling: float = 0,
                 grace: float = 15, legacy_deadline: "float | None" = None):
        self.idle_limit = float(idle_limit)
        self.ceiling = float(ceiling or 0)
        self.grace = float(grace)
        self.legacy_deadline = legacy_deadline
        self.start = now
        self.last_activity = now
        self.last_output = now
        self.measured = False           # har vi noen gang fått en måling?
        self.counts_outputs = False     # telles utfiler (PDF) for denne kjøringen?
        self.busy = False               # arbeidet prosessen ved siste måling?
        self.cpu = 0.0
        self.rss = 0
        self._prev: "tuple[float, Sample] | None" = None
        self.waiting: dict = {}         # endepunkt → tilstand (egne forbindelser)
        self.file_servers: list = []    # SMB-hint (hele maskinen)

    # ── inndata ──────────────────────────────────────────────────────────────
    def output(self, now: float) -> None:
        self.last_output = now
        self.last_activity = now

    def feed(self, now: float, sample: "Sample | None") -> bool:
        """Registrer en måling. True når prosessen arbeidet siden forrige."""
        if sample is None:
            self.busy = False
            return False
        self.measured = True
        self.cpu, self.rss = sample.cpu, sample.rss
        busy = False
        if self._prev is not None:
            t0, s0 = self._prev
            dt = max(now - t0, 1e-6)
            busy = ((sample.cpu - s0.cpu) >= CPU_SHARE * dt
                    or (sample.io - s0.io) >= IO_BYTES)
        self._prev = (now, sample)
        self.busy = busy
        if busy:
            self.last_activity = now
            self.waiting.clear()
            self.file_servers = []
        else:
            for endpoint, status in sample.conns:
                self.waiting[endpoint] = status
        return busy

    def note_file_servers(self, hosts: "list[str]") -> None:
        for h in hosts:
            if h not in self.file_servers:
                self.file_servers.append(h)

    # ── utdata ───────────────────────────────────────────────────────────────
    def idle(self, now: float) -> float:
        return now - self.last_activity

    def expired(self, now: float) -> str:
        elapsed = now - self.start
        if not self.measured:
            # Ingen målinger (psutil mangler): gammel oppførsel
            if self.legacy_deadline is not None and elapsed >= self.legacy_deadline:
                return "deadline"
        if self.ceiling and elapsed >= self.ceiling:
            return "ceiling"
        if elapsed >= self.grace and self.idle(now) >= self.idle_limit:
            return "idle"
        return ""

    def waiting_text(self) -> str:
        parts = [f"ekstern server {ep} ({_conn_text(st)})"
                 for ep, st in self.waiting.items()]
        if self.file_servers and not parts:
            parts.append("trolig filserver " + ", ".join(self.file_servers)
                         + " (Windows får ikke kontakt)")
        return " og ".join(parts)

    def message(self, reason: str, now: float) -> str:
        """Årsakstekst for feiloversikten. Starter alltid med «Tidsavbrudd»."""
        if reason == "ceiling":
            return (f"Tidsavbrudd: LibreOffice arbeidet fortsatt etter "
                    f"{fmt_duration(now - self.start)} (taket «Maks tid per fil») "
                    f"— avbrutt")
        if reason == "deadline":
            return f"Tidsavbrudd (>{int(self.legacy_deadline or 0)}s)"
        what = ", ".join(
            (["ingen CPU-bruk"] if self.measured else [])
            + (["ingen ny PDF"] if self.counts_outputs or not self.measured else []))
        msg = (f"Tidsavbrudd: LibreOffice sto stille i {int(self.idle(now))} s "
               f"({what}) — avbrutt")
        wt = self.waiting_text()
        if wt:
            msg += f". Ventet på {wt}"
        return msg


class WatchResult(NamedTuple):
    status: str             # exited | idle | ceiling | deadline | stopped
    message: str            # tom ved exited
    elapsed: float
    cpu: float
    waiting: str            # hva LibreOffice ventet på (tom hvis ukjent)

    @property
    def aborted(self) -> bool:
        return self.status != "exited"


def watch_process(proc, *, idle_limit: float,
                  count_outputs: "Callable[[], int] | None" = None,
                  ceiling: float = 0, grace: float = 15,
                  legacy_deadline: "float | None" = None,
                  stop: "Callable[[], bool] | None" = None,
                  note: "Callable[[str, str], None] | None" = None,
                  touch: "Callable[[], None] | None" = None,
                  tag: str = "", sampler=None,
                  ignore_ports: "tuple[int, ...]" = (),
                  clock=time.monotonic, sleep=time.sleep) -> WatchResult:
    """
    Vent på `proc` til den er ferdig — eller til den har stått stille for
    lenge. Dreper IKKE prosessen; det gjør den som kaller.

    count_outputs: antall utfiler så langt (ny utfil = aktivitet).
    stop:          True → returner «stopped» (brukeren stoppet kjøringen).
    note(msg, nivå): logglinjer («arbeider fortsatt», «venter på server»).
    touch():       kalles ved aktivitet (livstegn til hjerteslag-tråden).
    """
    if sampler is None:
        sampler = TreeSampler(proc, ignore_ports)
    t0 = clock()
    st = ActivityWatch(idle_limit, now=t0, ceiling=ceiling, grace=grace,
                       legacy_deadline=legacy_deadline)
    st.counts_outputs = count_outputs is not None
    n_out = count_outputs() if count_outputs else 0
    next_sample = t0
    next_note = t0 + NOTE_FIRST
    told: set = set()
    label = f"{tag}: " if tag else ""

    def result(status: str, msg: str = "") -> WatchResult:
        return WatchResult(status, msg, clock() - t0, st.cpu, st.waiting_text())

    while True:
        if proc.poll() is not None:
            return result("exited")
        if stop is not None and stop():
            return result("stopped", "Stoppet av bruker")
        sleep(POLL)
        now = clock()

        if count_outputs:
            n = count_outputs()
            if n != n_out:
                n_out = n
                st.output(now)
                next_note = now + NOTE_FIRST
                if touch:
                    touch()

        if now >= next_sample:
            next_sample = now + SAMPLE_EVERY
            quiet = st.idle(now) >= NET_AFTER
            busy = st.feed(now, sampler.sample(with_conns=quiet)
                           if sampler.available else None)
            if busy and touch:
                touch()
            if quiet and not busy and st.measured and not st.waiting:
                st.note_file_servers(sampler.pending_file_servers())
            if note:
                for ep, status in list(st.waiting.items()):
                    if ep not in told:
                        told.add(ep)
                        note(f"  [VAKTPOST] {label}LibreOffice venter på ekstern "
                             f"server {ep} ({_conn_text(status)})", "warn")
                for host in st.file_servers:
                    if host not in told:
                        told.add(host)
                        note(f"  [VAKTPOST] {label}LibreOffice står stille mens "
                             f"Windows forsøker å nå filserver {host} — trolig en "
                             f"lenke i dokumentet", "warn")
                if busy and now >= next_note:
                    next_note = now + NOTE_EVERY
                    mem = (", minne " + f"{st.rss / 1024 ** 3:.1f}".replace(".", ",")
                           + " GB") if st.rss else ""
                    since = (f"{fmt_duration(now - st.last_output)} uten ny PDF"
                             if st.counts_outputs
                             else f"{fmt_duration(now - st.start)} siden start")
                    note(f"  [VAKTPOST] {label}LibreOffice arbeider fortsatt — "
                         f"{since} (CPU-tid {fmt_duration(st.cpu)}{mem}). Venter.",
                         "info")

        reason = st.expired(now)
        if reason:
            return result(reason, st.message(reason, now))
