"""siard_workflow/core/xml_stream.py

Les og endre store tableX.xml i biter — uten å ha hele fila i minnet.

En tabellfil kan være mange GB. Å lese den inn med read_bytes() krever like mye
ledig minne som fila er stor, og når det ikke finnes, ble tabellen tidligere
hoppet over. Funksjonene her går gjennom fila i biter på noen MB, så
minnebruken er den samme uansett filstørrelse.

Bitene overlapper akkurat så mye at et treff som ligger over en bitgrense
fortsatt blir funnet — resultatet er det samme som et søk over hele fila.
"""
from __future__ import annotations

import re
from pathlib import Path

from siard_workflow.core.atomic_write import AtomicFile

CHUNK_SIZE = 4 * 1024 * 1024

# Samme mønster som ble brukt over hele fila tidligere
FILE_REF_RE = re.compile(rb'file=["\']([^"\']+)["\']')
_FILE_REF_PARTS_RE = re.compile(rb'(file=["\'])([^"\']+)(["\'])')

# Starten på en file=-attributt som ikke er avsluttet før bufferen tar slutt:
# «file="content/sch», «file=» eller bare «fil». Leftmost-treffet er første
# sted søket over hele fila ville ha fortsatt fra.
_OPEN_REF_RE = re.compile(rb'(?:file=(?:["\'][^"\']*)?|file|fil|fi|f)\Z')

# Så mye av slutten på en bit kan høre til en attributt som fortsetter i neste.
# En filreferanse er aldri i nærheten av så lang; grensen gjør at en verdi uten
# avsluttende anførselstegn (ødelagt fil) ikke får bufferen til å vokse, og at
# bare slutten av hver bit må undersøkes.
_MAX_CARRY = 64 * 1024


def normalize_ref(ref_bytes: bytes) -> str:
    """file=-verdien som tekst med «/» som skilletegn."""
    return ref_bytes.decode("utf-8", errors="replace").replace("\\", "/")


def _split_buffer(buf: bytes, end: int) -> int:
    """
    Hvor bufferen skal deles etter at alle hele treff (til og med `end`) er
    behandlet: alt før returverdien er ferdig, resten tas med til neste bit.
    """
    m = _OPEN_REF_RE.search(buf, max(end, len(buf) - _MAX_CARRY))
    return len(buf) if m is None else m.start()


def iter_file_refs(path, chunk_size: int = CHUNK_SIZE):
    """
    Gi verdien (bytes) i hver file="…"-attributt, i den rekkefølgen de står i
    fila. Samme treff som FILE_REF_RE.findall over hele filinnholdet.
    """
    carry = b""
    with open(path, "rb") as f:
        while True:
            block = f.read(chunk_size)
            if not block:
                break
            buf = carry + block if carry else block
            end = 0
            for m in FILE_REF_RE.finditer(buf):
                yield m.group(1)
                end = m.end()
            carry = buf[_split_buffer(buf, end):]


def contains_ci(path, needle: bytes, chunk_size: int = CHUNK_SIZE) -> bool:
    """
    True når fila inneholder `needle`, uavhengig av store og små bokstaver
    (ASCII) — som `needle.lower() in data.lower()`, men uten kopi av hele fila.
    """
    needle = needle.lower()
    if not needle:
        return True
    keep = len(needle) - 1
    tail = b""
    with open(path, "rb") as f:
        while True:
            block = f.read(chunk_size)
            if not block:
                return False
            buf = (tail + block).lower()
            if needle in buf:
                return True
            tail = buf[-keep:] if keep else b""


_ASCII_COMPATIBLE_RE = re.compile(
    rb'(?:utf-?8|us-ascii|ascii|iso-8859-\d+|latin-?1|windows-125\d|cp125\d)\Z',
    re.IGNORECASE)
_XML_ENCODING_RE = re.compile(rb'<\?xml[^>]*?encoding\s*=\s*["\']([^"\']+)["\']')


def is_ascii_compatible(head: bytes) -> bool:
    """
    True når starten av en XML-fil viser en tegnkoding der ASCII-tegn står som
    seg selv (UTF-8, ISO-8859-x, Windows-125x). Bare da finner et bytesøk det
    samme som en XML-parser — UTF-16 og UTF-32 har null-byte mellom tegnene.
    """
    if b"\x00" in head[:256] or head[:2] in (b"\xff\xfe", b"\xfe\xff"):
        return False
    m = _XML_ENCODING_RE.search(head[:512])
    return m is None or _ASCII_COMPATIBLE_RE.match(m.group(1).strip()) is not None


def may_contain(source, needles=(), gates=(), start_tag_re=None,
                accept_tag=None, chunk_size: int = CHUNK_SIZE, tick=None) -> bool:
    """
    Rask grovsortering: kan `source` (sti eller bytes) inneholde noe av det vi
    leter etter? Svaret False er sikkert; True betyr «kanskje — undersøk
    nøyere». Innholdet leses i biter og sammenlignes med små bokstaver.

      needles        delstrenger (små bokstaver); ett treff gir True
      gates          valgfritt: delstrenger som alltid finnes der en av
                     `needles` finnes. Uten treff på noen av dem hoppes resten
                     av søket over for biten (raskere)
      start_tag_re   valgfritt: mønster for starten av en starttagg («<c5»),
                     skrevet med små bokstaver
      accept_tag     får hele starttaggen slik den står i fila (til og med
                     «>») og svarer True når den teller som treff. Uten
                     funksjonen teller alle

    Fil i en tegnkoding der bytesøk ikke er til å stole på gir True. Det samme
    gjør en starttagg som ikke blir avsluttet innen rimelig lengde.
    `tick(posisjon)` kalles for hver bit.
    """
    needles = tuple(n.lower() for n in needles if n)
    gates = tuple(g.lower() for g in gates if g)
    keep = max([len(n) for n in needles] + [1]) - 1
    if start_tag_re is not None:
        # Starten på en tagg («<c12») kan være delt mellom to biter
        keep = max(keep, 63)
    is_path = not isinstance(source, (bytes, bytearray, memoryview))
    f = open(source, "rb") if is_path else None
    view = None if is_path else memoryview(source)
    pos = 0
    tail = b""
    first = True
    try:
        while True:
            if is_path:
                block = f.read(chunk_size)
            else:
                block = bytes(view[pos:pos + chunk_size])
            if not block:
                return False
            pos += len(block)
            if first:
                first = False
                if not is_ascii_compatible(block):
                    return True
            raw = tail + block if tail else block
            buf = raw.lower()
            if needles and (not gates or any(g in buf for g in gates)):
                if any(n in buf for n in needles):
                    return True
            cut = len(buf) - keep
            if start_tag_re is not None:
                for m in start_tag_re.finditer(buf):
                    gt = buf.find(b">", m.end())
                    if gt < 0:
                        # Taggen fortsetter i neste bit — ta den med derfra
                        if len(buf) - m.start() > _MAX_CARRY:
                            return True
                        cut = min(cut, m.start())
                        break
                    if accept_tag is None or accept_tag(raw[m.start():gt + 1]):
                        return True
            tail = raw[max(0, cut):]
            if tick is not None:
                tick(pos)
    finally:
        if f is not None:
            f.close()


def iter_line_blocks(src, chunk_size: int = CHUNK_SIZE):
    """
    Gi innholdet i `src` (åpen binærfil) som biter av HELE linjer: hver bit
    slutter på et linjeskift, bortsett fra den siste når fila ikke gjør det.
    Bitene satt sammen er nøyaktig filinnholdet.

    En linje som er lengre enn `chunk_size` kommer i én bit — som når fila
    leses linje for linje.
    """
    pending: list = []          # starten på en linje som ikke er ferdig ennå
    while True:
        block = src.read(chunk_size)
        if not block:
            break
        nl = block.rfind(b"\n")
        if nl < 0:
            pending.append(block)
            continue
        if nl == len(block) - 1:
            head, rest = block, b""
        else:
            head, rest = block[:nl + 1], block[nl + 1:]
        if pending:
            pending.append(head)
            head = b"".join(pending)
            pending = []
        if rest:
            pending.append(rest)
        yield head
    if pending:
        yield b"".join(pending)


def lines_with(buf: bytes, needles):
    """
    (start, slutt) for hver linje i `buf` som inneholder minst én av
    `needles` — i stigende rekkefølge, hver linje én gang. `slutt` er rett
    etter linjeskiftet (eller slutten av `buf`).

    Samme linjer som `any(n in linje for n in needles)` gir når `buf` leses
    linje for linje, men linjene uten treff blir aldri tatt ut: søket går i
    bytesøkets fart, ikke i Python-løkkas.
    """
    nxt = [buf.find(n) for n in needles]
    while True:
        p = -1
        for q in nxt:
            if q >= 0 and (p < 0 or q < p):
                p = q
        if p < 0:
            return
        ls = buf.rfind(b"\n", 0, p) + 1
        le = buf.find(b"\n", p)
        le = len(buf) if le < 0 else le + 1
        yield ls, le
        nxt = [buf.find(n, le) if 0 <= q < le else q
               for n, q in zip(needles, nxt)]


def has_any_file_ref(path, mapping: dict, chunk_size: int = CHUNK_SIZE) -> bool:
    """True når minst én file=-verdi i fila er en nøkkel i `mapping`."""
    for ref_b in iter_file_refs(path, chunk_size):
        if normalize_ref(ref_b) in mapping:
            return True
    return False


def replace_file_refs(path, mapping: dict, chunk_size: int = CHUNK_SIZE) -> dict:
    """
    Bytt ut file=-verdier som er nøkler i `mapping` ({gammel: ny}) med den nye
    verdien. Fila skrives på nytt i biter og byttes inn i ett trinn; den røres
    ikke når ingen verdier treffer.

    Returnerer {gammel: antall} for verdiene som ble byttet.
    """
    path = Path(path)
    if not mapping or not has_any_file_ref(path, mapping, chunk_size):
        return {}

    replaced: dict = {}

    def swap(m):
        key = normalize_ref(m.group(2))
        new = mapping.get(key)
        if new is None:
            return m.group(0)
        replaced[key] = replaced.get(key, 0) + 1
        return m.group(1) + new.encode("utf-8") + m.group(3)

    with AtomicFile(path) as out:
        with open(path, "rb") as src:
            carry = b""
            while True:
                block = src.read(chunk_size)
                if not block:
                    break
                buf = carry + block if carry else block
                end = 0
                for m in _FILE_REF_PARTS_RE.finditer(buf):
                    end = m.end()
                cut = _split_buffer(buf, end)
                out.write(_FILE_REF_PARTS_RE.sub(swap, buf[:cut]))
                carry = buf[cut:]
            if carry:
                out.write(carry)
        out.commit = bool(replaced)
    return replaced
