"""siard_workflow/core/atomic_write.py

Bytt inn en fil i ett trinn.

Innholdet skrives til en midlertidig fil i SAMME mappe og får riktig navn først
når alt er skrevet. Blir programmet avbrutt underveis (krasj, strømbrudd, full
disk), står den gamle fila urørt — den kan aldri bli liggende halvskrevet.
"""
from __future__ import annotations

import os
import time
from pathlib import Path

TMP_SUFFIX = ".tmp_write"


def replace_file(tmp, dst, tries: int = 5) -> None:
    """os.replace med noen nye forsøk — antivirus/indeksering kan holde målfila
    åpen et øyeblikk på Windows."""
    for i in range(tries):
        try:
            os.replace(tmp, dst)
            return
        except PermissionError:
            if i == tries - 1:
                raise
            time.sleep(0.2 * (i + 1))


class AtomicFile:
    """
    Skriv en fil bit for bit og bytt den inn i ett trinn:

        with AtomicFile(path) as out:
            with open(path, "rb") as src:      # lukkes før innbyttingen
                for line in src:
                    out.write(line)
            out.commit = changed               # False → originalen står urørt

    Feiler noe underveis, eller settes commit til False, slettes den
    midlertidige fila og originalen står som den var.
    """

    def __init__(self, path):
        self.path = Path(path)
        self.tmp = self.path.with_name(self.path.name + TMP_SUFFIX)
        self.commit = True
        self._f = None

    def __enter__(self) -> "AtomicFile":
        self._f = open(self.tmp, "wb")
        return self

    def write(self, data: bytes) -> None:
        self._f.write(data)

    def __exit__(self, exc_type, exc, tb) -> bool:
        keep = exc_type is None and self.commit
        try:
            try:
                if keep:
                    self._f.flush()
                    os.fsync(self._f.fileno())
            finally:
                self._f.close()
            if keep:
                replace_file(self.tmp, self.path)
        except BaseException:
            keep = False
            raise
        finally:
            if not keep:
                try:
                    self.tmp.unlink()
                except OSError:
                    pass
        return False


def write_bytes_atomic(path, data: bytes) -> None:
    """Som Path.write_bytes, men den gamle fila står hel til den nye er ferdig."""
    path = Path(path)
    tmp = path.with_name(path.name + TMP_SUFFIX)
    try:
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        replace_file(tmp, path)
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise
