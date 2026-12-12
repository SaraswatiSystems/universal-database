"""Single-writer lock on a file-storage data directory.

Uses an OS advisory lock on ``<data_dir>/.lock`` (flock on POSIX, msvcrt on
Windows). flock locks belong to the open file description, so a second open
in the same process conflicts too (unlike POSIX record locks). The PID written
into the file is diagnostic only; the kernel lock is the source of truth and is
dropped automatically if the holder dies.
"""
import os
import threading
from typing import Dict, Optional

try:
    import fcntl  # type: ignore
    _HAVE_FCNTL = True
except ImportError:  # pragma: no cover - Windows
    import msvcrt  # type: ignore
    _HAVE_FCNTL = False

LOCK_FILENAME = ".lock"


class DataDirLockedError(RuntimeError):
    """Raised when a data directory is already open by another engine."""


_held: Dict[str, "DirLock"] = {}
_held_guard = threading.Lock()


def _lock_fd(fd: int) -> None:
    if _HAVE_FCNTL:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    else:  # pragma: no cover
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)


def _unlock_fd(fd: int) -> None:
    try:
        if _HAVE_FCNTL:
            fcntl.flock(fd, fcntl.LOCK_UN)
        else:  # pragma: no cover
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
    except OSError:
        pass


class DirLock:
    """Handle for a held data-directory lock."""

    def __init__(self, path: str, key: str, fd: int) -> None:
        self.path = path
        self._key = key
        self._fd: Optional[int] = fd
        self.stolen = False
        # flock belongs to the open file description, which a fork() shares: a child
        # must never LOCK_UN it (that would drop the parent's lock), only close its fd.
        self._owner_pid = os.getpid()

    @property
    def held(self) -> bool:
        """True while this handle still owns the lock."""
        return self._fd is not None and not self.stolen

    def release(self) -> None:
        """Unlock and close. Idempotent; a no-op once stolen. Keeps the .lock file."""
        with _held_guard:
            if self._fd is None or self.stolen:
                return
            fd, self._fd = self._fd, None
            if os.getpid() == self._owner_pid:
                _unlock_fd(fd)
            os.close(fd)
            if _held.get(self._key) is self:
                del _held[self._key]


def _read_pid(fd: int) -> str:
    try:
        os.lseek(fd, 0, os.SEEK_SET)
        return os.read(fd, 64).decode("ascii", "replace").strip() or "unknown"
    except OSError:
        return "unknown"


def acquire_dir_lock(data_dir: str, takeover: bool = False) -> DirLock:
    """Take the exclusive single-writer lock on ``data_dir``.

    Args:
        data_dir: Directory to lock (created if missing).
        takeover: If this process already holds the dir (e.g. a test simulating
            a crash by abandoning an engine), steal it from the old handle.

    Raises:
        DataDirLockedError: if another engine (any process) holds the dir.
    """
    os.makedirs(data_dir, exist_ok=True)
    key = os.path.realpath(data_dir)
    lock_path = os.path.join(data_dir, LOCK_FILENAME)
    with _held_guard:
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            _lock_fd(fd)
        except OSError:
            old = _held.get(key)
            if takeover and old is not None and old._fd is not None:
                old_fd, old._fd = old._fd, None
                old.stolen = True
                del _held[key]
                _unlock_fd(old_fd)
                os.close(old_fd)
                try:
                    _lock_fd(fd)
                except OSError:
                    os.close(fd)
                    raise DataDirLockedError(
                        f"data_dir {data_dir!r} could not be taken over") from None
            else:
                pid = _read_pid(fd)
                os.close(fd)
                raise DataDirLockedError(
                    f"data_dir {data_dir!r} is already open by another DatabaseEngine "
                    f"(pid {pid}); close() it first") from None
        try:
            os.ftruncate(fd, 0)
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, f"{os.getpid()}\n".encode("ascii"))
        except OSError:
            pass
        lock = DirLock(data_dir, key, fd)
        _held[key] = lock
        return lock
