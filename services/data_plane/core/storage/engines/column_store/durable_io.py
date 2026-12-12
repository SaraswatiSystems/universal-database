"""Crash-safe file replacement and append-only record logs shared by the column-store and time-series engines."""

import json
import os
import re
import struct
import uuid
import zlib
import base64 as _b64
import datetime as _dt
from typing import Any, BinaryIO, List, Optional, Tuple


def fsync_dir(path: str) -> None:
    """fsync a directory so a rename inside it is durable (best effort on non-POSIX)."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def fsync_dir_strict(path: str) -> None:
    """fsync a directory, propagating any ``OSError`` (AUD8-5).

    Use where an acknowledged rename or create must be durable: the caller
    must not report success when this raises.
    """
    fd = os.open(path, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_bytes(path: str, data: bytes, sync: bool = True) -> None:
    """Replace ``path`` with ``data`` atomically.

    Writes to a uniquely named tmp file in the same directory, fsyncs it
    (when ``sync``), ``os.replace``s it over ``path`` and fsyncs the
    directory. A crash at any point leaves either the old or the new file.

    Args:
        path: Destination file.
        data: Full new file contents.
        sync: When False, skip both fsyncs (rename is still atomic).
    """
    directory = os.path.dirname(path) or '.'
    tmp = f"{path}.{uuid.uuid4().hex}.tmp"
    try:
        with open(tmp, 'wb') as f:
            f.write(data)
            if sync:
                f.flush()
                os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise
    if sync:
        fsync_dir(directory)


# ----------------------------------------------------------------------
# Append-only record log
#
# Frame: <u32 len><u32 crc32(seq || payload)><u64 seq><payload JSON>
# (little endian). A reader accepts frames while the length fits, the CRC
# matches, the JSON parses and seq is strictly increasing; everything after
# the first bad frame is a torn tail and is truncated before any append.
# ----------------------------------------------------------------------

_HDR = struct.Struct('<IIQ')
_SEQ = struct.Struct('<Q')
MAX_RECORD_BYTES = 1 << 30
_TMP_RE = re.compile(r'\.[0-9a-f]{32}\.tmp$')


def encode_record(seq: int, obj: Any) -> bytes:
    """Return one framed log record for ``obj`` (JSON-serialisable) at ``seq``."""
    payload = json.dumps(obj, separators=(',', ':')).encode('utf-8')
    crc = zlib.crc32(_SEQ.pack(seq) + payload)
    return _HDR.pack(len(payload), crc, seq) + payload


def scan_log(path: str, max_frame: Optional[int] = None) -> Tuple[List[Tuple[int, Any]], int]:
    """Read every valid record of the log at ``path``.

    ``max_frame`` (AUD8-8): a frame declaring more payload bytes than this
    raises :class:`FrameTooLargeError` (corruption) instead of being taken
    as a torn tail. Checked before any slice, so nothing is allocated.

    Returns:
        ``(records, good_end)``: ``records`` is a list of ``(seq, obj)`` in
        file order and ``good_end`` the byte offset just past the last valid
        frame. A missing file yields ``([], 0)``.
    """
    try:
        with open(path, 'rb') as f:
            data = f.read()
    except FileNotFoundError:
        return [], 0
    records: List[Tuple[int, Any]] = []
    pos, last_seq, n = 0, 0, len(data)
    while pos + _HDR.size <= n:
        length, crc, seq = _HDR.unpack_from(data, pos)
        start = pos + _HDR.size
        end = start + length
        # AUD8-8 r2: an over-cap length that runs past EOF is a torn tail (truncate,
        # as before); only an over-cap frame fully inside the file is corruption.
        if max_frame is not None and length > max_frame and end <= n:
            raise FrameTooLargeError(path, pos, f"frame declares {length} bytes, cap {max_frame}")
        if length > MAX_RECORD_BYTES or end > n or seq <= last_seq:
            break
        payload = data[start:end]
        if zlib.crc32(_SEQ.pack(seq) + payload) != crc:
            break
        try:
            obj = json.loads(payload.decode('utf-8'))
        except (ValueError, UnicodeDecodeError):
            break
        records.append((seq, obj))
        last_seq = seq
        pos = end
    return records, pos


def open_log_truncated(path: str, sync: bool = True,
                       max_frame: Optional[int] = None) -> Tuple[BinaryIO, List[Tuple[int, Any]], int]:
    """Validate the log, cut any torn tail, and open it for appending.

    With ``max_frame`` an oversize frame raises :class:`FrameTooLargeError`
    before the file is opened or truncated.

    Returns:
        ``(file, records, good_end)``; the file is positioned at ``good_end``.
    """
    records, good_end = scan_log(path, max_frame)
    f = open(path, 'ab')
    try:
        if os.fstat(f.fileno()).st_size != good_end:
            os.ftruncate(f.fileno(), good_end)
            if sync:
                os.fsync(f.fileno())
        if sync:
            fsync_dir(os.path.dirname(path) or '.')
    except BaseException:
        f.close()
        raise
    return f, records, good_end


def append_records(f: BinaryIO, recs: List[Tuple[int, Any]], sync: bool = True) -> int:
    """Append ``(seq, obj)`` records with one write; fsync when ``sync``.

    Returns:
        Number of bytes written.
    """
    data = b''.join(encode_record(seq, obj) for seq, obj in recs)
    f.write(data)
    f.flush()
    if sync:
        os.fsync(f.fileno())
    return len(data)


def truncate_log(f: BinaryIO, size: int, sync: bool = True) -> None:
    """Truncate an open log to ``size`` bytes (0 after a compaction)."""
    f.flush()
    os.ftruncate(f.fileno(), size)
    if sync:
        os.fsync(f.fileno())


def cleanup_tmp(directory: str, sync: bool = True) -> int:
    """Unlink leftover ``*.<32hex>.tmp`` files from ``atomic_write_bytes``.

    Only call on open, before any writer runs. Returns the number removed.
    """
    removed = 0
    try:
        names = os.listdir(directory)
    except OSError:
        return 0
    for name in names:
        if _TMP_RE.search(name):
            try:
                os.remove(os.path.join(directory, name))
                removed += 1
            except OSError:
                pass
    if removed and sync:
        fsync_dir(directory)
    return removed


# ----------------------------------------------------------------------
# Strict log scan and checksummed JSON documents (B+tree WAL/snapshot)
# ----------------------------------------------------------------------

class LogCorruptError(Exception):
    """A log or checksummed file is corrupt somewhere other than a torn tail.

    Attributes:
        path: The corrupt file (left unmodified).
        offset: Byte offset of the first bad frame (None for whole-file checks).
    """

    def __init__(self, path: str, offset: Any, detail: str) -> None:
        self.path = path
        self.offset = offset
        where = f" at byte {offset}" if offset is not None else ""
        super().__init__(f"corrupt file {path!r}{where}: {detail}")


class FrameTooLargeError(LogCorruptError):
    """A frame declares a payload larger than the reader's cap (AUD8-8)."""


def _frame_at(data: bytes, pos: int, last_seq: int,
              max_frame: Optional[int] = None, path: str = '') -> Any:
    """Return ``(seq, obj, end)`` for a valid frame at ``pos``, else None."""
    n = len(data)
    if pos + _HDR.size > n:
        return None
    length, crc, seq = _HDR.unpack_from(data, pos)
    start = pos + _HDR.size
    end = start + length
    # AUD8-8 r2: an over-cap length that runs past EOF is a torn tail (truncate,
    # as before); only an over-cap frame fully inside the file is corruption.
    if max_frame is not None and length > max_frame and end <= n:
        raise FrameTooLargeError(path, pos, f"frame declares {length} bytes, cap {max_frame}")
    if length > MAX_RECORD_BYTES or end > n or seq <= last_seq:
        return None
    payload = data[start:end]
    if zlib.crc32(_SEQ.pack(seq) + payload) != crc:
        return None
    try:
        obj = json.loads(payload.decode('utf-8'))
    except (ValueError, UnicodeDecodeError):
        return None
    return seq, obj, end


def scan_log_strict(path: str, max_frame: Optional[int] = None) -> Tuple[List[Tuple[int, Any]], int]:
    """Like :func:`scan_log`, but refuse mid-log corruption.

    A bad frame is a truncatable torn tail only when no valid frame (with a
    higher seq) starts anywhere after it. Otherwise :class:`LogCorruptError`
    is raised and the file is not touched.

    Returns:
        ``(records, good_end)`` as for :func:`scan_log`.
    """
    try:
        with open(path, 'rb') as f:
            data = f.read()
    except FileNotFoundError:
        return [], 0
    records: List[Tuple[int, Any]] = []
    pos, last_seq, n = 0, 0, len(data)
    while pos < n:
        fr = _frame_at(data, pos, last_seq, max_frame, path)
        if fr is None:
            break
        seq, obj, end = fr
        records.append((seq, obj))
        last_seq, pos = seq, end
    if pos < n:
        for p in range(pos + 1, n - _HDR.size + 1):
            if _frame_at(data, p, last_seq) is not None:
                raise LogCorruptError(path, pos, f"bad record followed by a valid record at byte {p}")
    return records, pos


def encode_checked_json(obj: Any) -> bytes:
    """Serialise ``obj`` as ``{"v":2,"crc":<crc32>,"data":obj}``."""
    body = json.dumps(obj, separators=(',', ':'), sort_keys=True)
    crc = zlib.crc32(body.encode('utf-8'))
    return ('{"v":2,"crc":%d,"data":%s}' % (crc, body)).encode('utf-8')


def decode_checked_json(path: str, data: bytes) -> Tuple[Any, bool]:
    """Parse a file written by :func:`encode_checked_json`.

    Returns:
        ``(obj, legacy)``; ``legacy`` is True for a plain JSON file without
        the checksum envelope (accepted for backward compatibility).

    Raises:
        LogCorruptError: unparsable JSON or checksum mismatch.
    """
    try:
        doc = json.loads(data.decode('utf-8'))
    except (ValueError, UnicodeDecodeError) as e:
        raise LogCorruptError(path, None, f"unparsable JSON ({e})") from None
    if isinstance(doc, dict) and doc.get('v') == 2 and 'crc' in doc and 'data' in doc:
        body = json.dumps(doc['data'], separators=(',', ':'), sort_keys=True)
        if zlib.crc32(body.encode('utf-8')) != doc['crc']:
            raise LogCorruptError(path, None, "checksum mismatch")
        return doc['data'], False
    return doc, True


_TAG_KEYS = frozenset({'__dt__', '__date__', '__bytes__', '__esc__'})


def tag_value(value: Any) -> Any:
    """Return a JSON-native copy of ``value`` with bytes/datetime/date tagged.

    Ported from ``file_backed._encode_tagged``/``_escape_tagged`` (LSM2-1):
    ``datetime`` -> ``{'__dt__': iso}``, ``date`` -> ``{'__date__': iso}``,
    bytes-like -> ``{'__bytes__': b64}``; a user dict whose keys collide with
    a tag key becomes ``{'__esc__': [[k, v], ...]}``. Tuples become lists.
    Inverse: :func:`untag_value`.
    """
    if isinstance(value, _dt.datetime):
        return {'__dt__': value.isoformat()}
    if isinstance(value, _dt.date):
        return {'__date__': value.isoformat()}
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {'__bytes__': _b64.b64encode(bytes(value)).decode('ascii')}
    if isinstance(value, dict):
        d = {k: tag_value(v) for k, v in value.items()}
        if not _TAG_KEYS.isdisjoint(d.keys()):
            return {'__esc__': [[k, v] for k, v in d.items()]}
        return d
    if isinstance(value, (list, tuple)):
        return [tag_value(v) for v in value]
    return value


def untag_value(value: Any) -> Any:
    """Inverse of :func:`tag_value` on a parsed JSON value."""
    if isinstance(value, list):
        return [untag_value(v) for v in value]
    if not isinstance(value, dict):
        return value
    if len(value) == 1:
        if '__dt__' in value and isinstance(value['__dt__'], str):
            return _dt.datetime.fromisoformat(value['__dt__'])
        if '__date__' in value and isinstance(value['__date__'], str):
            return _dt.date.fromisoformat(value['__date__'])
        if '__bytes__' in value and isinstance(value['__bytes__'], str):
            return _b64.b64decode(value['__bytes__'])
        if '__esc__' in value and isinstance(value['__esc__'], list):
            return {k: untag_value(v) for k, v in value['__esc__']}
    return {k: untag_value(v) for k, v in value.items()}
