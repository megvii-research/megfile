import os
from abc import ABC, abstractmethod
from collections import OrderedDict
from concurrent.futures import Future, ThreadPoolExecutor
from io import BytesIO
from logging import getLogger as get_logger
from typing import Any, NamedTuple, Optional

from megfile.config import (
    DEFAULT_MAX_RETRY_TIMES,
    GLOBAL_MAX_WORKERS,
    NEWLINE,
    READER_BLOCK_SIZE,
    READER_MAX_BUFFER_SIZE,
)
from megfile.interfaces import Readable, Seekable
from megfile.pathlike import UNKNOWN_STAT, StatResult
from megfile.utils import ProcessLocal, process_local

_logger = get_logger(__name__)

_HISTORY_SIZE = 3
_RECOVERY_BLOCKS = 4


class _ReadRun(NamedTuple):
    """A contiguous run and the short reads that preceded it."""

    start: int = 0
    adjacent_jump: bool = False
    history: tuple[tuple[int, int], ...] = ()  # (starting block, bytes read)


class _PrefetchPolicy:
    """Plan read-ahead for one cursor, independently of the block cache."""

    def __init__(
        self, block_size: int, block_capacity: int, block_forward: Optional[int]
    ) -> None:
        """Start with a fixed window or grow one from zero.

        :param block_size: Bytes per cache block.
        :param block_capacity: Number of cache slots, including the demand block.
        :param block_forward: Fixed read-ahead count or None for automatic growth.
        """
        if not block_capacity:
            block_forward = 0
        self._block_size = block_size
        self._max_forward = max(0, block_capacity - 1)
        self._recovery_bytes = _RECOVERY_BLOCKS * block_size
        self.automatic = block_forward is None
        self.forward = block_forward or 0
        self._last_read_end: Optional[int] = None
        self._run = _ReadRun()

        # A failed read may have crossed several blocks. The next plan starts
        # from the last successful read, discarding all uncommitted growth.
        self.planned_forward = self.forward
        self._planned_run = self._run

    def seek(self, current: int, target: int) -> None:
        """Reset automatic read-ahead outside the window without recording a read.

        :param current: Current block index.
        :param target: Block index after the seek.
        """
        if self.automatic and not current <= target <= current + self.forward:
            self.forward = 0
        self.planned_forward = self.forward

    def plan_read(self, offset: int) -> None:
        """Prepare the window and history for an upcoming read.

        :param offset: Byte offset of the first requested byte.
        """
        self.planned_forward = self.forward
        self._planned_run = self._run
        end = self._last_read_end
        if not self.automatic or offset == end:
            return

        if end is None:
            self._planned_run = _ReadRun(offset)
            return

        block = self._block_size
        index = offset // block
        length = end - self._run.start
        # A large gap can still end in the next block, for example when
        # selecting the first and last columns of successive row groups.
        if abs(offset - end) < block:
            jump = index - (end - 1) // block
            adjacent = jump == 1
            if jump == 0:
                adjacent = self._run.adjacent_jump
            elif (
                adjacent
                and self._run.adjacent_jump
                and length <= block
                and self.forward < 4
            ):
                self._grow_window()
            self._planned_run = _ReadRun(offset, adjacent_jump=adjacent)
            return

        if length >= self._recovery_bytes:
            self._planned_run = _ReadRun(offset)
            return

        # Keep only the most recent run for each distinct starting block.
        start = self._run.start // block
        history = tuple(
            run for run in self._run.history if run[0] not in (index, start)
        )
        if start != index:
            history = (*history, (start, length))[-_HISTORY_SIZE:]
        self._planned_run = _ReadRun(offset, history=history)
        if len(history) == _HISTORY_SIZE:
            shortest = min(count for _, count in history)
            last = (offset + shortest - 1) // block
            self.planned_forward = min(self._max_forward, last - index)

    def direct(self, offset: int, size: int) -> bool:
        """Decide whether to request an exact byte range on a cache miss.

        :param offset: Start of this request.
        :param size: Requested bytes, clipped at EOF.
        :returns: Whether a miss should bypass the block cache.
        """
        if not self.automatic:
            return self.forward == 0
        run = self._planned_run
        if len(run.history) < _HISTORY_SIZE or size > max(1, self._block_size // 4):
            return False
        longest = max(length for _, length in run.history)
        return longest <= max(1, self._block_size // 2) and (
            offset == run.start or offset - run.start + size <= longest
        )

    def record_read(self, end: int, *, direct: bool = False) -> None:
        """Commit the history and window only after a successful read.

        :param end: Position immediately after the returned bytes.
        :param direct: Whether the read bypassed the cache.
        """
        if not self.automatic:
            return
        run = self._planned_run
        if run.history and end - run.start >= self._recovery_bytes:
            run = _ReadRun(run.start)
        self._run = run
        self._last_read_end = end
        self.forward = 0 if direct else self.planned_forward

    def next_block(self, index: int) -> None:
        """Advance the window when a read crosses into another block.

        :param index: Index of the block being entered.
        """
        if not self.automatic:
            return
        run = self._planned_run
        limited_until = run.start + self._recovery_bytes
        if (
            len(run.history) == _HISTORY_SIZE
            and index * self._block_size < limited_until
        ):
            # Consume the short scan's allowance until sequential reading resumes.
            self.planned_forward = max(0, self.planned_forward - 1)
        else:
            self._grow_window()

    def _grow_window(self) -> None:
        """Double read-ahead while reserving one slot for the demand block."""
        self.planned_forward = min(self._max_forward, max(1, self.planned_forward * 2))


class BasePrefetchReader(Readable[bytes], Seekable, ABC):
    """Read a seekable binary stream in blocks with optional background downloads.

    Each reader tracks its own byte position. Subclasses supply the file size
    and fetch byte ranges from the storage backend.
    """

    # A private block cannot be evicted by a different handle between reads.
    _retain_buffer = True

    def __init__(
        self,
        *,
        block_size: int = READER_BLOCK_SIZE,
        max_buffer_size: int = READER_MAX_BUFFER_SIZE,
        block_forward: Optional[int] = None,
        max_retries: int = DEFAULT_MAX_RETRY_TIMES,
        max_workers: Optional[int] = None,
        content_stat: Any = UNKNOWN_STAT,
        **kwargs: Any,
    ) -> None:
        """Initialize the block cache and the reader's private stream position.

        :param block_size: Size of each block in bytes.
        :param max_buffer_size: Cache budget in bytes. A positive budget holds
            at least one block. Zero disables caching and read-ahead.
        :param block_forward: Read-ahead adjusts automatically by default (``None``).
            If you know you will read sequentially, pass a positive integer such as
            ``block_forward=8`` to skip gradual growth and use a fixed window from
            the first read. Set ``0`` to disable read-ahead.
        :param max_retries: Retry limit for backends that support retries.
        :param max_workers: Number of private download threads. Use ``None`` to
            share a pool with other readers of the same class in this process.
        :param content_stat: Optional file metadata containing the stream size.
        :raises ValueError: If a fixed window leaves no room for the current
            block in an enabled cache.
        """
        self._content_stat = content_stat
        self._is_global_executor = False
        if max_workers is None:
            self._executor = process_local(
                f"{self.__class__.__name__}.executor",
                ThreadPoolExecutor,
                max_workers=GLOBAL_MAX_WORKERS,
            )
            self._is_global_executor = True
        else:
            self._executor = ThreadPoolExecutor(max_workers=max_workers)
        self._process_local = ProcessLocal()

        # Normalize sizes before arithmetic (callers also pass numpy integers).
        block_size = int(block_size)
        max_buffer_size = int(max_buffer_size)
        if max_buffer_size == 0:
            block_capacity = 0
        else:
            block_capacity = max(max_buffer_size // block_size, 1)

        if block_forward is not None and 0 < block_capacity <= block_forward:
            raise ValueError(
                "max_buffer_size should greater than block_forward * block_size, "
                "got: max_buffer_size=%s, block_size=%s, block_forward=%s"
                % (max_buffer_size, block_size, block_forward)
            )

        self._max_retries = max_retries
        self._block_size = block_size
        self._block_capacity = block_capacity  # Max number of blocks
        self._policy = _PrefetchPolicy(block_size, block_capacity, block_forward)

        self._content_size = int(self._get_content_size())
        self._block_stop = (self._content_size + block_size - 1) // block_size

        self._offset = 0
        self._cached_buffer = None
        self._block_index = 0  # Current block index
        self._cached_offset: Optional[int] = 0  # Pending seek within the block
        self._resume_direct = False

        _logger.debug("open file: %r, mode: %s" % (self.name, self.mode))

    @property
    def _block_forward(self) -> int:
        """Return the read-ahead window after the last successful read or seek."""
        return self._policy.forward

    def _get_content_size(self):
        if isinstance(self._content_stat, StatResult):
            return int(self._content_stat.size)
        return self._get_content_size_from_remote()

    @abstractmethod
    def _get_content_size_from_remote(self):
        pass  # pragma: no cover

    @property
    def _futures(self) -> "LRUCacheFutureManager":
        return self._process_local("futures", self._get_futures)

    def _get_futures(self):
        futures = LRUCacheFutureManager()
        futures.register(self.name)
        return futures

    @property
    @abstractmethod
    def name(self) -> str:
        """Return the path or URL of the open file."""
        pass  # pragma: no cover

    @property
    def mode(self) -> str:
        """Return the binary read mode, ``rb``."""
        return "rb"

    def tell(self) -> int:
        """Return the byte offset of the next read from the start of the file."""
        return self._offset

    def seek(self, offset: int, whence: int = os.SEEK_SET) -> int:
        """Move the cursor without starting a download.

        Seeking outside the current window resets automatic read-ahead to
        zero. A fixed window keeps its size. Moving to another block may
        cancel queued downloads, but cached blocks remain available.

        :param offset: Byte displacement from the selected origin.
        :param whence: Origin, one of ``os.SEEK_SET`` (start), ``os.SEEK_CUR``
            (current position) or ``os.SEEK_END`` (end).
        :returns: New absolute byte offset, clamped to the file boundaries.
        :raises ValueError: If the origin is invalid.
        :raises OSError: If the reader is closed.
        """
        offset = int(offset)  # user maybe put offset with 'numpy.uint64' type
        if self.closed:
            raise IOError("file already closed: %r" % self.name)
        if whence == os.SEEK_CUR:
            target_offset = self._offset + offset
        elif whence == os.SEEK_END:
            target_offset = self._content_size + offset
        elif whence == os.SEEK_SET:
            target_offset = offset
        else:
            raise ValueError("invalid whence: %r" % whence)

        if target_offset == self._offset:
            return target_offset

        self._offset = max(min(target_offset, self._content_size), 0)
        block_index = self._offset // self._block_size
        block_offset = self._offset % self._block_size
        self._seek_buffer(block_index, block_offset)
        return self._offset

    def read(self, size: Optional[int] = None) -> bytes:
        """Read bytes from the current position and advance the cursor.

        :param size: Maximum bytes to return. Omit it or pass a negative value
            to read the rest of the file.
        :returns: The requested data, or ``b""`` at EOF or for a zero-size read.
        :raises OSError: If the reader is closed.
        """
        if self.closed:
            raise IOError("file already closed: %r" % self.name)

        if size == 0 or self._offset >= self._content_size:
            return b""

        if size is None or size < 0:
            size = self._content_size - self._offset
        else:
            size = min(size, self._content_size - self._offset)

        buffer = bytearray(size)
        count = self.readinto(buffer)
        if count < size:
            del buffer[count:]
        return bytes(buffer)

    def readline(self, size: Optional[int] = None) -> bytes:
        """Read one line across block boundaries, retaining the trailing newline.

        :param size: Maximum bytes to return, even if the line is longer.
            A negative value or ``None`` removes the limit.
        :returns: The line or a fragment, or ``b""`` at EOF or for a zero limit.
        :raises OSError: If the reader is closed.
        """
        if self.closed:
            raise IOError("file already closed: %r" % self.name)

        if size == 0 or self._offset >= self._content_size:
            return b""

        if size is None or size < 0:
            size = self._content_size - self._offset
        else:
            size = min(size, self._content_size - self._offset)

        self._policy.plan_read(self._offset)
        data = self._buffer.readline(size)
        if len(data) == size or (len(data) > 0 and data[-1] == NEWLINE):
            self._advance_buffered(len(data))
            return data

        buffer = BytesIO()
        buffer.write(data)
        while True:
            remain_size = size - buffer.tell()
            data = self._next_buffer.readline(remain_size)
            buffer.write(data)
            if buffer.tell() == size or data[-1] == NEWLINE:
                break

        self._advance_buffered(buffer.tell())
        return buffer.getvalue()

    def _advance_buffered(self, size: int) -> None:
        """Commit a buffered read after all required blocks have arrived.

        :param size: Number of bytes consumed from the buffers.
        """
        self._offset += size
        self._resume_direct = False
        self._policy.record_read(self._offset)

    def _read(self, size: int) -> bytes:
        """Read a range without caching it.

        :param size: Number of bytes to request at the current position.
        :returns: Bytes returned by the backend.
        """
        if size == 0 or self._offset >= self._content_size:
            return b""

        resp = self._fetch_response(start=self._offset, end=self._offset + size - 1)
        data = resp["Body"].read(size)
        self._offset += len(data)
        self._block_index, self._cached_offset = divmod(self._offset, self._block_size)
        return data

    @property
    def _available_buffer_size(self) -> int:
        """Return the bytes left after accounting for cached and pending blocks."""
        if not self._block_capacity:
            return 0
        return max(0, self._block_capacity - len(self._futures)) * self._block_size

    def readinto(self, buffer: bytearray) -> int:
        """Fill a writable buffer from the current position, stopping at EOF.

        :param buffer: Destination for the bytes read.
        :returns: Bytes written, or zero at EOF or for an empty buffer.
        :raises OSError: If the reader is closed.
        """
        if self.closed:
            raise IOError("file already closed: %r" % self.name)

        if len(buffer) == 0 or self._offset >= self._content_size:
            return 0

        size = min(len(buffer), self._content_size - self._offset)
        origin = self._offset
        self._policy.plan_read(origin)
        if not self._block_capacity or (
            self._policy.direct(origin, size)
            and not self._has_cached_block(origin // self._block_size)
        ):
            count = 0
            try:
                # Chunk large reads to bound temporary memory. A memoryview
                # avoids the extra copy made by bytearray slice assignment.
                # On a short read, leave the rest of the caller's buffer intact.
                with memoryview(buffer) as view:
                    while count < size:
                        limit = max(self._block_size, self._available_buffer_size)
                        requested = min(limit, size - count)
                        data = self._read(requested)
                        view[count : count + len(data)] = data
                        count += len(data)
                        if len(data) < requested:
                            break
                        del data
            except BaseException:
                # A failed second range must leave the caller at the start of
                # its read, including for a retry after an ETag change.
                self.seek(origin)
                raise
            if count:
                self._policy.record_read(self._offset, direct=True)
                self._resume_direct = self._policy.automatic
            return count

        data = self._buffer.read(size)
        offset = len(data)
        buffer[:offset] = data
        while offset < size:
            remain_size = size - offset
            data = self._next_buffer.read(remain_size)
            buffer[offset : offset + len(data)] = data
            offset += len(data)

        self._advance_buffered(offset)
        return size

    @property
    def _is_alive(self):
        return not self._executor._shutdown

    @property
    def _is_downloading(self):
        return not self._futures.finished

    @property
    def _cached_blocks(self):
        return list(self._futures.keys())

    @property
    def _buffer(self) -> BytesIO:
        """Return a buffer positioned at the current block offset."""
        offset = self._cached_offset
        if offset is None:
            if self._cached_buffer is not None:
                return self._cached_buffer
            # A shared block may have been evicted since the last read. Resume
            # from the logical cursor without downloading a consumed block again.
            offset = self._offset - self._block_index * self._block_size
            if offset == self._block_size:
                return self._next_buffer

        if self._block_capacity:
            if (
                self._resume_direct
                and self._retain_buffer
                and offset
                and not self._has_cached_block(self._block_index)
            ):
                # Resume a scan without downloading the direct range again.
                # A partial block belongs only to this cursor, never to the LRU.
                end = min(self._offset + self._block_size - offset, self._content_size)
                self._futures.cleanup(self._block_capacity - 1)
                buffer = self._fetch_response(start=self._offset, end=end - 1)["Body"]
                self._cached_buffer = buffer
                self._cached_offset = None
                return buffer
            # Only extend the prefetch window on entry to a block.
            ahead = (
                self._policy.planned_forward if self._cached_offset is not None else 0
            )
            stop = min(self._block_index + max(0, ahead) + 1, self._block_stop)
            for index in range(self._block_index, stop):
                self._submit_future(index)
            self._cleanup_futures()
            buffer = self._fetch_future_result(self._block_index)
            if self._retain_buffer:
                self._cached_buffer = buffer
        else:
            buffer = self._fetch_buffer(index=self._block_index)
        buffer.seek(offset)
        self._cached_offset = None
        return buffer

    @property
    def _next_buffer(self) -> BytesIO:
        """Advance after consuming the current block and grow adaptive lookahead."""
        self._block_index += 1
        self._cached_offset = 0
        self._policy.next_block(self._block_index)
        try:
            return self._buffer
        except BaseException:
            # readinto and readline commit _offset only after the entire read.
            # seek(tell()) would be a no-op even though the block has changed.
            self._block_index, self._cached_offset = divmod(
                self._offset, self._block_size
            )
            self._cached_buffer = None
            raise

    def _has_cached_block(self, index: int) -> bool:
        """Return whether a cached or pending block can satisfy a read.

        :param index: Logical index of the requested block.
        """
        return index in self._futures

    def _seek_buffer(self, index: int, offset: int = 0) -> None:
        """Remember the new position and discard obsolete speculative work.

        :param index: Logical index of the target block.
        :param offset: Byte offset inside that block.
        """
        self._policy.seek(self._block_index, index)
        if self._block_capacity and index != self._block_index:
            # Even inside the window, skipped queued blocks can delay the
            # requested block on a busy pool. Running and cached blocks survive.
            self._cancel_pending(except_index=index)
        self._resume_direct = False
        self._cached_buffer = None
        self._cached_offset = offset
        self._block_index = index

    def _cancel_pending(self, except_index: Optional[int] = None) -> None:
        """Cancel queued private-cache requests.

        :param except_index: Preserve this block when repositioning the reader.
        """
        futures = self._process_local.get("futures")
        if futures is None:
            return
        for index, future in list(futures.items()):
            if index != except_index and future.cancel():
                del futures[index]

    @abstractmethod
    def _fetch_response(
        self, start: Optional[int] = None, end: Optional[int] = None
    ) -> dict:
        pass  # pragma: no cover

    def _fetch_buffer(self, index: int) -> BytesIO:
        """Fetch a block, clipping the final range to the object length.

        :param index: Logical block index.
        :returns: A seekable buffer for that block.
        """
        start = index * self._block_size
        end = min(start + self._block_size, self._content_size) - 1
        response = self._fetch_response(start=start, end=end)
        return response["Body"]

    def _submit_future(self, index: int):
        if index < 0 or index >= self._block_stop:
            return
        self._futures.submit(self._executor, index, self._fetch_buffer, index)

    def _insert_futures(self, index: int, future: Future):
        self._futures[index] = future

    def _fetch_future_result(self, index: int):
        try:
            return self._futures.result(index)
        except KeyError:
            # The current block may have been evicted from the LRU future cache before
            # we consume it. Bypass the future manager and fetch this block directly
            # to avoid depending on the shared LRU state again in the fallback path.
            # This path does not call back into _fetch_future_result(), so it will not
            # loop on the same missing-future condition.
            _logger.warning(
                (
                    "future evicted before consumption, "
                    "fetch current block directly: %r, key: %r"
                ),
                self.name,
                index,
            )
            return self._fetch_buffer(index)

    def _cleanup_futures(self):
        self._futures.cleanup(self._block_capacity)

    def _close(self) -> None:
        """Cancel queued reads and release cached blocks and private workers."""
        _logger.debug("close file: %r" % self.name)

        if hasattr(self, "_process_local"):
            futures = self._process_local.get("futures")
            if futures is not None:
                self._cancel_pending()
                futures.clear()
        self._cached_buffer = None
        if hasattr(self, "_executor") and not self._is_global_executor:
            self._executor.shutdown()


class LRUCacheFutureManager(OrderedDict):
    """Keep block downloads in least-recently-used order."""

    def __init__(self) -> None:
        """Create an empty cache of download futures."""
        super().__init__()
        self._name = None

    def register(self, name: Any) -> None:
        """Identify the reader in cache debug messages.

        :param name: Path or URL of the reader.
        """
        self._name = name

    def submit(
        self, executor: ThreadPoolExecutor, key: int, *args: Any, **kwargs: Any
    ) -> None:
        """Schedule a missing block or mark an existing future as recently used.

        :param executor: Thread pool for the download.
        :param key: Block index.
        :param args: Download callable followed by its positional arguments.
        :param kwargs: Keyword arguments for the callable.
        """
        if key in self:
            self.move_to_end(key, last=True)
            return
        self[key] = executor.submit(*args, **kwargs)
        _logger.debug("submit future: %r, key: %r" % (self._name, key))

    @property
    def finished(self) -> bool:
        """Return whether all cached futures have completed or been cancelled."""
        return all(future.done() for future in self.values())

    def result(self, key: int) -> BytesIO:
        """Mark a block as recently used and wait for its download.

        :param key: Block index.
        :returns: The downloaded block buffer.
        :raises KeyError: If the cache does not contain the block.
        """
        self.move_to_end(key, last=True)
        future = self[key]
        try:
            return future.result()
        except BaseException:
            if future.done():
                del self[key]
            raise

    def cleanup(self, block_capacity: int) -> list[int]:
        """Evict the least recently used blocks and cancel queued work if possible.

        :param block_capacity: Maximum number of blocks to retain.
        :returns: Evicted block indices in eviction order.
        """
        keys = []
        while len(self) > block_capacity:
            key, future = self.popitem(last=False)
            keys.append(key)
            if not future.done():
                future.cancel()
        if keys:
            _logger.debug("cleanup futures: %r, keys: %s" % (self._name, keys))
        return keys
