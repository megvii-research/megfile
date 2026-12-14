from collections import Counter
from concurrent.futures import FIRST_COMPLETED, Future, wait
from functools import partial
from io import BytesIO
from threading import RLock
from typing import Callable, NamedTuple, Optional
from weakref import WeakValueDictionary

from botocore.client import BaseClient

from megfile.config import READER_BLOCK_SIZE, READER_MAX_BUFFER_SIZE, S3_MAX_RETRY_TIMES
from megfile.lib.s3_prefetch_reader import LRUCacheFutureManager, S3PrefetchReader
from megfile.utils import thread_local

CacheSource = tuple[int, str, object]


#: Identify the bytes in a shared entry using a half-open interval.
BlockRange = NamedTuple(
    "BlockRange", [("source", CacheSource), ("start", int), ("stop", int)]
)


class ShareCacheFutureManager(LRUCacheFutureManager):
    """Bound cached and in-flight ranges across readers sharing a byte budget."""

    def __init__(self, byte_limit: int) -> None:
        """:param byte_limit: Maximum total size of the cached and pending ranges."""
        super().__init__()
        self._byte_limit = byte_limit
        self._reserved = 0
        self._references: Counter[CacheSource] = Counter()
        self._lock = RLock()

    def register(self, name: CacheSource) -> None:
        """Record another open handle for an object version.

        :param name: Client, object URL and version identifier.
        """
        with self._lock:
            self._references[name] += 1

    def _remove(self, key: BlockRange) -> None:
        """:param key: Entry whose byte reservation can be released."""
        del self[key]
        self._reserved -= key.stop - key.start

    def acquire(
        self, key: BlockRange, submit: Callable[[], Future], *, required: bool
    ) -> Optional[Future]:
        """Reserve space before submitting a download, sharing an existing request.

        :param key: Requested object range.
        :param submit: Create the future after admission.
        :param required: Wait for capacity for a demand read. Speculation can skip.
        :returns: The admitted future, or None when speculation has no capacity.
        :raises ValueError: If one range exceeds the entire cache budget.
        """
        size = key.stop - key.start
        if size > self._byte_limit:
            raise ValueError("Shared range exceeds the cache byte limit")
        while True:
            with self._lock:
                if key in self:
                    future = self[key]
                    if future.done() and (
                        future.cancelled() or future.exception() is not None
                    ):
                        # Failed downloads must not shadow a subsequent successful GET.
                        self._remove(key)
                    else:
                        self.move_to_end(key)
                        return future
                while self._reserved + size > self._byte_limit:
                    victim = next((k for k, f in self.items() if f.done()), None)
                    if victim is None:
                        break
                    self._remove(victim)
                if self._reserved + size <= self._byte_limit:
                    future = submit()
                    self[key] = future
                    self._reserved += size
                    return future
                if not required:
                    return None
                pending = list(self.values())
            wait(pending, return_when=FIRST_COMPLETED)

    def cancel_pending(self, source: CacheSource, keep: Optional[BlockRange]) -> None:
        """Cancel obsolete queued reads only when no peer can be using them.

        :param source: Object version being repositioned.
        :param keep: Range at the new cursor, if any.
        """
        with self._lock:
            if self._references[source] == 1:
                for key in list(self):
                    if key.source == source and key != keep and self[key].cancel():
                        self._remove(key)

    def _discard_unused(self, key: BlockRange, future: Future) -> None:
        """Release a completed range if its last reader has gone away."""
        with self._lock:
            if key.source not in self._references and self.get(key) is future:
                self._remove(key)

    def unregister(self, source: CacheSource) -> None:
        """Release the handle and discard its ranges once the last reader closes.

        :param source: Object version released by the closing reader.
        """
        with self._lock:
            self._references[source] -= 1
            if self._references[source]:
                return
            del self._references[source]
            for key in list(self):
                if key.source == source:
                    future = self[key]
                    if future.cancel() or future.done():
                        self._remove(key)
                    else:
                        future.add_done_callback(partial(self._discard_unused, key))

    @property
    def available_bytes(self) -> int:
        """Return a snapshot of the shared budget left for direct reads."""
        with self._lock:
            return self._byte_limit - self._reserved

    @property
    def finished(self) -> bool:
        """Return whether all retained downloads have finished."""
        with self._lock:
            return super().finished


class S3ShareCacheReader(S3PrefetchReader):
    """Share immutable S3 ranges across readers with the same cache key and budget.

    Readers opened in the same thread can reuse one another's downloads. Handles
    keep independent cursors. Cached and pending ranges share the byte limit,
    with at least one demand block available when caching is enabled.

    Only identical ranges from the same client, object URL and ETag can be
    reused. Without an ETag, each handle keeps its own version identifier.

    :param bucket: S3 bucket name.
    :param key: Object key within the bucket.
    :param s3_client: Client for metadata and range requests.
    :param cache_key: Name of the cache group within the current thread.
    :param block_size: Size of each block in bytes.
    :param max_buffer_size: Shared byte budget. Zero disables caching.
    :param block_forward: Use ``None`` for automatic read-ahead or ``0`` to disable it.
        For sequential scans, pass a positive integer such as ``block_forward=8``
        to skip gradual growth and use a fixed window from the first read.
    :param max_workers: Private download thread count, or ``None`` for a shared pool.
    :param max_retries: Retry limit for transient request failures.
    :param profile_name: Optional profile name included in the object URL.
    """

    # Keep the cursor position only. The shared LRU owns the block bytes.
    _retain_buffer = False

    def __init__(
        self,
        bucket: str,
        key: str,
        *,
        s3_client: BaseClient,
        block_size: int = READER_BLOCK_SIZE,
        max_buffer_size: int = READER_MAX_BUFFER_SIZE,
        block_forward: Optional[int] = None,
        max_retries: int = S3_MAX_RETRY_TIMES,
        cache_key: str = "lru",
        max_workers: Optional[int] = None,
        profile_name: Optional[str] = None,
    ) -> None:
        """Initialize a reader backed by a shared byte cache.

        :param cache_key: Name of the reader group within this thread.
        :param max_buffer_size: Shared byte budget. Zero disables caching.
        :param block_forward: Number of blocks to prefetch beyond the current block.
            With ``None`` (default), the window starts at zero, grows as sequential
            reads cross block boundaries and resets to zero on a seek outside it.
            If you know you will read sequentially, pass a positive integer such as
            ``block_forward=8`` to skip gradual growth and use a fixed window from
            the first read. Set ``0`` to disable read-ahead.
        """
        self._cache_key = cache_key
        self._byte_limit = max(int(block_size), int(max_buffer_size))
        self._private_version = object()
        self._demand_future: Optional[Future] = None
        super().__init__(
            bucket,
            key,
            s3_client=s3_client,
            block_size=block_size,
            max_buffer_size=max_buffer_size,
            block_forward=block_forward,
            max_retries=max_retries,
            max_workers=max_workers,
            profile_name=profile_name,
        )

    @property
    def _source(self) -> CacheSource:
        """Identify the client, object and version, isolating unversioned reads."""
        return id(self._client), self.name, self._content_etag or self._private_version

    @property
    def _futures(self) -> ShareCacheFutureManager:
        """Return the shared cache selected for this reader in this process."""
        return self._process_local("futures", self._get_futures)

    def _get_futures(self) -> ShareCacheFutureManager:
        """Acquire this reader's per-process reference to the shared cache."""
        groups = thread_local("S3ShareCacheReader.groups", WeakValueDictionary)
        group = self._cache_key, self._byte_limit
        manager = groups.get(group)
        if manager is None:
            groups[group] = manager = ShareCacheFutureManager(self._byte_limit)
        manager.register(self._source)
        return manager

    def _range(self, index: int) -> BlockRange:
        """:param index: Logical block index to map to absolute object bytes."""
        start = index * self._block_size
        return BlockRange(
            self._source, start, min(start + self._block_size, self._content_size)
        )

    @property
    def _available_buffer_size(self) -> int:
        """Account for the actual byte ranges reserved by all shared readers."""
        if not self._block_capacity:
            return 0
        return self._futures.available_bytes

    def _has_cached_block(self, index: int) -> bool:
        """:param index: Logical block to look up in the shared cache."""
        return self._range(index) in self._futures

    def _fetch_bytes(self, index: int) -> bytes:
        """:param index: Logical block whose immutable contents should be shared."""
        return self._fetch_buffer(index).getvalue()

    def _submit_future(self, index: int) -> None:
        """:param index: Logical block to request within the shared byte budget."""
        required = index == self._block_index
        future = self._futures.acquire(
            self._range(index),
            partial(self._executor.submit, self._fetch_bytes, index),
            required=required,
        )
        if required:
            self._demand_future = future

    def _insert_futures(self, index: int, future: Future) -> None:
        """Cache the immutable bytes already downloaded while opening the file.

        :param index: Logical block index.
        :param future: Completed initial range fetch.
        """
        data = future.result().read(self._block_size)
        if not data:
            return
        start = index * self._block_size
        completed = Future()
        completed.set_result(data)
        self._futures.acquire(
            BlockRange(self._source, start, start + len(data)),
            lambda: completed,
            required=True,
        )

    def _fetch_future_result(self, index: int) -> BytesIO:
        """Give this reader its own cursor over the immutable demand block.

        :param index: Logical index of the requested block.
        :raises RuntimeError: If the requested block has no download future.
        """
        future = self._demand_future
        if future is None:
            raise RuntimeError(
                f"Missing download future for block {index} of {self.name!r}"
            )
        self._demand_future = None
        return BytesIO(future.result())

    def _cleanup_futures(self) -> None:
        """Shared downloads reserve capacity before submission."""

    def _cancel_pending(self, except_index: Optional[int] = None) -> None:
        """:param except_index: Target block to keep when repositioning."""
        manager = self._process_local.get("futures")
        if manager is not None:
            keep = None if except_index is None else self._range(except_index)
            manager.cancel_pending(self._source, keep)

    def _close(self) -> None:
        """Release this reader's references and shut down its private workers."""
        if hasattr(self, "_process_local"):
            manager = self._process_local.get("futures")
            if manager is not None:
                manager.unregister(self._source)
        self._demand_future = None
        if hasattr(self, "_executor") and not self._is_global_executor:
            self._executor.shutdown()
        self._cached_buffer = None
