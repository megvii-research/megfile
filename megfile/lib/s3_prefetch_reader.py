from concurrent.futures import Future
from contextlib import closing
from io import BytesIO
from typing import Optional

from botocore.client import BaseClient

from megfile.config import (
    READER_BLOCK_SIZE,
    READER_LAZY_PREFETCH,
    READER_MAX_BUFFER_SIZE,
    S3_MAX_RETRY_TIMES,
)
from megfile.errors import (
    S3FileChangedError,
    S3InvalidRangeError,
    patch_method,
    raise_s3_error,
    s3_should_retry,
)
from megfile.lib.base_prefetch_reader import BasePrefetchReader, LRUCacheFutureManager

__all__ = [
    "S3PrefetchReader",
    "LRUCacheFutureManager",
]


class S3PrefetchReader(BasePrefetchReader):
    """Read S3 objects using ranged GETs and a bounded block cache.

    By default, opening the object fetches the first block and records its
    ETag. Opening uses HEAD if lazy prefetch is enabled or caching is disabled.
    A later GET with a different ETag raises ``S3FileChangedError``.

    :param bucket: S3 bucket name.
    :param key: Object key within the bucket.
    :param s3_client: Client for metadata and range requests.
    :param block_size: Size of each block in bytes.
    :param max_buffer_size: Cache budget in bytes. Zero disables caching
        and read-ahead.
    :param block_forward: Number of blocks to prefetch beyond the current block.
        With ``None`` (default), the window starts at zero, grows as sequential
        reads cross block boundaries and resets to zero on a seek outside it.
        If you know you will read sequentially, pass a positive integer such as
        ``block_forward=8`` to skip gradual growth and use a fixed window from
        the first read. Set ``0`` to disable read-ahead.
    :param max_workers: Private download thread count. The default ``None``
        uses the shared thread pool.
    :param profile_name: Optional profile name included in the file URL.
    :param max_retries: Retry limit for transient request failures.
    """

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
        max_workers: Optional[int] = None,
        profile_name: Optional[str] = None,
    ) -> None:
        """Initialize the reader at byte zero using the supplied connection settings."""
        self._bucket = bucket
        self._key = key
        self._client = s3_client
        self._profile_name = profile_name
        self._content_etag = None

        super().__init__(
            block_size=block_size,
            max_buffer_size=max_buffer_size,
            block_forward=block_forward,
            max_retries=max_retries,
            max_workers=max_workers,
        )

    def _head_size(self) -> int:
        """Return the object length and record its ETag without reading the body."""
        with raise_s3_error(self.name):
            response = self._client.head_object(Bucket=self._bucket, Key=self._key)
        self._content_etag = response.get("ETag")
        return int(response["ContentLength"])

    def _get_content_size_from_remote(self) -> int:
        """Return the object length and remember the ETag for later range reads."""
        if self._block_capacity <= 0 or READER_LAZY_PREFETCH:
            return self._head_size()
        try:
            response = self._fetch_response(start=0, end=self._block_size - 1)
        except S3InvalidRangeError:
            # Empty objects have no valid range. Confirm without a full GET.
            if self._head_size():
                raise
            return 0

        self._content_etag = response.get("ETag")
        first_future = Future()
        first_future.set_result(response["Body"])
        self._insert_futures(index=0, future=first_future)
        if "ContentRange" in response:
            return int(response["ContentRange"].split("/")[-1])
        return int(response["ContentLength"])

    @property
    def name(self) -> str:
        """Return the S3 URL, including the profile name when configured."""
        return "s3%s://%s/%s" % (
            f"+{self._profile_name}" if self._profile_name else "",
            self._bucket,
            self._key,
        )

    def _read_range(self, response: dict, start: int, end: int) -> bytes:
        """Read the requested interval even if the endpoint ignored Range.

        :param response: S3 GET response with an open body.
        :param start: First requested byte.
        :param end: Last requested byte, inclusive.
        :returns: The requested bytes, clipped at EOF.
        :raises S3InvalidRangeError: If the returned range is inconsistent.
        """
        body = response["Body"]
        header = response.get("ContentRange")
        if header:
            interval, _, total = header.partition("/")
            if total.isdigit():
                end = min(end, int(total) - 1)
            if interval.lower() != f"bytes {start}-{end}":
                raise S3InvalidRangeError(
                    f"Expected bytes={start}-{end} for {self.name!r}, got {header!r}"
                )
        elif response.get("ContentLength", 0) > end - start + 1:
            # A full response starts at byte zero. Discard its prefix in
            # bounded reads and let the caller close the unused suffix.
            remaining = start
            while remaining:
                skipped = len(body.read(min(self._block_size, remaining)))
                if not skipped:
                    raise S3InvalidRangeError(f"Unexpected EOF: {self.name!r}")
                remaining -= skipped
            data = body.read(end - start + 1)
            if len(data) != end - start + 1:
                raise S3InvalidRangeError(f"Unexpected EOF: {self.name!r}")
            return data

        data = body.read()
        if header and len(data) != end - start + 1:
            raise S3InvalidRangeError(f"Body does not match {header!r}: {self.name!r}")
        return data

    def _fetch_response(
        self, start: Optional[int] = None, end: Optional[int] = None
    ) -> dict:
        """Fetch a range and verify its version before exposing its bytes.

        :param start: First byte, inclusive.
        :param end: Last byte, inclusive.
        :raises S3FileChangedError: The response identifies a different object version.
        :raises S3InvalidRangeError: The server returned a different byte range.
        """

        def fetch_response() -> dict:
            params = {"Bucket": self._bucket, "Key": self._key}
            if start is not None and end is not None:
                params["Range"] = f"bytes={start}-{end}"
            response = self._client.get_object(**params)
            with closing(response["Body"]) as body:
                etag = response.get("ETag")
                if self._content_etag and etag and etag != self._content_etag:
                    raise S3FileChangedError(
                        "File changed: %r, etag before: %s, after: %s"
                        % (self.name, self._content_etag, etag)
                    )
                if start is not None and end is not None:
                    data = self._read_range(response, start, end)
                else:
                    data = body.read()
                response["Body"] = BytesIO(data)
            return response

        fetch_response = patch_method(
            fetch_response, max_retries=self._max_retries, should_retry=s3_should_retry
        )

        with raise_s3_error(self.name):
            return fetch_response()
