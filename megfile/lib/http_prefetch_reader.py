from io import BytesIO
from typing import Optional

import requests

from megfile.config import (
    HTTP_MAX_RETRY_TIMES,
    READER_BLOCK_SIZE,
    READER_MAX_BUFFER_SIZE,
)
from megfile.errors import (
    HttpBodyIncompleteError,
    UnsupportedError,
    http_should_retry,
    patch_method,
)
from megfile.lib.base_prefetch_reader import BasePrefetchReader
from megfile.lib.compat import fspath
from megfile.pathlike import UNKNOWN_STAT, PathLike

DEFAULT_TIMEOUT = (60, 60 * 60 * 24)


class HttpPrefetchReader(BasePrefetchReader):
    """Read HTTP content using byte ranges and an LRU block cache.

    :param url: HTTP or HTTPS URL that supports byte ranges.
    :param session: Session for range requests. Omit to create a new session.
    :param content_size: Known file size in bytes if no file metadata is given.
    :param content_stat: File metadata to use instead of probing the server.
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
    :param max_retries: Retry limit for transient request failures.
    """

    def __init__(
        self,
        url: PathLike,
        *,
        session: Optional[requests.Session] = None,
        content_size: Optional[int] = None,
        content_stat: object = UNKNOWN_STAT,
        block_size: int = READER_BLOCK_SIZE,
        max_buffer_size: int = READER_MAX_BUFFER_SIZE,
        block_forward: Optional[int] = None,
        max_retries: int = HTTP_MAX_RETRY_TIMES,
        max_workers: Optional[int] = None,
    ) -> None:
        """Initialize the reader at byte zero using the supplied connection settings."""
        self._url = url
        self._content_size = content_size
        self._session = session or requests.Session()

        super().__init__(
            block_size=block_size,
            max_buffer_size=max_buffer_size,
            block_forward=block_forward,
            max_retries=max_retries,
            max_workers=max_workers,
            content_stat=content_stat,
        )

    def _get_content_size_from_remote(self) -> int:
        if self._content_size is not None:
            return self._content_size

        first_index_response = self._fetch_response()
        if first_index_response["Headers"].get("Accept-Ranges") != "bytes":
            raise UnsupportedError(
                f"Unsupported server, server must support Accept-Ranges: {self._url}",
                path=fspath(self._url),
            )
        return first_index_response["Headers"]["Content-Length"]

    @property
    def name(self) -> str:
        """Return the URL used for HTTP requests."""
        return fspath(self._url)

    def _fetch_response(
        self, start: Optional[int] = None, end: Optional[int] = None
    ) -> dict:
        def fetch_response() -> dict:
            if start is None or end is None:
                with self._session.get(fspath(self._url), stream=True) as response:
                    return {
                        "Headers": response.headers,
                        "Cookies": response.cookies,
                        "StatusCode": response.status_code,
                    }

            range_end = end
            if self._content_size is not None:
                range_end = min(range_end, self._content_size - 1)
            headers = {"Range": f"bytes={start}-{range_end}"}
            with self._session.get(
                fspath(self._url), headers=headers, stream=True
            ) as response:
                if len(response.content) != int(response.headers["Content-Length"]):
                    raise HttpBodyIncompleteError(
                        "The downloaded content is incomplete, "
                        "expected size: %s, actual size: %d"
                        % (
                            response.headers["Content-Length"],
                            len(response.content),
                        )
                    )
                return {
                    "Body": BytesIO(response.content),
                    "Headers": response.headers,
                    "Cookies": response.cookies,
                    "StatusCode": response.status_code,
                }

        fetch_response = patch_method(
            fetch_response,
            max_retries=self._max_retries,
            should_retry=http_should_retry,
        )

        return fetch_response()
