from io import BytesIO
from typing import Optional

from webdav3.client import Client as WebdavClient
from webdav3.client import Urn

from megfile.config import (
    READER_BLOCK_SIZE,
    READER_MAX_BUFFER_SIZE,
    WEBDAV_MAX_RETRY_TIMES,
)
from megfile.errors import (
    HttpBodyIncompleteError,
    http_should_retry,
    patch_method,
)
from megfile.lib.base_prefetch_reader import BasePrefetchReader
from megfile.lib.webdav_memory_handler import _webdav_stat
from megfile.pathlike import UNKNOWN_STAT

DEFAULT_TIMEOUT = (60, 60 * 60 * 24)


class WebdavPrefetchReader(BasePrefetchReader):
    """Read WebDAV files using byte ranges and an LRU block cache.

    :param remote_path: File path on a WebDAV server that supports byte ranges.
    :param client: WebDAV client used to fetch the file.
    :param content_stat: File metadata to use instead of querying the server.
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
        remote_path: str,
        *,
        client: Optional[WebdavClient] = None,
        content_stat: object = UNKNOWN_STAT,
        block_size: int = READER_BLOCK_SIZE,
        max_buffer_size: int = READER_MAX_BUFFER_SIZE,
        block_forward: Optional[int] = None,
        max_retries: int = WEBDAV_MAX_RETRY_TIMES,
        max_workers: Optional[int] = None,
    ) -> None:
        """Initialize the reader at byte zero using the supplied connection settings."""
        self._urn = Urn(remote_path)
        self._remote_path = remote_path
        self._client = client or WebdavClient({})

        super().__init__(
            block_size=block_size,
            max_buffer_size=max_buffer_size,
            block_forward=block_forward,
            max_retries=max_retries,
            max_workers=max_workers,
            content_stat=content_stat,
        )

    def _get_content_size_from_remote(self) -> int:
        info = _webdav_stat(self._client, self._remote_path)
        return int(info.get("size") or 0)

    @property
    def name(self) -> str:
        """Return the file path on the WebDAV server."""
        return self._remote_path

    def _fetch_response(
        self, start: Optional[int] = None, end: Optional[int] = None
    ) -> dict:
        def fetch_response() -> dict:
            if start is None or end is None:
                with self._client.execute_request(
                    action="download", path=self._urn.quote()
                ) as response:
                    return {
                        "Headers": response.headers,
                        "Cookies": response.cookies,
                        "StatusCode": response.status_code,
                    }

            range_end = end
            if self._content_size is not None:
                range_end = min(range_end, self._content_size - 1)
            headers_ext = [f"Range: bytes={start}-{range_end}"]
            with self._client.execute_request(
                action="download", path=self._urn.quote(), headers_ext=headers_ext
            ) as response:
                headers = response.headers
                if (
                    "Content-Length" in headers
                    and len(response.content) != int(headers["Content-Length"])
                    and not headers.get("Content-Encoding")
                ):
                    raise HttpBodyIncompleteError(
                        "The downloaded content is incomplete, "
                        "expected size: %s, actual size: %d"
                        % (
                            headers["Content-Length"],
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
