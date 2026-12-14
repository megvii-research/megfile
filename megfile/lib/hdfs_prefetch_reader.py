from io import BytesIO
from typing import Any, Optional

from megfile.config import (
    HDFS_MAX_RETRY_TIMES,
    READER_BLOCK_SIZE,
    READER_MAX_BUFFER_SIZE,
)
from megfile.errors import raise_hdfs_error
from megfile.lib.base_prefetch_reader import BasePrefetchReader
from megfile.pathlike import UNKNOWN_STAT


class HdfsPrefetchReader(BasePrefetchReader):
    """Read HDFS files using an LRU block cache.

    :param hdfs_path: File path within the HDFS cluster.
    :param client: HDFS client used to query the file and read byte ranges.
    :param content_stat: File metadata to use instead of querying HDFS.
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
    :param max_retries: Reserved for compatibility. The HDFS client handles retries.
    """

    def __init__(
        self,
        hdfs_path: str,
        *,
        client: Any,
        block_size: int = READER_BLOCK_SIZE,
        max_buffer_size: int = READER_MAX_BUFFER_SIZE,
        block_forward: Optional[int] = None,
        max_retries: int = HDFS_MAX_RETRY_TIMES,
        max_workers: Optional[int] = None,
        profile_name: Optional[str] = None,
        content_stat: object = UNKNOWN_STAT,
    ) -> None:
        """Initialize the reader at byte zero using the supplied connection settings."""
        self._path = hdfs_path
        self._client = client
        self._profile_name = profile_name

        super().__init__(
            block_size=block_size,
            max_buffer_size=max_buffer_size,
            block_forward=block_forward,
            max_retries=max_retries,
            max_workers=max_workers,
            content_stat=content_stat,
        )

    def _get_content_size_from_remote(self):
        with raise_hdfs_error(self._path):
            return self._client.status(self._path)["length"]

    @property
    def name(self) -> str:
        """Return the HDFS URL, including the profile name when configured."""
        return "hdfs%s://%s" % (
            f"+{self._profile_name}" if self._profile_name else "",
            self._path,
        )

    def _fetch_response(
        self, start: Optional[int] = None, end: Optional[int] = None
    ) -> dict:
        """Read the inclusive range through the HDFS offset/length interface.

        :param start: First byte offset, defaulting to zero.
        :param end: Last byte offset, or None to read to EOF.
        :returns: The requested bytes as a seekable response body.
        """
        offset = start or 0
        with raise_hdfs_error(self.name):
            with self._client.read(
                self._path,
                offset=offset,
                length=end - offset + 1 if end is not None else None,
            ) as f:
                return {"Body": BytesIO(f.read())}
