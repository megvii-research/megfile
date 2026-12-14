import time
from copy import deepcopy
from functools import partial
from io import BufferedReader, BytesIO
from logging import getLogger as get_logger
from threading import Lock
from typing import Dict, Iterable, Iterator, Optional, Tuple, Union

import requests
from urllib3 import HTTPResponse

from megfile.config import (
    HTTP_MAX_RETRY_TIMES,
    READER_BLOCK_SIZE,
    READER_MAX_BUFFER_SIZE,
)
from megfile.errors import http_should_retry, patch_method, translate_http_error
from megfile.interfaces import PathLike, Readable, StatResult, URIPath
from megfile.lib.compat import fspath
from megfile.lib.http_prefetch_reader import DEFAULT_TIMEOUT, HttpPrefetchReader
from megfile.lib.url import get_url_scheme
from megfile.smart_path import SmartPath
from megfile.utils import _is_pickle, binary_open, cached_property

__all__ = [
    "HttpPath",
    "HttpsPath",
    "get_http_session",
    "is_http",
]

_logger = get_logger(__name__)

DEFAULT_REQUEST_KWARGS = {
    "timeout": DEFAULT_TIMEOUT,
}


def get_http_session(
    timeout: Optional[Union[int, Tuple[int, int]]] = DEFAULT_TIMEOUT,
    status_forcelist: Iterable[int] = (500, 502, 503, 504),
    params: Optional[Dict[str, str]] = None,
    headers: Optional[Dict[str, str]] = None,
    cookies: Optional[Dict[str, str]] = None,
    trust_env: bool = True,
    **kwargs,
) -> requests.Session:
    session = requests.Session()
    session.params.update(params or {})  # type: ignore
    session.headers.update(headers or {})
    session.cookies.update(cookies or {})
    session.trust_env = trust_env
    retry_status_codes = set(status_forcelist)

    def after_callback(response, *args, **kwargs):
        if response.status_code in retry_status_codes:
            response.raise_for_status()
        return response

    def before_callback(method, url, **kwargs):
        _logger.debug(
            "send http request: %s %r, with parameters: %s", method, url, kwargs
        )

    def retry_callback(
        error,
        method,
        url,
        data=None,
        files=None,
        **kwargs,
    ):
        if data and hasattr(data, "seek"):
            data.seek(0)
        elif isinstance(data, Iterator):
            _logger.warning("Can not retry http request with iterator data")
            raise
        if files:

            def seek_or_reopen(file_object):
                if isinstance(file_object, (str, bytes)):
                    return file_object
                elif hasattr(file_object, "seek"):
                    file_object.seek(0)
                    return file_object
                elif hasattr(file_object, "name"):
                    with SmartPath(file_object.name).open("rb") as f:
                        return BytesIO(f.read())
                else:
                    _logger.warning(
                        "Can not retry http request, because the file object "
                        'is not seekable and not support "name"'
                    )
                    raise

            for key, file_info in files.items():
                if hasattr(file_info, "seek"):
                    file_info.seek(0)
                elif isinstance(file_info, (tuple, list)) and len(file_info) >= 2:
                    file_info = list(file_info)
                    file_info[1] = seek_or_reopen(file_info[1])
                    files[key] = file_info

    session.request = patch_method(
        partial(session.request, timeout=timeout, **kwargs),
        max_retries=HTTP_MAX_RETRY_TIMES,
        should_retry=http_should_retry,
        before_callback=before_callback,
        after_callback=after_callback,
        retry_callback=retry_callback,
    )
    return session


def is_http(path: PathLike) -> bool:
    """http scheme definition: http(s)://domain/path

    :param path: Path to be tested
    :returns: True if path is http url, else False
    """

    path = fspath(path)
    if not isinstance(path, str) or not (
        path.startswith("http://") or path.startswith("https://")
    ):
        return False

    scheme = get_url_scheme(path)
    return scheme == "http" or scheme == "https"


def _make_stat(headers) -> StatResult:
    size = headers.get("Content-Length")
    if size:
        size = int(size)
    else:
        size = 0

    last_modified = headers.get("Last-Modified")
    if last_modified:
        last_modified = time.mktime(
            time.strptime(last_modified, "%a, %d %b %Y %H:%M:%S %Z")
        )
    else:
        last_modified = 0.0

    return StatResult(
        size=size,
        mtime=last_modified,
        isdir=False,
        islnk=False,
        extra=headers,
    )


@SmartPath.register
class HttpPath(URIPath):
    protocol = "http"

    def __init__(self, path: PathLike, *other_paths: PathLike):
        super().__init__(path, *other_paths)

        if fspath(path).startswith("https://"):
            self.protocol = "https"
        self.request_kwargs = deepcopy(DEFAULT_REQUEST_KWARGS)

    @cached_property
    def session(self):
        return get_http_session(status_forcelist=(), **self.request_kwargs)

    @binary_open
    def open(
        self,
        mode: str = "rb",
        *,
        max_workers: Optional[int] = None,
        max_buffer_size: int = READER_MAX_BUFFER_SIZE,
        block_forward: Optional[int] = None,
        block_size: int = READER_BLOCK_SIZE,
        **kwargs,
    ) -> Union[BufferedReader, HttpPrefetchReader]:
        """Open an HTTP or HTTPS response for reading.

        The reader uses range requests when the server advertises byte ranges,
        the content spans at least two full blocks and no content encoding is
        present. Otherwise it streams the response without block prefetching.

        :param mode: Text (``r``) or binary (``rb``) read mode.
        :param encoding: Text encoding for text mode.
        :param errors: Error handling policy for text mode.
        :param max_workers: Private download thread count. The default ``None``
            uses the shared thread pool.
        :param block_size: Size of each download block in bytes (default 8 MiB).
        :param max_buffer_size: Read cache budget in bytes (default 128 MiB).
            Zero disables caching and read-ahead.
        :param block_forward: Number of blocks to prefetch beyond the current block.
            With ``None`` (default), the window starts at zero, grows as sequential
            reads cross block boundaries and resets to zero on a seek outside it.
            If you know you will read sequentially, pass a positive integer such as
            ``block_forward=8`` to skip gradual growth and use a fixed window from
            the first read. Set ``0`` to disable read-ahead.
        :returns: A file-like object in the requested mode.
        :raises ValueError: If the mode is unsupported or the window is too large.
        """
        if mode not in ("rb",):
            raise ValueError("unacceptable mode: %r" % mode)

        response = None
        try:
            response = self.session.get(self.path_with_protocol, stream=True)
            response.raise_for_status()
        except Exception as error:
            if response:
                response.close()
            raise translate_http_error(error, self.path_with_protocol)

        headers = response.headers
        content_stat = _make_stat(headers)
        content_size = content_stat.size
        if (
            headers.get("Accept-Ranges") == "bytes"
            and content_size >= block_size * 2
            and not headers.get("Content-Encoding")
        ):
            response.close()

            reader = HttpPrefetchReader(
                self,
                session=self.session,
                content_size=content_size,
                content_stat=content_stat,
                block_size=block_size,
                max_buffer_size=max_buffer_size,
                block_forward=block_forward,
                max_retries=HTTP_MAX_RETRY_TIMES,
                max_workers=max_workers,
            )
            if _is_pickle(reader):
                reader = BufferedReader(reader)  # type: ignore
            return reader

        response.raw.name = self.path_with_protocol
        # TODO: When python version must bigger than 3.10,
        # use urllib3>=2.0.0 instead of 'Response'
        # response.raw.auto_close = False
        # response.raw.decode_content = True
        # return BufferedReader(response.raw)
        return BufferedReader(Response(response.raw))  # type: ignore

    def stat(self, follow_symlinks=True) -> StatResult:
        """
        Get StatResult of http_url response, including size and mtime,
        referring to http_getsize and http_getmtime

        :param follow_symlinks: Ignore this parameter, just for compatibility
        :returns: StatResult
        :raises: HttpPermissionError, HttpFileNotFoundError
        """
        try:
            with self.session.get(self.path_with_protocol, stream=True) as response:
                response.raise_for_status()
                headers = response.headers
        except Exception as error:
            raise translate_http_error(error, self.path_with_protocol)

        return _make_stat(headers)

    def getsize(self, follow_symlinks: bool = False) -> int:
        """
        Get file size on the given http_url path.

        If http response header don't support Content-Length, will return None

        :param follow_symlinks: Ignore this parameter, just for compatibility
        :returns: File size (in bytes)
        :raises: HttpPermissionError, HttpFileNotFoundError
        """
        return self.stat().size

    def getmtime(self, follow_symlinks: bool = False) -> float:
        """
        Get Last-Modified time of the http request on the given http_url path.

        If http response header don't support Last-Modified, will return None

        :param follow_symlinks: Ignore this parameter, just for compatibility
        :returns: Last-Modified time (in Unix timestamp format)
        :raises: HttpPermissionError, HttpFileNotFoundError
        """
        return self.stat().mtime

    def is_file(self, followlinks: bool = False) -> bool:
        """Test if http path exists

        :param followlinks: ignore this parameter, just for compatibility
        :type followlinks: bool, optional
        :return: return True if exists
        :rtype: bool
        """
        try:
            with self.session.get(self.path_with_protocol, stream=True) as response:
                if response.status_code == 404:
                    return False
                return True
        except requests.exceptions.ConnectionError:
            return False

    exists = is_file


@SmartPath.register
class HttpsPath(HttpPath):
    protocol = "https"


class Response(Readable[bytes]):
    def __init__(self, raw: HTTPResponse) -> None:
        super().__init__()

        raw.auto_close = False
        self._block_size = 128 * 2**10  # 128KB
        self._raw = raw
        self._offset = 0
        self._buffer = BytesIO()
        self._lock = Lock()

    @property
    def name(self):
        return self._raw.name

    @property
    def mode(self):
        return "rb"

    def tell(self) -> int:
        return self._offset

    def _clear_buffer(self) -> None:
        self._buffer.seek(0)
        self._buffer.truncate()

    def read(self, size: Optional[int] = None) -> bytes:
        if size == 0:
            return b""
        if size is not None and size < 0:
            size = None

        with self._lock:
            while not size or self._buffer.tell() < size:
                data = self._raw.read(self._block_size, decode_content=True)
                if not data:
                    break
                self._buffer.write(data)
            self._buffer.seek(0)
            content = self._buffer.read(size)
            residue = self._buffer.read()
            self._clear_buffer()
            if residue:
                self._buffer.write(residue)
            self._offset += len(content)
        return content

    def readline(self, size: Optional[int] = None) -> bytes:
        if size == 0:
            return b""
        if size is not None and size < 0:
            size = None

        with self._lock:
            self._buffer.seek(0)
            buffer = self._buffer.read()
            self._clear_buffer()
            if b"\n" in buffer:
                content = buffer[: buffer.index(b"\n") + 1]
                if size:
                    content = content[:size]
                self._buffer.write(buffer[len(content) :])
            elif size and len(buffer) >= size:
                content = buffer[:size]
                self._buffer.write(buffer[size:])
            else:
                content = None
                self._buffer.write(buffer)
                while True:
                    if size and self._buffer.tell() >= size:
                        break
                    data = self._raw.read(self._block_size, decode_content=True)
                    if not data:
                        break
                    elif b"\n" in data:
                        last_content, residue = data.split(b"\n", 1)
                        self._buffer.write(last_content)
                        self._buffer.write(b"\n")
                        self._buffer.seek(0)
                        content = self._buffer.read()
                        self._clear_buffer()
                        if size and len(content) > size:
                            self._buffer.write(content[size:])
                            content = content[:size]
                        if residue:
                            self._buffer.write(residue)
                        break
                    else:
                        self._buffer.write(data)

                if content is None:
                    self._buffer.seek(0)
                    content = self._buffer.read(size)
                    residue = self._buffer.read()
                    self._clear_buffer()
                    if residue:
                        self._buffer.write(residue)
            self._offset += len(content)
        return content

    def _close(self) -> None:
        return self._raw.close()
