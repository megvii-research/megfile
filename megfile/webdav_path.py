import hashlib
import io
import os
import posixpath
import re
import shlex
import subprocess
import time
from functools import cached_property
from logging import getLogger as get_logger
from typing import IO, BinaryIO, Callable, Iterable, Iterator, List, Optional, Tuple
from urllib.parse import quote, unquote, urlsplit

import dateutil.parser
from webdav3.client import Client as WebdavClient
from webdav3.client import WebDavXmlUtils
from webdav3.exceptions import (
    RemoteResourceNotFound,
    ResponseErrorCode,
    WebDavException,
)
from webdav3.urn import Urn

from megfile.config import (
    READER_BLOCK_SIZE,
    READER_MAX_BUFFER_SIZE,
    WEBDAV_MAX_RETRY_TIMES,
)
from megfile.errors import (
    SameFileError,
    _create_missing_ok_generator,
    http_should_retry,
    patch_method,
)
from megfile.interfaces import (
    ContextIterator,
    FileEntry,
    PathLike,
    StatResult,
)
from megfile.lib.compare import is_same_file
from megfile.lib.compat import fspath
from megfile.lib.fnmatch import translate
from megfile.lib.glob import (
    has_magic,
    replace_recursive_wildcard,
    should_recursive_glob,
    split_magic,
)
from megfile.lib.webdav_memory_handler import WebdavMemoryHandler, _webdav_stat
from megfile.lib.webdav_prefetch_reader import WebdavPrefetchReader
from megfile.pathlike import URIPath
from megfile.smart_path import SmartPath
from megfile.utils import (
    _is_pickle,
    binary_open,
    calculate_md5,
    copyfileobj,
    thread_local,
)

_logger = get_logger(__name__)

__all__ = [
    "WebdavPath",
    "is_webdav",
]

WEBDAV_USERNAME = "WEBDAV_USERNAME"
WEBDAV_PASSWORD = "WEBDAV_PASSWORD"
WEBDAV_TOKEN = "WEBDAV_TOKEN"
WEBDAV_TOKEN_COMMAND = "WEBDAV_TOKEN_COMMAND"
WEBDAV_TIMEOUT = "WEBDAV_TIMEOUT"


def _make_stat(info: dict) -> StatResult:
    """Convert WebDAV info dict to StatResult"""
    size = int(info.get("size") or 0)
    # WebDAV returns datetime objects, convert to timestamp
    mtime_str = info.get("modified", "")
    try:
        mtime = dateutil.parser.parse(mtime_str).timestamp()
    except Exception:
        mtime = 0.0

    isdir = info.get("isdir", False)

    return StatResult(
        size=size,
        mtime=mtime,
        isdir=isdir,
        islnk=False,  # WebDAV doesn't support symlinks
        extra=info,
    )


def _make_entry(info: dict, root_relative: str, root_absolute: str) -> FileEntry:
    path = info.get("path", "").rstrip("/")
    name = posixpath.basename(path)
    return FileEntry(
        name,
        posixpath.join(root_absolute, posixpath.relpath(path, root_relative)),
        _make_stat(info),
    )


def provide_connect_info(
    hostname: str,
    username: Optional[str] = None,
    password: Optional[str] = None,
    token: Optional[str] = None,
    token_command: Optional[str] = None,
) -> dict:
    """Provide connection info for WebDAV client"""
    if not username:
        username = os.getenv(WEBDAV_USERNAME)
    if not password:
        password = os.getenv(WEBDAV_PASSWORD)
    if not token:
        token = os.getenv(WEBDAV_TOKEN)
    if not token_command:
        token_command = os.getenv(WEBDAV_TOKEN_COMMAND)

    timeout = int(os.getenv(WEBDAV_TIMEOUT, "30"))

    options = {
        "webdav_hostname": hostname,
        "webdav_timeout": timeout,
        "webdav_disable_check": True,
    }

    if token_command:
        options["webdav_token_command"] = token_command
    elif token:
        options["webdav_token"] = token
    elif username and password:
        options["webdav_login"] = username
        options["webdav_password"] = password

    return options


def _patch_execute_request(
    client: WebdavClient,
    status_forcelist: Iterable[int] = (409, 500, 502, 503, 504),
    max_retries: int = WEBDAV_MAX_RETRY_TIMES,
) -> WebdavClient:
    retry_status_codes = set(status_forcelist)

    def webdav_update_token_by_command():
        cmds = shlex.split(client.webdav.token_command)
        client.webdav.token_command_last_call = time.time()
        client.webdav.token = subprocess.check_output(cmds).decode().strip()
        _logger.debug("update webdav token by command: %s", client.webdav.token_command)

    def webdav_should_retry(error: Exception) -> bool:
        if http_should_retry(error):
            return True
        if (
            isinstance(error, ResponseErrorCode)
            and error.code in retry_status_codes  # pytype: disable=attribute-error
        ):
            return True
        if (
            isinstance(error, ResponseErrorCode)
            and error.code == 401  # pytype: disable=attribute-error
        ):
            token_command = client.webdav.token_command  # pyre-ignore[16]
            last_call = client.webdav.token_command_last_call  # pyre-ignore[16]
            if token_command is not None and time.time() - last_call > 5:
                webdav_update_token_by_command()
                return True
        return False

    def after_callback(response, action, path, data=None, headers_ext=None):
        if response.status_code in status_forcelist:
            response.raise_for_status()
        return response

    def before_callback(action, path, data=None, headers_ext=None):
        # refresh token if needed
        if client.webdav.token_command is not None and not client.webdav.token:
            webdav_update_token_by_command()
        _logger.debug(
            "send http request: %s %r, with parameters: %s, headers: %s",
            action,
            path,
            data,
            headers_ext,
        )

    def retry_callback(error, action, path, data=None, headers_ext=None):
        if data and hasattr(data, "seek"):
            data.seek(0)
        elif isinstance(data, Iterator):
            _logger.warning("Can not retry http request with iterator data")
            raise

    client.execute_request = patch_method(
        client.execute_request,
        max_retries=max_retries,
        should_retry=webdav_should_retry,
        before_callback=before_callback,
        after_callback=after_callback,
        retry_callback=retry_callback,
    )

    return client


def _get_webdav_client(
    hostname: str,
    username: Optional[str] = None,
    password: Optional[str] = None,
    token: Optional[str] = None,
    token_command: Optional[str] = None,
) -> WebdavClient:
    """Get WebDAV client"""
    options = provide_connect_info(hostname, username, password, token, token_command)
    client = WebdavClient(options)
    client.webdav.token_command = options.pop(  # pyre-ignore[16]
        "webdav_token_command", None
    )
    client.webdav.token_command_last_call = 0  # pyre-ignore[16]
    client = _patch_execute_request(client)
    return client


def get_webdav_client(
    hostname: str,
    username: Optional[str] = None,
    password: Optional[str] = None,
    token: Optional[str] = None,
    token_command: Optional[str] = None,
) -> WebdavClient:
    """Get cached WebDAV client"""
    return thread_local(
        f"webdav_client:{hostname},{username},{password},{token},{token_command}",
        _get_webdav_client,
        hostname,
        username,
        password,
        token,
    )


def is_webdav(path: PathLike) -> bool:
    """Test if a path is WebDAV path

    :param path: Path to be tested
    :returns: True if a path is WebDAV path, else False
    """
    path = fspath(path)
    parts = urlsplit(path)
    return parts.scheme in ("webdav", "webdavs")


def _webdav_scan_pairs(
    src_url: PathLike, dst_url: PathLike
) -> Iterator[Tuple[PathLike, PathLike]]:
    for src_file_path in WebdavPath(src_url).scan():
        content_path = src_file_path[len(fspath(src_url)) :]
        if len(content_path) > 0:
            dst_file_path = (
                WebdavPath(dst_url).joinpath(content_path).path_with_protocol
            )
        else:
            dst_file_path = dst_url
        yield src_file_path, dst_file_path


def _webdav_scan(client: WebdavClient, remote_path: str) -> List[dict]:
    directory_urn = Urn(remote_path, directory=True)
    path = Urn.normalize_path(client.get_full_path(directory_urn))
    response = client.execute_request(
        action="list", path=directory_urn.quote(), headers_ext=["Depth: infinity"]
    )
    subfiles = WebDavXmlUtils.parse_get_list_info_response(response.content)
    return [
        subfile
        for subfile in subfiles
        if Urn.compare_path(path, subfile.get("path")) is False
    ]


def _webdav_scandir(client: WebdavClient, remote_path: str) -> List[dict]:
    return client.list(remote_path, get_info=True)


def _webdav_check_accept_ranges(client: WebdavClient, remote_path: str):
    urn = Urn(remote_path)
    response = client.execute_request(action="download", path=urn.quote())
    response.close()
    headers = response.headers
    return headers.get("Accept-Ranges") == "bytes"


@SmartPath.register
class WebdavPath(URIPath):
    """WebDAV protocol

    uri format:
        - webdav://[username[:password]@]hostname[:port]/file_path
        - webdavs://[username[:password]@]hostname[:port]/file_path
    """

    protocol = "webdav"

    def __init__(self, path: "PathLike", *other_paths: "PathLike"):
        super().__init__(path, *other_paths)
        parts = urlsplit(self.path)
        self._urlsplit_parts = parts

        # Normalize scheme to webdav/webdavs
        if parts.scheme == "http":
            self._webdav_scheme = "webdav"
        elif parts.scheme == "https":
            self._webdav_scheme = "webdavs"
        else:
            self._webdav_scheme = parts.scheme

        # Build hostname with scheme
        scheme_for_hostname = "https" if self._webdav_scheme == "webdavs" else "http"
        self._hostname = f"{scheme_for_hostname}://{parts.hostname}"
        if parts.port:
            self._hostname += f":{parts.port}"

        self._remote_path = unquote(parts.path) if parts.path else "/"

    @cached_property
    def parts(self) -> Tuple[str, ...]:
        """A tuple giving access to the path's various components"""
        parts = [self._urlsplit_parts._replace(path="").geturl()]
        path = self._urlsplit_parts.path.lstrip("/")
        if path != "":
            parts.extend(path.split("/"))
        return tuple(parts)

    @property
    def _client(self) -> WebdavClient:
        return get_webdav_client(
            hostname=self._hostname,
            username=self._urlsplit_parts.username,
            password=self._urlsplit_parts.password,
        )

    def _generate_path_object(self, webdav_path: str) -> "WebdavPath":
        """Return a path on the same WebDAV server.

        :param webdav_path: Remote path before URL encoding.
        """
        # Ensure path starts with /
        if not webdav_path.startswith("/"):
            webdav_path = "/" + webdav_path

        new_parts = self._urlsplit_parts._replace(
            scheme=self._webdav_scheme, path=quote(webdav_path, safe="/")
        )
        return self.from_path(new_parts.geturl())

    def exists(self, followlinks: bool = False) -> bool:
        """
        Test if the path exists

        :param followlinks: Ignored for WebDAV (no symlink support)
        :returns: True if the path exists, else False
        """
        try:
            _webdav_stat(self._client, self._remote_path)
            return True
        except RemoteResourceNotFound:
            return False

    def getmtime(self, follow_symlinks: bool = False) -> float:
        """
        Get last-modified time of the file on the given path (in Unix timestamp format).

        :returns: last-modified time
        """
        return self.stat(follow_symlinks=follow_symlinks).mtime

    def getsize(self, follow_symlinks: bool = False) -> int:
        """
        Get file size on the given file path (in bytes).

        :returns: File size
        """
        return self.stat(follow_symlinks=follow_symlinks).size

    def glob(
        self, pattern, recursive: bool = True, missing_ok: bool = True
    ) -> List["WebdavPath"]:
        """Return path list in ascending alphabetical order,
        in which path matches glob pattern

        :param pattern: Glob the given relative pattern
        :param recursive: If False, `**` will not search directory recursively
        :param missing_ok: If False and target path doesn't match any file,
            raise FileNotFoundError
        :returns: A list contains paths match `pathname`
        """
        return list(
            sorted(
                self.iglob(pattern=pattern, recursive=recursive, missing_ok=missing_ok)
            )
        )

    def glob_stat(
        self, pattern, recursive: bool = True, missing_ok: bool = True
    ) -> Iterator[FileEntry]:
        """Return a list contains tuples of path and file stat,
        in ascending alphabetical order, in which path matches glob pattern

        :param pattern: Glob the given relative pattern
        :param recursive: If False, `**` will not search directory recursively
        :param missing_ok: If False and target path doesn't match any file,
            raise FileNotFoundError
        :returns: An iterator contains tuples of path and file stat
        """
        glob_path = self.path_with_protocol
        if pattern:
            glob_path = self.joinpath(pattern).path_with_protocol
        if not recursive:
            glob_path = replace_recursive_wildcard(glob_path)

        def create_generator() -> Iterator[FileEntry]:
            if not has_magic(glob_path):
                path_obj = self.from_path(glob_path)
                if path_obj.exists():
                    yield FileEntry(
                        path_obj.name,
                        path_obj.path_with_protocol,
                        path_obj.stat(),
                    )
                return

            remote_path = self.from_path(glob_path)._remote_path
            top_prefix, wildcard_part = split_magic(remote_path)
            search_dir = wildcard_part.endswith("/")
            recursive_scan = should_recursive_glob(wildcard_part, search_dir)
            compiled_pattern = re.compile(translate(glob_path))
            root = self._generate_path_object(top_prefix)

            scan_func = _webdav_scan if recursive_scan else _webdav_scandir
            try:
                infos = scan_func(root._client, root._remote_path)
            except RemoteResourceNotFound:
                return
            for info in infos:
                entry = _make_entry(info, root._remote_path, root.path_with_protocol)
                match_path = (
                    entry.path + "/" if search_dir and entry.is_dir() else entry.path
                )
                if compiled_pattern.match(match_path):
                    yield entry

        return _create_missing_ok_generator(
            create_generator(),
            missing_ok=missing_ok,
            error=FileNotFoundError("No match any file: %r" % glob_path),
        )

    def iglob(
        self, pattern, recursive: bool = True, missing_ok: bool = True
    ) -> Iterator["WebdavPath"]:
        """Return path iterator in ascending alphabetical order,
        in which path matches glob pattern

        :param pattern: Glob the given relative pattern
        :param recursive: If False, `**` will not search directory recursively
        :param missing_ok: If False and target path doesn't match any file,
            raise FileNotFoundError
        :returns: An iterator contains paths match `pathname`
        """
        for file_entry in self.glob_stat(
            pattern=pattern,
            recursive=recursive,
            missing_ok=missing_ok,
        ):
            yield self.from_path(file_entry.path)

    def is_dir(self, followlinks: bool = False) -> bool:
        """
        Test if a path is directory

        :param followlinks: Ignored for WebDAV
        :returns: True if the path is a directory, else False
        """
        try:
            return _webdav_stat(self._client, self._remote_path)["isdir"]
        except RemoteResourceNotFound:
            return False

    def is_file(self, followlinks: bool = False) -> bool:
        """
        Test if a path is file

        :param followlinks: Ignored for WebDAV
        :returns: True if the path is a file, else False
        """
        try:
            return not _webdav_stat(self._client, self._remote_path)["isdir"]
        except RemoteResourceNotFound:
            return False

    def listdir(self) -> List[str]:
        """
        Get all contents of given WebDAV path.
        The result is in ascending alphabetical order.

        :returns: All contents in ascending alphabetical order
        """
        with self.scandir() as entries:
            return sorted([entry.name for entry in entries])

    def iterdir(self) -> Iterator["WebdavPath"]:
        """
        Get all contents of given WebDAV path.

        :returns: All contents have in the path.
        """
        with self.scandir() as entries:
            for entry in entries:
                yield self.joinpath(entry.name)

    def load(self) -> BinaryIO:
        """Read all content on specified path and write into memory

        User should close the BinaryIO manually

        :returns: Binary stream
        """
        with self.open(mode="rb") as f:
            data = f.read()
        return io.BytesIO(data)

    def mkdir(self, mode=0o777, parents: bool = False, exist_ok: bool = False):
        """
        Make a directory on WebDAV

        :param mode: Ignored for WebDAV
        :param parents: If parents is true, any missing parents are created
        :param exist_ok: If False and target directory exists, raise FileExistsError
        """
        if self.exists():
            if not exist_ok:
                raise FileExistsError(f"File exists: '{self.path_with_protocol}'")
            return

        if parents:
            parent_path_objects = []
            for parent_path_object in self.parents:
                if parent_path_object.exists():
                    break
                else:
                    parent_path_objects.append(parent_path_object)
            for parent_path_object in parent_path_objects[::-1]:
                parent_path_object.mkdir(mode=mode, parents=False, exist_ok=True)

        try:
            self._client.mkdir(self._remote_path)
        except WebDavException:
            # Catch exception when mkdir concurrently
            if not self.exists():
                raise

    def realpath(self) -> str:
        """Return the real path of given path

        :returns: Real path of given path
        """
        return self.path_with_protocol

    def _is_same_backend(self, other: "WebdavPath") -> bool:
        """Check if two paths are on the same WebDAV backend"""
        return (
            self._hostname == other._hostname
            and self._urlsplit_parts.username == other._urlsplit_parts.username
            and self._urlsplit_parts.password == other._urlsplit_parts.password
        )

    def _is_same_protocol(self, path):
        """Check if path is a WebDAV path"""
        return is_webdav(path)

    def rename(
        self, dst_path: PathLike, overwrite: bool = True, recursive: bool = True
    ) -> "WebdavPath":
        """
        Rename file on WebDAV

        :param dst_path: Given destination path
        :param overwrite: whether or not overwrite file when exists
        :param recursive: whether or not rename directory recursively
        """
        if not self._is_same_protocol(dst_path):
            raise OSError("Not a %s path: %r" % (self.protocol, dst_path))

        dst_path = self.from_path(str(dst_path).rstrip("/"))
        src_stat = self.stat()
        if src_stat.is_dir() and not recursive:
            raise IsADirectoryError("Is a directory: %r" % self.path_with_protocol)

        if self._is_same_backend(dst_path):
            if overwrite:
                dst_path.remove(missing_ok=True)
            self._client.move(
                self._remote_path, dst_path._remote_path, overwrite=overwrite
            )
        else:
            if src_stat.is_dir():
                for file_entry in self.scandir():
                    self.from_path(file_entry.path).rename(
                        dst_path.joinpath(file_entry.name),
                        overwrite=overwrite,
                        recursive=recursive,
                    )
                self.rmdir()
            else:
                if overwrite or not dst_path.exists():
                    with self.open("rb") as fsrc:
                        with dst_path.open("wb") as fdst:
                            copyfileobj(fsrc, fdst)
                self.unlink()

        return dst_path

    def replace(self, dst_path: PathLike, overwrite: bool = True) -> "WebdavPath":
        """
        Move file on WebDAV

        :param dst_path: Given destination path
        :param overwrite: whether or not overwrite file when exists
        """
        return self.rename(dst_path=dst_path, overwrite=overwrite)

    def remove(self, missing_ok: bool = False) -> None:
        """
        Remove the file or directory on WebDAV

        :param missing_ok: if False and target file/directory not exists,
            raise FileNotFoundError
        """
        if missing_ok and not self.exists():
            return
        try:
            self._client.clean(self._remote_path)
        except RemoteResourceNotFound:
            if not missing_ok:
                raise FileNotFoundError("No such file: %r" % self.path_with_protocol)

    def scan(self, missing_ok: bool = True, followlinks: bool = False) -> Iterator[str]:
        """
        Iteratively traverse only files in given directory, in alphabetical order.

        :param missing_ok: If False and there's no file, raise FileNotFoundError
        :returns: A file path generator
        """
        scan_stat_iter = self.scan_stat(missing_ok=missing_ok, followlinks=followlinks)

        for file_entry in scan_stat_iter:
            yield file_entry.path

    def scan_stat(
        self, missing_ok: bool = True, followlinks: bool = False
    ) -> Iterator[FileEntry]:
        """
        Iteratively traverse only files in given directory, in alphabetical order.

        :param missing_ok: If False and there's no file, raise FileNotFoundError
        :returns: A file path generator yielding FileEntry objects
        """

        def create_generator() -> Iterator[FileEntry]:
            stat = self._stat_or_none()
            if stat is None:
                return

            if stat.is_file():
                yield FileEntry(
                    self.name,
                    self.path_with_protocol,
                    stat,
                )
                return

            for info in _webdav_scan(self._client, self._remote_path):
                entry = _make_entry(info, self._remote_path, self.path_with_protocol)
                if entry.is_dir():
                    continue
                yield entry

        return _create_missing_ok_generator(
            create_generator(),
            missing_ok=missing_ok,
            error=FileNotFoundError(
                "No match any file in: %r" % self.path_with_protocol
            ),
        )

    def scandir(self) -> ContextIterator:
        """
        Get all content of given file path.

        :returns: An iterator contains all contents
        """
        stat = self._stat_or_none()
        if stat is None:
            raise FileNotFoundError(
                "No such file or directory: %r" % self.path_with_protocol
            )
        if not stat.is_dir():
            raise NotADirectoryError(f"Not a directory: '{self.path_with_protocol}'")

        def create_generator():
            for info in _webdav_scandir(self._client, self._remote_path):
                yield _make_entry(info, self._remote_path, self.path_with_protocol)

        return ContextIterator(create_generator())

    def stat(self, follow_symlinks=True) -> StatResult:
        """
        Get StatResult of file on WebDAV

        :returns: StatResult
        """
        try:
            info = _webdav_stat(self._client, self._remote_path)
            return _make_stat(info)
        except RemoteResourceNotFound:
            raise FileNotFoundError("No such file: %r" % self.path_with_protocol)

    def unlink(self, missing_ok: bool = False) -> None:
        """
        Remove the file on WebDAV

        :param missing_ok: if False and target file not exists, raise FileNotFoundError
        """
        stat = self._stat_or_none()
        if stat is None:
            if missing_ok:
                return
            raise FileNotFoundError("No such file: %r" % self.path_with_protocol)
        if stat.is_dir():
            raise IsADirectoryError(f"Is a directory: '{self.path_with_protocol}'")
        try:
            self._client.clean(self._remote_path)
        except RemoteResourceNotFound:
            if not missing_ok:
                raise FileNotFoundError("No such file: %r" % self.path_with_protocol)

    def walk(
        self, followlinks: bool = False
    ) -> Iterator[Tuple[str, List[str], List[str]]]:
        """
        Generate the file names in a directory tree by walking the tree top-down.

        :param followlinks: Ignored for WebDAV
        :returns: A 3-tuple generator (root, dirs, files)
        """
        stat = self._stat_or_none()
        if stat is None or stat.is_file():
            return

        stack = [self]
        while stack:
            root_path = stack.pop()
            dirs, files = [], []

            for info in _webdav_scandir(root_path._client, root_path._remote_path):
                entry = _make_entry(
                    info, root_path._remote_path, root_path.path_with_protocol
                )
                if entry.is_dir():
                    dirs.append(entry.name)
                else:
                    files.append(entry.name)

            dirs = sorted(dirs)
            files = sorted(files)

            yield root_path.path_with_protocol, dirs, files

            stack.extend(root_path.joinpath(directory) for directory in reversed(dirs))

    def resolve(self, strict=False) -> "WebdavPath":
        """Return the absolute path

        :param strict: Ignored for WebDAV
        :return: Absolute path
        """
        return self

    def md5(self, recalculate: bool = False, followlinks: bool = False):
        """
        Calculate the md5 value of the file

        :param recalculate: Ignored for WebDAV
        :param followlinks: Ignored for WebDAV
        :returns: md5 of file
        """
        if self.is_dir():
            hash_md5 = hashlib.md5()
            for file_name in self.listdir():
                chunk = (
                    self.joinpath(file_name)
                    .md5(recalculate=recalculate, followlinks=followlinks)
                    .encode()
                )
                hash_md5.update(chunk)
            return hash_md5.hexdigest()

        with self.open("rb") as src:
            md5 = calculate_md5(src)
        return md5

    def is_symlink(self) -> bool:
        """WebDAV doesn't support symlinks

        :return: Always False
        """
        return False

    def cwd(self) -> "WebdavPath":
        """Return current working directory (root path)

        :returns: Root WebDAV path
        """
        return self._generate_path_object("/")

    def save(self, file_object: BinaryIO):
        """Write the opened binary stream to path

        :param file_object: stream to be read
        """
        with self.open(mode="wb") as output:
            output.write(file_object.read())

    @binary_open
    def open(
        self,
        mode: str = "rb",
        *,
        max_workers: Optional[int] = None,
        max_buffer_size: int = READER_MAX_BUFFER_SIZE,
        block_forward: Optional[int] = None,
        block_size: int = READER_BLOCK_SIZE,
        atomic: bool = False,
        **kwargs,
    ) -> IO:
        """Open a WebDAV file for reading or writing.

        Read-only handles use a seekable prefetch reader when the server
        supports byte ranges. Other requests use an in-memory file handler.

        :param mode: File mode, such as ``rb`` for binary reads.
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
        :param atomic: Abort pending writes if the context exits with an exception.
        :returns: A file-like object in the requested mode.
        :raises ValueError: If the mode is unsupported or the window is too large.
        """
        stat = self._stat_or_none()

        if "x" in mode and stat is not None:
            raise FileExistsError("File exists: %r" % self.path_with_protocol)
        if stat is not None and stat.is_dir():
            raise IsADirectoryError("Is a directory: %r" % self.path_with_protocol)
        if "w" in mode or "x" in mode or "a" in mode:
            self.parent.mkdir(parents=True, exist_ok=True)
        elif stat is None:
            raise FileNotFoundError("No such file: %r" % self.path_with_protocol)

        if mode == "rb":
            if _webdav_check_accept_ranges(self._client, self._remote_path):
                reader = WebdavPrefetchReader(
                    self._remote_path,
                    client=self._client,
                    content_stat=stat,
                    block_size=block_size,
                    max_buffer_size=max_buffer_size,
                    block_forward=block_forward,
                    max_retries=WEBDAV_MAX_RETRY_TIMES,
                    max_workers=max_workers,
                )
                if _is_pickle(reader):
                    reader = io.BufferedReader(reader)  # type: ignore
                return reader

        return WebdavMemoryHandler(
            self._remote_path,
            mode,
            webdav_client=self._client,
            name=self.path_with_protocol,
            atomic=atomic,
            content_stat=stat,
        )

    def chmod(self, mode: int, *, follow_symlinks: bool = True):
        """
        WebDAV doesn't support chmod

        :param mode: Ignored
        :param follow_symlinks: Ignored
        """
        _logger.warning("WebDAV does not support chmod operation")

    def absolute(self) -> "WebdavPath":
        """
        Make the path absolute

        :returns: Absolute path
        """
        return self

    def rmdir(self):
        """
        Remove this directory. The directory must be empty.
        """
        if len(self.listdir()) > 0:
            raise OSError(f"Directory not empty: '{self.path_with_protocol}'")
        self._client.clean(self._remote_path)

    def copy(
        self,
        dst_path: PathLike,
        callback: Optional[Callable[[int], None]] = None,
        followlinks: bool = False,
        overwrite: bool = True,
    ):
        """
        Copy the file to the given destination path.

        :param dst_path: The destination path
        :param callback: Optional callback for progress
        :param followlinks: Ignored for WebDAV
        :param overwrite: whether to overwrite existing file
        """
        if not self._is_same_protocol(dst_path):
            raise OSError("Not a %s path: %r" % (self.protocol, dst_path))
        if str(dst_path).endswith("/"):
            raise IsADirectoryError("Is a directory: %r" % dst_path)

        dst_path = self.from_path(dst_path)
        src_stat = self.stat()
        if src_stat.is_dir():
            raise IsADirectoryError("Is a directory: %r" % self.path_with_protocol)

        if not overwrite and dst_path.exists():
            return

        dst_path.parent.makedirs(exist_ok=True)

        if self._is_same_backend(dst_path):
            if self._remote_path == dst_path._remote_path:
                raise SameFileError(
                    f"'{self.path}' and '{dst_path.path}' are the same file"
                )
            self._client.copy(self._remote_path, dst_path._remote_path)
            if callback:
                callback(src_stat.size)
        else:
            with self.open("rb") as fsrc:
                with dst_path.open("wb") as fdst:
                    copyfileobj(fsrc, fdst, callback)

    def sync(
        self,
        dst_path: PathLike,
        followlinks: bool = False,
        force: bool = False,
        overwrite: bool = True,
    ):
        """Copy file/directory to dst_path

        :param dst_path: Given destination path
        :param followlinks: Ignored for WebDAV
        :param force: Sync forcibly
        :param overwrite: whether to overwrite existing file
        """
        if not self._is_same_protocol(dst_path):
            raise OSError("Not a %s path: %r" % (self.protocol, dst_path))

        for src_file_path, dst_file_path in _webdav_scan_pairs(
            self.path_with_protocol, dst_path
        ):
            dst_path_obj = self.from_path(dst_file_path)
            src_path_obj = self.from_path(src_file_path)

            if force:
                pass
            elif not overwrite and dst_path_obj.exists():
                continue
            elif dst_path_obj.exists() and is_same_file(
                src_path_obj.stat(), dst_path_obj.stat(), "copy"
            ):
                continue

            src_path_obj.copy(
                dst_file_path,
                followlinks=followlinks,
                overwrite=True,
            )


@SmartPath.register
class WebdavsPath(WebdavPath):
    protocol = "webdavs"
