import io
import os
import posixpath
import shutil
from datetime import datetime
from typing import Dict, Iterator, List

import pytest
from pyfakefs.fake_filesystem import FakeFilesystem
from pytest_mock import MockerFixture
from webdav3.exceptions import (
    RemoteResourceNotFound,
    ResponseErrorCode,
)

from megfile import smart_copy
from megfile.errors import SameFileError
from megfile.webdav_path import WebdavPath, _patch_execute_request
from tests.compat import webdav

from .test_http import FakeResponse  # noqa: F401


class FakeWebdavClient:
    """Mock WebDAV client that uses local filesystem"""

    chunk_size = 8192

    def __init__(self, options: dict = {}):
        self.options = options
        self.info_calls = []
        self.check_calls = []

    def _relative_path(self, path: str) -> str:
        # XXX: pyfakefs not work in python3.14 when path is absolute
        if path.startswith("/"):
            return f".{path}"
        return path

    def execute_request(self, action: str, path: str):
        """Mock execute_request method"""
        return FakeResponse()

    def check(self, path: str) -> bool:
        """Check if path exists"""
        self.check_calls.append(path)
        path = self._relative_path(path)
        return os.path.exists(path)

    def is_dir(self, path: str) -> bool:
        """Check if path is a directory"""
        path = self._relative_path(path)
        return os.path.isdir(path)

    def list(self, path: str, get_info: bool = False) -> List:
        """List directory contents"""
        local_path = self._relative_path(path)

        if not get_info:
            return os.listdir(local_path)

        items = []
        for name in os.listdir(local_path):
            item_path = os.path.join(local_path, name)
            stat = os.stat(item_path)
            items.append(
                {
                    "path": posixpath.join(path, name),
                    "size": stat.st_size,
                    "modified": datetime.fromtimestamp(stat.st_mtime).isoformat(),
                    "isdir": os.path.isdir(item_path),
                }
            )
        return items

    def info(self, path: str) -> Dict:
        """Get file/directory info"""
        self.info_calls.append(path)
        path = self._relative_path(path)
        if not os.path.exists(path):
            raise RemoteResourceNotFound(path)

        stat = os.stat(path)
        return {
            "path": path,
            "size": stat.st_size,
            "modified": datetime.fromtimestamp(stat.st_mtime).isoformat(),
            "isdir": os.path.isdir(path),
        }

    def mkdir(self, path: str):
        """Create directory"""
        path = self._relative_path(path)
        os.mkdir(path)

    def clean(self, path: str):
        """Remove file or directory"""
        path = self._relative_path(path)
        if not os.path.exists(path):
            raise RemoteResourceNotFound(path)

        if os.path.isdir(path):
            shutil.rmtree(path)
        else:
            os.unlink(path)

    def copy(self, src: str, dst: str):
        """Copy file or directory"""
        src = self._relative_path(src)
        dst = self._relative_path(dst)
        if os.path.isdir(src):
            shutil.copytree(src, dst)
        else:
            shutil.copy2(src, dst)

    def move(self, src: str, dst: str, overwrite: bool = False):
        """Move/rename file or directory"""
        src = self._relative_path(src)
        dst = self._relative_path(dst)
        if overwrite and os.path.exists(dst):
            if os.path.isdir(dst):
                shutil.rmtree(dst)
            else:
                os.unlink(dst)
        # Create parent directory if needed
        parent = os.path.dirname(dst)
        if parent and not os.path.exists(parent):
            os.makedirs(parent)
        shutil.move(src, dst)

    def download_from(self, buffer: io.BytesIO, remote_path: str):
        """Download file to buffer"""
        remote_path = self._relative_path(remote_path)
        with open(remote_path, "rb") as f:
            buffer.write(f.read())

    def upload_to(self, buffer: io.BytesIO, remote_path: str):
        """Upload buffer to file"""
        remote_path = self._relative_path(remote_path)
        # Create parent directory if needed
        parent = os.path.dirname(remote_path)
        if parent and not os.path.exists(parent):
            os.makedirs(parent)
        with open(remote_path, "wb") as f:
            f.write(buffer.read())


@pytest.fixture
def webdav_mocker(fs: FakeFilesystem, mocker: MockerFixture) -> FakeWebdavClient:
    """Give each test its own WebDAV client outside the thread-local cache."""

    client = FakeWebdavClient()

    def fake_webdav_stat(client, path: str) -> Dict:
        return client.info(path)

    def fake_webdav_scan(client, path: str) -> Iterator[Dict]:
        for info in client.list(path, get_info=True):
            if info["isdir"]:
                yield from fake_webdav_scan(client, info["path"])
            yield info

    def fake_webdav_download_from(client, buff, path: str) -> Dict:
        return client.download_from(buff, path)

    mocker.patch("megfile.webdav_path.get_webdav_client", return_value=client)
    mocker.patch("megfile.webdav_path._webdav_stat", side_effect=fake_webdav_stat)
    mocker.patch("megfile.webdav_path._webdav_scan", side_effect=fake_webdav_scan)
    mocker.patch(
        "megfile.lib.webdav_memory_handler._webdav_stat", side_effect=fake_webdav_stat
    )
    mocker.patch(
        "megfile.lib.webdav_memory_handler._webdav_download_from",
        side_effect=fake_webdav_download_from,
    )
    return client


def test_is_webdav():
    assert webdav.is_webdav("webdav://host/data") is True
    assert webdav.is_webdav("webdavs://host/data") is True
    assert webdav.is_webdav("http://host/data") is False
    assert webdav.is_webdav("https://host/data") is False
    assert webdav.is_webdav("ftp://host/data") is False
    assert webdav.is_webdav("sftp://host/data") is False


def test_webdav_response_409_retry():
    class Client:
        def __init__(self):
            self.calls = 0
            self.webdav = type("Webdav", (), {"token_command": None})()

        def execute_request(self, action, path, data=None, headers_ext=None):
            self.calls += 1
            if self.calls == 1:
                data.read()
                raise ResponseErrorCode(
                    url="https://example.com/file", code=409, message=b"Conflict"
                )
            assert data.tell() == 0
            response = FakeResponse()
            response.status_code = 200
            response.content = b"<xml/>"
            return response

        def get_url(self, path):
            return "https://example.com" + path

    client = Client()
    _patch_execute_request(client, max_retries=2)

    response = client.execute_request("upload", "/file", data=io.BytesIO(b"content"))

    assert client.calls == 2
    assert response.content == b"<xml/>"


def test_webdav_glob(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    webdav.webdav_makedirs("webdav://host/A/a")
    webdav.webdav_makedirs("webdav://host/A/b")
    webdav.webdav_makedirs("webdav://host/A/b/c")
    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("1.json")

    with webdav.webdav_open("webdav://host/A/b/file.json", "w") as f:
        f.write("file")

    assert sorted(webdav.webdav_glob("webdav://host/A/*")) == [
        "webdav://host/A/1.json",
        "webdav://host/A/a",
        "webdav://host/A/b",
    ]
    assert list(sorted(webdav.webdav_iglob("webdav://host/A/*"))) == [
        "webdav://host/A/1.json",
        "webdav://host/A/a",
        "webdav://host/A/b",
    ]
    assert sorted(webdav.webdav_glob("webdav://host/A/**/*.json")) == [
        "webdav://host/A/1.json",
        "webdav://host/A/b/file.json",
    ]
    assert webdav.webdav_glob("webdav://host/A/*/*.json") == [
        "webdav://host/A/b/file.json",
    ]
    assert webdav.webdav_glob("webdav://host/A/*/*.json", recursive=False) == [
        "webdav://host/A/b/file.json",
    ]
    assert webdav.webdav_glob("webdav://host/A/b/file.json") == [
        "webdav://host/A/b/file.json",
    ]
    assert [
        file_entry.path
        for file_entry in sorted(webdav.webdav_glob_stat("webdav://host/A/*"))
    ] == [
        "webdav://host/A/1.json",
        "webdav://host/A/a",
        "webdav://host/A/b",
    ]


def test_webdav_isdir_webdav_isfile(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A/B", parents=True)

    with webdav.webdav_open("webdav://host/A/B/file", "w") as f:
        f.write("test")

    assert webdav.webdav_isdir("webdav://host/A/B") is True
    assert webdav.webdav_isdir("webdav://host/A/B/file") is False
    assert webdav.webdav_isfile("webdav://host/A/B/file") is True
    assert webdav.webdav_isfile("webdav://host/A/B") is False
    assert webdav.webdav_isfile("webdav://host/A/C") is False


def test_webdav_exists(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A/B", parents=True)

    with webdav.webdav_open("webdav://host/A/B/file", "w") as f:
        f.write("test")

    assert webdav.webdav_exists("webdav://host/A/B/file") is True
    assert webdav.webdav_exists("webdav://host/A/B") is True
    assert webdav.webdav_exists("webdav://host/A/C") is False


def test_webdav_scandir(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    webdav.webdav_makedirs("webdav://host/A/a")
    webdav.webdav_makedirs("webdav://host/A/b")
    webdav.webdav_makedirs("webdav://host/A/b/c")
    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("1.json")

    with webdav.webdav_open("webdav://host/A/b/file.json", "w") as f:
        f.write("file")

    assert sorted(
        [file_entry.path for file_entry in webdav.webdav_scandir("webdav://host/A")]
    ) == [
        "webdav://host/A/1.json",
        "webdav://host/A/a",
        "webdav://host/A/b",
    ]

    with pytest.raises(FileNotFoundError):
        list(webdav.webdav_scandir("webdav://host/A/not_found"))

    with pytest.raises(NotADirectoryError):
        list(webdav.webdav_scandir("webdav://host/A/1.json"))


def test_webdav_stat(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/test", "w") as f:
        f.write("test")

    stat = webdav.webdav_stat("webdav://host/A/test")
    os_stat = os.stat("/A/test")
    assert stat.size == os_stat.st_size
    assert stat.isdir is False
    assert stat.islnk is False  # WebDAV doesn't support symlinks

    # Use approximate comparison for mtime due to floating point precision
    assert (
        abs(webdav.webdav_getmtime("webdav://host/A/test") - os_stat.st_mtime) < 0.001
    )
    assert webdav.webdav_getsize("webdav://host/A/test") == os_stat.st_size


def test_webdav_listdir(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    webdav.webdav_makedirs("webdav://host/A/a")
    webdav.webdav_makedirs("webdav://host/A/b")
    webdav.webdav_makedirs("webdav://host/A/b/c")
    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("1.json")

    assert webdav.webdav_listdir("webdav://host/A") == ["1.json", "a", "b"]


def test_webdav_load_from(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/test", "w") as f:
        f.write("test")
    assert webdav.webdav_load_from("webdav://host/A/test").read() == b"test"


def test_webdav_makedirs(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A/B/C", parents=True)
    assert webdav.webdav_exists("webdav://host/A/B/C") is True

    with pytest.raises(FileExistsError):
        webdav.webdav_makedirs("webdav://host/A/B/C")

    with pytest.raises(FileNotFoundError):
        webdav.webdav_makedirs("webdav://host/D/B/C")


def test_webdav_realpath(webdav_mocker):
    # WebDAV doesn't resolve paths like SFTP, just returns the path
    assert webdav.webdav_realpath("webdav://host/A/../B/C") == "webdav://host/A/../B/C"


def test_webdav_rename(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/test", "w") as f:
        f.write("test")

    webdav.webdav_rename("webdav://host/A/test", "webdav://host/A/test2")
    assert webdav.webdav_exists("webdav://host/A/test") is False
    assert webdav.webdav_exists("webdav://host/A/test2") is True

    webdav.webdav_rename("webdav://host/A", "webdav://host/A2")
    assert webdav.webdav_exists("webdav://host/A/test2") is False
    assert webdav.webdav_exists("webdav://host/A2/test2") is True

    with pytest.raises(OSError):
        webdav.webdav_rename("webdav://host/A2/test2", "/A2/test")


def test_webdav_move(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/test", "w") as f:
        f.write("test")

    webdav.webdav_move("webdav://host/A/test", "webdav://host/A/test2")
    assert webdav.webdav_exists("webdav://host/A/test") is False
    assert webdav.webdav_exists("webdav://host/A/test2") is True

    webdav.webdav_move("webdav://host/A", "webdav://host/A2")
    assert webdav.webdav_exists("webdav://host/A/test2") is False
    assert webdav.webdav_exists("webdav://host/A2/test2") is True


def test_webdav_open(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")

    with webdav.webdav_open("webdav://host/A/test", "w") as f:
        f.write("test")

    with webdav.webdav_open("webdav://host/A/test", "r") as f:
        assert f.read() == "test"

    with webdav.webdav_open("webdav://host/A/test", "rb") as f:
        assert f.read() == b"test"

    with pytest.raises(FileNotFoundError):
        with webdav.webdav_open("webdav://host/A/notFound", "r") as f:
            f.read()

    with pytest.raises(IsADirectoryError):
        with webdav.webdav_open("webdav://host/A", "w") as f:
            f.write("test")

    with pytest.raises(IsADirectoryError):
        with webdav.webdav_open("webdav://host/A", "r") as f:
            f.read()

    with pytest.raises(IsADirectoryError):
        with webdav.webdav_open("webdav://host/A", "rb") as f:
            f.read()


def test_webdav_remove(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/test", "w") as f:
        f.write("test")

    webdav.webdav_remove("webdav://host/A/test")
    webdav.webdav_remove("webdav://host/A/test", missing_ok=True)

    assert webdav.webdav_exists("webdav://host/A/test") is False
    assert webdav.webdav_exists("webdav://host/A") is True

    with webdav.webdav_open("webdav://host/A/test", "w") as f:
        f.write("test")
    webdav.webdav_remove("webdav://host/A")
    assert webdav.webdav_exists("webdav://host/A") is False


def test_webdav_scan(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    webdav.webdav_makedirs("webdav://host/A/a")
    webdav.webdav_makedirs("webdav://host/A/b")
    webdav.webdav_makedirs("webdav://host/A/b/c")
    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("1.json")

    with webdav.webdav_open("webdav://host/A/b/file.json", "w") as f:
        f.write("file")

    assert list(sorted(webdav.webdav_scan("webdav://host/A"))) == [
        "webdav://host/A/1.json",
        "webdav://host/A/b/file.json",
    ]

    assert [
        file_entry.path
        for file_entry in sorted(webdav.webdav_scan_stat("webdav://host/A"))
    ] == [
        "webdav://host/A/1.json",
        "webdav://host/A/b/file.json",
    ]

    with pytest.raises(FileNotFoundError):
        list(webdav.webdav_scan_stat("webdav://host/B", missing_ok=False))


def test_webdav_scan_stat_file_reuses_stat(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("1.json")

    path = webdav.WebdavPath("webdav://host/A/1.json")
    client = path._client
    client.info_calls.clear()

    entries = list(path.scan_stat())

    assert [entry.path for entry in entries] == ["webdav://host/A/1.json"]
    assert client.info_calls == ["/A/1.json"]


def test_webdav_scandir_reuses_stat(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")

    path = webdav.WebdavPath("webdav://host/A")
    client = path._client
    client.info_calls.clear()
    client.check_calls.clear()

    with path.scandir() as entries:
        assert list(entries) == []

    assert client.info_calls == ["/A"]
    assert client.check_calls == []


def test_webdav_open_read_reuses_stat(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("1.json")

    path = webdav.WebdavPath("webdav://host/A/1.json")
    client = path._client
    client.info_calls.clear()
    client.check_calls.clear()

    with path.open("r") as f:
        assert f.read() == "1.json"

    assert client.info_calls == ["/A/1.json"]
    assert client.check_calls == []


def test_webdav_scan_stat_directory_skips_extra_check(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("1.json")

    path = webdav.WebdavPath("webdav://host/A")
    client = path._client
    client.info_calls.clear()
    client.check_calls.clear()

    entries = list(path.scan_stat())

    assert [entry.path for entry in entries] == ["webdav://host/A/1.json"]
    assert client.info_calls == ["/A"]
    assert client.check_calls == []


def test_webdav_unlink(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/test", "w") as f:
        f.write("test")

    webdav.webdav_unlink("webdav://host/A/test")
    webdav.webdav_unlink("webdav://host/A/test", missing_ok=True)

    assert webdav.webdav_exists("webdav://host/A/test") is False
    assert webdav.webdav_exists("webdav://host/A") is True

    client = webdav_mocker
    clean = client.clean

    def clean_should_not_be_called(path):
        raise AssertionError("clean should not be called for missing_ok=True")

    client.clean = clean_should_not_be_called
    webdav.webdav_unlink("webdav://host/A/not_found", missing_ok=True)
    client.clean = clean

    with webdav.webdav_open("webdav://host/A/test", "w") as f:
        f.write("test")

    with pytest.raises(IsADirectoryError):
        webdav.webdav_unlink("webdav://host/A")

    assert webdav.webdav_exists("webdav://host/A") is True
    assert webdav.webdav_exists("webdav://host/A/test") is True


def test_webdav_walk(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    webdav.webdav_makedirs("webdav://host/A/a")
    webdav.webdav_makedirs("webdav://host/A/a/b")
    webdav.webdav_makedirs("webdav://host/A/b")
    webdav.webdav_makedirs("webdav://host/A/b/c")
    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("1.json")
    with webdav.webdav_open("webdav://host/A/a/2.json", "w") as f:
        f.write("2.json")
    with webdav.webdav_open("webdav://host/A/b/3.json", "w") as f:
        f.write("3.json")

    path = webdav.WebdavPath("webdav://host/A")
    client = path._client
    client.info_calls.clear()
    assert list(path.walk()) == [
        ("webdav://host/A", ["a", "b"], ["1.json"]),
        ("webdav://host/A/a", ["b"], ["2.json"]),
        ("webdav://host/A/a/b", [], []),
        ("webdav://host/A/b", ["c"], ["3.json"]),
        ("webdav://host/A/b/c", [], []),
    ]
    assert client.info_calls == ["/A"]

    assert list(webdav.webdav_walk("webdav://host/A/not_found")) == []
    assert list(webdav.webdav_walk("webdav://host/A/1.json")) == []


def test_webdav_getmd5(webdav_mocker):
    from tests.compat.fs import fs_getmd5

    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("1.json")
    assert webdav.webdav_getmd5("webdav://host/A/1.json") == fs_getmd5("/A/1.json")
    assert webdav.webdav_getmd5("webdav://host/A") == fs_getmd5("/A")


def test_webdav_save_as(webdav_mocker):
    webdav.webdav_save_as(io.BytesIO(b"test"), "webdav://host/test")
    assert webdav.webdav_load_from("webdav://host/test").read() == b"test"


def test_webdav_rmdir(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("1.json")

    with pytest.raises(OSError):
        webdav.webdav_rmdir("webdav://host/A")

    webdav.webdav_unlink("webdav://host/A/1.json")
    webdav.webdav_rmdir("webdav://host/A")
    assert webdav.webdav_exists("webdav://host/A") is False


def test_webdav_copy(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("1.json")

    def callback(length):
        assert length == len("1.json")

    path = webdav.WebdavPath("webdav://host/A/1.json")
    client = path._client
    client.info_calls.clear()

    path.copy(
        "webdav://host/A2/1.json.bak",
        callback=callback,
    )
    assert client.info_calls.count("/A/1.json") == 1

    assert (
        webdav.webdav_stat("webdav://host/A/1.json").size
        == webdav.webdav_stat("webdav://host/A2/1.json.bak").size
    )

    with webdav.webdav_open("webdav://host/A/2.json", "w") as f:
        f.write("2")
    webdav.webdav_copy(
        "webdav://host/A/2.json",
        "webdav://host/A2/1.json.bak",
        overwrite=False,
    )
    assert (
        webdav.webdav_stat("webdav://host/A/1.json").size
        == webdav.webdav_stat("webdav://host/A2/1.json.bak").size
    )

    webdav.webdav_copy(
        "webdav://host/A/2.json",
        "webdav://host/A2/1.json.bak",
        overwrite=True,
    )
    assert (
        webdav.webdav_stat("webdav://host/A/2.json").size
        == webdav.webdav_stat("webdav://host/A2/1.json.bak").size
    )


def test_webdav_copy_error(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("1.json")

    with pytest.raises(IsADirectoryError):
        webdav.webdav_copy("webdav://host/A", "webdav://host/A2")

    with pytest.raises(IsADirectoryError):
        smart_copy("webdav://host/A", "webdav://host/A2")

    with pytest.raises(IsADirectoryError):
        webdav.webdav_copy("webdav://host/A/1.json", "webdav://host/A2/")

    with pytest.raises(OSError):
        webdav.webdav_copy("webdav://host/A", "/A2")

    with pytest.raises(SameFileError):
        webdav.webdav_copy("webdav://host/A/1.json", "webdav://host/A/1.json")


def test_webdav_sync(webdav_mocker, mocker):
    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("1.json")

    webdav.webdav_sync("webdav://host/A", "webdav://host/A2")
    assert (
        webdav.webdav_stat("webdav://host/A/1.json").size
        == webdav.webdav_stat("webdav://host/A2/1.json").size
    )

    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("2")
    webdav.webdav_sync("webdav://host/A", "webdav://host/A2", overwrite=False)
    assert webdav.webdav_stat("webdav://host/A2/1.json").size == 6

    webdav.webdav_sync("webdav://host/A", "webdav://host/A2", force=True)
    assert webdav.webdav_stat("webdav://host/A2/1.json").size == 1

    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("22")
    webdav.webdav_sync("webdav://host/A", "webdav://host/A2", overwrite=True)
    assert webdav.webdav_stat("webdav://host/A2/1.json").size == 2

    webdav.webdav_sync("webdav://host/A/1.json", "webdav://host/A/1.json.bak")
    assert (
        webdav.webdav_stat("webdav://host/A/1.json").size
        == webdav.webdav_stat("webdav://host/A/1.json.bak").size
    )


def test_webdav_download(webdav_mocker):
    webdav.webdav_makedirs("webdav://host/A")
    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("1.json")

    webdav.webdav_download("webdav://host/A/1.json", "/A2/1.json")
    assert (
        webdav.webdav_stat("webdav://host/A/1.json").size
        == os.stat("/A2/1.json").st_size
    )

    with webdav.webdav_open("webdav://host/A/1.json", "w") as f:
        f.write("2")
    webdav.webdav_download(
        webdav.WebdavPath("webdav://host/A/1.json"), "/A2/1.json", overwrite=False
    )
    assert 6 == os.stat("/A2/1.json").st_size

    def callback(length):
        assert length > 0

    webdav.webdav_download(
        webdav.WebdavPath("webdav://host/A/1.json"),
        "/A2/1.json",
        overwrite=True,
        callback=callback,
    )
    assert 1 == os.stat("/A2/1.json").st_size

    with pytest.raises(OSError):
        webdav.webdav_download("webdav://host/A/1.json", "webdav://host/1.json")

    with pytest.raises(OSError):
        webdav.webdav_download("/1.json", "/1.json")

    with pytest.raises(IsADirectoryError):
        webdav.webdav_download("webdav://host/A", "/1.json")

    with pytest.raises(IsADirectoryError):
        webdav.webdav_download("webdav://host/A/1.json", "/1/")


def test_webdav_upload(webdav_mocker):
    with open("/1.json", "w") as f:
        f.write("1.json")

    webdav.webdav_upload("/1.json", "webdav://host/A/1.json")
    assert (
        webdav.webdav_stat("webdav://host/A/1.json").size == os.stat("/1.json").st_size
    )

    with open("/1.json", "w") as f:
        f.write("2")
    webdav.webdav_upload("/1.json", "webdav://host/A/1.json", overwrite=False)
    assert webdav.webdav_stat("webdav://host/A/1.json").size == 6

    def callback(length):
        assert length > 0

    webdav.webdav_upload(
        "/1.json",
        webdav.WebdavPath("webdav://host/A/1.json"),
        overwrite=True,
        callback=callback,
    )
    assert webdav.webdav_stat("webdav://host/A/1.json").size == 1

    with pytest.raises(OSError):
        webdav.webdav_upload("webdav://host/A/1.json", "webdav://host/1.json")

    with pytest.raises(OSError):
        webdav.webdav_upload("/1.json", "/1.json")

    with pytest.raises(IsADirectoryError):
        webdav.webdav_upload("/A", "webdav://host/A")

    with pytest.raises(IsADirectoryError):
        webdav.webdav_upload("/1.json", "webdav://host/A/")


def test_webdav_path_join():
    assert (
        webdav.webdav_path_join("webdav://host/A/", "a", "b") == "webdav://host/A/a/b"
    )


def test_webdav_rename_different_backend(
    webdav_mocker: FakeWebdavClient, mocker: MockerFixture
) -> None:
    """Merge a remote tree into an existing directory without a server-side MOVE."""
    move = mocker.spy(webdav_mocker, "move")
    src = WebdavPath("webdav://source/inbox")
    dst = WebdavPath("webdav://backup/archive")
    (src / "nested" / "file").write_bytes(b"\x00\xff")
    (src / "empty").touch()
    (dst / "existing").write_bytes(b"keep")

    assert src.rename(dst) == dst

    move.assert_not_called()
    assert not src.exists()
    assert (dst / "nested" / "file").read_bytes() == b"\x00\xff"
    assert (dst / "empty").read_bytes() == b""
    assert (dst / "existing").read_bytes() == b"keep"


def test_webdav_rename_destination_denied(
    webdav_mocker: FakeWebdavClient, mocker: MockerFixture
) -> None:
    """Keep the source when the destination denies directory creation."""
    src = WebdavPath("webdav://source/inbox/file")
    dst = WebdavPath("webdav://backup/archive/file")
    src.write_bytes(b"original")
    error = ResponseErrorCode("http://backup/archive", 403, b"Forbidden")
    mocker.patch.object(webdav_mocker, "mkdir", side_effect=error)

    with pytest.raises(ResponseErrorCode) as exc:
        src.rename(dst)

    assert exc.value.code == 403
    assert src.read_bytes() == b"original"
    assert not dst.exists()


def test_webdav_copy_same_backend(webdav_mocker):
    """Test copy on same backend uses server-side copy"""
    webdav.webdav_makedirs("webdav://host/A")
    webdav.webdav_makedirs("webdav://host/B")
    with webdav.webdav_open("webdav://host/A/file.txt", "w") as f:
        f.write("test content")

    webdav.webdav_copy("webdav://host/A/file.txt", "webdav://host/B/file.txt")
    assert webdav.webdav_exists("webdav://host/B/file.txt") is True
    assert webdav.webdav_exists("webdav://host/A/file.txt") is True


def test_webdav_sync_directory(webdav_mocker):
    """Test sync directory with nested structure"""
    webdav.webdav_makedirs("webdav://host/src/subdir", parents=True)
    with webdav.webdav_open("webdav://host/src/file1.txt", "w") as f:
        f.write("file1")
    with webdav.webdav_open("webdav://host/src/subdir/file2.txt", "w") as f:
        f.write("file2")

    webdav.webdav_sync("webdav://host/src", "webdav://host/dst")
    assert webdav.webdav_exists("webdav://host/dst/file1.txt") is True
    assert webdav.webdav_exists("webdav://host/dst/subdir/file2.txt") is True


def test_webdav_scan(webdav_mocker):
    """Test scan method"""
    webdav.webdav_makedirs("webdav://host/dir/subdir", parents=True)
    with webdav.webdav_open("webdav://host/dir/file1.txt", "w") as f:
        f.write("file1")
    with webdav.webdav_open("webdav://host/dir/subdir/file2.txt", "w") as f:
        f.write("file2")

    result = list(webdav.webdav_scan("webdav://host/dir"))
    assert len(result) == 2


def test_webdav_mkdir_exist_ok(webdav_mocker):
    """Test mkdir with exist_ok=True"""
    webdav.webdav_makedirs("webdav://host/dir")
    # Should not raise error when directory already exists
    webdav.webdav_makedirs("webdav://host/dir", exist_ok=True)


def test_webdav_is_file_is_dir(webdav_mocker):
    """Test is_file and is_dir methods"""
    webdav.webdav_makedirs("webdav://host/dir")
    with webdav.webdav_open("webdav://host/file.txt", "w") as f:
        f.write("test")

    assert webdav.webdav_isfile("webdav://host/file.txt") is True
    assert webdav.webdav_isfile("webdav://host/dir") is False
    assert webdav.webdav_isdir("webdav://host/dir") is True
    assert webdav.webdav_isdir("webdav://host/file.txt") is False


def test_webdav_replace(webdav_mocker):
    """Test replace method"""
    with webdav.webdav_open("webdav://host/src.txt", "w") as f:
        f.write("source")
    with webdav.webdav_open("webdav://host/dst.txt", "w") as f:
        f.write("destination")

    webdav.WebdavPath("webdav://host/src.txt").replace("webdav://host/dst.txt")

    assert webdav.webdav_exists("webdav://host/dst.txt") is True
    assert webdav.webdav_exists("webdav://host/src.txt") is False


def test_webdav_getmtime_getsize(webdav_mocker):
    """Test getmtime and getsize"""
    with webdav.webdav_open("webdav://host/file.txt", "w") as f:
        f.write("test content")

    size = webdav.webdav_getsize("webdav://host/file.txt")
    mtime = webdav.webdav_getmtime("webdav://host/file.txt")

    assert size == 12
    assert mtime >= 0


def test_webdav_listdir(webdav_mocker):
    """Test listdir method"""
    webdav.webdav_makedirs("webdav://host/dir")
    with webdav.webdav_open("webdav://host/dir/file1.txt", "w") as f:
        f.write("test1")
    with webdav.webdav_open("webdav://host/dir/file2.txt", "w") as f:
        f.write("test2")

    result = webdav.webdav_listdir("webdav://host/dir")
    assert len(result) == 2


def test_webdav_glob_recursive(webdav_mocker):
    """Test glob with recursive pattern"""
    webdav.webdav_makedirs("webdav://host/a/b/c", parents=True)
    with webdav.webdav_open("webdav://host/a/file.txt", "w") as f:
        f.write("test1")
    with webdav.webdav_open("webdav://host/a/b/file.txt", "w") as f:
        f.write("test2")

    result = list(webdav.webdav_glob("webdav://host/a/**/*.txt"))
    assert len(result) >= 2


def test_webdav_remove_file(webdav_mocker):
    """Test remove single file"""
    with webdav.webdav_open("webdav://host/file.txt", "w") as f:
        f.write("test")

    webdav.webdav_unlink("webdav://host/file.txt")
    assert webdav.webdav_exists("webdav://host/file.txt") is False


def test_webdav_realpath(webdav_mocker):
    """Test realpath method"""
    path = webdav.webdav_realpath("webdav://host/some/path")
    assert path == "webdav://host/some/path"


def test_make_stat_invalid_date():
    """Test _make_stat with invalid date string"""
    from megfile.webdav_path import _make_stat

    # Invalid date string should result in mtime=0.0
    info = {"size": 100, "modified": "invalid-date-string", "isdir": False}
    stat = _make_stat(info)
    assert stat.mtime == 0.0
    assert stat.size == 100


def test_make_stat_empty_date():
    """Test _make_stat with empty date string"""
    from megfile.webdav_path import _make_stat

    info = {"size": 50, "modified": "", "isdir": True}
    stat = _make_stat(info)
    assert stat.mtime == 0.0
    assert stat.is_dir() is True
