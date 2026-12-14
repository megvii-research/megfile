import os
import shutil
from pathlib import Path

import pytest
from pyfakefs.fake_filesystem import FakeFilesystem

from megfile.fs_path import FSPath
from megfile.lib.compat import fspath

FS_PROTOCOL_PREFIX = FSPath.protocol + "://"
TEST_PATH = "/test/dir/file"
TEST_PATH_WITH_PROTOCOL = FS_PROTOCOL_PREFIX + TEST_PATH


def test_from_uri():
    assert FSPath.from_uri(TEST_PATH).path == TEST_PATH
    assert FSPath.from_uri(TEST_PATH_WITH_PROTOCOL).path == TEST_PATH_WITH_PROTOCOL


def test_path_with_protocol():
    path = FSPath(TEST_PATH)
    assert path.path_with_protocol == TEST_PATH_WITH_PROTOCOL

    int_path = FSPath(1)
    assert int_path.path_with_protocol == 1


def test_int_path():
    int_path = FSPath(1)
    assert int_path.path == 1

    with pytest.raises(TypeError):
        fspath(int_path)

    assert int_path.root == "/"
    assert int_path.anchor == "/"
    assert int_path.drive == ""
    assert int_path.path_without_protocol == 1
    assert int_path.is_absolute() is False
    assert int_path.is_socket() is False
    assert int_path.is_fifo() is False
    assert int_path.is_block_device() is False
    assert int_path.is_char_device() is False


def test_rename(fs):
    os.makedirs("test/dir1", exist_ok=True)
    with open("test/dir1/file", "w") as f:
        f.write("test")
    with open("test/file", "w") as f:
        f.write("test")

    os.makedirs("test1/dir1", exist_ok=True)
    FSPath("test").rename("test1", overwrite=False)
    assert os.path.exists("test1")
    assert not os.path.exists("test")
    with open("test1/dir1/file", "r") as f:
        assert f.read() == "test"

    os.makedirs("test2", exist_ok=True)
    with open("test2/file", "w") as f:
        f.write("test1")
    FSPath("test1/file").rename("test2/file", overwrite=False)
    assert os.path.exists("test2/file")
    assert not os.path.exists("test1/file")

    with open("test2/file", "r") as f:
        assert f.read() == "test1"


def test_copy_symlink(tmp_path: Path) -> None:
    """Create parent directories for a dangling link when copying the link itself."""
    source = FSPath(tmp_path / "symlink")
    os.symlink("test", source)
    assert source.is_symlink()

    parent = tmp_path / "nested"
    with pytest.raises(FileNotFoundError):
        source.copy(parent / "test2", followlinks=True)
    assert not parent.exists()

    source.copy(parent / "test1", followlinks=False)
    assert os.readlink(parent / "test1") == "test"


@pytest.mark.parametrize("use_uri", [False, True], ids=["native", "file-uri"])
def test_copy_creates_parents(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, use_uri: bool
) -> None:
    """Copy into missing directories even if the OS omits the error filename."""
    source = tmp_path / "source"
    target = tmp_path / "new" / "nested" / "copy"
    copy2 = shutil.copy2

    def copy_without_filename(src: str, dst: str, *, follow_symlinks: bool) -> str:
        """Model the filename-less error from the Windows copy operation."""
        try:
            return copy2(src, dst, follow_symlinks=follow_symlinks)
        except FileNotFoundError:
            raise FileNotFoundError("path not found") from None

    monkeypatch.setattr(shutil, "copy2", copy_without_filename)
    destination = target.as_uri() if use_uri else target
    with pytest.raises(FileNotFoundError):
        FSPath(source).copy(destination)
    assert not (tmp_path / "new").exists()

    source.write_bytes(b"contents")
    FSPath(source).copy(destination)
    assert target.read_bytes() == b"contents"


@pytest.mark.parametrize("destination", ["nested/test2", "file://nested/test2"])
def test_copy(fs: FakeFilesystem, destination: str) -> None:
    """Copy from an open file descriptor into a new directory.

    :param fs: Isolated file system.
    :param destination: Native path or relative file URI.
    """
    with open("test", "wb") as f:
        f.write(b"test")

    def callback(length: int) -> None:
        assert length == len("test")

    with open("test", "rb") as f:
        file_descriptor = f.fileno()
        FSPath(file_descriptor).copy(destination, callback=callback)

    with open("nested/test2", "r") as f:
        assert f.read() == "test"


def test_atomic_open_file_descriptor(tmp_path: Path) -> None:
    """Allow reads on a descriptor but reject atomic writes.

    :param tmp_path: Directory for the source file.
    """
    path = tmp_path / "source"
    path.write_bytes(b"test")
    with path.open("rb") as source:
        fd_path = FSPath(source.fileno())
        with fd_path.open("rb", atomic=True, closefd=False) as reader:
            assert reader.read() == b"test"
        with pytest.raises(TypeError, match="atomic is not supported"):
            fd_path.open("wb", atomic=True, closefd=False)


def test_sync(fs):
    os.makedirs("dir1")
    with open("dir1/test1", "w") as f:
        f.write("test1")

    os.makedirs("dir2")
    with open("dir2/test1", "w") as f:
        f.write("test2")

    FSPath("dir1").sync("dir2", overwrite=False)

    with open("dir2/test1", "r") as f:
        assert f.read() == "test2"
