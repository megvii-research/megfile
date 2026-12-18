import os
import sys
from pathlib import Path

import pytest
from botocore.client import BaseClient
from click.testing import CliRunner
from pytest_mock import MockerFixture

from megfile.cli import (
    _sftp_prompt_host_key,
    _tail_follow_content,
    alias,
    cat,
    cli,
    completion,
    config,
    cp,
    edit,
    env,
    hdfs,
    head,
    ll,
    ls,
    md5sum,
    mkdir,
    mtime,
    mv,
    rm,
    s3,
    size,
    stat,
    sync,
    tail,
    to,
    touch,
    version,
)
from megfile.config import CaseSensitiveConfigParser

from .test_smart import s3_empty_client  # noqa: F401


@pytest.fixture
def runner():
    return CliRunner()


@pytest.fixture
def testdir(tmpdir):
    with open(str(tmpdir / "text"), "w") as f:
        f.write("hello")
    yield tmpdir


def test_cli(runner, mocker):
    from megfile.cli import options

    set_log_level = mocker.patch("megfile.cli.set_log_level")
    runner.invoke(cli, ["--debug", "--log-level", "WARNING", "version"])
    assert options == {"debug": True, "log_level": "WARNING"}
    assert set_log_level.call_count == 1


def test_version(runner):
    result = runner.invoke(version)

    assert result.exit_code == 0


def test_touch(runner, tmpdir):
    result = runner.invoke(touch, [str(tmpdir / "hello.txt")])

    assert result.exit_code == 0
    assert result.output == ""
    assert runner.invoke(ls, [str(tmpdir)]).output.endswith("hello.txt\n")


def test_mkdir(runner, tmpdir):
    result = runner.invoke(mkdir, [str(tmpdir / "dir42")])

    assert result.exit_code == 0
    assert result.output == ""
    assert runner.invoke(ls, [str(tmpdir)]).output.endswith("dir42\n")


def test_ls(runner, testdir):
    result = runner.invoke(ls, [str(testdir)])

    assert result.exit_code == 0
    assert result.output.endswith("text\n")

    file_name = "text"
    result_file = runner.invoke(ls, [str(testdir / file_name)])

    assert result_file.exit_code == 0
    assert result_file.output == "%s\n" % file_name

    result_file = runner.invoke(ls, ["-r", str(testdir)])

    assert result_file.exit_code == 0
    assert result_file.output == "%s\n" % file_name

    os.chdir(testdir)
    glob_result_file = runner.invoke(ls, ["*"])
    assert glob_result_file.exit_code == 0
    assert glob_result_file.output == "%s\n" % (file_name)


def test_ls_long(runner, testdir):
    result = runner.invoke(ls, ["--long", str(testdir)])

    assert result.exit_code == 0
    assert result.output.endswith("text\ntotal(1): 5 B\n")
    assert " 5 " in result.output


def test_ls_hunman_readable(runner, testdir):
    result = runner.invoke(ls, ["--long", "--human-readable", str(testdir)])

    assert result.exit_code == 0
    assert result.output.endswith("text\ntotal(1): 5 B\n")
    assert " 5 B " in result.output


def test_ls_symlink(runner, testdir):
    os.symlink(str(testdir / "text"), str(testdir / "symlink"))
    os.symlink(str(testdir / "text1"), str(testdir / "symlink_err"))
    result = runner.invoke(ls, [str(testdir)])

    assert result.exit_code == 0
    assert sorted(result.output.split("\n")) == sorted(
        [
            "text",
            "symlink",
            "symlink_err",
            "",
        ]
    )

    result = runner.invoke(ls, ["--long", str(testdir)])
    assert result.exit_code == 0
    assert f"symlink -> {os.readlink(testdir / 'symlink')}" in result.output
    assert f"symlink_err -> {os.readlink(testdir / 'symlink_err')}" in result.output

    result = runner.invoke(ls, ["--full", str(testdir)])
    assert result.exit_code == 0
    assert sorted(result.output.split("\n")) == sorted(
        [
            str(testdir / "text"),
            str(testdir / "symlink"),
            str(testdir / "symlink_err"),
            "",
        ]
    )


def test_ll(runner, testdir):
    result_ls = runner.invoke(ls, ["--long", "--human-readable", str(testdir)])
    result_ll = runner.invoke(ll, [str(testdir)])

    assert result_ll.exit_code == 0
    assert result_ls.output == result_ll.output


def test_cat(runner, testdir):
    result = runner.invoke(cat, [str(testdir / "text")])

    assert result.exit_code == 0
    assert result.output == "hello"


def test_edit_remote_file(
    runner: CliRunner, s3_empty_client: BaseClient, mocker: MockerFixture
) -> None:
    """Pass a local copy to the editor, upload the edits and remove the cache."""
    obj = {"Bucket": "bucket", "Key": "my notes.txt"}
    s3_empty_client.put_object(**obj, Body=b"draft")

    def update_file(args: list[str]) -> None:
        """Simulate an editor that waits for the user to save the file."""
        assert args[:-1] == ["my editor", "--wait"]
        path = Path(args[-1])
        assert path.read_bytes() == b"draft"
        path.write_bytes(b"final")

    editor = mocker.patch("megfile.cli.subprocess.check_call", side_effect=update_file)
    result = runner.invoke(
        edit, ["--editor", '"my editor" --wait', "s3://bucket/my notes.txt"]
    )

    assert result.exit_code == 0, result.exception
    assert s3_empty_client.get_object(**obj)["Body"].read() == b"final"
    assert not Path(editor.call_args.args[0][-1]).exists()


def test_mv(runner, testdir, s3_empty_client):
    result = runner.invoke(mv, [str(testdir / "text"), str(testdir / "newfile")])

    assert result.exit_code == 0
    assert runner.invoke(ls, [str(testdir)]).output.endswith("newfile\n")
    assert not runner.invoke(ls, [str(testdir)]).output.endswith("text\n")

    runner.invoke(mkdir, [str(testdir / "new_dir")])
    result_dst_path_isdir = runner.invoke(
        mv, [str(testdir / "newfile"), str(testdir / "new_dir")]
    )

    assert result_dst_path_isdir.exit_code == 0
    assert "newfile\n" in runner.invoke(ls, [str(testdir / "new_dir")]).output
    assert not runner.invoke(ls, [str(testdir)]).output.endswith("newfile\n")

    runner.invoke(mkdir, [str(testdir / "new_dir2")])
    result_dst_path_isdir = runner.invoke(
        mv, ["-r", "-g", str(testdir / "new_dir"), str(testdir / "new_dir2")]
    )

    assert result_dst_path_isdir.exit_code == 0
    assert "%" in result_dst_path_isdir.output
    assert (
        "newfile\n" in runner.invoke(ls, [str(testdir / "new_dir2" / "new_dir")]).output
    )
    assert not runner.invoke(ls, [str(testdir)]).output.endswith("new_dir\n")

    result_dst_path_isdir = runner.invoke(
        mv, ["-g", str(testdir / "new_dir2" / "new_dir" / "newfile"), str(testdir)]
    )

    assert result_dst_path_isdir.exit_code == 0
    assert "%" in result_dst_path_isdir.output
    assert "newfile\n" in runner.invoke(ls, [str(testdir)]).output
    assert not runner.invoke(
        ls, [str(testdir / "new_dir2" / "new_dir")]
    ).output.endswith("newfile\n")

    result_dst_path_isdir = runner.invoke(
        mv, ["-r", "-g", str(testdir), "s3://bucket/"]
    )

    assert result_dst_path_isdir.exit_code == 0
    assert "%" in result_dst_path_isdir.output
    assert (
        "newfile\n"
        in runner.invoke(ls, [f"s3://bucket/{os.path.basename(str(testdir))}"]).output
    )
    assert not runner.invoke(ls, [str(testdir)]).output.endswith("newfile\n")

    result_dst_path_notdir = runner.invoke(
        mv,
        [
            "-g",
            f"s3://bucket/{os.path.basename(str(testdir))}/newfile",
            str(testdir / "newfile"),
        ],
    )

    assert result_dst_path_notdir.exit_code == 0
    assert "%" in result_dst_path_notdir.output
    assert (
        "newfile\n"
        not in runner.invoke(
            ls, [f"s3://bucket/{os.path.basename(str(testdir))}"]
        ).output
    )
    assert runner.invoke(ls, [str(testdir)]).output.endswith("newfile\n")


def test_rm(runner, testdir):
    result = runner.invoke(rm, [str(testdir / "text")])

    assert result.exit_code == 0
    assert runner.invoke(ls, [str(testdir)]).output == ""

    missing_path = str(testdir / "missing")
    result = runner.invoke(rm, [missing_path])

    assert result.exit_code != 0

    result = runner.invoke(rm, ["-f", missing_path])

    assert result.exit_code == 0


def test_size(runner, testdir):
    result = runner.invoke(size, [str(testdir / "text")])

    assert result.exit_code == 0
    assert result.output == "5\n"


def test_md5sum(runner, testdir):
    result = runner.invoke(md5sum, [str(testdir / "text")])

    assert result.exit_code == 0
    assert result.output == "5d41402abc4b2a76b9719d911017c592\n"


def test_mtime(runner, testdir):
    result = runner.invoke(mtime, [str(testdir / "text")])

    assert result.exit_code == 0
    assert len(result.output.strip()) > 0


def test_stat(runner, testdir):
    result = runner.invoke(stat, [str(testdir / "text")])

    assert result.exit_code == 0
    assert "StatResult(size=5," in result.output


def test_cp(runner, testdir):
    result = runner.invoke(cp, [str(testdir / "text"), str(testdir / "newfile")])

    assert result.exit_code == 0
    assert "newfile\n" in runner.invoke(ls, [str(testdir)]).output
    assert "text\n" in runner.invoke(ls, [str(testdir)]).output

    runner.invoke(mkdir, [str(testdir / "new_dir")])
    result_dst_path_isdir = runner.invoke(
        cp, [str(testdir / "text"), str(testdir / "new_dir")]
    )

    assert result_dst_path_isdir.exit_code == 0
    assert "text" in runner.invoke(ls, [str(testdir / "new_dir")]).output

    runner.invoke(mkdir, [str(testdir / "new_dir2")])
    result_dst_path_isdir = runner.invoke(
        cp, ["-g", str(testdir / "text"), str(testdir / "new_dir2")]
    )

    assert result_dst_path_isdir.exit_code == 0
    assert "%" in result_dst_path_isdir.output
    assert "text" in runner.invoke(ls, [str(testdir / "new_dir2")]).output

    runner.invoke(mkdir, [str(testdir / "new_dir3")])
    result_dst_path_isdir = runner.invoke(
        cp, ["-r", str(testdir / "new_dir"), str(testdir / "new_dir3")]
    )

    assert result_dst_path_isdir.exit_code == 0
    assert "text" in runner.invoke(ls, [str(testdir / "new_dir3" / "new_dir")]).output

    runner.invoke(mkdir, [str(testdir / "new_dir4")])
    result_dst_path_isdir = runner.invoke(
        cp, ["-r", "-g", str(testdir / "new_dir"), str(testdir / "new_dir4")]
    )

    assert result_dst_path_isdir.exit_code == 0
    assert "%" in result_dst_path_isdir.output
    assert "text" in runner.invoke(ls, [str(testdir / "new_dir4" / "new_dir")]).output


def test_sync(runner, testdir):
    result = runner.invoke(
        sync, ["-q", str(testdir / "text"), str(testdir / "newfile")]
    )

    assert result.exit_code == 0
    assert "" == result.output
    assert "newfile\n" in runner.invoke(ls, [str(testdir)]).output
    assert "text\n" in runner.invoke(ls, [str(testdir)]).output

    result = runner.invoke(
        sync, ["-v", str(testdir / "text"), str(testdir / "newfile")]
    )

    assert result.exit_code == 0
    assert "done" in result.output
    assert "newfile\n" in runner.invoke(ls, [str(testdir)]).output
    assert "text\n" in runner.invoke(ls, [str(testdir)]).output

    runner.invoke(mkdir, [str(testdir / "newdir")])
    result = runner.invoke(
        sync, ["-g", str(testdir / "text"), str(testdir / "newdir" / "newfile")]
    )

    assert result.exit_code == 0
    assert "%" in result.output
    assert "newfile\n" in runner.invoke(ls, [str(testdir / "newdir")]).output

    runner.invoke(mkdir, [str(testdir / "newdir2")])
    glob_result = runner.invoke(
        sync, ["-g", str(testdir / "*"), str(testdir / "newdir2")]
    )

    assert glob_result.exit_code == 0
    assert "%" in glob_result.output
    assert "newfile\n" in runner.invoke(ls, [str(testdir / "newdir2")]).output
    assert "text\n" in runner.invoke(ls, [str(testdir / "newdir2")]).output

    result = runner.invoke(
        sync, [str(testdir / "not_exists"), str(testdir / "newfile")]
    )

    assert result.exit_code == 1
    assert isinstance(result.exc_info[1], FileNotFoundError)

    result = runner.invoke(
        sync, [str(testdir / "not_exists" / "*"), str(testdir / "newfile")]
    )

    assert result.exit_code == 1
    assert isinstance(result.exc_info[1], FileNotFoundError)


def test_sync_progress_bar(runner, testdir, mocker):
    mocker.patch("megfile.cli.max_file_object_catch_count", 1)
    os.makedirs(str(testdir / "large_dir"), exist_ok=True)
    for i in range(2):
        with open(str(testdir / "large_dir" / str(i)), "w"):
            pass

    result = runner.invoke(
        sync, ["-vg", str(testdir / "large_dir"), str(testdir / "new_large_dir")]
    )

    assert result.exit_code == 0
    assert "100%" in result.output
    assert result.output.count("done") == 2

    runner.invoke(rm, [str(testdir / "large_dir")])
    runner.invoke(rm, [str(testdir / "new_large_dir")])


def test_head_and_tail(runner, tmpdir, mocker):
    with open(str(tmpdir / "text"), "w") as f:
        for i in range(10):
            f.write(str(i))
            f.write("\n")

    with open(str(tmpdir / "text2"), "w") as f:
        f.write("0")

    result = runner.invoke(head, ["-n", "2", str(tmpdir / "text")])

    assert result.exit_code == 0
    assert result.output == "0\n1\n"

    result = runner.invoke(head, [str(tmpdir / "text2")])

    assert result.exit_code == 0
    assert result.output == "0\n"

    result = runner.invoke(tail, ["-n", "2", str(tmpdir / "text")])

    assert result.exit_code == 0
    assert result.output == "9\n"

    mocker.patch("megfile.config.READER_BLOCK_SIZE", 1)
    result = runner.invoke(tail, ["-n", "5", str(tmpdir / "text")])

    assert result.exit_code == 0
    assert result.output == "6\n7\n8\n9\n"


def test_tail2(runner, tmpdir, mocker):
    mocker.patch("megfile.cli.READER_BLOCK_SIZE", 1)
    with open(str(tmpdir / "text"), "w") as f:
        for i in range(10):
            f.write(str(i))
            f.write("\n")

    result = runner.invoke(tail, ["-n", "2", str(tmpdir / "text")])

    assert result.exit_code == 0
    assert result.output == "9\n"

    mocker.patch("megfile.config.READER_BLOCK_SIZE", 1)
    result = runner.invoke(tail, ["-n", "5", str(tmpdir / "text")])

    assert result.exit_code == 0
    assert result.output == "6\n7\n8\n9\n"


def test_tail_with_follow(
    runner: CliRunner, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Follow appended bytes until the next idle poll is interrupted."""
    path = tmp_path / "text"
    initial = b"0\n1\n2\n"
    path.write_bytes(initial)

    def append_or_interrupt(seconds: float) -> None:
        """Append on the first idle poll and interrupt on the second."""
        with path.open("ab") as stream:
            if stream.tell() > len(initial):
                raise KeyboardInterrupt
            stream.write(b"3\n4\n5\n")

    monkeypatch.setattr("megfile.cli.time.sleep", append_or_interrupt)
    result = runner.invoke(tail, ["-f", str(path)])
    assert result.exit_code == 1
    assert result.output == "0\n1\n2\n3\n4\n5\n\nAborted!\n"


def test_to(runner, tmpdir):
    result = runner.invoke(to, ["-o", str(tmpdir / "text")], b"test")
    assert result.output == "test"

    with open(str(tmpdir / "text"), "rb") as f:
        assert f.read() == b"test"

    result = runner.invoke(to, ["-a", "-o", str(tmpdir / "text")], b"test2")
    assert result.output == "test2"

    with open(str(tmpdir / "text"), "rb") as f:
        assert f.read() == b"testtest2"


def test_config(runner):
    @config.command()
    def test():
        pass

    result = runner.invoke(
        config,
        ["test"],
    )
    assert result.exit_code == 0


def test_config_s3(tmpdir, runner):
    result = runner.invoke(
        s3,
        [
            "-p",
            str(tmpdir / "oss_config"),
            "-e",
            "Endpoint",
            "-as",
            "virtual",
            "-sv",
            "s3v4",
            "Aws_access_key_id",
            "Aws_secret_access_key",
        ],
    )
    assert "Your oss config" in result.output

    result = runner.invoke(
        s3,
        [
            "-p",
            str(tmpdir / "oss_config"),
            "-n",
            "new_test",
            "-e",
            "end-point",
            "-as",
            "add",
            "1345",
            "2345",
        ],
    )
    assert "Your oss config" in result.output

    result = runner.invoke(
        s3, ["-p", str(tmpdir / "oss_config"), "-n", "new_test", "7656", "3645"]
    )
    assert "Your oss config" in result.output
    assert "config has been updated" in result.output

    try:
        result = runner.invoke(
            s3,
            ["-p", str(tmpdir / "oss_config"), "-n", "new_test", "-c", "7656", "3645"],
        )
        assert False
    except Exception:
        assert True

    result = runner.invoke(
        s3, ["-p", str(tmpdir / "oss_config"), "-n", "nothing", "7656", "3645"]
    )
    assert "Your oss config" in result.output

    with open(str(tmpdir / "oss_config"), "r") as fp:
        text = fp.read()
        assert "[new_test]" in text
        assert "[nothing]" in text

    result = runner.invoke(
        s3,
        [
            "-p",
            str(tmpdir / "oss_config"),
            "-n",
            "new_test",
            "-e",
            "end-point",
            "-as",
            "add",
            "--no-cover",
            "1345",
            "2345",
        ],
    )

    assert result.exit_code == 1
    assert isinstance(result.exc_info[1], NameError)


def test_config_hdfs(tmpdir, runner):
    result = runner.invoke(
        hdfs,
        [
            "http://127.0.0.1:8000",
            "-p",
            str(tmpdir / "config"),
            "-u",
            "penghongyang",
            "-r",
            "/",
            "-t",
            "token",
            "-o",
            "20",
        ],
    )
    assert "Your hdfs config" in result.output

    config = CaseSensitiveConfigParser()
    config.read(str(tmpdir / "config"))
    assert config["global"]["default.alias"] == "default"
    assert config["default.alias"]["url"] == "http://127.0.0.1:8000"
    assert config["default.alias"]["user"] == "penghongyang"
    assert config["default.alias"]["root"] == "/"
    assert config["default.alias"]["timeout"] == "20"
    assert config["default.alias"]["token"] == "token"

    result = runner.invoke(
        hdfs,
        [
            "http://127.0.0.1:8000",
            "-p",
            str(tmpdir / "config"),
            "-u",
            "penghongyang",
            "-r",
            "/",
            "-t",
            "token",
            "-o",
            "100",
        ],
    )
    config.read(str(tmpdir / "config"))
    assert config["default.alias"]["timeout"] == "100"

    result = runner.invoke(
        hdfs,
        [
            "http://127.0.0.1:8000",
            "-p",
            str(tmpdir / "config"),
            "-u",
            "penghongyang",
            "-r",
            "/",
            "-t",
            "token",
            "-o",
            "100",
            "--no-cover",
        ],
    )
    config.read(str(tmpdir / "config"))
    assert result.exit_code == 1


def test_config_alias(tmpdir, runner):
    result = runner.invoke(
        alias,
        [
            "-p",
            str(tmpdir / "config"),
            "a",
            "b",
        ],
    )
    assert "Your alias config" in result.output

    config = CaseSensitiveConfigParser()
    config.read(str(tmpdir / "config"))
    assert config["alias"]["a"] == "b"

    result = runner.invoke(
        alias,
        [
            "-p",
            str(tmpdir / "config"),
            "--no-cover",
            "a",
            "b",
        ],
    )
    assert result.exit_code == 1
    assert isinstance(result.exc_info[1], NameError)


def test_config_env(tmpdir, runner):
    result = runner.invoke(
        env,
        [
            "-p",
            str(tmpdir / "config"),
            "a=b",
        ],
    )
    assert "Your env config" in result.output

    config = CaseSensitiveConfigParser()
    config.read(str(tmpdir / "config"))
    assert config["env"]["a"] == "b"

    result = runner.invoke(
        env,
        [
            "-p",
            str(tmpdir / "config"),
            "--no-cover",
            "a=b",
        ],
    )
    assert result.exit_code == 1
    assert isinstance(result.exc_info[1], NameError)

    # space
    result = runner.invoke(
        env,
        [
            "-p",
            str(tmpdir / "config"),
            "a=b c",
        ],
    )
    assert "Your env config" in result.output

    config = CaseSensitiveConfigParser()
    config.read(str(tmpdir / "config"))
    assert config["env"]["a"] == "b c"

    # case sensitive
    result = runner.invoke(
        env,
        [
            "-p",
            str(tmpdir / "config"),
            "A=B",
        ],
    )
    assert "Your env config" in result.output

    config = CaseSensitiveConfigParser()
    config.read(str(tmpdir / "config"))
    assert config["env"]["A"] == "B"


@pytest.mark.parametrize("shell", ["bash", "zsh"])
def test_completion_preserves_shell_config(
    runner: CliRunner, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, shell: str
) -> None:
    """Install completion twice without overwriting or duplicating startup lines."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.setattr(sys, "argv", [str(tmp_path / "bin" / "megfile")])
    rc = tmp_path / f".{shell}rc"
    rc.write_text("export LANG=C")

    for _ in range(2):
        result = runner.invoke(completion, [shell])
        assert result.exit_code == 0, result.exception

    assert rc.read_text().splitlines() == [
        "export LANG=C",
        f'eval "$(_MEGFILE_COMPLETE={shell}_source megfile)"',
    ]


@pytest.mark.parametrize("prefix", ["", "file://"])
def test_path_completion(
    runner: CliRunner, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, prefix: str
) -> None:
    """Keep the typed URI prefix and append a slash only to directories."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "report.txt").touch()
    (tmp_path / "reports").mkdir()
    (tmp_path / "other").touch()
    result = runner.invoke(
        cli,
        prog_name="megfile",
        env={
            "_MEGFILE_COMPLETE": "bash_complete",
            "COMP_WORDS": f"megfile ls {prefix}rep",
            "COMP_CWORD": "2",
        },
    )
    assert result.exit_code == 0, result.exception
    assert sorted(result.output.splitlines()) == [
        f"plain,{prefix}report.txt",
        f"plain,{prefix}reports/",
    ]


def test_sftp_env(mocker):
    mocker.patch("megfile.cli.SFTP_HOST_KEY_POLICY", "auto")
    sftp_add_host_key = mocker.patch("megfile.cli.sftp_add_host_key")
    _sftp_prompt_host_key("sftp://root@127.0.0.1//test")
    assert sftp_add_host_key.call_count == 0


def test__sftp_prompt_host_key(mocker):
    sftp_add_host_key = mocker.patch("megfile.cli.sftp_add_host_key")
    _sftp_prompt_host_key("sftp://root@127.0.0.1//test")
    assert sftp_add_host_key.call_count == 1


def test__tail_follow_content(tmp_path: Path) -> None:
    """Return byte offsets after reading new lines, including CRLF."""
    path = tmp_path / "text"
    path.write_bytes(b"0\r\n1\r\n2\r\n")
    assert _tail_follow_content(str(path), 0) == 9

    with path.open("ab") as stream:
        stream.write(b"3\n4\n5\n")
    assert _tail_follow_content(str(path), 9) == 15
    assert _tail_follow_content(str(path), 15) == 15
