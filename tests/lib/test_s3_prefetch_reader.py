import os
import time
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from threading import Event
from typing import Any
from unittest.mock import Mock

import pytest
from pytest_mock import MockerFixture

from megfile import smart_open
from megfile.errors import S3FileChangedError, S3FileNotFoundError, S3InvalidRangeError
from megfile.lib.s3_prefetch_reader import S3PrefetchReader
from megfile.lib.s3_share_cache_reader import S3ShareCacheReader
from megfile.s3_path import S3Path, s3_share_cache_open
from tests.test_s3 import s3_empty_client  # noqa: F401

BUCKET = "bucket"
KEY = "key"
CONTENT = b"block0 block1 block2 block3 block4 "


@pytest.fixture
def client(s3_empty_client):
    s3_empty_client.create_bucket(Bucket=BUCKET)
    s3_empty_client.put_object(Bucket=BUCKET, Key=KEY, Body=CONTENT)
    return s3_empty_client


def sleep_until_downloaded(reader, timeout: int = 5):
    for _ in range(timeout * 10):
        if not reader._is_downloading:
            return
        time.sleep(0.1)
    raise TimeoutError


def test_s3_prefetch_reader(client):
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        assert reader.name == "s3://bucket/key"
        assert reader.mode == "rb"

        # size = 0
        assert reader.read(0) == b""
        assert reader._read(0) == b""

        # block 内读
        assert reader.read(2) == b"bl"
        assert reader._read(2) == b"oc"

        # 跨 block 读
        assert reader.read(4) == b"k0 b"
        assert reader.read(6) == b"lock1 "

        # 连续读多个 block, 且 size 超过剩余数据大小
        assert reader.read(21 + 1) == b"block2 block3 block4 "
        assert reader._read(1) == b""

        # 从头再读
        reader.seek(0)
        assert reader.read() == CONTENT

    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        assert reader.read() == CONTENT
        buffer = bytearray(1)
        assert reader.readinto(buffer) == 0

    with S3PrefetchReader(BUCKET, KEY, s3_client=client, block_forward=0) as reader:
        assert reader.read() == CONTENT

    with pytest.raises(ValueError):
        with S3PrefetchReader(
            BUCKET,
            KEY,
            s3_client=client,
            max_buffer_size=2,
            block_size=1,
            block_forward=5,
        ) as reader:
            pass


def test_s3_prefetch_reader_readline(s3_empty_client):
    s3_empty_client.create_bucket(Bucket=BUCKET)
    s3_empty_client.put_object(Bucket=BUCKET, Key=KEY, Body=b"1\n2\n3\n\n4444\n5")
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=s3_empty_client, max_workers=2, block_size=3
    ) as reader:
        # within block
        assert reader.readline() == b"1\n"
        # cross block
        assert reader.readline() == b"2\n"
        # remaining is enough
        assert reader.readline() == b"3\n"
        # single line break
        assert reader.readline() == b"\n"
        # more than one block
        assert reader.readline() == b"4444\n"
        # tailing bytes
        assert reader.readline() == b"5"

        reader.seek(0)
        assert reader.readline(1) == b"1"

    with pytest.raises(IOError):
        reader.readline()


def test_s3_prefetch_reader_readline_without_line_break_at_all(client):
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=40
    ) as reader:  # block_size > content_length
        reader.read(1)
        assert reader.readline() == b"lock0 block1 block2 block3 block4 "


def test_s3_prefetch_reader_readline_tailing_block(s3_empty_client):
    s3_empty_client.create_bucket(Bucket=BUCKET)
    s3_empty_client.put_object(Bucket=BUCKET, Key=KEY, Body=b"123456")
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=s3_empty_client, max_workers=2, block_size=3
    ) as reader:
        # next block is empty
        assert reader.readline() == b"123456"


def test_s3_prefetch_reader_read_readline_mix(s3_empty_client):
    s3_empty_client.create_bucket(Bucket=BUCKET)
    s3_empty_client.put_object(Bucket=BUCKET, Key=KEY, Body=b"1\n2\n3\n4\n")
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=s3_empty_client, max_workers=2, block_size=3
    ) as reader:
        assert reader.readline() == b"1\n"
        assert reader.read(2) == b"2\n"
        assert reader.readline() == b"3\n"
        assert reader.read(1) == b"4"
        assert reader.readline() == b"\n"
        assert reader.readline() == b""


def test_s3_prefetch_reader_seek_out_of_range(s3_empty_client, mocker):
    s3_empty_client.create_bucket(Bucket=BUCKET)
    s3_empty_client.put_object(Bucket=BUCKET, Key=KEY, Body=b"1\n2\n3\n4\n")
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=s3_empty_client, max_workers=2, block_size=3
    ) as reader:
        reader.seek(-2)
        assert reader.tell() == 0
        assert reader.read(2) == b"1\n"
        reader.seek(100)
        assert reader.tell() == 8
        assert reader.read(2) == b""

        with pytest.raises(ValueError):
            reader.seek(0, "error_whence")

    with pytest.raises(IOError):
        reader.seek(0)


def test_s3_prefetch_reader_fetch(client, mocker):
    get_object_func = mocker.spy(client, "get_object")
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        max_workers=2,
        block_size=7,
        max_buffer_size=4 * 7,
        block_forward=2,
    ) as reader:
        # 打开 reader, _executor 没有执行
        # get_object_func.assert_not_called() in Python 3.6+
        assert get_object_func.call_count == 1

        reader._buffer
        # 调用 _buffer 会导致 _executor 开始执行
        # 在下载了两个 block 后阻塞地等待 _downloading 事件
        sleep_until_downloaded(reader)
        get_object_func.assert_any_call(Bucket=BUCKET, Key=KEY, Range="bytes=0-6")
        get_object_func.assert_any_call(Bucket=BUCKET, Key=KEY, Range="bytes=7-13")
        get_object_func.assert_any_call(Bucket=BUCKET, Key=KEY, Range="bytes=14-20")
        assert not reader._is_downloading
        assert get_object_func.call_count == 3
        get_object_func.reset_mock()

        # 以下三次 read 不会引起 _executor 启动
        reader.read(0)
        sleep_until_downloaded(reader)
        reader.read(7)
        sleep_until_downloaded(reader)
        # get_object_func.assert_not_called() in Python 3.6+
        assert get_object_func.call_count == 0

        # 读 block0 的前 2 字节, _executor 预读 block4
        # 完成后阻塞地等待 _downloading 事件
        reader.read(2)
        sleep_until_downloaded(reader)
        get_object_func.assert_called_once_with(
            Bucket=BUCKET, Key=KEY, Range="bytes=21-27"
        )
        assert not reader._is_downloading
        get_object_func.reset_mock()

        # 读到 block1, 引发 _executor 预读 block5
        reader.read(6)
        sleep_until_downloaded(reader)
        get_object_func.assert_called_once_with(
            Bucket=BUCKET, Key=KEY, Range="bytes=28-34"
        )
        assert not reader._is_downloading
        get_object_func.reset_mock()

        # reader._futures 可满足 size, 不会引发 _executor 下载
        # 且 _executor 仍旧阻塞
        reader.read(6)
        assert get_object_func.call_count == 0
        assert not reader._is_downloading

        # reader._futures 可满足 size, 不会引发 _executor 下载
        reader.read(21)
        sleep_until_downloaded(reader)
        assert not reader._is_downloading
        assert reader._is_alive


def test_s3_prefetch_reader_close(client):
    reader = S3PrefetchReader(BUCKET, KEY, s3_client=client)
    reader.close()
    assert reader.closed

    with S3PrefetchReader(BUCKET, KEY, s3_client=client) as reader:
        pass
    assert reader.closed

    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, max_workers=1, block_size=1
    ) as reader:
        # 主线程休眠, 等待 reader.fetcher 线程阻塞在 _donwloading 事件上
        sleep_until_downloaded(reader)
    assert reader.closed

    with pytest.raises(IOError):
        reader.read()


def test_s3_prefetch_reader_refetch_current_block_when_future_evicted(client):
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        max_workers=2,
        block_size=7,
        max_buffer_size=3 * 7,
        block_forward=2,
    ) as reader:
        reader.seek(14)
        reader._submit_future(2)
        reader._submit_future(3)
        reader._submit_future(4)
        reader._futures.pop(2)

        assert reader.read(7) == b"block2 "


def test_s3_prefetch_reader_seek(client):
    with S3PrefetchReader(BUCKET, KEY, s3_client=client) as reader:
        reader.seek(0)

        reader.read(7)
        reader.seek(7)
        reader.seek(0, os.SEEK_CUR)
        reader.seek(-28, os.SEEK_END)

        reader.seek(-1, os.SEEK_CUR)
        reader.seek(0, os.SEEK_CUR)
        reader.seek(1, os.SEEK_CUR)

        reader.seek(-1, os.SEEK_END)
        reader.seek(0, os.SEEK_END)
        reader.seek(1, os.SEEK_END)


def test_s3_prefetch_reader_backward_seek_and_the_target_in_remains(client, mocker):
    """目标 offset 在 remains 中 重置 remains 位置"""
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        max_workers=2,
        block_size=3,
        max_buffer_size=3 * 3,
        block_forward=2,
    ) as reader:
        assert reader._cached_blocks == [0]

        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {2, 1, 0}

        reader.seek(3)
        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {3, 2, 1}

        reader.seek(1)
        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {2, 1, 0}


def test_s3_prefetch_reader_max_buffer_size_eq_0(client, mocker):
    """目标 offset 在 remains 中 重置 remains 位置"""
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        max_workers=2,
        block_size=3,
        max_buffer_size=0,
    ) as reader:
        assert reader._cached_blocks == []

        reader._buffer
        sleep_until_downloaded(reader)
        assert reader._cached_blocks == []

        reader.seek(3)
        reader._buffer
        sleep_until_downloaded(reader)
        assert reader._cached_blocks == []

        reader.seek(1)
        reader._buffer
        sleep_until_downloaded(reader)
        assert reader._cached_blocks == []


def test_s3_path_prefetch_cursor(client: Any) -> None:
    """Check byte positions across line reads, seeks and a short final read.

    :param client: S3 client with the test bucket.
    """
    client.put_object(Bucket=BUCKET, Key=KEY, Body=b"first\nlast")
    with S3Path(f"s3://{BUCKET}/{KEY}").open("rb", block_size=3) as reader:
        assert reader.readline() == b"first\n"
        assert reader.tell() == 6
        assert reader.seek(-2, os.SEEK_END) == 8
        buffer = bytearray(b"----")
        assert reader.readinto(buffer) == 2
        assert buffer == b"st--"
        assert reader.readinto(buffer) == 0


@pytest.mark.parametrize("block_forward", [None, 0, 1])
def test_block_forward_window(client: Any, block_forward: int | None) -> None:
    """Check that only automatic read-ahead grows and resets on a distant seek.

    :param client: S3 client with the test object.
    :param block_forward: Automatic, disabled or fixed read-ahead.
    """
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        block_size=3,
        max_buffer_size=15,
        block_forward=block_forward,
    ) as reader:
        for expected in (0, 1, 2, 4):
            reader.read(3)
            assert reader._block_forward == (
                expected if block_forward is None else block_forward
            )
        reader.seek(0)
        assert reader._block_forward == (block_forward or 0)


def test_s3_prefetch_reader_block_forward_eq_0(client, mocker):
    """目标 offset 在 remains 中 重置 remains 位置"""
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        max_workers=2,
        block_size=3,
        max_buffer_size=3 * 2,
        block_forward=0,
    ) as reader:
        assert reader._block_forward == 0
        assert reader._cached_blocks == [0]

        reader._buffer
        sleep_until_downloaded(reader)
        assert reader._cached_blocks == [0]

        reader.seek(3)
        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {0, 1}

        reader.seek(9)
        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {1, 3}

        reader.seek(1)
        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {3, 0}


def test_s3_prefetch_reader_backward_block_forward_eq_1(client, mocker):
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        max_workers=2,
        block_size=3,
        max_buffer_size=3 * 3,
        block_forward=1,
    ) as reader:
        assert reader.read(6) == b"block0"
        assert set(reader._cached_blocks) == {0, 2, 1}

        assert reader.read(7) == b" block1"
        assert set(reader._cached_blocks) == {3, 5, 4}

        assert reader.read(7) == b" block2"
        assert set(reader._cached_blocks) == {5, 7, 6}


def test_s3_prefetch_reader_backward_seek_and_the_target_out_of_remains(client, mocker):
    """
    目标 offset 在 buffer 外, 停止现有 future, 丢弃当前 buffer,
    以目标 offset 作为新的起点启动新的 future
    """
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        max_workers=2,
        block_size=3,
        max_buffer_size=3 * 3,
        block_forward=2,
    ) as reader:  # buffer 最大为 6B
        assert reader._cached_blocks == [0]

        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {2, 1, 0}

        reader.seek(10)
        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {5, 4, 3}

        reader.seek(0)
        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {2, 1, 0}


def test_s3_prefetch_reader_seek_and_the_target_in_buffer(client, mocker):
    """
    目标 offset 在 buffer 中, 丢弃目标 block 之前的全部 block,
    必要时截断目标 block 的前半部分
    """
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        max_workers=3,
        block_size=3,
        max_buffer_size=3 * 3,
        block_forward=2,
    ) as reader:  # buffer 最长为 9B
        assert reader._cached_blocks == [0]

        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {2, 1, 0}

        reader.seek(1)
        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {2, 1, 0}

        reader.seek(5)
        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {3, 2, 1}

        reader.seek(10)
        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {5, 4, 3}


def test_s3_prefetch_reader_seek_and_the_target_out_of_buffer(client, mocker):
    """
    目标 offset 在 buffer 外, 停止现有 future, 丢弃当前 buffer,
    以目标 offset 作为新的起点启动新的 future
    """
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        max_workers=2,
        block_size=3,
        max_buffer_size=3 * 3,
        block_forward=2,
    ) as reader:  # buffer 最大为 6B
        assert reader._cached_blocks == [0]

        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {2, 1, 0}

        reader.seek(10)
        reader._buffer
        sleep_until_downloaded(reader)
        assert set(reader._cached_blocks) == {5, 4, 3}


def test_s3_prefetch_reader_read_with_forward_seek(client):
    """向后 seek 后, 测试 read 结果的正确性"""
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        reader.seek(2)
        assert reader.read(4) == b"ock0"
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        reader.read(1)
        reader.seek(3)
        assert reader.read(4) == b"ck0 "
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        sleep_until_downloaded(reader)  # 休眠以确保 buffer 被填充满
        reader.seek(7)  # 目标 offset 距当前位置正好为一个 block 大小
        assert reader.read(7) == b"block1 "
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        reader.read(1)
        reader.seek(7)
        assert reader.read(7) == b"block1 "

    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        reader.seek(21)
        assert reader.read(7) == b"block3 "
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        reader.seek(-1, os.SEEK_END)
        assert reader.read(2) == b" "


def test_s3_prefetch_reader_tell(client):
    with S3PrefetchReader(BUCKET, KEY, s3_client=client) as reader:
        assert reader.tell() == 0
        reader.read(0)
        assert reader.tell() == 0
        reader.read(1)
        assert reader.tell() == 1
        reader.read(6)
        assert reader.tell() == 7
        reader.read(28)
        assert reader.tell() == 35


def test_s3_prefetch_reader_tell_after_seek(client):
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        reader.seek(2)
        assert reader.tell() == 2
        reader.seek(3)
        assert reader.tell() == 3
        reader.seek(13)
        assert reader.tell() == 13
        reader.seek(0, os.SEEK_END)
        assert reader.tell() == 35


def test_s3_prefetch_reader_readinto(client):
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        max_workers=2,
        block_size=3,
        max_buffer_size=3 * 3,
        block_forward=2,
    ) as reader:
        assert reader.readinto(bytearray(b"test")) == 4

    with pytest.raises(IOError):
        reader.readinto(bytearray(b"test"))


@pytest.mark.parametrize(("budget", "forward"), [(0, None), (16, 0), (16, 1)])
def test_s3_prefetch_reader_changed_during_read(
    client: Any, budget: int, forward: int | None
) -> None:
    """Detect changes on both direct range reads and prefetched blocks."""
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        block_size=4,
        max_buffer_size=budget,
        block_forward=forward,
        max_workers=1,
    ) as reader:
        assert reader.read(1) == CONTENT[:1]
        client.put_object(Bucket=BUCKET, Key=KEY, Body=b"x" * len(CONTENT))
        reader.seek(28)
        with pytest.raises(S3FileChangedError):
            reader.read(1)
        assert reader.tell() == 28


def test_empty_file(client):
    with S3PrefetchReader(BUCKET, KEY, s3_client=client) as reader:
        reader._fetch_response(start=0, end=1)

    KEY2 = "key2"
    client.put_object(Bucket=BUCKET, Key=KEY2, Body=b"")

    with pytest.raises(S3InvalidRangeError):
        with S3PrefetchReader(BUCKET, KEY2, s3_client=client) as error_reader:
            error_reader._fetch_response(start=0, end=1)


def test_s3_prefetch_reader_no_buffer(client: Any) -> None:
    """Get version metadata and deliver bytes without caching blocks."""
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        max_buffer_size=0,
    ) as reader:
        assert reader._block_capacity == 0
        assert reader._block_forward == 0
        assert list(reader._futures.keys()) == []
        assert reader._content_size > 0
        assert reader._content_etag is not None

        reader.read()

        assert list(reader._futures.keys()) == []


def test_shared_open_missing_object_without_cache(client: Any) -> None:
    """Translate HEAD failures through both shared-cache openers.

    :param client: S3 fixture with an existing bucket.
    """
    path = f"s3://{BUCKET}/missing"
    with pytest.raises(S3FileNotFoundError):
        smart_open(path, "rb", share_cache_key="missing", max_buffer_size=0)
    with pytest.raises(S3FileNotFoundError):
        s3_share_cache_open(path, "rb", max_buffer_size=0)


@pytest.mark.parametrize("reader_class", [S3PrefetchReader, S3ShareCacheReader])
@pytest.mark.parametrize("budget", [0, 4])
def test_s3_ignored_range(reader_class: type[S3PrefetchReader], budget: int) -> None:
    """Read the correct range when each GET returns the entire object.

    :param reader_class: Reader with private or shared caching.
    :param budget: Cache disabled or limited to one block.
    """
    content = b"abcdefghij"
    client = Mock()
    client.head_object.return_value = {"ContentLength": len(content)}

    def full_response(**kwargs: Any) -> dict:
        """Return a fresh full response to every range request."""
        return {"ContentLength": len(content), "Body": BytesIO(content)}

    client.get_object.side_effect = full_response
    with reader_class(
        BUCKET, KEY, s3_client=client, block_size=4, max_buffer_size=budget
    ) as reader:
        assert reader.read() == content
        reader.seek(5)
        assert reader.read(3) == content[5:8]
        assert reader.read() == content[8:]


def test_s3_ignored_range_limits_body_reads() -> None:
    """Skip a full response prefix in bounded chunks and stop at the range end."""
    client = Mock()
    client.head_object.return_value = {"ContentLength": len(CONTENT)}
    body = Mock(wraps=BytesIO(CONTENT))
    client.get_object.return_value = {"ContentLength": len(CONTENT), "Body": body}
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, block_size=4, max_buffer_size=0
    ) as reader:
        reader.seek(13)
        assert reader.read(2) == CONTENT[13:15]
    sizes = [call.args[0] if call.args else -1 for call in body.read.call_args_list]
    assert all(0 < size <= 4 for size in sizes)
    assert sum(sizes) == 15
    body.close.assert_called_once()


def test_s3_invalid_first_range_is_not_an_empty_object(mocker: MockerFixture) -> None:
    """Reject an invalid initial range without falling back to an unbounded GET.

    :param mocker: Ensure the first block is requested on open.
    """
    mocker.patch("megfile.lib.s3_prefetch_reader.READER_LAZY_PREFETCH", False)
    client = Mock()
    client.head_object.return_value = {"ContentLength": 8}
    client.get_object.return_value = {
        "ContentRange": "bytes 4-7/8",
        "Body": BytesIO(b"efgh"),
    }
    with pytest.raises(S3InvalidRangeError):
        S3PrefetchReader(BUCKET, KEY, s3_client=client, block_size=4)
    client.get_object.assert_called_once_with(Bucket=BUCKET, Key=KEY, Range="bytes=0-3")


@pytest.mark.parametrize("header", ["bytes 0-3/8", "bytes 4-5/8"])
def test_s3_wrong_content_range(header: str) -> None:
    """Reject a wrong range and allow a retry from the original cursor.

    :param header: Incorrect start or end in the second response.
    """
    client = Mock()
    client.head_object.return_value = {"ContentLength": 8}
    client.get_object.side_effect = [
        {"ContentRange": "bytes 0-3/8", "Body": BytesIO(b"abcd")},
        {"ContentRange": header, "Body": BytesIO(b"abcd")},
        {"ContentRange": "bytes 4-7/8", "Body": BytesIO(b"efgh")},
    ]
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, block_size=4, max_buffer_size=8
    ) as reader:
        assert reader.read(1) == b"a"
        with pytest.raises(S3InvalidRangeError):
            reader.read()
        assert reader.tell() == 1
        assert reader.read() == b"bcdefgh"


def test_s3_prefetch_reader_size(client: Any, mocker: MockerFixture) -> None:
    """Use ContentLength if the initial response omits ContentRange."""

    def fake_fetch_response(*args: Any, **kwargs: Any) -> dict:
        return {
            "ContentLength": 123,
            "Body": BytesIO(bytes(123)),
            "ETag": "test",
        }

    mocker.patch(
        "megfile.lib.s3_prefetch_reader.S3PrefetchReader._fetch_response",
        fake_fetch_response,
    )
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
    ) as reader:
        assert reader._content_size == 123


def test_no_prefetch_readline_binary(client):  # noqa: ARG002
    """Test readline with max_buffer_size=0 in binary mode."""
    content = b"line1\nline2\nline3"
    key = "test_no_prefetch_readline_binary.txt"
    client.put_object(Bucket=BUCKET, Key=key, Body=content)

    with S3PrefetchReader(
        BUCKET,
        key,
        s3_client=client,
        max_buffer_size=0,
    ) as reader:
        line1 = reader.readline()
        assert line1 == b"line1\n"
        line2 = reader.readline()
        assert line2 == b"line2\n"
        line3 = reader.readline()
        assert line3 == b"line3"


@pytest.mark.parametrize("lazy", [False, True])
def test_cold_and_empty_reads(client: Any, mocker: MockerFixture, lazy: bool) -> None:
    """Cold reads only fetch the first demand block; empty reads do no work."""
    mocker.patch("megfile.lib.s3_prefetch_reader.READER_LAZY_PREFETCH", lazy)
    get_object = mocker.spy(client, "get_object")
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, block_size=4, max_buffer_size=16, max_workers=1
    ) as reader:
        assert get_object.call_count == (0 if lazy else 1)
        assert reader.read(0) == reader.readline(0) == b""
        assert reader.readinto(bytearray()) == 0
        assert reader.tell() == 0
        assert get_object.call_count == (0 if lazy else 1)
        assert reader.read(1) == CONTENT[:1]
        assert list(reader._futures) == [0]
    assert get_object.call_count == 1
    with pytest.raises(IOError):
        reader.readline(0)


def test_cold_demand_precedes_fixed_lookahead(
    client: Any, mocker: MockerFixture
) -> None:
    """Single-worker scheduling serves a cache miss before speculative blocks."""
    mocker.patch("megfile.lib.s3_prefetch_reader.READER_LAZY_PREFETCH", True)
    get_object = mocker.spy(client, "get_object")
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, block_size=4, block_forward=3, max_workers=1
    ) as reader:
        reader.seek(8)
        assert reader.read(1) == CONTENT[8:9]
        for future in reader._futures.values():
            future.result(timeout=5)
    assert [call.kwargs["Range"] for call in get_object.call_args_list] == [
        "bytes=8-11",
        "bytes=12-15",
        "bytes=16-19",
        "bytes=20-23",
    ]


@pytest.mark.parametrize("capacity", [1, 4])
def test_sparse_probes_then_sequential_read(
    client: Any, mocker: MockerFixture, capacity: int
) -> None:
    """Sparse probes use exact ranges and a following scan reuses cached blocks."""
    content = bytes(range(128))
    client.put_object(Bucket=BUCKET, Key=KEY, Body=content)
    get_object = mocker.spy(client, "get_object")
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        block_size=4,
        max_buffer_size=4 * capacity,
        max_workers=1,
    ) as reader:
        for pos in [112, 92, 72, 52, 32]:
            reader.seek(pos)
            assert reader.read(1) == content[pos : pos + 1]
            assert get_object.call_args.kwargs["Range"] == f"bytes={pos}-{pos}"
        get_object.reset_mock()
        reader.seek(0)
        assert b"".join(reader.read(1) for _ in range(64)) == content[:64]
        for future in reader._futures.values():
            future.result(timeout=5)
        # Sixteen blocks consumed, plus at most three blocks of lookahead.
        assert 0 < get_object.call_count <= 16 + capacity - 1
        assert reader._block_forward == capacity - 1


@pytest.mark.parametrize("jump", [False, True], ids=["close", "seek"])
@pytest.mark.parametrize("workers", [1, None], ids=["private-pool", "shared-pool"])
def test_cancel_unstarted_prefetch(
    client: Any, mocker: MockerFixture, jump: bool, workers: int | None
) -> None:
    """Cancel exclusively owned downloads still queued on either kind of pool."""
    get_object = mocker.spy(client, "get_object")
    release = Event()
    with ThreadPoolExecutor(max_workers=1) as executor:
        mocker.patch(
            "megfile.lib.base_prefetch_reader.process_local", return_value=executor
        )
        try:
            with S3PrefetchReader(
                BUCKET,
                KEY,
                s3_client=client,
                block_size=2,
                block_forward=3,
                max_workers=workers,
            ) as reader:
                reader._executor.submit(release.wait, 5)
                assert reader.read(1) == CONTENT[:1]
                pending = [reader._futures[index] for index in (1, 2, 3)]
                pending[-1].add_done_callback(lambda _: release.set())
                if jump:
                    reader.seek(20)
                else:
                    reader.close()
                assert all(future.cancelled() for future in pending)
                release.set()
                if jump:
                    assert reader.read(1) == CONTENT[20:21]
        finally:
            release.set()
    assert not {"bytes=2-3", "bytes=4-5", "bytes=6-7"}.intersection(
        call.kwargs["Range"] for call in get_object.call_args_list
    )


def test_uncached_readline_block_boundary(client: Any) -> None:
    """Read consecutive lines and limited segments ending exactly at block edges."""
    content = b"abc\ndef\n01234567!"
    client.put_object(Bucket=BUCKET, Key=KEY, Body=content)
    expected = BytesIO(content)
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, block_size=4, max_buffer_size=0
    ) as reader:
        for size in (-1, -1, 4):
            assert reader.readline(size) == expected.readline(size)
            assert reader.tell() == expected.tell()
        assert reader.read(1) == expected.read(1)
        assert reader.readline() == expected.readline()


def test_full_cache_reuses_demand_blocks(client: Any, mocker: MockerFixture) -> None:
    """Fill the LRU, slide through it and revisit two cached demand blocks."""
    get_object = mocker.spy(client, "get_object")
    with S3PrefetchReader(
        BUCKET,
        KEY,
        s3_client=client,
        block_size=4,
        block_forward=3,
        max_buffer_size=16,
        max_workers=1,
    ) as reader:
        assert reader.read(24) == CONTENT[:24]
        for future in reader._futures.values():
            future.result(timeout=5)
        assert len(reader._futures) == 4
        # Six blocks consumed and three prefetched. Each range is fetched once.
        assert (
            get_object.call_count
            == len({c.kwargs["Range"] for c in get_object.call_args_list})
            == 9
        )
        get_object.reset_mock()
        for pos in (28, 20):
            reader.seek(pos)
            assert reader.read(1) == CONTENT[pos : pos + 1]
        get_object.assert_not_called()


def test_seek_prioritizes_queued_demand(client: Any, mocker: MockerFixture) -> None:
    """A seek inside the pending window prioritizes the new demand block."""
    get_object = mocker.spy(client, "get_object")
    release = Event()
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, block_size=4, block_forward=3, max_workers=1
    ) as reader:
        try:
            reader._executor.submit(release.wait, 5)
            assert reader.read(1) == CONTENT[:1]
            reader.seek(12)
            release.set()
            assert reader.read(1) == CONTENT[12:13]
        finally:
            release.set()
    assert [c.kwargs["Range"] for c in get_object.call_args_list[:2]] == [
        "bytes=0-3",
        "bytes=12-15",
    ]


def test_seek_batches_bounded_demand(client: Any, mocker: MockerFixture) -> None:
    """Read an unaligned demand in two budget-sized pieces with no lookahead."""
    content = bytes(range(128))
    client.put_object(Bucket=BUCKET, Key=KEY, Body=content)
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, block_size=4, max_buffer_size=16, max_workers=1
    ) as reader:
        reader.seek(47)
        original = client.get_object
        changed = True

        def fetch(**kwargs: Any) -> dict:
            """Simulate an ETag mismatch in the second range of the first read."""
            response = original(**kwargs)
            if changed and kwargs["Range"] == "bytes=63-78":
                response["ETag"] = '"other"'
            return response

        get = mocker.patch.object(client, "get_object", side_effect=fetch)
        with pytest.raises(S3FileChangedError):
            reader.read(32)
        assert reader.tell() == 47
        changed = False
        get.reset_mock()
        assert reader.read(32) == content[47:79]
        assert [c.kwargs["Range"] for c in get.call_args_list] == [
            "bytes=47-62",
            "bytes=63-78",
        ]
        assert reader.read(1) == content[79:80]
        assert reader.tell() == 80


def test_long_suffix_after_seek_uses_workers(
    client: Any, mocker: MockerFixture
) -> None:
    """A long suffix after a jump retains the parallel sequential-read path."""
    content = bytes(range(128))
    client.put_object(Bucket=BUCKET, Key=KEY, Body=content)
    with S3PrefetchReader(
        BUCKET, KEY, s3_client=client, block_size=4, max_buffer_size=16, max_workers=2
    ) as reader:
        reader.seek(47)
        submit = mocker.spy(reader._executor, "submit")
        assert reader.read() == content[47:]
        assert submit.call_count == 21
        assert reader._block_forward == 3
