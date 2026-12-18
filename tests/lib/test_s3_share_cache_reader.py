import os
import time
from concurrent.futures import Future
from io import BytesIO
from unittest.mock import Mock

import pytest
from botocore.client import BaseClient
from pytest_mock import MockerFixture

from megfile import smart_open
from megfile.lib.s3_share_cache_reader import (
    BlockRange,
    S3ShareCacheReader,
    ShareCacheFutureManager,
)
from tests.test_s3 import s3_empty_client  # noqa: F401

BUCKET = "bucket"
KEY = "key"


@pytest.fixture
def client(s3_empty_client):
    s3_empty_client.create_bucket(Bucket=BUCKET)
    content = b"block0 block1 block2 block3 block4 "
    s3_empty_client.put_object(Bucket=BUCKET, Key=KEY, Body=content)
    return s3_empty_client


def sleep_until_downloaded(reader, timeout: int = 5):
    for _ in range(timeout * 10):
        if not reader._is_downloading:
            return
        time.sleep(0.1)
    raise TimeoutError


def test_s3_share_cache_reader(client):
    with S3ShareCacheReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        # size = 0
        assert reader.read(0) == b""

        # block 内读
        assert reader.read(2) == b"bl"

        # 跨 block 读
        assert reader.read(6) == b"ock0 b"

        assert reader.read(6) == b"lock1 "

        # 连续读多个 block, 且 size 超过剩余数据大小
        assert reader.read(21 + 1) == b"block2 block3 block4 "

        # 从头再读
        reader.seek(0)
        assert reader.read() == b"block0 block1 block2 block3 block4 "

    with S3ShareCacheReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        assert reader.read() == b"block0 block1 block2 block3 block4 "


def test_s3_share_cache_reader_readline(s3_empty_client):
    s3_empty_client.create_bucket(Bucket=BUCKET)
    s3_empty_client.put_object(Bucket=BUCKET, Key=KEY, Body=b"1\n2\n3\n\n4444\n5")
    with S3ShareCacheReader(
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


def test_s3_share_cache_reader_readline_without_line_break_at_all(client):
    with S3ShareCacheReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=40
    ) as reader:  # block_size > content_length
        reader.read(1)
        assert reader.readline() == b"lock0 block1 block2 block3 block4 "


def test_s3_share_cache_reader_readline_tailing_block(s3_empty_client):
    s3_empty_client.create_bucket(Bucket=BUCKET)
    s3_empty_client.put_object(Bucket=BUCKET, Key=KEY, Body=b"123456")
    with S3ShareCacheReader(
        BUCKET, KEY, s3_client=s3_empty_client, max_workers=2, block_size=3
    ) as reader:
        # next block is empty
        assert reader.readline() == b"123456"


def test_s3_share_cache_reader_read_readline_mix(s3_empty_client):
    s3_empty_client.create_bucket(Bucket=BUCKET)
    s3_empty_client.put_object(Bucket=BUCKET, Key=KEY, Body=b"1\n2\n3\n4\n")
    with S3ShareCacheReader(
        BUCKET, KEY, s3_client=s3_empty_client, max_workers=2, block_size=3
    ) as reader:
        assert reader.readline() == b"1\n"
        assert reader.read(2) == b"2\n"
        assert reader.readline() == b"3\n"
        assert reader.read(1) == b"4"
        assert reader.readline() == b"\n"
        assert reader.readline() == b""


def test_s3_share_cache_reader_read_readline_mix_multiple_reader(s3_empty_client):
    KEY2 = "key2"
    s3_empty_client.create_bucket(Bucket=BUCKET)
    s3_empty_client.put_object(Bucket=BUCKET, Key=KEY, Body=b"1\n2\n3\n4\n")
    s3_empty_client.put_object(Bucket=BUCKET, Key=KEY2, Body=b"5\n6\n7\n8\n")

    reader = S3ShareCacheReader(
        BUCKET, KEY, s3_client=s3_empty_client, max_workers=2, block_size=3
    )
    reader2 = S3ShareCacheReader(
        BUCKET, KEY2, s3_client=s3_empty_client, max_workers=2, block_size=3
    )
    assert reader.readline() == b"1\n"
    assert reader.read(2) == b"2\n"
    assert reader.readline() == b"3\n"
    assert reader.read(1) == b"4"
    assert reader.readline() == b"\n"
    assert reader.readline() == b""

    assert reader2.readline() == b"5\n"
    assert reader2.read(2) == b"6\n"
    assert reader2.readline() == b"7\n"
    assert reader2.read(1) == b"8"
    assert reader2.readline() == b"\n"
    assert reader2.readline() == b""
    reader.close()
    reader2.close()


def test_s3_share_cache_reader_fetch(client: BaseClient, mocker: MockerFixture) -> None:
    """只有实际读取才会启动前向预取。"""
    get_object_func = mocker.spy(client, "get_object")
    with S3ShareCacheReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7, block_forward=2
    ) as reader:
        assert reader.read(0) == b""
        assert get_object_func.call_count == 1
        assert reader.read(1) == b"b"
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
        reader.read(6)
        sleep_until_downloaded(reader)
        # get_object_func.assert_not_called() in Python 3.6+
        assert get_object_func.call_count == 0

        # 读 block0 的前 2 字节, _executor 预读 block3,
        # 完成后阻塞地等待 _downloading 事件
        reader.read(2)
        sleep_until_downloaded(reader)
        get_object_func.assert_called_once_with(
            Bucket=BUCKET, Key=KEY, Range="bytes=21-27"
        )
        assert not reader._is_downloading
        get_object_func.reset_mock()

        # 读到 block1, 引发 _executor 开始预读 block4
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
        # get_object_func.assert_not_called() in Python 3.6+
        assert get_object_func.call_count == 0
        assert not reader._is_downloading

        # reader._futures 可满足 size, 不会引发 _executor 下载
        reader.read(21)
        sleep_until_downloaded(reader)
        assert not reader._is_downloading
        assert reader._is_alive


def test_missing_demand_future(client: BaseClient, mocker: MockerFixture) -> None:
    """当前块缺少下载任务时，读取应明确报错并保留原来的位置。

    :param client: 含测试对象的 S3 客户端。
    :param mocker: 模拟缓存未返回当前块的下载任务。
    """
    with S3ShareCacheReader(BUCKET, KEY, s3_client=client) as reader:
        mocker.patch.object(reader._futures, "acquire", return_value=None)
        with pytest.raises(RuntimeError, match="Missing download future for block 0"):
            reader.read(1)
        assert reader.tell() == 0


def test_s3_share_cache_reader_close(client):
    reader = S3ShareCacheReader(BUCKET, KEY, s3_client=client)
    reader.close()
    assert reader.closed

    with S3ShareCacheReader(BUCKET, KEY, s3_client=client) as reader:
        pass
    assert reader.closed

    with S3ShareCacheReader(
        BUCKET, KEY, s3_client=client, max_workers=1, block_size=1
    ) as reader:
        # 主线程休眠, 等待 reader.fetcher 线程阻塞在 _donwloading 事件上
        sleep_until_downloaded(reader)
    assert reader.closed


def test_s3_share_cache_reader_seek(client):
    with S3ShareCacheReader(BUCKET, KEY, s3_client=client) as reader:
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


@pytest.mark.parametrize("offsets", [(0, 3, 1), (0, 10, 0), (0, 1, 5, 10)])
def test_shared_cache_seek_window(client: BaseClient, offsets: tuple[int, ...]) -> None:
    """块内、块外及回跳后，缓存只容纳当前三个块。"""
    with S3ShareCacheReader(
        BUCKET,
        KEY,
        s3_client=client,
        block_size=3,
        max_buffer_size=9,
        max_workers=1,
        block_forward=2,
    ) as reader:
        for offset in offsets:
            reader.seek(offset)
            assert (
                reader.read(1) == b"block0 block1 block2 block3 "[offset : offset + 1]
            )
            sleep_until_downloaded(reader)
            start = (offset // 3) * 3
            assert {key.start for key in reader._cached_blocks} == {
                start,
                start + 3,
                start + 6,
            }


def test_s3_share_cache_reader_read_with_forward_seek(client):
    """向后 seek 后, 测试 read 结果的正确性"""
    with S3ShareCacheReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        reader.seek(2)
        assert reader.read(4) == b"ock0"
    with S3ShareCacheReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        reader.read(1)
        reader.seek(3)
        assert reader.read(4) == b"ck0 "
    with S3ShareCacheReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        sleep_until_downloaded(reader)  # 休眠以确保 buffer 被填充满
        reader.seek(7)  # 目标 offset 距当前位置正好为一个 block 大小
        assert reader.read(7) == b"block1 "
    with S3ShareCacheReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        reader.read(1)
        reader.seek(7)
        assert reader.read(7) == b"block1 "

    with S3ShareCacheReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        reader.seek(21)
        assert reader.read(7) == b"block3 "
    with S3ShareCacheReader(
        BUCKET, KEY, s3_client=client, max_workers=2, block_size=7
    ) as reader:
        reader.seek(-1, os.SEEK_END)
        assert reader.read(2) == b" "


def test_s3_share_cache_reader_tell(client):
    with S3ShareCacheReader(BUCKET, KEY, s3_client=client) as reader:
        assert reader.tell() == 0
        reader.read(0)
        assert reader.tell() == 0
        reader.read(1)
        assert reader.tell() == 1
        reader.read(6)
        assert reader.tell() == 7
        reader.read(28)
        assert reader.tell() == 35


def test_s3_share_cache_reader_tell_after_seek(client):
    with S3ShareCacheReader(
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


def test_s3_share_cache_reader_read_large_amount_of_files(s3_empty_client):
    content = b" " * 100
    s3_empty_client.create_bucket(Bucket=BUCKET)

    readers = []
    for index in range(128):
        key = "%s-%d" % (KEY, index)
        s3_empty_client.put_object(Bucket=BUCKET, Key=key, Body=content)

        reader = S3ShareCacheReader(
            BUCKET, key, s3_client=s3_empty_client, block_size=16
        )
        readers.append(reader)

    for _ in range(10):
        for reader in readers:
            assert reader.read(10) == b" " * 10

    for reader in readers:
        assert reader.read() == b""


def test_shared_handles_reuse_bytes_with_separate_cursors(
    client: BaseClient, mocker: MockerFixture
) -> None:
    """两个句柄交错读取同一区间时共享 GET，同时保持独立位置。"""
    get = mocker.spy(client, "get_object")
    options = {"share_cache_key": "cursors", "block_size": 7, "block_forward": 1}
    with (
        smart_open("s3://bucket/key", "rb", **options) as a,
        smart_open("s3://bucket/key", "rb", **options) as b,
    ):
        assert a.read(1) == b"b"
        assert b.read(2) == b"bl"
        assert a.read(1) == b"l"
        a.seek(7)
        b.seek(7)
        assert a.read(2) == b"bl"
        a.close()
        assert b.read(7) == b"block1 "
        assert [c.kwargs["Range"] for c in get.call_args_list].count("bytes=7-13") == 1


def test_shared_handles_isolate_versions_and_block_sizes(client: BaseClient) -> None:
    """同键改写和不同块宽均与缓存里的旧区间区分。"""
    path = "s3://bucket/key"
    content = bytes(range(64))
    client.put_object(Bucket=BUCKET, Key=KEY, Body=content)
    options = {"share_cache_key": "versions", "block_forward": 1}
    with (
        smart_open(path, "rb", block_size=4, **options) as a,
        smart_open(path, "rb", block_size=8, **options) as b,
    ):
        a.seek(4)
        assert a.read(1) == b"\x04"
        b.seek(8)
        assert b.read(1) == b"\x08"
        sleep_until_downloaded(a)
        client.put_object(Bucket=BUCKET, Key=KEY, Body=b"x" * len(content))
        with smart_open(path, "rb", block_size=4, **options) as updated:
            updated.seek(4)
            assert updated.read(1) == b"x"


@pytest.mark.parametrize("same_client", [False, True])
def test_shared_ranges_without_common_source_or_version(same_client: bool) -> None:
    """分离不同客户端和缺少 ETag 的句柄。"""

    def make_client(content: bytes) -> Mock:
        def fetch(*, Bucket: str, Key: str, Range: str) -> dict:
            start, end = map(int, Range[6:].split("-"))
            response = {
                "ContentRange": f"bytes {start}-{end}/{len(content)}",
                "Body": BytesIO(content[start : end + 1]),
            }
            if not same_client:
                response["ETag"] = '"same"'
            return response

        client = Mock()
        client.get_object.side_effect = fetch
        return client

    first = make_client(b"abcdefgh")
    second = make_client(b"ABCDEFGH")
    options = {"block_size": 4, "block_forward": 1}
    with S3ShareCacheReader(BUCKET, KEY, s3_client=first, **options) as a:
        assert a.read(5) == b"abcde"
        if same_client:
            first.get_object.side_effect = second.get_object.side_effect
            second = first
        with S3ShareCacheReader(BUCKET, KEY, s3_client=second, **options) as b:
            b.seek(4)
            assert b.read(1) == b"E"


def test_shared_budget_entry_points(client: BaseClient, mocker: MockerFixture) -> None:
    """显式传入的预算限制可提交范围，零预算直读。"""
    from megfile.s3_path import s3_share_cache_open

    client.put_object(Bucket=BUCKET, Key=KEY, Body=bytes(range(128)))
    get = mocker.spy(client, "get_object")
    for opener, kwargs in [
        (smart_open, {"share_cache_key": "budget"}),
        (s3_share_cache_open, {"cache_key": "budget"}),
    ]:
        with opener(
            "s3://bucket/key",
            "rb",
            block_size=4,
            max_buffer_size=8,
            block_forward=1,
            **kwargs,
        ) as reader:
            assert reader.read(1) == b"\x00"
            sleep_until_downloaded(reader)
            assert get.call_count == 2
            assert len(reader._cached_blocks) == 2
        get.reset_mock()
        with opener(
            "s3://bucket/key", "rb", block_size=4, max_buffer_size=0, **kwargs
        ) as reader:
            reader.seek(40)
            assert reader.read(1) == b"("
            assert reader._cached_blocks == []
            get.assert_called_once_with(Bucket=BUCKET, Key=KEY, Range="bytes=40-40")
        get.reset_mock()


def test_shared_group_bounds_mixed_sizes(client: BaseClient) -> None:
    """同一预算内多个块宽的句柄共享实际区间字节上限。"""
    options = {"max_buffer_size": 12, "block_forward": 1}
    with (
        S3ShareCacheReader(BUCKET, KEY, s3_client=client, block_size=4, **options) as a,
        S3ShareCacheReader(BUCKET, KEY, s3_client=client, block_size=6, **options) as b,
    ):
        assert a._futures is b._futures
        for reader in (a, b, a, b):
            reader.seek(12)
            assert reader.read(1) == b"1"
            assert sum(key.stop - key.start for key in reader._cached_blocks) <= 12


def test_running_shared_range_retains_its_reservation_until_finished() -> None:
    """最后一个句柄关闭时，仍在下载的字节会继续占用共享预算。"""
    manager = ShareCacheFutureManager(8)
    source = (1, "old", "v1")
    other = (1, "other", "v1")
    manager.register(source)
    manager.register(other)
    running = Future()
    running.set_running_or_notify_cancel()
    queued = Future()
    assert (
        manager.acquire(BlockRange(source, 0, 4), lambda: running, required=True)
        is running
    )
    assert (
        manager.acquire(BlockRange(source, 4, 8), lambda: queued, required=False)
        is queued
    )

    submit = Mock(return_value=Future())
    wanted = BlockRange(other, 0, 8)
    assert manager.acquire(wanted, submit, required=False) is None
    manager.unregister(source)
    assert queued.cancelled()
    assert manager.acquire(wanted, submit, required=False) is None
    submit.assert_not_called()
    running.set_result(b"abcd")
    assert manager.acquire(wanted, submit, required=False) is submit.return_value
    submit.assert_called_once_with()
    manager.unregister(other)
    assert not manager


def test_full_first_response_fits_one_shared_block(mocker: MockerFixture) -> None:
    """Accept a full response without ContentRange for a small object.

    :param mocker: Request the first block on open.
    """
    mocker.patch("megfile.lib.s3_prefetch_reader.READER_LAZY_PREFETCH", False)
    client = Mock()
    client.get_object.return_value = {"ContentLength": 3, "Body": BytesIO(b"abc")}
    with S3ShareCacheReader(
        BUCKET, KEY, s3_client=client, block_size=4, max_buffer_size=4
    ) as reader:
        assert reader.read() == b"abc"
    client.get_object.assert_called_once_with(Bucket=BUCKET, Key=KEY, Range="bytes=0-3")


@pytest.mark.parametrize(
    ("method", "start"), [("read", 0), ("readinto", 1), ("readline", 2)]
)
def test_retry_after_shared_block_failure(
    client: BaseClient, mocker: MockerFixture, method: str, start: int
) -> None:
    """跨块读取失败后，重试应从原来的块内偏移开始。

    :param client: 含测试对象的 S3 客户端。
    :param mocker: 模拟第二块下载失败。
    :param method: 本次测试的读取方法。
    :param start: 首块中的读取起点。
    """
    mocker.patch("megfile.lib.s3_prefetch_reader.READER_LAZY_PREFETCH", False)
    options = {"block_size": 4, "max_buffer_size": 4}
    with S3ShareCacheReader(BUCKET, KEY, s3_client=client, **options) as reader:
        reader.seek(start)

        def read_eight() -> bytes:
            """调用被测方法并返回读取的字节。"""
            if method == "readinto":
                buffer = bytearray(8)
                assert reader.readinto(buffer) == 8
                return bytes(buffer)
            return getattr(reader, method)(8)

        failed = mocker.patch.object(
            reader, "_fetch_buffer", side_effect=OSError("transient error")
        )
        with pytest.raises(OSError, match="transient error"):
            read_eight()
        assert reader.tell() == start
        mocker.stop(failed)

        # 另一个句柄的首块会淘汰失败的第二块。
        with S3ShareCacheReader(BUCKET, KEY, s3_client=client, **options) as peer:
            assert peer.read(1) == b"b"
        if start == 0:
            reader.seek(0)
        assert read_eight() == b"block0 block1 "[start : start + 8]
        assert reader.tell() == start + 8


def test_new_reader_recovers_failed_first_block(
    client: BaseClient, mocker: MockerFixture
) -> None:
    """新句柄应当复用成功下载的首块，避免传播旧句柄的临时异常。

    :param client: 含测试对象的 S3 客户端。
    :param mocker: 模拟重新下载首块失败并记录请求。
    """
    mocker.patch("megfile.lib.s3_prefetch_reader.READER_LAZY_PREFETCH", False)
    options = {"block_size": 4, "max_buffer_size": 4}
    with S3ShareCacheReader(BUCKET, KEY, s3_client=client, **options) as reader:
        assert reader.read(5) == b"block"
        reader.seek(0)
        failed = mocker.patch.object(
            reader, "_fetch_buffer", side_effect=OSError("transient error")
        )
        with pytest.raises(OSError, match="transient error"):
            reader.readline(1)
        mocker.stop(failed)

        get = mocker.spy(client, "get_object")
        with S3ShareCacheReader(BUCKET, KEY, s3_client=client, **options) as peer:
            assert peer.read(1) == reader.read(1) == b"b"
            get.assert_called_once_with(Bucket=BUCKET, Key=KEY, Range="bytes=0-3")
            assert peer._futures._reserved == 4


@pytest.mark.parametrize("consumed", [1, 4])
def test_evicted_shared_block_is_released(
    client: BaseClient, mocker: MockerFixture, consumed: int
) -> None:
    """共享块被淘汰后，句柄应当按游标重新取块，不应保留整块数据。

    :param client: 含测试对象的 S3 客户端。
    :param mocker: 记录实际下载区间。
    :param consumed: 淘汰前已消费的字节数。
    """
    from weakref import ref

    mocker.patch("megfile.lib.s3_prefetch_reader.READER_LAZY_PREFETCH", False)
    client.put_object(Bucket=BUCKET, Key="other", Body=b"12345678")
    options = {"block_size": 4, "max_buffer_size": 4}
    with S3ShareCacheReader(BUCKET, KEY, s3_client=client, **options) as reader:
        cursor = ref(reader._buffer)
        assert reader.read(consumed) == b"bloc"[:consumed]
        with S3ShareCacheReader(BUCKET, "other", s3_client=client, **options) as peer:
            assert peer.read(1) == b"1"
            assert cursor() is None
            get = mocker.spy(client, "get_object")
            assert reader.read(1) == b"block"[consumed : consumed + 1]
            expected = "bytes=0-3" if consumed == 1 else "bytes=4-7"
            get.assert_called_once_with(Bucket=BUCKET, Key=KEY, Range=expected)
            assert reader.tell() == consumed + 1
            assert peer.read(1) == b"2"
