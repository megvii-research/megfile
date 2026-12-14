"""核对测速脚本在本地和通过 S3 客户端运行时的结果与计量口径。"""

import argparse
import json
import re
import sys
from pathlib import Path

import pytest
from botocore.client import BaseClient

from megfile import smart_open
from megfile.config import READER_BLOCK_SIZE, READER_MAX_BUFFER_SIZE
from scripts.benchmark.s3_prefetch_reader_test.prefetch_workloads import (
    WORKLOADS,
    generate_fixtures,
    generate_zip_images,
    run_workload,
)
from scripts.benchmark.s3_prefetch_reader_test.s3_prefetch import main, run_trial
from tests.test_s3 import s3_empty_client  # noqa: F401


@pytest.mark.parametrize("remote", [False, True])
def test_prefetch_trial(
    tmp_path: Path,
    s3_empty_client: BaseClient,
    remote: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """核对冷打开 ZIP 目录和按名读取单个成员的阶段计数。"""
    monkeypatch.setattr(
        "scripts.benchmark.s3_prefetch_reader_test.prefetch_workloads.ZIP_IMAGE_COUNT",
        10,
    )
    generate_zip_images(tmp_path)
    key = "small-images.zip"
    prefix = "s3://benchmark/fixtures" if remote else None
    if remote:
        s3_empty_client.create_bucket(Bucket="benchmark")
        s3_empty_client.put_object(
            Bucket="benchmark",
            Key=f"fixtures/{key}",
            Body=(tmp_path / key).read_bytes(),
        )
    args = argparse.Namespace(
        directory=tmp_path,
        s3_prefix=prefix,
        workers=1,
        strategy="no-cache",
        max_buffer_size=2048,
        block_size=128,
        seed=42,
        chunk_size=4096,
        share_cache=False,
        trace=False,
        rtt_ms=0,
    )
    expected = run_workload(
        "zip-one-image", lambda key: (tmp_path / key).open("rb"), block_size=128
    )
    result = run_trial(args, "zip-one-image", expected)
    assert "trace" not in result and "coverage" not in result
    assert result["sha256"] == expected
    assert result["head"] == 1
    assert result["amplification"] == 1
    assert result["get"] > 2
    assert set(result["keys"]) == {f"fixtures/{key}" if remote else key}
    phases = result["phases"]
    assert (
        phases["open"]["ms"]
        <= phases["index_ready"]["ms"]
        <= phases["first_result"]["ms"]
    )
    assert result["phases"]["closed"]["keys"] == result["keys"]
    with pytest.raises(ValueError, match="differs"):
        run_trial(args, "zip-one-image", "incorrect digest")


def test_trace_counts_distinct_consumed_and_downloaded_ranges(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """两个句柄重复取回首块，消费并集只含前两个字节。"""
    monkeypatch.setattr("megfile.lib.s3_prefetch_reader.READER_LAZY_PREFETCH", False)
    files = generate_fixtures(tmp_path, size=1024, block_size=32)
    args = argparse.Namespace(
        directory=tmp_path,
        s3_prefix=None,
        workers=1,
        strategy="zero-forward",
        max_buffer_size=64,
        block_size=32,
        seed=42,
        chunk_size=64,
        share_cache=False,
        trace=True,
        rtt_ms=0,
    )
    expected = run_workload("multi-reader", lambda key: files[key].open("rb"))
    result = run_trial(args, "multi-reader", expected)
    assert result["coverage"] == {
        "data.bin": {
            "unique_download_bytes": 32,
            "unique_read_bytes": 2,
            "repeat_download_bytes": 32,
            "unused_download_bytes": 30,
        }
    }
    events = result["trace"]
    assert all(e["key"] == "data.bin" and e["start_ms"] <= e["end_ms"] for e in events)
    gets = [e for e in events if e["op"] == "get"]
    assert [e["range"] for e in gets] == ["bytes=0-31", "bytes=0-31"]
    bodies = [e for e in events if e["op"] == "body"]
    assert [e["request_id"] for e in bodies] == [e["id"] for e in gets]
    assert [(e["offset"], e["length"]) for e in bodies] == [(0, 32), (0, 32)]
    reads = [e for e in events if e["op"] == "read"]
    assert [(e["offset"], e["length"]) for e in reads] == [(0, 1), (0, 2), (1, 1)]


@pytest.mark.parametrize("share_cache", [False, True])
def test_repeated_trials_preserve_shared_pool(
    tmp_path: Path, s3_empty_client: BaseClient, share_cache: bool
) -> None:
    """同一进程连续测速后，原有句柄仍能从共享线程池跨块读取。

    :param tmp_path: 本地测速样本的目录。
    :param s3_empty_client: 独立读者使用的模拟 S3 客户端。
    :param share_cache: 是否使用共享缓存读者。
    """
    files = generate_fixtures(tmp_path, size=256)
    content = files["data.txt"].read_bytes()
    s3_empty_client.create_bucket(Bucket="benchmark")
    s3_empty_client.put_object(Bucket="benchmark", Key="other", Body=content)
    args = argparse.Namespace(
        directory=tmp_path,
        s3_prefix=None,
        workers=0,
        strategy="auto",
        max_buffer_size=64,
        block_size=16,
        seed=42,
        chunk_size=64,
        share_cache=share_cache,
        trace=False,
        rtt_ms=0,
    )
    expected = run_workload("txt", lambda key: files[key].open("rb"))
    with smart_open(
        "s3://benchmark/other",
        "rb",
        block_size=args.block_size,
        share_cache_key="other" if share_cache else None,
    ) as reader:
        for _ in range(2):
            result = run_trial(args, "txt", expected)
            assert result["download_bytes"] == len(content)
        assert reader.read() == content


def test_default_geometry_preserves_audio_queries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Verify the CLI reader defaults and keep audio probes independent of them.

    :param tmp_path: Directory for the deterministic audio fixture.
    :param monkeypatch: Set the arguments passed to the benchmark entry point.
    :param capsys: Capture the runner's JSON Lines output.
    """
    generate_fixtures(tmp_path, size=2 * 1024**2)
    args = ["benchmark", "run", str(tmp_path), "--workload", "pcm"]
    digests = []
    for overrides in ([], ["--block-size", "131072"]):
        monkeypatch.setattr(sys, "argv", args + overrides)
        main()
        config, trial, _ = map(json.loads, capsys.readouterr().out.splitlines())
        assert config["block_size"] == (131072 if overrides else READER_BLOCK_SIZE)
        assert config["max_buffer_size"] == READER_MAX_BUFFER_SIZE
        assert config["strategy"] == "auto"
        assert config["workers"] == 0
        assert trial["read_bytes"] == 24 * 64
        digests.append(trial["sha256"])
    assert digests[0] == digests[1]


def test_report_language() -> None:
    """Check the English report, including chart labels embedded in JSON and JS."""
    report = Path(__file__).resolve().parents[1] / "docs" / "s3-prefetch-benchmark.html"
    html = report.read_text(encoding="utf-8")
    assert '<html lang="en">' in html
    assert not re.search(r"[\u4e00-\u9fff]", html)


def test_report_has_four_measured_series() -> None:
    """Check the offline chart data for both versions on both network profiles."""
    report = Path(__file__).resolve().parents[1] / "docs" / "s3-prefetch-benchmark.html"
    html = report.read_text(encoding="utf-8")
    payload = html.split('<script type="application/json" id="measurements">', 1)[1]
    rows = json.loads(payload.split("</script>", 1)[0])
    assert {row["workload"] for row in rows} == set(WORKLOADS)
    for row in rows:
        metrics = ["first", "total", "get", "bytes"]
        if row["workload"].startswith("mp4-"):
            metrics.append("seek")
        for key in metrics:
            assert len(row[key]) == 4
            assert all(value >= 0 for value in row[key])
        assert all(first <= total for first, total in zip(row["first"], row["total"]))
