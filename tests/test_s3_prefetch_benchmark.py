"""校验预取基准的三项统计、版本轮换和离线报告。"""

import hashlib
import json
import re
import sys
from datetime import date
from pathlib import Path
from unittest.mock import Mock

import pytest
from botocore.client import BaseClient

from megfile import smart_open
from scripts.benchmark.s3_prefetch_reader_test import s3_prefetch
from scripts.benchmark.s3_prefetch_reader_test.prefetch_workloads import (
    WORKLOADS,
    generate_fixtures,
    run_workload,
)
from scripts.benchmark.s3_prefetch_reader_test.prepare_prefetch_media import (
    _write_pdf,
)
from scripts.benchmark.s3_prefetch_reader_test.report import (
    REPORT,
    VERSIONS,
    render_report,
    summarize,
)
from scripts.benchmark.s3_prefetch_reader_test.s3_prefetch import (
    METRICS,
    LocalRanges,
    MeteredClient,
    main,
    run_trial,
)
from tests.test_s3 import s3_empty_client  # noqa: F401


def test_prepare_failure_preserves_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """缺少媒体依赖时，之前生成的临时样本不影响重试。

    :param tmp_path: 预先存放其他文件的目录。
    :param monkeypatch: 用小型样本模拟最后一步生成失败。
    """
    other = tmp_path / "notes.txt"
    other.write_bytes(b"keep")
    monkeypatch.setattr(sys, "argv", ["benchmark", "prepare", str(tmp_path)])
    monkeypatch.setattr(
        s3_prefetch,
        "generate_fixtures",
        lambda directory, seed: generate_fixtures(directory, size=512, seed=seed),
    )
    monkeypatch.setattr(s3_prefetch, "generate_zip_images", Mock())
    monkeypatch.setattr(s3_prefetch, "generate_parquet", Mock())
    monkeypatch.setattr(
        s3_prefetch, "generate_media", Mock(side_effect=FileNotFoundError("ffmpeg"))
    )
    with pytest.raises(FileNotFoundError, match="ffmpeg"):
        main()
    assert list(tmp_path.iterdir()) == [other]
    assert other.read_bytes() == b"keep"


def test_request_and_byte_counts(tmp_path: Path) -> None:
    """合并 HEAD 和 GET，按实际消费的字节计算重复及部分下载。

    :param tmp_path: 模拟 S3 的本地目录。
    """
    (tmp_path / "data.txt").write_bytes(b"abcdefgh")
    client = MeteredClient(LocalRanges(tmp_path))
    obj = {"Bucket": "test", "Key": "data.txt"}
    client.head_object(**obj)
    body = client.get_object(**obj, Range="bytes=2-5")["Body"]
    assert body.read(2) == b"cd"
    body.close()
    assert client.get_object(**obj, Range="bytes=2-5")["Body"].read() == b"cdef"
    assert client.requests == 3
    assert client.download_bytes == 6


@pytest.mark.parametrize("lazy", [False, True])
def test_prefetch_trial(
    tmp_path: Path,
    s3_empty_client: BaseClient,
    monkeypatch: pytest.MonkeyPatch,
    lazy: bool,
) -> None:
    """校验真实读取器的三项指标、摘要和客户端复用。

    :param tmp_path: 存放确定性样本的临时目录。
    :param s3_empty_client: 本地模拟 S3 客户端。
    :param monkeypatch: 切换打开时是否使用 HEAD。
    :param lazy: 是否按需加载首块。
    """
    monkeypatch.setattr("megfile.lib.s3_prefetch_reader.READER_LAZY_PREFETCH", lazy)
    generate_fixtures(tmp_path, size=8192)
    content = (tmp_path / "data.txt").read_bytes()
    expected = hashlib.sha256(content[:4096]).hexdigest()
    s3_empty_client.create_bucket(Bucket="benchmark")
    s3_empty_client.put_object(Bucket="benchmark", Key="samples/data.txt", Body=content)
    prefix = "s3://benchmark/samples"
    trial = run_trial(prefix, "head", expected)
    assert set(trial) == {"workload", "sha256", *METRICS}
    assert trial["workload"] == "head"
    assert trial["sha256"] == expected
    assert trial["elapsed_ms"] > 0
    assert trial["requests"] == 1 + int(lazy)
    assert trial["download_bytes"] == len(content)
    with pytest.raises(ValueError, match="differs"):
        run_trial(prefix, "head", "incorrect")
    with smart_open(f"{prefix}/data.txt", "rb", block_size=256) as reader:
        assert reader.read() == content


def test_pdf_page_jumps(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """跳页只下载首尾块和第 48、7 页所在的块，回读不重复下载。

    :param tmp_path: 正式大小的 PDF 样本目录。
    :param monkeypatch: 以本地 Range 请求替代 S3 网络访问。
    """
    pytest.importorskip("pypdf")
    _write_pdf(tmp_path / "document.pdf")
    expected = run_workload("pdf", lambda key: (tmp_path / key).open("rb"))
    client = Mock(wraps=LocalRanges(tmp_path))
    monkeypatch.setattr("megfile.lib.s3_prefetch_reader.READER_LAZY_PREFETCH", False)
    monkeypatch.setattr(
        s3_prefetch, "get_s3_client_with_cache", Mock(return_value=client)
    )
    trial = run_trial("s3://benchmark", "pdf", expected)
    assert trial["requests"] == 4
    assert trial["download_bytes"] == 32 * 1024**2
    block_size = 8 * 1024**2
    assert {call.kwargs["Range"] for call in client.get_object.call_args_list} == {
        f"bytes={i * block_size}-{(i + 1) * block_size - 1}" for i in (0, 15, 11, 1)
    }


def test_reject_stale_pdf(
    tmp_path: Path,
    s3_empty_client: BaseClient,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """即使提取到的文字相同，也不能复用尺寸不符的本地或远程样本。

    :param tmp_path: 本地样本目录。
    :param s3_empty_client: 模拟的 S3 客户端。
    :param monkeypatch: 指定 PDF 跳读任务。
    :param capsys: 核对命令行报错原因。
    """
    monkeypatch.setattr(s3_prefetch, "READER_LAZY_PREFETCH", False)
    (tmp_path / "document.pdf").touch()
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "benchmark",
            "run",
            str(tmp_path),
            "--s3-prefix",
            "s3://benchmark",
            "--workload",
            "pdf",
        ],
    )
    with pytest.raises(SystemExit, match="2"):
        main()
    assert "128 MiB" in capsys.readouterr().err
    s3_empty_client.create_bucket(Bucket="benchmark")
    s3_empty_client.put_object(Bucket="benchmark", Key="document.pdf", Body=b"old")
    with pytest.raises(ValueError, match="128 MiB"):
        run_trial("s3://benchmark", "pdf", "unused")


def test_case_order_and_process_selection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """校验两个版本的轮换顺序，以及每项本地基准的一致性。

    :param tmp_path: 样本和对照版本目录。
    :param monkeypatch: 用本地断言替代独立子进程。
    :param capsys: 读取脚本输出的原始记录。
    """
    baseline = tmp_path / "base"
    (baseline / "megfile").mkdir(parents=True)
    (baseline / "megfile/__init__.py").touch()
    generate_fixtures(tmp_path, size=8192)
    sample = (tmp_path / "data.txt").read_bytes()
    monkeypatch.setattr(s3_prefetch, "READER_LAZY_PREFETCH", False)
    paths = []

    def trial(root: Path, prefix: str, name: str, expected: str) -> dict:
        """核对传递给独立进程的参数。

        :param root: 指定的读取器源码目录。
        :param prefix: 对象前缀。
        :param name: 测试项名称。
        :param expected: 本地摘要。
        :returns: 用于核对轮换顺序的记录。
        """
        paths.append(root)
        assert prefix == "s3://benchmark"
        assert (
            expected
            == hashlib.sha256(sample[:4096] if name == "head" else sample).hexdigest()
        )
        return {"workload": name}

    monkeypatch.setattr(s3_prefetch, "_isolated_trial", trial)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "benchmark",
            "run",
            str(tmp_path),
            "--s3-prefix",
            "s3://benchmark",
            "--baseline",
            str(baseline),
            "--workload",
            "head",
            "txt",
            "--repeat",
            "3",
        ],
    )
    main()
    records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    roots = {"5.1": baseline, "6.0": Path(__file__).resolve().parents[1]}
    assert paths == [roots[r["label"]] for r in records]
    assert len(records) == 12
    for i in range(3):
        for j, name in enumerate(("head", "txt")):
            start = (i * 2 + j) * len(VERSIONS)
            group = records[start : start + len(VERSIONS)]
            assert all(r["workload"] == name and r["iteration"] == i + 1 for r in group)
            first = (i + j) % len(VERSIONS)
            assert (
                tuple(r["label"] for r in group) == VERSIONS[first:] + VERSIONS[:first]
            )


def _trials() -> list[dict]:
    """生成各指标中位数落在不同轮次的完整测试数据。

    :returns: 两个版本各三轮的原始记录。
    """
    return [
        dict(
            type="trial",
            label=version,
            workload=name,
            iteration=i + 1,
            sha256="a" * 64,
            elapsed_ms=[1, 3, 2][i] * scale,
            requests=[2, 1, 3][i] * scale,
            download_bytes=[10, 20, 30][i] * scale,
        )
        for name in WORKLOADS
        for scale, version in enumerate(VERSIONS, 1)
        for i in range(3)
    ]


def test_summary_rejects_invalid_trials() -> None:
    """确保不完整、重复、摘要不一致的记录不会进入正式报告。"""
    trials = _trials()
    with pytest.raises(ValueError, match="missing"):
        summarize(trials[:-1])
    with pytest.raises(ValueError, match="duplicate"):
        summarize([*trials, trials[0]])
    trials[-1]["sha256"] = "b" * 64
    with pytest.raises(ValueError, match="digest mismatch"):
        summarize(trials)


def _measurements(path: Path) -> dict:
    """从离线 HTML 中提取嵌入的数据。

    :param path: 报告位置。
    :returns: 测量日期、版本及表格内容。
    """
    html = path.read_text(encoding="utf-8")
    payload = html.split('<script type="application/json" id="measurements">', 1)[1]
    return json.loads(payload.split("</script>", 1)[0])


def test_render_report(tmp_path: Path) -> None:
    """验证中位数并确保每个指标独立计算。

    :param tmp_path: 测试数据和生成报告的临时目录。
    """
    raw = tmp_path / "trials.jsonl"
    raw.write_text("\n".join(map(json.dumps, reversed(_trials()))), encoding="utf-8")
    output = tmp_path / "report.html"
    render_report(raw, output, date(2026, 12, 15))
    report = _measurements(output)
    assert report["date"] == "2026-12-15"
    for row in report["rows"]:
        assert row["elapsed_ms"] == [2, 4]
        assert row["requests"] == [2, 4]
        assert row["download_bytes"] == [20, 40]


def test_benchmark_guide_embeds_report() -> None:
    """确保指南直接嵌入报告，不再显示基准设计和独立报告的跳转链接。"""
    guide = REPORT.with_name("prefetch-reader-guide.rst").read_text(encoding="utf-8")
    assert "`Benchmark design`_" not in guide
    assert f"<./{REPORT.name}>" not in guide
    assert re.findall(r'<iframe\b[^>]*\bsrc="([^"]+)"', guide) == [
        f"./{REPORT.name}#embed"
    ]
    assert not re.search(r"<a\b|\bhref\s*=", REPORT.read_text(encoding="utf-8"), re.I)


def test_published_report() -> None:
    """确保报告以首列 5.1 为基准，对比两个版本的 15 项测试、3 个指标。"""
    html = REPORT.read_text(encoding="utf-8")
    assert '<html lang="en">' in html
    assert not re.search(r"[\u4e00-\u9fff]", html)
    assert "20 ms" in html and "10 Gbit/s" in html
    assert "unrestricted" not in html.lower()
    assert VERSIONS == ("5.1", "6.0")
    assert 'PDF: "128 MiB"' in html
    assert "6.0-" not in html
    assert "Change vs. 5.1 (100%)" in html
    assert re.findall(r'<span class="number-key">([^<]+)</span>', html) == list(
        VERSIONS
    )
    assert re.findall(r'data-key="([a-z_]+)"', html) == [
        "elapsed_ms",
        "requests",
        "download_bytes",
    ]
    rows = _measurements(REPORT)["rows"]
    assert len(rows) == 15
    assert [row["workload"] for row in rows] == list(WORKLOADS)
    for row in rows:
        assert set(row) == {"workload", *METRICS}
        for key in METRICS:
            assert len(row[key]) == len(VERSIONS)
            assert all(value > 0 for value in row[key])
