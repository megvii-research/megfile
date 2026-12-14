"""预取测速输入与工作负载的独立内容校验。"""

import hashlib
import json
import struct
from io import BytesIO
from pathlib import Path

import pytest

from scripts.benchmark.s3_prefetch_reader_test.prefetch_workloads import (
    WORKLOADS,
    generate_fixtures,
    generate_hdf5,
    generate_parquet,
    generate_zip_images,
    run_workload,
)


def test_deterministic_fixtures(tmp_path: Path) -> None:
    """验证相同种子可重建所有样本及 JSONL 行边界。"""
    first = generate_fixtures(tmp_path / "first", 4101, seed=7, block_size=128)
    second = generate_fixtures(tmp_path / "second", 4101, seed=7, block_size=128)
    assert {k: v.read_bytes() for k, v in first.items()} == {
        k: v.read_bytes() for k, v in second.items()
    }
    data = first["records.jsonl"].read_bytes()
    lines = data.splitlines(keepends=True)
    assert len(lines[0]) == 128 and lines[0].endswith(b"\n")
    assert len(lines[1]) > 2 * 128
    assert data[255:258] == "测".encode() and not data.endswith(b"\n")
    for expected_id, line in enumerate(lines):
        assert json.loads(line)["id"] == expected_id
    with pytest.raises(FileExistsError):
        generate_fixtures(tmp_path / "first", 4101, seed=8)


def test_workloads_match_fixture_data(tmp_path: Path) -> None:
    """用独立构造的字节基线验证读取、阶段与格式对照。"""
    files = generate_fixtures(tmp_path, 16391, block_size=128)

    def open_file(name: str) -> BytesIO:
        return BytesIO(files[name].read_bytes())

    def digest(payload: bytes) -> str:
        return hashlib.sha256(payload).hexdigest()

    txt = files["data.txt"].read_bytes()
    data = files["data.bin"].read_bytes()
    expected = {
        "open": digest(b""),
        "zero": digest(b""),
        "head": digest(txt[:4096]),
        "head-byte": digest(txt[:1]),
        "tail": digest(data[-4096:]),
        "txt": digest(txt),
        "jsonl": digest(files["records.jsonl"].read_bytes()),
        "multi-reader": digest(data[:1] + data[:2] + data[1:2]),
        "sequential-small": digest(data[: 16 * 128]),
    }
    results = {}
    for name, required in WORKLOADS.items():
        if not files.keys() >= set(required):
            continue
        phases = []
        results[name] = run_workload(
            name, open_file, chunk_size=39, block_size=128, mark=phases.append
        )
        assert phases[0] == "open" and phases[-1] == "closed"
        assert phases.count("first_result") == 1
        if name.startswith("wav"):
            assert phases.index("index_ready") < phases.index("first_result")
        if name in {"random-sequential", "sequential-small"}:
            assert "sequential_start" in phases
    assert all(results[name] == value for name, value in expected.items())
    assert results["pcm"] == results["wav"] != digest(b"")
    assert results["pcm-hot"] == results["wav-hot"] != results["pcm"]


def test_small_fixtures_and_arguments(tmp_path: Path) -> None:
    """验证小文件、参数错误及可选格式的选择边界。"""
    files = generate_fixtures(tmp_path / "small", 256, block_size=65536)
    for name, required in WORKLOADS.items():
        if not files.keys() >= set(required):
            continue
        assert len(run_workload(name, lambda key: files[key].open("rb"))) == 64
    with pytest.raises(ValueError, match="size"):
        generate_fixtures(tmp_path, 32)
    with pytest.raises(ValueError, match="unknown"):
        run_workload("unknown", lambda name: BytesIO())
    with pytest.raises(ValueError, match="positive"):
        run_workload("open", lambda name: BytesIO(), chunk_size=0)


def test_optional_pdf_text_workload(tmp_path: Path) -> None:
    """用真实解析器核对生成 PDF 的页序和文本。"""
    pytest.importorskip("pypdf")
    from scripts.benchmark.s3_prefetch_reader_test.prepare_prefetch_media import (
        _write_pdf,
    )

    pdf = tmp_path / "document.pdf"
    _write_pdf(pdf, 1024)
    records = [
        struct.pack("<I", i) + f"PREFETCH-PAGE-{i + 1:03d}".encode()
        for i in (0, 47, 6, 47)
    ]
    assert run_workload("pdf", lambda name: (tmp_path / name).open("rb")) == (
        hashlib.sha256(b"".join(records)).hexdigest()
    )


def test_optional_mp4_seek_matches_sequential_decode(tmp_path: Path) -> None:
    """用顺序解码的 PTS 和像素校验两种布局上的真实跳转结果。"""
    import shutil

    av = pytest.importorskip("av")
    if shutil.which("ffmpeg") is None:
        pytest.skip("requires ffmpeg with libx264")
    from scripts.benchmark.s3_prefetch_reader_test.prefetch_workloads import _pixels
    from scripts.benchmark.s3_prefetch_reader_test.prepare_prefetch_media import (
        generate_media,
        mp4_box_offsets,
    )

    files = generate_media(tmp_path)
    tail = files["video-tail.mp4"]
    head = files["video-faststart.mp4"]
    tail_boxes = mp4_box_offsets(tail)
    head_boxes = mp4_box_offsets(head)
    assert tail_boxes["mdat"] < tail_boxes["moov"]
    assert head_boxes["moov"] < head_boxes["mdat"]
    with av.open(str(tail)) as container:
        stream = container.streams.video[0]
        targets = [
            (stream.start_time or 0) + stream.duration * n // 10 for n in (8, 1, 6)
        ]
        frames = [(f.pts, _pixels(f)) for f in container.decode(stream)]
    expected = [frames[0][1]]
    for target in targets:
        selected = [pixels for pts, pixels in frames if pts >= target][:8]
        assert len(selected) == 8
        expected.extend(selected)
    digest = hashlib.sha256(b"".join(expected)).hexdigest()
    for name in ("mp4-tail", "mp4-faststart"):
        assert run_workload(name, lambda key: files[key].open("rb")) == digest


def test_fixture_publish_conflict_and_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """发布中遇到并发写入，只回滚本轮创建且仍指向原样本的文件。"""
    import os

    link = os.link
    replacement = tmp_path / "data.bin"
    collision = tmp_path / "records.jsonl"

    def link_with_conflict(source: Path, target: Path) -> None:
        if target == collision:
            replacement.unlink()
            replacement.write_bytes(b"replaced by another writer")
            collision.write_bytes(b"created by another writer")
        link(source, target)

    with monkeypatch.context() as patch:
        patch.setattr(os, "link", link_with_conflict)
        with pytest.raises(FileExistsError):
            generate_fixtures(tmp_path, size=256)

    assert set(tmp_path.iterdir()) == {replacement, collision}
    assert replacement.read_bytes() == b"replaced by another writer"
    assert collision.read_bytes() == b"created by another writer"
    replacement.unlink()
    collision.unlink()
    files = generate_fixtures(tmp_path, size=256)
    assert set(tmp_path.iterdir()) == set(files.values())


def test_zip_reads_one_named_image(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """核对目标成员像素与阶段顺序，限制每次查询只打开一个成员。"""
    from zipfile import ZipFile

    monkeypatch.setattr(
        "scripts.benchmark.s3_prefetch_reader_test.prefetch_workloads.ZIP_IMAGE_COUNT",
        10,
    )
    generate_zip_images(tmp_path)
    opened = []
    original_open = ZipFile.open

    def observe_open(
        self: ZipFile, name: str, mode: str = "r", pwd: bytes | None = None
    ) -> object:
        opened.append(name)
        return original_open(self, name, mode, pwd)

    monkeypatch.setattr(ZipFile, "open", observe_open)
    phases = []
    digest = run_workload(
        "zip-one-image", lambda key: (tmp_path / key).open("rb"), mark=phases.append
    )
    assert opened == ["images/000005.ppm"]
    assert phases == ["open", "index_ready", "first_result", "closed"]
    assert (
        digest
        == hashlib.sha256(b"P6\n16 16\n255\n" + bytes([0, 0, 5]) * 256).hexdigest()
    )


def test_hdf5_window_values_and_phases(tmp_path: Path) -> None:
    """用绝对坐标独立校验切片内容，以及同一句柄上的第二次读取。"""
    h5py = pytest.importorskip("h5py")
    generate_hdf5(tmp_path)
    with h5py.File(tmp_path / "array.h5", "r") as archive:
        array = archive["pixels"]
        assert array.shape == (4096, 4096)
        assert array.chunks == (256, 256) and array.compression == "gzip"
    for name, start, repeats in (
        ("hdf5-aligned", 0, 1),
        ("hdf5-cross", 128, 1),
        ("hdf5-repeat", 128, 2),
    ):
        phases = []
        digest = run_workload(
            name, lambda key: (tmp_path / key).open("rb"), mark=phases.append
        )
        values = b"".join(
            struct.pack("<I", row * 4096 + col)
            for row in range(start, start + 256)
            for col in range(start, start + 256)
        )
        assert digest == hashlib.sha256(values * repeats).hexdigest()
        expected = ["open", "dataset_ready", "first_result"]
        if repeats == 2:
            expected.extend(["repeat_start", "repeat_done"])
        assert phases == [*expected, "closed"]


def test_parquet_queries(tmp_path: Path) -> None:
    """Check projection and row-group selection against the full local table."""
    pq = pytest.importorskip("pyarrow.parquet")
    generate_parquet(tmp_path)
    table = pq.read_table(tmp_path / "wide.parquet").combine_chunks()
    rows = 8192
    assert table.num_rows == rows * 8
    for name in ("parquet-all", "parquet-columns", "parquet-groups"):
        columns = table.column_names if name == "parquet-all" else ["row_id", "value"]
        groups = (0, 7) if name == "parquet-groups" else range(8)
        expected = hashlib.sha256()
        for group in groups:
            for column in columns:
                values = table[column].slice(rows * group, rows)
                expected.update(values.to_numpy().tobytes())
        phases = []
        actual = run_workload(
            name, lambda key: (tmp_path / key).open("rb"), mark=phases.append
        )
        assert actual == expected.hexdigest()
        assert phases.index("footer_ready") < phases.index("first_result")
