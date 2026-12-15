"""核对预取基准的固定访问顺序及实际读取内容。"""

import hashlib
import os
import shutil
import struct
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import pytest

from scripts.benchmark.s3_prefetch_reader_test import prefetch_workloads as workloads
from scripts.benchmark.s3_prefetch_reader_test.prefetch_workloads import (
    PARQUET_RANDOM_GROUPS,
    TXT_RANDOM_PAGES,
    ZIP_IMAGE_COUNT,
    ZIP_RANDOM_IMAGE_IDS,
    generate_fixtures,
    generate_parquet,
    generate_zip_images,
    run_workload,
    stage_fixtures,
)
from scripts.benchmark.s3_prefetch_reader_test.prepare_prefetch_media import (
    _write_pdf,
    generate_media,
    mp4_box_offsets,
)


def test_txt_scan_and_preview(tmp_path: Path) -> None:
    """核对预览、跨块扫描、短尾块和输入校验。

    :param tmp_path: 用于生成小型 TXT 样本。
    """
    generate_fixtures(tmp_path, size=16391, seed=7)
    path = tmp_path / "data.txt"
    data = path.read_bytes()
    assert len(data) == 16391
    for name, expected in (("head", data[:4096]), ("txt", data)):
        result = run_workload(
            name, lambda key: (tmp_path / key).open("rb"), chunk_size=39
        )
        assert result == hashlib.sha256(expected).hexdigest()
    with pytest.raises(ValueError, match="512 MiB"):
        run_workload("txt-random", lambda key: path.open("rb"))
    with pytest.raises(ValueError, match="size"):
        generate_fixtures(tmp_path, size=0)
    with pytest.raises(FileExistsError):
        generate_fixtures(tmp_path, size=256)
    with pytest.raises(ValueError, match="unknown"):
        run_workload("unknown", lambda key: BytesIO())
    with pytest.raises(ValueError, match="positive"):
        run_workload("txt", lambda key: BytesIO(), chunk_size=0)


def test_txt_random_order(tmp_path: Path) -> None:
    """用稀疏文件校验每次只读取一个块内的 4 KiB。

    :param tmp_path: 存放带页号的稀疏文件。
    """
    assert len(TXT_RANDOM_PAGES) == len({p // 2048 for p in TXT_RANDOM_PAGES}) == 32
    assert all(0 <= p < 512 * 256 for p in TXT_RANDOM_PAGES)
    expected = hashlib.sha256()
    with (tmp_path / "data.txt").open("wb") as stream:
        for page in TXT_RANDOM_PAGES:
            stream.seek(page * 4096)
            block = struct.pack("<I", page) * 1024
            stream.write(block)
            expected.update(block)
    result = run_workload("txt-random", lambda key: (tmp_path / key).open("rb"))
    assert result == expected.hexdigest()


def test_fixture_publish_conflict_and_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """发布遇到冲突时保留并发写入的内容。

    :param tmp_path: 用于模拟发布冲突的临时目录。
    :param monkeypatch: 在第二个文件发布时注入并发写入。
    """
    link = os.link
    replacement = tmp_path / "data.txt"
    collision = tmp_path / "document.pdf"
    names = (replacement.name, collision.name)

    def link_with_conflict(source: Path, target: Path) -> None:
        """在目标路径上创建其他写入者的文件。

        :param source: 暂存路径。
        :param target: 要发布的路径。
        """
        if target == collision:
            replacement.unlink()
            replacement.write_bytes(b"replaced")
            collision.write_bytes(b"created")
        link(source, target)

    with monkeypatch.context() as patch:
        patch.setattr(os, "link", link_with_conflict)
        with pytest.raises(FileExistsError), stage_fixtures(tmp_path, names) as paths:
            for path in paths.values():
                path.write_bytes(b"first")
    assert replacement.read_bytes() == b"replaced"
    assert collision.read_bytes() == b"created"
    replacement.unlink()
    collision.unlink()
    with stage_fixtures(tmp_path, names) as paths:
        for path in paths.values():
            path.write_bytes(b"retry")
    assert {p.name for p in tmp_path.iterdir()} == set(names)


def test_zip_sequential(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """校验扫描按归档顺序读取所有图片。

    :param tmp_path: 临时 ZIP 样本目录。
    :param monkeypatch: 缩小图片数量。
    """
    monkeypatch.setattr(workloads, "ZIP_IMAGE_COUNT", 10)
    generate_zip_images(tmp_path)
    expected = b"".join(
        b"P6\n38 46\n255\n" + i.to_bytes(3, "big") * (38 * 46) for i in range(10)
    )
    digest = run_workload("zip-sequential", lambda key: (tmp_path / key).open("rb"))
    assert digest == hashlib.sha256(expected).hexdigest()


def test_zip_random_replays_fixed_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """校验固定的 32 张图片及对第一张图片的回读。

    :param tmp_path: 仅含目标图片的 ZIP 样本目录。
    :param monkeypatch: 将归档成员数检查限制到测试样本。
    """
    ids = ZIP_RANDOM_IMAGE_IDS
    assert len(ids) == len(set(ids)) == 32
    assert all(0 <= i < ZIP_IMAGE_COUNT for i in ids)
    assert ids != tuple(sorted(ids))
    monkeypatch.setattr(workloads, "ZIP_IMAGE_COUNT", len(ids))
    with ZipFile(tmp_path / "small-images.zip", "w") as archive:
        for i in sorted(ids):
            archive.writestr(f"images/{i:06d}.ppm", i.to_bytes(3, "big"))
    expected = b"".join(i.to_bytes(3, "big") for i in (*ids, ids[0]))
    digest = run_workload("zip-random", lambda key: (tmp_path / key).open("rb"))
    assert digest == hashlib.sha256(expected).hexdigest()


def test_pdf_layout(tmp_path: Path) -> None:
    """正式 PDF 恰好占用 16 个块，所有页面字典都在首块的内容流之前。

    :param tmp_path: 临时 PDF 样本目录。
    """
    path = tmp_path / "document.pdf"
    _write_pdf(path)
    assert path.stat().st_size == 128 * 1024**2
    with path.open("rb") as stream:
        header, marker, _ = stream.read(8 * 1024**2).partition(b"\nstream\n")
    assert marker
    assert header.count(b"/Type /Page ") == 64


def test_pdf_pages(tmp_path: Path) -> None:
    """用真实解析器核对顺序和跳读的页码及文本。

    :param tmp_path: 小型 PDF 样本目录。
    """
    pytest.importorskip("pypdf")
    _write_pdf(tmp_path / "document.pdf", small=True)
    for name, pages in (("pdf", (0, 47, 6, 47)), ("pdf-sequential", range(64))):
        expected = b"".join(
            struct.pack("<I", i) + f"PREFETCH-PAGE-{i + 1:03d}".encode() for i in pages
        )
        actual = run_workload(name, lambda key: (tmp_path / key).open("rb"))
        assert actual == hashlib.sha256(expected).hexdigest()


def test_mp4_seek_matches_sequential_decode(tmp_path: Path) -> None:
    """用顺序解码的 PTS 和像素校验两种布局及跳帧顺序。

    :param tmp_path: 测试用短视频目录。
    """
    av = pytest.importorskip("av")
    if shutil.which("ffmpeg") is None:
        pytest.skip("requires ffmpeg with libx264")
    files = generate_media(tmp_path, small=True)
    tail = files["video-tail.mp4"]
    tail_boxes = mp4_box_offsets(tail)
    head_boxes = mp4_box_offsets(files["video-faststart.mp4"])
    assert tail_boxes["mdat"] < tail_boxes["moov"]
    assert head_boxes["moov"] < head_boxes["mdat"]
    with av.open(str(tail)) as container:
        stream = container.streams.video[0]
        targets = [
            (stream.start_time or 0) + stream.duration * n // 10 for n in (8, 1, 6)
        ]
        frames = [(f.pts, workloads._pixels(f)) for f in container.decode(stream)]
    expected = [frames[0][1]]
    for target in targets:
        selected = [pixels for pts, pixels in frames if pts >= target][:8]
        assert len(selected) == 8
        expected.extend(selected)
    digest = hashlib.sha256(b"".join(expected)).hexdigest()
    full = hashlib.sha256(b"".join(p for _, p in frames)).hexdigest()
    for name in ("mp4-tail", "mp4-faststart"):
        assert run_workload(name, lambda key: files[key].open("rb")) == digest
        assert (
            run_workload(name + "-sequential", lambda key: files[key].open("rb"))
            == full
        )


def test_parquet_queries(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证实际访问的行组顺序、列裁剪及页脚过滤。

    :param tmp_path: 小型 Parquet 样本目录。
    :param monkeypatch: 记录 PyArrow 读取的行组编号。
    """
    pq = pytest.importorskip("pyarrow.parquet")
    assert sorted(PARQUET_RANDOM_GROUPS) == list(range(32))
    assert PARQUET_RANDOM_GROUPS != tuple(range(32))
    rows = 16
    generate_parquet(tmp_path, rows_per_group=rows)
    table = pq.read_table(tmp_path / "wide.parquet").combine_chunks()
    assert table.num_rows == rows * 32 and table.num_columns == 16
    read_group = pq.ParquetFile.read_row_group
    seen = []

    def record_group(self: object, i: int, **options: object) -> object:
        """记录调用参数并读取真实数据。

        :param self: PyArrow 文件对象。
        :param i: 行组编号。
        :param options: 列选择和并发选项。
        :returns: 指定的行组。
        """
        seen.append(i)
        return read_group(self, i, **options)

    monkeypatch.setattr(pq.ParquetFile, "read_row_group", record_group)
    projected = ["row_id", "value"]
    for name, groups, columns in (
        ("parquet-all", range(32), table.column_names),
        ("parquet-random", PARQUET_RANDOM_GROUPS, table.column_names),
        ("parquet-columns", range(32), projected),
        ("parquet-groups", [0, 31], projected),
    ):
        expected = hashlib.sha256()
        for group in groups:
            for column in columns:
                values = table[column].slice(rows * group, rows)
                expected.update(values.to_numpy().tobytes())
        seen.clear()
        actual = run_workload(name, lambda key: (tmp_path / key).open("rb"))
        assert seen == list(groups)
        assert actual == expected.hexdigest()

    # 缺少统计信息时必须报错，防止退化为直接选择首尾行组。
    pq.write_table(
        table, tmp_path / "wide.parquet", row_group_size=rows, write_statistics=False
    )
    seen.clear()
    with pytest.raises(ValueError, match="min/max"):
        run_workload("parquet-groups", lambda key: (tmp_path / key).open("rb"))
    assert not seen
