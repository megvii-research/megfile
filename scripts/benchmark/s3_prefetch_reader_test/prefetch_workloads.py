"""Deterministic fixtures and file-access workloads for the prefetch benchmark."""

import hashlib
import json
import os
import random
import struct
import wave
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, BinaryIO
from zipfile import ZIP_STORED, ZipFile, ZipInfo

if TYPE_CHECKING:
    from av import VideoFrame

OpenFile = Callable[[str], AbstractContextManager[BinaryIO]]
Mark = Callable[[str], None]

ZIP_IMAGE_COUNT = 100_000

WORKLOADS = {
    "parquet-all": ("wide.parquet",),
    "parquet-columns": ("wide.parquet",),
    "parquet-groups": ("wide.parquet",),
    "hdf5-aligned": ("array.h5",),
    "hdf5-cross": ("array.h5",),
    "hdf5-repeat": ("array.h5",),
    "zip-one-image": ("small-images.zip",),
    "open": ("data.bin",),
    "zero": ("data.bin",),
    "head": ("data.txt",),
    "head-byte": ("data.txt",),
    "tail": ("data.bin",),
    "txt": ("data.txt",),
    "jsonl": ("records.jsonl",),
    "pcm": ("audio.pcm",),
    "wav": ("audio.wav",),
    "pcm-hot": ("audio.pcm",),
    "wav-hot": ("audio.wav",),
    "random-sequential": ("data.bin",),
    "multi-reader": ("data.bin",),
    "sequential-small": ("data.bin",),
    "pdf": ("document.pdf",),
    "mp4-tail": ("video-tail.mp4",),
    "mp4-faststart": ("video-faststart.mp4",),
}


@contextmanager
def stage_fixtures(
    directory: Path, names: tuple[str, ...]
) -> Iterator[dict[str, Path]]:
    """Stage fixtures on the destination filesystem and publish after generation.

    :param directory: Output directory.
    :param names: Names to publish. Preserve existing files if a collision occurs.
    :yields: Private paths for the generator to write.
    """
    directory.mkdir(parents=True, exist_ok=True)
    for name in names:
        if os.path.lexists(directory / name):
            raise FileExistsError(directory / name)
    with TemporaryDirectory(dir=directory) as tmp:
        staged = {name: Path(tmp) / name for name in names}
        yield staged
        published = []
        try:
            for name, source in staged.items():
                os.link(source, directory / name)
                published.append(name)
        except BaseException:
            for name in published:
                dest = directory / name
                with suppress(FileNotFoundError):
                    if os.path.samestat(staged[name].lstat(), dest.lstat()):
                        dest.unlink()
            raise


def generate_parquet(directory: Path, seed: int = 42) -> None:
    """Write eight row groups with two target columns separated by payload columns.

    :param directory: Output directory for wide.parquet.
    :param seed: Seed for reproducible column values.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    names = ["row_id", *(f"payload_{i}" for i in range(14)), "value"]
    schema = pa.schema([(name, pa.int64()) for name in names])
    rows = 8192
    rng = random.Random(seed)
    with stage_fixtures(directory, ("wide.parquet",)) as paths:
        with pq.ParquetWriter(
            paths["wide.parquet"], schema, compression="snappy", use_dictionary=False
        ) as writer:
            for start in range(0, 8 * rows, rows):
                columns = [pa.array(range(start, start + rows), type=pa.int64())]
                for _ in names[1:]:
                    values = pa.py_buffer(rng.randbytes(8 * rows))
                    columns.append(
                        pa.Array.from_buffers(pa.int64(), rows, [None, values])
                    )
                writer.write_table(pa.Table.from_arrays(columns, schema=schema))


def _parquet(name: str, stream: BinaryIO, mark: Mark) -> Iterator[bytes]:
    """Read selected row groups and hash their columns in schema order.

    :param name: Projection and row-group selection workload.
    :param stream: Seekable Parquet input.
    :param mark: Phase callback for the parsed footer.
    """
    import pyarrow.parquet as pq

    with pq.ParquetFile(stream, pre_buffer=False) as parquet:
        mark("footer_ready")
        groups = range(parquet.num_row_groups)
        selected = (0, groups[-1]) if name == "parquet-groups" else groups
        columns = None if name == "parquet-all" else ["row_id", "value"]
        for group in selected:
            table = parquet.read_row_group(group, columns=columns, use_threads=False)
            for batch in table.to_batches():
                for column in batch.columns:
                    yield column.to_numpy(zero_copy_only=True).tobytes()


def generate_hdf5(directory: Path) -> None:
    """Write a compressed 2-D array containing row-major linear indices.

    :param directory: Destination directory for array.h5.
    """
    import h5py
    import numpy as np

    side = 4096
    with stage_fixtures(directory, ("array.h5",)) as staged:
        with h5py.File(staged["array.h5"], "w") as archive:
            array = archive.create_dataset(
                "pixels",
                (side, side),
                dtype="<u4",
                chunks=(256, 256),
                compression="gzip",
                compression_opts=1,
            )
            for row in range(0, side, 256):
                values = np.arange(row * side, (row + 256) * side, dtype="<u4")
                array[row : row + 256, :] = values.reshape(256, side)


def _hdf5(name: str, stream: BinaryIO, mark: Mark) -> Iterator[bytes]:
    """Read aligned, offset or repeated slices from one open dataset."""
    import h5py

    with h5py.File(
        stream, "r", rdcc_nbytes=2 * 1024**2, rdcc_nslots=521, rdcc_w0=0.75
    ) as archive:
        array = archive["pixels"]
        window = slice(0, 256) if name == "hdf5-aligned" else slice(128, 384)
        mark("dataset_ready")
        yield array[window, window].tobytes()
        if name == "hdf5-repeat":
            mark("repeat_start")
            yield array[window, window].tobytes()
            mark("repeat_done")


def generate_zip_images(directory: Path) -> None:
    """Generate a ZIP64 fixture with 100,000 small RGB images.

    :param directory: Destination directory for the new fixture.
    """
    names = WORKLOADS["zip-one-image"]
    with stage_fixtures(directory, names) as staged:
        with ZipFile(staged[names[0]], "w", compression=ZIP_STORED) as archive:
            for i in range(ZIP_IMAGE_COUNT):
                # Encode the member index as a unique three-byte PPM pixel color.
                image = b"P6\n16 16\n255\n" + i.to_bytes(3, "big") * 256
                archive.writestr(ZipInfo(f"images/{i:06d}.ppm"), image)


def _write_jsonl(path: Path, size: int, boundary: int, rng: random.Random) -> None:
    """Generate variable-length UTF-8 records for line-by-line reads."""
    with path.open("wb") as data:
        row_id = 0
        while True:
            prefix = f'{{"id":{row_id},"v":"'.encode()
            if row_id == 0:
                # Place the newline at the end of the first block.
                value = b"a" * (boundary - len(prefix) - 3)
            elif row_id == 1:
                # Split a three-byte character at the next boundary in a long record.
                value = (
                    b"b" * (boundary - len(prefix) - 1)
                    + "测".encode()
                    + b"c" * (boundary + 3)
                )
            else:
                value = ("行" + str(rng.getrandbits(64))).encode() * rng.randint(1, 32)
            row = prefix + value + b'"}'
            data.write(row)
            if data.tell() >= size:
                break
            data.write(b"\n")
            row_id += 1


def generate_fixtures(
    directory: Path,
    size: int = 8 * 1024**2,
    seed: int = 42,
    *,
    block_size: int = 4096,
) -> dict[str, Path]:
    """Generate reproducible fixtures.

    :param directory: Destination directory. Existing fixtures are preserved.
    :param size: Target bytes (at least 256). Keep the last JSONL record complete.
    :param seed: Seed for content and record generation.
    :param block_size: Alignment for boundary records, scaled down for tiny fixtures.
    :returns: Local paths keyed by fixture name.
    """
    if size < 256 or block_size < 1:
        raise ValueError("size must be >= 256 and block_size must be >= 1")
    directory = Path(directory)
    names = (
        "data.bin",
        "data.txt",
        "records.jsonl",
        "audio.pcm",
        "audio.wav",
    )
    with stage_fixtures(directory, names) as paths:
        rng = random.Random(seed)
        with (
            paths["data.bin"].open("wb") as binary,
            paths["audio.pcm"].open("wb") as pcm,
            wave.open(str(paths["audio.wav"]), "wb") as wav,
        ):
            wav.setparams((2, 2, 48000, 0, "NONE", "not compressed"))
            for offset in range(0, size, 65536):
                chunk = rng.randbytes(min(size - offset, 65536))
                binary.write(chunk)
                frames = chunk[: len(chunk) // 4 * 4]
                pcm.write(frames)
                wav.writeframesraw(frames)
        # Use an odd size to exercise a short final read with even block sizes.
        text_size = size if size % 2 else size - 1
        with paths["data.txt"].open("wb") as output:
            while output.tell() < text_size:
                # Keep regions identifiable without generating text one byte at a time.
                line = f"{output.tell():016x} {rng.getrandbits(64):016x}\n".encode()
                output.write((line * 32)[: text_size - output.tell()])
        boundary = max(32, min(block_size, size // 8))
        _write_jsonl(paths["records.jsonl"], size, boundary, rng)
    return {name: directory / name for name in names}


def _length(stream: BinaryIO) -> int:
    """Measure stream length and restore the cursor."""
    pos = stream.tell()
    stream.seek(0, os.SEEK_END)
    length = stream.tell()
    stream.seek(pos)
    return length


def _observe(phase: str) -> None:
    """Ignore phase notifications."""


def _json_record(data: bytes, expected_id: int) -> bytes:
    """Verify the record ID and return the input bytes for hashing."""
    if json.loads(data)["id"] != expected_id:
        raise ValueError(f"unexpected JSONL record at index {expected_id}")
    return data


def _frame_positions(
    frames: int, block_size: int, hot: bool, rng: random.Random
) -> list[int]:
    """Choose matching frame positions in raw PCM and WAV."""
    last = frames - 16
    if last < 0:
        raise ValueError("audio fixture requires at least 16 frames")
    block_frames = max(1, block_size // 4)
    blocks = last // block_frames + 1
    indices = rng.sample(range(blocks), min(4 if hot else 24, blocks))
    positions = [
        rng.randint(i * block_frames, min(last, (i + 1) * block_frames - 1))
        for i in indices
    ]
    return positions * 4 if hot else positions


def _pdf(stream: BinaryIO, mark: Mark) -> Iterator[bytes]:
    """Read text from selected pages with a PDF parser."""
    from pypdf import PdfReader

    reader = PdfReader(stream)
    count = len(reader.pages)
    if count == 0:
        raise ValueError("PDF fixture requires pages")
    mark("index_ready")
    pages = (0, min(47, count - 1), min(6, count - 1), min(47, count - 1))
    for query, i in enumerate(pages):
        content = reader.pages[i].extract_text()
        if not content:
            raise ValueError(f"PDF fixture requires extractable text on page {i + 1}")
        mark(f"page_{query + 1}_ready")
        yield struct.pack("<I", i) + content.encode("utf-8")


def _pixels(frame: "VideoFrame") -> bytes:
    """Hash active pixel rows, omitting FFmpeg alignment padding."""
    rgb = frame.reformat(format="rgb24")
    plane = rgb.planes[0]
    pixels = memoryview(plane)
    digest = hashlib.sha256()
    for y in range(rgb.height):
        offset = y * plane.line_size
        digest.update(pixels[offset : offset + rgb.width * 3])
    return struct.pack("<qII", frame.pts, rgb.width, rgb.height) + digest.digest()


def _mp4(stream: BinaryIO, mark: Mark) -> Iterator[bytes]:
    """Seek to a keyframe with PyAV and decode up to the target."""
    import av

    with av.open(stream) as container:
        video = container.streams.video[0]
        if not video.duration:
            raise ValueError("MP4 fixture requires a video stream with a duration")
        mark("index_ready")
        yield _pixels(next(container.decode(video)))
        for numerator in (8, 1, 6):
            target = (video.start_time or 0) + video.duration * numerator // 10
            mark(f"seek_{numerator}_start")
            container.seek(target, stream=video, backward=True)
            count = 0
            for frame in container.decode(video):
                if frame.pts is None or frame.pts < target:
                    continue
                if count == 0:
                    mark(f"seek_{numerator}_frame")
                yield _pixels(frame)
                count += 1
                if count == 8:
                    break
            if count == 0:
                raise ValueError(f"no video frames after target PTS {target}")


def _results(
    name: str,
    stream: BinaryIO,
    open_file: OpenFile,
    rng: random.Random,
    chunk_size: int,
    block_size: int,
    mark: Mark,
) -> Iterator[bytes | memoryview]:
    """Yield the workload's result bytes for verification."""
    if name == "open":
        return
    if name == "zero":
        yield stream.read(0)
    elif name in ("head", "head-byte"):
        yield stream.read(1 if name == "head-byte" else 4096)
    elif name == "tail":
        stream.seek(max(0, _length(stream) - 4096))
        yield stream.read(4096)
    elif name == "txt":
        buf = bytearray(chunk_size)
        while n := stream.readinto(buf):
            yield memoryview(buf)[:n]
    elif name == "jsonl":
        for i, row in enumerate(iter(stream.readline, b"")):
            yield _json_record(row, i)
    elif name in ("pcm", "pcm-hot"):
        positions = _frame_positions(
            _length(stream) // 4, block_size, name.endswith("-hot"), rng
        )
        for pos in positions:
            stream.seek(pos * 4)
            yield stream.read(64)
    elif name in ("wav", "wav-hot"):
        with wave.open(stream, "rb") as wav:
            if wav.getnchannels() != 2 or wav.getsampwidth() != 2:
                raise ValueError("expected stereo 16-bit PCM WAV")
            positions = _frame_positions(
                wav.getnframes(), block_size, name.endswith("-hot"), rng
            )
            mark("index_ready")
            for pos in positions:
                wav.setpos(pos)
                yield wav.readframes(16)
    elif name == "multi-reader":
        with open_file("data.bin") as second:
            yield stream.read(1)
            yield second.read(2)
            yield stream.read(1)
    elif name in ("random-sequential", "sequential-small"):
        length = _length(stream)
        if name == "random-sequential":
            for pos in rng.sample(range(length), min(32, length)):
                stream.seek(pos)
                yield stream.read(1)
        stream.seek(0)
        mark("sequential_start")
        length = min(length, block_size * 16)
        probe = min(length, 64)
        for _ in range(probe):
            yield stream.read(1)
        for offset in range(probe, length, chunk_size):
            yield stream.read(min(chunk_size, length - offset))
    elif name.startswith("parquet-"):
        yield from _parquet(name, stream, mark)
    elif name.startswith("hdf5-"):
        yield from _hdf5(name, stream, mark)
    elif name == "zip-one-image":
        with ZipFile(stream) as archive:
            mark("index_ready")
            if len(archive.infolist()) != ZIP_IMAGE_COUNT:
                raise ValueError(f"expected {ZIP_IMAGE_COUNT} ZIP members")
            yield archive.read(f"images/{ZIP_IMAGE_COUNT // 2:06d}.ppm")
    elif name == "pdf":
        yield from _pdf(stream, mark)
    elif name in ("mp4-tail", "mp4-faststart"):
        yield from _mp4(stream, mark)


def run_workload(
    name: str,
    open_file: OpenFile,
    *,
    seed: int = 42,
    chunk_size: int = 65536,
    block_size: int = 64 * 1024,
    mark: Mark | None = None,
) -> str:
    """Run one workload and return its SHA-256 hex digest.

    The scan after random probes and its control start with up to 64 single-byte
    reads, then read batches up to a total of 16 blocks.

    :param name: Registered workload name.
    :param open_file: Callback to open a named fixture for binary reads.
    :param seed: Random access seed.
    :param chunk_size: Bytes per sequential batch.
    :param block_size: Query spacing in bytes, independent of the S3 block size.
    :param mark: Optional callback for phase boundaries.
    :returns: Digest of the delivered bytes, query results or decoded content.
    """
    if name not in WORKLOADS:
        raise ValueError(f"unknown workload: {name}")
    if chunk_size < 1 or block_size < 1:
        raise ValueError("chunk_size and block_size must be positive")
    if mark is None:
        mark = _observe
    digest = hashlib.sha256()
    with open_file(WORKLOADS[name][0]) as stream:
        mark("open")
        if name == "open":
            mark("first_result")
        results = _results(
            name, stream, open_file, random.Random(seed), chunk_size, block_size, mark
        )
        for i, result in enumerate(results):
            if i == 0:
                mark("first_result")
            digest.update(result)
    mark("closed")
    return digest.hexdigest()
