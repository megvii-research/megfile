"""Deterministic fixtures and file-access workloads for the prefetch benchmark."""

import hashlib
import os
import random
import struct
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, BinaryIO
from zipfile import ZIP_STORED, ZipFile, ZipInfo

if TYPE_CHECKING:
    from av import VideoFrame

OpenFile = Callable[[str], AbstractContextManager[BinaryIO]]
PDF_PAGE_COUNT = 64

# Fixed permutations and samples keep the I/O sequence independent of CLI seeds.
# Row groups 0 through 31 were shuffled once with random.Random(42).
PARQUET_RANDOM_GROUPS = (
    26,
    5,
    10,
    15,
    25,
    11,
    22,
    6,
    19,
    12,
    16,
    9,
    28,
    14,
    24,
    20,
    30,
    1,
    13,
    18,
    2,
    17,
    21,
    3,
    29,
    4,
    27,
    31,
    8,
    23,
    0,
    7,
)
# Each 4 KiB page is in a different 8 MiB block of the 512 MiB fixture.
TXT_RANDOM_PAGES = (
    30403,
    3441,
    97394,
    35452,
    31601,
    130402,
    16802,
    125307,
    13844,
    88460,
    116158,
    71040,
    11323,
    75953,
    57177,
    4607,
    128526,
    104770,
    27824,
    120265,
    66323,
    78108,
    108731,
    72613,
    25761,
    106822,
    54201,
    90525,
    58900,
    124018,
    1857,
    21974,
)
ZIP_IMAGE_COUNT = 100_000
# Sampled once with random.Random(42).sample(range(100_000), 32). Keep the
# access order identical across reader versions, Python versions and CLI seeds.
ZIP_RANDOM_IMAGE_IDS = (
    83810,
    14592,
    3278,
    97196,
    36048,
    32098,
    29256,
    18289,
    96530,
    13434,
    88696,
    97080,
    71482,
    11395,
    77397,
    55302,
    4165,
    3905,
    12280,
    28657,
    30495,
    66237,
    78907,
    3478,
    73563,
    26062,
    93850,
    85181,
    91924,
    71426,
    54987,
    28893,
)

WORKLOADS = {
    "head": "data.txt",
    "txt": "data.txt",
    "txt-random": "data.txt",
    "zip-sequential": "small-images.zip",
    "zip-random": "small-images.zip",
    "mp4-faststart-sequential": "video-faststart.mp4",
    "mp4-faststart": "video-faststart.mp4",
    "mp4-tail-sequential": "video-tail.mp4",
    "mp4-tail": "video-tail.mp4",
    "parquet-all": "wide.parquet",
    "parquet-random": "wide.parquet",
    "parquet-columns": "wide.parquet",
    "parquet-groups": "wide.parquet",
    "pdf-sequential": "document.pdf",
    "pdf": "document.pdf",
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


def generate_fixtures(
    directory: Path, size: int = 512 * 1024**2, seed: int = 42
) -> None:
    """Generate an ASCII text file of the requested length.

    :param directory: Sample directory.
    :param size: File size in bytes.
    :param seed: Seed for the text content.
    """
    if size <= 0:
        raise ValueError("size must be positive")
    rng = random.Random(seed)
    with stage_fixtures(directory, ("data.txt",)) as paths:
        with paths["data.txt"].open("wb") as output:
            for offset in range(0, size, 4096):
                line = f"{offset:016x} {rng.getrandbits(56):014x}\n".encode()
                output.write((line * 128)[: size - offset])


def generate_parquet(
    directory: Path, seed: int = 42, *, rows_per_group: int = 131072
) -> None:
    """Write 32 equal row groups with sorted row IDs and 15 payload columns.

    :param directory: Sample directory.
    :param seed: Seed for the integer payloads.
    :param rows_per_group: Number of rows per group, reduced for unit tests.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    names = ["row_id", *(f"payload_{i}" for i in range(14)), "value"]
    schema = pa.schema([(name, pa.int64()) for name in names])
    rng = random.Random(seed)
    with stage_fixtures(directory, ("wide.parquet",)) as paths:
        with pq.ParquetWriter(
            paths["wide.parquet"],
            schema,
            compression=None,
            use_dictionary=False,
            write_statistics=["row_id"],
        ) as writer:
            for group in range(32):
                start = group * rows_per_group
                columns = [
                    pa.array(range(start, start + rows_per_group), type=pa.int64())
                ]
                for _ in names[1:]:
                    values = pa.py_buffer(rng.randbytes(8 * rows_per_group))
                    columns.append(
                        pa.Array.from_buffers(
                            pa.int64(), rows_per_group, [None, values]
                        )
                    )
                writer.write_table(
                    pa.Table.from_arrays(columns, schema=schema),
                    row_group_size=rows_per_group,
                )


def _parquet(name: str, stream: BinaryIO) -> Iterator[bytes]:
    """Read whole row groups without PyArrow's own read-ahead.

    :param name: Scan, permutation, projection or filtered projection.
    :param stream: Seekable Parquet input.
    :yields: Selected column values in query order.
    """
    import pyarrow.parquet as pq

    with pq.ParquetFile(stream, pre_buffer=False) as parquet:
        if parquet.num_row_groups != 32:
            raise ValueError("expected 32 Parquet row groups")
        groups = list(range(parquet.num_row_groups))
        if name == "parquet-random":
            groups = list(PARQUET_RANDOM_GROUPS)
        elif name == "parquet-groups":
            # Prune by the footer predicate, without loading any excluded group.
            metadata = parquet.metadata
            width = metadata.num_rows // parquet.num_row_groups
            selected = []
            for i in groups:
                stats = metadata.row_group(i).column(0).statistics
                if stats is None or not stats.has_min_max:
                    raise ValueError("missing row_id min/max statistics")
                if stats.min < width or stats.max >= metadata.num_rows - width:
                    selected.append(i)
            if selected != [0, 31]:
                raise ValueError(f"unexpected row_id selection: {selected}")
            groups = selected
        columns = (
            ["row_id", "value"]
            if name in ("parquet-columns", "parquet-groups")
            else None
        )
        for group in groups:
            table = parquet.read_row_group(group, columns=columns, use_threads=False)
            for column in table.columns:
                for chunk in column.chunks:
                    yield chunk.to_numpy(zero_copy_only=True).tobytes()


def generate_zip_images(directory: Path) -> None:
    """Generate a ZIP64 fixture with 100,000 small RGB images.

    :param directory: Destination directory for the new fixture.
    """
    names = (WORKLOADS["zip-random"],)
    with stage_fixtures(directory, names) as staged:
        with ZipFile(staged[names[0]], "w", compression=ZIP_STORED) as archive:
            for i in range(ZIP_IMAGE_COUNT):
                # Encode the member index as a unique three-byte PPM pixel color.
                image = b"P6\n38 46\n255\n" + i.to_bytes(3, "big") * (38 * 46)
                archive.writestr(ZipInfo(f"images/{i:06d}.ppm"), image)


def _pdf(stream: BinaryIO, sequential: bool) -> Iterator[bytes]:
    """Extract text from a scan or a sequence of page jumps.

    :param stream: Seekable PDF input.
    :param sequential: Read all pages in order.
    :yields: Page number and UTF-8 text for verification.
    :raises ValueError: If the PDF layout or page content is invalid.
    """
    from pypdf import PdfReader

    # Non-strict mode probes every object header, including unused content streams.
    reader = PdfReader(stream, strict=True)
    if len(reader.pages) != PDF_PAGE_COUNT:
        raise ValueError(f"expected {PDF_PAGE_COUNT} PDF pages")
    # Both layouts have the same size and text. Check the last page dictionary's
    # offset in the loaded xref to reject old samples without reading page content.
    ref = reader.pages[-1].indirect_reference
    if ref is None or reader.xref[ref.generation][ref.idnum] >= 8 * 1024**2:
        raise ValueError("expected PDF page dictionaries in the first 8 MiB")
    for i in range(PDF_PAGE_COUNT) if sequential else (0, 47, 6, 47):
        content = reader.pages[i].extract_text()
        if not content:
            raise ValueError(f"missing text on page {i + 1}")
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


def _mp4(stream: BinaryIO, sequential: bool) -> Iterator[bytes]:
    """Decode frames from a single PyAV container.

    :param stream: Seekable MP4 input.
    :param sequential: Decode all frames instead of seeking to three targets.
    :yields: Presentation times, dimensions and pixel digests.
    """
    import av

    with av.open(stream) as container:
        video = container.streams.video[0]
        if not video.duration:
            raise ValueError("MP4 fixture requires a duration")
        if sequential:
            for frame in container.decode(video):
                yield _pixels(frame)
            return
        yield _pixels(next(container.decode(video)))
        for numerator in (8, 1, 6):
            target = (video.start_time or 0) + video.duration * numerator // 10
            container.seek(target, stream=video, backward=True)
            count = 0
            for frame in container.decode(video):
                if frame.pts is None or frame.pts < target:
                    continue
                yield _pixels(frame)
                count += 1
                if count == 8:
                    break
            if count != 8:
                raise ValueError(f"expected eight frames after target PTS {target}")


def _results(
    name: str, stream: BinaryIO, chunk_size: int
) -> Iterator[bytes | memoryview]:
    """Run one query on one open handle.

    :param name: Registered workload.
    :param stream: Local or remote input.
    :param chunk_size: Bytes per sequential TXT read.
    :yields: Data to hash in application order.
    """
    sequential = name.endswith("-sequential")
    if name == "head":
        yield stream.read(4096)
    elif name == "txt":
        buf = bytearray(chunk_size)
        while n := stream.readinto(buf):
            yield memoryview(buf)[:n]
    elif name == "txt-random":
        for page in TXT_RANDOM_PAGES:
            stream.seek(page * 4096)
            data = stream.read(4096)
            if len(data) != 4096:
                raise ValueError("txt-random requires the full 512 MiB fixture")
            yield data
    elif name.startswith("zip-"):
        with ZipFile(stream) as archive:
            if len(archive.infolist()) != ZIP_IMAGE_COUNT:
                raise ValueError(f"expected {ZIP_IMAGE_COUNT} ZIP members")
            if sequential:
                for member in archive.infolist():
                    yield archive.read(member)
            else:
                for image_id in (*ZIP_RANDOM_IMAGE_IDS, ZIP_RANDOM_IMAGE_IDS[0]):
                    yield archive.read(f"images/{image_id:06d}.ppm")
    elif name.startswith("parquet-"):
        yield from _parquet(name, stream)
    elif name.startswith("pdf"):
        yield from _pdf(stream, sequential)
    elif name.startswith("mp4-"):
        yield from _mp4(stream, sequential)


def run_workload(
    name: str, open_file: OpenFile, *, chunk_size: int = 256 * 1024
) -> str:
    """Run a workload using the same fixed access order for every reader.

    :param name: Registered workload name.
    :param open_file: Callback to open a named fixture for binary reads.
    :param chunk_size: Bytes per sequential TXT read.
    :returns: SHA-256 digest of the ordered query results.
    """
    if name not in WORKLOADS:
        raise ValueError(f"unknown workload: {name}")
    if chunk_size < 1:
        raise ValueError("chunk_size must be positive")
    digest = hashlib.sha256()
    with open_file(WORKLOADS[name]) as stream:
        for result in _results(name, stream, chunk_size):
            digest.update(result)
    return digest.hexdigest()
