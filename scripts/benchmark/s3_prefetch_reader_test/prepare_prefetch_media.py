"""Generate a text PDF and two MP4 index layouts from the same video."""

import argparse
import struct
import subprocess
from math import isqrt
from pathlib import Path
from typing import BinaryIO

if __package__:
    from .prefetch_workloads import PDF_PAGE_COUNT, stage_fixtures
else:
    from prefetch_workloads import PDF_PAGE_COUNT, stage_fixtures

MEDIA_NAMES = ("document.pdf", "video-tail.mp4", "video-faststart.mp4")
PDF_SIZE = 128 * 1024**2


def _write_object(pdf: BinaryIO, offsets: list[int], payload: bytes) -> None:
    """Write an indirect PDF object and record its byte offset."""
    offsets.append(pdf.tell())
    pdf.write(f"{len(offsets)} 0 obj\n".encode() + payload + b"\nendobj\n")


def _write_pdf(path: Path, *, small: bool = False) -> None:
    """Group page dictionaries before the text and image streams.

    :param path: Destination for the PDF.
    :param small: Use tiny images for parser tests instead of the 128 MiB fixture.
    :raises ValueError: If the generated PDF exceeds the size budget.
    """
    image_side = 32 if small else isqrt(PDF_SIZE // PDF_PAGE_COUNT)
    first_page = 4  # The catalog, page tree and font occupy objects 1 to 3.
    first_stream = first_page + PDF_PAGE_COUNT
    with path.open("xb") as pdf:
        pdf.write(b"%PDF-1.4\n")
        offsets: list[int] = []
        _write_object(pdf, offsets, b"<< /Type /Catalog /Pages 2 0 R >>")
        kids = " ".join(f"{obj} 0 R" for obj in range(first_page, first_stream))
        _write_object(
            pdf,
            offsets,
            f"<< /Type /Pages /Count {PDF_PAGE_COUNT} /Kids [{kids}] >>".encode(),
        )
        _write_object(
            pdf, offsets, b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"
        )
        # pypdf walks the page tree before extracting text from individual pages.
        for i in range(PDF_PAGE_COUNT):
            page = (
                "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 600 800] "
                "/Resources << /Font << /F1 3 0 R >> >> "
                f"/Contents {first_stream + i} 0 R >>"
            )
            _write_object(pdf, offsets, page.encode())
        for i in range(PDF_PAGE_COUNT):
            content = (
                b"q 400 0 0 400 50 100 cm\n"
                + f"BI /W {image_side} /H {image_side} /CS /G /BPC 8 ID\n".encode()
                + bytes([128 + i]) * (image_side**2)
                + b"\nEI Q\n"
                + f"BT /F1 16 Tf 50 700 Td (PREFETCH-PAGE-{i + 1:03d}) Tj ET\n".encode()
            )
            _write_object(
                pdf,
                offsets,
                f"<< /Length {len(content)} >>\nstream\n".encode()
                + content
                + b"endstream",
            )
        xref = pdf.tell()
        pdf.write(f"xref\n0 {len(offsets) + 1}\n0000000000 65535 f \n".encode())
        for offset in offsets:
            pdf.write(f"{offset:010d} 00000 n \n".encode())
        pdf.write(f"trailer\n<< /Size {len(offsets) + 1} /Root 1 0 R >>".encode())
        footer = f"\nstartxref\n{xref}\n%%EOF\n".encode()
        if not small:
            # Include the page objects and xref in the 16-block size budget.
            padding = PDF_SIZE - pdf.tell() - len(footer)
            if padding < 0:
                raise ValueError("PDF metadata exceeds the fixture size budget")
            pdf.write(b" " * padding)
        pdf.write(footer)


def mp4_box_offsets(path: Path) -> dict[str, int]:
    """Read the top-level box offsets of a non-fragmented MP4.

    :param path: MP4 fixture to inspect.
    :returns: Byte offset of the first box of each type.
    """
    positions = {}
    length = path.stat().st_size
    with path.open("rb") as stream:
        while stream.tell() < length:
            start = stream.tell()
            size, box = struct.unpack(">I4s", stream.read(8))
            if size == 1:
                (size,) = struct.unpack(">Q", stream.read(8))
            elif size == 0:
                size = length - start
            if size < stream.tell() - start or start + size > length:
                raise ValueError(f"invalid MP4 box at {start}")
            positions.setdefault(box.decode("ascii"), start)
            stream.seek(start + size)
    return positions


def generate_media(directory: Path, *, small: bool = False) -> dict[str, Path]:
    """Generate media fixtures with the standard library and FFmpeg.

    :param directory: Output directory for new fixtures.
    :param small: Generate short, low-resolution fixtures for unit tests.
    :returns: Paths keyed by fixture name.
    """
    with stage_fixtures(directory, MEDIA_NAMES) as staged:
        _write_pdf(staged["document.pdf"], small=small)
        # Encode once and move moov while copying the video stream.
        cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-nostdin"]
        tail = staged["video-tail.mp4"]
        head = staged["video-faststart.mp4"]
        # The full clip targets 256 MiB in 45 seconds. Add motion detail
        # to the synthetic pattern so the encoder can use the target bitrate.
        source = (
            "testsrc2=size=160x96:rate=12"
            if small
            else "testsrc2=size=960x540:rate=24,noise=alls=24:allf=t+u:all_seed=42"
        )
        rate = str(round(256 * 1024**2 * 8 / 45))
        bitrate = (
            []
            if small
            else [
                "-b:v",
                rate,
                "-minrate",
                rate,
                "-maxrate",
                rate,
                "-bufsize",
                str(int(rate) // 8),
                "-x264-params",
                "nal-hrd=cbr:force-cfr=1",
            ]
        )
        subprocess.run(
            [
                *cmd,
                "-f",
                "lavfi",
                "-i",
                source,
                "-t",
                "5" if small else "45",
                "-an",
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
                *bitrate,
                "-threads",
                "1",
                "-g",
                "24",
                "-sc_threshold",
                "0",
                "-pix_fmt",
                "yuv420p",
                str(tail),
            ],
            check=True,
        )
        subprocess.run(
            [
                *cmd,
                "-i",
                str(tail),
                "-map",
                "0:v:0",
                "-c",
                "copy",
                "-movflags",
                "+faststart",
                str(head),
            ],
            check=True,
        )
        for path, faststart in ((head, True), (tail, False)):
            boxes = mp4_box_offsets(path)
            if (boxes["moov"] < boxes["mdat"]) != faststart:
                raise ValueError(f"unexpected MP4 index layout: {path.name}")
    return {name: directory / name for name in MEDIA_NAMES}


def main() -> None:
    """Generate fixtures and print the MP4 box positions."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    paths = generate_media(args.directory)
    for name, path in paths.items():
        print(path, mp4_box_offsets(path) if name.endswith(".mp4") else "")


if __name__ == "__main__":
    main()
