"""Benchmark the prefetch reader on S3 through smart_open with local fixtures."""

import argparse
import json
import os
import subprocess
import sys
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from io import BytesIO
from pathlib import Path
from threading import Lock
from typing import Any, BinaryIO
from unittest.mock import patch

from botocore.exceptions import ClientError

import megfile
from megfile import smart_open
from megfile.config import READER_LAZY_PREFETCH
from megfile.s3_path import get_s3_client_with_cache, is_s3, parse_s3_url
from scripts.benchmark.s3_prefetch_reader_test.prefetch_workloads import (
    WORKLOADS,
    generate_fixtures,
    generate_parquet,
    generate_zip_images,
    run_workload,
    stage_fixtures,
)
from scripts.benchmark.s3_prefetch_reader_test.prepare_prefetch_media import (
    PDF_SIZE,
    generate_media,
)

METRICS = ("elapsed_ms", "requests", "download_bytes")


class LocalRanges:
    """Serve S3 byte ranges from the local fixture files."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory

    def head_object(self, *, Bucket: str, Key: str) -> dict:
        """Return local metadata with a stable object version."""
        stat = (self.directory / Key).stat()
        return {"ContentLength": stat.st_size, "ETag": f'"{stat.st_mtime_ns:x}"'}

    def get_object(self, *, Bucket: str, Key: str, Range: str = "") -> dict:
        """Serve an inclusive byte range and the complete object size."""
        response = self.head_object(Bucket=Bucket, Key=Key)
        size = response["ContentLength"]
        start, end = 0, size - 1
        if Range:
            start, end = map(int, Range.removeprefix("bytes=").split("-"))
            if start >= size:
                raise ClientError({"Error": {"Code": "InvalidRange"}}, "GetObject")
            end = min(end, size - 1)
            response["ContentRange"] = f"bytes {start}-{end}/{size}"
        with (self.directory / Key).open("rb") as source:
            source.seek(start)
            body = source.read(end - start + 1)
        response.update(ContentLength=len(body), Body=BytesIO(body))
        return response


class CountingBody:
    """Count the bytes actually read from a GET response."""

    def __init__(self, body: BinaryIO, client: "MeteredClient") -> None:
        """Track one response in the trial's counters.

        :param body: Original S3 response stream.
        :param client: Counters shared by the reader's download threads.
        """
        self.body = body
        self.client = client

    def read(self, size: int | None = None) -> bytes:
        """Count bytes returned to the reader, including repeated downloads.

        :param size: Maximum number of bytes to read.
        :returns: Bytes consumed from the response.
        """
        data = self.body.read() if size is None else self.body.read(size)
        with self.client.lock:
            self.client.download_bytes += len(data)
        return data

    def close(self) -> None:
        """Release the underlying body."""
        self.body.close()


class MeteredClient:
    """Count HEAD and GET calls across all download threads of one trial."""

    def __init__(self, client: Any) -> None:
        """Wrap an S3 client for one trial.

        :param client: Client that handles the underlying requests.
        """
        self.client = client
        self.lock = Lock()
        self.requests = 0
        self.download_bytes = 0

    def head_object(self, **kwargs: Any) -> dict:
        """Count a metadata request.

        :param kwargs: S3 request parameters.
        :returns: Original HEAD response.
        """
        with self.lock:
            self.requests += 1
        return self.client.head_object(**kwargs)

    def get_object(self, **kwargs: Any) -> dict:
        """Count a data request and wrap the response body.

        :param kwargs: S3 request parameters.
        :returns: GET response with a counting stream.
        """
        with self.lock:
            self.requests += 1
        response = self.client.get_object(**kwargs)
        response["Body"] = CountingBody(response["Body"], self)
        return response


def run_trial(prefix: str, name: str, expected: str) -> dict:
    """Run one workload in a fresh process and drain its background requests.

    :param prefix: S3 location of the uploaded fixtures.
    :param name: Registered workload name.
    :param expected: Digest obtained by reading the same fixture locally.
    :returns: Three measurements and the verified result digest.
    :raises ValueError: If the remote result differs from the local reference.
    """
    client = None

    def get_client(**kwargs: Any) -> MeteredClient:
        """Wrap the configured S3 client once for this trial.

        :param kwargs: Client configuration passed by smart_open.
        :returns: The shared request counter.
        """
        nonlocal client
        if client is None:
            client = MeteredClient(get_s3_client_with_cache(**kwargs))
        return client

    @contextmanager
    def open_file(filename: str) -> Iterator[BinaryIO]:
        """Open the fixture with automatic prefetch and a private cache.

        :param filename: Object name relative to the benchmark prefix.
        :yields: Remote binary reader.
        """
        with smart_open(
            f"{prefix.rstrip('/')}/{filename}",
            "rb",
            max_workers=None,
            block_size=8 * 1024**2,
            max_buffer_size=128 * 1024**2,
            block_forward=None,
        ) as reader:
            # The old PDF has identical text, so its digest cannot detect stale uploads.
            if filename == WORKLOADS["pdf"] and reader._content_size != PDF_SIZE:
                raise ValueError("expected a 128 MiB PDF on S3")
            # All implementations submit their first background job on read.
            # Drain only this trial's jobs before stopping the clock.
            reader._executor = pool
            yield reader

    with patch("megfile.s3_path.get_s3_client_with_cache", get_client):
        start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=8) as pool:
            digest = run_workload(name, open_file)
        elapsed_ms = (time.perf_counter() - start) * 1000
    if digest != expected:
        raise ValueError(f"{name}: local digest {expected} differs from S3 {digest}")
    if client is None or not client.requests:
        raise RuntimeError("no S3 requests were measured")
    return {
        "workload": name,
        "sha256": digest,
        "elapsed_ms": elapsed_ms,
        "requests": client.requests,
        "download_bytes": client.download_bytes,
    }


def _isolated_trial(root: Path, prefix: str, name: str, expected: str) -> dict:
    """Use the same benchmark code with a reader from a separate source tree.

    :param root: Directory containing the selected megfile package.
    :param prefix: S3 prefix holding the fixtures.
    :param name: Workload name.
    :param expected: SHA-256 of the local result.
    :returns: Measurements from a fresh interpreter.
    """
    source = Path(__file__).resolve()
    paths = [str(root), str(source.parents[3])]
    if os.environ.get("PYTHONPATH"):
        paths.append(os.environ["PYTHONPATH"])
    output = subprocess.check_output(
        [sys.executable, str(source), "trial", str(root), prefix, name, expected],
        env={**os.environ, "PYTHONPATH": os.pathsep.join(paths)},
        text=True,
    )
    return json.loads(output)


def main() -> None:
    """Prepare samples, compare reader versions or execute a single worker."""
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    prepare = commands.add_parser("prepare", help="generate all six objects")
    prepare.add_argument("directory", type=Path)
    prepare.add_argument("--seed", type=int, default=42, help="fixture content seed")
    run = commands.add_parser("run", help="benchmark uploaded S3 fixtures")
    run.add_argument("directory", type=Path, help="local reference fixtures")
    run.add_argument("--workload", nargs="+", choices=WORKLOADS)
    run.add_argument("--s3-prefix", required=True)
    run.add_argument("--baseline", type=Path, help="megfile 5.1 source tree")
    run.add_argument("--repeat", type=int, default=3)
    worker = commands.add_parser("trial", help="run one isolated measurement")
    worker.add_argument("root", type=Path)
    worker.add_argument("s3_prefix")
    worker.add_argument("workload", choices=WORKLOADS)
    worker.add_argument("expected")
    args = parser.parse_args()
    if args.command == "prepare":
        # A missing codec or optional dependency must leave a retryable directory.
        names = tuple(dict.fromkeys(WORKLOADS.values()))
        with stage_fixtures(args.directory, names) as paths:
            directory = paths["data.txt"].parent
            generate_fixtures(directory, seed=args.seed)
            generate_zip_images(directory)
            generate_parquet(directory, args.seed)
            generate_media(directory)
        return
    if not (is_s3(args.s3_prefix) and parse_s3_url(args.s3_prefix)[0]):
        parser.error("expected an S3 prefix with a bucket")
    if READER_LAZY_PREFETCH:
        parser.error("disable MEGFILE_READER_LAZY_PREFETCH for the benchmark")
    if args.command == "trial":
        if Path(megfile.__file__).resolve().parents[1] != args.root.resolve():
            parser.error(f"unexpected reader at {megfile.__file__}")
        print(json.dumps(run_trial(args.s3_prefix, args.workload, args.expected)))
        return

    if args.repeat < 1:
        parser.error("--repeat must be positive")
    current = Path(__file__).resolve().parents[3]
    versions = [("6.0", current)]
    if args.baseline is not None:
        root = args.baseline.resolve()
        if root == current or not (root / "megfile/__init__.py").is_file():
            parser.error("5.1 must point to a separate megfile source tree")
        versions.insert(0, ("5.1", root))

    # Hash each local result once. Rotate the first version by round and case.
    workloads = args.workload or WORKLOADS
    if any(WORKLOADS[name] == WORKLOADS["pdf"] for name in workloads):
        if (args.directory / WORKLOADS["pdf"]).stat().st_size != PDF_SIZE:
            parser.error("expected a 128 MiB document.pdf, regenerate the fixtures")
    references = {
        name: run_workload(name, lambda key: (args.directory / key).open("rb"))
        for name in workloads
    }
    for i in range(args.repeat):
        for index, (name, expected) in enumerate(references.items()):
            first = (i + index) % len(versions)
            for label, root in versions[first:] + versions[:first]:
                result = _isolated_trial(root, args.s3_prefix, name, expected)
                print(
                    json.dumps(
                        {"type": "trial", "label": label, "iteration": i + 1, **result}
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    main()
