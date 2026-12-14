"""Measure S3 prefetch through smart_open with deterministic local fixtures."""

import argparse
import json
import math
import sys
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Iterator
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from io import BytesIO
from itertools import count
from multiprocessing import get_context
from pathlib import Path
from statistics import median
from threading import Lock
from typing import Any, BinaryIO
from unittest.mock import patch

from botocore.exceptions import ClientError

from megfile import smart_open
from megfile.config import (
    GLOBAL_MAX_WORKERS,
    READER_BLOCK_SIZE,
    READER_LAZY_PREFETCH,
    READER_MAX_BUFFER_SIZE,
)
from megfile.s3_path import get_s3_client_with_cache, is_s3, parse_s3_url
from megfile.version import VERSION
from scripts.benchmark.s3_prefetch_reader_test.prefetch_workloads import (
    WORKLOADS,
    generate_fixtures,
    generate_hdf5,
    generate_parquet,
    generate_zip_images,
    run_workload,
)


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


def _union(intervals: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Merge adjacent or overlapping half-open intervals."""
    merged: list[tuple[int, int]] = []
    for start, stop in sorted(intervals):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(stop, merged[-1][1]))
        else:
            merged.append((start, stop))
    return merged


def _interval_size(intervals: list[tuple[int, int]]) -> int:
    """Count the unique bytes in merged intervals."""
    return sum(stop - start for start, stop in intervals)


class Meter:
    """Count requests and bytes per object across download threads."""

    def __init__(self, trace: bool = False) -> None:
        self.lock = Lock()
        self.trace = trace
        self.events: list[dict] = []
        self.handles = count(1)
        self.origin = time.perf_counter()
        self.keys: dict[str, Counter] = defaultdict(Counter)

    def add(self, key: str, field: str, count: int = 1) -> None:
        """Increment a measurement counter."""
        with self.lock:
            self.keys[key][field] += count

    def snapshot(self) -> dict[str, dict]:
        """Copy the current counters for a phase boundary."""
        with self.lock:
            return {k: dict(v) for k, v in self.keys.items()}

    @contextmanager
    def event(self, op: str, key: str, **fields: Any) -> Iterator[dict]:
        """Record call order, timing and operation identifiers."""
        with self.lock:
            entry = dict(
                id=len(self.events),
                op=op,
                key=key,
                start_ms=(time.perf_counter() - self.origin) * 1000,
                **fields,
            )
            self.events.append(entry)
        try:
            yield entry
        except Exception as exc:
            entry["error"] = type(exc).__name__
            raise
        finally:
            entry["end_ms"] = (time.perf_counter() - self.origin) * 1000

    def coverage(self) -> dict[str, dict[str, int]]:
        """Compare downloaded intervals with intervals consumed by the caller."""
        downloads: dict[str, list[tuple[int, int]]] = defaultdict(list)
        reads: dict[str, list[tuple[int, int]]] = defaultdict(list)
        for event in self.events:
            op = event["op"]
            if op not in ("body", "read", "readline", "readinto"):
                continue
            length = event.get("length", 0)
            if length:
                intervals = downloads if op == "body" else reads
                start = event["offset"]
                intervals[event["key"]].append((start, start + length))
        result = {}
        for key in self.keys:
            downloaded = _union(downloads[key])
            consumed = _union(reads[key])
            unique_down = _interval_size(downloaded)
            unique_read = _interval_size(consumed)
            combined = _interval_size(_union(downloaded + consumed))
            result[key] = {
                "unique_download_bytes": unique_down,
                "unique_read_bytes": unique_read,
                "repeat_download_bytes": self.keys[key]["download_bytes"] - unique_down,
                # |D \ R| = |D ∪ R| - |R|
                "unused_download_bytes": combined - unique_read,
            }
        return result


class CountingBody:
    """Count response bytes as they are consumed, including repeated downloads."""

    def __init__(
        self,
        body: BinaryIO,
        meter: Meter,
        key: str,
        *,
        offset: int = 0,
        request_id: int | None = None,
    ) -> None:
        self.body = body
        self.offset = offset
        self.request_id = request_id
        self.meter = meter
        self.key = key

    def read(self, size: int | None = None) -> bytes:
        """Read and count response body bytes."""
        if self.meter.trace:
            with self.meter.event(
                "body",
                self.key,
                offset=self.offset,
                request_id=self.request_id,
                requested=size,
            ) as event:
                data = self.body.read() if size is None else self.body.read(size)
                event["length"] = len(data)
                self.offset += len(data)
        else:
            data = self.body.read() if size is None else self.body.read(size)
        self.meter.add(self.key, "download_bytes", len(data))
        return data

    def close(self) -> None:
        """Release the underlying body."""
        self.body.close()


class MeteredClient:
    """Count SDK requests and optionally delay simulated calls."""

    def __init__(self, client: Any, meter: Meter, delay: float) -> None:
        self.client = client
        self.meter = meter
        self.delay = delay

    def _start(self, key: str, field: str) -> None:
        """Record a request and apply simulated round-trip latency."""
        self.meter.add(key, field)
        if self.delay:
            time.sleep(self.delay)

    def head_object(self, **kwargs: Any) -> dict:
        """Count and forward a HEAD request."""
        key = kwargs["Key"]
        if self.meter.trace:
            with self.meter.event("head", key):
                self._start(key, "head")
                return self.client.head_object(**kwargs)
        self._start(key, "head")
        return self.client.head_object(**kwargs)

    def get_object(self, **kwargs: Any) -> dict:
        """Count a GET and distinguish requested and returned ranges."""
        key = kwargs["Key"]
        offset = 0
        request_id = None
        if self.meter.trace:
            range_header = kwargs.get("Range")
            with self.meter.event("get", key, range=range_header) as event:
                self._start(key, "get")
                response = self.client.get_object(**kwargs)
                content_range = response.get("ContentRange")
                if content_range:
                    offset = int(content_range.split(" ", 1)[1].split("-", 1)[0])
                event["content_range"] = content_range
                event["content_length"] = response.get("ContentLength")
                request_id = event["id"]
        else:
            self._start(key, "get")
            response = self.client.get_object(**kwargs)
        response["Body"] = CountingBody(
            response["Body"], self.meter, key, offset=offset, request_id=request_id
        )
        return response


class MeteredFile:
    """Count bytes delivered from the reader to the parser."""

    def __init__(self, raw: BinaryIO, meter: Meter, key: str) -> None:
        self.raw = raw
        self.meter = meter
        self.key = key

    def __getattr__(self, name: str) -> Any:
        """Delegate file operations to the reader."""
        return getattr(self.raw, name)

    def read(self, size: int = -1) -> bytes:
        """Count bytes returned by read."""
        data = self.raw.read(size)
        self.meter.add(self.key, "read_bytes", len(data))
        return data

    def readline(self, size: int = -1) -> bytes:
        """Count bytes returned by readline."""
        data = self.raw.readline(size)
        self.meter.add(self.key, "read_bytes", len(data))
        return data

    def readinto(self, buffer: bytearray) -> int:
        """Count bytes copied into the caller's buffer."""
        size = self.raw.readinto(buffer)
        self.meter.add(self.key, "read_bytes", size)
        return size


class TracedFile(MeteredFile):
    """Trace parser reads and seeks with their file offsets."""

    def __init__(self, raw: BinaryIO, meter: Meter, key: str) -> None:
        super().__init__(raw, meter, key)
        self.handle = next(meter.handles)

    def _read(self, op: str, requested: int, call: Callable, arg: Any) -> Any:
        """Capture the starting offset and actual byte count."""
        with self.meter.event(
            op,
            self.key,
            handle=self.handle,
            offset=self.raw.tell(),
            requested=requested,
        ) as event:
            value = call(arg)
            event["length"] = value if op == "readinto" else len(value)
            return value

    def read(self, size: int = -1) -> bytes:
        """Record the requested and delivered read lengths."""
        return self._read("read", size, super().read, size)

    def readline(self, size: int = -1) -> bytes:
        """Record the requested and delivered line lengths."""
        return self._read("readline", size, super().readline, size)

    def readinto(self, buffer: bytearray) -> int:
        """Record buffer capacity and bytes copied."""
        return self._read("readinto", len(buffer), super().readinto, buffer)

    def seek(self, offset: int, whence: int = 0) -> int:
        """Record the old and new offsets of a seek."""
        with self.meter.event(
            "seek",
            self.key,
            handle=self.handle,
            offset=self.raw.tell(),
            argument=offset,
            whence=whence,
        ) as event:
            position = self.raw.seek(offset, whence)
            event["position"] = position
            return position


def run_trial(args: argparse.Namespace, name: str, expected: str) -> dict:
    """Run a workload, verify the digest and drain background downloads.

    :param args: Benchmark options, including the reader's worker count.
    :param name: Workload to run.
    :param expected: SHA-256 from the same workload on a local file.
    :returns: Phase timings, per-object counters and process metrics.
    """
    prefix = (args.s3_prefix or "s3://benchmark").rstrip("/")
    _, key_prefix = parse_s3_url(prefix)
    meter = Meter(trace=args.trace)
    client = None
    phases = {}
    options = dict(seed=args.seed, chunk_size=args.chunk_size)

    def get_client(**kwargs: Any) -> MeteredClient:
        """Share one measured client among the handles in this trial."""
        nonlocal client
        if client is None:
            backend = (
                get_s3_client_with_cache(**kwargs)
                if args.s3_prefix
                else LocalRanges(args.directory)
            )
            client = MeteredClient(backend, meter, args.rtt_ms / 1000)
        return client

    @contextmanager
    def open_file(filename: str) -> Iterator[MeteredFile]:
        """Open a reader with the selected cache policy."""
        key = f"{key_prefix}/{filename}" if key_prefix else filename
        with smart_open(
            f"{prefix}/{filename}",
            "rb",
            max_workers=args.workers or None,
            block_size=args.block_size,
            block_forward=0 if args.strategy == "zero-forward" else None,
            max_buffer_size=0 if args.strategy == "no-cache" else args.max_buffer_size,
            share_cache_key="benchmark" if args.share_cache else None,
        ) as reader:
            if trial_pool is not None:
                # Both readers start background work only on the first read.
                reader._executor = trial_pool
            wrapper = TracedFile if meter.trace else MeteredFile
            yield wrapper(reader, meter, key)

    def mark(phase: str) -> None:
        """Record time since open and requests issued so far."""
        phases[phase] = {
            "ms": (time.perf_counter() - start) * 1000,
            "keys": meter.snapshot(),
        }

    with patch("megfile.s3_path.get_s3_client_with_cache", get_client):
        start = meter.origin = time.perf_counter()
        # Share one pool across trial handles and drain only this trial's work.
        with (
            ThreadPoolExecutor(max_workers=GLOBAL_MAX_WORKERS)
            if args.workers == 0
            else nullcontext()
        ) as trial_pool:
            digest = run_workload(name, open_file, mark=mark, **options)
    elapsed = time.perf_counter() - start
    if digest != expected:
        raise ValueError(f"{name}: local digest {expected} differs from S3 {digest}")
    keys = meter.snapshot()
    totals = sum((Counter(counts) for counts in keys.values()), Counter())
    delivered = totals["read_bytes"]
    peak_rss = None
    if sys.platform.startswith("linux") or sys.platform == "darwin":
        import resource

        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        peak_rss = rss if sys.platform == "darwin" else rss * 1024
    return {
        "workload": name,
        "sha256": digest,
        "keys": keys,
        "head": totals["head"],
        "get": totals["get"],
        "download_bytes": totals["download_bytes"],
        "read_bytes": delivered,
        "amplification": totals["download_bytes"] / delivered if delivered else None,
        "elapsed_ms": elapsed * 1000,
        "mib_per_s": delivered / 1024**2 / elapsed,
        "peak_rss_bytes": peak_rss,
        "phases": phases,
        **(
            {"trace": meter.events, "coverage": meter.coverage()} if meter.trace else {}
        ),
    }


def main() -> None:
    """Generate fixtures or emit trial records and workload medians."""
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    prepare = commands.add_parser("prepare", help="generate the basic fixtures")
    parquet_cmd = commands.add_parser(
        "prepare-parquet", help="generate a wide Parquet table"
    )
    parquet_cmd.add_argument("directory", type=Path)
    parquet_cmd.add_argument("--seed", type=int, default=42)
    hdf5_cmd = commands.add_parser(
        "prepare-hdf5", help="generate a compressed, chunked HDF5 array"
    )
    hdf5_cmd.add_argument("directory", type=Path)
    zip_cmd = commands.add_parser(
        "prepare-zip", help="generate a ZIP containing 100,000 small images"
    )
    zip_cmd.add_argument("directory", type=Path)
    run = commands.add_parser(
        "run", help="benchmark a local Range simulator or an S3 endpoint"
    )
    for cmd in (prepare, run):
        cmd.add_argument(
            "directory", type=Path, help="local fixture and reference directory"
        )
        cmd.add_argument("--seed", type=int, default=42)
    prepare.add_argument(
        "--block-size",
        type=int,
        default=4096,
        help="boundary size for fixture generation",
    )
    run.add_argument(
        "--block-size",
        type=int,
        default=READER_BLOCK_SIZE,
        help="reader block size in bytes",
    )
    prepare.add_argument(
        "--size", type=int, default=8 * 1024**2, help="target bytes per basic fixture"
    )
    run.add_argument(
        "--workload",
        nargs="+",
        choices=WORKLOADS,
        help="workloads to run (defaults to basic fixtures and ZIP if present)",
    )
    run.add_argument(
        "--s3-prefix", help="S3 prefix containing copies of the local fixtures"
    )
    run.add_argument(
        "--workers",
        type=int,
        default=0,
        help="private worker count (0 uses the shared pool)",
    )
    run.add_argument("--label", help="implementation label stored in the config record")
    run.add_argument("--max-buffer-size", type=int, default=READER_MAX_BUFFER_SIZE)
    run.add_argument(
        "--strategy", choices=("auto", "zero-forward", "no-cache"), default="auto"
    )
    run.add_argument("--share-cache", action="store_true")
    run.add_argument(
        "--trace",
        action="store_true",
        help="record application I/O, S3 ranges and per-object coverage",
    )
    run.add_argument("--chunk-size", type=int, default=65536)
    run.add_argument("--repeat", type=int, default=1)
    run.add_argument(
        "--rtt-ms",
        type=float,
        default=0,
        help="simulated latency per HEAD or GET in milliseconds",
    )
    args = parser.parse_args()
    if args.command == "prepare-parquet":
        generate_parquet(args.directory, args.seed)
        return
    if args.command == "prepare-hdf5":
        generate_hdf5(args.directory)
        return
    if args.command == "prepare-zip":
        generate_zip_images(args.directory)
        return
    if args.block_size <= 0:
        parser.error("--block-size must be positive")
    if args.command == "prepare":
        if args.size < 256:
            parser.error("--size must be at least 256 bytes")
        generate_fixtures(
            args.directory, args.size, args.seed, block_size=args.block_size
        )
        return
    if (
        args.repeat < 1
        or args.chunk_size < 1
        or args.workers < 0
        or args.max_buffer_size < 0
    ):
        parser.error(
            "repeat and chunk-size must be positive, "
            "workers and max-buffer-size must be nonnegative"
        )
    if (
        not math.isfinite(args.rtt_ms)
        or args.rtt_ms < 0
        or (args.s3_prefix and args.rtt_ms)
    ):
        parser.error("--rtt-ms must be finite, nonnegative and used offline")
    if args.s3_prefix and not (
        is_s3(args.s3_prefix) and parse_s3_url(args.s3_prefix)[0]
    ):
        parser.error("--s3-prefix must be an S3 URI with a bucket")
    workloads = args.workload or [
        w
        for w in WORKLOADS
        if not w.startswith(("mp4-", "pdf", "zip-", "hdf5-", "parquet-"))
    ]
    if not args.workload and (args.directory / WORKLOADS["zip-one-image"][0]).is_file():
        workloads.append("zip-one-image")
    config = {
        "type": "config",
        "megfile_version": VERSION,
        "lazy": READER_LAZY_PREFETCH,
        "python": sys.version.split()[0],
        **vars(args),
    }
    print(json.dumps(config, default=str), flush=True)
    for name in workloads:
        expected = run_workload(
            name,
            lambda key: (args.directory / key).open("rb"),
            seed=args.seed,
            chunk_size=args.chunk_size,
        )
        first_times = []
        durations = []
        for i in range(args.repeat):
            with ProcessPoolExecutor(
                max_workers=1, mp_context=get_context("spawn")
            ) as pool:
                result = pool.submit(run_trial, args, name, expected).result()
            print(
                json.dumps({"type": "trial", "iteration": i + 1, **result}), flush=True
            )
            if "first_result" in result["phases"]:
                first_times.append(result["phases"]["first_result"]["ms"])
            durations.append(result["elapsed_ms"])
        summary = {
            "type": "summary",
            "workload": name,
            "samples": args.repeat,
            "median_elapsed_ms": median(durations),
            "median_first_result_ms": median(first_times) if first_times else None,
        }
        if len(first_times) >= 100:
            summary["p95_first_result_ms"] = sorted(first_times)[
                math.ceil(len(first_times) * 0.95) - 1
            ]
        print(json.dumps(summary), flush=True)


if __name__ == "__main__":
    main()
