# Run the S3 prefetch reader benchmark

Run the commands below from the repository root with megfile installed in `.venv`. The report describes the workloads and measurement method and compares megfile 5.1 and 6.0 on local and shaped links. Select total time or time to first result to compare TXT scans in milliseconds.

## Run a local smoke test

Use one shell for the examples so the variables stay available. The local runner simulates S3 byte-range requests from files on disk and checks each query against a local reference.

```sh
py="$PWD/.venv/bin/python"
bench=scripts.benchmark.s3_prefetch_reader_test.s3_prefetch
samples=$(mktemp -d)
"$py" -m "$bench" prepare "$samples" --size 4194473 --block-size 65536 --seed 42
"$py" -m "$bench" run "$samples" --workload head txt \
  --repeat 3 \
  > "$samples/local.jsonl"
```

Read the `summary` lines in `$samples/local.jsonl` for median elapsed and first-result times. The `trial` lines include the digest, GET count and downloaded bytes. Use `"$py" -m "$bench" run --help` for the complete list of workload names and options.

## Prepare additional fixtures

Run the preparation commands once per fixture set. Reuse the same files and seed across versions. All size arguments are in bytes.

| Fixtures | Preparation command | Workloads to pass to `--workload` |
| --- | --- | --- |
| TXT, JSONL, PCM, WAV and binary probes | `"$py" -m "$bench" prepare "$samples"` (already run above) | `head txt jsonl pcm wav random-sequential` |
| ZIP with 100,000 images | `"$py" -m "$bench" prepare-zip "$samples"` | `zip-one-image` |
| PDF and two MP4 layouts | `"$py" -m scripts.benchmark.s3_prefetch_reader_test.prepare_prefetch_media "$samples"` | `pdf mp4-tail mp4-faststart` |
| Parquet | `"$py" -m "$bench" prepare-parquet "$samples"` | `parquet-all parquet-columns parquet-groups` |
| HDF5 | `"$py" -m "$bench" prepare-hdf5 "$samples"` | `hdf5-aligned hdf5-cross hdf5-repeat` |

For PDF and MP4 install `pypdf==6.1.1` and `av==16.1.0`, and put FFmpeg with libx264 on PATH for media generation. For Parquet install `pyarrow==18.1.0` and NumPy. For HDF5 install `h5py==3.12.1` and NumPy. The following installs all optional Python dependencies:

```sh
"$py" -m pip install pypdf==6.1.1 av==16.1.0 pyarrow==18.1.0 h5py==3.12.1 numpy==1.26.4
```

## Run against MinIO or S3

Configure the endpoint and credentials in the benchmark environment. Upload the selected fixture files under their original names to a single bucket prefix. Keep the local copies for verification. Set `prefix` to that prefix and run, for example, a head preview and a Parquet projection:

```sh
prefix=s3://bucket/prefetch-samples
MEGFILE_MAX_WORKERS=8 "$py" -m "$bench" run "$samples" --s3-prefix "$prefix" \
  --workload head parquet-groups \
  --workers 0 --label candidate-6.0 --repeat 3 > "$samples/candidate-6.0.jsonl"
```

For a version comparison, run the same benchmark module in each implementation's Python environment. Verify the selected reader with `"$py" -c 'import megfile; print(megfile.__file__)'`. Set a different output filename and `--label` for each version. The label is stored in the JSONL configuration record. To alternate versions, run one trial per invocation (`--repeat 1`) and reverse the order on the next pair.

### Match the report settings

All measured workloads use megfile’s default 8 MiB reader blocks and 128 MiB cache budget, automatic prefetch and the shared eight-worker pool. Leave the reader settings at their defaults, or explicitly pass `--block-size 8388608 --max-buffer-size 134217728 --workers 0 --strategy auto`. Clear any overrides in `MEGFILE_READER_BLOCK_SIZE`, `MEGFILE_READER_MAX_BUFFER_SIZE` and `MEGFILE_READER_LAZY_PREFETCH` before reproducing the report.

Use the basic fixtures from the smoke test. Its `prepare --block-size 65536` controls the placement of JSONL records in the fixture. For the reported TXT preview and scan, generate a second fixture set and copy its longer text file into the sample directory **before uploading**:

```sh
long_samples=$(mktemp -d)
"$py" -m "$bench" prepare "$long_samples" --size 33554601 --seed 42
cp "$long_samples/data.txt" "$samples/data.txt"
```

Run TXT with `--workload txt --chunk-size 262144` on both network profiles. This sets the number of bytes the application consumes per call. For the worker comparison, run the scan with the default shared pool of eight workers (omit `--workers`, or pass `--workers 0` with `MEGFILE_MAX_WORKERS=8`), then repeat with `--workers 1` for the single-worker control. The measured text spans five reader blocks and fits in the cache. To study steady-state throughput beyond the cache, use a file larger than 128 MiB.

## Emulate a remote MinIO link

Run MinIO in a dedicated bridge-network container with `tc` installed and the `NET_ADMIN` capability. Run the benchmark on the host against the published endpoint. Measure the control with the default queue. Then run this command **inside the MinIO container** to add 20 ms delay and cap aggregate download bandwidth at 10 Gbit/s. Replace `eth0` if the container uses another egress interface.

```sh
tc qdisc replace dev eth0 root netem limit 10000 delay 20ms rate 10gbit
tc qdisc show dev eth0
```

Calibrate each setting with nine warm 1-byte GETs and with one, then four concurrent, 8 MiB GETs. Run the same remote workload command under each setting, saving separate JSONL files. After the shaped runs, restore the default queue inside the container:

```sh
tc qdisc del dev eth0 root
```

For an offline request-delay test, omit `--s3-prefix` and pass `--rtt-ms 1`. To inspect seeks and byte ranges, repeat a workload separately with `--trace --repeat 1` and inspect the `trace` and `coverage` fields.
