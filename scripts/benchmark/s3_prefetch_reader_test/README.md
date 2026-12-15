# Prefetch reader benchmark

## Benchmark design

Compare megfile 5.1.0 (`58e8401`) with the 6.0 candidate on MinIO. Both versions use **20 ms added delay and a 10 Gbit/s aggregate bandwidth cap**, 8 MiB blocks, a 128 MiB cache, automatic read-ahead and eight workers.

The runner opens one handle per trial and keeps it open for all reads and revisits. Each trial runs in a fresh Python process. The same benchmark code drives both versions. The runner alternates which version goes first across rounds and workloads.

### Workloads

| Format | Size | Sequential read | Random read |
| --- | --- | --- | --- |
| TXT | 512 MiB | Scan in 256 KiB chunks | Read one 4 KiB page in each of 32 blocks |
| ZIP64 | 512 MiB | Extract all 100,000 images | Read 32 images, then revisit the first |
| MP4 | 256 MiB each | Decode all frames | Seek to 80%, 10%, then 60% |
| Parquet | 512 MiB | Read all 32 row groups | Read all groups in a fixed permutation |
| PDF | 64 MiB | Read pages 1 through 64 | Read pages 1, 48, 7, then 48 |

Sizes are rounded to the nearest MiB. The 15 workloads use six objects. The access sequences are constants in `prefetch_workloads.py`. The fixture seed affects generated content only.

- **TXT** includes a separate 4 KiB preview (`head`). The scan (`txt`) uses `readinto`. The random case (`txt-random`) reads the 32 pages in `TXT_RANDOM_PAGES`.
- **ZIP64** stores uncompressed PPM images. The scan (`zip-sequential`) reads members in archive order. The random case (`zip-random`) follows `ZIP_RANDOM_IMAGE_IDS` and reads the first member again as its 33rd image.
- **MP4** places the index before or after the same encoded video stream. The two scans are `mp4-faststart-sequential` and `mp4-tail-sequential`. The two seek cases (`mp4-faststart` and `mp4-tail`) decode the first frame, then eight frames starting at or after each target.
- **PDF** uses pypdf to extract text in page order (`pdf-sequential`) or with jumps and a revisit (`pdf`). Each page has a unique text marker and an inline grayscale image.

### Parquet queries

The table has 16 uncompressed 64-bit integer columns and 32 row groups of 131,072 rows. Row IDs start at zero and increase by one. PyArrow pre-buffering, threaded reads and dictionary encoding are disabled.

| Workload | Columns | Row groups | Logical data |
| --- | --- | --- | --- |
| `parquet-all` | All 16 | All, in order | 512 MiB |
| `parquet-random` | All 16 | All, shuffled | 512 MiB |
| `parquet-columns` | `row_id`, `value` | All, in order | 64 MiB |
| `parquet-groups` | `row_id`, `value` | First and last | 4 MiB |

The full and shuffled scans differ only in row-group order. Both versions replay the same 32 entries in `PARQUET_RANDOM_GROUPS`, shuffled once with seed 42. Each group appears exactly once.

Compare the last two queries to isolate the effect of row-group pruning. The filter applies `row_id < 131072 OR row_id >= 4063232` to footer statistics and verifies that only groups 0 and 31 qualify. Logical sizes exclude file metadata and prefetch.

### Reported metrics

The report shows the median of three trials for each version and workload. All 90 trials must match their local SHA-256 references in query order. The checks include MP4 frame timestamps and pixels, PDF page numbers and text, and the selected Parquet values.

| Metric | Definition |
| --- | --- |
| Total time (ms) | From opening the object through parsing, decoding, hashing, closing and draining background work. Excludes process startup and the local reference run. |
| Total requests | HEAD and GET calls made by the reader, including prefetches and repeated requests. |
| Data downloaded (MiB) | Bytes consumed from GET response bodies, including repeated and unused bytes, divided by 1,048,576. |

## Run the benchmark

### Prepare the samples

Run from the repository root with megfile installed in `.venv`. Use FFmpeg with libx264 on PATH. The examples use the same Python environment and the same benchmark scripts for both source trees.

```sh
py="$PWD/.venv/bin/python"
bench=scripts.benchmark.s3_prefetch_reader_test
work=$(mktemp -d)
samples="$work/samples"
mkdir "$work/baseline"
git archive 58e8401 megfile | tar -x -C "$work/baseline"
"$py" -m pip install numpy==1.26.4 pyarrow==18.1.0 av==16.1.0 pypdf==6.1.1
"$py" -m "$bench.s3_prefetch" prepare "$samples" --seed 42
```

### Configure MinIO

Run MinIO in a dedicated bridge-network container with `tc` and `NET_ADMIN`. Run the client on the host. Apply the following commands **inside the MinIO container** to its outbound interface before measuring either reader.

```sh
tc qdisc replace dev eth0 root netem limit 10000 delay 20ms rate 10gbit
tc qdisc show dev eth0
```

Set `AWS_ENDPOINT_URL_S3` and the MinIO credentials in the benchmark shell. Upload all six files under their original names to one bucket prefix. Keep the local copies for verification. The bandwidth cap applies to all connections together. Actual throughput depends on the host.

### Compare versions and generate HTML

Set `prefix` to the S3 URI of the uploaded samples. The runner checks which source tree each process imported. Its JSON Lines output contains one record per verified trial.

```sh
prefix=s3://bucket/prefetch-samples
MEGFILE_READER_LAZY_PREFETCH=false "$py" -m "$bench.s3_prefetch" run "$samples" \
  --s3-prefix "$prefix" --baseline "$work/baseline" --repeat 3 \
  > "$work/trials.jsonl"
"$py" -m "$bench.report" "$work/trials.jsonl" \
  --revision "$(git rev-parse --short HEAD)" --output "$work/report.html"
```

The report generator embeds the medians in a standalone copy of `docs/prefetch-reader-benchmark.html`. Omit `--output` to refresh the bundled report. It rejects missing pairs, duplicate trials and mismatched digests.

For a focused check, pass workload names such as `--workload parquet-all parquet-random` to `run`. Omit `--baseline` to run the candidate alone. Use the full paired run for the HTML report. After the run, remove the queue inside the dedicated container with `tc qdisc del dev eth0 root`.
