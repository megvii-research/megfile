Prefetch reader
===============

For S3, HTTP(S), HDFS and WebDAV, start with ``smart_open(path, "rb")``.
You can tune the four parameters below to speed up reads, reduce unnecessary
downloads or limit memory use. Change one setting at a time and compare
elapsed time, request count and bytes downloaded for the same workload.

block_forward
~~~~~~~~~~~~~

Controls how many blocks the reader fetches ahead of your current position.
If you're unsure, omit ``block_forward``. The default works well for most
workloads.

- ``block_forward=None`` (default) adjusts read-ahead automatically. Use it
  for video playback with occasional seeks or Parquet queries that read
  selected columns.
- ``block_forward=8`` fetches up to eight blocks ahead from the first read.
  Try a fixed window for full scans over high-latency connections. If you
  read every page of a 128 MiB PDF like the one in the benchmark, try
  ``block_forward=15`` to cover all 16 blocks at the default block size.
  A large window can waste bandwidth if you stop early.
- ``block_forward=0`` disables read-ahead. Try it for small, scattered reads.
  On a cache miss, ``read()`` and ``readinto()`` request just the bytes you
  ask for. If the reads are close together, automatic read-ahead can save
  requests.

block_size
~~~~~~~~~~

Sets the size of each block in bytes. For short previews, try reducing
the default of 8 MiB to 1 MiB (``block_size=1024**2``). Smaller blocks
reduce unnecessary downloads but can increase the request count for full scans.

max_buffer_size
~~~~~~~~~~~~~~~

Sets the cache size in bytes. The default is 128 MiB. If you revisit the
same data, keep the file open and allow enough space for the blocks you
reuse. With ``block_forward=8``, the current block and eight blocks ahead
need at least 72 MiB at the default block size.

If you only need a file header on S3, try ``max_buffer_size=0`` to disable
caching and read-ahead. Opening the file then requests only metadata,
and ``read(4096)`` downloads just the first 4 KiB. By default, opening the
file downloads the first block.

max_workers
~~~~~~~~~~~

Sets the number of download threads for a single reader. By default,
readers of the same class share eight threads per process. If other
readers slow down a scan, try ``max_workers=8`` to give it a private pool.

Benchmark
~~~~~~~~~

This guide covers megfile 6.0 and later. The results below compare the
optimized 6.0 reader with 5.1.

Results
-------

.. raw:: html

   <iframe id="prefetch-report" src="./prefetch-reader-benchmark.html#embed"
           title="Prefetch reader benchmark for megfile 5.1 and 6.0"
           loading="lazy" width="100%" height="640"
           style="display: block; border: 0; margin-bottom: 24px"></iframe>
   <script>
     window.addEventListener("message", event => {
       const frame = document.getElementById("prefetch-report");
       const height = event.data?.prefetchReportHeight;
       if (event.source === frame.contentWindow && Number.isFinite(height) && height > 0) {
         frame.height = height;
       }
     });
   </script>

   <style>
     #design table { width: 100%; }
     #design table :is(th, td) { white-space: normal; padding: 0.5rem; }
     #how-to-run p code { overflow-wrap: anywhere; }
     @media (max-width: 480px) {
       #design table :is(th, td) { padding: 0.3rem; font-size: 0.8rem; }
     }
   </style>

.. Skip the README title. Its level-two headings use the same underline as Results.

.. mdinclude:: ../scripts/benchmark/s3_prefetch_reader_test/README.md
   :start-line: 2
