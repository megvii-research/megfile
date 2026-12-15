Prefetch reader
===============

Automatic read-ahead
~~~~~~~~~~~~~~~~~~~~

With ``block_forward=None``, a short preview uses the first block alone.
Crossing into the next block starts read-ahead. Each subsequent crossing
doubles the window until it reaches the cache capacity minus one. With
8 MiB blocks and a 128 MiB cache, a scan can prefetch 1, 2, 4, 8 and
finally 15 blocks ahead of the current block.

Forward jumps
~~~~~~~~~~~~~

A seek inside the forward window preserves its size. Jumping outside resets
automatic read-ahead to zero and can cancel queued downloads. Completed blocks
stay available until eviction. The seek itself downloads nothing.

Two short forward jumps into successive blocks can start read-ahead.
For example, reading a few bytes at the start of blocks 0, 1 and 2
allows the reader to prefetch block 3. More such jumps can grow the
window to four blocks, subject to cache capacity. Read-ahead always
covers consecutive blocks. Reading blocks 0, 3 and 6 does not schedule
block 9.

Short scans separated by jumps
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A run is a sequence of contiguous reads. A gap of at least one block in
either direction separates distant runs. The reader keeps the lengths of
the last three runs with distinct starting blocks. Revisiting one of those
blocks removes its old entry. A smaller gap starts a new history.
Empty reads and seeks without a read do not count.

After three distant jumps, the reader limits prefetch to the
blocks the shortest recent run would touch at the new offset. For example,
if that run was a 16 MiB Parquet row group and the next group starts on
an 8 MiB boundary, the reader fetches the current block and one more.
Crossing into the second block uses up the allowance. A continuous scan
of four blocks (32 MiB here) clears the history, so the window can grow
again on the next block crossing.

Sparse reads
~~~~~~~~~~~~

If the last three runs each covered at most half a block, a read of up to
a quarter block can use an exact range on a cache miss. For example, four
4 KiB reads in uncached blocks 14, 1, 47 and 17 fetch the first three
blocks in full and just 4 KiB from block 17. Subsequent small reads can
keep using exact ranges while their combined length fits the longest
recent run. This helps when a query selects a few columns at a time.

When buffering resumes in the middle of a block, the private reader can
fetch just the remaining suffix. The shared reader uses complete blocks
so other handles can reuse them. Line reads always use a buffer.

These heuristics apply only to automatic read-ahead. A positive
``block_forward`` fixes the window size. Setting it to zero disables
read-ahead and allows direct reads on cache misses.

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
