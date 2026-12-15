Prefetch reader
===============

`Benchmark design`_
· `Interactive benchmark report <./prefetch-reader-benchmark.html>`_

Automatic read-ahead
--------------------

With ``block_forward=None``, a short preview uses the first block alone.
Crossing into the next block starts read-ahead. Each subsequent crossing
doubles the window until it reaches the cache capacity minus one. With
8 MiB blocks and a 128 MiB cache, a scan can prefetch 1, 2, 4, 8 and
finally 15 blocks ahead of the current block.

Forward jumps
-------------

A seek inside the forward window preserves its size. Jumping outside resets
automatic read-ahead to zero and can cancel queued downloads. Completed blocks
stay available until eviction. The seek itself downloads nothing.

The reader starts by caching whole blocks. Two successive forward jumps
of the same distance in blocks indicate a pattern. For
example, reading a few bytes in blocks 0, 3 and 6 schedules block 9
without fetching the intervening blocks. For adjacent targets such as
0, 1 and 2, jumps can grow the window up to four blocks. A single-slot
cache has no room for speculative reads.

Short scans separated by jumps
------------------------------

A run is a sequence of contiguous reads. A gap of at least one block in
either direction separates distant runs. The reader keeps the lengths of
the last three runs with distinct starting blocks. Revisiting one of those
blocks removes its old entry. A smaller gap or a recognized forward stride
starts a new history. Empty reads and seeks without a read do not count.

After three distant, irregular jumps, the reader limits prefetch to the
blocks the shortest recent run would touch at the new offset. For example,
if that run was a 16 MiB Parquet row group and the next group starts on
an 8 MiB boundary, the reader fetches the current block and one more.
Crossing into the second block uses up the allowance. A continuous scan
of four blocks (32 MiB here) clears the history, so the window can grow
again on the next block crossing.

Sparse reads
------------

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

MP4 playback
------------

When the MP4 index (the ``moov`` box) is at the end of the file, the
demuxer can keep the parsed index in memory. It can then locate frames
even after the reader evicts the block containing the index.

.. raw:: html

   <style>
     #benchmark-design table { width: 100%; }
     #benchmark-design table :is(th, td) { white-space: normal; padding: 0.5rem; }
     @media (max-width: 480px) {
       #benchmark-design table :is(th, td) { padding: 0.3rem; font-size: 0.8rem; }
     }
   </style>

.. Skip the README title.

.. mdinclude:: ../scripts/benchmark/s3_prefetch_reader_test/README.md
   :start-line: 2
