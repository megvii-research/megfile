Prefetch reader
===============

Press **Play** to follow the orange cursor and the blue read-ahead window.
Each example stops on its final step. The examples use 8 MiB blocks and a
five-block cache to show eviction. The default 128 MiB cache holds sixteen.

`Standalone animations <./prefetch-reader-animation.html>`_
· `Benchmark design`_
· `Interactive benchmark report <./prefetch-reader-benchmark.html>`_

Sequential reads
----------------

With ``block_forward=None``, a short preview uses the first block alone.
Crossing into the next block starts read-ahead. Each subsequent crossing
doubles the window until it reaches the cache capacity minus one.

.. raw:: html

   <iframe src="./prefetch-reader-animation.html?scene=sequential" title="Automatic window growth"
           style="display:block;width:100%;height:660px;border:0;margin-bottom:24px"></iframe>

Seeking
-------

A seek inside the forward window preserves its size. Jumping outside resets
automatic read-ahead to zero and can cancel queued downloads. Completed blocks
stay available until eviction. The seek itself downloads nothing.

.. raw:: html

   <iframe src="./prefetch-reader-animation.html?scene=seek" title="Seeks inside and outside the window"
           style="display:block;width:100%;height:660px;border:0;margin-bottom:24px"></iframe>

Short and long reads after a jump
---------------------------------

In automatic mode, the first read after a jump outside the window can bypass
the cache. If the starting block is missing and the read is at most two blocks
long, the reader requests just the bytes needed. Each request uses up to the
remaining budget or one block, whichever is larger. Longer reads use the block
cache. Compare the 12 MiB and 20 MiB requests below.

.. raw:: html

   <iframe src="./prefetch-reader-animation.html?scene=direct" title="Direct and buffered reads"
           style="display:block;width:100%;height:660px;border:0;margin-bottom:24px"></iframe>

MP4 playback
------------

In this example the MP4 demuxer reads the tail index (the ``moov`` box) in
one request. It keeps the parsed index while the video is open. A later
frame seek uses this index to find the frame bytes. Watch the GET count
as the cursor jumps to 52 MiB.

.. raw:: html

   <iframe src="./prefetch-reader-animation.html?scene=mp4" title="Reading a video index and frames"
           style="display:block;width:100%;height:710px;border:0;margin-bottom:24px"></iframe>

The reader only caches full blocks in this example. If an application
explicitly seeks back and reads the same uncached tail again, it triggers
another GET. A large index read in several calls can also overlap a later
block download.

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
