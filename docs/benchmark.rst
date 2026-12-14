Benchmark
=========

The benchmark ran on a virtual machine with 8 CPU cores and 32 GB of RAM.
Docker Compose started MinIO with a rate limit of 100 MiB/s per connection.

`Script and related files <https://github.com/megvii-research/megfile/tree/main/scripts/benchmark>`_

.. _version:

Versions
--------

.. code-block:: text

   megfile==4.0.1
   iopath==0.1.10
   pyarrow==18.1.0
   s3fs==2024.10.0
   smart_open==7.0.5

.. _result:

Results
-------

.. image:: ../scripts/benchmark/10GiB.png
   :alt: Benchmark results for a 10 GiB file

.. image:: ../scripts/benchmark/10MiB.png
   :alt: Benchmark results for a 10 MiB file

S3 prefetch reader
------------------

`megfile 5.1 and 6.0 benchmark report <./s3-prefetch-benchmark.html>`_

.. toctree::
   :maxdepth: 1

   s3-prefetch-guide
