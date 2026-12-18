## 6.0.0 - 2026.12.18
- **breaking change**
    - Drop support for Python 3.10. The minimum supported version is now Python 3.11.
- feat
    - Add support for Python 3.15.
    - Add [Windows support](https://megvii-research.github.io/megfile/windows.html) for drive paths, UNC shares and `file://` URIs. Remote paths continue to use `/` as the separator.
    - Add `max_buffer_size` and `block_forward` to `s3_share_cache_open()` to control the shared cache size and read-ahead.
- perf
    - With the default `block_forward=None`, S3, HTTP(S), HDFS and WebDAV readers now start with one block and gradually increase read-ahead during sequential scans. For small, scattered reads, they can fetch just the requested bytes. See the [prefetch reader guide and benchmarks](https://megvii-research.github.io/megfile/prefetch-reader-guide.html).
- fix
    - Keep independent file positions for S3 readers sharing a cache and prevent reuse of cached data across different clients, object versions or byte ranges.
    - Validate S3 range responses and fall back to `HEAD` if the initial range is invalid.
    - Prevent `s3_cached_open()` from overwriting an object with incomplete data if opening the cache fails.
    - Fix HDFS range reads that fetched the entire file at offset zero or skipped the last byte at other offsets.
    - When downloading a directory, `smart_sync()` now raises `ValueError` if a relative path contains an empty component, `.` or `..`. On Windows, it also rejects invalid or reserved filenames.
    - Preserve local files and directories when renaming them to the same path or changing only the case of their names.
    - Fix `relative_to()` treating a partial directory name as an ancestor.

## 5.1.1 - 2026.12.14
- fix
    - Fix a bug that caused S3 `glob_stat()` and `walk()` to silently return empty results when listing objects failed due to permission errors, throttling, or server errors. Missing buckets still return empty results.

## 5.1.0 - 2026.11.30
- **breaking change**
    - The `sftp://` backend now requires `paramiko>=5.0.1,<6.0`. Replace DSA user and host keys before upgrading. Existing RSA keys work with RSA/SHA-2 signatures.
    - Legacy SFTP servers must offer alternatives to SHA-1 key exchange and RSA/SHA-1 signatures, even for password logins. Servers that only support SHA-256 DH group exchange must offer groups of at least 2048 bits.
- fix
    - Fix a race when aborting an S3 multipart upload. The buffered writer now cancels queued parts and waits for in-flight parts before aborting the upload.

## 5.0.18 - 2026.10.16
- fix
    - Use unique temp paths in atomic write to avoid shared-inode races

## 5.0.17 - 2026.09.03
- feat
    - Redesign S3 writer block autoscaling to preserve upload concurrency for 8–10 GiB streams and raise the autoscale ceiling
- fix
    - Strip proxy authentication headers from S3 requests on cross-domain redirects

## 5.0.16 - 2026.08.21
- feat
    - support defining aliases via `MEGFILE_ALIASES__` environment variables

## 5.0.15 - 2026.07.27
- feat
    - Add `s3_generate_presigned_url` helper for S3 object paths

## 5.0.14 - 2026.06.02
- feat
    - Add `recursive` option to `Path.rename()` and protocol rename APIs
    - Make `smart_rename()` use file-only rename semantics and `smart_move()` use recursive move semantics for same-protocol paths
- fix
    - Guard WebDAV file-only operations from silently operating on directories
    - Add S3 multipart writer retry rewind coverage
    - Isolate moto S3 tests from local AWS endpoint configuration
- perf
    - Reduce redundant WebDAV stat/check requests
    - Reuse known content stat in reader/handler paths
- chore
    - Pass bool-style flags by keyword in internal calls

## 5.0.13 - 2026.05.25
- fix
    - Fix WebDAV glob matching for nested wildcard patterns and direct file paths

## 5.0.12 - 2026.05.25
- fix
    - Preserve S3 retry count in unknown errors
    - Retry transient WebDAV info and conflict responses
- chore
    - Install `click` by default

## 5.0.11 - 2026.05.06
- feat
    - Show HTTP proxy in S3 error messages for non-S3-format responses

## 5.0.10 - 2026.04.03
- fix
    - Fix evicted prefetch blocks not being refetched directly
- perf
    - Improve S3 credential error hints

## 5.0.9 - 2026.02.28
- perf
    - Reduce S3 API calls in `smart_copy`
- fix
    - Fix multipart upload to comply with Cloudflare R2 part size requirements
    - Remove duplicate echo statement in cli's config update logs

## 5.0.8 - 2026.02.06
- perf
    - Improve S3 file listing performance by supporting parallel processing via env `MEGFILE_S3_FAST_LIST=true`.

## 5.0.7 - 2026.02.03
- fix
    - Fix `readline` error in `s3_open` when `max_buffer_size` is `0`.

## 5.0.6 - 2026.01.16
- chore
    - Add skill docs for AI coding, use `git clone -b gh-skill --single-branch https://github.com/megvii-research/megfile.git path/to/your/ai/skills/megfile` to install the skill.
- fix
    - Patch delete objects for botocore >= 1.36

## 5.0.5 - 2026.01.09
- feat
    - Add `megfile edit` command in cli for editing remote files with vim or other editors.
- refactor
    - Optimize `__del__` in `AtomicTextIOWrapper`

## 5.0.4.post1 - 2026.01.07
- fix
    - fix atomic error in `__del__`

## 5.0.4 - 2026.01.07
- feat
    - support atomic for sftp and webdav
    - atomic for s3 open supports append mode and more
    - atomic for fs open supports append mode and more

## 5.0.3 - 2025.12.17
- feat
    - show retries count in exception messages
- fix
    - fix `parents` when path startswith /
    - fix zsh completion and ls with `file://` path in cli

## 5.0.2 - 2025.11.25
- perf
    - Expose protocol-specific function interfaces at the top level.

## 5.0.1 - 2025.11.14
- feat
    - Support all in one config file in megfile, default path is `~/.config/megfile/megfile.conf`.
        - Added support for environment variable configuration similar to dotenv. Use the command `megfile config env KEY=VALUE` to set environment variables.
        - The alias configuration will be written to this file, and the old configuration file will be deprecated in the next major version.
- fix
    - Fix the `is_dir` error in webdav `scandir`

## 5.0.0 - 2025.11.11
- **breaking change**
    - Dropped support for Python 3.9; added support for Python 3.14.
    - Remove the function interfaces of each protocol, keeping only the smart function interfaces and Path interface.
    - `sftp2` use the same env as `sftp`, remove `SFTP2_*` envs.
    - `sftp2` removes support for relative paths.
- feat
    - Officially supports WebDav protocol.
    - support retry some new errors.
    - cli support `ll` command show human readable file size.
- fix
    - skip abort operate when file object already closed.
    - fix sync error when sftp glob path.

## 4.2.5 - 2025.10.20
- feat
    - Added the `webdav` protocol, implemented using the webdavclient3 library. Please install it using `pip install 'megfile[webdav]'`.
    - Added an atomic flag; when enabled, abnormal exits (including exceptions thrown within the with block or exiting without calling close) will not produce any file.
- fix
    - Fixed some interface errors in sftp2, including readlink, utime, and chmod.
- chore
    - update warning for the S3 config path

## 4.2.4 - 2025.09.01
- feat
    - Added the `sftp2` protocol, implemented using the ssh2-python library, which is faster. Please install it using `pip install 'megfile[sftp2]'`.
- perf
    - Added the `MEGFILE_READER_LAZY_PREFETCH` environment variable, which allows the reader to read in a lazy manner.
    - For performance reasons, `_is_pickle` only determines based on the file extension. If your file extension is not `.pkl` or `.pickle`, please add the `buffered=True` parameter to improve pickle reading performance.

## 4.2.3 - 2025.08.13
- fix
    - fix samefile logic error for s3+profile in sync 
    - fix sync error in cli when glob path 

## 4.2.2 - 2025.08.04
- fix
    - support custom copy method for s3 path with protocol
    - fix incorrect offset in `s3_upload` when retrying
- chore
    - pin paramiko < 4.0

## 4.2.1 - 2025.07.15
- fix
    - fixed file deletion failure after enabling OSS versioning
- perf
    - optimize `is_file` in s3

## 4.2.0 - 2025.07.04
- **breaking change**
    - In S3, the `scan`, `glob`, and `walk` functions skip files named `/`, as such files are typically used to mark an object as a directory. In Megfile, paths ending with a `/` are treated as directories.

## 4.1.8.post1 - 2025.07.03
- fix `http_open` issue when `Content-Length` not in response header

## 4.1.8 - 2025.06.13
- perf
    - optimize `smart_open` for S3-to-S3 transfers using s3+protocol in path

## 4.1.7 - 2025.05.28
- feat
    - support `AWS_PROFILE`, `[PROFILE__]AWS_ENDPOINT_URL` and `[PROFILE__]AWS_ENDPOINT_URL_S3` environments
- perf
    - speedup `s3_glob` when too many files in a directory
- fix
    - fix the issue where permissions are lost after 1 hour when using STS token

## 4.1.6 - 2025.04.30
- feat
    - support retry `requests.exceptions.ConnectionError` in http
- fix
    - fix error log

## 4.1.5 - 2025.04.28
- perf
    - Optimize `HTTPPath` with `requests.Session`
    - Enable S3 on Windows; testing incomplete, bugs may exist
- fix
    - fix `get_human_size` when input `size_bytes` is lower than 1KB

## 4.1.4.post1 - 2025.04.25
- fix
    - fix incorrect read when OSS presigned URL with Range end exceeds file size.

## 4.1.4 - 2025.04.14
- fix
    - Modify the default configuration to make the third party OSS support boto3 >= 1.36

## 4.1.3.post2 - 2025.04.10
- fix
    - fix `s3_glob` with profile

## 4.1.3.post1 - 2025.03.31
- fix
    - remove redundant files in the whl

## 4.1.3 - 2025.03.31
- feat
    - support auto complete paths of most protocols in cli
    - `alias` command in cli support setting path prefix
    - support retrying `botocore.exceptions.SSLError` in s3 

## 4.1.2 - 2025.03.07
- feat
    - support retrying S3 request with more error codes of aliyun oss

## 4.1.1 - 2025.02.05
- perf
    - update the default worker number for the `sync` command
    - optimize the performance of the `sync` command
- feat
    - support retrying more errors
- fix
    - fix `smart_move` bug when path with alias of s3 protocol

## 4.1.0.post3 - 2025.01.23
- fix
    - fix `--skip` not work in `cp` command when path is dir.

## 4.1.0.post2 - 2025.01.17
- fix
    - fix `s3_glob` bug when bucket in path with `*` in `{}` 

## 4.1.0.post1 - 2025.01.10
- fix
    - fix `pickle.load` `S3UnknownError` bug

## 4.1.0 - 2025.01.09
- **breaking change**
    - Remove the `followlinks` parameter from `hdfs_listdir`, `hdfs_load_from`, `hdfs_scandir`, `HdfsPath.load`, `HdfsPath.scandir`, and keep the behavior as `followlinks=False`.
    - Remove the `followlinks` parameter from `s3_access`, `s3_listdir`, `s3_load_from`, `s3_scandir`, `s3_glob`, `s3_glob_stat`, `s3_iglob`, `s3_load_content`, `S3Path.access`, `S3Path.listdir`, `S3Path.load`, `S3Path.scandir`, `S3Path.glob`, `S3Path.glob_stat`, `S3Path.iglob`, `S3Path.iterdir`, and keep the behavior as `followlinks=False`.
    - Remove the `missing_ok` parameter from `s3_listdir`, `s3_scandir`, `S3Path.listdir`, `S3Path.scandir`, and set the default behavior to `missing_ok=False`.
    - `Path.iterdir` and `Path.scandir` no longer guarantees dictionary order. If order is required, please use `Path.listdir`.
- perf
    - reduce the use of `is_dir` in S3 to decrease the number of requests
- fix
    - Fix `is_symlink` in the `StatResult` returned by `S3Path.scandir` is incorrect.
    - Fix `SftpPath.listdir` throwing an error when the input is a symbolic link.
    - Fix an issue that `S3PermissionError` is raised when performing a `mkdir` operation without sufficient permissions on S3.

## 4.0.4 - 2025.01.03
- perf
    - reduce the use of `is_dir` in S3 to decrease the number of requests

## 4.0.3 - 2024.12.26
- perf
    - keep reading file even if etag is not returned from s3 server

## 4.0.2 - 2024.12.20
- feat
    - add env `MEGFILE_LOG_LEVEL` for set log level
    - add `--log-level` in cli for set log level
- fix
    - fix `max_buffer_size` not work when is `0` in `smart_open`

## 4.0.1 - 2024.12.12
- feat
    - support kubernetes canonical form quantity in environment variable
    - support add host key for sftp 
- perf
    - use `head_object` to get file size in prefetch reader when no cache 
- fix
    - fix `smart_load_content` bug when only end is not None

## 4.0.0.post1 - 2024.12.09
- fix s3 part upload size being too small caused by autoscaling block size

## 4.0.0 - 2024.12.06

- **breaking change**
    - Dropped support for Python 3.8; added support for Python 3.13.
    - Removed the deprecated methods `is_link` and `get_protocol` from `BasePath`.
    - The `__del__` method in `Filelike` now closes file handles.
    - Removed `BaseURIPath`.
    - Changed the default SFTP missing host key policy from `auto` to `reject`.  
        You can set the default policy using the `MEGFILE_SFTP_HOST_KEY_POLICY` environment.  
        Available values: `auto`, `reject`, `warning`.
    - Environment variable changes:
        - **Removed**:
            - `MEGFILE_BLOCK_SIZE`
            - `MEGFILE_MAX_BUFFER_SIZE`
            - `MEGFILE_BLOCK_CAPACITY`
            - `MEGFILE_MIN_BLOCK_SIZE`
            - `MEGFILE_MAX_BLOCK_SIZE`
        - **Added**:
            - `MEGFILE_READER_BLOCK_SIZE`
            - `MEGFILE_READER_MAX_BUFFER_SIZE`
            - `MEGFILE_WRITER_BLOCK_SIZE`
            - `MEGFILE_WRITER_MAX_BUFFER_SIZE`
        - Updated `MEGFILE_MAX_WORKERS` default value from `32` to `8`.
    - Updated all `open` method parameters:
        - Removed `min_block_size` and `max_block_size`.
        - Replaced `forward_ratio: Optional[float]` by `block_forward: Optional[int]`.
        - Renamed `max_concurrency` to `max_workers`.
    - Updated `__init__` parameters for all `Reader` classes inheriting from `BasePrefetchReader`:
        - Replaced `block_capacity: int` by `max_buffer_size: int`.
    - Updated `S3BufferedWriter.__init__` parameters:
        - Removed `max_block_size`.

- perf
    - Introduced `TransferConfig` for S3 to allow user-configurable upload and download settings.
    - By default, writing larger files to S3 is now supported. Refer to the [configuration docs](https://megvii-research.github.io/megfile/configuration/common.html) for details.
    - Reduced the number of S3 requests during `smart_sync`.

- feat
    - Added the `MEGFILE_WRITER_BLOCK_AUTOSCALE` environment variable to enable S3 block autoscaling. Default is `true`. However, if you set `MEGFILE_WRITER_BLOCK_SIZE`, default will be `false`.

## 3.1.7 - 2024.12.12
- fix
    - fix `smart_load_content` bug when only end is not None

## 3.1.6.post1 - 2024.11.18
- fix
    - support ali oss response
    - strip auth headers on redirect

## 3.1.6 - 2024.11.14
- fix
    - fix bugs of alias paths in `megfile ls` command
    - support `InvalidRange` error in tos oss
- feat
    - add new env `AWS_S3_VERIFY` for setting s3 verify, default is `true`
    - add new env `AWS_S3_REDIRECT` for turning on supporting http redirect, default is `false`

## 3.1.5 - 2024.11.05
- feat
    - support `AWS_SESSION_TOKEN` env

## 3.1.4 - 2024.11.01
- feat
    - add `megfile config alias` command for adding [custom protocol alias](https://megvii-research.github.io/megfile/readme.html#create-aliases)
    - glob path support using glob syntax within curly braces but does not support nesting.

## 3.1.3 - 2024.08.23
- feat
    - support retrying S3 request with error codes of `Timeout` and `RequestTimeout`.

## 3.1.2 - 2024.08.12
- perf
    - add retry logic for S3 error `429`
- fix
    - fix the deadlock issue of prefetch reader after fork

## 3.1.1 - 2024.07.24
- perf
    - `smart_cache` in `w` mode can generate cache path when param `cache_path` is None
    - reader and writer support more types like `numpy.uint64` for some params, e.g. `offset` param in `seek` support `numpy.uint64` type

## 3.1.0.post2 - 2024.07.22
- fix
    - fix `block_size` overwritten by default `min_block_size` in `s3_open`

## 3.1.0.post1 - 2024.07.15
- fix
    - fix wrong name of cli

## 3.1.0 - 2024.07.09
- breaking change
    - remove `megfile.utils.cachedproperty`
    - modify the parameter order of `s3_download` and `s3_upload`
    - change param `cookie` to `offset` in some `seek` functions
- perf
    - optimize the type annotations
    - `FileLike` is subclass of `io.IOBase` and `typing.IO`
- chore
    - use `pyproject.toml` instead of `setup.py`

## 3.0.6.post1 - 2024.06.21
- fix
    - add cli extras require, run `pip install 'megfile[cli]'` to install cli requirements

## 3.0.6 - 2024.06.12
- feat
    - support more parameters of `requests` like `headers` in `HttpPath`.
    - support `overwrite` parameter in `copy`, `sync` and `move` functions, default is `True`.
    - cli command `mv`, `cp`, `sync` support `--skip` option, can skip existed files.
- perf
    - http request will check body size and retry when body is incomplete.

## 3.0.5 - 2024.05.28
- feat
    - auto decode http content when response with `Content-Encoding` header 
- perf
    - add s3 retry code, retry request when catch response code `499`
    - add environments for setup retry times: `MEGFILE_MAX_RETRY_TIMES`, `MEGFILE_S3_MAX_RETRY_TIMES`, `MEGFILE_HTTP_MAX_RETRY_TIMES`, `MEGFILE_HDFS_MAX_RETRY_TIMES`, `MEGFILE_SFTP_MAX_RETRY_TIMES`. default is `10`

## 3.0.4 - 2024.05.16
- feat
    - Support more official S3 configurations. New env: `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL`.

## 3.0.3 - 2024.05.10
- perf
    - optimize read and write performance for s3, http and hdfs 

## 3.0.2.post1 - 2024.04.25
- fix
    - fix `smart_glob` bug of s3 path with profile name

## 3.0.2 - 2024.04.24
- feat
    - support `-f` / `--follow` in `tail` command
- fix
    - fix `smart_copy` bug in the function registered by `atexit`

## 3.0.1 - 2024.03.08
- feat
    - command `ll` show file count
- perf
    - support new err for sftp to retry

## 3.0.0.post1 - 2024.01.22
- fix
    - fix symlink paths in command `ls` and `ll`

## 3.0.0 - 2024.01.22
- breaking change
    - python3.6 and python3.7 is no longer supported
- chore
    - support python3.12
- perf
    - command `ls` and `ll` support symlink files

## 2.2.10.post1 - 2024.01.04
- fix
    - fix callback in smart_copy 
    - sync command show error log correctly 

## 2.2.10 - 2023.12.12
- feat
    - support some new environments for config

## 2.2.9.post5 - 2023.11.26
- fix
    - add connect errors to retry list

## 2.2.9.post4 - 2023.11.17
- fix
    - The file object returned by `sftp_open` supports the `name` property.

## 2.2.9.post3 - 2023.11.09
- fix
    - Reduce unnecessary requests in the s3 scan.

## 2.2.9.post2 - 2023.11.08
- fix
    - fix the issue where `s3_upload` and `s3_download` are not retrying correctly.

## 2.2.9.post1 - 2023.11.02
- fix
    - fix `is_symlink` in `StatResult` from scan funcs

## 2.2.9 - 2023.10.31
- feat
    - cli support `ll` command
- perf
    - optimize error message of scan funcs
    - when dst in cli `mv` and `cp` is endswith `/`, will put file into the dst dir even if it doesn't exist
- fix
    - fix sync when empty dir
    - fix the return value of the callback for smart_copy when the path is sftp


## 2.2.8.post2 - 2023.10.25
- fix
    - fix sync when empty dir

## 2.2.8.post1 - 2023.10.20
- fix
    - fix sftp custom port not working error
    - fix http retry error when upload file

## 2.2.8 - 2023.10.17
- feat
    - support hdfs protocol
- fix
    - fix `megfile config` command when config file's parent dir not exists

## 2.2.7 - 2023.10.08
- fix
    - exit 1 when cli had error
- feat
    - cli add `config` command
    - cli support `--debug` parameter

## 2.2.6 - 2023.09.22
- fix
    - fix s3 client cache with profile name
    - fix s3 error info of endpoint url in s3 open 
- perf
    - optimize concurrent SFTP connections
    - optimize ls command with glob path
    - optimize sync command
    - add retry error 

## 2.2.5.post1 - 2023.09.19
- fix
    - fix s3 error info of endpoint url
    - fix `s3_open` when s3 path with custom profile name
    - fix `SmartPath` extract protocol when path is inherited from `PurePath`

## 2.2.5 - 2023.09.15
- perf
    - Increase `connect_timeout` config in s3
    - perf http open when web api support `Accept-Range` but not bigger than block size.
    - add retry for more errors
- fix
    - fix `SftpPath.parts`
    - fix s3 `ProfileNotFound` error when profile_name not in the config file

## 2.2.4.post1 - 2023.09.04
- fix
    - fix sftp readlink

## 2.2.4 - 2023.09.04
- perf
    - perf prefetch reader
    - setup s3 connect timeout
- fix
    - prevent http Range header out-of-range in http prefetch reader

## 2.2.3 - 2023.08.25
- feat
    - add `force` param in sync methods for copy file forcible
    - add `-f` / `--force` in `refile sync`
    - check same file in copy, and raise `SameFileError`
- perf
    - Set the timeout for SSH connections.

## 2.2.2 - 2023.08.18
- fix
    - fix `s3_access` write permission's check
- feat
    - support `AWS_S3_ADDRESSING_STYLE` env for setting s3 addressing style
- perf
    - perf some s3 api

## 2.2.1.post1 - 2023.08.14
- fix
    - remove unuseful print
    - fix smart copy from http to local
    - support all s3 other config for s3 profile mode

## 2.2.1 - 2023.08.07
- fix
    - fix tqdm unit divisor to `1024`
- feat
    - all open func support `encoding` and `errors` parameters
    - add `HttpPrefetchReader` for perf http open

## 2.2.0.post1 - 2023.08.03
- fix
    - change retry log leval to info
    - fix `megfile head` command error from http path
    - fix retry not work in prefetch_reader
    - fix upload and download when local file path with protocol, like `file:///data/test.txt`

## 2.2.0 - 2023.08.01
- breaking change
    - sftp path protocol change for supporting relative path
        - new protocol:
            ‒ sftp://[username[:password]@]hostname[:port]//absolute_file_path
            ‒ sftp://[username[:password]@]hostname[:port]/relative_file_path
- feat
    - cli
        - Add `megfile to` command, can write content from stdin to a file
        - Add `megfile head` and `megfile tail` command
    - Add http and stdio methods in `__init__.py`, now you can from megfile import them

## 2.1.4 - 2023.07.21
- feat
    - add `SmartCache`, and `smart_cache` support more protocol

## 2.1.3.post1 - 2023.07.13
- fix
    - fix the cleanup behavior of ThreadLocal after forking

## 2.1.3 - 2023.07.11
- feat
    - add `http_exists`

## 2.1.2 - 2023.07.07
- feat
    - `sync` command with `-g` support sync files concurrently
    - `sync` command add `-w` / `--worker` for concurrent worker's count, default 8
- fix
    - fix sftp error when mkdir concurrently
    - fix `sftp_download` and `sftp_upload`'s `callback` parameter

## 2.1.1.post2 - 2023.07.07
- fix
    - fix sftp client error when multi threads
    - fix `HttpPath` method's parameter

## 2.1.1.post1 - 2023.07.04
- fix
    - fix dst_path check in SftpPath's methods

## 2.1.1 - 2023.07.03
- fix
    - fix `ls -r` not display directories
    - fix `SftpPath.cwd`
    - fix sftp exec command method's return data

## 2.1.0 - 2023.06.26
- feat
    - `smart_sync` will raise `IsADirectoryError` when src_path is a file and dst_path is a directory
- fix
    - fix `sftp_upload`, `sftp_download`, `sftp_copy` path check, when path is not sftp or is dir, will raise error
    - `sftp_copy` makedir if `dst_path`'s dir not exist

## 2.0.7 - 2023.06.16
- perf
    - retry ConnectionError in sftp retry

## 2.0.6.post1 - 2023.06.16
- fix
    - fix sftp retry bug when catch EOFError 
    - fix the bug from new `urlsplit` in py3.11.4
    - fix the path list's order returned by fs glob, now return path list in ascending alphabetical order

## 2.0.6 - 2023.06.13
- fix
    - fix sftp connect timeout after long time
- perf
    - `smart_sync` and other sync methods will ignore same files
    - `smart_sync` will raise `FileNotFound` error when src_path is not exist

## 2.0.5.post1 - 2023.05.11
- fix
    - fix `SftpPath.rename` error log

## 2.0.5 - 2023.05.11
- feat
    - support python 3.11
- perf
    - cli support s3 log
- fix
    - fix `is_dir` and `is_file` of `SftpPath` when file not found

## 2.0.4 - 2023.04.12
- feat
    - s3 path support custom profile name, like `s3[+profile_name]://bucket/key`
    - remove `smart-open` from requirements
    - `smart_sync` support `map_func` parameter for concurrent
    - add `smart_concat`
- perf
    - reduce the number of `s3_open`'s requests

## 2.0.3 - 2023.03.22
- feat
    - add smart_lstat
    - smart_scandir support ‘with’ operate
- fix
    - fix smart_sync error when file name in dir is empty str
    - fix stat properties default value
    - fix smart_load_content when path is not fs or s3

## 2.0.2 - 2023.03.13
- support s3 endpoint env: AWS_ENDPOINT

## 2.0.1 - 2023.03.01
- cli 
    - `megfile ls` support glob path
    - `megfile cp`, `megfile mv` and `megfile sync` support `-g`, `--progress-bar`
    - perf err output
    - `megfile sync` support glob path
- close ssh connection before process exit

## 2.0.0 - 2023.02.10
- path classes align with `pathlib.Path`
    - methods(`glob`, `iglob`, `glob_stat`, `resolve`, `home`, `cwd`, `readlink`) in all path classes return path object
    - methods(`glob`, `iglob`, `glob_stat`) in all path classes add `pattern` parameter. Functions(like `smart_glob`, `s3_glob`) not change.
    - `relative_to`'s parameter `other` in all path classes change to `*other`
    - `FSPath.parts` align with `pathlib.Path.parts`, return value `parts[0]` will not be `file://` any more.
    - `mkdir` in all path classes add parameters(`mode=0o777`, `parents=False`), Functions(like `smart_makedirs`) not change.
- change `s3_symlink`, `S3Path.symlink`, `s3_rename`, `S3Path.rename` parameter name, change `src_url`, `dst_url` to `src_path`, `dst_path`
- change `fs_stat`, `FSPath.stat`, `s3_stat`, `S3Path.stat` parameter name, change `followlinks` to `follow_symlinks`
- `FileEntry` add method `inode`
- `StatResult` add properties(`st_mode`, `st_ino`, `st_dev`, `st_nlink`, `st_uid`, `st_gid`, `st_size`, `st_atime`, `st_mtime`, `st_ctime`, `st_atime_ns`, `st_mtime_ns`, `st_ctime_ns`)
- support sftp protocol

## 1.0.2 - 2022.09.22
- remove `smart_getmd5_by_paths` method
- retry when catch `botocore.exceptions.ResponseStreamingError`
- remove `followlinks` parameter in rename, move, remove; make behavior same as standard library
- fix `smart_rename` bug, when rename file cross platform or device

## 1.0.1 - 2022.08.04
- fix open mode with + in different order
- sort `smart_getmd5_by_paths` parameter paths

## 1.0.0 - 2022.07.25
- refactor code
- add `smart_getmd5_by_paths`
- change of symlink's parameters position

## 0.1.2 - 2022.04.26
- handle s3 remove file errors
- support s3 symlink

## 0.1.1 - 2022.01.14
- fix smart api bug

## 0.1.0 - 2022.01.14

- update get_md5, s3 use etag and support dir
- fix py35 test about moto
- add fs symlink support
- support python 3.10

## 0.0.11 - 2021.12.08

- `smart_open` support read and write pipe

## 0.0.10 - 2021.11.29

- add info log about environ OSS_ENDPOINT and oss config file
- `smart_getsize` and `smart_getmtime` support http
- update cli cp and mv, make them like cp and mv in linux
- fix sed warning in macOS
- add some test code
- add error code callback to _patch_make_request
- Generate cache_path automatically

## 0.0.9 - 2021.10.11

- `megfile.s3` retries when server returns 500 - 503
- remove `megfile.lib.fakefs`

## 0.0.8 - 2021.09.15

- `megfile.s3.s3_memory_open` support ab / rb+ / wb+ / ab+ mode
- `megfile.s3.s3_open` support ab / rb+ / wb+ / ab+ mode (by using s3_memory_open)
- Speed up `s3_glob`
- Accept `s3.endpoint_url` in aws config file

## 0.0.7 - 2021.09.06

- __[Breaking]__ Rename `megfile.interfaces.MegfilePathLike` to `megfile.interfaces.PathLike`
- Fix ungloblize

## 0.0.6 - 2021.09.01

- __[Breaking]__ Rename `megfile.s3.MEGFILE_MD5_HEADER` to `megfile.s3.content_md5_header`
- __[Breaking]__ Remove `megfile.lib.get_image_size`, `megfile.smart.smart_load_image_metadata` and `megfile.smart.IMAGE_EXTNAMES`

## 0.0.5 - 2021.08.31

- Refactor `process_local` / `thread_local`, remove dependency on  `multiprocessing.utils.register_after_fork`

## 0.0.4 - 2021.08.29

- Speed up `s3_glob`

## 0.0.3 - 2021.08.24

- First release of `megfile`
