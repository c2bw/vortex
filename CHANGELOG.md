# Changelog

Until 1.0, minor versions may change the API. Such changes are listed here.

## 0.1.11 (unreleased)

- **Fixed**: the text `__HIVE_DEFAULT_PARTITION__` in a column of `:partition_by` was read back as null, as its folder had the name that stands for a missing value. It now gets the folder `%5F_HIVE_DEFAULT_PARTITION__`, and `partitions:` of `Vortex.Dataset.open/2` no longer takes that text for a missing value. In datasets written before, the two cannot be told apart.

## 0.1.10 (2026-12-31)

- **Fixed**: batches of `Vortex.IPC` and `Vortex.Arrow` streams no longer carry the text of rows outside of the batch. A stream of 500,000 URLs in batches of 1,024 takes 17 MB with `Vortex.IPC` instead of 275. Small batches of a file written with `compression: :compact` no longer fail.
- **Fixed**: a session or VM with a small queue could answer `:busy` although a place in the queue was free, when a waiting request was just about to start.
- **Improved**: `Vortex.top/4` leaves out blocks and files whose statistics show that they hold none of the best rows. The latest 10 of 2 million rows in order of time take 3 ms instead of 14, and 3 instead of 165 with a second key. In remote files, blocks are left out from about 4 million rows: the latest 10 of 5 million read 0.1 MB instead of 25. For large files in no order, looking at the statistics can take a few milliseconds more, or up to a third more time with remote ones.
- **Improved**: `Vortex.top/4` by text or several keys looks for the best rows on all workers, about four times as fast. Over many files whose later ones hold better rows it is about six times as fast.
- **Improved**: `:count_distinct` in `Vortex.group_by/4` is two to five times faster with many different values, as all workers now add them.
- **Improved**: `Vortex.group_by/4` over many files with many groups is about two to three times faster by text or by several keys, as several threads now merge the groups of the files. By integers it gains less.
- **Improved**: `:first` and `:last` in `group_by/4` take the values of a batch together instead of one at a time. With thousands of groups they are two to fourteen times faster.
- **Improved**: `aggregate/3` skips the parts of a file in which no row can match a `where:` that all aggregates share, as `filter/2` does. For 1% of a sorted column this is fifteen times faster.
- **Improved**: `:min` and `:max` of text use all workers, and like `:count_distinct` in memory read only the dictionary of a column that has one. For few distinct texts both are more than ten times faster.
- **Improved**: `Vortex.Array.sort/2` sorts large tables on several threads. A million rows sort two to four times faster by numbers, and five times or more by text with many distinct values, UUIDs or wide decimals.
- **Changed**: `Vortex.Array.sort/2` returns the rows of tables of up to 16 columns in place instead of row numbers over the old order, so that aggregating, converting or writing them no longer gathers them each time, which is two to nine times faster. The result takes memory of its own, within a limit for columns that compress well. If you use only a few rows of it, sorting in dozens of processes at once can take longer than before.
- **Improved**: `Vortex.collect/2` and `Vortex.count/2` of a filter with a limit read few blocks first, and more only if those have too few matches. With early matches they are two to four times faster and read a tenth to a third of the bytes. If the limit is never reached, they can take a millisecond or two longer.
- **Improved**: `Vortex.stream!/2` and cursors read one block first and more as the consumer goes on. The first batch comes two to four times sooner, and a consumer that stops early reads far less.
- **Improved**: `Vortex.stream!/2` with a filter decodes its rows on all workers, and is 1.3 to 1.6 times faster. Its peak memory can be 10 to 30 MB higher.
- **Improved**: `Vortex.stream!/2` of a remote file with few or narrow columns has more requests on the way. With 30 ms per request, a column of 32 MB takes 0.3 seconds instead of 0.8.
- **Improved**: queries on an open file share the dictionaries and zone maps that they read, except for remote files without a cache. Reading single rows of a text column with many different values, or of a file with 1,000 columns, is three to four times faster. All open files together keep up to about 64 MiB for this, which `Vortex.Runtime.stats/0` shows as `:reader_bytes`.
- **Improved**: a filter such as `(day == ^a and x > 3) or (day == ^b and x > 5)` on a dataset skips the files of other days without opening them. With 500 files it takes 2 ms instead of 87.
- **Improved**: `Vortex.collect/2`, `Vortex.count/2` and `Vortex.stream!/2` of a dataset with a filter and a limit read more and more files at a time when the first is not enough. With a match in the last of 500 files, collecting takes a quarter of the time.
- **Improved**: `time_bucket` of timestamps with a time zone, UTC included, looks up the offset once for each time between two clock changes. Grouping a million rows of a file by hour takes 12 to 14 ms instead of 43 to 59 when they are in order.
- **Improved**: dates, times, timestamps and decimals are made natively, also inside rows and nested values. Rows with a date take a quarter of the time, and timestamps close to each other too. A `DateTime` far from those before it in its column takes more memory than before, about 35 words instead of 21.
- **Improved**: decimals are read from their buffer at once. With `structs: false`, columns of short decimals take a fifteenth of the time or less.
- **Improved**: `Vortex.Array.from_rows/2` without a `:schema` takes about half the time for plain values, and `from_list/2` and `from_columns/2` without a type take a fifth to a half of the time for lists, maps and decimals.
- **Improved**: writes with `:partition_by` decode each column once to split the rows, and finish and upload up to 8 files at once, unless the session or the VM has a queue of fewer than 16 places. 64 to 256 files on disk take about a sixth of the time, and 32 files to a store with 50 ms latency an eighth.
- **Changed**: files of a write with `:partition_by` that are uploaded at the same time may each take `:timeout` times their number, and `:request_timeout` of a storage client counts the time of such uploads only by their share. Uploads that hang take longer to fail. When a file fails, `details.remaining` may now also list files that come after it.
- **Added**: the option `:upload_concurrency` of writes to a store, such as `Vortex.Storage.write/4`, sets how many parts of a multipart upload are sent at once, 4 by default, which takes less than half of the time at 50 ms latency. An upload now holds up to 32 MiB in memory by default instead of 8, which `upload_buffer_bytes` reports.
- **Improved**: opening a remote file takes one request instead of two, or two instead of three with a large footer. Servers without ranges that count from the end still work.

## 0.1.9 (2026-12-27)

- **Improved**: `Vortex.group_by/4` by text or by several keys looks up the groups on all workers. With many groups it is two to four times faster on 8 workers.
- **Improved**: grouping skips keys that repeat within a batch, which makes it about twice as fast by several keys where equal ones lie close together, as in logs.
- **Improved**: `:count_distinct` of text reads each repeated value of a batch once. For a column with many equal values it is ten times faster.
- **Improved**: `group_by/4` with `:order_by` and `:limit` no longer puts all groups in order to return the first ones.
- **Improved**: `aggregate/3` and `group_by/4` read a column of integers once for sums and means of it plus or minus constants, such as `sum(x + 1)` and `sum(x + 2)`. Ninety such sums of a million rows take 5 ms instead of 165.
- **Improved**: `top/4` of a large file finds the rows by their keys before it reads their other columns, which is about twice as fast for wide tables. `:max_bytes` then counts only the rows that are returned, with their keys.
- **Improved**: `group_by/4` adds up rows with the same number as key on all workers when equal keys lie close together, and `:count_distinct` for each group skips values that repeat within a batch. Both are about twice as fast for such data.

## 0.1.8 (2026-12-26)

- **Fixed**: queries over a dataset took time that grew with the square of its files, such as 5 seconds for 3,650 small ones, which now take 0.3.
- **Fixed**: reading a column with long runs of the same UUID and of nulls took time that grew with the square of its rows, such as 10 seconds for 40,000.
- **Fixed**: maps inside rows and columns may have atom keys of any alphabet, such as `%{a: %{日: 1}}`. Keys with characters outside of Latin-1 gave an error below the top level.
- **Fixed**: a thread of the native library that ended just after giving back its memory could read memory that was already freed, and crash.
- **Improved**: UUIDs are converted to text natively, about 30 times faster.
- **Improved**: `Vortex.Array.to_rows/2` and `Vortex.stream_rows!/2` with `keys: :atoms` or `:atoms!` build each row once, and are more than twice as fast.
- **Improved**: `Vortex.Array.from_rows/2` without a `:schema` no longer turns the rows into columns first. It takes about a third less time with 5 columns, and a quarter of the time with 50.
- **Improved**: `Vortex.Array.from_rows/2` with `missing: nil` and no `:schema` infers the types of plain values natively. It takes 30 to 60% less time with 5 to 50 columns.
- **Improved**: maps and lists inside rows and columns are read by typed builders, as rows are. With a type given, they take a third to a seventeenth of the time.
- **Improved**: opening a folder as a dataset finds its files natively, three to four times faster with thousands of files.
- **Improved**: columns with many equal dates convert to `Date` about five times faster.
- **Improved**: timestamps are converted to `DateTime` and `NaiveDateTime` in 30 to 45% less time.

## 0.1.7 (2026-12-25)

- **Added**: `Vortex.Array.is_sorted/3` checks whether rows are in the order of some keys, and `Vortex.Array.search_sorted/3` finds where a value belongs in a sorted column.
- **Added**: `Vortex.Array.from_buffer/3` also builds text and bytes, from the values one after the other and their `:offsets`, as in Arrow.
- **Fixed**: reading a block in many small batches, such as with `batch_size: 1`, crashed the VM. So did slicing or filtering the result of the last slice or filter some hundreds of times. Such arrays no longer nest, and one that would nest too deeply is decoded or gives `:resource_limit`.
- **Fixed**: `Vortex.group_by/4` of a file by one integer key gave the groups in a varying order. They now come in the order in which they first appear, as documented.
- **Fixed**: on a busy machine, up to 100 MB of free native memory could stay with the library after its work was done. All of its threads now give theirs back.
- **Improved**: small batches of a cursor or `Vortex.stream!/2` decode a block once instead of once for each batch. With long text, 64 rows at a time took as many times longer as there were batches in a block.
- **Improved**: `Vortex.collect/2` of a range or limit keeps only its rows when they are a small part of a block, and `:max_bytes` counts only those. A range that covers most of a block is copied only if it is over the budget otherwise.
- **Improved**: writing columns of long text or bytes that hardly repeat no longer gets slower with their length. 21 MB of random Base64 text with 4,000 bytes a row is written at about 100 MB/s instead of 13. Such a column is written in blocks of about 6 MiB instead of 8,192 rows, so fewer rows are read together, and its file can be a few percent larger. Older versions read these files. With `compression: :compact`, files stay the same and are written faster.
- **Improved**: `Vortex.group_by/4` by text, or by several keys, is three to five times faster when there are few groups, as threads now number the keys of each batch. Peak memory can be 10 to 20 MB higher.
- **Improved**: long text of which some repeats is written three to ten times faster. If at least half of it repeats, the file can also be several times smaller, while reading a single row can take twice as long.
- **Improved**: `Vortex.aggregate/2` of a whole file takes counts, minimums and maximums from its footer if it has them exactly, without reading rows.
- **Improved**: `Vortex.Array.sort/2` returns rows that are in order already as they are, and merges tables that consist of a few sorted parts. Both are several times faster.
- **Improved**: `Vortex.Array.group_by/4` is two to three times faster by text or several keys, and dividing 64-bit integers by a constant, such as for windows of time, about four times.
- **Improved**: text columns that a file stores as dictionaries convert to Elixir terms two to three times faster.
- **Improved**: many calls of less than a millisecond each now also give their free memory back.

## 0.1.6 (2026-12-25)

- **Improved**: much of the native engine was reworked for speed and memory: reading, converting to and from Elixir terms, `Vortex.take/3`, `Vortex.top/4`, `Vortex.group_by/4`, distinct counts, sorting and writing. Distinct counts, grouping by columns with few values, and `Vortex.top/4` now also use several threads within a single file.
- **Added**: `Vortex.take/3` and `Vortex.Array.take/3` also accept positions as a range, such as `0..99//10`, or as a binary of unsigned 64-bit little-endian integers.
- **Changed**: `Vortex.Arrow.to_ipc_stream!/2` of a query puts up to 65,536 rows in a batch instead of 8,192, and reads two batches ahead. If wide rows now exceed `:max_bytes`, pass `batch_size: 8192`.

## 0.1.5 (2026-12-24)

- **Changed** Linux workers now share up to 32 MiB of freed buffers. In a write and grouping benchmark, median peak native memory fell from 251–261 MiB to 62–82 MiB. Some workloads with twelve concurrent callers were slower, including sorting and grouping.
- **Changed** On Linux, Vortex no longer requests transparent huge pages for new allocator arenas by default. The VM keeps its own policy. Set `MIMALLOC_ALLOW_THP=1` to restore those requests.
- **Added** Set `VORTEX_LOW_MEMORY=1` before starting the VM on Linux to shorten the allocator's purge delay to 18 ms. This can reduce memory use at the cost of more page faults.

## 0.1.4 (2026-12-23)

- **Fixed**: `Vortex.write/3` of a stream of rows could lose rows without an error. After every 10,000 rows, it took a row whose values are all lists for a batch of columns, so rows such as `%{tags: []}` there vanished, and others gave an error. Once a stream has given a row, all its maps are rows.
- **Fixed**: with `missing: nil`, a stream of rows may hold empty maps, as a list may. They raised an error.
- **Fixed**: opening a folder as a dataset took characters such as `*`, `?`, `[` and `{` in its name for a pattern. It found no files, or also those of other folders: `s*` read `sibling` too.
- **Fixed**: `:partitions` of `Vortex.Dataset.open/2` finds values whose folder names are encoded, such as `a:b`, and `nil`.
- **Fixed**: `Vortex.write/3` with a `:partition_by` column whose name starts with a dot wrote hidden folders, which opening the dataset left out.
- **Fixed**: more than about 30 conditions, given to `Vortex.filter/2` one after another or joined with `and` or `or`, failed with `:resource_limit`. About 250 comparisons now fit in one query, and the error says what the limit is.
- **Fixed**: tables with more than 1,024 columns could be read but not written, renamed or imported from Arrow. The limit is now 10,000 columns, and the error of a write names it.
- **Fixed**: `Vortex.Nx.to_batches!/2` without `:columns` failed for a query that selects or computes columns.
- **Fixed**: `Vortex.Explorer.stream_dataframes!/2` ignored its `:timeout`.
- **Changed**: a stream that gives a batch after rows always raises. It was accepted after exactly 10,000 rows, or a multiple of them.

## 0.1.3 (2026-12-22)

- **Changed**: `Vortex.top/4` over a dataset holds the best rows of all files instead of those of each. For the best 1,000 rows of 1,000 files, native memory for rows fell from 1.5 GB to 2 MB, and the time from 1.8 s to 0.5 s. `:max_bytes` now limits the whole result, before that of each file.
- **Changed**: the sum of a float column without any number, such as one of only NaNs, is `nil` as documented and as in `Vortex.aggregate/3`. It was `0.0`.
- **Changed**: `:timeout` covers a whole call, so a slow query that used to finish late may now return `:timeout`. Queries over datasets, and grouping and sorting, went on after their deadline while they merged and sorted, and could then return a result long after it. A stream gave each file that it went through the full `:timeout`, though it promises one per batch.
- **Fixed**: a slow file at the start of a dataset let the results of all others pile up in memory. Now at most twice `:concurrency` files are read ahead.
- **Fixed**: the sum of an integer or decimal column that fits its type no longer gives `:overflow` because a part of it does not, as in `[max, 1, -5]`.
- **Fixed**: the sum of a decimal column over a dataset could exceed 76 digits, which gives `:overflow` in one file. It now does so for both.
- **Fixed**: `:count_distinct`, and `:min`, `:max`, `:first` and `:last` of text, counted values that they no longer held, and could give `:resource_limit` far below the limit.
- **Fixed**: native memory goes back to the OS when there is no work. Before, the release did nothing in most cases, and the threads of the BEAM and of the library kept free memory for good. After sorting on 12 processes, 482 MB stayed; now 22 MB do. `Vortex.Array.to_columns/2` takes about 5% longer for it.
- **Improved**: `Vortex.take/3` of rows far apart in a large local file holds about a third less memory on machines with many CPUs, at the same speed.
- **Fixed**: `Vortex.Storage.list/3` failed with `:io` when any key under the prefix had an empty part, as `a//b.vortex` does, and dropped the last `/` of keys that stand for folders. It returns all keys as they are, and asks the server only for those with the prefix: listing `events/2026-01` went through all of `events/`.
- **Added**: guides on [compatibility](guides/compatibility.md), [errors](guides/errors.md) and [when to use Vortex](guides/choosing.md). The capability matrix names every public function and tells stable, preview and experimental ones apart. `Vortex.Kino` is now marked experimental.
- **Improved**: the error for an S3 key that cannot be used says what is wrong with it.
- **Improved**: sums and means of floats in `Vortex.aggregate/3` and `Vortex.group_by/4` are corrected for rounding, so how files divide the rows hardly changes them. They take up to 10% longer.

## 0.1.2 (2026-12-22)

- **Added**: `Vortex.Storage.delete/3` deletes one object from S3-compatible storage.
- **Fixed**: S3 keys are now used exactly as given. Before, the characters ``% ~ # * ? | \ ^ " ` < > [ ] { }`` were stored percent-encoded, so that listed keys with them could not be opened, nor could datasets partitioned by values such as `a:b`, and such objects of other programs were out of reach. An object that 0.1.0 or 0.1.1 wrote under such a key keeps its encoded name, for example `100%25.vortex` for `100%.vortex`: open it by the name that `Vortex.Storage.list/3` returns. Write affected partitioned datasets again, since their values would be read as `a%3Ab`.
- **Fixed**: on a busy machine, a call that passed its deadline could return `:cancelled`, which is not retryable, instead of `:timeout`.

## 0.1.1 (2026-12-21)

The API is the same as in 0.1.0.

- **Fixed**: installing from Hex now downloads the precompiled native library on supported platforms. The package of 0.1.0 lacked the checksums, and its release the libraries, so installing it compiled Rust for minutes and failed without Rust.
- **Changed**: a package never starts compiling Rust by itself. On other platforms, installing stops and says how to build from source with `VORTEX_BUILD_FROM_SOURCE=1`.
- **Fixed**: `config :rustler_precompiled, :force_build, vortex: true` builds from source, as the message of a failed download says.

## 0.1.0 (2026-12-21)

First release, built on Vortex 0.97.0 and Arrow Rust 60.2.0.

- **Reading**: `Vortex.read/2` with `:columns`, `:where` and `:limit`, `Vortex.take/3` by row number, and `Vortex.stream!/2` and `Vortex.Cursor` for results larger than memory. Reads have row, byte and time limits.
- **Queries**: `filter`, `select`, `with_columns`, `rename`, `limit` and `row_range`, with `count`, `sum`, `min` and `max`. `Vortex.top/4` returns the first rows in an order. `Vortex.group_by/4` groups rows by any columns, and `Vortex.aggregate/3` computes several results in one pass, including quantiles, distinct counts and standard deviations, each with its own condition if needed. `Vortex.expr/1` writes conditions and computations with Elixir's operators, including text, regular expressions, rounding, dates, time buckets and time zones; `Vortex.Expr` has the same as functions.
- **Tables in memory**: `Vortex.Array` filters, sorts, groups, appends and converts tables without leaving native code.
- **Writing**: `Vortex.write/3` accepts columns, rows, arrays, queries, datasets and streams of rows or batches. Types are inferred, also for nested, uneven and mixed values. Files appear complete or not at all, may carry metadata of your own, and can be split into folders with `:partition_by`. Compression and format edition are configurable.
- **Datasets**: `Vortex.Dataset` queries many files as one and reads several at a time, also under a `Vortex.Session`. `key=value` folders become columns, filters on them skip files, and files may lack columns.
- **Types**: integers, floats, strings, binaries, booleans, lists, structs, decimals, dates, times, timestamps, UUIDs and extension types. Dates, times and decimals use Elixir's structs.
- **Remote storage**: `Vortex.Storage` reads over HTTP and reads and writes S3-compatible storage, including Cloudflare R2 endpoints, with range requests, listing, multipart uploads and replaceable credentials.
- **Interoperability**: `Vortex.Arrow` (IPC files and streams), `Vortex.IPC`, `Vortex.Explorer`, `Vortex.Nx`, `Vortex.Kino` and `Table.Reader`.
- **Operations**: `Vortex.Session` limits concurrent work, `Vortex.Runtime` reports resource use, and `Vortex.Telemetry` lists the events.
- **Experimental**: `Vortex.Codec` and `Vortex.ArrowView`.
- **Precompiled libraries** for Linux x86-64 and arm64 (glibc 2.35 or later, or Alpine) and macOS on Apple silicon.
