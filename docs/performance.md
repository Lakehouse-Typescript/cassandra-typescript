# Read performance

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use a partition key for targeted reads, a clustering range for a slice of a partition, and a secondary index for selective lookups across partitions. Use `page` or a driver's fetch size to bound the rows returned by each request.

## Local measurements

This run used Node.js 24.16.0 on Linux with 26,384 rows in memory. The table had 4,096 partitions of four rows each and one partition with 10,000 rows inserted out of order. Each column shows the median of three runs of the same workload. The earlier build used the original full-scan and offset paging paths.

| Operation | Earlier build | Updated build |
| --- | ---: | ---: |
| Read one row by primary key | 19.6 µs | 15.4 µs |
| Read three partitions with IN | 18.41 ms | 0.028 ms |
| Latest ten rows, first ordered read | 31.15 ms | 21.17 ms |
| Latest ten rows, repeated read | 23.54 ms | 0.021 ms |
| First ten rows of a clustering range, repeated read | 6.00 ms | 0.036 ms |
| First ten rows in token order, repeated read | 5.20 ms | 0.018 ms |
| Count all rows | 43.47 ms | 14.49 ms |
| Filter a tag across all partitions, 16 results | 19.32 ms | 20.07 ms |
| Read 10,000 rows in 20 driver pages | 424.11 ms | 30.34 ms |
| Update a tag on an existing row | 18.48 µs | 11.39 µs |

Building the tag index took 23.61 ms. The indexed lookup returned the same 16 matches in 0.067 ms. A tag matching 10,000 rows took 0.014 ms with `LIMIT 10`. Changing an indexed tag took 11.25 µs. The two update times were close enough that machine load and warm-up can account for the difference. Indexes use additional memory and each changed term requires maintenance.

## How reads work

- Complete keys and small combinations of `IN` values use direct map lookups. Large combinations use the stored keys to bound the search.
- The first ordered read sorts the relevant clustering keys or partition tokens. Later reads seek to the requested range and stop at the limit. New keys enter the sorted arrays in order. Inserting near the front of a large array can move many entries.
- A secondary index maps encoded terms to candidate partitions or rows. The engine checks current values, expiry and deletion timestamps before returning a match. Creation indexes existing data immediately. After a restart the first indexed query rebuilds these maps.
- Ordinary pages seek past the last returned key and check for another matching row. Grouping and global sorting across partitions use in-memory results and offset paging. Ungrouped queries that select only counts accumulate those counts during the scan.

## Reproduce the workload

Run `npm ci` and `npm run benchmark` from the repository root. The benchmark reports microseconds in JSON and checks the returned data. For the unindexed part alone, run `npm run benchmark -- --baseline` on the build you want to measure. This option skips the index section and uses the currently built engine.

Each embedded timing uses the median of five samples after warm-up. First ordered reads and index creation are timed once per process. The Node.js driver uses prepared statements on loopback, fetches 500 rows at a time and checks every row. Its timing is the median of three full traversals after one warm-up traversal.

For the comparison above, both builds ran alternately on the same logical CPU using `taskset -c 2` with the same benchmark script. Host load varied, especially during the third run. Use these figures to compare query shapes on this dataset. Disk-backed writes also include the cost of syncing the journal. Run the benchmark locally when evaluating changes for a particular machine.
