# Elbencho S3 — running with CBT

This guide covers running the Elbencho S3 benchmark end-to-end via CBT; writing the test plan
YAML, executing the run, and verifying results. A ready-to-edit example YAML lives at
[`example/wip-elbencho/elbencho_ex.yaml`](../../example/wip-elbencho/elbencho_ex.yaml).

## Prerequisites

- `elbencho` installed on all client nodes
- A running Ceph RGW endpoint and an S3 user with read/write access
- An existing S3 bucket (or set `mkdirs: True` on the first write workload to create one)

## Test plan YAML

```yaml
cluster:
  user: 'cbt'
  head: 'mon1'
  clients: ['client1']
  osds: ['osd1', 'osd2', 'osd3']
  rgws: ['osd1', 'osd2', 'osd3']
  osds_per_node: 1
  conf_file: '/etc/ceph/ceph.conf'
  iterations: 1
  use_existing: True
  clusterid: 'ceph'
  tmp_dir: '/tmp/cbt'

benchmarks:
  elbencho:
    cmd_path: '/usr/local/bin/elbencho'
    auth:
      config: access_key=<your-access-key>;secret_key=<your-secret-key>;url=http://192.168.110.51:8000;retry=9

    workloads:
      write_small:
        s3_bucket: 'cbt-benchmark'
        mode: 'write'
        mkdirs: True
        threads: [1, 4]
        iodepth: [1, 4]
        blocksize: ['5m', '16m']
        size: '5g'
        num_objects: 100
        duration: 30

      read_small:
        s3_bucket: 'cbt-benchmark'
        mode: 'read'
        threads: [1, 4]
        iodepth: [1, 4]
        blocksize: ['5m', '16m']
        size: '5g'
        num_objects: 100
        duration: 30
```

Replace `<your-access-key>`, `<your-secret-key>`, and the RGW URL with your cluster's values.
Your RGW user should be setup already as a pre-requisite to this process. To get your username,
simply run `radosgw-admin user list`, and to see your access/secret key, run

```bash
radosgw-admin user info --uid="<username>"
```

### How `blocksize` and `size` control S3 uploads

In S3 mode, `blocksize` is the **multipart upload part size** and `size` is the **per-object
size**. Elbencho decides between single-PUT and multipart upload based on their relationship:

- `blocksize >= size` → **single PutObject** (one HTTP PUT per object, no part-size constraints)
- `blocksize < size` → **multipart upload** (each part = `blocksize` bytes, parts per object = `ceil(size / blocksize)`)

When using multipart upload, S3 requires each part (except the last) to be **at least 5 MB**.
If `blocksize` is smaller than 5 MB in a multipart scenario, RGW rejects the upload.

With the example config above (`blocksize: ['5m', '16m']`, `size: '5g'`):
- `5m` part size → `ceil(5g / 5m)` = **1024 parts per object** (multipart)
- `16m` part size → `ceil(5g / 16m)` = **320 parts per object** (multipart)

To test single-PUT performance, set `blocksize >= size` (e.g. `blocksize: '64m'`, `size: '64m'`).

**Read workloads must match write parameters.** Elbencho locates objects by the same
`blocksize` and `size` used at write time. A mismatch causes HTTP 416 (Range Not Satisfiable).

```yaml
# Single-PUT: one HTTP request per object, no multipart overhead
blocksize: ['64m']
size: '64m'

# Multipart: 320 parts per object
blocksize: ['16m']
size: '5g'

# Wrong — blocksize too small for multipart (< 5 MB minimum part size)
blocksize: ['4k']
size: '1m'

# Wrong — read doesn't match write
write_small:
  blocksize: ['5m']
  size: '5g'
read_small:
  blocksize: ['8m']   # ← 416, doesn't match write
  size: '10g'         # ← 416, doesn't match write

# Correct — read matches write exactly
write_small:
  blocksize: ['5m', '16m']
  size: '5g'
read_small:
  blocksize: ['5m', '16m']   # identical to write
  size: '5g'                 # identical to write
```

### Multi-bucket workloads and `total_iodepth`

To benchmark aggregate throughput across multiple S3 buckets while bounding overall queue depth, use `total_iodepth` alongside `num_buckets`:

- `total_iodepth` caps the aggregate IO depth across buckets and distributes it evenly across concurrent per-bucket processes (at least 1 depth per bucket).
- `iodepth` and `total_iodepth` are mutually exclusive.
- `num_buckets` is only used when `total_iodepth` is specified; otherwise a single bucket is used.
- When `total_iodepth < num_buckets`, active buckets are capped to `total_iodepth` so each bucket gets at least depth 1. The number of buckets that actually run — not `num_buckets` — is what decides the naming below, so a cap down to one bucket produces a plain single-bucket run.
- Each parallel per-bucket process targets its own suffixed bucket (`<s3_bucket>-<index>`), e.g. `cbt-benchmark-0`, `cbt-benchmark-1`. A run that ends up with a single bucket uses `<s3_bucket>` unsuffixed.
- Targets are namespaced per client using the client's FQDN (`s3://<bucket>/$(hostname -f)`), ensuring concurrent clients do not overwrite each other's keys.
- Each per-bucket process writes its own result files, suffixed with its bucket index (`json_output.0`, `json_output.1`, …), so parallel processes do not overwrite each other. A single-bucket run writes `json_output.0`.
- `total_iodepth` and `num_buckets` must be integers `>= 1`; a non-integer, `0` or a negative value is rejected at startup rather than failing part-way through a run.
- These rules apply to values set at the benchmark's top level as well as inside a workload, because a workload inherits every top-level key it does not set for itself. A top-level `iodepth` therefore clashes with a workload's `total_iodepth` in exactly the same way.
- A key written with no value (`total_iodepth:`) counts as not set at all — see [Options written with no value](../Workloads.md#options-written-with-no-value).

Example multi-bucket workload:

```yaml
write_multi_bucket:
  s3_bucket: 'cbt-benchmark'
  mode: 'write'
  mkdirs: True
  threads: [4]
  total_iodepth: [8, 16]
  num_buckets: 4
  blocksize: ['5m']
  size: '5g'
  num_objects: 100
  duration: 30
```

With `total_iodepth: [8, 16]` and `num_buckets: 4`:
- For `total_iodepth: 8`, CBT runs 4 concurrent elbencho processes per client with `--iodepth 2` targeting `cbt-benchmark-0` through `cbt-benchmark-3`.
- For `total_iodepth: 16`, CBT runs 4 concurrent processes with `--iodepth 4`.

## Running

```bash
PYTHONPATH=/cbt python3 cbt.py --archive /tmp/cbt-results example/wip-elbencho/elbencho_ex.yaml
```

CBT will:

1. Verify the elbencho binary is executable on all client nodes via parallel SSH
2. Expand each workload's list-valued params (`mode`, `blocksize`, `threads`, `iodepth`, `total_iodepth`) into the cartesian product of run cells through the shared Workloads pipeline. `blocksize` sets the multipart part size, `threads` sets the number of independent S3 client workers, and `iodepth` sets the number of concurrent async HTTP requests per thread.
3. Fan out one elbencho process per client node via parallel SSH for each run cell
4. Sync results back to the archive directory via `scp -r` when complete

The expected log output for each run cell looks like:

```
INFO  - Elbencho: running 1 command(s) → /tmp/cbt/00000000/Elbencho/osd_ra-00000000/write_small/elbencho/mode-write/blocksize-131072/numjobs-004/iodepth-000004
DEBUG - ssh [client1] exit=0
DEBUG - ssh [client1] stdout: OPERATION   RESULT TYPE  ...
=========== ================    ==========   =========
MKBUCKETS   Elapsed time     :        26ms        26ms
            Buckets/s        :          38          38
            Buckets total    :           1           1
---
WRITE       Elapsed time     :     16.248s     16.501s
            Objects/s        :          24          24
            Throughput MiB/s :         122         121
            Total MiB        :        1985        2000
            Objects total    :         395         400
---
INFO  - Elbencho: all workloads complete.
```

With 2 blocksizes × 2 thread values × 2 iodepth values × 2 workloads (write + read), this
configuration produces **16 run cells**.

Only the options listed in step 2 may be lists, because each run cell needs its own result directory. CBT rejects
at startup a list for any other option, such as `size`, `num_objects` or `duration`, whether it is set in a workload
or at the top level. It also rejects a `mode` list in which two modes run the same phase, such as `write` and
`readwrite`, because post-processing would add their results together. Use a separate workload for each value instead.

## Expected result files

Results follow the same workloads layout as fio, so CBT's post-processing can read them. Each client's results
are copied into the archive as `<workload>.<client>`. Below that, each run cell has its own directory:
`elbencho/mode-<mode>/blocksize-<bytes>/numjobs-<threads>/[total_iodepth-<N>/]iodepth-<NNNNNN>`. The `total_iodepth-<N>`
segment appears only when `total_iodepth` is used, so post-processing can recover the aggregate depth.

Each run cell writes two files per bucket process, suffixed with the bucket index:

- `json_output.<N>`: elbencho's `--jsonfile` results, read by post-processing
- `result.<N>.txt`: elbencho's human-readable `--resfile` results

```
/tmp/cbt-results/results/00000000/id-<hash>/
  write_small.client1/elbencho/mode-write/blocksize-5242880/numjobs-001/iodepth-000001/json_output.0
  write_small.client1/elbencho/mode-write/blocksize-5242880/numjobs-001/iodepth-000001/result.0.txt
  write_small.client1/elbencho/mode-write/blocksize-5242880/numjobs-001/iodepth-000004/json_output.0
  ...
  write_multi_bucket.client1/elbencho/mode-write/blocksize-5242880/numjobs-004/total_iodepth-8/iodepth-000002/json_output.0
  write_multi_bucket.client1/elbencho/mode-write/blocksize-5242880/numjobs-004/total_iodepth-8/iodepth-000002/json_output.1
  ...
  read_small.client1/elbencho/mode-read/blocksize-16777216/numjobs-004/iodepth-000004/json_output.0
```

CBT always passes `--lat --lathisto`, so the results include latency and its histogram. Elbencho appends one
JSON object per line, one for each phase it runs. A write workload with `mkdirs: True` therefore writes a
`MKBUCKETS` line followed by a `WRITE` line. Elbencho writes every value as a string. Here is a `WRITE` line,
formatted for readability and with the histogram shortened:

```json
{
  "phase_type": "WRITE",
  "phase_id": "1",
  "iso_start_date": "2026-12-15T10:01:02+0000",
  "config": {
    "path_type": "bucket", "paths": "1", "hosts": "0", "threads": "4",
    "file_size": "5368709120", "block_size": "5242880", "io_depth": "4", "version": "3.0-..."
  },
  "first_done": { "elapsed_time_ms": "29871", "iops": "61", "bytes/s": "319815680", "cpu%": "12" },
  "last_done": {
    "elapsed_time_ms": "30140",
    "entries/s": "0", "iops": "60", "bytes/s": "316669952",
    "entries": "4", "bytes": "9546235904",
    "cpu%": "12",
    "latency": {
      "IO": {
        "min_us": "51200", "avg_us": "265000", "max_us": "910000",
        "histogram": { "buckets": [ { "range": "262144-266240us", "count": "18" } ] }
      }
    }
  }
}
```

Post-processing CBT archives into the common format is described in
[Post-processing elbencho results](#post-processing-elbencho-results).

## Post-processing elbencho results

CBT does not format elbencho results while the benchmark runs. Run the formatter on the archive afterwards, as for
fio:

```bash
PYTHONPATH=/cbt python3 tools/fio_common_output_wrapper.py --archive /tmp/cbt-results
```

The formatter finds every `json_output.<N>` file and recognizes elbencho results from the `elbencho` directory
inside each `<workload>.<client>` directory. For each workload it writes one file per blocksize, thread count and
operation to `<workload>.<client>/visualisation/<blocksize>_<threads>_<operation>.json`. The operation is `write`
or `read`. A `readwrite` workload writes both files. Lines for other phases, such as `MKBUCKETS`, are skipped.
The formatter rejects a `json_output.<N>` file that holds two phases of the same type, because they ran one after
another and adding them together would overstate the results.

Each file holds one entry per iodepth. When a workload uses `total_iodepth`, the entry is keyed by `total_iodepth`
and the results of the parallel bucket processes are added together. The values come from elbencho's `last_done`
results:

| Common format field | elbencho source |
|---|---|
| `iops` | `iops` |
| `bandwidth_bytes` | `bytes/s` |
| `io_bytes` | `bytes` |
| `latency` | `latency.IO.avg_us`, in nanoseconds |
| `std_deviation` | estimated from the latency histogram, using the middle of each range, in nanoseconds |
| `total_ios` | sum of the latency histogram counts |
| `runtime_seconds` | `elapsed_time_ms` |
| `number_of_jobs` | `config.threads` |
| `cpu.elbencho` | `cpu%`, weighted by phase duration for a `readwrite` workload |

For example, the `write_small` workload from the [test plan](#test-plan-yaml) at `blocksize: 5m` and `threads: 4`
produces `write_small.client1/visualisation/5242880_4_write.json`:

```json
{
    "1": {
        "bandwidth_bytes": "89128960",
        "blocksize": "5242880",
        "cpu": {"elbencho": "6.00"},
        "io_bytes": "2684354560",
        "iops": "17.0",
        "latency": "235000000.0",
        "memory": {"elbencho": "0.00"},
        "number_of_jobs": "4",
        "runtime_seconds": "30.12",
        "std_deviation": "37738359.59544333",
        "total_ios": "512"
    },
    "4": {
        "bandwidth_bytes": "314572800",
        "blocksize": "5242880",
        "cpu": {"elbencho": "12.00"},
        "io_bytes": "9437184000",
        "iops": "60.0",
        "latency": "265000000.0",
        "memory": {"elbencho": "0.00"},
        "number_of_jobs": "4",
        "runtime_seconds": "30.14",
        "std_deviation": "32262723.286186226",
        "total_ios": "1800"
    },
    "benchmark": "elbencho",
    "latency_at_max_bandwidth": "265.0",
    "latency_at_max_iops": "265.0",
    "maximum_bandwidth": "314572800.0",
    "maximum_cpu_usage": "12.0",
    "maximum_iops": "60.0",
    "maximum_memory_usage": "0",
    "number_of_jobs": "4"
}
```

The formatter stops if a `WRITE` or `READ` line is missing a field it needs, or if a file has no `WRITE` or `READ`
line. The error names the field and the file. A phase that completed no IO gives all-zero results.

Limitations:

- Results from each client stay separate: `write_small.client1` and `write_small.client2` each get their own
  `visualisation` directory.
- elbencho results have no time-series data, so the time-series formatter skips them.
- elbencho reads `cpu%` for the whole host, so the values from parallel bucket processes are averaged, not added.
