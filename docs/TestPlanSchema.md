# Test plan schema

A CBT test plan is a YAML file passed to CBT on the command line. It is made up of a number of
top-level sections (keys with no indentation). Each section is described below.

## Overview

| Section               | Required | YAML type | Purpose                                                          |
|-----------------------|----------|-----------|------------------------------------------------------------------|
| `cluster`             | yes      | mapping   | The Ceph cluster, its nodes and where CBT stores its files       |
| `benchmarks`          | yes      | mapping   | The benchmarks to run, keyed by benchmark name                   |
| `client_endpoints`    | no       | mapping   | Named client endpoint definitions, referenced by `fio`/`hsbench` |
| `monitoring_profiles` | no       | mapping   | Monitoring tools to run during the benchmarks                    |
| `common`              | no       | mapping   | Settings for how CBT runs remote commands (e.g. `pdsh_cmd`)      |
| `report`              | no       | mapping   | Options for report generation (used by `librbdfio`)             |

CBT stops with an error if `cluster` or `benchmarks` is missing or empty, or if no `archive_dir` has
been set (either in `cluster` or with the command line `--archive` option).

Terminology used in this document:

* **single value**: a string, number or boolean, e.g. `time: 300`
* **list**: a YAML sequence, e.g. `op_size: [4096, 65536]`
* **mapping**: a set of `key: value` pairs, where the value may itself be a single value, list or mapping

A minimal test plan looks like this:

```yaml
cluster:
  user: ceph
  head: "ceph@head"
  clients: ["ceph@client"]
  osds: ["ceph@osd"]
  mons: ["ceph@mon"]
  osds_per_node: 1
  conf_file: /etc/ceph/ceph.conf
  archive_dir: /tmp/cbt/archive
  tmp_dir: /tmp/cbt
  pool_profiles:
    replicated:
      pg_size: 128
      pgp_size: 128
      replication: replicated

benchmarks:
  radosbench:
    op_size: [4194304, 4096]
    time: 300
    concurrent_ops: [128]
    pool_profile: replicated
```

### How the sections refer to each other

Sections link to each other by **name**. This example shows the three kinds of reference
(`[R]` marks a required section, `[O]` an optional one):

```yaml
cluster:                          # [R]
  osds: ["ceph@osd"]
  clients: ["ceph@client"]
  pool_profiles:
    replicated: {...}             # <-- named pool profile

client_endpoints:                 # [O]  only used by fio and hsbench
  fiotest:                        # <-- named endpoint
    pool_profile: replicated      # (1) refers to cluster.pool_profiles

benchmarks:                       # [R]
  fio:
    client_endpoints: fiotest     # (2) refers to client_endpoints
  radosbench:
    pool_profile: replicated      # (1) refers to cluster.pool_profiles

monitoring_profiles:              # [O]
  perf:
    nodes: [osds]                 # (3) refers to keys in cluster (osds, clients, mons, ...)
```

1. `pool_profile` (in a benchmark or an endpoint) names an entry in `cluster.pool_profiles`.
2. `client_endpoints` (in `fio` or `hsbench`) names an entry in the `client_endpoints` section.
3. `nodes` (in a monitoring profile) lists keys of the `cluster` section.

## `cluster`

The `cluster` section is a mapping that describes the Ceph cluster and the hosts CBT uses. Hosts are
written as `[user@]host[:port]`; if `user` is omitted the `cluster.user` value is used.

| Key             | Type                | Notes                                                                       |
|-----------------|---------------------|-----------------------------------------------------------------------------|
| `head`          | single value        | The node that starts the cluster                                            |
| `clients`       | list                | ssh-reachable hosts that have the benchmark executable installed            |
| `osds`          | list                | Nodes that each run at least one OSD process                                |
| `mons`          | list or mapping     | Monitor nodes. Needed when CBT creates the cluster (`use_existing: False`)  |
| `user`          | single value        | Default ssh user for hosts that do not specify one                          |
| `osds_per_node` | single value        | Number of OSDs on each node in `osds`                                       |
| `conf_file`     | single value        | Path to `ceph.conf` (default `/etc/ceph/ceph.conf`)                         |
| `archive_dir`   | single value        | Where results are written. **Required**, but may be set with `--archive`    |
| `tmp_dir`       | single value        | Scratch directory (default `/tmp/cbt.<pid>`)                                |
| `use_existing`  | boolean             | Use the running cluster rather than creating one                            |
| `clusterid`     | single value        | Name of the cluster                                                         |
| `pool_profiles` | mapping             | Named pool settings (`pg_size`, `pgp_size`, `replication`, ...) that benchmarks and client endpoints refer to by name |

The section accepts many further keys (for example paths to the Ceph executables such as
`ceph-osd_cmd`, `rados_cmd`, `rbd_cmd`; `erasure_profiles`; `cephfs_pools`). See
[`example-report_generation.yaml`](../example/example-report_generation.yaml) for a long example.

## `benchmarks`

The `benchmarks` section is a non-empty mapping. Each key is the **name** of a benchmark and its
value is a mapping of options for that benchmark:

```yaml
benchmarks:
  radosbench:          # benchmark name
    op_size: [4096]    # option
    time: 300          # option
```

Valid names are: `radosbench`, `fio`, `hsbench`, `rbdfio`, `kvmrbdfio`, `librbdfio`, `rawfio`,
`cosbench`, `cephtestrados`, `getput`, `elbencho` and `nullbench`.

Most options are passed through to the command line of the benchmark when it is run on the clients.
Which options are valid depends on the benchmark; see the benchmark's file in
[`benchmark/`](../benchmark/) and the examples in [`example/`](../example/).

### Workloads

For `librbdfio` and `elbencho`, a benchmark may also contain a `workloads` mapping. A workload is an
ordered set of tests; each workload has a free-form name and contains the options to override for
that test. See [Workloads](Workloads.md) for details and examples.

## `client_endpoints`

An optional mapping. Each key is the name of an endpoint definition, and its value describes how the
benchmark clients reach the cluster, for example the `driver` (`librbd`, `rbd-kernel`, `rbd-nbd`,
`rbd-fuse`, `rbd-tcmu`, `cephfs-kernel`, `cephfs-fuse`), `endpoints_per_client`, `endpoint_size` and
`pool_profile`.

An endpoint definition is used by a benchmark that names it with a `client_endpoints` option. Only
`fio` and `hsbench` use endpoints, and both fail with an error if the option is missing. The order
of the sections in the file does not matter.

```yaml
client_endpoints:
  fiotest:
    driver: librbd
    endpoints_per_client: 1
    endpoint_size: 524288
    pool_profile: replication

benchmarks:
  fio:
    client_endpoints: fiotest   # refers to the definition above
    ...
```

See [`example-client_endpoints.yaml`](../example/example-client_endpoints.yaml).

## `monitoring_profiles`

An optional mapping. Each key is the name of a monitoring tool and its value is a (possibly empty)
mapping of options. All the profiles listed run while the benchmarks run.

| Profile      | What it does                                                   |
|--------------|----------------------------------------------------------------|
| `collectl`   | System-wide CPU, memory, network and disk collection           |
| `perf`       | System-wide `perf` on each node                                |
| `osd_perf`   | One `perf` process per OSD PID                                 |
| `top`        | System-wide `top` on each node                                 |
| `osd_top`    | One `top` process per OSD PID                                  |
| `blktrace`   | Block-layer tracing of each OSD device                         |

Options available to a profile:

* `nodes`: list of `cluster` keys naming the hosts to monitor, e.g. `[osds, clients]`. The default is
  `[osds]`, except for `collectl` which defaults to `[clients, osds, mons, rgws]`.
* `args`: string of arguments for the monitoring tool.
* `pid_glob` (`osd_perf` and `osd_top`): pattern used to find OSD PID files in `cluster.pid_dir`.
  Adding `pid_glob` to `perf` or `top` switches it to the `osd_` variant, with a warning.
* `perf_cmd` / `top_cmd`: the executable to run instead of the default.

`collectl` is always run, even if `monitoring_profiles` is absent or does not list it. If
`collectl` is not installed, CBT skips it.

See [`example-monitoring.yaml`](../example/example-monitoring.yaml) for the placeholders usable in
`args` for each profile.

## `common`

An optional mapping that controls how CBT runs commands: `continue_on_error` (default `true`),
`pdsh_cmd`, `pdsh_ssh_args`, `pdcp_cmd` and `rpdcp_cmd`.

## `report`

An optional mapping of report-generation options (for example `force_refresh`, `create_pdf`,
`output_directory`, `results_file_root`). It is currently read by `librbdfio`. See
[`example-report_generation.yaml`](../example/example-report_generation.yaml).

## Examples

Complete test plans are in the [`example/`](../example/) directory.
