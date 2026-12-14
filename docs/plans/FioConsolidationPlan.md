# FIO Consolidation & Command Modernisation Plan

**Status:** Implementation Plan  
**Owner:** FIO Consolidation Sub-agent  
**Parent Contract:** [`docs/plans/BenchmarkModernisationPlan.md`](BenchmarkModernisationPlan.md) (specifically C2, C3, and C4)  
**Related Plans:** [`docs/plans/RemoteExecutorPlan.md`](RemoteExecutorPlan.md), [`docs/plans/MultiNodePostProcessingPlan.md`](MultiNodePostProcessingPlan.md), [`docs/plans/ClientEndpointsPlan.md`](ClientEndpointsPlan.md)

---
> **Reconciliation notice.** [`BenchmarkModernisationPlan.md`](BenchmarkModernisationPlan.md) Section 4 (R1 to R17)
> is binding and overrides anything below that conflicts with it. Step numbers FIO1 to FIO7 below correspond to
> "Step 1" to "Step 7". The points that change this plan:
>
> - **Names (R1).** Use the `client_endpoints` names: `LibrbdClientEndpoints`, `RbdKernelClientEndpoints`,
>   `KvmBlockClientEndpoints`, `RawBlockClientEndpoints`, driver keys `librbd`, `rbd-kernel`, `kvm-block`,
>   `raw-block`. There is no `GenericEndpointsAdapter`, and the factory does not use `endpoint_driver` /
>   `kernel_rbd` style keys.
> - **Prefill (R2).** The benchmark owns prefill and runs it through `FioCommand`. Remove `prefill(options)` from the
>   `ClientEndpoints` diagram. The matrix row "Target strategy owns prefill" is superseded.
> - **One command class (R6).** `FioCommand` is the only fio command class. Do not create `EndpointFioCommand`;
>   reduce or delete `RbdFioCommand`. `Endpoint.kind` selects engine tokens from a table inside `FioCommand`.
> - **`Endpoint` fields (R5).** Add `size_mb` (agreed). `procs_per_endpoint` is rejected: it stays a command option.
> - **`getclass()` (R9).** `Fio.getclass()` returns the configured benchmark name, otherwise `cbt.py` initialises only
>   one of several FIO aliases and they share a run directory.
> - **`BENCHMARK_TYPE_MAP` (R12).** The statement in 4.7 that the map "already maps `fio`" is **wrong**. It maps
>   `rbdfio`, `librbdfio`, `kvmrbdfio` and `rawfio` only. See decision OQ-1 (directory name).
> - **Dependencies (R7).** FIO2 needs CE1a (types). FIO4 needs RE1 **to RE3**, because `Benchmark.dropcaches/cleandir`
>   and `Workloads.run()` still call pdsh until then.
> - **Workloads wiring (R11).** `Workloads` receives a target provider callable; see the master plan.
> - **Typing (R14).** Use the existing narrow `# type: ignore[no-untyped-call]` convention at calls into untyped
>   modules. FIO4 removes the FIO modules from the relaxed mypy override.
> - **Defaults (OQ-2, decided A).** Each legacy alias carries a small defaults profile so existing plans behave as
>   today; `benchmark: fio` gets the unified defaults; an explicit user value always wins. The matrix
>   recommendations of "unify everything" apply to the `fio` profile only, and every row that differs per alias must
>   name its alias profile value.
> - **Directory name (OQ-1, decided B).** `FioCommand.benchmark` returns `fio` for every FIO type. Post-processing
>   matching changes to exact or token matching and `fio` is added to `BENCHMARK_TYPE_MAP` (FIO6); the four legacy
>   keys stay so old archives resolve. Non-workloads configs run as one implicit workload named after the YAML
>   benchmark (OQ-7, decided A): `<id>/librbdfio.<host>/fio/numjobs-001/iodepth-000032/output.0`.
> - **Other decided items.** OQ-5: broadcast commands with host tokens are kept. OQ-4: created targets are removed
>   after a successful run only; see master plan C4.
> - **Block devices (R17).** Keep the legacy default but warn before any `mkfs` or raw write.
> - **`benchmark/fio.py` ownership (R13).** FIO4 is the only step that rewrites it.
>
> **Second review pass:** [`BenchmarkModernisationPlan.md`](BenchmarkModernisationPlan.md) Section 9 (P1 to P22) also
> binds this plan. Those that change it: P4 (`Fio.exists()` and lifecycle test for all five aliases), P10 (new step
> **FIO0**, golden capture of legacy command strings before any change; baseline tests migrated), P11 (strict JSON
> extraction, atomic write), P12 (signature changes listed, injected keys never written into `config`, `id-` hash
> unchanged), P13 (a non-workloads config runs as one implicit workload through `Workloads`; `_run_io_loop` and
> `_build_non_workload_options` are dropped; name is OQ-7), P14 (`fio_target_options(endpoint)`, no default pool or
> image names in the command layer), P16 (feature inventory table and `prefill`/`force_prefill`/`use_existing_volumes`
> semantics table), P19 (extra docs and files), P22 (stale names removed in 4.2, 4.9 and Steps 2 and 5). The class
> diagram in 4.1 and the code in 4.4 still use older method names (`get_endpoints()` and so on) and are superseded by
> C2 and P13. Steps 1 to 3 start immediately **except** Step 2, which needs CE1a and FIO0.



## 1. Executive Summary & Goals

CBT historically accumulated five separate benchmark modules for running the Flexible I/O tester (FIO):
1. [`benchmark/fio.py`](../../benchmark/fio.py) — Generic FIO consuming the legacy `client_endpoints` subsystem.
2. [`benchmark/librbdfio.py`](../../benchmark/librbdfio.py) — Direct RBD volume benchmarking over the `librbd` engine; only module with `workloads` support.
3. [`benchmark/rbdfio.py`](../../benchmark/rbdfio.py) — Kernel-mapped RBD images with XFS filesystems.
4. [`benchmark/kvmrbdfio.py`](../../benchmark/kvmrbdfio.py) — Pre-existing block devices (`/dev/vd*`) formatted with ext4 and file targets.
5. [`benchmark/rawfio.py`](../../benchmark/rawfio.py) — Raw block devices (`/dev/vd*`) without filesystems.

These five modules share over 90% of their command-line flags and lifecycle logic, but differ in target provisioning, job naming, parameter defaults, and directory layouts. Only `librbdfio` supports the modern `workloads` sweep framework, `total_iodepth` distribution, and JSON extraction; the other four duplicate command strings or write legacy non-standard directory trees that post-processing cannot parse.

### Core Architecture Objectives

1. **Consolidate to a Single Concrete Benchmark Class:** A unified [`Fio`](../../benchmark/fio.py) benchmark class (inheriting from [`Benchmark`](../../benchmark/benchmark.py)) drives all FIO executions. All target-specific provisioning, mounting, and teardown logic is delegated to the modernised, typed [`ClientEndpoints`](../../client_endpoints/client_endpoints.py) / [`Endpoint`](../../client_endpoints/client_endpoints.py) target layer ([Contract C2](BenchmarkModernisationPlan.md)).
2. **Single Command Construction Seam:** Exactly **one place** builds FIO command lines for both workloads and non-workloads execution paths: [`command/fio_command.py`](../../command/fio_command.py) and its endpoint-aware builder, mapping typed [`Endpoint.kind`](../../client_endpoints/client_endpoints.py) to FIO CLI tokens.
3. **100% Backward Compatibility for Legacy YAMLs:** Existing test plans specifying `benchmark: librbdfio`, `benchmark: rbdfio`, `benchmark: kvmrbdfio`, `benchmark: rawfio`, or `benchmark: fio` continue working without modification via factory configuration adapters in [`benchmarkfactory.py`](../../benchmarkfactory.py).
4. **Universal Workloads & `total_iodepth` Support:** Every FIO benchmark target gains full workloads parameter sweeping and shared [`iodepth.py`](../../iodepth.py) queue depth distribution.
5. **Canonical Output Directory Layout:** All runs adopt the canonical workloads directory layout:
   ```text
   {archive_dir}/results/{iteration}/id-{hash}/{workload_name}.{host}/{benchmark_type}/numjobs-{numjobs:03d}/[total_iodepth-{total_iodepth:06d}/]iodepth-{iodepth:06d}/
   ```
6. **Robust JSON Extraction for All Targets:** Standardise on streaming JSON extraction via `json.JSONDecoder.raw_decode()` across all targets, producing valid `json_output.<target_id>` files for multi-node post-processing.
7. **Strict Typing & Remote Boundary Isolation:** 100% mypy strict compliance, zero direct imports of `common.pdsh`, and full dependency injection of [`RemoteExecutor`](../../remote/remote_executor.py) ([Contract C1](BenchmarkModernisationPlan.md)).

---

## 2. Current-State Analysis & Call-Site Inventory

### 2.1 The Five Benchmark Modules

```
+----------------------------------------------------------------------------------------------------+
|                                    CBT FIO BENCHMARK MODULES                                       |
+-------------------+---------------------+--------------------+--------------------+----------------+
| Module            | Target Type         | Provisioning       | Workloads Support? | Output Layout  |
+-------------------+---------------------+--------------------+--------------------+----------------+
| benchmark/fio.py  | client_endpoints    | client_endpoints_  | No (flat loop)     | Flat archive   |
|                   | (dir or rbd)        | factory (untyped)  |                    | root           |
+-------------------+---------------------+--------------------+--------------------+----------------+
| librbdfio.py      | librbd / Ceph pool  | Inline mkimages(), | YES (only module   | Workloads deep |
|                   |                     | rmpool(), mkpool() | with workloads)    | or legacy deep |
+-------------------+---------------------+--------------------+--------------------+----------------+
| rbdfio.py         | Kernel RBD + XFS    | Inline rbd map,    | No (single run)    | Custom deep    |
|                   | mount on client     | mkfs.xfs, mount    |                    | (client_ra)    |
+-------------------+---------------------+--------------------+--------------------+----------------+
| kvmrbdfio.py      | /dev/vd* + ext4     | Inline mkfs.ext4,  | No (loop over devs)| Custom deep    |
|                   | + image files       | mount /srv/rbdfio  |                    | (client_ra)    |
+-------------------+---------------------+--------------------+--------------------+----------------+
| rawfio.py         | /dev/vd* raw device | None (uses raw     | No (loop over devs)| Custom deep    |
|                   | (no filesystem)     | block device)      |                    | (raw_ra)       |
+-------------------+---------------------+--------------------+--------------------+----------------+
```

#### Detailed Module Breakdown:

1. **[`benchmark/fio.py`](../../benchmark/fio.py):**
   - References `self.client_endpoints` string in config; calls `client_endpoints_factory.get(self.cluster, self.client_endpoints)`.
   - Inspects `endpoint_type` (`"directory"` vs `"rbd"`).
   - Generates ad-hoc CLI options inside `fio_command_extra(ep_num)` and `run_command(ep_num)`.
   - Uses `analyze()` which parses stdout looking for a `"Starting"` string sentinel to split JSON from human-readable text.
   - Does not integrate with `Workloads` or `total_iodepth`.
   - Flattens all outputs directly into `self.archive_dir`.

2. **[`benchmark/librbdfio.py`](../../benchmark/librbdfio.py):**
   - Directly manages Ceph pools and RBD images via `self.cluster.mkpool()`, `self.cluster.mkimage()`.
   - Supports `use_existing_volumes`, `volumes_per_client`, `procs_per_volume`, `vol_size`, `vol_object_size`, `data_pool_profile`, `pgs`, `wait_pgautoscaler_timeout`, `prefill` block, idle monitoring, and automated report generation (`Report`).
   - Checks `self._workloads.exist()`: if true, delegates execution to `self._workloads.run()`; if false, runs legacy `mkfiocmd()` loop.
   - Contains `_calculate_iodepth_per_volume` and `_calculate_iodepth_per_volume_from_total_iodepth`.
   - Parses output via `parse()` using regex `re.search("^{$", line)` and writes `json_output.<n>`.

3. **[`benchmark/rbdfio.py`](../../benchmark/rbdfio.py):**
   - Creates Ceph pool, creates RBD image, runs `sudo rbd map`, `sudo mkfs.xfs`, `sudo mount -t xfs` to mount on `self.cluster.mnt_dir`.
   - Manages client read-ahead via `/sys/block/rbd*/queue/read_ahead_kb`.
   - Encodes `time` and `ramp` as `str(config.get("time", None))` resulting in the literal string `"None"` passed to CLI flags if omitted.
   - Prefills with `size = self.vol_size * 0.9 / self.concurrent_procs`.
   - Generates custom directory paths including `osd_ra` and `client_ra`.
   - **Defect:** Does not extract JSON (`parse()` / `analyze()` not implemented).

4. **[`benchmark/kvmrbdfio.py`](../../benchmark/kvmrbdfio.py):**
   - Formats pre-existing `/dev/vd*` block devices with `mkfs.ext4`, mounts to `/srv/rbdfio-<fqdn>-<dev>`, and creates image files `fio<n>.img`.
   - Prefills with `-ioengine=sync --bs=4M`.
   - Defaults `time="300"`, `ramp="0"`.
   - Sets client read-ahead on `/sys/block/vd*`.
   - Teardown unmounts and deletes files in `/srv/*`.
   - **Defect:** No JSON extraction.

5. **[`benchmark/rawfio.py`](../../benchmark/rawfio.py):**
   - Targets raw `/dev/vd*` block devices directly.
   - Defaults `fio_out_format="json"`, `fio_cmd="sudo /usr/bin/fio"`.
   - Defaults `time="300"`, `ramp="0"`.
   - Prefills with `--bs={op_size}`.
   - **Defect:** No JSON extraction.

### 2.2 The Command Layer (`command/`)

- **[`command/fio_command.py`](../../command/fio_command.py):** Abstract base [`FioCommand`](../../command/fio_command.py) handling generic CLI flags (`--rw`, `--bs`, `--iodepth`, `--numjobs`, `--end_fsync`, `--runtime`, `--ramp_time`, `--rate_iops`, `--time_based`, `--norandommap`, `--sudo`, `--rwmixread`/`--rwmixwrite`, and logging redirects). Defines output directory formatting: `numjobs-NNN/[total_iodepth-TTTTTT/]iodepth-NNNNNN/output.{target_number}`.
- **[`command/rbd_fio_command.py`](../../command/rbd_fio_command.py):** Subclass [`RbdFioCommand`](../../command/rbd_fio_command.py) defining `--ioengine=rbd`, `--clientname=admin`, `--pool={pool}`, and `--rbdname={rbdname}`.
- **Missing in `main`:** There is no generic file/block device command subclass in `main` (though prototype had `LibaioFioCommand` and `EndpointFioCommand`).

### 2.3 The Workloads Layer (`workloads/`)

- **[`workloads/workloads.py`](../../workloads/workloads.py):** Iterates configured workloads and parameter matrices (`all_configs`), creates remote run directories, and executes commands via `pdsh`.
- **[`workloads/workload.py`](../../workloads/workload.py):** Dispatches to `RbdFioCommand` if `_parent_benchmark_type == "rbdfio"` or `ElbenchoCommand` if `"elbencho"`. Contains a duplicated copy of `_calculate_iodepth_per_target`.

### 2.4 Driving Layer: `benchmarkfactory.py` & `cbt.py`

- **[`benchmarkfactory.py`](../../benchmarkfactory.py):** Dispatches benchmark string to class dictionary (`'fio': Fio`, `'rbdfio': RbdFio`, `'kvmrbdfio': KvmRbdFio`, `'rawfio': RawFio`, `'librbdfio': LibrbdFio`).
- **[`cbt.py`](../../cbt.py):** Drives benchmark lifecycle across iterations:
  ```python
  benchmark.initialize()
  benchmark.initialize_endpoints()
  benchmark.prefill()
  benchmark.run()
  benchmark.cleanup()
  ```

---

## 3. Differences & Consolidation Matrix

Every difference across the five modules is classified below as:
- **(a) Functionally required by target type:** Must be preserved as a target strategy property.
- **(b) Bug or inconsistency to fix:** Unintended divergence or error to be corrected.
- **(c) Personal preference / default:** Historical default that can be unified cleanly.

| Parameter / Behaviour | `fio.py` | `librbdfio.py` | `rbdfio.py` | `kvmrbdfio.py` | `rawfio.py` | Classification | Recommended Unified Behaviour & Compat Impact |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`fio_out_format`** | `"json,normal"` | `config.get(..., "json,normal")` | None (normal) | None (normal) | `"json"` | **(b) Inconsistency** | **Unified: `"json,normal"`** across all targets. Emits human-readable stats to stdout and parseable JSON to output file. Enables post-processing for all 5 target types. |
| **`direct`** | `config.get("direct", 1)` | Hardcoded `1` | `config.get("direct", 1)` | Hardcoded `1` | `config.get("direct", 1)` | **(c) Preference** | **Unified: `direct=1` (O_DIRECT) by default**, overridable in YAML via `direct: 0`. RBD engine enforces `direct=1`. |
| **`end_fsync`** | `config.get("end_fsync", 0)` | `config.get("end_fsync", 0)` | `str(config.get("end_fsync", 0))` | Omitted | Omitted | **(c) Preference** | **Unified: `end_fsync=0` by default**, passed when specified in config or workload. |
| **`startdelay`** | Omitted | Omitted | Omitted | Supported | Supported | **(c) Feature Gap** | **Unified: Supported across all targets** via `startdelay: <sec>`. |
| **Size & 0.9 Factor** | `size: 4096` (MB); error says KB | `vol_size: 65536` (MB); no `--size` during run | `vol_size * 0.9` (MB) | `vol_size * 0.9` (MB) | `vol_size * 0.9` (MB) | **(a) Target constraint + (b) Bug** | **Unified: Units are MiB.** Targets expose capacity. Filesystem targets (XFS/ext4) default to 90% capacity to avoid ENOSPC. Raw block & RBD targets run full volume unless explicit `size` is set in config/workload. Fix typo in error message. |
| **Job / Target Naming** | ``ep/`hostname -f`-ep-proc`` | ``cbt-rbdfio-`fqdn`-file-P`` | ``mnt/cbt-kernelrbdfio-`hostname -s`/i`` | ``/srv/.../fio{i}.img`` | `/dev/vdb` | **(a) Target Required** | **Unified: Target strategy owns `--name` generation.** Backticks normalised to standard `` `hostname -f` `` (or host evaluation via RemoteExecutor). |
| **`sudo` Execution** | `"sudo " + cmd` | `if not no_sudo: sudo` | `"sudo " + cmd` | `"sudo " + cmd` | `"sudo " + fio_cmd` | **(b) Inconsistency** | **Unified: `sudo` by default**, disabled if `no_sudo: true`. Executed via `RemoteExecutor`. |
| **Command Path** | `cmd_path` (`/usr/bin/fio`) | `cmd_path` | `cmd_path` | `fio_cmd` | `fio_cmd` (`sudo /usr/bin/fio`) | **(b) Inconsistency** | **Unified: Standard `cmd_path`** from `Benchmark` base (default `/usr/bin/fio`). Supports `cmd_path_full` (wrappers/valgrind). |
| **`recovery_test` / `time_based`** | `blocking` / `background`; sets `--time_based` | `blocking` / `background`; sets `--time_based` | Callback only; sets `--time_based` | Callback only; sets `--time_based` | Callback only; sets `--time_based` | **(b) Inconsistency** | **Unified: Universal recovery handling.** Subscribes to cluster recovery events, appends `--time_based` during recovery, dispatches `blocking` or `background` callback cleanly. |
| **Logging Flags** | `logging: true` enables all 3 | `log_iops`, `log_bw`, `log_lat`, `log_avg_msec` | `log_iops`, `log_bw`, `log_lat`, `log_avg_msec` | `log_iops`, `log_bw`, `log_lat` | `log_iops`, `log_bw`, `log_lat` | **(b) Inconsistency** | **Unified: Granular logging flags.** `log_iops`, `log_bw`, `log_lat` default to `True`; `log_avg_msec` passed if configured. Redirects to `output.<target_id>_{iops,bw,lat}.log`. |
| **Ramp & Time Defaults** | `None` / `None` | `None` / `None` | `str(None)` (Bug!) | `"300"` / `"0"` | `"300"` / `"0"` | **(b) Bugs & defaults** | **Unified: `Optional[int] = None`.** If omitted, runs to volume size completion; if specified, passes `--runtime=<sec>` and `--ramp_time=<sec>`. Fixes `str(None)` bug. |
| **Output Directory Layout** | Flat `archive_dir` | Workloads or legacy deep | Deep `osd_ra/client_ra/...` | Deep `osd_ra/client_ra/...` | Deep `raw_ra/...` | **(b) Inconsistency** | **Unified: Canonical workloads layout** for both execution modes: `{base}/{workload_or_run}/{benchmark}/numjobs-N/[total_iodepth-T/]iodepth-N/`. |
| **Prefill Logic** | Custom `pdsh` loop, `size=4096`, `bs=4M` | Inline `prefill` dict (`4M`, `numjobs=1`), `force_prefill` | Single `pdsh`, `bs=4M`, `0.9` size | `ioengine=sync`, `bs=4M`, loop | `ioengine=libaio`, `bs=op_size`, loop | **(a) Target + (c) Preference** | **Unified: Target strategy owns prefill.** Standardised on `numjobs`, `bs` (default 4M), `--size`, honoring `prefill` / `force_prefill` / `use_existing_volumes`. |
| **JSON Extraction** | `analyze()` with `"Starting"` sentinel | `parse()` with `^{$` regex | None (Missing!) | None (Missing!) | None (Missing!) | **(b) Feature Gap** | **Unified: `parse_results()` on base FIO class** using robust streaming `JSONDecoder.raw_decode()` across all targets into `json_output.<target_id>`. |
| **`estimate_duration`** | `time + ramp` | `_workloads.estimate_duration()` or `time + ramp` | `int(str(time))` (Bug on None) | `int(time) + int(ramp)` | `int(time) + int(ramp)` | **(b) Inconsistency** | **Unified: Delegated to `Workloads.estimate_duration()`** if workloads exist, else `time + ramp` (safely handling `None`). |

---

## 4. Target Architecture & Design

### 4.1 High-Level Architecture & Relationships

```mermaid
classDiagram
    class Benchmark {
        +archive_dir: str
        +cluster: Cluster
        +config: dict
        +run_dir: str
        +_remote: RemoteExecutor
        +initialize()
        +run()
        +cleanup()
        +dropcaches()
    }

    class Fio {
        +endpoints: ClientEndpoints
        +cmd_path: str
        +mode: str
        +numjobs: int
        +iodepth: int
        +total_iodepth: Optional[int]
        +initialize()
        +initialize_endpoints()
        +prefill()
        +run()
        +cleanup()
        +parse_results()
        +_run_io_loop()
    }

    class ClientEndpoints {
        <<ABC>>
        +initialize()
        +get_endpoints() list[Endpoint]
        +get_endpoints_per_client() int
        +get_endpoint_size() int
        +teardown()
        +prefill(options)
    }

    class Endpoint {
        <<dataclass>>
        +kind: EndpointKind
        +identifier: str
        +path: Optional[str]
        +pool: Optional[str]
        +image: Optional[str]
        +device: Optional[str]
        +shell_token: str
    }

    class EndpointKind {
        <<enum>>
        RBD
        DIRECTORY
        BLOCK_DEVICE
        FILE
    }

    class FioCommand {
        +options: CliOptions
        +output_directory: str
        +get() str
        +_parse_options()
        +_generate_full_command()
        +build_for_endpoint(endpoint, options, ...)$
    }

    class Workloads {
        +_workloads: list[Workload]
        +run()
        +command_groups()
    }

    class Workload {
        +_commands: dict
        +get_commands_list()
    }

    Benchmark <|-- Fio
    Fio --> ClientEndpoints : uses target strategy
    ClientEndpoints --> Endpoint : provisions
    Endpoint --> EndpointKind : typed by
    Fio ..> FioCommand : creates for non-workloads
    Fio --> Workloads : delegates when workloads configured
    Workloads --> Workload : contains
    Workload ..> FioCommand : creates via factory
```

### 4.2 Satisfying Contract C2: `Endpoint` & Target Integration

In accordance with [Contract C2](BenchmarkModernisationPlan.md), the FIO benchmark no longer contains inline Ceph pool creation (`mkpool`), kernel RBD mapping (`rbd map`), filesystem formatting (`mkfs.xfs` / `mkfs.ext4`), or mount execution. These are encapsulated within `ClientEndpoints` drivers:

1. **`LibrbdClientEndpoints`:** Manages Ceph pool and RBD volume creation. Yields `Endpoint(kind=EndpointKind.RBD, identifier="cbt-librbd-node1-0", pool="cbt-librbdfio", image="cbt-rbdfio-node1-0")`.
2. **`RbdKernelClientEndpoints`:** Manages pool, RBD mapping, XFS formatting, and mounting on `cluster.mnt_dir`. Yields `Endpoint(kind=EndpointKind.DIRECTORY, identifier="cbt-kernelrbd-node1-0", path="/mnt/cbt/cbt-kernelrbdfio-node1")`.
3. **`KvmBlockClientEndpoints`:** Formats `/dev/vd*` with ext4 once (guarded, see master plan P1), mounts to `/srv/rbdfio-...`. Yields `n` `Endpoint(kind=EndpointKind.FILE, ...)` entries inside the mounted directory, as legacy `kvmrbdfio` did (master plan P21).
4. **`RawBlockClientEndpoints`:** Validates raw `/dev/vd*` devices. Yields `Endpoint(kind=EndpointKind.BLOCK_DEVICE, identifier="raw-block-0", device="/dev/vdb")`.
5. **Other drivers** (`s3`, `cephfs-fuse`, `cephfs-kernel`, `rbd-nbd`, etc.) are consumed through the factory directly. There is no adapter class (master plan R1).

### 4.3 Mapping `Endpoint.kind` to FIO Command Tokens

The single command builder maps `Endpoint.kind` to exact FIO arguments:

```python
# In command/fio_command.py
def _apply_endpoint_target_tokens(self, endpoint: Endpoint, target_index: int, procs_per_target: int) -> None:
    if endpoint.kind == EndpointKind.RBD:
        self._options["ioengine"] = "rbd"
        self._options["clientname"] = "admin"
        self._options["pool"] = endpoint.pool or "cbt-rbdfio"
        self._options["rbdname"] = endpoint.image or f"cbt-rbdfio-`hostname -f`-{target_index}"
        self._options["invalidate"] = "0"
        names = [f"{self._options['rbdname']}-{p}" for p in range(procs_per_target)]
        self._options["name"] = " ".join(names)

    elif endpoint.kind in (EndpointKind.DIRECTORY, EndpointKind.FILE):
        self._options["ioengine"] = self._raw_options.get("ioengine", "libaio")
        base_dir = endpoint.path or endpoint.identifier
        names = [f"{base_dir}/`hostname -f`-{target_index}-{p}.fio" for p in range(procs_per_target)]
        self._options["name"] = " ".join(names)

    elif endpoint.kind == EndpointKind.BLOCK_DEVICE:
        self._options["ioengine"] = self._raw_options.get("ioengine", "libaio")
        self._options["name"] = endpoint.device or endpoint.identifier
```

### 4.4 Single Command Construction Seam for Workloads and Non-Workloads

Both execution paths construct commands through [`FioCommand`](../../command/fio_command.py):

1. **Workloads Path:**
   `Workload._create_commands_from_options()` passes resolved parameter dictionaries and `Endpoint` objects to `FioCommand`. `Workloads.run()` executes the resulting commands.
2. **Non-Workloads Path:**
   [`Fio._run_io_loop()`](../../benchmark/fio.py) calls `FioCommand` directly for each target index:
   ```python
   for target_idx, endpoint in enumerate(self.endpoints.get_endpoints()):
       options = self._build_non_workload_options(target_idx, endpoint)
       cmd = FioCommand(options, workload_output_directory=self.run_dir)
       cmd.set_executable(self.cmd_path_full)
       commands.append(cmd.get())
   ```

### 4.5 Centralised Queue Depth Distribution (`iodepth.py`)

The queue depth calculation logic is extracted from `LibrbdFio` and `Workload` into a shared, dependency-free module [`iodepth.py`](../../iodepth.py):
- `get_iodepth_key(keys: list[str]) -> str`: Returns `"total_iodepth"` if present, else `"iodepth"`.
- `calculate_iodepth_per_target(num_targets: int, iodepth: int, iodepth_key: str) -> dict[int, int]`: Distributes queue depth across targets.
- `distribute_total_iodepth(num_targets: int, total_iodepth: int) -> dict[int, int]`:
  - If `total_iodepth < num_targets`, clamps active targets to `total_iodepth` (1 per target) and logs a warning.
  - Front-loads remainder across the first $R$ targets.

### 4.6 Legacy YAML Compatibility & Factory Aliases

To preserve complete backward compatibility for existing user test configurations:
In [`benchmarkfactory.py`](../../benchmarkfactory.py), legacy benchmark names instantiate [`Fio`](../../benchmark/fio.py) wrapped with appropriate default endpoint configurations:

```python
# benchmarkfactory.py
def _build_fio_benchmark(archive: str, cluster: Any, name: str, config: dict[str, Any]) -> Fio:
    config = config.copy()
    if name == "librbdfio":
        config.setdefault("endpoint_driver", "librbd")
        config.setdefault("benchmark_type", "rbdfio")
    elif name == "rbdfio":
        config.setdefault("endpoint_driver", "kernel_rbd")
        config.setdefault("benchmark_type", "rbdfio")
    elif name == "kvmrbdfio":
        config.setdefault("endpoint_driver", "kvm_block")
        config.setdefault("benchmark_type", "rbdfio")
    elif name == "rawfio":
        config.setdefault("endpoint_driver", "raw_block")
        config.setdefault("benchmark_type", "rbdfio")
    elif name == "fio":
        config.setdefault("endpoint_driver", "generic")
        config.setdefault("benchmark_type", "fio")
    return Fio(archive, cluster, config)
```

### 4.7 Post-Processing Compatibility & Directory Layout

1. **Canonical Output Directory:**
   ```text
   <archive>/results/00000000/id-<hash>/<workload_or_mode>.<host>/rbdfio/numjobs-001/total_iodepth-000016/iodepth-000016/
       ├── json_output.0
       ├── output.0
       ├── output.0_iops.1.log
       ├── output.0_bw.1.log
       ├── output.0_lat.1.log
       └── collectl/
   ```
2. **`BENCHMARK_TYPE_MAP`:**
   [`post_processing/run_results/run_result_factory.py`](../../post_processing/run_results/run_result_factory.py) already maps `"rbdfio": RBDFIO` and `"fio": RBDFIO`. Standardising directory output ensures all consolidated runs cleanly produce hockey-stick and time-series reports.
3. **JSON Extraction:**
   [`Fio.parse_results()`](../../benchmark/fio.py) runs across the archive directory after `sync_files`, decoding JSON blocks from `output.<target_id>` files into `json_output.<target_id>`.

### 4.8 Architectural Justification (Deep-Module & AI Navigability)

This design is chosen on its own technical merits, not solely to align with a future hierarchical benchmark rewrite:
- **High Interface Depth:** The `Fio` benchmark class presents a simple lifecycle interface (`initialize`, `prefill`, `run`, `cleanup`) while hiding hundreds of lines of transport fanout, JSON decoding, and queue distribution.
- **Seam Separation:** Storage target provisioning (Ceph/OS/Mounts) is isolated from benchmark execution (FIO flags and I/O monitoring).
- **Testability:** Unit tests can test `FioCommand` generation as pure functions with zero remote mocks, and test `Fio` lifecycle by mocking only `ClientEndpoints` and `RemoteExecutor`.

### 4.9 File Add / Move / Delete List for `STRUCTURE.md`

#### Added Files:
- [`iodepth.py`](../../iodepth.py) — Centralised queue depth distribution and key resolution.
- [`tests/test_iodepth.py`](../../tests/test_iodepth.py) — Unit tests for `iodepth.py`.
- [`tests/test_fio_command_generation.py`](../../tests/test_fio_command_generation.py) — Golden-string tests for `FioCommand` (one file for command construction, see P10).
- [`tests/test_fio_benchmark.py`](../../tests/test_fio_benchmark.py) — Lifecycle tests for the consolidated `Fio` class (init, run, `exists()`, prefill, cleanup).
- `tests/fixtures/fio_golden/` — Legacy fio command strings captured by FIO0 before any change.
- [`docs/plans/FioConsolidationPlan.md`](FioConsolidationPlan.md) — This document.

#### Modified Files:
- [`benchmark/fio.py`](../../benchmark/fio.py) — Consolidated `Fio` benchmark class replacing all 5 variants.
- [`command/fio_command.py`](../../command/fio_command.py) — Updated options parsing, logging setup, and output path generator.
- [`command/rbd_fio_command.py`](../../command/rbd_fio_command.py) — Removed once `FioCommand` covers it (master plan R6); `fio_target_options()` lives in `command/fio_command.py` (P14).
- Also modified (master plan P19): `docs/ARCHITECTURE.md`, `docs/Workloads.md`, `docs/ForcePrefill.md`, `docs/TestPlanSchema.md`, the FIO example YAML files, `post_processing/run_results/run_result_factory.py` and `tests/test_run_result_factory.py` (OQ-1), `pyproject.toml` (mypy override), `tools/baseline.json` and `tools/serialise_benchmark.py` (P10), `cbt_types.py` (target provider alias, P14).
- [`workloads/workload.py`](../../workloads/workload.py) — Updated to use `iodepth.py` and consolidated command builder.
- [`benchmarkfactory.py`](../../benchmarkfactory.py) — Added configuration adapters routing legacy FIO names to `Fio`.
- [`STRUCTURE.md`](../../STRUCTURE.md) — Updated FIO benchmark and command mappings.

#### Deleted / Deprecated Files (Phase 2):
- [`benchmark/librbdfio.py`](../../benchmark/librbdfio.py) — Replaced by `Fio` (routed via factory).
- [`benchmark/rbdfio.py`](../../benchmark/rbdfio.py) — Replaced by `Fio` (routed via factory).
- [`benchmark/kvmrbdfio.py`](../../benchmark/kvmrbdfio.py) — Replaced by `Fio` (routed via factory).
- [`benchmark/rawfio.py`](../../benchmark/rawfio.py) — Replaced by `Fio` (routed via factory).

---

## 5. Ordered Migration Steps & Test-Backed Acceptance Criteria

```mermaid
graph TD
    S1[Step 1: Extract iodepth.py & Tests] --> S2[Step 2: Unified FioCommand & Endpoint Builder]
    S2 --> S3[Step 3: Robust JSON Decoder Extraction]
    S3 --> S4[Step 4: Consolidated Fio Benchmark Class]
    S4 --> S5[Step 5: Factory Wiring & Legacy Adapters]
    S5 --> S6[Step 6: Workloads Full Integration & Test Suite]
    S6 --> S7[Step 7: Deprecate Legacy FIO Modules & Cleanup]
```

### Dependency Analysis

- **Steps 1, 2, and 3 (Command & Helpers):** Completely unblocked; can start **immediately** on `main`.
- **Step 4 (Consolidated Fio Benchmark):** Requires RemoteExecutor RE1 to RE3 ([Contract C1](RemoteExecutorPlan.md)) and typed `ClientEndpoints` / `Endpoint` ([Contract C2](BenchmarkModernisationPlan.md)).
- **Steps 5, 6, and 7 (Wiring & Deprecation):** Follow Step 4.

---

### Step 1: Centralise Queue Depth Distribution in `iodepth.py`
- **Scope:**
  - Create [`iodepth.py`](../../iodepth.py) with `get_iodepth_key`, `calculate_iodepth_per_target`, and `distribute_total_iodepth`.
  - Update [`workloads/workload.py`](../../workloads/workload.py) and [`benchmark/librbdfio.py`](../../benchmark/librbdfio.py) to import from `iodepth.py`.
- **Test-Driven Acceptance Criteria ([`tests/test_iodepth.py`](../../tests/test_iodepth.py)):**
  - `get_iodepth_key(["total_iodepth", "iodepth"])` returns `"total_iodepth"`.
  - `get_iodepth_key(["iodepth"])` returns `"iodepth"`.
  - `calculate_iodepth_per_target(4, 16, "iodepth")` returns `{0: 16, 1: 16, 2: 16, 3: 16}`.
  - `calculate_iodepth_per_target(4, 16, "total_iodepth")` returns `{0: 4, 1: 4, 2: 4, 3: 4}`.
  - `calculate_iodepth_per_target(3, 10, "total_iodepth")` returns `{0: 4, 1: 3, 2: 3}` (remainder front-loaded).
  - `calculate_iodepth_per_target(5, 2, "total_iodepth")` clamps target count to 2, logs warning, returns `{0: 1, 1: 1}`.
  - Strict mypy passes with zero errors.

---

### Step 2: Unify Command Construction in `command/fio_command.py`
- **Scope:**
  - Enhance [`command/fio_command.py`](../../command/fio_command.py) to handle all unified CLI parameters: `startdelay`, `no_sudo`, `direct`, `end_fsync`, `norandommap`, `random_distribution`, `rate_iops`, `log_avg_msec`, and block-size precedence (`bssplit > bsrange > bs > op_size`).
  - Add `fio_target_options(endpoint) -> dict[str, str]` to [`command/fio_command.py`](../../command/fio_command.py), converting an `Endpoint` into string options (master plan P14). No new command class. It raises if `pool` or `image` is missing and never invents default names.
  - Prerequisite: **FIO0** (new) records the legacy prefill and run command strings for all five aliases as committed fixtures before any code changes (P10). Step 2 and Step 5 gate on parity with them.
- **Test-Driven Acceptance Criteria ([`tests/test_fio_command_generation.py`](../../tests/test_fio_command_generation.py)):**
  - Golden-string unit tests assert exact FIO CLI command generated for:
    - RBD endpoint: contains `--ioengine=rbd --clientname=admin --pool=... --rbdname=... --invalidate=0 --name=...`.
    - Directory / file endpoint: contains `--ioengine=libaio --name=/mnt/.../fio.0`.
    - Block device endpoint: contains `--ioengine=libaio --name=/dev/vdb`.
  - Asserts `--direct=1` is present unless `direct: 0` is passed.
  - Asserts output directory matches canonical format: `.../numjobs-001/total_iodepth-000016/iodepth-000016/output.0`.
  - Asserts `--write_iops_log`, `--write_bw_log`, `--write_lat_log` point to `output.0`.

---

### Step 3: Implement Robust JSON Extraction (`parse_results`)
- **Scope:**
  - Implement `parse_results(archive_dir: Path)` on base FIO class using Python's `json.JSONDecoder().raw_decode()` to extract JSON objects from mixed `output.*` files.
- **Test-Driven Acceptance Criteria ([`tests/test_fio_json_extraction.py`](../../tests/test_fio_json_extraction.py)):**
  - Parses mixed stdout containing leading banner text, `Starting 1 process`, JSON payload, and trailing status text; extracts only valid JSON to `json_output.0`.
  - Handles multi-job JSON outputs and gracefully logs warning without crashing if output file is empty or corrupted.

---

### Step 4: Implement Consolidated `Fio` Benchmark Class
- **Scope:**
  - Rewrite [`benchmark/fio.py`](../../benchmark/fio.py) as the single modern FIO benchmark class:
    - Injects `self._remote: RemoteExecutor` (Contract C1).
    - Accepts `ClientEndpoints` instance (Contract C2).
    - Implements universal `initialize()`, `initialize_endpoints()`, `prefill()`, `run()`, `cleanup()`, and `parse_results()`.
    - If `self._workloads.exist()`, delegates to `self._workloads.run()`; else runs `self._run_io_loop()`.
- **Test-Driven Acceptance Criteria ([`tests/test_fio_benchmark.py`](../../tests/test_fio_benchmark.py)):**
  - Mock remote boundary only (`RemoteExecutor.start_command` taking a `CommandSpec`, and `sync_files`).
  - Unit tests verify complete lifecycle for both workload and non-workload runs.
  - Verifies dropcaches, remote directory creation, cluster config snapshot, and historic ops retrieval.
  - Verifies recovery test subscription and clean interrupt on `recovery_callback`.

---

### Step 5: Update Factory & Legacy Benchmark Adapters
- **Scope:**
  - Update [`benchmarkfactory.py`](../../benchmarkfactory.py) to route `'fio'`, `'librbdfio'`, `'rbdfio'`, `'kvmrbdfio'`, and `'rawfio'` to `_build_fio_benchmark`.
- **Test-Driven Acceptance Criteria ([`tests/test_benchmark_factory.py`](../../tests/test_benchmark_factory.py)):**
  - `benchmarkfactory.get_object(..., "librbdfio", config)` returns an instantiated `Fio` object configured with `LibrbdClientEndpoints`.
  - `benchmarkfactory.get_object(..., "rbdfio", config)` returns `Fio` with `RbdKernelClientEndpoints`.
  - `benchmarkfactory.get_object(..., "rawfio", config)` returns `Fio` with `RawBlockClientEndpoints`.
  - The `id-<hash>` archive directory is unchanged for every existing YAML fixture (injected keys are never written into `config`, P12).
  - `get_object` called without a `benchmark` key still returns an object (`getclass()` fallback, R9).
  - All existing configuration dictionaries parse without raising `KeyError` or `ValueError`.

---

### Step 6: Multi-Node Post-Processing & End-to-End Parity Tests
- **Scope:**
  - Verify generated results from consolidated `Fio` integrate seamlessly with `post_processing/` multi-node aggregation.
- **Test-Driven Acceptance Criteria ([`tests/test_fio_post_processing_parity.py`](../../tests/test_fio_post_processing_parity.py)):**
  - Output files processed by `BaseFormatter` and `CommonOutputFormatter` produce identical hockey-stick curves and latency aggregations as legacy golden files.
  - Multi-node archives (`randwrite_4k.client1`, `randwrite_4k.client2`) aggregate cluster IOPS and weighted latencies across nodes correctly.

---

### Step 7: Deprecate Legacy Modules and Update Documentation
- **Scope:**
  - Remove `benchmark/librbdfio.py`, `benchmark/rbdfio.py`, `benchmark/kvmrbdfio.py`, and `benchmark/rawfio.py` (or reduce them to thin backward-compatibility stubs logging deprecation notices).
  - Update [`STRUCTURE.md`](../../STRUCTURE.md) and [`README.md`](../../README.md).

---

## 6. Risks, Performance & Rollback Strategy

1. **Risk: Legacy YAML Incompatibilities with Modern Endpoints:**
   - *Risk:* Legacy user YAMLs might use custom, unmapped keys (e.g. `vol_object_size`, `rbdadd_options`, `wait_pgautoscaler_timeout`).
   - *Mitigation:* The factory configuration adapter inspects all historical keys and forwards them into the target driver's options dict. A comprehensive test suite in `tests/test_fio_cli.py` asserts golden CLI parity for all 5 legacy benchmark YAML fixtures.
2. **Risk: Output Directory Path Mismatch Breaking Custom User Scripts:**
   - *Risk:* External scripts expecting legacy paths like `osd_ra-00000128/client_ra-00000128/...` will see the new canonical `numjobs-001/iodepth-000016/` path.
   - *Mitigation:* The canonical workloads layout has been CBT's documented standard since the workloads introduction; post-processing only supports this format. Release notes will explicitly document the path standardisation.
3. **Risk: Shell Backticks in Job Names:**
   - *Risk:* `` `hostname -f` `` embedded in `--name` strings could be prematurely evaluated locally if executor quoting changes.
   - *Mitigation:* Golden CLI tests in `test_fio_command_generation.py` validate that backticks are passed intact to the remote login shell. A command containing backticks must be built as `CommandSpec(text, shell=True)`: list form would quote them and stop the remote shell expanding them (RemoteExecutorPlan D5, R16).
4. **Rollback Strategy:**
   - The consolidation preserves the public `Benchmark` contract. If a regression occurs in a specific target driver, `benchmarkfactory.py` can be temporarily repointed to the legacy module while the target driver is fixed.

---

## 7. Contract Changes (C1–C3)

### 7.1 Contract Changes Requested for `BenchmarkModernisationPlan.md`

1. **C2 (`Endpoint` Dataclass):**
   - The `Endpoint` dataclass must include an explicit `size_mb: int` field so that FIO command builders can validate aggregate I/O size against target capacity and apply the 90% filesystem safety margin automatically.
   - `Endpoint` should include `procs_per_endpoint: int = 1` or allow the benchmark/workload to specify concurrency per endpoint.
2. **C3 (FIO Command Construction):**
   - Clarified that `FioCommand` supports `startdelay`, `no_sudo`, `direct`, `end_fsync`, and granular logging flags (`log_iops`, `log_bw`, `log_lat`, `log_avg_msec`).

---

## 8. Open Questions

### Question 1: Handling `bssplit` and `bsrange` in Consolidated FIO
- **Issue:** `fio.py` supported FIO's `--bssplit` and `--bsrange` options for variable block size distributions. However, CBT's post-processing report pipeline specifically reads `global_options['bs']` from the JSON output and fails or misplots if `bs` is missing.
- **Options:**
  - **(A) Retain support in `FioCommand` with a documented post-processing caveat (Recommended):** `FioCommand` accepts `bssplit`/`bsrange` and passes them to FIO. Documentation notes that post-processing reporting requires fixed `bs` (or `op_size`).
  - **(B) Remove `bssplit` and `bsrange` completely:** Simplifies options parsing, but breaks test plans relying on variable block size distributions for raw FIO testing.
  - **(C) Update post-processing to parse `bssplit`:** Out of scope for FIO consolidation; adds significant complexity to hockey-stick plotters.
- **Recommendation:** Option (A).

---

### Question 2: Idle Monitoring Sleep Standardisation
- **Issue:** `librbdfio.py` and `rbdfio.py` include an idle monitoring pause before test execution (`idle_monitor_sleep`, default 60s). `fio.py`, `kvmrbdfio.py`, and `rawfio.py` did not include this pause.
- **Options:**
  - **(A) Make idle monitoring configurable on consolidated `Fio`, default to 0s unless specified (Recommended):** If `idle_monitor_sleep` is set in config (e.g. `idle_monitor_sleep: 60`), execute idle monitoring; otherwise skip the 60s sleep to speed up test execution.
  - **(B) Always run 60s idle monitoring:** Forces a 1-minute delay on every FIO test run, even short functional tests.
  - **(C) Remove idle monitoring completely:** Removes capability to capture background cluster noise baseline.
- **Recommendation:** Option (A).

---

### Question 3: Legacy Block Device Auto-Discovery (`/dev/vd*`)
- **Issue:** `kvmrbdfio` and `rawfio` defaulted `block_devices: "/dev/vdb"`. If a cluster has multiple disks (`/dev/vdb, /dev/vdc`), should the modernised `RawBlockEndpoints` driver require an explicit list in YAML, or auto-detect available block devices?
- **Options:**
  - **(A) Require explicit `block_devices` list in YAML with default `"/dev/vdb"` (Recommended):** Explicit, predictable, and prevents accidental formatting or overwriting of unintended host disks.
  - **(B) Auto-detect all `/dev/vd*` devices on remote nodes:** Convenient for homogeneous VMs, but risky if root disk or data disks are misidentified.
- **Recommendation:** Option (A).

---

### Question 4: Client Read-Ahead Configuration (`client_ra`)
- **Issue:** `rbdfio`, `kvmrbdfio`, and `rawfio` had a `client_ra` config option that executed shell commands to set `/sys/block/.../queue/read_ahead_kb`.
- **Options:**
  - **(A) Move `set_client_read_ahead` to `ClientEndpoints.initialize()` / target driver (Recommended):** Target drivers that create block devices (kernel RBD, KVM block, raw block) set queue parameters during provisioning. The benchmark class remains unaware of `/sys` paths.
  - **(B) Keep `set_client_param` on the `Fio` benchmark class:** Violates target boundary separation and leaves filesystem/block device specifics in the benchmark.
- **Recommendation:** Option (A).
