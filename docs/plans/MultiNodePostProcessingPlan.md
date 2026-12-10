# Implementation Plan: Multi-Node Post-Processing Support in CBT

> **Status:** Revised five times. **PR 1 and PR 2a are completed, validated and merged into `main`** (PR 1 in #397, commit `a995af1`; PR 2a in #405, commit `a3fa8aa`).
> - PR 1 delivered: Step 0 (characterisation tests), Step 1.4 (numerical guards for `sum_mean_values` and `RBDFIO._sum_io_details`), Step 3.2 (deterministic benchmark-type inference in `run_result_factory.py`), and `IodepthDataType` typing alignment.
> - The second revision incorporated a review of this plan against the code.
> - The third revision records **decision D2 = Option B**: legacy layouts are out of scope.
> - The fourth revision adds **D12** (output path: host-neutral vs. primary directory), absorbs two `[VERIFY]` items from the companion `multi-host-aggregation-plan.md` into D5/D6, and retires that document.
> - The fifth revision records PR 1 completion and readiness to begin PR 2.
>
> **Scope headline:** only the **workloads-mode** layout (host suffix on the *directory*) is in scope.
> The legacy layout (host suffix on the *filename*) is **explicitly out of scope** (D2 = B): legacy multi-node
> archives continue to behave exactly as today and no code path for them is changed. Material that only applies to
> the legacy layout is kept in the plan, marked **[OUT OF SCOPE – D2]**, purely as a record of what was considered
> and as a starting point should the decision be revisited.
>
> **Hard constraint that follows from D2 = B:** the workloads-mode changes must not alter how legacy archives are
> processed. Legacy-shaped fixtures (result files sitting directly in the `id-xxxx` directory) therefore get a
> *regression test that proves the output is unchanged*, not new multi-node behaviour.

## 1. Executive Summary & Problem Context

### Background
CBT (Ceph Benchmark Tool) supports running benchmark workloads (e.g., FIO, librbdfio) and monitoring agents (Collectl, Top) across multiple client and cluster nodes using `pdsh`. When tests finish, results are synchronized to the archive directory via `common.sync_files()` using `rpdcp`.

Currently, `post_processing` was built under the assumption of single-node test runs. When benchmarks run across multiple test nodes, `post_processing` fails to aggregate metrics across nodes due to the following layout factors:

1. **Workloads Mode Layout (Primary CBT Mode):**
   `rpdcp` synchronizes remote directories matching `{base_run_directory}/*` by appending `.<host>` to the top-level directory. Monitoring output is written *inside* each per-run output directory (`MonitoringFactory.start(output_directory)` in `workloads/workloads.py`), and each node's collectl file is named after that node's own hostname:
   ```text
   <archive_dir>/results/00000000/id-<hash>/
   ├── randwrite_4k.client1.example.com/rbdfio/numjobs-001/total_iodepth-000016/iodepth-000016/
   │       ├── json_output.0
   │       ├── output.0_iops.1.log
   │       └── collectl/client1.example.com-20260619.cpu      (client also monitored by collectl)
   ├── randwrite_4k.client2.example.com/rbdfio/numjobs-001/total_iodepth-000016/iodepth-000016/
   │       ├── json_output.0
   │       └── collectl/client2.example.com-20260619.cpu
   └── randwrite_4k.osd1.example.com/rbdfio/numjobs-001/total_iodepth-000016/iodepth-000016/
           ├── collectl/osd1.example.com-20260619.cpu        (monitoring-only node, no json_output)
           └── top/osd1_top.out
   ```
   **Defect:** `BaseFormatter._get_io_pattern_directories()` treats `randwrite_4k.client1…` and `randwrite_4k.client2…` as independent test runs. Each generates an isolated `visualisation/` output and no cross-node aggregation takes place. Monitoring-only hosts (e.g. OSD nodes) are ignored because they contain no `json_output` files.

   **Important consequences of this layout:**
   - Files *inside* a workloads-mode directory are **not** host-suffixed (`json_output.0`, `output.0_iops.1.log`). The existing `isdigit()` / `\.\d+$` filters therefore already accept them. The filename-regex work in Steps 1–2 and the log-matching work in Step 5 are **not** required for workloads mode.
   - Each host's logs live in their own directory, so the cross-host double-counting risk (Step 5) does not occur in workloads mode.
   - Each `collectl/` directory contains exactly one host's files (collectl writes locally with `-f {collectl_dir}`, then `rpdcp` copies per host). Two `.cpu` files in one directory are the **same host on different dates**, not two hosts. Collectl does not start a new file at midnight by itself. It writes one file named with the start date, and only opens a new dated file when logs are rolled (`-r`) or after a disk, Lustre or interconnect configuration change. Several hosts in one directory only happens if `tmp_dir` is a shared filesystem. **Resolved:** a shared `tmp_dir` is not a supported configuration. fio writes `{output_directory}/output.{N}` with no hostname (`command/fio_command.py`), so clients would already overwrite each other's results. Elbencho's `AsyncSSHExecutor.sync_files` copies into `local_dir/<host>/`, which also keeps hosts separate. `CollectlResource` therefore does not group by host.
   - **Single-node runs very probably carry a host suffix as well.** The local-node branch of `rpdcp` in `common.py` copies to `$(basename ${i}).<local_node>`, and the remote branch uses the real `rpdcp`, which also appends the host. "Single-node" therefore usually means a *one-host group with a suffix*, not a directory without one. Characterisation/golden tests must use suffixed names. **[VERIFY]** against a real single-node archive.

   **Note:** each host's monitoring data lives in a *different top-level directory*. `get_all_resources(file_path)` and `ResourceResult.__init__` only receive a single file path and currently cannot see peer directories.

2. **Legacy / Non-Workloads Mode Layout:** **[OUT OF SCOPE – D2 = B]** *(recorded for context only; no work planned)*
   `rpdcp` appends `.<host>` directly to the filenames/directories in the root run directory:
   ```text
   <archive_dir>/results/00000000/id-<hash>/
   ├── json_output.0.client1
   ├── json_output.0.client2
   ├── output.0_iops.1.log.client1
   ├── output.0_iops.1.log.client2
   ├── collectl.client1/…        (monitoring directories are also host-suffixed)
   └── top.osd1/…
   ```
   **Defects:**
   - Hardcoded regexes like `re.search(rf"{self._filename_root}.\d+$", ...)` and `path.suffix[1:].isdigit()` discard files ending in `.0.client1`.
   - `_process_single_testrun` only iterates *sub-directories* of the testrun directory, so result files sitting directly in the `id-xxxx` directory are never reached by that path. Regex changes alone **will not** make legacy multi-node work.
   - The resource lookup `file_path.parent / "collectl"` never matches `collectl.<host>`.
   - Other benchmark modules already write host-suffixed files (`benchmark/fio.py`, `benchmark/radosbench.py`), but `post_processing` only maps the `rbdfio` family (`BENCHMARK_TYPE_MAP`).

   Legacy multi-node support would need a real design (see Step 3b). **D2 = B scopes it out.** Legacy multi-node archives continue to behave as today, and this is documented in the READMEs (Step 7).

3. **Resource Monitoring Single-File Selection:**
   `CollectlResource` executes `list(collectl_dir.glob("*.cpu"))` and takes only `cpu_files[0]`, logging a warning and discarding CPU monitoring data from all other `.cpu` files. In practice (see above) the extra files are usually the same host's data for another date.

---

## 2. Key Decisions & Context

### Decision 1: Logical Directory Grouping vs. Single Physical Directory
- **Approach:** Group peer directories sharing the same base workload name (`<workload>.<host>`) at the `BaseFormatter` level.
- **Primary directory rule:** the primary is the **first result-bearing directory (one containing result files) in `sorted()` order**. It is **never** a monitoring-only directory. `iterdir()` order is arbitrary, so all grouping must use explicit sorting for determinism.
- **Primary stability caveat:** sorting is lexicographic (`client10` sorts before `client2`) and the primary changes if a host is added or removed between reprocessing runs. That leaves stale output in the old primary, which is why the stale-output policy (Step 6, D3/D7) must be conservative.
- **Groups with no result-bearing member are dropped** (e.g. `idle_monitoring.<host>`, `pool_monitoring.<host>`, `recovery_pool_monitoring.<host>`, `collectl.<host>`), with a debug-level log only.
- **Monitoring-only peers** (same workload prefix, no result files) are attached to the group as `peer_directories` so their resource data can be read, but they are never a primary.
- **Trade-off:** Existing report generators and plotters scan for `visualisation/` inside the workload directories. Writing to the primary directory keeps them working unchanged. Directory-name-derived labels (e.g. `vis_dir.parent.name` in `directory_comparison_plotter.py`) will show `<workload>.<primaryHost>`; this is accepted and documented.
- **Stale output:** archives post-processed by the old code contain `visualisation/` in every per-host directory. See Step 6.

### Decision 2: Workload Name Parsing (`split_group_and_host`)
- **Assumption:** Base workload names (e.g. `randwrite_4k`, `seq32kread`) do not contain dots (`.`).
- **Implementation:** `dir_name.partition(".")` extracts `("randwrite_4k", "client1.example.com")`. If no dot is present, it yields `(dir_name, "")`.
- **Known ambiguity:** `a.b.h` is indistinguishable between workload `a` + host `b.h` and workload `a.b` + host `h`. Post-processing can be run standalone, so `benchmark_config.yaml` cannot be assumed present (it is normally written into the archive directory by `benchmark.py`, so it is *usually* available).
- **Behaviour:** when workload names are known (config present) validate against them; otherwise fall back to the no-dots assumption and log at debug level.
- **Additional inference source:** the host set is closed. Every host appears as a suffix on several sibling directories (`idle_monitoring.<h>`, `collectl.<h>`, other workloads). The set of host suffixes seen across sibling directories can be used to validate a split without any config.
- **Reuse:** if the config is read, reuse the existing config-file discovery logic (see commit `b1c9fc0`) rather than adding a new parser.
- Unit tests must cover IPv4-address hosts (`10.0.0.1`), FQDNs, hyphenated hosts, and a dotted workload name with a config present.
- **Open item:** confirm what host string `rpdcp` appends when the node list contains `user@host` entries (**[VERIFY]**).

### Decision 3: Aggregation Mathematical Model
- **Throughput & Operations:** `iops`, `bandwidth_bytes`, `io_bytes`, and `total_ios` are **summed** across all client nodes and volumes.
- **Semantic change to document:** `total_iodepth`, `numjobs` and `volumes_per_client` are **per client**. The cluster-wide queue depth is `clients × total_iodepth`. After this change the x-axis of the hockey-stick curve is still the per-client iodepth while IOPS/bandwidth are cluster-wide sums. This must be stated in the READMEs and the number of contributing clients should be recorded in the output metadata (see D10).
- **Latency & Standard Deviation:** Latency uses **IOPS/ops-weighted mean** via `sum_mean_values()`; standard deviation uses **pooled variance** via `sum_standard_deviation_values()`. The pooled-variance reconstruction `(n−1)s² + nμ²` is exact; the real risk is floating-point cancellation, handled by the `max(0.0, …)` clamp.
- **Time-Series Percentiles (p50, p95, p99):** combined using IOPS-weighted averages across volumes and nodes (consistent with existing volume aggregation). **This is an approximation, not a true percentile**, and becomes less accurate when nodes have different latency profiles. This must be documented in the READMEs.
- **Client Resources (FIO CPU):** **sum across volumes within a host, then average across hosts.** Summing percentages of capacity across hosts is not meaningful.
- **Cluster/OSD Resources (Collectl, Top):** parsed per host, then **averaged across participating hosts** (see Decision 5 for which hosts participate).
- **Failed / missing hosts:** a host whose monitoring data is absent or parses to `0.00` is **excluded from the average denominator**, preserving the existing "zero-as-missing" rule in `RunResult._merge_resource_data`. A failed host must not drag the average toward zero. Note the existing rule treats a source as missing only when **both** cpu and memory are `0.0`; collectl memory is always `"0.00"` so for collectl this reduces to cpu only. The per-host definition must be written down and tested. **Provisional: this rule treats a genuinely idle host as failed and cannot tell a parse failure from a measurement. Decision 6 (D13) may replace it; do not implement it as written until D13 is decided.**

### Decision 4: CPU Count Normalization
- **Context:** `TopResource` and `FIOResource` divide by `os.cpu_count()` of the machine executing post-processing rather than the remote host. `LibrbdFio.run()` runs `Report` on the controller immediately after sync, so the divisor is the controller's core count, which is usually neither a client nor an OSD.
- **Decision:** Document this existing limitation. Multi-node post-processing will average normalized per-host percentages. Full per-node remote core count capture is scoped as a future CBT telemetry enhancement.
- **Caveat:** on heterogeneous clusters the average of normalised values is not capacity-weighted, and with several hosts the same wrong divisor is applied to every host. Document this.

### Decision 5: Which hosts feed `collectl` / `top` figures  *(blocking, see D1)*
Collectl defaults to nodes `clients, osds, mons, rgws`; Top defaults to `osds`. In a multi-node run the "collectl" series would blend client, mon, rgw and OSD CPU if every host is averaged, silently changing the meaning of the existing "collectl" label used by `cpu_plotter.py` / `memory_plotter.py`.
- **Proposed default:** average over **every host that has monitoring data for that source**, document that it covers all monitored nodes, and keep the existing source names (`fio`, `collectl`, `top`).
- **Do not** introduce per-host source keys: the plotters and `_find_max_resource_usage` assume a fixed set of sources.
- **Averaging hides the saturated node**, which is usually the one that matters. Consider also recording the **maximum host value** for each source (see D1/D10).
- A role-based split (clients vs OSDs) is out of scope unless D1 decides otherwise.

### Decision 6: How a resource parse failure is represented  *(D13, blocking for PR 2c)*

**Principle (applies to `monitoring/` and `post_processing/` alike):** a parse failure, corrupt file or placeholder value must **never be recorded as a measured value**, and must never produce a **partial total** that looks complete. The `monitoring/` side already follows this: `PerfMonitoring.get_cpu_cycles` returns `None` with a warning naming the file (and never `0` or a partial sum) when any `perf_stat` file has no numeric cycles count (branch `ch_fix_perf_cpu_cycles_parsing`). Post-processing cannot return `None` (resource values are `str` in the common output format), so the equivalent has to be defined here.

**Current behaviour (read from the code, not yet changed):**

| Situation | Today |
|---|---|
| `collectl/` or `top/` directory absent | `get_all_resources` does not create the resource, so the source is simply absent from that volume. **[VERIFY]**: Step 4 and `RunResult` comments describe this as "yields `0.00`", which does not match the factory (it checks the directory exists before constructing the resource). Confirm with a test before relying on either description. |
| Directory exists but is empty / no `.cpu` file | Resource constructor raises `FileNotFoundError`; the factory logs a **warning** and omits the source. |
| Collectl: header missing, no CPU columns, or a non-numeric value in a data line | `CollectlResource._parse` catches `Exception`, logs an **error**, sets cpu and memory to `"0.00"`, marks the resource parsed. The `"0.00"` is written to the output like a real measurement. |
| Collectl: no valid samples | `_parse_cpu_file` returns `0.0`, reported as `"0.00"`. |
| Top: unexpected exception | Same as collectl: `"0.00"` for cpu and memory. |
| Top: one of several PID files is corrupt or yields no snapshots | That file is skipped; the **remaining files are summed**, so total OSD CPU is silently **understated** (a partial total). |
| Top: no file yields samples | `0.0, 0.0`, reported as `"0.00"`. |
| Genuinely idle host (real CPU of 0.00) | Written as `"0.00"`. For collectl, whose memory is always `"0.00"`, this is **indistinguishable from a failure**, and `_find_missing_shared_sources` drops it from the average as "missing". |
| A source seen in earlier volumes is absent from a later one | `_check_no_dropped_sources` raises `ValueError` and the file conversion fails. |

**Problems this causes:**
1. A failed parse is plotted and averaged as a real zero (also used by `get_max_cpu_memory` in `CommonOutputFormatter`, which cannot tell it apart).
2. The both-zeros heuristic in `_find_missing_shared_sources` is the only way post-processing recognises "no data", and it misclassifies a genuinely idle source.
3. Top can report a partial total for one corrupt PID file.
4. Failures surface three different ways (`"0.00"`, source omitted with a warning, `ValueError`) depending on the code path.

**Options:**
- **(a) Keep `"0.00"`.** No code change; document the limitation and pin it with tests. Problems 1-3 remain, as a deliberate and visible choice.
- **(b) Omit the failed source** from that host/volume's resource data and log a warning naming the file. The aggregator already averages over only the volumes/hosts in which a source is present, so exclusion becomes explicit and the both-zeros heuristic can be removed. *Recommended.*
- **(c) Explicit failure marker** in the output next to the value. Rejected as a default: it changes the common output format that the plotters and `_find_max_resource_usage` consume, and a NaN-style value would pass `float()` and silently corrupt `max()`.

**Recommended behaviour under (b):**

| Situation | Behaviour |
|---|---|
| Corrupt/unparseable collectl or top file; no valid samples | Source omitted for that host/volume; **warning** (not error) naming the file and reason. |
| Top: any PID file corrupt or with no snapshots | The **whole top source** is treated as failed for that host/volume (no partial total). |
| Genuine zero CPU | Kept as a real value and included in the average. The both-zeros heuristic is removed. |
| Source present in earlier volumes but failed in a later one | Excluded from that volume's contribution; **does not** abort the file. `_check_no_dropped_sources` must be revisited so that a *failed* source and a *dropped directory* are not both treated as "corrupted, reject the volume". Decide whether a failure should still reject the volume; this is part of D13. |
| Mechanism | To be chosen at implementation. One option: `ResourceResult.get()` raises a dedicated parse-failure exception that `_collect_multi_source_resources` catches, logs and skips. This keeps `ResourceResult`'s `dict[str, str]` return type and the `get_all_resources` signature unchanged. |

**Interactions with other decisions:** D4 ("exclude failed hosts") stays valid but "failed" is now signalled by absence, not by `"0.00"`. D8 (contributor count) should count a host whose resource parse failed as a non-contributor for that source. Step 4 and Decision 3 must be updated to match whichever option is chosen.

**Acceptance tests (required by whichever PR implements the decision):**

- Collectl: unparseable value in a data line, missing header, and no-samples each yield *no source* (under (b)), not `"0.00"`, with a warning naming the file.
- Top: one corrupt PID file among several fails the whole source (no partial total); all-valid files still sum correctly.
- A genuinely 0.00 collectl/top value is kept and included in the average.
- `RunResult`: a source that fails in one volume of several is excluded from that volume only, and the remaining volumes average correctly; define and test whether the file is rejected.
- If D13 = (a), the same cases are written as tests that **pin the current behaviour**, with a comment pointing at this decision.

**Not yet checked:** existing assertions of `"0.00"` and "Failed to parse" in `tests/test_top_resource.py`, `tests/test_collectl_resource.py` and `tests/test_run_result.py`. They would change under (b). Count and review them when D13 is decided.


---

## 3. Architecture & Data Flow

```mermaid
flowchart TD
  subgraph Discovery [1. Discovery & Grouping]
    A[Archive Directory: id-xxxx] --> B[BaseFormatter._group_io_pattern_directories]
    B --> C[Workload group: primary = first sorted result-bearing dir, peers = other clients + monitoring-only dirs]
  end

  subgraph Processing [2. Processing & Aggregation]
    C --> D[run_result_factory: RBDFIO with peer_directories]
    D --> E[RunResult: result files from primary + result-bearing peers]
    E --> F[IO Aggregation: Sum IOPS/BW, Weighted Latency & Pooled StdDev]
    E --> G[Time-Series Aggregation: peer paths remapped to primary via _to_primary]
    E --> H[Resource Aggregation: one single-host resource per host, aggregated in RunResult, cached per host + iodepth dir]
  end

  subgraph Output [3. Visualisation Output]
    F --> I1[CommonOutputFormatter writes hockey-stick JSON to primary/visualisation]
    G --> I2[RunResult writes timeseries JSON to the iodepth dir under primary/visualisation]
    H --> I1
    I1 & I2 --> J[Stale per-host visualisation/ handling per D7]
  end
```

---

## 4. Step-by-Step Implementation Roadmap

> **TDD ordering (per `AGENTS.md`):** for every step below, write the failing tests listed in Section 5 first,
> then implement. **Step 0 is a mandatory prerequisite.**

### Delivery sequencing (recommended)
Split the work into separately reviewable changes so the highest-risk rewrite (`RunResult._merge_resource_data`) is isolated:

| PR | Content | Depends on | Status |
|---|---|---|---|
| **PR 1** | Step 0 (characterisation tests), numeric guards (Step 1.4), factory benchmark-type determinism fix (Step 3.2), `IodepthDataType` typing alignment. These are valuable on their own and do not change behaviour except the documented fixes. | – | **[x] Completed & Validated; merged into `main`** (#397, commit `a995af1`) |
| **PR 2a** | Grouping primitives, **unreachable code**: `split_group_and_host()`, `DirectoryGroup` type, `BaseFormatter._group_io_pattern_directories()`, sorted `_get_io_pattern_directories()`. Nothing calls the new grouping yet. | PR 1, D3 | **[x] Completed & Validated; merged into `main`** (#405, commit `a3fa8aa`) |
| **PR 2b** | Single-node bug fixes: `_process_test_run_files` iteration-mutation fix; multi-date collectl `.cpu` files combined sample-weighted (replaces `test_multiple_cpu_files_uses_first`). Deliberate single-node behaviour changes, isolated for review. The iteration-mutation fix landed earlier in `23c7965` (already in `main`); the multi-date collectl change is the commit on this branch. Follow-ups found in review are in Section 9. | PR 1 (independent of 2a) | [ ] In review (branch `ch_wip_post_processing_2b`) |
| **PR 2b-2** *(conditional on D13)* | Parse-failure representation for collectl/top (D13 = (b) or (c)): failed source omitted instead of written as `"0.00"`; top fails the whole source on any corrupt PID file; remove the both-zeros "missing source" heuristic; D13 test list (Decision 6). **Skipped if D13 = (a)**, in which case the D13 tests pin the current behaviour instead. | PR 1, D13 | [ ] Pending decision |
| **PR 2c** | Host-keyed resource aggregation, **single host only**: replace `_resource_volume_counts` / `_resource_source_counts` with `_resource_by_host`; per-(host, iodepth-dir) cache; `get_all_resources_for_hosts()` called with one host. Step 0 characterisation tests must stay green unchanged. | PR 1, D1, D4, **D13 (and PR 2b-2 if D13 ≠ (a))** | [ ] Pending |
| **PR 2d** | Multi-directory `RunResult` plumbing: `peer_directories` (last parameter) on factory and `RunResult`; `_directories`; `_to_primary()`; per-file error isolation with missing-host warning and contributor tracking; `RBDFIO._find_files_for_testrun` over `_directories`. No behaviour change for existing callers (peer list empty by default). | PR 2c, D5, D8 | [ ] Pending |
| **PR 2e** | Wire-up (user-visible): `_process_single_testrun` uses groups and peers; D12 output path; contributor count in output (D10); legacy regression test; Step 6b downstream consumers (D9); README updates with a concrete example. | PR 2a, PR 2d, D9, D10, D12 | [ ] Pending |
| ~~PR 3~~ | **[OUT OF SCOPE – D2 = B]** filename regexes, `librbdfio.parse()`, FIO log host matching, Step 3b. Not planned. | – |
| **PR 3** *(was PR 4)* | Stale output handling (Step 6), README updates (including the "legacy multi-node unsupported" note). | PR 2, D7 |

### Step 0: Baseline & Characterisation Tests (before any code change) — **[x] Completed in PR 1 (merged into `main`)**
**Actions:**
1. [x] Run the full baseline per project rules (`pytest`, then black/ruff/mypy/pylint on changed files).
2. [x] Add characterisation tests that lock in current single-node behaviour for the code being rewritten, in particular for `RunResult._merge_resource_data`, `_resource_volume_counts` and `_resource_source_counts` (running averages, FIO summed, collectl/top averaged, zero-as-missing exclusion). (Added to `tests/test_run_result.py`).
3. [x] Add a small golden-file test: a single-node archive processed end to end, with the output JSON compared. **Use host-suffixed directory names** (`<workload>.<host>`), since that is the realistic single-node layout. (Added to `tests/test_common_output_formatter.py`).

---

### Step 1: Core Path & Result File Matchers
**Target File:** `post_processing/common.py`

**Actions:**
1. **[OUT OF SCOPE – D2 = B]** ~~`result_file_regex` / `is_result_file`~~ (host-suffixed *filenames* such as `json_output.0.client1`). Not implemented. **Do not change the existing result-file matching** (`path.suffix[1:].isdigit()` and `\.\d+$`): in workloads mode the host suffix is on the directory, so they already work, and leaving them untouched is what guarantees legacy archives behave as before.
2. **[OUT OF SCOPE – D2 = B]** ~~Denylist of non-host suffixes.~~
3. [x] Implement `split_group_and_host(dir_name: str, known_workloads: Optional[Collection[str]] = None, known_hosts: Optional[Collection[str]] = None) -> tuple[str, str]` in `post_processing/common.py` (needed for workloads mode). **Completed in PR 2a (merged into `main`).**
4. **Numerical guards** (ship in PR 1) — **[x] Completed in PR 1 (merged into `main`)**:
   - [x] `sum_standard_deviation_values()`: guarded in `post_processing/common.py`.
   - [x] `sum_mean_values()`: return `0.0` when `total_ios == 0`. Implemented in `post_processing/common.py` and covered in `tests/test_post_processing_common.py`.
   - [x] Apply zero-IO handling in `RBDFIO._sum_io_details` (short-circuit when one side has `total_ios == 0`). Implemented in `post_processing/run_results/rbdfio.py` and covered in `tests/test_rbdfio.py`.

---

### Step 2: File Discovery and Regex Updates  **[OUT OF SCOPE – D2 = B, retained as a record only]**
> D2 = B: this step is **dropped**. The only parts of it that are still needed for workloads mode are the two items called out as such below (sorted directory discovery and `RunResult._find_files_for_testrun` iterating `self._directories`); they are carried into Step 3. Everything else stays unchanged.

**Carried into Step 3 (still required for workloads mode):**
- `base_formatter._get_io_pattern_directories()` must return its results in `sorted()` order. Its existing `path.suffix[1:].isdigit()` filter is **left unchanged**.
- `RBDFIO._find_files_for_testrun()` must iterate `self._directories` and return a deterministic (sorted) list. Its existing result-file filter is **left unchanged**.
- `_find_all_testrun_ids` falls back to `file_path.parts[-2]` when no `id-xxxxxxxx` is in the path; verify this still yields a sensible ID for `<workload>.<host>` directory names.

**Dropped (legacy only, kept as a record):**
- Replacing `isdigit()` / `re.search` filters in `base_formatter.py`, `common_output_formatter.py` and `time_series_output_formatter.py` with a host-aware matcher.
- `benchmark/librbdfio.py::parse()`: the `re.search("output.\d+$", …)` (an invalid-escape string today) could become `re.fullmatch(r"output\.\d+(\.[^/]+)?", file.name)` to accept `output.0.nodeA`. **`benchmark/` is not touched** under D2 = B.
- Checking `benchmark/fio.py:281` and `benchmark/radosbench.py:255` (which already write `json_output.<n>.<host>`) and `rbdfio`/`kvmrbdfio`/`rawfio` output naming. These remain unsupported for multi-node post-processing, and the READMEs say so.

---

### Step 3: Workload Directory Grouping & Multi-Directory RunResult
**Target Files:**
- `post_processing/formatter/base_formatter.py`
- `post_processing/run_results/run_result_factory.py`
- `post_processing/run_results/run_result.py`
- `post_processing/formatter/common_output_formatter.py`
- `post_processing/formatter/time_series_output_formatter.py`

**Actions:**
1. **`base_formatter.py`:** add `_group_io_pattern_directories(self, testrun_directory: Path, root: str) -> list[DirectoryGroup]` (new typed alias/dataclass in `post_processing_types.py`, with `primary`, `result_peers`, `monitoring_peers`). Rules:
   - Iterate `sorted(testrun_directory.iterdir())`, skip hidden/`visualisation` directories.
   - Cluster by `split_group_and_host()` base workload name.
   - Primary = first sorted **result-bearing** member; groups without one are dropped.
   - Monitoring-only members are attached as `monitoring_peers`.
   - A directory without a `.host` suffix becomes a single-member group (kept for archives that really have no suffix). One-host groups with a suffix are the more common case and must behave identically to the old single-directory handling.
   - **[x] Implemented in PR 2a** (`_group_io_pattern_directories`, `DirectoryGroup`). Implementation notes:
     - Candidate directories are sorted by **directory name**. This is equivalent to sorting by full path only because every candidate is a direct child of the same `testrun_directory`; do not reuse the helper for directories with different parents.
     - Groups are returned in sorted **base workload name** order, not primary-directory-name order. Sorting by primary name lets host-suffix characters affect group order (`w-x.h` sorts before `w.h` because `-` sorts before `.`, although workload `w` sorts before `w-x`). Covered by `test_groups_are_ordered_by_workload_not_by_host_suffix`.
     - Primary selection is lexicographic (`client10` before `client2`), so the primary changes if a host is added or removed between reprocessing runs (see D3, D7, D12).
     - `_get_io_pattern_directories()` now returns sorted output. This changes which directory is "last" in the formatters' returned `benchmark_type`; it was previously arbitrary (`iterdir()` order), and the value only differs for a test run mixing benchmark types.
     - **Open for PR 2e:** `_group_io_pattern_directories` currently calls `split_group_and_host(directory.name)` with no `known_workloads` / `known_hosts`, so it uses the first-dot rule and a workload name containing a dot is grouped under the wrong base name (the `a.b.h` ambiguity from Decision 2). `split_group_and_host` already accepts both arguments, but nothing computes them yet. PR 2e must build the known-workload set (from `benchmark_config.yaml`, reusing the discovery logic from commit `b1c9fc0`) and/or the known-host set (the host suffixes seen across sibling directories) and pass them through the grouping method. `workloads/workload.py` does not validate that workload names are dot-free.

2. **`run_result_factory.py`:**
   - Add `peer_directories: Optional[list[Path]] = None` as the **last** keyword parameter (existing tests call this positionally; do not insert before `include_timeseries`). Forward to the `RunResult` constructor.
   - **Fix non-deterministic benchmark-type inference.** **[x] Completed in PR 1**: The code now iterates `sorted(subdirectories)` and explicitly skips `visualisation/` and hidden `.dot` directories in `post_processing/run_results/run_result_factory.py`. Covered in `tests/test_run_result_factory.py`.
   - The benchmark type must always be inferred from the **result-bearing primary**.
3. **`run_result.py`:**
   - **Ordering:** `self._directories` must be assigned **before** `self._files = self._find_files_for_testrun(...)` in `__init__`, since that call uses it:
     ```python
     self._path: Path = directory                      # keep: tests assert on _path
     self._directories: list[Path] = [directory, *(peer_directories or [])]
     self._files = self._find_files_for_testrun(file_name_root=file_name_root)
     ```
   - Fix the iteration-mutation bug in `_process_test_run_files()` (`self._files.remove()` inside `for … in self._files` skips the following file) by iterating a shallow copy. *This is a behaviour change for single-node archives that contain precondition files; see Step 0.* Note `file_is_precondition` tests `"precond" in str(file_path)` on the **full path**, which now includes peer paths and the archive root.
   - Implement `_to_primary(path: Path) -> Path`: if `path` is under a peer directory, remap using `path.relative_to(peer_dir)` joined onto the primary (never string replacement). The target `iodepth` directory may not exist on the primary; output writing already uses `mkdir(parents=True, exist_ok=True)`.
   - Use `_to_primary` in `_determine_aggregation_directory_from_file` so time-series from all nodes merge under one key.
   - **Error isolation with a visible completeness check.** `_convert_file` currently re-raises on any error, so one bad node file aborts the whole group and `Report` swallows the exception. Wrap per-file conversion in the loop so a failure logs the file/host and continues; fail the group only if **no** file converts. **However**, continuing past a failed node silently understates cluster IOPS/bandwidth, which looks like a performance dip. Therefore:
     - track contributing hosts per test configuration and compare against the group's result-bearing hosts;
     - log a **warning** (not debug) naming the missing hosts whenever a configuration has fewer contributors than the group;
     - record the contributor count in the output (see D8/D10) so a partial result is identifiable in the data, not only in the log.
4. **`common_output_formatter.py` & `time_series_output_formatter.py`:**
   - `_process_single_testrun()` iterates groups from `_group_io_pattern_directories()` and calls the factory with `group.primary` and the peers.
   - **Where output is written (corrected):** `CommonOutputFormatter._write_operation_results` writes hockey-stick JSON to `group.primary / "visualisation"`. Time-series JSON is **not** written by the formatters: `RunResult._write_and_clear_timeseries_by_directory` writes it into `<iodepth dir>/visualisation`, so its location is controlled entirely by the `_to_primary` remap above.

#### Step 3b: Compatibility / Legacy mode  **[OUT OF SCOPE – D2 = B; guard-rails only]**
- `_process_compatibility_mode()` (taken when more than one directory exists for a test-run id) calls the factory on the **entire archive directory** with no grouping, peers or `_to_primary`. **It is left unchanged.** Per-host time-series data in such archives continues to land in separate aggregation directories, as today.
- **Documented limitation:** multi-node post-processing supports workloads-mode layouts only. Legacy multi-node archives continue to behave as today.
- **Guard-rails that D2 = B still requires** (these are cheap and protect against the new code misbehaving on legacy input):
  1. Every Step 3 change must be reachable **only** through `_process_single_testrun` (the workloads path). Nothing in `_process_compatibility_mode` may call the new grouping, `peer_directories` or `_to_primary`.
  2. `get_run_result_from_directory_name(...)` called without `peer_directories` must behave exactly as before (this is the compat-mode call).
  3. Add a regression test with a legacy-shaped fixture (result files directly in `id-xxxx`, `collectl.<host>`/`top.<host>` directories alongside) proving the output is unchanged, and that the new grouping does not misinterpret `collectl.<host>` as a workload (it has no result files, so it is dropped).
  4. **Mixed** legacy + workloads directories in one testrun: no new behaviour; the test only needs to show the workloads directories are grouped and the legacy files are ignored by the new path, as they are today.

---

### Step 4: Multi-Host Resource Aggregation
**Target Files:**
- `post_processing/run_results/resource_result_factory.py`
- `post_processing/run_results/resources/collectl_resource.py`
- `post_processing/run_results/resources/top_resource.py`
- `post_processing/run_results/run_result.py`
- `post_processing/run_results/resource_result.py` *(only if the design below needs it; the preferred design does not)*

**Design (preferred): keep resource classes single-host; aggregate in `RunResult`.**
`ResourceResult.__init__` stores one `Path`, and `FIOResource`, `CollectlResource` and `TopResource` all derive their location from `file_path.parent`. Rather than changing that contract so a resource "knows every host directory":
- build **one resource instance per host** by passing the host's equivalent result path (`peer_dir / <rel> / file_path.name`), which works unchanged because the classes only use `file_path.parent`;
- do the per-host → run-level aggregation in `RunResult`.

**Actions:**
1. **Peer resolution.** The monitoring data for a given benchmark file is at the **same relative path** in each peer directory. For a result file `<primary>/<rel>/json_output.N`, resource directories are `<dir>/<rel>/collectl` and `<dir>/<rel>/top` for every `dir` in `[primary, *peers]`. Implement a helper that computes `<rel>` from the file and resolves it in each peer.
2. **`resource_result_factory.py`:** **do not change `get_all_resources(file_path)`**. It is called with one argument in about 20 existing tests and by `RunResult._convert_file`. Add a **new** helper (e.g. `get_all_resources_for_hosts(...)`) that returns resources keyed by host, built on the existing function. The single-node call stays valid and unchanged.
3. **`collectl_resource.py` / `top_resource.py`:**
   - Produce one value **per host**, then the run-level value is the mean of the non-zero host values (Decision 3).
   - **`CollectlResource`:** the current `cpu_files[0]` selection is the real defect. Within one `collectl/` directory the `.cpu` files are normally one host on different dates (collectl run with `-r` to roll its logs, stem `<host>-<YYYYMMDD>`). Combine them **sample-weighted** as a single host. Several hosts in one directory would need a shared `tmp_dir`, which is not supported (see Background), so no host grouping is done. *This changes single-node output where collectl left more than one dated file; see Step 0.*
   - **`TopResource`** already reads every file in `top/` and sums per-PID averages (one OSD process per file), so it needs no change for multiple files, only for multiple hosts (handled by the per-host design above).
   - Preserve the existing behaviour that a missing directory yields `0.00`, which the aggregator excludes. **Subject to D13 (Decision 6):** the description of current behaviour here is also marked [VERIFY] there.
4. **`run_result.py`:**
   - Replace volume-counter running averages (`_resource_volume_counts`, `_resource_source_counts`) with host-keyed tracking (`self._resource_by_host`), **only after the behavioural Step 0 tests exist and pass**.
   - FIO CPU: sum per-volume CPU within a host; then average across hosts.
   - Collectl / Top: read each host directory **once per (host, iodepth-directory)** and cache; do not re-parse for every volume file (parsing already repeats per volume file today and peers would multiply it).
   - Keep the zero-as-missing exclusion for collectl/top, defined per host (see Decision 3). **Subject to D13 (Decision 6):** PR 2c must not start until D13 is decided.
   - Optionally record the per-source maximum host value (D1/D10).
5. Update the tests that currently assert `test_multiple_cpu_files_uses_first` (see Section 5) and port/delete the private-counter tests in `tests/test_run_result.py`.

---

### Step 5: FIO Time-Series Log Multi-Node Handling  **[OUT OF SCOPE – D2 = B]**
> **Dropped.** In workloads mode each host's logs are in their own directory, so no host matching is needed and no double counting occurs. `post_processing/run_results/benchmarks/fio.py` and `post_processing/parsers/fio_log_parser.py` are **not changed**. Only the time-series *alignment* risk below applies to workloads mode.
>
> *Record of the legacy-only design:* in a legacy layout every host's logs share one directory, so `FIO.get_timeseries_data()` / `FIOLogParser.parse_and_combine_logs()` would need an exact host-suffix match (`fullmatch` on `rf"{base_name}_{metric}\.\d+\.log\.{re.escape(host)}"`, filtering glob results rather than widening the glob) to avoid every host's file summing every host's logs.

#### Time-series alignment risk (applies to workloads mode – verify in Step 3)
`RBDFIO._merge_timeseries_data` matches `timestamp_sec` by exact equality. `FIO.get_timeseries_data` already aligns each file into `log_avg_msec` windows via `TimestampAligner`. FIO log timestamps are **relative to each job's start** (the repo never sets `log_unix_epoch`), so cross-host skew is *launch skew* (pdsh fan-out), not clock skew. It is typically smaller than a window but can straddle a `log_avg_msec` boundary, and differing runtimes produce tail windows with fewer contributing hosts that look like drops.
- **[VERIFY]** with two real runs that windows from separate hosts line up (Open Decision D5).
- If not: define a tolerance or re-bucketing rule, and consider clipping to the intersection of the hosts' time ranges or flagging windows with fewer contributors than the group size.
- Also document that the "simple average when IOPS == 0" fallback is not associative across pairwise merges, and that `metadata.num_volumes` now counts volumes across all nodes.

---

### Step 6: Stale Visualisation Output Handling
**Target Files:** `post_processing/formatter/common_output_formatter.py`, `post_processing/formatter/time_series_output_formatter.py`, `post_processing/report.py` (review only)

**Problem:** archives processed by the old code already have a `visualisation/` directory in every per-host directory. `Report._archive_has_intermediate_files` returns true if any exist, so reprocessing is skipped unless `force_refresh` is set. With `force_refresh`, the old non-primary directories remain, and `find_hockey_stick_visualisation_directories` / `find_timeseries_visualisation_directories` would pick them up next to the new primary, producing duplicate or inconsistent report data.

**The original proposal (delete non-primary `visualisation/` directories) is unsafe as written:**
- it destroys files in a user's archive, which can include SVG plots and time-series output;
- both formatters would delete the other formatter's output, because it removes any directory named exactly `visualisation`;
- the primary can change between runs (Decision 1), so "non-primary" is not stable.

**Actions (subject to D7):**
1. Default behaviour: **do not delete**. Exclude/warn instead, or move stale directories aside under a name the finders ignore (note `_get_io_pattern_directories` already skips any name containing "visualisation", and the report finders glob exactly `visualisation`).
2. Only remove when `force_refresh` is set, and then restrict removal to the file patterns the formatter in question writes (`*_timeseries.json` for the time-series formatter, the non-timeseries `*.json` for the common formatter), never the whole directory.
3. Log at info level what was removed or moved.
4. Document the migration behaviour in the READMEs.

---

### Step 6b: Downstream Consumers
The plan previously only mentioned the plotter label. Review and update:
- **`post_processing/plotter/directory_comparison_plotter.py`:** `_warn_if_archive_has_several_directories` (lines ~88–105) warns that multiple host directories in one archive "are not summed" and are plotted separately. After this change that is wrong for multi-node results (they *are* summed into the primary), but it is still valid for distinct workloads sharing a data filename. Decide (D9) whether to reword, narrow or remove it, and update `tests/test_directory_comparison_plotter.py` (tests near lines 310, 333 and 461 encode the current behaviour).
- **`post_processing/common.py::find_common_data_file_names`:** it was written around several visualisation directories per archive; re-check its assumptions with the new single-primary layout.
- **`vis_dir.parent.name` labels** in `DirectoryComparisonPlotter` will show `<workload>.<primaryHost>` (accepted, Decision 1).
- **`TimeSeriesReportGenerator` / `TimeSeriesPlotter`** use `directory.parent` of each iodepth `visualisation/`; confirm they behave when the iodepth directory only exists under the primary.
- **`tools/fio_common_output_wrapper.py`** imports both formatters; confirm it needs no change.

---

### Step 7: Code Quality, Strict Typing & Documentation
**Target Files:**
- `post_processing/post_processing_types.py`
- `post_processing/README.md`
- `post_processing/formatter/README.md`
- `STRUCTURE.md`

**Actions:**
1. Add the strictly-typed aliases (`DirectoryGroup`, etc.) in `post_processing_types.py` (no `Any`). That module currently holds `TypedDict`/`NamedTuple`/aliases; prefer a `NamedTuple` or `TypedDict` to match, rather than introducing a dataclass there.
2. Read `docs/dev/coding-guidelines.md` and follow it. Points that apply here: strict typing and no `Any`; no `else` after `return`; **no functions nested inside functions** (use module-level helpers); reuse shared type aliases; sweep every caller of a changed shared seam; DCO `Signed-off-by` and the `Assisted-by: LLM` trailer on every commit.
3. Ensure every modified module adheres to docstring, formatting and linting guidelines.
4. Update `post_processing/README.md` and `post_processing/formatter/README.md`: multi-node directory structures, supported formats, aggregation rules, the percentile approximation, the CPU-normalisation limitation, the host-selection rule (Decision 5), the per-client vs cluster-wide iodepth semantics (Decision 3) and stale-output handling. **Include a concrete example** (directory layout plus expected output JSON), as the coding guidelines require for user-visible changes. Neither README currently covers multi-node.
5. Update `STRUCTURE.md` for any file added, moved, renamed or deleted (required by `AGENTS.md`). This includes any new shared test helper module (see Section 5).

---

## 5. Unit Testing & QA Strategy

Per `AGENTS.md`, tests for central features, bug fixes and complex edge cases are written **before** the code (red → green → refactor).

### Fixture Helper
Define a test helper `_make_multinode_testrun`. A shared helper needs a home: either a `tests/conftest.py` fixture or a helper module under `tests/`. Per project rules, **ask before creating a new module**, and update `STRUCTURE.md` if a file is added.
```python
def _make_multinode_testrun(
    base: Path,
    testrun_id: str,
    workload: str,
    nodes: list[str],
    monitoring_only_nodes: Optional[list[str]] = None,
    filename_root: str = "json_output",
    num_files_per_node: int = 1,
) -> Path:
    """Builds a temporary directory structure matching multi-node rpdcp sync (workloads layout)."""
```
The helper must include `numjobs-NNN/total_iodepth-NNN/iodepth-NNN/` and per-host `collectl/<host>-<date>.cpu` directories, matching the real structure in Section 1. There is **no** `layout` parameter: D2 = B means no legacy multi-node fixture is built. The single legacy-shaped fixture needed for the Step 3b regression test is written by that test itself, since it asserts *unchanged* behaviour rather than new multi-node behaviour.

### Test Coverage Checklist

| Test File | Required Test Cases |
|---|---|
| **`tests/test_post_processing_common.py`** *(tests for `post_processing/common.py`; `tests/test_common.py` covers the legacy top-level `common`)* | • `split_group_and_host`: no dot, FQDN, IPv4, hyphenated host, dotted workload with known-workload list, host inferred from sibling suffixes.<br>• `sum_mean_values` with `total_ios == 0`.<br>• `sum_standard_deviation_values` with `total_ios == 1` (previously a division by zero), `total_ios == 0`, and a case producing a slightly negative sqrt argument (no exception, returns 0.0).<br>• ~~`result_file_regex`~~ **[OUT OF SCOPE – D2 = B]**: not implemented, no tests. |
| **`tests/test_base_formatter.py`** | • `test_group_io_pattern_directories`: clusters `<workload>.<nodeA>` and `<workload>.<nodeB>` into one group, deterministic order regardless of `iterdir()` order, and `client10` vs `client2` ordering is explicit.<br>• Primary is never a monitoring-only directory even when it sorts first.<br>• Groups with no result-bearing member (`idle_monitoring.*`, `pool_monitoring.*`) are dropped.<br>• One-host suffixed groups behave like the old single directory; unsuffixed directories still produce single-member groups.<br>• Legacy-style `collectl.<host>` / `top.<host>` directories (no result files) are dropped, not treated as workloads.<br>• `_get_io_pattern_directories` returns sorted output. |
| **`tests/test_common_output_formatter.py`** | • `test_find_all_results_files_multinode`.<br>• `test_find_all_testrun_ids_multinode`.<br>• `test_process_single_testrun_multinode`: one unified hockey-stick `visualisation/` in the primary directory only.<br>• **Legacy regression (D2 = B):** a legacy-shaped archive taking the `_process_compatibility_mode` path produces output identical to before, and that path never receives `peer_directories`. |
| **`tests/test_time_series_output_formatter.py`** | • `test_time_series_multinode_discovery`: aggregates time-series across peer nodes into the primary's `total_iodepth` directory.<br>• Host start-time skew and unequal-runtime cases (per D5). |
| **`tests/test_run_result.py`** | • **Behavioural characterisation tests from Step 0** (through `_convert_file`/`process`, not private counters), kept green through the rewrite.<br>• `_to_primary` remapping, including an iodepth directory absent on the primary.<br>• Iteration-mutation fix: file after a precondition file is processed.<br>• Host-keyed resource aggregation: FIO summed per host then averaged; collectl/top averaged; zero-as-missing host excluded from the denominator.<br>• One failing node file does not abort the group; all failing does; a warning naming the missing host is logged and the contributor count is recorded (D8).<br>• Private-counter tests ported or removed. |
| **`tests/test_rbdfio.py`** | • `test_find_files_for_testrun_multinode` (across `_directories`, sorted).<br>• `test_process_results_multinode_aggregates_correctly`: IOPS/bandwidth summed, latency weighted.<br>• A node with `total_ios == 0` does not raise and does not skew latency.<br>• Existing `_files` assertion at line ~73 updated. |
| **`tests/test_run_result_factory.py`** | • `peer_directories` forwarded; existing positional calls unchanged.<br>• Benchmark type resolved from the result-bearing primary.<br>• **Type inference is deterministic when a `visualisation/` directory exists** (regression for the `iterdir()` ordering defect). |
| **`tests/test_resource_result_factory.py`** | • New per-host helper resolves peer directories via the same relative path.<br>• `get_all_resources(file_path)` single-argument behaviour unchanged. |
| **`tests/test_collectl_resource.py`** | • Replace `test_multiple_cpu_files_uses_first` with: two dated `.cpu` files for the **same** host are combined sample-weighted as one host. |
| **`tests/test_top_resource.py`** *(exists; extend)* | • Per-host top data averaged across hosts; missing host excluded. |
| **`tests/test_directory_comparison_plotter.py`** | • Updated expectations for the "not summed" warning per D9; label behaviour for `<workload>.<primaryHost>`. |
| ~~`tests/test_fio_log_parser.py`~~ | **[OUT OF SCOPE – D2 = B]** `fio_log_parser.py` and `benchmarks/fio.py` are not changed; existing tests must simply keep passing. |
| ~~`tests/test_bm_librbdfio.py`~~ | **[OUT OF SCOPE – D2 = B]** `benchmark/librbdfio.py` is not changed; existing tests must simply keep passing. |
| **Report/regression** | • Stale per-host `visualisation/` directories handled per D7 (not silently deleted by default; only matching file patterns removed under `force_refresh`).<br>• Golden-file single-node regression from Step 0 (suffixed directory names). |

### Edge Cases Covered
- Hostnames with hyphens (`client-1-rack-2`), FQDNs with multiple dots, and IPv4 addresses.
- `client10` vs `client2` primary selection.
- Mixed legacy and workloads directories in the same testrun: workloads directories are grouped, legacy files are ignored by the new path exactly as today (D2 = B).
- Zero-byte files (`file_is_empty` guard).
- Nodes with missing monitoring logs or missing result files, and partial-contribution warnings.
- A node that is both a client and an OSD (appears with results **and** monitoring).
- Nodes with zero IOs or a single IO.
- Collectl run with `-r` (two dated collectl files for the same host).
- Unequal run lengths and launch skew between hosts.
- Re-processing an archive that already has a `visualisation/` directory (benchmark-type inference).
- Single-node regression baseline: existing single-node tests must continue to pass, with the documented exceptions (iteration-mutation fix, multi-date collectl).

---

## 6. Validation Gates & Commands

All development must be validated against `pyproject.toml` in the project virtual environment (`ceph.venv`). The list of files checked **must be derived from `git diff --name-only`** rather than hard-coded, since the changed set includes at least the following (non-exhaustive): `post_processing/common.py`, `post_processing/post_processing_types.py`, `post_processing/formatter/*.py`, `post_processing/run_results/{run_result,run_result_factory,rbdfio,resource_result,resource_result_factory}.py`, `post_processing/run_results/resources/{collectl_resource,top_resource}.py`, `post_processing/plotter/directory_comparison_plotter.py`. Under D2 = B, `post_processing/run_results/benchmarks/fio.py`, `post_processing/parsers/fio_log_parser.py` and `benchmark/librbdfio.py` must **not** appear in the diff; treat their appearance as a scope violation.

```bash
# Environment setup
cd /home/harriscr/cbt && source ceph.venv/bin/activate && export PYTHONPATH=/home/harriscr/cbt:$PYTHONPATH

# 0. Baseline (before any change) and 1. final full unit test suite
pytest -c pyproject.toml tests/ -v

# Determine changed python files (staged + unstaged + untracked)
CHANGED=$( (git diff --name-only HEAD; git ls-files --others --exclude-standard) | grep '\.py$' | sort -u | tr '\n' ' ')

# 2. Black format check
black --check --config pyproject.toml $CHANGED

# 3. Ruff linting
ruff check --config pyproject.toml $CHANGED

# 4. Strict MyPy type checking
mypy --config-file pyproject.toml $CHANGED

# 5. Pylint individually per changed file (score must be >= 10.0)
for file in $CHANGED; do
    pylint --rcfile pyproject.toml "$file"
done
```

---

## 7. Open Decisions (must be resolved before implementation)

| ID | Decision | Options | Proposed default |
|---|---|---|---|
| **D1** | Which hosts contribute to `collectl` / `top` CPU figures? Also: record max-host value? | (a) all hosts with data; (b) OSD/mon/rgw only; (c) split clients vs cluster; plus optional max-host value | (a), documented; keep source names unchanged; add max-host value if cheap |
| **D2** | Is legacy (non-workloads) multi-node layout in scope? | Option A (full design, Step 3b) / Option B (workloads mode only) | **DECIDED: Option B.** Workloads mode only. Steps 1.1–1.2, 2, 3b (beyond guard-rails) and 5 are dropped; legacy multi-node archives behave as today and the READMEs say so. |
| **D3** | Primary directory rule | See Decision 1 | First sorted result-bearing dir |
| **D4** | Failed / zero host handling | Exclude from average vs treat as 0 | Exclude (matches existing zero-as-missing rule), defined per host. **How a failure is signalled is decided separately in D13.** |
| **D5** | Time-series start-time skew / unequal runtimes across hosts | Exact timestamp match / tolerance / re-bucketing / clip to intersection | Verify with two real runs; add tolerance only if windows do not align. **[VERIFY]** also confirm that `_merge_io_details` uses the same iodepth key on every host (per-volume iodepth may differ when `total_iodepth` is set — check `RunResult._build_test_result_data` and `BenchmarkResult._get_iodepth`). |
| **D6** | `user@host` / non-FQDN host suffixes written by `rpdcp` | Treat as-is / strip user | **[VERIFY]**; tests required either way. Also **[VERIFY]** on a real single-node run that the local-node branch of `rpdcp` in `common.py` appends `.<local_node>` (the `$(basename ${i}).<local_node>` copy-back path), confirming that single-node archives carry a host suffix rather than having no suffix. |
| **D7** | Handling of old per-host `visualisation/` directories | (a) delete non-primary; (b) warn and exclude; (c) move aside; (d) delete only matching file patterns under `force_refresh` | (b) by default, (d) under `force_refresh`; never blanket-delete |
| **D8** | Partial aggregation when a node's files fail or are missing | (a) silently continue; (b) continue with warning and contributor count in output; (c) fail the group | (b) |
| **D9** | `DirectoryComparisonPlotter` "results not summed" warning | Keep / reword / narrow / remove | Reword or narrow to genuinely distinct workloads |
| **D10** | Output metadata for multi-node results | None / add client count and per-source max-host value | Add client (contributor) count; document per-client vs cluster-wide iodepth |
| **D11** | Delivery as one change vs the PR sequence in Section 4 | Single PR / sequence | Sequence (PR 1–3) |
| **D12** | Output path for aggregated results | (a) Host-neutral `<id>/<workload>/visualisation/` — no host in the path; cleaner; primary-instability and stale-output problems in D7 disappear entirely because `_get_io_pattern_directories` already skips directories named `visualisation`; downstream consumers need updating to find results one directory up. (b) `<workload>.<primaryHost>/visualisation/` — no downstream consumer changes; primary is unstable if hosts are added/removed; plot labels show a host name; full D7 stale-output policy required. | Open — decide before Step 3. If (a): Step 6 simplifies (no stale-primary risk; confirm `_get_io_pattern_directories` exclusion is sufficient); downstream path in Step 6b must be updated. If (b): D7 policy applies as written. |
| **D13** | How is a collectl/top **parse failure** represented in the output? (Detail: Decision 6 in Section 2.) | (a) keep `"0.00"` as the failure sentinel and document the limitation; (b) a failed source is **omitted** from that host/volume's resource data (no value written), with a warning naming the file; (c) write an explicit failure marker alongside the value | **(b)**, with top treating one corrupt PID file as a failure of the whole source (no partial total). Must be **decided before PR 2c starts** (Risk 17). If (b)/(c) is chosen it ships as its own PR (PR 2b-2) before PR 2c. |

### Review changes (fourth revision)

Absorbed content from companion document `docs/dev/multi-host-aggregation-plan.md` (an earlier, less detailed draft covering the same problem):
- Two `[VERIFY]` items added to D5 (iodepth key consistency across hosts under `total_iodepth`) and D6 (local-node `rpdcp` suffix on single-node runs).
- **D12** added: output-path choice between host-neutral `<id>/<workload>/visualisation/` and `<workload>.<primaryHost>/visualisation/`. The companion document favoured the host-neutral path; its merits are captured here for an explicit decision before Step 3.
- The companion document is now superseded by this plan and can be deleted.

### Review changes (third revision)
**D2 = B (legacy out of scope).** Dropped: `result_file_regex` / `is_result_file`, the Step 2 filter changes, `benchmark/librbdfio.py::parse()`, Step 5 FIO log host matching, the old PR 3, and the `layout` fixture parameter. Kept as guard-rails: a legacy regression test, `_process_compatibility_mode` left unchanged, and a documented limitation. The delivery is now PR 1–3.


### Review changes (second revision)
Summary of what changed versus the first revision of this plan, for reviewers:
- Scope split: legacy filename/log work separated and gated on D2; workloads-mode path made primary.
- Corrected claims: zero-IO failure mode, where time-series output is written, collectl multi-file semantics, test file names.
- Added: single-node-with-suffix finding, factory benchmark-type determinism fix, behavioural (not private-state) characterisation tests, preferred per-host resource design that keeps `get_all_resources` and `ResourceResult` contracts, downstream consumer step (Step 6b), safer stale-output policy, partial-aggregation visibility, per-client iodepth semantics, controller `os.cpu_count()` caveat, PR sequencing, new decisions D7–D11.

## 8. Risk Register / Areas to Be Very Careful About

1. **`RunResult._merge_resource_data` rewrite** is the highest-risk change; do not start until the **behavioural** Step 0 characterisation tests exist (existing private-counter tests are not sufficient).
2. **Scope creep into the legacy path (D2 = B):** new grouping, `peer_directories` and `_to_primary` must be reachable only through `_process_single_testrun`. `_process_compatibility_mode`, `benchmark/`, `benchmarks/fio.py` and `fio_log_parser.py` must stay untouched, and a regression test proves legacy output is unchanged. (Cross-host double counting of FIO logs only arises in the legacy layout and is therefore not addressed.)
3. **Semantic change of the `collectl`/`top` label** if non-OSD hosts are averaged in (Decision 5); averaging also hides the saturated node.
4. **Division by zero (`total_ios == 1`) / negative sqrt** in the latency maths when nodes have very few IOs or when pooling many groups.
5. **Non-deterministic directory order** (`iterdir()`); every grouping, primary selection and the factory's benchmark-type inference must sort.
6. **Report duplication** from stale per-host `visualisation/` directories (Step 6), versus the **data-loss risk** of deleting them.
7. **Positional callers** of `get_run_result_from_directory_name` and the ~20 single-argument callers of `get_all_resources`; add new parameters last and add new helpers rather than changing signatures.
8. **Single-node behaviour changes** from the iteration-mutation fix and from combining multi-date collectl files; call out explicitly.
9. **Performance:** resource parsing is repeated per volume file today; cache per (host, iodepth-directory).
10. **Error blast radius vs silent partial results:** one corrupt node file must not discard the whole group, but continuing silently understates cluster IOPS/bandwidth. Warn and record the contributor count (D8).
11. **Existing behaviour encoded in tests:** `DirectoryComparisonPlotter` "not summed" warning and its tests, `test_multiple_cpu_files_uses_first`, private-counter tests in `tests/test_run_result.py`.
12. **Hockey-stick semantics:** x-axis stays per-client iodepth while IOPS/bandwidth become cluster-wide sums; document and record client count.
13. **Time-series alignment:** launch skew can straddle a window boundary; unequal runtimes create tail windows with fewer contributors.
14. **Primary instability:** the primary can change if a host is added/removed between reprocessing runs, leaving stale output behind.
15. **`os.cpu_count()` of the controller** is used to normalise every host's CPU, and in-process `Report` runs on the controller after sync.
16. **Real-archive verification:** the `rpdcp` suffix behaviour (remote branch, `user@host`) and the single-node suffix assumption are **[VERIFY]** items that need a real archive before the design is final. (The shared-`tmp_dir` collectl case is resolved: not a supported configuration, see Section 1.)
17. **A resource parse failure is recorded as a measurement (see D13).** Today a corrupt collectl/top file becomes `"0.00"` and is written to the output like real data; a genuinely idle collectl host is indistinguishable from a failed one; and a corrupt top PID file silently produces a partial (understated) total. **This risk is not only recorded, it is gated:**
    - D13 must be decided and written into this plan **before PR 2c starts**, because PR 2c replaces the code that encodes the current behaviour (`_find_missing_shared_sources`, `_resource_source_counts`).
    - If D13 ≠ (a), the representation change ships as its own PR (PR 2b-2) **before** PR 2c, so PR 2c can still keep the Step 0 tests green.
    - The corrupt-data tests listed in D13 are acceptance criteria for whichever PR implements the decision. If D13 = (a), those tests instead pin the current behaviour and the known limitation so it is a deliberate, visible choice.
    - The reviewer of that PR checks the D13 test list is present. Nothing enforces this automatically: it holds only if the plan is followed.

## 9. Follow-up: collectl output format (deferred)

Findings from the review of the PR 2b collectl change. They are kept out of PR 2b so that the bug fix stays small. Each item below is a separate commit when picked up.

### What post-processing needs from collectl

`CollectlResource` reads `<host>-<date>.cpu` files in `collectl/` next to the benchmark output. The header must start with `#Date;Time;` and contain `[CPU:n]Totl%` or `[CPU:n]User%` / `Sys%` columns. Producing that file needs these collectl `args`:

| Argument | Why |
|---|---|
| `-P` | Plot format (semicolon-separated text). Without it collectl writes only raw files. |
| `C` in `-s` | Per-CPU detail, which is what goes into the `.cpu` file. |
| `-oz` | Turns off compression. Without it the file is `<host>-<date>.cpu.gz`, which `glob("*.cpu")` does not match. |
| `-f {collectl_dir}` | Writes to the directory post-processing reads. |

### Current state

- `args` comes from `monitoring_profiles.collectl.args` in the YAML (`settings.py`), else `CollectlMonitoring.DEFAULT_ARGS` (`monitoring/collectl_monitoring.py`).
- `DEFAULT_ARGS` (`-s+mYZ -i 1:10 -F0 -f {collectl_dir} …`) has no `-P` and no `C`, so it writes raw `.raw.gz` files only. **With the default args, post-processing never reports collectl CPU.** `CollectlResource` raises `FileNotFoundError` and the factory logs a warning and omits the source (`resource_result_factory.py`). The result is correct but logs one warning per result file.
- `example/rbd_fio_test.yml` uses `-sZC … -P` without `-oz`, so it writes `.cpu.gz` and is skipped the same way.
- Nothing in CBT reads collectl raw files.

### When a host has more than one `.cpu` file

Checked against the collectl source (4.3.x). Collectl opens one log at start-up, named with the start date for plot files (`-$dateonly`). It only opens a new file from the main loop when `$rollSecs` is set, which needs `-r` / `--rolllogs`, or after a disk (plot mode), Lustre or interconnect configuration change. **It does not start a new file at midnight on its own.** So several dated `.cpu` files for one host are uncommon, and come from `-r` or a configuration change. When `-r` rolls, the new file gets its header straight away, so a header-only file is the realistic partial case (it adds no samples; covered by a test). A zero-byte file needs collectl to be stopped at the moment of the roll.

### Proposed follow-up changes

1. **`post_processing: Read gzipped collectl cpu files`.** Accept `*.cpu` and `*.cpu.gz` in `CollectlResource`, opening `.gz` files with `gzip.open`. Tests: a `.cpu.gz` file alone, and a mix of `.cpu` and `.cpu.gz` for one host. This removes the need for `-oz`, keeps every collectl file compressed, and makes existing configs that already use `-P` (including `rbd_fio_test.yml`) work unchanged. A `.gz` file cut short (collectl killed) raises on read, which falls under the current parse-failure rule.
2. **`monitoring: Default collectl args produce plot-format CPU files`.** Change `DEFAULT_ARGS` to `-s+CmYZ -i 1:10 -F0 -P --rawtoo -f {collectl_dir} …` (no `-oz`, relying on item 1).
   - `--rawtoo` keeps the raw file as well, so existing users can still replay data with `collectl -p`. It is confirmed present in collectl 4.3.20.1. Raw files are compressed, so the extra disk cost is small.
   - Uncompressed plot files (`-oz`) would be the real size cost, especially for `Z` (per-process). Item 1 avoids that.
   - Add a test asserting the default contains `-P` and a `C` subsystem. Update the commented default in `example/example-monitoring.yaml`.
   - This changes the collectl output files for every user, so call it out in the commit and PR.
3. **`docs: Describe resource data used by post-processing`.** Add a "Resource usage data" section to `post_processing/README.md`: the sources read (fio, collectl, top), where each is looked for, the collectl `args` requirements for custom configs (`-P` and `C` in `-s`, plus `-oz` until item 1 lands), and that a host's dated `.cpu` files from `-r` are combined with each sample weighted equally. Add a one-line link from the `monitoring_profiles` section of `docs/TestPlanSchema.md`.
4. **Optional:** downgrade the per-file "Could not create Collectl resource" warning for the no-`.cpu`-files case to debug, or log it once per run. This is noise reduction only.

Order: 1 before 2, because 2 relies on post-processing reading `.cpu.gz`. Item 3 can go with either.

