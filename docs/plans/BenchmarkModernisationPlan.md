# Benchmark modernisation: coordinating plan

Status: RECONCILED, REVIEWED, ALL OWNER DECISIONS RECORDED. The three detailed plans exist, have been cross-checked
against each other and against `main` (Section 4), and have been through a three-reviewer review (Section 9). All eight
open questions (OQ-1 to OQ-8) are answered and recorded in [Section 7](#7-decisions-from-the-project-owner) and at the
end of Section 9. Sections 4 and 9 are binding on the sub-plans. Nothing is implemented yet: the next action is to
start Phase 0 (see Section 3).

**Revision note (remote executor).** [`RemoteExecutorPlan.md`](RemoteExecutorPlan.md) was revised after this plan was
written. pdsh is **no longer being removed**: both transports stay as permanent backends behind one interface and the
backend is chosen automatically. Contract C1 changed as a result (typed command and result objects, one handle type).
Sections 2, 3, 5 (C1), 6, 8 and 9 (P3, P7 to P9) and OQ-8 below are updated to match. The 11 decisions are recorded in
that plan's Section 1.2, and its Section 8 lists every change to this document.

This is the high-level overview. The detail lives in three plan files:

| Plan file | Scope | Steps |
|-----------|-------|-------|
| [`RemoteExecutorPlan.md`](RemoteExecutorPlan.md) | One interface for local and remote commands with two permanent backends (pdsh and OpenSSH, auto-selected); migrate call sites; delete the legacy `common.py` pdsh code last | RE1 (RE1a to RE1c) to RE8 |
| [`ClientEndpointsPlan.md`](ClientEndpointsPlan.md) | Bring `client_endpoints` up to the project's typing and architecture standards and make it the target layer for FIO | CE1a, CE1b, CE2 to CE7 |
| [`FioConsolidationPlan.md`](FioConsolidationPlan.md) | Consolidate the five FIO modules into one benchmark class and one fio command builder for the workloads and non-workloads paths | FIO1 to FIO7 |

Where a sub-plan's text conflicts with this document, **this document wins** and the sub-plan carries a banner saying
so. The conflicts that were found are listed in [Section 4](#4-reconciliation-log).

## 1. Baseline

All three plans are written against `main`. The unmerged branch `ch_wip_fio_benchmark_integration` is a reference
prototype only (it has `benchmark/base_fio.py`, `iodepth.py`, `EndpointFioCommand`, `LibaioFioCommand` and a template
`Benchmark.run()`). Nothing here may depend on it being merged. Good ideas from it may be re-implemented.

[`MultiNodePostProcessingPlan.md`](MultiNodePostProcessingPlan.md) is assumed integrated into `main`. The workloads
output layout is canonical for both execution paths.

## 2. Is the ordering strictly serial?

No. The proposed order "remote executor, then client_endpoints, then FIO" is right about the direction of the
dependencies but too coarse. What each piece really needs:

| Consumer | Needs | Does **not** need |
|----------|-------|-------------------|
| FIO command unification (FIO0 to FIO3) | Only the `Endpoint` *types* (CE1a) for FIO2 | Any executor, any caller migration |
| `client_endpoints` rewrite (CE1b to CE5) | The `RemoteExecutor` interface and both executors (RE1) | `cluster/` migrated, legacy code deleted |
| Consolidated `Fio` class (FIO4, FIO5) | RE1 **to RE3** (see R7), CE1a to CE4b; CE5 for FIO5 | `cluster/` or `monitoring/` migrated, legacy code deleted |
| Migrating the remaining callers and deleting the legacy `common.py` pdsh code (RE4 to RE8) | All benchmarks migrated | FIO or `client_endpoints` being finished first |

The key points are that deleting the legacy `common.py` code is the last step and blocks nothing (the pdsh *backend*
stays), and that the small first slice of the remote-executor work (RE1) is what unblocks the other two plans.

```mermaid
graph TD
    RE1[RE1 interface plus both executors] --> CE1b[CE1b ClientEndpoints ABC]
    RE1 --> RE2[RE2 Benchmark lifecycle]
    RE2 --> RE3[RE3 Workloads.run]
    FIO0[FIO0 golden capture of legacy fio commands] --> FIO2
    CE1a[CE1a Endpoint types, no deps] --> FIO2[FIO2 unified FioCommand]
    FIO1[FIO1 iodepth.py] --> FIO2
    CE1b --> CE2[CE2 Ceph base, librbd, S3]
    CE2 --> CE3[CE3 block drivers]
    CE3 --> CE4[CE4 factory without global cache]
    CE4 --> CE4b[CE4b EndpointRegistry plus finalize hook]
    CE4b --> FIO4[FIO4 consolidated Fio class]
    RE3 --> FIO4
    FIO2 --> FIO4
    FIO3[FIO3 JSON extraction] --> FIO4
    FIO4 --> FIO5[FIO5 factory aliases]
    CE5 --> FIO5
    FIO5 --> FIO6[FIO6 post-processing parity]
    FIO6 --> FIO7[FIO7 retire legacy modules]
    CE4b --> CE5[CE5 remaining drivers]
    CE5 --> CE6[CE6 hsbench consumer]
    CE6 --> CE7[CE7 mypy gate]
    RE3 --> RE4[RE4 Elbencho cleanup]
    RE3 --> RE5[RE5 monitoring]
    RE3 --> RE6[RE6 cluster/ceph.py]
    RE3 --> RE7[RE7 remaining benchmarks]
    FIO7 --> RE7
    CE6 --> RE7
    RE4 --> RE8[RE8 delete legacy common.py pdsh code]
    RE5 --> RE8
    RE6 --> RE8
    RE7 --> RE8
```

## 3. Work order

| Phase | Work | Can run in parallel | Gate to leave the phase |
|-------|------|---------------------|-------------------------|
| **0, contract** | This document. RE1. CE1a | Yes | RE1 merged: `RemoteExecutor.start_command`, `RunningCommand`, `CommandSpec`, `CommandResult`, `PdshExecutor`, `AsyncSSHExecutor` and `get_executor()` exist and the parity suite passes on both. CE1a merged: `endpoint_types.py` exists |
| **1, foundations** | RE2, RE3. CE1b, CE2, CE3, CE4, CE4b. FIO0 to FIO3 | Three streams | RE3, CE4b and FIO0 to FIO3 merged |
| **2, consolidation** | FIO4, FIO5. CE5, CE6. FIO5 also needs CE5 because `rbdfio` uses the kernel-RBD driver | FIO and CE streams | `fio`, `librbdfio`, `rbdfio`, `kvmrbdfio`, `rawfio` all run through `Fio` |
| **3, retirement** | FIO6, FIO7. CE7. RE4 to RE8 | Three streams | Legacy `common.py` pdsh code and legacy FIO modules deleted (the pdsh backend stays); mypy override strata no longer list FIO or `client_endpoints` |

Phase 0 and the first half of phase 1 are small, so the three streams do not wait on each other for long.

## 4. Reconciliation log

These are the conflicts and gaps found when the three plans were read against each other and against `main`. Each was
checked in the code. "Resolution" is binding for all three plans.

| # | Finding | Resolution |
|---|---------|------------|
| R1 | **Names differ.** FIO plan uses `LibrbdEndpoints`, `KernelRbdEndpoints`, `KvmBlockEndpoints`, `RawBlockEndpoints`, `GenericEndpointsAdapter` and driver keys `kernel_rbd`, `kvm_block`, `raw_block`. The client_endpoints plan uses `LibrbdClientEndpoints`, `RbdKernelClientEndpoints`, `KvmBlockClientEndpoints`, `RawBlockClientEndpoints` and keys `rbd-kernel`, `kvm-block`, `raw-block` | The client_endpoints names win. They are the existing class and driver names. No adapter class: the other drivers are consumed through the factory directly |
| R2 | **Prefill owner.** The FIO plan said the target owns prefill and put `prefill(options)` on `ClientEndpoints`. The client_endpoints plan said the benchmark owns it | **Benchmark owns prefill**, executed through the single fio command builder. `ClientEndpoints` supplies targets only and never builds a fio command. This keeps one place that constructs fio commands |
| R3 | **Endpoint lifetime is unowned.** `cbt.py` calls `initialize()`, `initialize_endpoints()`, `prefill()` and `cleanup()` once per benchmark *class*, then calls `initialize_endpoints()` again before *every* run. Benchmark instances are rebuilt every iteration and for every parameter permutation (`benchmarkfactory.get_all`). The module-level cache in `client_endpoints_factory.py` is currently what stops every run re-provisioning. Removing it with "owned by the benchmark instance" would `rmpool`/`mkpool` on every run | A **run-scoped `EndpointRegistry`** (new module, see OQ-3) owns `ClientEndpoints` objects keyed by `(endpoints name or derived key)`. It is created once in `cbt.py` and handed to benchmarks. The process-wide global dict is still removed; the registry has an explicit lifetime and is trivially recreated in tests |
| R4 | **Endpoint semantics are ambiguous.** `get_endpoints_for_count(count)` slices `endpoints[:count]`, but `Endpoint` carries one `image` or `path`, and `endpoints_per_client` is per client. Slicing a flat list would cut across hosts. All clients also run one broadcast command today, relying on `` `hostname -f` `` expanding remotely | An `Endpoint` is a **per-client template**: index `n` on every client. Host-specific parts stay as the existing shell host token, resolved on the remote exactly as today. `get_endpoints_for_count(n)` returns the first `n` per-client templates. Explicit per-host commands are a possible later change (OQ-5) and are not needed for parity |
| R5 | **Endpoint fields.** FIO asked for `size_mb` and `procs_per_endpoint` | `size_mb: Optional[int]` is added to `Endpoint` (needed for the size check and the 90% margin). `procs_per_endpoint` is **rejected**: process count per target is a fio concept (`procs_per_volume`, `concurrent_procs`) and stays an option to the command builder, so endpoints stay usable by hsbench. `EndpointKind.S3` is valid only for hsbench; the fio builder raises on it |
| R6 | **"Single place" is not met if three command classes survive.** The FIO plan keeps `FioCommand`, `EndpointFioCommand` and a refactored `RbdFioCommand` | `FioCommand` becomes **one concrete class**. The engine-specific tokens come from a small table keyed by `EndpointKind`. `RbdFioCommand` and the new `EndpointFioCommand` are not created or are removed. `ElbenchoCommand` is untouched |
| R7 | **Dependency errors.** (a) FIO2 maps `Endpoint` objects but was listed as "start immediately"; (b) CE Step 1 imports `remote.factory`, so it is blocked on RE1 even though the types need nothing; (c) FIO4's acceptance criteria mock only `RemoteExecutor`, but `Benchmark.dropcaches/cleandir` and `Workloads.run()` still call `common.pdsh` until RE2 and RE3 | Split CE1 into **CE1a** (types only, no dependencies) and **CE1b** (the ABC). FIO2 needs CE1a. FIO4 needs **RE1, RE2 and RE3** |
| R8 | **`provision()` expansion could destroy data.** `create_rbd` calls `rmpool` then `mkpool`. The client_endpoints plan's "dynamic expansion" calls `provision(count)` again | `provision()` must be **additive and idempotent**. Growing from 4 to 8 images creates images 4 to 7 only. It never removes the pool or existing images |
| R9 | **`getclass()` collides after consolidation.** `cbt.py` keys one-time initialisation by `getclass()`, and `Benchmark.run_dir` embeds it. If all five legacy names become class `Fio`, a plan with both `librbdfio` and `rawfio` would initialise only the first and share one run directory | `Fio.getclass()` returns `self.config.get("benchmark", <lowercased class name>)`. `get_all` always sets `config["benchmark"]` (`benchmarkfactory.py:18`) and that key is already part of the archive-id hash, so ids do not change. The fallback is required: `get_object` is also called directly by tests and `tools/serialise_benchmark.py` with no `benchmark` key, and a `KeyError` there is swallowed and returns `None`. The `run_dir` segment changes from `LibrbdFio` to `librbdfio` (note in release notes). `cbt.py` does change, but only to create the registry and call `finalize()` (R3, R10); see P12 for the full signature list |
| R10 | **No teardown hook exists.** `cbt.py` calls `cleanup()` immediately after `prefill()`, *before* any run. So `teardown()` cannot live in `cleanup()`, and no plan said when `teardown()` runs. Today images, mounts and pools are left in place | Add an end-of-run `finalize(success)` hook, called from a `finally` in `cbt.py` (decided, OQ-4; full rules in C4): clean up after a successful run, keep everything after a failure, never remove anything CBT did not create. **This changes the default from today's "leave in place".** Needs a release note |
| R11 | **How workloads get endpoints is unspecified.** `Workloads` and `Workload` are built in `Benchmark.__init__`, before endpoints exist. Commands are generated lazily (`Workload.get_commands_list` builds on first use), which helps | `Workloads` gains a setter for a **target provider** `Callable[[int], Sequence[Endpoint]]`, called when commands are generated, so `volumes_per_client` sweeps work. `Workload._create_command_class` maps the benchmark type to the single `FioCommand` |
| R12 | **False claim in the FIO plan.** It said `BENCHMARK_TYPE_MAP` "already maps `fio`". It maps only `rbdfio`, `librbdfio`, `kvmrbdfio`, `rawfio`. A directory named `fio` would not be recognised by post-processing | Decide the single directory name (OQ-1). Whatever is chosen must be in the map, with a test |
| R13 | **Two plans both rewrite `benchmark/fio.py`.** FIO Step 4 and client_endpoints Step 6 | `benchmark/fio.py` is owned by **FIO4 only**. CE6 covers `hsbench` only |
| R14 | **Strict typing meets untyped callees.** `common`, `settings` and `cluster.*` are in the `ignore_errors` override, and `disallow_untyped_calls` flags calls into them. The existing convention (see `workloads/workloads.py`) is a narrow `# type: ignore[no-untyped-call]` at each call. Also `benchmark.fio`, `librbdfio`, `rbdfio`, `kvmrbdfio`, `rawfio` and `base_fio` sit in the relaxed second override | The plans use the existing narrow-ignore convention at the boundary and add no new override entries. FIO4 **removes** the FIO modules from the relaxed override; FIO7 removes the deleted ones. CE7 removes `client_endpoints_factory` |
| R15 | **Existing bugs the design removes by having one source of truth.** (a) `RbdFioCommand._RBD_DEFAULT_OPTIONS` is a class-level dict that `_parse_ioengine_specific_parameters` mutates in place. This is a latent hazard, not an active bug today, because `rbdname` and `pool` are always overwritten on every call. (b) With default config, the workloads path builds `--pool=cbt-rbdfio` and `--rbdname=cbt-fio-<host>-N`, while `librbdfio` creates pool `cbt-librbdfio` and images `cbt-rbdfio-<host>-N`; this only works if the user sets `poolname` and `rbdname` explicitly. (c) `direct=1` is hard-coded in `_REQUIRED_OPTIONS`, so a user `direct: 0` is ignored on the workloads path | The `Endpoint` carries the pool and image, so the command builder never re-derives them. (c) becomes a real option with default 1. Add a golden-string regression test for (b) and (c) *before* changing the code; (b) has been read from the code but not confirmed on a cluster |
| R16 | **Localhost short-circuit versus backticks.** RE plan adds a local fast-path to `AsyncSSHExecutor`. Fio names rely on remote shell expansion of `` `hostname -f` `` | The executor parity tests must include a command containing backticks and `$()`, run through both the local and remote paths |
| R17 | **Block device defaults are destructive.** `kvmrbdfio` runs `mkfs.ext4` on `block_devices` (default `/dev/vdb`); the FIO plan recommends "explicit list" yet keeps the default | Keep the legacy default for compatibility, but log a WARNING naming the devices before any `mkfs` or raw write |

## 5. Contracts (revised)

A plan may propose a change to a contract. It must flag it under "Contract changes" in its own file and it is
reconciled here.

### C1. `RemoteExecutor` (owner: RemoteExecutorPlan)

- `run_command(nodes, command: CommandSpec)` (blocking) and `start_command(nodes, command: CommandSpec) ->
  RunningCommand` (non-blocking). Both return or yield `list[CommandResult]`, one per host. `CommandSpec` and
  `CommandResult` are frozen dataclasses (arguments, `shell`, `check`, `timeout_sec`, `stdout_file`, `merge_stderr`,
  `stop_pattern`, `secrets`; node, stdout, stderr, returncode, duration). Argument lists are the default and are quoted
  for the caller; raw shell text needs `shell=True`.
- `RunningCommand` is one handle type: `poll`, `wait`, `stop`, `kill`, `has_failed` and a `with` block. A command is
  running when `start_command` returns.
- `push_file`, `pull_file`, `sync_files`, `make_remote_dir`, `clean_remote_dir`.
- `PdshExecutor` and `AsyncSSHExecutor` are **both permanent backends**. `get_executor()` picks one: `auto` (default,
  pdsh when it is fully usable, otherwise ssh), or the `remote_executor` setting forces `pdsh` or `ssh`. Callers never
  know which one is running, or whether a node is local or remote.
- Failures raise subclasses of `RuntimeError`. A per-command `check`, else the global `continue_on_error`, decides
  whether a failed host raises; timeouts and launch failures always raise.
- `nodes` is `Union[str, Sequence[str]]`; the string form is exactly what `settings.getnodes()` returns today.
- Executors are injectable by keyword argument and default to `get_executor()` (P20). `cbt.py` passes the executor
  explicitly once it owns the run. Nothing outside the executor factory constructs one directly.

### C2. `Endpoint`, `ClientEndpoints`, `EndpointRegistry` (owner: ClientEndpointsPlan)

- `Endpoint` (frozen dataclass): `kind`, `identifier`, `path`, `pool`, `image`, `device`, `url`, `access_key`,
  `secret_key`, `size_mb`. It is a per-client template (R4). Endpoints do not know about fio.
- `EndpointKind`: `DIRECTORY`, `RBD`, `BLOCK_DEVICE`, `FILE`, `S3`.
- `ClientEndpoints` ABC: `provision(max_count)` (additive, R8), `mount()`, `teardown()`, `initialize()`,
  `get_endpoints_for_count(n)`, plus the client read-ahead setting for block-backed drivers (replacing `client_ra` on
  the benchmark).
- Drivers keep their existing names; new `raw-block` and `kvm-block` drivers cover `rawfio` and `kvmrbdfio`.
- `EndpointRegistry` owns object lifetime for a run (R3). No process-wide cache.
- Existing `client_endpoints:` YAML keeps working unchanged. Legacy inline benchmark YAML is translated internally.

### C3. fio command construction (owner: FioConsolidationPlan)

- One concrete `FioCommand`. `Endpoint.kind` selects the engine tokens (R6). Used by workloads, non-workloads and
  prefill.
- Output layout is the workloads layout: `<run>/<benchmark dir>/numjobs-NNN/[total_iodepth-N/]iodepth-NNNNNN/output.<target>`.
- `iodepth.py` (shared) provides `total_iodepth` and per-target distribution to every FIO type.
- `FioCommand` accepts `startdelay`, `no_sudo`, `direct`, `end_fsync`, `log_iops`, `log_bw`, `log_lat`,
  `log_avg_msec`, and the block-size precedence `bssplit` over `bsrange` over `bs` over `op_size`.

### C4. Benchmark lifecycle (owner: this document, implemented by FIO4)

- `getclass()` returns the configured benchmark name (R9).
- `Fio` asks the `EndpointRegistry` for its endpoints in `initialize_endpoints()` and registers its required target
  count when constructed. `cbt.py` already materialises the first iteration's benchmarks before initialising
  (`first_iter_benchmarks`), so the registry can provision the maximum required count once.
- `Workloads` receives the target provider (R11).
- **End-of-run teardown (decided, OQ-4).** `cbt.py` calls `EndpointRegistry.finalize(success)` exactly once, in a
  `finally` block, after the last iteration:
  - `success` is true only if initialisation and every run completed without an exception. `cbt.py` today runs the
    initialise and prefill loop *outside* its `try`, and its bare `except` also catches `KeyboardInterrupt`; both
    must feed the flag, so an interrupted or failed run counts as a failure.
  - **Success:** remove the objects this run created (unmount, unmap, delete images, delete pools).
  - **Failure:** remove nothing. Log one WARNING that lists every object left behind (pool, images, mounts,
    mappings) and the commands to remove them by hand, so the evidence is kept for diagnosis.
  - **Never remove an object CBT did not create.** The registry records an object as owned only when `provision()`
    created it during this run; an image or pool that already existed is never owned. With
    `use_existing_volumes: true` nothing is created, so nothing is owned and `finalize()` is a no-op. This is also
    enforced inside `teardown()`, so a driver bug cannot delete a user's volumes.
  - Block devices (`raw-block`, `kvm-block`) are never wiped. `kvm-block` teardown unmounts and removes the mount
    directory only, and stops without deleting anything if the unmount fails (P1). A raw-block device has nothing to
    remove.
  - A failure inside `teardown()` is logged as a WARNING and does not change the run's return code.
  - Under `rebuild_every_test` the cluster is rebuilt for each test, so registry entries are invalidated on
    re-initialisation (P15) and there is nothing left to remove.
  - Opt-out: `teardown: false` keeps the objects after a successful run. This key is an addition (not requested), kept
    because default clean-up changes today's behaviour, where everything is left in place.

### C5. Shared rules

- Follow [`dev/coding-guidelines.md`](../dev/coding-guidelines.md): strict typing, no new override entries (R14), real
  objects with only the remote boundary mocked in tests, tests written first for central features and bugs.
- Each plan has ordered steps, test-backed acceptance criteria, risks and open questions, and lists its file changes
  so `STRUCTURE.md` can be kept up to date.

## 6. Decisions already made (no input needed unless you disagree)

| Topic | Decision | Reason |
|-------|----------|--------|
| Baseline | Plan against `main`, WIP branch is reference only | Keeps the FIO work independent of the `Benchmark.run()` refactor |
| Number of FIO benchmark classes | One (`Fio`); `librbdfio`, `rbdfio`, `kvmrbdfio`, `rawfio`, `fio` become YAML aliases | The five modules differ almost only in how the target is created and named |
| Target layer | `client_endpoints`, modernised | Already separates provisioning from running, already used by hsbench, already has NBD/FUSE/CephFS drivers |
| Output layout | Workloads layout for both paths | Newer code and what post-processing expects |
| `bssplit` / `bsrange` | Keep, with a documented post-processing limitation (reports need a fixed block size) | Dropping them breaks existing plans for no gain |
| Executor selection | `auto` by default: pdsh if fully usable, otherwise ssh. Both backends are permanent | A machine with pdsh behaves as before, a machine without it still runs, and systems that still use pdsh keep working |
| ssh concurrency | Bounded connection starts (default 32, configurable), for both backends | Avoids sshd `MaxStartups` drops on large clusters without starving later commands |
| `ControlMaster` | Not initially | Evaluate at RE6 |
| Factory location | `client_endpoints/factory.py`, with a thin shim at the old path | Keeps out-of-tree scripts working |
| `client_ra` | Moves into the block-backed endpoint drivers | The benchmark should not know about `/sys/block` paths |
| Per-host naming of RBD images | Existing host-token expansion on the remote (R4) | Behaviour-preserving; per-host commands can follow |

## 7. Decisions from the project owner

Each has a simple description and the options. My recommendation is first. A **Decided** line records the answer.
All eight are decided. The "Decided" line is binding; the options are kept only to show what was considered.

**OQ-1. What should the fio output directory be called?** Post-processing finds the benchmark type by looking for
`rbdfio`, `librbdfio`, `kvmrbdfio` or `rawfio` in the directory name (R12).

**Decided: (B), always `fio`.** The matcher in `run_result_factory.py` changes from substring to exact or token
matching, `fio` is added to `BENCHMARK_TYPE_MAP`, and tests cover ambiguous names (`fio` versus `librbdfio`).
Existing archives named `rbdfio`, `librbdfio`, `kvmrbdfio` and `rawfio` must keep resolving, so those keys stay in the
map. This work belongs to FIO6.
- (A) Always `rbdfio` for every FIO type. No post-processing change and existing archives still work, but `rbdfio`
  is a misleading name for a raw device. *Recommended for now; the rename can be a separate, mechanical change.*
- (B) Always `fio`, and add it to the map. Accurate, but touches post-processing and tests. Note that
  `get_run_result_from_directory_name` uses substring matching (`if benchmark_type in directory_name`), and `fio` is
  a substring of every other FIO name, so this option also needs the matcher changed to exact or token matching, with
  tests for ambiguous names.
- (C) Keep the legacy name per alias. Preserves the old names but defeats the single code path.

**OQ-2. Should the five legacy names keep their own defaults?**

**Decided: (A), each legacy alias carries a small defaults profile.** Existing plans behave as today; a plan that uses
`benchmark: fio` gets the unified defaults. The profiles live in one table (one module-level mapping), and the FIO
plan's differences matrix is the source for its contents. The alias profile is applied to defaults only, so any value
the user sets explicitly always wins.

They differ in small ways: `fio_out_format`,
`idle_monitor_sleep` (60 seconds for `librbdfio`/`rbdfio`, none for the others), `time`/`ramp` defaults, the 0.9 size
factor, `sudo` handling, `direct`.
- (A) Each alias carries a small defaults profile, so an existing test plan behaves as it does today. A new `fio`
  test plan gets the unified defaults. *Recommended: zero surprise for existing users and the differences become
  visible in one table.*
- (B) Unify the defaults for every name now. Simplest, but changes timing and output for existing plans (for
  example a 60 second idle pause appears or disappears).
- (C) A mix: unify the pure bugs (`str(None)` for `time`, `end_fsync` omissions) and keep real behaviour differences
  per alias.

**OQ-3. Who owns endpoint lifetime across a run?** Needed because benchmark instances are rebuilt every iteration (R3).

**Decided: (A), a run-scoped `EndpointRegistry` created once in `cbt.py` and passed to benchmarks.**
- (A) A new run-scoped `EndpointRegistry` created in `cbt.py`. *Recommended.*
- (B) Keep a cache inside the factory, but make it an instance (not module-level) created by `cbt.py`. Smaller, but
  the factory then has hidden state.
- (C) Store endpoints on the cluster object, which already lives for the whole run. No new module, but couples the
  cluster to the client layer.

**OQ-4. When, if ever, should created pools, images and mounts be removed?**

**Decided (owner's own rule, not one of the options below): clean up at the end of a run, but keep everything if the
run failed, and never remove anything when `use_existing_volumes` is set.** The rules are in C4 and R10. Two points
were made explicit when recording it: (1) "never remove" is enforced as "only remove what this run created", which
covers `use_existing_volumes` and also protects pre-existing pools or images; (2) this is a change from today's
behaviour, so the opt-out `teardown: false` exists and the change needs a release note. The cluster-level
`use_existing` setting (default `True`) is about whether CBT builds the Ceph cluster and is **not** what this rule
refers to; CBT never tears down the cluster.

Options as originally put:
- (A) Keep today's behaviour (leave in place) by default; add a `finalize()` hook called once from `cbt.py` after
  the last iteration, which tears down only when `teardown: true` is set.
- (B) Always tear down at the end of the run. Cleaner clusters, but destroys data people may want to inspect.
- (C) No hook; document manual cleanup.

**OQ-5. Broadcast commands or one command per host?** Today one command string goes to all clients and relies on
`` `hostname -f` `` expanding on each.

**Decided: (A), keep the broadcast command with host tokens.** `Workloads.run()` fan-out is unchanged. The host-token
expansion stays isolated in one helper (P18). Per-host commands (different devices per host) remain a possible later
change and are not needed for parity.
- (A) Keep broadcast with host tokens. Behaviour-preserving. *Recommended.*
- (B) Build one command per host from explicit names. Removes shell expansion, allows different devices per host
  and makes quoting simpler, but changes how `Workloads.run()` fans out and needs more tests.

**OQ-6. Is the consolidation allowed to add a new module (`client_endpoints/registry.py`) and change `cbt.py`
slightly (create the registry, call `finalize()`)?** The project rules ask before new modules or lifecycle changes.
This is implied by OQ-3 and OQ-4, but it is stated separately so it is not assumed.

**Decided: yes.** Implied by the OQ-3 and OQ-4 decisions. The `cbt.py` change is limited to: creating the registry,
moving the initialise/prefill loop inside the `try` so failures are seen, tracking a success flag, and calling
`finalize(success)` from a `finally`.

## 8. Rollout and risk

- Each phase leaves `main` working. The legacy modules stay until FIO7, and the factory can be pointed back at them
  if a target driver regresses (rollback).
- The largest user-visible changes are: the output directory layout for the five legacy non-workloads paths
  (OQ-1, OQ-7); the new default clean-up of created pools, images and mounts after a successful run (OQ-4); and the
  `run_dir` segment changing from `LibrbdFio` to `librbdfio` (R9). Defaults for existing plans do not change (OQ-2 =
  A). Each needs a release note and a worked example in the user docs, as the coding guidelines require.
- Deleting the legacy `common.py` pdsh code (RE8) is deliberately last and independent. The pdsh *backend* is kept.
  The three plans can all be accepted without committing to its date.
- The remote executor changes that users can see (all need release notes): `continue_on_error` now applies to remote
  commands; the backend is picked automatically; `clean_remote_dir` is limited to `tmp_dir`; `sync_files` uses one
  layout; shared `ssh_args` setting. The full list is in RemoteExecutorPlan Section 6.

## 9. Review findings (second pass) and resolutions

The four documents were reviewed by three independent reviewers (internal correctness, security and testing,
consistency and architecture). Findings that more than one reviewer raised, or that were confirmed against the code,
are below. Items marked "verified" were re-read in the code by the coordinator. Like Section 4, these resolutions are
binding on the sub-plans. Findings that were stylistic, or already covered by an earlier entry, were dropped.

| # | Finding | Resolution |
|---|---------|------------|
| P1 | **Destructive block-device operations.** `KvmBlockClientEndpoints.mount()` runs `mkfs.ext4 -F` and `get_endpoints_for_count` re-enters `mount()` when growing, so a sweep from 1 to 2 volumes would reformat a prefilled device. The legacy command has no `-F`. Teardown as sketched does `umount ... \|\| true` then `rm -rf`, which deletes live data if the umount fails (raised by all three reviewers) | `mkfs` moves into `provision()`, runs once per device, and only after a safety check (device is not mounted, is not the root device, has no filesystem signature unless a `force` flag is set). Drop `-F`. `mount()` is idempotent and never formats. Growing past `len(block_devices)` raises a clear `ValueError`. Teardown is `umount` then `rmdir`, never `rm -rf`, and stops if the umount fails. Acceptance tests: grow 4 to 8 issues no `mkfs`, no `rmpool`; the R17 warning names the devices |
| P2 | **`start_command` must start the process immediately.** The RE plan describes `start_command` creating asyncio tasks that run in `wait()`. The existing code uses `asyncio.run()` per call (`remote/async_ssh.py:65`), so nothing would run during the ramp sleep or monitoring, and sequential `wait()` calls would serialise fio (verified, raised by two reviewers) | The handle owns processes that are already running when `start_command` returns, either `Popen`-style children or a dedicated background event-loop thread. Acceptance test: start two `sleep 2` commands, assert both are still running before `wait()`, and that total elapsed time is about 2 s, not 4 s |
| P3 | **`sync_files` layouts differ.** `rpdcp` writes `<local_dir>/<basename>.<host>` (`common.py:217-235`), the ssh executor writes `<local_dir>/<host>/<basename>` (`remote/async_ssh.py:161-170`). Multi-node post-processing groups on the `.<host>` suffix. Also `PdshExecutor.sync_files` would delegate to `common.sync_files`, which ignores `nodes` (verified, raised by two reviewers) | One canonical layout, the `rpdcp` one, produced by **both** executors. `PdshExecutor.sync_files` must honour `nodes`. A layout-parity test builds a real directory tree with fake `scp`/`rpdcp` shims on `PATH` and compares the trees. This is a gate for RE3 (both backends stay supported, so the layouts must agree before any caller migrates) |
| P4 | **`exists()` semantics are not specified.** `cbt.py` skips `initialize` when `exists()` is true but still calls `run`, and today `initialize` is what creates the archive directory for `librbdfio`. The five legacy `exists()` implementations check different paths (`out_dir` for `rbdfio`/`kvmrbdfio`/`librbdfio`, `archive_dir` for `fio`) and `rawfio` has none (verified) | `Fio.exists()` checks the single canonical output directory. FIO4 must keep any `sync_files` side effect that creates the archive directory, or replace it explicitly. Add a lifecycle test that drives the `cbt.py` init and run loops with real benchmark objects (remote mocked) for all five aliases, on both a fresh and an existing archive. Document the overwrite policy for a re-run into an existing archive |
| P5 | **Pool deletion and `use_existing_volumes`.** `create_rbd` calls `rmpool` then `mkpool` and the driver has no `use_existing_volumes` concept. A user who points `poolname` at an existing pool without that flag loses the pool (inherited from legacy). The plan's translation passes `pool_name` but legacy reads `poolname` | CE2 includes a config-key mapping table with a test. Acceptance tests: `use_existing_volumes: true` issues zero `rmpool`, `mkpool` and `rbd create` calls; additive grow never calls `rmpool`. Before any `rmpool` of a pool that was named by the user, log a WARNING naming the pool |
| P6 | **Secrets in repr and logs.** `Endpoint` has `access_key` and `secret_key` fields, so a debug log of an endpoint leaks them. `common.py` already logs full command args at DEBUG and `hsbench` puts credentials on the command line. `rgws3_client_endpoints.py` hardcodes default keys | `field(repr=False)` on both keys, with a test that `repr(endpoint)` contains neither. Redaction of known secret values in command logging is in scope for RE1. Hardcoded default S3 keys are listed as a known issue and left to the owner (not changed here) |
| P7 | **Localhost short-circuit is unsafe with mixed node lists.** `get_localnode` looks only at the first node (`common.py:164-173`), and `settings.uniquenodes` returns a set, so `localhost,hostB` may run only locally (verified) | `AsyncSSHExecutor` short-circuits only when the node list has exactly one entry and it is local. Parity tests cover `localhost,hostB` and `hostB,localhost`. **Amended by owner decision (RemoteExecutorPlan D12):** neither backend short-circuits a mixed list; only a node list with exactly one local entry runs as a local process, and every entry of a mixed list goes through the transport. With two permanent backends a divergence here would be permanent |
| P8 | **The parity suite cannot prove equivalence.** Both executors are tested with mocks, and pdsh without `-S` returns exit status 0 even when a remote command fails, so per-host exit statuses cannot be reproduced. `CheckedPopenLocal.communicate` prefixes `host: ` once for the whole output, not per line (verified), so a line-prefix parser mis-attributes continuation lines | RE1 adds a spike that records real pdsh output for success, failure and multi-line output (pdsh is not guaranteed to be installed in CI, so the fixtures are captured once and committed). Parity tests use fake `pdsh`/`ssh`/`scp` shim executables on `PATH` and are permanent, because both backends are. **Changed by owner decision (RemoteExecutorPlan D8):** `PdshExecutor` runs `-S` and parses pdsh's own per-host failure messages to give a per-host status; if a failing host cannot be identified it marks **all** hosts failed, so the worst case is pessimistic, never a false pass. pdsh output is parsed as a whole |
| P9 | **Hardening decisions are in risk text only.** The concurrency bound, `ConnectTimeout`, a per-command timeout, remote kill, `continue_if_error` defaults, `StrictHostKeyChecking` and the `pdsh_ssh_args` setting do not appear in any step or acceptance criterion. `kill()` on a handle stops only the local ssh process, so a remote fio keeps writing to the RBD image | RE1 and RE3 scope and acceptance criteria include: bounded connection starts tested with N greater than the bound; `ConnectTimeout`; a per-command timeout; remote kill by **exact PID with a start-time check** (RemoteExecutorPlan D4) in `cleanup`, `stop` and `kill`, with an optional per-command `stop_pattern` for tools that fork instead of the old `pkill -f`; `check=True` for fio fan-out plus a completeness check (one `output.N` per host); partial-host failure, non-zero exit and timeout tests; one shared `ssh_args` setting honoured by both backends with `pdsh_ssh_args` as a legacy alias, and host `:port` entries parsed once (D10); an explicit decision on `StrictHostKeyChecking` (carried into OQ list as OQ-8) |
| P10 | **No golden capture before deletion.** Risk text in the FIO plan mentions golden parity, but no step records the legacy command strings before the modules are changed, and Step 7 deletes them. `tests/test_bm_*.py` compare `__dict__` to `tools/baseline.json` and assert no command strings; they fail when the modules are removed, and no plan migrates them | New step **FIO0**: record the prefill and run command strings for each alias from the existing code, as committed fixtures, before any change. FIO5 and FIO7 gate on parity with those fixtures, with each intentional difference listed. A step migrates or replaces the baseline tests and `tools/baseline.json` / `tools/serialise_benchmark.py`, cross-referenced to `UnitTestReviewPlan.md` |
| P11 | **JSON extraction can write empty or wrong data.** Legacy `parse` opens `json_output.N` for writing before scanning, and post-processing reads `data["global options"]["bs"]` from that file | Scan every `{` offset and accept only an object that has `jobs` and `global options`. Write the file atomically and only on success. On failure write nothing and flag the host. Tests: banner text containing `{`, empty output, truncated output, two objects |
| P12 | **Constructor and factory signature changes are unlisted.** Passing the registry and the executor needs new parameters on `get_all`, `get_object` and `Benchmark.__init__`, which `tools/serialise_benchmark.py` and the `test_bm_*` tests also call. Also, a factory adapter that injects keys into `config` before `Benchmark.__init__` changes the `id-<hash>` archive directory for every existing plan (verified: the hash is computed from `config.items()`) | Each plan lists the signature changes it makes and their callers. New parameters are keyword-only with defaults, so existing callers are unaffected. Injected keys are never written into `config`; alias handling stores them on the instance after `super().__init__`. A test asserts that the `id-` hash is unchanged for the existing YAML fixtures |
| P13 | **The non-workloads path has no defined output path, and orchestration would be duplicated.** The FIO plan adds `Fio._run_io_loop` and `_build_non_workload_options`, duplicating `Workload._create_commands_from_options` and `Workloads.run` (ramp, monitoring, launch-all-then-wait). With `run_dir` as the output directory, results land in `rbdfio.<host>/numjobs-..` and post-processing, which looks for the benchmark type one level below, raises `NotImplementedError` | A non-workloads configuration is run as **one implicit workload** through `Workloads`. This gives one orchestration path, one command path, and a workload-name segment in the output path. The name of the implicit workload is OQ-7. `_run_io_loop` and `_build_non_workload_options` are dropped from the FIO plan |
| P14 | **The `FioCommand` input contract is undefined.** `Command.__init__` takes `dict[str, str]` and the coding guidelines say values reach command classes as strings. The FIO plan passes `Endpoint` objects and references a `_raw_options` attribute that does not exist | `FioCommand` stays option-driven. A single function `fio_target_options(endpoint) -> dict[str, str]` in `command/fio_command.py` (next to the engine-token table) converts an `Endpoint` into the string options (`ioengine`, `pool`, `rbdname`, `filename`, `name`). `command/` imports `client_endpoints.endpoint_types` for the value types only (one direction, no behaviour). The provider type alias lives in `cbt_types.py`. The command builder raises if `pool` or `image` is missing and never re-derives names |
| P15 | **`EndpointRegistry` had no owner, and it can go stale.** It appears in the contract but in no step or file list. Under `rebuild_every_test`, `cbt.py` re-initialises the cluster for each test and the registry would hold pools that no longer exist | New step **CE4b** adds `client_endpoints/registry.py`, its interface (including the derived key for legacy inline configs), `finalize()`, tests and the STRUCTURE.md entry. Entries are invalidated when the cluster is re-initialised, with a test. FIO4 consumes the registry. CE5 now precedes FIO5 (the `rbdfio` alias needs the kernel-RBD driver) |
| P16 | **Features can be dropped silently.** `create_recovery_image()` is used by `fio` for background recovery, and `librbdfio` has `create_report`, `check_pg_autoscaler`, `data_pool_profile`, idle and pool monitoring and the `prefill` dict. `fio` uses `prefill` as a bool and `librbdfio` as a dict. None are mapped in the new design | The FIO plan gains a **feature inventory** table: each feature of each legacy module marked carried over (and where) or deliberately dropped (and why). `create_recovery_image()` is part of the `ClientEndpoints` contract. A semantics table covers `prefill`, `force_prefill` and `use_existing_volumes` (see `ForcePrefill.md`) |
| P17 | **Layer leaks.** `teardown()` is specified to `killall fio` inside `client_endpoints/`, which contradicts "endpoints do not know about fio". `Endpoint.shell_token` and the FIO plan's `endpoint.pool or "cbt-rbdfio"` fallbacks re-derive names in the wrong layer | Killing fio is the benchmark's `cleanup()`. `shell_token` is removed: the endpoint's `image` or `path` field already holds the template including the host token (R4). No default pool or image names exist in the command layer (P14) |
| P18 | **Unquoted interpolation in new commands.** `block_devices`, `poolname`, `rbdname` and workload names go unquoted into `mkfs`, `mount`, `rm` and fio arguments, and the `clean_remote_dir` guard accepts any absolute path other than `/`. The fio command splits names on spaces | Use `shlex.quote` for every interpolated value, except the host token (R4). Validate device paths and pool, image and workload names against a safe-name pattern, with one negative test per field. `clean_remote_dir` accepts only paths under `tmp_dir`. Host-token expansion is the one place where shell metacharacters are intentional and it is isolated in one helper |
| P19 | **Missing deliverables.** `docs/ARCHITECTURE.md` (describes a `base_fio.py` that does not exist on `main`), user docs and example YAML with worked examples (required by the coding guidelines), `post_processing/run_results/run_result_factory.py` and its test, `tools/baseline.json`, `tools/serialise_benchmark.py`, and `pyproject.toml` appear in no file list | Each plan's file list gains these. FIO plan: `docs/ARCHITECTURE.md`, `docs/Workloads.md`, `docs/ForcePrefill.md`, `docs/TestPlanSchema.md`, the example YAML files, `run_result_factory.py`, `pyproject.toml`. Step acceptance requires the doc change in the same commit as the behaviour change |
| P20 | **C1 contradicts the sub-plans.** C1 says executors are "never constructed deep inside a class", but the RE and CE plans use `remote or get_executor()` inside constructors | C1 is relaxed to "injectable by keyword argument, defaulting to `get_executor()`". `cbt.py` passes the executor explicitly once it is the owner of the run |
| P21 | **`kvm-block` yields one endpoint per device.** Legacy `kvmrbdfio` mounts one device and creates several file targets (`fio0.img` and so on) inside it, so `volumes_per_client: 4` would return one endpoint | `KvmBlockClientEndpoints.get_endpoints_for_count(n)` yields `n` file endpoints (`kind=FILE`) inside the mounted directories, matching legacy. `EndpointKind.FILE` therefore has a producer. This is checked against `benchmark/kvmrbdfio.py` in CE3 |
| P22 | **Stale text left in the sub-plans after the banners.** FIO plan still lists `command/endpoint_fio_command.py` and the rejected class names (`LibrbdEndpoints` and so on) in its steps and acceptance criteria; the CE plan's `Endpoint` snippet lacks `size_mb`, and its `BlockClientEndpoints.__init__` omits `remote`, so the factory call `cls(config=, cluster=, remote=)` would raise `TypeError` | Corrected in place in the sub-plans (done in this pass). The class diagram and method names in the FIO plan (`get_endpoints()` and so on) are replaced by the C2 names |

### Questions added by the review

**OQ-7. What should the implicit workload be called for a non-workloads configuration (P13)?** The name becomes a path
segment (`<run>/<name>.<host>/...`) and is what post-processing groups on.

**Decided: (A), the benchmark name from the YAML** (`librbdfio`, `rawfio`, `fio` and so on). No new key.

How OQ-1 and OQ-7 combine. They control two different segments of the output path, so they do not conflict:

| Segment | Source | Value for a `librbdfio` non-workloads config |
|---------|--------|-----------------------------------------------|
| Workload directory | OQ-7: the YAML benchmark name (plus `.<host>` after sync) | `librbdfio.<host>` |
| Benchmark-type directory | OQ-1: `FioCommand.benchmark` | `fio` |
| Remainder | Workloads layout (C3) | `numjobs-NNN/[total_iodepth-N/]iodepth-NNNNNN/output.N` |

Full example: `<id>/librbdfio.client1/fio/numjobs-001/iodepth-000032/output.0`. Post-processing receives the workload
directory and inspects the entries inside it, so it sees `fio`. The workload directory name itself is not matched
against `BENCHMARK_TYPE_MAP`, so a workload called `rawfio` does not confuse the type detection. Consequences to build
in: (1) the YAML benchmark name must be dot-free (it already is, since it is a Python-identifier-like key; add a
validation and test, because post-processing splits on the first dot); (2) a configuration that defines real
`workloads:` and is also non-workloads cannot exist, so there is no name clash; (3) the `fio` entry added to
`BENCHMARK_TYPE_MAP` requires exact or token matching, because with substring matching an old `rbdfio` archive would
match both `rbdfio` and `fio` (FIO6, with a test for both).
- (A) The benchmark alias from the YAML (`librbdfio`, `rawfio`, ...). Predictable and needs no new key.
  *Recommended.*
- (B) A fixed name such as `default`. Identical across aliases, but two aliases in one plan would collide.
- (C) A new optional `name` key, defaulting to (A). Most flexible, one more option to document.

**OQ-8. Host key checking for the ssh executor (P9).** The current code uses `StrictHostKeyChecking=no`.

**Decided: (B), default to `StrictHostKeyChecking=accept-new`** on both backends (RemoteExecutorPlan D13). This
**supersedes the earlier decision (A), keep `no`**: the revised RE plan makes ssh a permanent backend selected by
`auto` (D6), so the transition rationale no longer applies. The shared `ssh_args` setting (D10) overrides it, so a
site that needs `no` or `yes` sets that there. A node reinstalled with a new host key fails until its old key is
removed from `known_hosts`, which needs a release note.
- (A) Keep `no`, to match the old pdsh behaviour and avoid breaking existing clusters. *Superseded.*
- (B) Default to `accept-new`. Safer, but may fail on clusters with reinstalled nodes. *Decided.*
- (C) Require `yes` and a populated known_hosts. Strictest, most disruptive.
