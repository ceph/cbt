# Remote Executor Plan: one interface, pdsh and OpenSSH backends

**Status:** Implementation plan (revised; 15 owner decisions D1 to D15 recorded in Section 1.2, no open questions)  
**Owner:** Remote Executor Sub-agent  
**Tracker:** [Ceph Tracker #80193](https://tracker.ceph.com/issues/80193) (pdsh is dropped from Rocky Linux 10)  
**Parent Contract:** [`docs/plans/BenchmarkModernisationPlan.md`](BenchmarkModernisationPlan.md) (C1 and C4; changes flagged in Section 8)  
**Background & Context:** [`docs/ReplacingPdsh.md`](../ReplacingPdsh.md)

---

> **Reconciliation notice.** [`BenchmarkModernisationPlan.md`](BenchmarkModernisationPlan.md) Section 4 (R1 to R17) and
> Section 9 (P1 to P22) are binding unless Section 8 of this document flags a change to them. Step numbers RE1 to RE8
> are unchanged, because the master plan refers to them.
>
> **What changed in this revision.** The earlier plan retired pdsh. That is no longer the goal. Some systems still
> use pdsh, so **both transports stay supported permanently** behind one interface. Callers never know, and never
> need to know, which transport runs a command or whether the target is local or remote. If pdsh is dropped upstream
> later, that is a small, separate change: delete one backend.

## 1. Goals, non-goals and decisions

### 1.1 Goals

1. **One interface for everything.** Benchmarks, workloads, monitoring, cluster setup and client endpoints import one
   thing from `remote/` and run commands, copy files and start background jobs through it. The same call works for
   the coordinator itself, for remote nodes, and for a mixed list.
2. **Two permanent backends.** `PdshExecutor` (pdsh/pdcp/rpdcp) and `AsyncSSHExecutor` (OpenSSH via `asyncio`).
   The backend is picked automatically. A user can force either.
3. **Identical behaviour from both backends** for everything the interface promises (Section 3.7 lists the
   promises). Where a backend cannot match, the difference is documented, tested and visible in the logs.
4. **Safe by default.** Commands are built from argument lists and quoted for you. Raw shell text needs an explicit
   marker. The local launch of `ssh`/`pdsh` never uses a shell.
5. **No orphans.** Anything started in the background can be stopped, including the process on the remote node.
6. **Incremental.** Every step leaves `main` working. Old callers keep using the old `common.py` code until they
   are migrated, and the old code is deleted only in the last step.

### 1.2 Decision record (all decided by the project owner)

| # | Topic | Decision |
|---|-------|----------|
| D1 | What a caller passes | A **structured command object** (`CommandSpec`) for everything. Every call site is rewritten during migration. |
| D2 | What comes back | A **result object** (`CommandResult`) per host, with named fields. Replaces the 4-tuple in C1. |
| D3 | Background jobs | **One handle type** (`RunningCommand`) with `wait`, `poll`, `stop`, `kill` and a `with` block. |
| D4 | Stopping a remote process | **Exact PID by default**, with an optional per-command `stop_pattern` for tools that fork. |
| D5 | Shell | **Argument list is the default and is quoted for you.** Raw shell text needs `shell=True`. |
| D6 | Choosing a backend | **`auto` is the default**: pdsh if fully usable, otherwise ssh. `pdsh` or `ssh` forces one. A forced `pdsh` that is missing **fails fast**. |
| D7 | Output to a file | **Minimal**: `stdout_file` and `merge_stderr`, safely quoted. No fetching of the file's tail on failure. |
| D8 | pdsh per-host status | Use `-S` and **parse pdsh's own per-host failure messages**, backed by captured real output. If a failing host cannot be identified, mark **all** hosts failed. |
| D9 | Where code lives | pdsh code is moved into `remote/pdsh_executor.py` (typed). New `remote/nodes.py` holds node parsing and local-host detection. **No wrappers in `common.py`.** Callers are migrated in separate steps and the originals are deleted last. |
| D10 | ssh options | One shared **`ssh_args`** setting honoured by both backends. `pdsh_ssh_args` stays as a legacy alias. `host:port` is parsed once, in `remote/nodes.py`. |
| D11 | Failure rule | Errors are richer **subclasses of `RuntimeError`**. Per-command `check`; if unset, the global `continue_on_error` applies to **local and remote**. **Timeouts always raise.** |
| D12 | Mixed node lists | **Neither backend short-circuits a mixed list** such as `localhost,hostB`. Every entry goes through the transport; only an exact single local node runs locally. Amends master plan P7. |
| D13 | Host-key checking | Default is **`StrictHostKeyChecking=accept-new`** on both backends. `ssh_args` overrides it. Supersedes master plan OQ-8's "keep `no`". |
| D14 | New module | `remote/remote_types.py` is approved (types and exceptions). |
| D15 | Default stop signal | **SIGINT**, matching the existing monitors. A caller can pass another signal. |

### 1.3 Non-goals

- No `sudo`, `env`, `cwd` or `user` fields on `CommandSpec`. A field that both backends cannot honour is not in the
  object. Callers write `["sudo", "rm", ...]` as they do today. The ssh user still comes from `settings.cluster["user"]`.
- No `dropcaches` or other benchmark logic in the transport layer. That stays in `Benchmark`.
- No batch runner (`run_batch`). Nothing in the codebase asks for one.
- No ControlMaster multiplexing in this plan. Evaluate after RE6 with measurements (decided, OQ-5).

---

## 2. Current-state analysis and call-site inventory

### 2.1 What exists today

- **[`remote/remote_executor.py`](../../remote/remote_executor.py):** the `RemoteExecutor` ABC. `run_command(nodes, command: str, continue_if_error=True)` returns `list[tuple[str, str, str, int]]`; plus `sync_files`, `run_command_with_error_checking`, `make_remote_dir` and `clean_remote_dir`. It has a TODO for a pdsh-backed executor that was never written.
- **[`remote/async_ssh.py`](../../remote/async_ssh.py):** `AsyncSSHExecutor`. Uses `asyncio.create_subprocess_exec` and `ssh -o BatchMode=yes -o StrictHostKeyChecking=no [-l user]`. Uses `asyncio.run()` per call and has no `ConnectTimeout`, concurrency bound, timeout or localhost short-circuit. It imports `expanded_node_list` from `common`.
- **[`common.py`](../../common.py):** the pdsh code (`pdsh`, `pdcp`, `rpdcp`, `scp`, `rscp`, `CheckedPopen`, `CheckedPopenLocal`, `sh`) and the helpers both backends need (`Localhost`, `get_localnode`, `expanded_node_list`, `make_remote_dir`, `clean_remote_dir`, `sync_files`). It is untyped and in the mypy `ignore_errors` group.
- **Only consumer of the executor:** [`benchmark/elbencho.py`](../../benchmark/elbencho.py). Everything else calls `common.py` directly.

### 2.2 Semantic differences between the two transports today

The target column is what the **interface** promises, whichever backend runs.

| Semantic area | `common.pdsh` / `CheckedPopen` | `AsyncSSHExecutor` (current) | Target contract |
| :--- | :--- | :--- | :--- |
| **Launch handle** | Non-blocking `CheckedPopen`; caller calls `communicate()` | Blocking only | `run_command` (blocking) and `start_command` returning `RunningCommand`. The process is running when `start_command` returns (P2) |
| **Result** | Host-prefixed text from `communicate()` | `(host, stdout, stderr, status)` tuple | `CommandResult` per host (D2). Output is not stripped. Only pdsh's `host: ` prefix is removed |
| **Per-host status** | One overall status for the whole run | Exact, per host | One status per host. Exact on ssh; on pdsh as precise as `-S` and its messages allow (D8) |
| **Localhost** | `get_localnode` looks at the **first** node only, then runs locally | Always ssh to itself | Short-circuit only when the list is exactly one local node (P7, D12). Mixed lists are never short-circuited on either backend |
| **Failure rule** | `continue_if_error` argument defaults to True; the global setting is read only by `sh()` | Argument only | `CommandSpec.check`, else global `continue_on_error`, for local and remote (D11) |
| **Quoting / shell** | Command text goes to the remote login shell | Same | Argument lists are quoted for you. Raw text needs `shell=True`. Backticks and `$()` still expand on the node when `shell=True` (R16) |
| **Node list** | Comma string, `^file`, `host:port` | `expanded_node_list` | `str` or `Sequence[str]`, parsed once in `remote/nodes.py` |
| **Fan-out** | `pdsh -f len(nodes)` | Unbounded `gather` | Bounded, default 32, on connection starts (Section 3.5) |
| **File copy** | `pdcp`, `rpdcp` (`<basename>.<host>` layout), `scp`, `rscp` | `scp -r` into `<host>/<basename>` | `push_file`, `pull_file`, `sync_files`; **one canonical layout**, the `rpdcp` one (P3) |
| **Timeout** | None | None | Per-command `timeout_sec`; always raises `CommandTimeoutError`; remote process is killed |
| **ssh options** | `PDSH_SSH_ARGS` from `pdsh_ssh_args` | Fixed | Shared `ssh_args` (D10) |

### 2.3 Comprehensive call-site inventory across the codebase

A full scan of `common.pdsh`, `common.pdcp`, `common.rpdcp`, `common.scp`, `common.rscp`, `common.make_remote_dir`, `common.clean_remote_dir`, and `common.sync_files` across `main`:

```
========================================================================================
MODULE                  FILES   CALL SITES  KEY OPERATIONS
========================================================================================
benchmark/              12      96          fio family (fio, librbdfio, rbdfio, rawfio,
                                            kvmrbdfio), radosbench, hsbench, getput,
                                            cosbench, cephtestrados, benchmark.py base
client_endpoints/       7       19          ceph, librbd, rbd-kernel, rbd-fuse, rbd-tcmu,
                                            rbd-nbd, cephfs-kernel, cephfs-fuse
cluster/ceph.py         1       173         Ceph daemon lifecycle, ceph CLI, OSD setup,
                                            3x pdcp (conf/keyring/monmap), 2x rscp
monitoring/             6       18          blktrace, collectl, perf, top, osd_pid, base
workloads/workloads.py  1       6           make_remote_dir (2), pdsh (4)
common.py (definitions) 1       27          pdsh, pdcp, rpdcp, scp, rscp, helpers
tests/                  10      110         test_common, test_monitoring_*, test_bm_*,
                                            test_workloads, test_async_ssh
remote/                 2       10          remote_executor.py, async_ssh.py
----------------------------------------------------------------------------------------
TOTAL                   40      459 occurrences
========================================================================================
```

#### Detailed breakdown by category

1. **Base Framework & Workloads (11 calls):**
   - [`benchmark/benchmark.py`](../../benchmark/benchmark.py:131): 3x `pdsh` (`dropcaches`, `sudo rm -rf run_dir`), 1x `clean_remote_dir`, 1x `make_remote_dir`.
   - [`workloads/workloads.py`](../../workloads/workloads.py:100): 4x `pdsh` (pre-workload script, exerciser command launch), 2x `make_remote_dir`.
2. **FIO Family Benchmarks (54 calls):**
   - [`benchmark/librbdfio.py`](../../benchmark/librbdfio.py:121): 3x `pdsh`, 2x `make_remote_dir`, 1x `clean_remote_dir`, 2x `sync_files`.
   - [`benchmark/fio.py`](../../benchmark/fio.py:67): 3x `pdsh`, 2x `make_remote_dir`, 1x `clean_remote_dir`, 1x `sync_files`.
   - [`benchmark/rbdfio.py`](../../benchmark/rbdfio.py): 9x `pdsh`, 1x `make_remote_dir`, 2x `sync_files`.
   - [`benchmark/rawfio.py`](../../benchmark/rawfio.py): 8x `pdsh`, 2x `make_remote_dir`, 1x `sync_files`.
   - [`benchmark/kvmrbdfio.py`](../../benchmark/kvmrbdfio.py): 13x `pdsh`, 2x `make_remote_dir`, 1x `sync_files`.
3. **Other Benchmarks (31 calls):**
   - [`benchmark/hsbench.py`](../../benchmark/hsbench.py:53): 4x `pdsh`, 1x `make_remote_dir`, 1x `clean_remote_dir`, 1x `sync_files`.
   - [`benchmark/radosbench.py`](../../benchmark/radosbench.py): 3x `pdsh`, 1x `make_remote_dir`, 2x `sync_files`.
   - [`benchmark/getput.py`](../../benchmark/getput.py): 3x `pdsh`, 1x `make_remote_dir`, 1x `clean_remote_dir`, 2x `sync_files`.
   - [`benchmark/cosbench.py`](../../benchmark/cosbench.py): 4x `pdsh`, 1x `make_remote_dir`, 2x `sync_files`.
   - [`benchmark/cephtestrados.py`](../../benchmark/cephtestrados.py): 2x `pdsh`, 1x `sync_files`.
4. **Client Endpoints (19 calls):**
   - `ceph_client_endpoints.py` (7), `rbdtcmu_client_endpoints.py` (5), `rbdfuse_client_endpoints.py` (3), `rbdkernel_client_endpoints.py` (1), `rbdnbd_client_endpoints.py` (1), `cephfskernel_client_endpoints.py` (1), `cephfsfuse_client_endpoints.py` (1).
5. **Monitoring (18 calls):**
   - [`monitoring/monitoring.py`](../../monitoring/monitoring.py:27): 3x `pdsh` (`_make_remote_dir`, `_check_tool`).
   - `perf_monitoring.py` (4), `top_monitoring.py` (3), `blktrace_monitoring.py` (3), `osd_pid_monitoring.py` (3), `collectl_monitoring.py` (2). All stop with `pkill -SIGINT -f <pattern>` today.
6. **Cluster (`cluster/ceph.py`: 173 calls):**
   - 168x `pdsh` calls across OSD, MON, MGR, MDS, RGW daemon startup/shutdown, mkfs, auth creation, pool management, config setting.
   - 3x `pdcp` calls: transferring `ceph.conf`, `keyring`, and `monmap` to cluster nodes.
   - 2x `rscp` calls: retrieving generated `keyring` and `monmap` from head node.

---

## 3. Target design (satisfying contract C1, as amended in Section 8)

### 3.1 Module layout

```
remote/
  __init__.py          exports: RemoteExecutor, CommandSpec, CommandResult, RunningCommand,
                       exceptions, get_executor
  remote_types.py      NEW (approved, D14): CommandSpec, CommandResult, RunningCommand, exceptions
  remote_executor.py   RemoteExecutor ABC and the transport-neutral helpers
  nodes.py             NEW (approved, D9): node-list parsing, host:port, local-host detection
  pdsh_executor.py     NEW: PdshExecutor. Typed code moved in from common.py
  async_ssh.py         AsyncSSHExecutor
  factory.py           NEW: get_executor() and backend detection
```

Both backends depend only on `remote/` and the standard library. Neither imports `common.py`. `settings` is read
through one small typed accessor in `remote/` so there is one narrow `type: ignore` per setting, not one per call (R14).

```
                     +------------------------------------------+
                     |              RemoteExecutor (ABC)        |
                     |  run_command(nodes, spec)                |
                     |  start_command(nodes, spec) -> Running   |
                     |  push_file / pull_file / sync_files      |
                     |  make_remote_dir / clean_remote_dir      |
                     +--------------------+---------------------+
                              ^                          ^
                  +-----------+----------+    +----------+-----------+
                  |    PdshExecutor      |    |  AsyncSSHExecutor    |
                  | pdsh -S, pdcp, rpdcp |    | asyncio, ssh, scp    |
                  +----------------------+    +----------------------+
                       both route a single local node to a local process
```

### 3.2 The command object (D1, D5, D7, D11)

```python
@dataclass(frozen=True)
class CommandSpec:
    """What to run. Immutable. Safe to log (secrets are redacted)."""

    args: Union[str, Sequence[str]]      # list form is the default; str requires shell=True
    shell: bool = False                  # True: args is raw shell text, interpreted by the node's shell
    check: Optional[bool] = None         # True: failure raises. None: follow global continue_on_error
    timeout_sec: Optional[float] = None  # None: no limit. Expiry always raises CommandTimeoutError
    stdout_file: Optional[str] = None    # absolute path on the node that receives stdout
    merge_stderr: bool = False           # send stderr to stdout_file too (2>&1). Needs stdout_file
    stop_pattern: Optional[str] = None   # for tools that fork: used by stop() instead of the PID (D4)
    secrets: tuple[str, ...] = field(default=(), repr=False)   # values replaced by *** in logs (P6)
```

Rules, all enforced in `__post_init__` with a `ValueError` naming the field:

1. `args` as a `str` requires `shell=True`. `args` as a list or tuple requires `shell=False`. A list is stored as a tuple.
2. List form is rendered with `shlex.quote` on every element. Shell form is sent exactly as written.
3. `stdout_file` must be absolute, non-empty, with no newline or NUL. `merge_stderr` needs `stdout_file`.
   With only `stdout_file`, stderr is still returned to the caller.
4. `stdout_file` and `stop_pattern` are quoted for you. Neither may contain the host token (R4). A command that
   needs the host token uses `shell=True` and is built by the single host-token helper.
5. `shell=True` is greppable. Reviewers can list every command that depends on shell features.

**Rendering of redirects** uses a newline before the closing brace, `{ <cmd>\n} > <file> 2>&1`, because
`{ cmd; }` is a syntax error when the command ends in `&` or `;`. List form uses `exec <cmd> > file 2>&1`.

### 3.3 The result object (D2)

```python
@dataclass(frozen=True)
class CommandResult:
    node: str
    command: CommandSpec
    stdout: str          # exactly as received; not stripped. Empty if stdout_file was set
    stderr: str
    returncode: int
    duration_sec: float  # time.monotonic()

    @property
    def succeeded(self) -> bool: ...
```

Both backends return output identically: decoded with `errors="replace"`, never stripped, and pdsh's `host: `
prefix removed. One normalisation rule for both, tested in the parity suite.

### 3.4 Exceptions and the failure rule (D11)

All subclass `RuntimeError`, so existing `except RuntimeError` blocks (for example in Elbencho) keep working.

| Exception | Raised when | Carries |
|-----------|-------------|---------|
| `RemoteExecutorError(RuntimeError)` | Base class | message |
| `RemoteConfigurationError` | Forced backend unavailable (for example `pdsh` forced and missing); bad setting; invalid node name | message |
| `CommandLaunchError` | A process cannot be started (`OSError`, missing `ssh`). **Always raises** | host, cause |
| `CommandExecutionError` | A host failed and the effective `check` is True | `failed_results`, `results` (all hosts) |
| `CommandTimeoutError` | `timeout_sec` expired. **Always raises**, whatever `check` says | `results` (completed hosts), `timed_out` (hosts) |

- **Effective check** = `spec.check` if it is not None, else `not settings.common.get("continue_on_error", True)`.
  It is read when the command runs, not when the executor is built, so construction order does not matter.
- When a failure does not raise, a WARNING is logged per failed host and the results are returned.
- **A raised error never discards other hosts' results.** One host timing out or failing to launch does not stop
  the others from being collected, and their processes are not orphaned (`gather(..., return_exceptions=True)`
  semantics, as the current code already does).
- A timeout kills the remote process as well as the local `ssh`/`pdsh` process (Section 3.6).

### 3.5 Interface

```python
class RemoteExecutor(ABC):
    @abstractmethod
    def start_command(self, nodes: Union[str, Sequence[str]], command: CommandSpec) -> RunningCommand: ...
    def run_command(self, nodes, command: CommandSpec) -> list[CommandResult]:
        return self.start_command(nodes, command).wait()

    @abstractmethod
    def push_file(self, nodes, local_path: str, remote_path: str) -> None: ...      # replaces pdcp
    @abstractmethod
    def pull_file(self, node: str, remote_path: str, local_path: str) -> None: ...  # replaces rscp
    @abstractmethod
    def sync_files(self, nodes, remote_dir: str, local_dir: str) -> None: ...       # replaces rpdcp

    def make_remote_dir(self, nodes, remote_dir: str) -> None: ...   # check=True, list form
    def clean_remote_dir(self, nodes, remote_dir: str) -> None: ...  # check=True, list form
```

- **Local routing is inside the executor.** If `nodes` resolves to exactly one entry and it is the coordinator, the
  command runs as a local process with no ssh round trip. Callers pass `"localhost"` or a real name and never
  choose. There is no separate public `run_local`.
- **Local launch never uses a shell.** `ssh`, `pdsh`, `scp`, `pdcp` and `rpdcp` are always started from argument
  lists. A local `shell=True` command runs as `Popen(["/bin/sh", "-c", text])`. `stdin` is `DEVNULL` (`ssh -n`)
  so nothing reads the coordinator's terminal. Host names are validated in `nodes.py` (no leading `-`) and passed
  after `--`.
- **Node lists.** `nodes.py` accepts `str` (comma list, `^file`) or `Sequence[str]`, and `host:port` (the port
  becomes `-p` for ssh and is passed through for pdsh). It reimplements, typed, what `common.expanded_node_list`
  and `common.Localhost` do. A parity test runs both implementations over the same inputs until the originals are
  deleted.
- **Concurrency bound (default 32, `ssh_concurrency` in the `common` section).** It limits simultaneous **connection
  starts**, because that is what trips sshd `MaxStartups`. It must **not** hold a slot for the life of a command.
  Otherwise 32 long-running fio commands would starve a monitor that starts a moment later. The mechanism (release
  after the handshake, or paced starts) is chosen in the RE1a spike. Acceptance: 100 hosts, bound 32, long
  commands, all start; a second `start_command` does not wait for the first to finish.
- **`clean_remote_dir`** accepts only absolute paths under `settings.cluster["tmp_dir"]` and raises `ValueError`
  otherwise (P18). It runs `rm -rf -- <dir>` in list form. This replaces the earlier `SystemExit` and the
  "any absolute path except `/`" rule.
- **`sync_files`** produces one layout on both backends: `<local_dir>/<basename>.<host>` (P3). It honours `nodes`,
  and keeps the legacy `sudo chown -R` step so root-owned monitor output can be read.

### 3.6 Background jobs and the one handle (D3, D4)

```python
class RunningCommand(ABC):
    def poll(self) -> bool: ...                               # True when finished on every node
    def wait(self) -> list[CommandResult]: ...                # blocks; raises per the failure rule
    def stop(self, timeout_sec: float = 5.0, sig: int = signal.SIGINT) -> None: ...  # then SIGKILL
    def kill(self) -> None: ...                               # SIGKILL
    def has_failed(self) -> bool: ...                         # exited non-zero and we did not stop it
    def __enter__(self) -> "RunningCommand": ...
    def __exit__(self, *exc: object) -> None: ...             # stops anything still running; never raises
```

- **Started means running.** The process exists when `start_command` returns (P2). `wait()` may be called after
  other work, for example after a ramp period and monitoring. Acceptance test: two overlapping `sleep 2`
  commands, both running before `wait()`, total time about 2 s and not 4 s.
- **Fio fan-out** (`Workloads.run()`) uses `start_command` plus `wait()`. **Monitoring daemons** use
  `start_command` plus `stop()`. Both are the same type.
- **Stopping a remote process (D4).** Killing the local `ssh` or `pdsh` process does not stop the remote one.
  - `start_command` wraps the command so the node records its PID and process start time, then `exec`s the
    command (list form), for example `echo $$ <start-time> > <pidfile>; exec <cmd>`. The pidfile is under
    `tmp_dir` and is removed on stop and on normal completion.
  - `stop()` and `kill()` signal that exact PID on the node. Before signalling, they check the PID still belongs to
    the recorded start time, so a reused PID is never hit. A command that started with `sudo` is stopped with
    `sudo kill`.
  - `shell=True` commands cannot `exec` the real workload. Their stop signals the shell's direct children
    (`pkill -P <pid>`) and then the shell. This is exact, not a pattern. Grandchildren may survive, and a
    WARNING says so.
  - **`stop_pattern`** is for tools that fork (for example `collectl -D`). `stop()` then uses `pkill -<sig> -f`
    with the pattern. The executor makes the pattern not match its own command line (it brackets the first
    character), a known problem with the legacy `pkill -f` calls.
  - **Signal.** `stop()` defaults to SIGINT because every current monitor stops with `pkill -SIGINT`, and perf and
    blktrace flush their output on SIGINT (D15).
  - **Local children** are started with `start_new_session=True` and stopped through their **own** process group.
    The coordinator's group is never signalled, and `killpg` asserts `pgid != os.getpgrp()` first. This is what
    `CheckedPopen` does today (`preexec_fn=os.setsid`, `os.killpg`). The danger of group kills is signalling a group
    shared with the coordinator, a test runner or an IDE. A child in its own session cannot do that.
  - After a deliberate `stop()` or `kill()`, `wait()` stops draining pipes after a 2 s grace, so a grandchild that
    holds a pipe open cannot hang the run.
  - `kill()` also removes the pidfile.
- **Timeouts** use the same path: kill the local process, kill the remote process, bounded drain (never an
  unbounded `communicate()`), then raise `CommandTimeoutError` carrying the other hosts' results.
- **Cleanup on exit.** The executor tracks live handles. A `cbt.py` `finally` calls `executor.close()`, which
  stops anything still running. Ctrl-C does not reach children started in their own session, so this is required.

### 3.7 What the interface promises, and how each backend meets it

| Promise | `AsyncSSHExecutor` | `PdshExecutor` |
|---------|-------------------|----------------|
| One `CommandResult` per host | One `ssh` per host, exact status | One `pdsh -S` for all hosts. Output split by host prefix on **whole** output (P8). Status from pdsh's per-host failure messages (D8). If a failing host cannot be identified, all hosts are marked failed with the overall status |
| Started means running | Background event-loop thread owned by the executor; `start_command` submits coroutines to it, so nothing waits for `wait()`. Works inside a running loop | `Popen` of `pdsh` |
| Bounded connection starts | Semaphore on starts | `pdsh -f min(len(nodes), bound)` |
| Timeouts and remote kill | Section 3.6 | Section 3.6 |
| `ssh_args` (D10) | Placed **before** the defaults, because ssh uses the first value it sees for an `-o` option, so the user's value wins | Passed as `PDSH_SSH_ARGS`. Whether pdsh replaces or adds to its defaults is checked in the spike and documented |
| File copy and canonical layout | `scp` per host, renamed into `<basename>.<host>` | `pdcp`/`rpdcp`; `sync_files` honours `nodes` |
| Backticks and `$()` expand on the node | Yes, with `shell=True` | Yes, with `shell=True` |

Both always use `BatchMode=yes` and `ConnectTimeout=10`. The host-key default is `StrictHostKeyChecking=accept-new`
(D13), placed with the other defaults so `ssh_args` can override it.

### 3.8 Backend selection (D6)

`get_executor(name: Optional[str] = None) -> RemoteExecutor` reads `remote_executor` from `settings.common`
(falling back to `settings.cluster`). Values: `auto` (default), `pdsh`, `ssh`. The old spellings `async_ssh` and
`asyncssh` are accepted as `ssh`.

- **`pdsh` forced:** if pdsh is not fully usable, raise `RemoteConfigurationError` immediately. Never fall back
  silently, because the user asked for it.
- **`ssh` forced:** use `AsyncSSHExecutor`.
- **`auto`:** use pdsh only if it is **fully usable**: the `pdsh` binary (or `pdsh_cmd`), its **ssh rcmd module**
  (a separate package on some distributions), and `pdcp` and `rpdcp`. Otherwise use ssh. The probe, for example
  `pdsh -V` listing the ssh module, is fixed in the spike. Nothing is probed at import time.
- **Decide once per run.** `cbt.py` calls `get_executor()` once, passes the instance to everything (P20), and logs
  at INFO which backend was chosen and why. It also records the choice in the archive metadata, without changing
  the `id-<hash>` (P12). `get_executor()` called elsewhere (tests, unmigrated code) resolves again with no cache
  and logs at DEBUG.
- The effect on existing users: a machine that has pdsh behaves as today. A machine without it used to fail, and
  now runs on ssh.

### 3.9 Logging, secrets and typing

- Commands are logged at DEBUG with `secrets` replaced by `***`. `repr` of `CommandSpec` never shows them (P6).
  A failed command logs its host, status and the first 300 characters of output at WARNING. Full output is DEBUG.
- New `remote/` code passes strict mypy with no new override entries. Calls into untyped `settings` use the narrow
  `# type: ignore[no-untyped-call]` convention in one accessor (R14).

---

## 4. Migration plan and acceptance criteria

Every step is test-first (see the coding guidelines) and ships its documentation in the same commit.

```mermaid
graph TD
    RE1a[RE1a: Types, nodes.py, interface, spike] --> RE1b[RE1b: AsyncSSHExecutor]
    RE1a --> RE1c[RE1c: PdshExecutor, factory, parity suite]
    RE1b --> RE1c
    RE1c --> RE2[RE2: Benchmark base and cbt.py wiring]
    RE2 --> RE3[RE3: Workloads.run]
    RE1c --> UnblockCE[UNBLOCKS: ClientEndpointsPlan]
    RE3 --> UnblockFIO[UNBLOCKS: FioConsolidationPlan FIO4]
    RE3 --> RE4[RE4: Elbencho]
    RE3 --> RE5[RE5: Monitoring]
    RE3 --> RE6[RE6: cluster/ceph.py]
    RE3 --> RE7[RE7: Remaining benchmarks]
    RE4 --> RE8[RE8: Delete the legacy originals]
    RE5 --> RE8
    RE6 --> RE8
    RE7 --> RE8
```

### 4.1 What other plans can assume

- **After RE1c:** `from remote import RemoteExecutor, CommandSpec, CommandResult, RunningCommand, get_executor` is
  typed and available, and `start_command` / `wait` behave identically on both backends. This unblocks the
  `client_endpoints` rewrite (CE). Both backends work from this point, so **callers need not migrate yet**.
- **After RE3:** `Benchmark.dropcaches/cleandir/run` and `Workloads.run()` go through the executor. This, with
  RE1, is the unblock set for FIO4 (R7).
- **RE4 to RE7 are the caller-migration stage.** They may be done in any order and at any time before RE8,
  because the legacy `common.py` code keeps working for callers that have not migrated. Until RE8 the pdsh code
  exists twice (the original in `common.py` and the typed copy in `remote/`). **Nobody edits the `common.py`
  copy**; it is only deleted in RE8.

### 4.2 Steps

#### RE1a: Types, node parsing, interface and spike
- **Scope:** `remote/remote_types.py`, `remote/nodes.py`, the new `RemoteExecutor` ABC, `settings` accessor.
  **Spike** (output committed as fixtures): record real `pdsh` output for success, one host failing, all hosts
  failing, multi-line output and a missing host; check whether `PDSH_SSH_ARGS` replaces or adds to defaults; find a
  reliable "ssh rcmd module present" probe; prove the PID-and-start-time wrapper, `sudo kill` and `pkill -f`
  self-match avoidance on a supported distribution; choose the connection-start bound mechanism.
- **Acceptance:**
  - `CommandSpec` validation: each rule in 3.2 has a negative test (string without `shell=True`, list with
    `shell=True`, relative `stdout_file`, `merge_stderr` without `stdout_file`, secret in `repr`).
  - List-form rendering is quoted: a value containing spaces, `;`, `$(x)` and a quote stays one argument.
  - `nodes.py` matches `common.expanded_node_list` and `common.Localhost` on a shared set of inputs, including
    `^file`, `host:port`, duplicates and `localhost,hostB`. Names starting with `-` are rejected.
  - Strict mypy on `remote/` with zero errors.

#### RE1b: `AsyncSSHExecutor`
- **Scope:** `start_command` with immediate start (event-loop thread), results per host, timeouts with remote
  kill, bounded connection starts, `ConnectTimeout`, `-n`, `--`, `ssh_args`, local routing, redirect, handle
  `stop/kill/poll/wait`, `push_file`, `pull_file`, `sync_files` in the canonical layout, `executor.close()`.
  Migrate `benchmark/elbencho.py`, the only current consumer, to the new API.
- **Acceptance:** see the scenario list in 5.2 run against this backend; `tests/test_async_ssh.py` and
  `tests/test_bm_elbencho.py` updated and green.

#### RE1c: `PdshExecutor`, factory and parity suite
- **Scope:** `remote/pdsh_executor.py` (typed code moved in from `common.py`, per D8 and D10), `remote/factory.py`,
  `remote/__init__.py` exports, auto-detection, fake-shim parity suite (5.2).
- **Acceptance:** the whole parity suite passes on both backends. `get_executor()` returns the right class for
  `auto` with and without pdsh (fake `PATH`), `pdsh` forced and missing raises `RemoteConfigurationError`,
  `ssh` forced ignores pdsh. **This is the gate for RE2 onwards.**

#### RE2: Benchmark base and `cbt.py` wiring
- **Scope:** `Benchmark.__init__(..., remote: Optional[RemoteExecutor] = None)` (keyword-only, default
  `get_executor()`); `cleandir`, `dropcaches` and the run-directory cleanup go through it. `cbt.py` creates the
  executor once, passes it, logs the backend, and calls `close()` in its `finally`.
- **Acceptance:** `dropcaches()` issues `sync` and `echo 3 | sudo tee /proc/sys/vm/drop_caches` (`shell=True`)
  through the executor; `cleandir()` uses `clean_remote_dir`/`make_remote_dir`; `tests/test_bm_*.py` pass with only
  the remote boundary mocked; the `id-<hash>` of every existing YAML fixture is unchanged (P12).

#### RE3: `Workloads.run()`
- **Scope:** replace the 4 `common.pdsh` and 2 `make_remote_dir` calls with `start_command`/`wait` and the
  executor's directory helper. One command per target, launch all, ramp, monitor, then `wait()`.
- **Acceptance:** `tests/test_workloads.py` asserts exact `CommandSpec`s, nodes and the start/wait order. Fio
  fan-out uses `check=True` and a completeness check (one `output.N` per host) (P9).

#### RE4 to RE7: caller migration (separate stage)
- **RE4 Elbencho:** call `super().run()`; delete its duplicated `dropcaches`/`cleandir`/`make_remote_dir`; no
  duplicate lifecycle logic left.
- **RE5 Monitoring:** `Monitoring` takes `remote`; `_make_remote_dir` and `_check_tool` use it; perf, top,
  blktrace, collectl and osd_pid use `start_command` with `stdout_file`/`stop_pattern` and `stop()`.
  Acceptance: no monitoring module imports `common.pdsh`; `tests/test_monitoring_*.py` pass; stop sends SIGINT
  as before; `collectl -D` stops through `stop_pattern`.
- **RE6 `cluster/ceph.py`:** its 168 `pdsh`, 3 `pdcp` and 2 `rscp` calls become `run_command`, `push_file`,
  `pull_file`. Acceptance: no `common` pdsh imports; cluster setup and teardown work on both backends.
- **RE7 Remaining benchmarks and client endpoints:** radosbench, hsbench, getput, cosbench, cephtestrados,
  nullbench, and the `client_endpoints/` drivers (their migration is coordinated with the CE plan). The FIO
  modules move through `FioConsolidationPlan`. Acceptance: grep of `benchmark/`, `client_endpoints/`,
  `monitoring/` and `cluster/` finds no `common.pdsh`, `pdcp`, `rpdcp`, `scp`, `rscp`, `sync_files`,
  `make_remote_dir` or `clean_remote_dir`.

#### RE8: Delete the legacy originals
- **Scope:** remove `pdsh`, `pdsh_check`, `pdcp`, `rpdcp`, `scp`, `rscp`, `CheckedPopen`, `CheckedPopenLocal`,
  `sh`, `expanded_node_list`, `Localhost`, `get_localnode`, `make_remote_dir`, `clean_remote_dir` and
  `sync_files` from `common.py`, once a grep shows zero callers. **The pdsh backend stays.** The default stays
  `auto`. Update the README prerequisites (pdsh is optional) and the settings documentation **in this same PR**,
  because this is the PR in which the pdsh requirement actually ends. The README is **not** changed in RE1 to RE7,
  since until RE8 some callers still need pdsh. Close the tracker when migration is complete.
  `docs/ReplacingPdsh.md` is **not** edited: it is a point-in-time record of the Elbencho PR.
- **Acceptance:** full suite green with `pdsh` absent from `PATH` (fake shims remain for the pdsh backend
  tests); no reference in the docs says pdsh is being removed.

---

## 5. Testing strategy and behaviour parity

### 5.1 Rules

Following [`dev/coding-guidelines.md`](../dev/coding-guidelines.md) and
[`.agents/skills/writing-unit-tests/SKILL.md`](../../.agents/skills/writing-unit-tests/SKILL.md):

- Write the tests first, watch them fail, then write the code.
- Tests build real objects and patch **only the remote boundary**. They never mock `dropcaches()`, `cleandir()`
  or class constructors.
- Callers of the executor are tested by patching `RemoteExecutor.start_command`/`run_command` and asserting the
  exact `CommandSpec` (golden strings and output paths), including negative paths.
- Backend tests use **fake `pdsh`, `ssh`, `scp`, `pdcp` and `rpdcp` executables on `PATH`**, because CI cannot
  assume they exist. The pdsh parser is tested against the **captured real output** from the RE1a spike.
- `PdshExecutor` and `AsyncSSHExecutor` are tested against the same scenario list. The parity suite is
  permanent, because both backends are permanent.

### 5.2 Parity scenarios (`tests/test_remote_executor_parity.py`)

Each runs against both backends:

1. Single node success returns one `CommandResult` with status 0.
2. Multi-node fan-out to three hosts returns three results, in node-list order.
3. Partial failure, `check=False`: statuses are per host, a WARNING is logged, nothing raises.
4. Partial failure, `check=True`: `CommandExecutionError` names the failed host and carries all results.
5. pdsh cannot identify the failing host: every host is marked failed (pdsh only).
6. Launch failure raises `CommandLaunchError`, even when `check=False`.
7. Timeout on one host: `CommandTimeoutError` carries the other hosts' results; the remote process is gone.
8. Local single node runs with no `ssh`/`pdsh` started. `localhost,hostB` is not short-circuited (D12).
9. Backticks and `$()` in a `shell=True` command expand on the node, through the remote path and the local path
   (R16). The same text in list form stays literal.
10. Quoting: a list argument containing spaces, `;`, `$(x)` and a single quote arrives as one argument.
11. `start_command` starts immediately: two overlapping `sleep 2` finish in about 2 s (P2).
12. `stop()` sends SIGINT to the exact PID; a reused PID is not signalled; a `stop_pattern` command stops;
    `kill()` removes the pidfile; a grandchild holding the pipe open does not hang `wait()`.
13. Bound: 100 hosts, bound 32, long commands. All start, and a second `start_command` is not blocked.
14. Output is not stripped, and pdsh's host prefix is removed from multi-line output (P8).
15. `stdout_file` and `merge_stderr`: file written on the node, `stdout` empty, stderr still returned without
    `merge_stderr`; a command ending in `&` or `;` renders to valid shell.
16. `push_file`, `pull_file`, `sync_files`: identical directory trees on both backends (the canonical
    `<basename>.<host>` layout), `sync_files` honours `nodes`.
17. `ssh_args` and `pdsh_ssh_args`: the user's value wins over the default; `host:port` reaches the right port.
18. `continue_on_error: false` makes an unset `check` raise on both local and remote commands.
19. Secrets passed in `secrets` never appear in logs or `repr`.
20. `clean_remote_dir` rejects `/`, `""`, relative paths and paths outside `tmp_dir`, with one test per case.

---

## 6. Risks and rollback

1. **Two copies of the pdsh code until RE8.** The `common.py` original and the typed copy can drift.
   *Mitigation:* nobody edits the original; the parity suite and the `nodes.py` comparison test catch differences;
   RE8 deletes the original.
2. **pdsh output format varies by version.** The per-host failure message is not a stable interface.
   *Mitigation:* captured fixtures, and the "mark all hosts failed" fallback (D8) means the worst case is a
   pessimistic result, never a false pass.
3. **Connection-start bound starving later commands.** A semaphore held for a command's lifetime would block
   monitoring behind a long fio run. *Mitigation:* bound connection starts only; scenario 13.
4. **Stopping the wrong process.** *Mitigation:* exact PID plus start-time check, `sudo kill` for sudo commands,
   self-excluding patterns, spike on a real distribution.
5. **Behaviour changes** (all need release notes, see Section 8): `continue_on_error` now applies to remote
   commands; `clean_remote_dir` is limited to `tmp_dir` and raises `ValueError`; `sync_files` layout is the
   `<basename>.<host>` one; auto-detect picks ssh where pdsh is missing; local child processes get their own
   session; the host-key default changes from `no` to `accept-new` (D13), so a reinstalled node with a new key
   fails until its old key is removed from `known_hosts` or `ssh_args` overrides the default; mixed node lists
   such as `localhost,hostB` now reach every node on pdsh (D12).
6. **Large migration surface** (459 call sites). Mitigated by the dual-backend design: nothing forces callers to
   migrate until RE8, and each of RE4 to RE7 is independent.
7. **SSH connection limits and key problems.** `BatchMode=yes` and `ConnectTimeout=10` on every invocation, so a
   node without keys fails fast instead of hanging.
8. **Rollback.** Set `remote_executor: pdsh` or `ssh` in the YAML. Both are permanent, so this is a supported
   setting, not an emergency measure.

---

## 7. Deliverables and STRUCTURE.md updates

### 7.1 Files

**Added**
- `remote/remote_types.py` (approved, D14), `remote/nodes.py` (approved, D9), `remote/pdsh_executor.py`, `remote/factory.py`
- `tests/test_remote_types.py`, `tests/test_remote_nodes.py`, `tests/test_remote_executor.py`,
  `tests/test_pdsh_executor.py`, `tests/test_remote_executor_parity.py`
- `tests/fixtures/pdsh/` (captured real output), `tests/shims/` (fake `pdsh`, `ssh`, `scp`, `pdcp`, `rpdcp`)

**Modified**
- `remote/remote_executor.py`, `remote/async_ssh.py`, `remote/__init__.py`, `benchmark/elbencho.py`,
  `tests/test_async_ssh.py`, `tests/test_bm_elbencho.py`
- Per migration step: `benchmark/benchmark.py`, `workloads/workloads.py`, `cbt.py`, `monitoring/*`,
  `cluster/ceph.py`, `benchmark/*`, `client_endpoints/*` and their tests
- `common.py` (RE8 only: deletions)
- `STRUCTURE.md` (in the same commit as every added, moved or deleted file)

**Documentation**
- README prerequisites (pdsh optional), changed **only in the RE8 PR**, when the pdsh requirement is removed;
  `docs/ReplacingPdsh.md` is left unchanged as a historical record;
  settings documentation for `remote_executor`, `ssh_args`, `pdsh_ssh_args`, `ssh_concurrency`,
  `continue_on_error`; example YAML with a worked example; release notes for the changes in Section 6 item 5.

**Deleted:** nothing under `remote/`. `common.py` functions only in RE8.

---

## 8. Contract changes (relative to `BenchmarkModernisationPlan.md`)

These are flagged here and need reconciling in the master plan.

| # | Master plan item | Change |
|---|------------------|--------|
| 1 | **C1** | `run_command`/`start_command` take a `CommandSpec`, not a string plus `continue_if_error`. Results are `CommandResult`, not a 4-tuple. `RunningCommand.wait()` returns `list[CommandResult]`. |
| 2 | **C1** | `push_file` and `pull_file` added. `nodes` stays `Union[str, Sequence[str]]`. |
| 3 | **C1, Section 6 ("pdsh default stays pdsh until RE8")** | Default is `auto`. pdsh remains a permanent, supported backend. A machine with pdsh behaves as before. |
| 4 | **Phase 3 gate, RE8** | "pdsh removed" becomes "legacy `common.py` originals deleted; pdsh backend kept". The tracker closes on migration complete. `docs/ReplacingPdsh.md` is a historical record and is not changed. |
| 5 | **P20** | Unchanged: injectable by keyword, defaults to `get_executor()`; `cbt.py` creates and passes it once. |
| 6 | **P18** | `clean_remote_dir` raises `ValueError` (was `SystemExit`) for paths outside `tmp_dir`. |
| 7 | **P7** | Amended by D12: neither backend short-circuits a mixed node list. |
| 8 | **P8** | Extended: `PdshExecutor` reports per-host status where pdsh's messages allow it (D8), instead of aggregate only. |
| 9 | **P3, P9, P6, R16, P2** | Unchanged and now explicit acceptance criteria in 5.2. |
| 10 | **New behaviour** | `continue_on_error` applies to remote commands; local children run in their own session (Section 6 item 5). |

---

## 9. Open questions (all answered)

All five were answered by the project owner and are now recorded as decisions D12 to D15 (Section 1.2) or as a
non-goal (Section 1.3). They are kept here for the reasoning.

**OQ-1. Mixed node lists (`localhost,hostB`). Decided: D12.** Legacy pdsh looks only at the first node and may run
only locally. **Neither** backend short-circuits a mixed list. Every entry in it runs through the transport (pdsh
and ssh to the local machine are valid). Only an exact single local node short-circuits. This amends master plan
P7, fixes a real bug and removes a permanent divergence between the backends. *Cost:* mixed lists on pdsh stop
skipping the remote nodes, which is a change, but the old behaviour was wrong.

**OQ-2. Host-key checking (master plan OQ-8). Decided: D13.** The default becomes
`StrictHostKeyChecking=accept-new` on both backends: new hosts are trusted on first use, and a changed key is
rejected. `ssh_args` overrides it, so a site that needs `no` (or `yes`) sets it there. *Cost:* a node that was
reinstalled with a new host key now fails until its old key is removed from `known_hosts`. This needs a release
note (Section 6 item 5), and master plan OQ-8's earlier "keep `no`" decision is superseded.

**OQ-3. New module `remote/remote_types.py`. Decided: D14.** Approved. It holds `CommandSpec`, `CommandResult`,
`RunningCommand` and the exceptions, following the coding guidelines' layer-scoped `*_types.py` convention.

**OQ-4. Default stop signal. Decided: D15.** SIGINT, to match every current monitor. perf and blktrace flush on
SIGINT, so SIGTERM risks truncated traces. A caller can still pass another signal to `stop()`.

**OQ-5. SSH connection multiplexing (`ControlMaster`). Decided: not in this plan.** It would speed up
`cluster/ceph.py` (dozens of sequential commands) but adds socket cleanup. Evaluate after RE6 with measurements.
