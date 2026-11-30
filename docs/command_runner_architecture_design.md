# CBT Command Runner Architecture & Design Specification

| | |
|---|---|
| **Status** | Draft v2 - revised after design review; needs maintainer sign-off on the open questions in section 13 |
| **Python** | 3.9 (see section 12 for the compliance notes) |
| **Related** | [`ReplacingPdsh.md`](ReplacingPdsh.md), [`dev/coding-guidelines.md`](dev/coding-guidelines.md), [ceph tracker #80193](https://tracker.ceph.com/issues/80193) |

---

## 1. Summary, Scope and Non-Goals

CBT runs commands on the coordinator and on cluster nodes (clients, OSDs, MONs, MGRs, MDSs,
RGWs). Today there are three overlapping mechanisms, with different return types, error
handling and call conventions:

| Mechanism | Where | Returns | Errors |
|---|---|---|---|
| `common.pdsh()` / `sh()` / `pdcp()` / `rpdcp()` / `scp()` | [`common.py`](../common.py) | `CheckedPopen` (non-blocking; caller must `communicate()`) | generic `Exception` |
| `RemoteExecutor` / `AsyncSSHExecutor` | [`remote/`](../remote) | `list[tuple[host, stdout, stderr, rc]]` | `RuntimeError` |
| Ad-hoc `subprocess` use | monitoring, cluster | varies | varies |

pdsh is not available on Rocky Linux 10, so the transport has to become replaceable, one
call site at a time, without a big-bang migration.

### Goals

1. **One small interface** for local and remote execution. Callers do not know the transport.
2. **Per-node results**: exit code, stdout, stderr, duration, timeout flag - for every node.
3. **One error policy**, applied in one place, never re-implemented per backend.
4. **First-class background jobs** that can be waited on, signalled, stopped and cleaned up,
   including the *remote* process (not just the local `ssh`/`pdsh` client).
5. **Incremental migration** through an adapter that keeps the `common.pdsh()` contract alive.
6. **Testable without SSH**: mock one narrow boundary, assert exact command strings.

### Non-goals (for this design)

- Replacing `cluster/` orchestration logic or the benchmark classes' internal structure.
- Supporting pdsh node-range syntax (`node[1-3]`). `expanded_node_list()` does not support it
  today either; only comma-separated names and `^file` entries are supported.
- A third-party SSH library (paramiko/asyncssh). Transports use the system `ssh` binary, as
  `AsyncSSHExecutor` does today.
- Per-command environment, working directory and user overrides. No current caller needs
  them (see section 4.1); add them when one does.

---

## 2. Key Design Decisions

These are the decisions that differ from Draft v1, and why.

| # | Decision | Rationale |
|---|---|---|
| D1 | **One execution primitive: `start()` returns a `Job`; `run()` is `start()` + `wait()` + policy.** | v1 had separate blocking and background code paths in every backend. One primitive halves the transport surface and guarantees identical behaviour. |
| D2 | **Composition, not inheritance.** A single concrete `CommandRunner` owns routing, policy and logging. Backends implement a tiny `Transport` protocol. | v1 repeated the check/log/raise block in three places. Policy now lives once and cannot diverge between pdsh and ssh. |
| D3 | **Threads + `subprocess.Popen`, not `asyncio`.** | `asyncio.run()` per call destroys the event loop on return, so a process started inside it cannot outlive the call - background handles are impossible. It also raises if called from a running loop. Threads share the local and remote code path and keep the code synchronous like the rest of CBT. |
| D4 | **`Command` is not introduced.** `run()` takes the command string plus keyword arguments. | [`command/command.py`](../command/command.py) already defines `Command` (the workload CLI builder). A second, unrelated `Command` would make imports, mypy output and readers confusing. A three-field spec class is also not worth a type. |
| D5 | **Single error model.** Transports never raise for command failures. They return per-node `CommandResult`s. The runner raises `CommandExecutionError` when `check=True`. A timeout is a failed result with `timed_out=True`, not a separate exception. | A timeout on one node must not discard the results of the others or leak their processes. |
| D6 | **`check` defaults to `True`; no global `continue_on_error` fallback inside the runner.** The legacy adapter maps `continue_if_error` explicitly. | Removes the tri-state `Optional[bool]` and a hidden dependency on `settings` from every call. |
| D7 | **Cluster helpers (`make_dir`, `clean_dir`, `drop_caches`) leave the runner.** They live in `remote/cluster_ops.py` as functions that take a runner. | They are cluster operations that happen to use a runner. The runner interface stays minimal and the helpers are unit-testable. |
| D8 | **Typed boundary to legacy code.** `RunnerConfig.from_settings()` and `remote/nodes.py` are the only places that touch `settings`/`common`. | `settings` and `common` are `ignore_errors` modules. Strict new code must not call their untyped functions, and the guidelines forbid adding mypy overrides. |
| D9 | **Remote stop is transport-independent**, implemented by the runner via a pidfile/process-group wrapper. | Killing the local `ssh`/`pdsh` client does not kill the remote process. A runner-level mechanism works identically for ssh and pdsh. |

---

## 3. Architecture

```mermaid
classDiagram
    class CommandRunner {
        +run(nodes, command, check, timeout_sec) list~CommandResult~
        +start(nodes, command, check) Job
        +push(nodes, local_path, remote_path, recursive) None
        +pull(nodes, remote_path, local_dir, recursive, layout) None
        +close() None
    }
    class Transport {
        <<Protocol>>
        +launch(nodes, command) list~ManagedProcess~
        +push(nodes, local_path, remote_path, recursive) None
        +pull(nodes, remote_path, local_dir, recursive, layout) None
    }
    class LocalTransport
    class SshTransport
    class PdshTransport
    class ManagedProcess {
        +nodes tuple~str~
        +poll() Optional~int~
        +wait(deadline) list~CommandResult~
        +send_signal(sig) None
    }
    class Job {
        +nodes tuple~str~
        +is_running() bool
        +failed_nodes() list~str~
        +wait(timeout_sec) list~CommandResult~
        +stop(grace_sec) list~CommandResult~
        +kill() list~CommandResult~
        +send_signal(sig) None
    }
    class CommandResult {
        +node str
        +command str
        +stdout str
        +stderr str
        +returncode int
        +duration_sec float
        +timed_out bool
        +succeeded bool
    }

    CommandRunner --> Transport : remote
    CommandRunner --> Transport : local
    Transport <|.. LocalTransport
    Transport <|.. SshTransport
    Transport <|.. PdshTransport
    Transport ..> ManagedProcess : creates
    Job o-- ManagedProcess
    Job ..> CommandResult
    CommandRunner ..> Job : returns
```

### 3.1 Responsibilities

| Component | Owns | Does **not** own |
|---|---|---|
| `CommandRunner` | local/remote routing, node expansion, `check` policy, logging, pidfile wrapping, tracking live jobs, `close()` | how a process is spawned |
| `Transport` | building the argv and spawning processes; turning a finished process into per-node results; file push/pull | policy, logging, routing |
| `ManagedProcess` | one `Popen`, its reader thread, the nodes it covers, a function turning raw output into `CommandResult`s | which transport created it |
| `Job` | a set of `ManagedProcess`es; wait/stop/kill/signal across all of them | policy for `run()` |

`ManagedProcess` is what lets one `Job` class serve every backend:

- **Local / ssh**: one process per node, covering one node each.
- **pdsh**: one process covering all nodes. Its result function parses the demultiplexed output.
- **Mixed local+remote node list**: a `Job` holding a local process plus the remote ones.

### 3.2 Control flow

```mermaid
sequenceDiagram
    participant C as Caller
    participant R as CommandRunner
    participant T as Transport
    participant J as Job

    C->>R: run(nodes, cmd, check=True, timeout_sec=60)
    R->>R: expand nodes, split local/remote
    R->>T: launch(nodes, wrapped_cmd)
    T-->>R: ManagedProcess list
    R->>J: Job(processes)
    R->>J: wait(timeout_sec)
    J-->>R: CommandResult list (timed-out nodes marked)
    R->>R: log results
    alt check and any failed
        R-->>C: raise CommandExecutionError(failed results)
    else
        R-->>C: results
    end
```

```mermaid
sequenceDiagram
    participant C as Caller
    participant R as CommandRunner
    participant J as Job

    C->>R: start(nodes, "collectl ...")
    R-->>C: Job (processes running, output drained by reader threads)
    Note over C,J: benchmark runs...
    C->>J: stop(grace_sec=5)
    J->>R: remote stop hook: kill -INT -- -PGID on nodes
    J->>J: wait up to grace_sec
    J->>R: escalate: remote SIGKILL, then local killpg
    J-->>C: final CommandResults
```

---

## 4. Data Model

### 4.1 Command arguments (no spec class)

```python
def run(
    self,
    nodes: str,
    command: Union[str, Sequence[str]],
    *,
    check: bool = True,
    timeout_sec: Optional[float] = None,
) -> list[CommandResult]: ...
```

- `command` is a shell string (what every caller passes today) or an argument sequence,
  which is rendered with `shlex.join()`. After normalisation it is always one string,
  because every remote transport needs a string and local execution uses `/bin/sh -c`
  (behaviour-compatible with `common.sh()`).
- There is **no** `sudo` flag: existing callers embed `sudo` in the command text, and a flag
  is ambiguous for pipelines.
- There is **no** `shell` flag: execution always goes through a shell, locally and remotely.
- `env`, `cwd` and `user` are deferred (see Non-goals). `RunnerConfig.user` covers the one
  real use of a user today (`settings.cluster["user"]`).

### 4.2 `CommandResult`

Defined in `remote/results.py`. All fields are immutable value types, so the dataclass is
hashable.

```python
@dataclass(frozen=True)
class CommandResult:
    """Outcome of one command on one node."""

    node: str  # Hostname as given by the caller, or the local node name.
    command: str  # The command text that was requested (before any wrapping).
    stdout: str  # Decoded with errors="replace"; not stripped.
    stderr: str
    returncode: int  # Negative values are the terminating signal (-9 == SIGKILL).
    duration_sec: float  # Monotonic clock.
    timed_out: bool = False

    @property
    def succeeded(self) -> bool:
        """True if the process exited 0 and was not killed for a timeout."""
        return self.returncode == 0 and not self.timed_out

    def message(self) -> str:
        """Best human-readable diagnostic text: stderr, else stdout."""
        return self.stderr.strip() or self.stdout.strip()
```

Helper functions (module level, so tests can call them directly):

```python
def failed_results(results: Sequence[CommandResult]) -> list[CommandResult]: ...
def results_by_node(results: Sequence[CommandResult]) -> dict[str, CommandResult]: ...
```

### 4.3 Exceptions

```python
class CommandRunnerError(Exception):
    """Base class for all command runner errors."""


class CommandRunnerConfigError(CommandRunnerError):
    """A requested runner mode cannot be satisfied (e.g. pdsh requested but missing)."""


class CommandExecutionError(CommandRunnerError):
    """One or more nodes failed (non-zero exit or timeout) with check=True."""

    def __init__(self, failed: Sequence[CommandResult]) -> None:
        self.failed = tuple(failed)
        super().__init__(_format_failures(self.failed))
```

`_format_failures()` is a module-level helper. It lists every failed node with its exit code
or `timed out after Ns`, plus the first 300 characters of `message()` for each. It does not
index into an empty list - the runner only raises when at least one node failed.

There is deliberately no `CommandTimeoutError`: callers who care inspect
`error.failed[i].timed_out`.

---

## 5. `CommandRunner` Behaviour

### 5.1 Public interface

```python
class CommandRunner:
    def __init__(self, local: Transport, remote: Transport, config: RunnerConfig) -> None: ...

    def run(self, nodes, command, *, check=True, timeout_sec=None) -> list[CommandResult]: ...
    def start(self, nodes, command, *, check=True) -> Job: ...
    def push(self, nodes, local_path, remote_path, *, recursive=False) -> None: ...
    def pull(self, nodes, remote_path, local_dir, *, recursive=False,
             layout=PullLayout.SUFFIX) -> None: ...
    def close(self) -> None: ...
    def __enter__(self) -> "CommandRunner": ...
    def __exit__(self, exc_type, exc_value, traceback) -> None: ...
```

(Full annotations are required in the implementation; they are abbreviated here for
readability.)

### 5.2 Routing

`nodes` is the existing comma-separated string. It is expanded once by `expand_nodes()`
(section 10), de-duplicated preserving order, then partitioned:

| Node list | Behaviour |
|---|---|
| all nodes are local (`localhost`, FQDN, hostname, short name) | `LocalTransport` |
| no node is local | remote transport |
| mixed | split: local nodes to `LocalTransport`, the rest to the remote transport; one `Job` covers both and results are returned in input order |

The legacy `get_localnode()` only inspects the **first** node, so `"localhost,node2"` runs
only locally. Splitting fixes that. It is a **behaviour change** and is listed in section 13.

Results are always returned in the (de-duplicated) input node order, regardless of
completion order.

### 5.3 Error and timeout semantics

| Situation | `check=True` (default) | `check=False` |
|---|---|---|
| Command exits non-zero on some nodes | `CommandExecutionError` listing **all** failed nodes | results returned; a warning is logged per failed node |
| Command exceeds `timeout_sec` on some nodes | remaining processes on those nodes are killed (local client and, see 5.4, the remote process group); other nodes' results are kept; `CommandExecutionError` | same, no raise; results have `timed_out=True` |
| Host unreachable / ssh exits 255 | non-zero result, `message()` carries ssh's stderr | same |
| Failure to *spawn* the client (e.g. `ssh` missing) | `CommandRunnerError` (this is a configuration problem, not a command failure) | same |
| `start()` job: `wait()` | same policy as `run()` | no raise |
| `Job.stop()` / `kill()` / `close()` | never raise (cleanup paths) | - |

Logging is done once, by the runner, and only for what the caller cannot already see:

- `debug`: command, node count, per-node exit code and duration, full stdout/stderr.
- `warning`: a failed node when `check=False` (the caller chose to continue).
- Nothing is logged when an exception is raised; the exception message carries the detail.
  This avoids reporting the same failure twice.

### 5.4 Remote process control

A background job (or a command with `timeout_sec`) must be stoppable *on the remote node*.
The runner therefore wraps the command before handing it to the transport:

```text
setsid sh -c 'echo $$ > /tmp/cbt-<job_id>.pid; exec sh -c <quoted original command>'
```

- `setsid` makes the shell a session/process-group leader, so its PID is also the PGID and a
  single `kill -SIG -- -PGID` reaches pipelines and children.
- `<job_id>` is a unique token per job, so concurrent jobs never share a pidfile.
- The stop hook runs `kill -<SIG> -- -$(cat <pidfile>)` on the job's nodes through the **same
  runner** (with `check=False`), so it works unchanged for ssh and pdsh. Falls back to
  `sudo -n kill` when the target process was started via `sudo`.
- Pidfiles are removed on normal completion and by `Job.stop()`.
- For local jobs no wrapper is needed: processes start with `start_new_session=True` and are
  signalled with `os.killpg()`.

> **Spike required** (Phase 0, section 11): validate on Rocky 9/10 and Ubuntu that `setsid`
> behaves as described when the ssh session has no tty (it forks if it is already a group
> leader; use `setsid -w` if needed), and that signals reach `sudo`-started processes.

Alternatives considered:

- **`ssh -tt`**: closing the connection delivers SIGHUP. Allocating a tty mangles
  stdout/stderr separation and line endings, and does nothing for pdsh. Rejected.
- **`pkill -f <pattern>`** (the current monitors' approach): can match unrelated processes
  and needs a unique pattern per command. Remains acceptable for legacy callers until they
  migrate, but is not the framework mechanism.

### 5.5 Concurrency and resource limits

- One reader thread per process drains stdout and stderr (`communicate()` in the thread).
  This prevents the pipe-buffer deadlock that exists today when a background process
  writes more than the pipe holds and nobody calls `communicate()`.
- Every ssh process uses 3 file descriptors; all nodes in a job run concurrently, exactly like
  `pdsh -f <n_nodes>` does today (workload generation requires full parallelism). For very
  large node lists the operator must raise `ulimit -n`. A `max_parallel` cap for short,
  non-workload commands is deferred (Q7); it is not part of `RunnerConfig` yet.
- `start_new_session=True` replaces `preexec_fn=os.setsid` (thread-safe).
- Because children are in their own session, Ctrl-C no longer reaches them. The runner
  tracks live jobs (weak references) and `close()` stops them. `create_command_runner()`
  registers `close()` with `atexit`; `CommandRunner` is also a context manager.

---

## 6. Jobs and Background Processes

```python
class Job:
    """A running set of processes started by CommandRunner.start()."""

    nodes: tuple[str, ...]

    def is_running(self) -> bool: ...
    def failed_nodes(self) -> list[str]: ...
    def wait(self, timeout_sec: Optional[float] = None) -> list[CommandResult]: ...
    def send_signal(self, sig: signal.Signals) -> None: ...
    def stop(self, grace_sec: float = 5.0) -> list[CommandResult]: ...
    def kill(self) -> list[CommandResult]: ...
    def __enter__(self) -> "Job": ...
    def __exit__(self, exc_type, exc_value, traceback) -> None: ...
```

| Method | Meaning |
|---|---|
| `is_running()` | `True` if any process has not exited. A single value, not a per-node dict. |
| `failed_nodes()` | Nodes whose process has **already exited non-zero**, without blocking. A node that is still running is not failed, and a clean exit is not failed (v1's `any_failed()` conflated these). Use it to detect a daemon dying mid-run. |
| `wait(timeout_sec)` | Block for completion. On timeout, kill and return results with `timed_out=True`. Applies the `check` policy captured at `start()`. |
| `send_signal(sig)` | Deliver `sig` to the remote process group (and the local client for local jobs). |
| `stop(grace_sec)` | `SIGINT` -> wait up to `grace_sec` -> `SIGTERM` -> short wait -> `kill()`. Returns final results. Never raises. |
| `kill()` | `SIGKILL` remote group, then local group. Returns final results. Never raises. |
| `__exit__` | Calls `stop()`. Used with `with runner.start(...) as job:`. |

`Job` is a single concrete class. There is no `ProcessHandle` abstract class or
`MultiNodeProcessHandle` composite: a single-node job is simply a job with one node, so the
interface is identical.

A daemon stopped by a signal returns a non-zero code (e.g. `-2`). `stop()` therefore never
applies the `check` policy; only `wait()` does.

---

## 7. Transports

```python
class Transport(Protocol):
    def launch(self, nodes: Sequence[str], command: str) -> list[ManagedProcess]: ...
    def push(self, nodes: Sequence[str], local_path: str, remote_path: str, *, recursive: bool) -> None: ...
    def pull(self, nodes: Sequence[str], remote_path: str, local_dir: str, *,
             recursive: bool, layout: PullLayout) -> None: ...
```

`push`/`pull` raise `CommandExecutionError` if any node fails (a failed file transfer is
never silently ignorable). They run the underlying `scp`/`pdcp` processes through the same
`ManagedProcess` machinery.

### 7.1 Capability matrix

| Capability | `LocalTransport` | `SshTransport` | `PdshTransport` |
|---|---|---|---|
| Per-node stdout/stderr | n/a | native (one process per node) | demultiplexed from `host:` line prefixes |
| Per-node exit code | native | native | parsed from pdsh's stderr (7.4) |
| Per-node timeout | yes | yes | whole job only |
| Remote process-group stop | n/a (`killpg`) | via pidfile wrapper (5.4) | via pidfile wrapper (5.4) |
| Node ranges `node[1-3]` | n/a | no | no (parse needs expanded names) |
| `ControlMaster` connection reuse | n/a | optional (`ssh_extra_args`) | via pdsh's own ssh |
| Extra ssh options | n/a | `ssh_extra_args` | `pdsh_ssh_args` (pdsh syntax) |

### 7.2 `LocalTransport`

`subprocess.Popen(command, shell=True, start_new_session=True, env={..., "LC_ALL": "C"})`,
one process, node name = the local node's name. Equivalent to `common.sh()`.

### 7.3 `SshTransport`

One `Popen` per node:

```text
ssh -o BatchMode=yes
    -o ConnectTimeout=<ssh_connect_timeout_sec>
    -o StrictHostKeyChecking=<ssh_host_key_checking>
    [-l <user>] [<ssh_extra_args>...]
    <host> <command>
```

- `BatchMode=yes` makes hosts that need interactive authentication fail fast instead of
  hanging (as `AsyncSSHExecutor` does today).
- **Host key checking**: Draft v1 copied `StrictHostKeyChecking=no` from the current code.
  That disables host key validation, which `security.md` prohibits. The default is now
  `accept-new` (trust on first use; reject changed keys), configurable via
  `ssh_host_key_checking` (section 13, Q4).
- A `user@host` node entry has its own user; the configured `user` is applied only when the
  entry has no `@`.
- `pdsh_ssh_args` is **not** reused: it uses pdsh's `%h/%u/%c` substitution syntax and cannot be
  passed to ssh verbatim. Ports and identity files go in the new `ssh_extra_args`.

### 7.4 `PdshTransport` (compatibility backend)

pdsh is being dropped (Rocky 10). This transport exists only to keep existing deployments
behaving identically while call sites migrate; keep it small and delete it when
[#80193](https://tracker.ceph.com/issues/80193) completes.

```text
pdsh -f <n_nodes> -R ssh -w <nodes> <command>        # PDSH_SSH_ARGS from pdsh_ssh_args
```

- `-S` is **not** passed. `-S` collapses all failures into one aggregate return code; per-node
  codes come from parsing instead.
- **Parsing rules** (to be locked by fixture tests built from real pdsh output, Phase 0):
  - stdout lines `host: text` -> that node's stdout. Lines without a recognised
    `host:` prefix are appended to the previous node's output rather than dropped (multi-line
    output and continuation lines).
  - stderr line `pdsh@<coord>: <host>: ssh exited with exit code <N>` -> that node's return code.
  - A node with no such line gets `0` if pdsh exited 0. If pdsh exited non-zero, nodes with no
    attributable line (connect failure, "command timed out", etc.) get `returncode=-1` with
    the unattributed stderr as their `stderr`, so no failure is ever reported as success.
- The parse function is a module-level function (`parse_pdsh_output(nodes, stdout, stderr,
  returncode, command, duration_sec)` bundled in a small dataclass input to stay within
  pylint's argument limits) so it is directly unit-testable.

---

## 8. File Transfer

| Operation | pdsh transport | ssh transport |
|---|---|---|
| `push` | `pdcp` | parallel `scp` per node |
| `pull` | `rpdcp` | parallel `scp` per node |

The two legacy backends write results in **different layouts**, and downstream code depends
on them:

| `PullLayout` | Result path | Used today by |
|---|---|---|
| `SUFFIX` (default) | `<local_dir>/<basename>.<host>` | `common.rpdcp` / `common.sync_files` - all existing benchmarks |
| `SUBDIR` | `<local_dir>/<host>/<basename>` | `AsyncSSHExecutor.sync_files` - Elbencho |

Both transports implement both layouts, so the choice belongs to the caller and not to which
backend happened to be selected. The default is the legacy layout to keep migration
behaviour-preserving. `SUBDIR` is expected to disappear when Elbencho's post-processing is
aligned (section 13, Q5).

Pre-step: both legacy `sync_files` implementations run `sudo chown -R <user>.<user>
<remote_dir>` before copying (benchmarks may run as root). That is a property of *result
collection*, so it lives in `cluster_ops.collect_results()` (section 9), not in `pull()`.

---

## 9. Cluster Operations (`remote/cluster_ops.py`)

Plain functions taking a runner. They replace `common.make_remote_dir`, `clean_remote_dir`,
`sync_files` and the monitoring/benchmark `dropcaches` copies.

```python
def make_remote_dir(runner: CommandRunner, nodes: str, remote_dir: str) -> None: ...
def clean_remote_dir(runner: CommandRunner, nodes: str, remote_dir: str) -> None: ...
def drop_caches(runner: CommandRunner, nodes: str) -> None: ...
def collect_results(runner: CommandRunner, nodes: str, remote_dir: str, local_dir: str,
                    *, layout: PullLayout = PullLayout.SUFFIX) -> None: ...
```

Fixes relative to Draft v1:

- Every interpolated path goes through `shlex.quote()`. v1 interpolated `remote_dir`
  unquoted in `make_remote_dir`.
- `clean_remote_dir` requires an **absolute, normalised path with at least two components**
  (e.g. `/tmp/cbt`), rejects `/`, `..` segments, and a small set of system directories
  (`/etc`, `/usr`, `/var`, `/home`, `/root`, `/boot`, `/bin`, `/sbin`, `/lib*`, `/opt`).
  v1's four-entry deny list still allowed `/etc` and `/usr`. The check is a pure function
  (`validate_removable_path`) so it can be tested exhaustively. An invalid path raises
  `ValueError`.
- `drop_caches` is one `sync; echo 3 | sudo tee /proc/sys/vm/drop_caches` shell command (v1
  used a pipe in a non-shell command, which is wrong whenever the command is argv-split).
- All use `check=True`, matching the legacy `continue_if_error=False` for these helpers.

---

## 10. Configuration, Node Handling and Factory

### 10.1 Typed boundary to legacy code

`settings` and `common` are in the mypy `ignore_errors` stratum, and the guidelines forbid
adding modules to the overrides. New code therefore never imports `common`.

**`remote/nodes.py`** (typed, standalone):

```python
def expand_nodes(nodes: str) -> list[str]:
    """Expand a comma-separated node string; '^path' entries are read from a file."""

def local_node_names() -> frozenset[str]:
    """localhost, FQDN, hostname and short hostname of this machine."""

def is_local_node(node: str) -> bool: ...
```

This moves the small `expanded_node_list` / `Localhost` logic into typed code. Once all
callers are migrated, `common.expanded_node_list` delegates to it (or is deleted).

**`RunnerConfig`** (frozen dataclass, one place where `settings` is read):

```python
@dataclass(frozen=True)
class RunnerConfig:
    mode: str = "auto"  # "auto", "pdsh" or "ssh"
    user: Optional[str] = None
    pdsh_cmd: str = "pdsh"
    pdsh_ssh_args: Optional[str] = None
    ssh_extra_args: tuple[str, ...] = ()
    ssh_connect_timeout_sec: int = 10
    ssh_host_key_checking: str = "accept-new"
    kill_grace_sec: float = 5.0

    @classmethod
    def from_settings(cls) -> "RunnerConfig":
        """Read legacy settings once, converting every value to its declared type."""
```

`from_settings()` validates and converts each value (`str(...)`, `int(...)` wrapped in
`try/except` raising `ValueError` that names the key), as the guidelines require. Everything
downstream is strictly typed and independent of `settings`.

### 10.2 Settings keys

Keys sit beside the existing `pdsh_cmd` / `pdsh_ssh_args` (read via `settings.common`).
Draft v1's `pdsh_continue_on_error` does not exist in the code base and is dropped; the
existing `continue_on_error` setting is read **only** by the legacy adapter (section 11).

```yaml
cluster:
  user: cbt
  command_runner: auto            # auto | pdsh | ssh   (default: auto)
  ssh_extra_args: "-p 2222 -i ~/.ssh/cbt_key"
  ssh_host_key_checking: accept-new
```

The v1 aliases `remote_executor` / `command_runner` are collapsed to the single key
`command_runner`.

### 10.3 Selection

```python
def create_command_runner(config: RunnerConfig) -> CommandRunner:
    """Build a CommandRunner for the configured mode."""
```

A module-level function, not a class of classmethods:

| `mode` | pdsh found | Result |
|---|---|---|
| `pdsh` | yes | `PdshTransport` |
| `pdsh` | no | **`CommandRunnerConfigError`** (fail fast; never silently fall back) |
| `ssh` | - | `SshTransport` |
| `auto` | yes | `PdshTransport` (behaviour-preserving during migration) |
| `auto` | no | `SshTransport` |
| anything else | - | `CommandRunnerConfigError` naming the invalid value |

"pdsh found" is `shutil.which(config.pdsh_cmd) is not None` (which handles both absolute
paths and bare names). The last migration phase flips `auto` to prefer ssh.

### 10.4 Instance lifetime

One runner is created at startup in `cbt.py` after settings are loaded and passed to the
benchmark, cluster and monitoring factories. During the migration, a module-level accessor
(`remote.get_command_runner()` / `set_command_runner()` for tests) lets the legacy adapter
work without changing every constructor signature; it is removed when the last
`common.pdsh()` caller is gone. Benchmarks must **not** each build their own runner (v1's
example did, re-reading settings and instantiating per benchmark).

---

## 11. Migration

### 11.1 Call-site patterns (inventory)

About 29 files call `pdsh` / `pdcp` / `rpdcp` / `scp` today. They fall into six patterns, and
the design must cover each:

| Pattern | Example | New API |
|---|---|---|
| A. Blocking call | `common.pdsh(n, c).communicate()` | `runner.run(n, c)` |
| B. Launch several, then wait | [`fio.py:246-251`](../benchmark/fio.py) (one pdsh per endpoint, all concurrent) | `jobs = [runner.start(n, c) for ...]`, then `job.wait()` for each |
| C. Fire-and-forget daemon, stopped with `pkill` | `collectl_monitoring.py`, `blktrace_monitoring.py` | `runner.start()`; later `job.stop()` |
| D. Launch, then `kill(SIGINT)` | `perf_monitoring.py`, `top_monitoring.py` | `job.stop()` / `job.send_signal(SIGINT)` |
| E. Parse `host: line` stdout | `osd_pid_monitoring.py`, `common.get_fqdn_list` | iterate `CommandResult`s by node |
| F. File copy | `pdcp` / `rpdcp` / `scp` / `rscp`, `sync_files`, `cluster/ceph.py` | `push` / `pull` / `collect_results` |

**Pattern B is the one that goes wrong if migrated naively.** Replacing the loop with a
blocking `runner.run()` per endpoint would serialise work that runs concurrently today.

### 11.2 Legacy adapter (strangler)

`remote/legacy_adapter.py` re-implements `common.pdsh()` / `sh()` on top of the runner and
returns a `CheckedPopen`-compatible object:

| Legacy | Adapter behaviour |
|---|---|
| `pdsh(nodes, cmd, continue_if_error)` | `runner.start(nodes, cmd, check=not continue_if_error)` |
| `.communicate()` | `job.wait()` -> `(stdout, stderr)` reformatted with the `host: ` prefixes callers expect (pattern E) |
| `.wait()` | `job.wait()`, returns the worst return code |
| `.kill(sig)` | `job.send_signal(sig)` |
| default `continue_if_error` | `settings.common.get("continue_on_error", True)` (the only place this global is read) |

Gated by a settings flag so it can be enabled per deployment, then made the default.
Golden tests fix the exact output formats callers parse.

### 11.3 Phases

| Phase | Work | Exit criteria |
|---|---|---|
| **0 - Spike** | (a) record real pdsh stdout/stderr (success, one node failing, unreachable node, multi-line output) as fixtures; (b) validate the `setsid` + pidfile stop wrapper (5.4) on Rocky 9/10 and Ubuntu with sudo-started processes; (c) confirm ssh options on target distros | Written findings; fixtures committed; Q1-Q3 answered |
| **1 - Core** | `nodes`, `results`, `job`, `LocalTransport`, `SshTransport`, `CommandRunner`, config, factory, `cluster_ops`; full unit tests | Test suite green; mypy strict and pylint 10.0 with **no** override entries |
| **2 - Elbencho** | Replace `RemoteExecutor` / `AsyncSSHExecutor` in [`benchmark/elbencho.py`](../benchmark/elbencho.py) and `tests/test_bm_elbencho.py`; delete `remote/remote_executor.py` and `remote/async_ssh.py` | Elbencho behaviour unchanged (golden command strings, same output layout via `SUBDIR`); `ReplacingPdsh.md` updated |
| **3 - Adapter + pdsh** | `PdshTransport` and `parse_pdsh_output`; `legacy_adapter`; route `common.pdsh()` through it behind a flag | Existing `tests/test_common.py` and benchmark tests pass with the flag on and off |
| **4 - Monitoring** | Migrate `monitoring/*` (patterns A, C, D, E) | No `# type: ignore[no-untyped-call]` left in `monitoring/` |
| **5 - Benchmarks** | fio family (pattern B), then radosbench, hsbench, cosbench, getput, etc. | Per-benchmark golden tests unchanged |
| **6 - Cluster** | `cluster/ceph.py` and `common.sync_files` (pattern F) | `common.pdcp` / `rpdcp` / `scp` / `rscp` unused |
| **7 - Retire pdsh** | Flip `auto` to prefer ssh; remove `PdshTransport`, the adapter, and the pdsh entry in `README.md` prerequisites | #80193 closed |

Each phase is shippable on its own.

### 11.4 Example: fio, concurrent endpoints (pattern B)

Before ([`fio.py:246-251`](../benchmark/fio.py)):

```python
ps = []
for i in range(self.endpoints_per_client):
    p = common.pdsh(settings.getnodes("clients"), self.run_command(i))
    ps.append(p)
for p in ps:
    p.wait()
```

After - the endpoints still run concurrently, and a failure raises with every failed node
listed:

```python
clients = settings.getnodes("clients")
jobs = [self._runner.start(clients, self.run_command(i)) for i in range(self.endpoints_per_client)]
for job in jobs:
    job.wait()
```

### 11.5 Example: monitoring daemon (pattern C)

```python
class CollectlMonitoring(Monitoring):
    def start(self, directory: str) -> None:
        self._job = self._runner.start(self._nodes, f"collectl {self._args}", check=False)

    def stop(self) -> None:
        if self._job is not None:
            self._job.stop()
            self._job = None
```

---

## 12. Testing, Standards Compliance and Observability

### 12.1 Test strategy

Mock **one narrow boundary** per layer and assert exact strings, per
[`coding-guidelines.md`](dev/coding-guidelines.md):

| Layer | What is mocked | What is asserted |
|---|---|---|
| `CommandRunner` (routing, policy, logging) | a `FakeTransport` (test helper in `tests/`) returning canned `ManagedProcess`es | which nodes went to which transport; `check` raising / not raising; timeout results; result ordering; mixed local/remote; de-duplication |
| `SshTransport`, `PdshTransport` | `subprocess.Popen` | exact argv/env (golden command lines), user handling, extra args |
| `parse_pdsh_output` | nothing (pure function) | recorded real output fixtures: success, partial failure, unreachable node, multi-line output, no-prefix lines |
| `LocalTransport`, `Job` | nothing (real subprocesses: `true`, `false`, `sleep`, `echo`) | exit codes, stdout/stderr capture, timeout kill, `stop()` escalation, no orphans after `close()`, large-output drain (no deadlock) |
| `cluster_ops` | the runner (`FakeTransport`) | exact quoted command strings; `validate_removable_path` over a table of good/bad paths |
| `RunnerConfig.from_settings` | `settings` values | type conversion errors name the key |
| Factory | `shutil.which` | each row of the 10.3 table, including the fail-fast error |
| Legacy adapter | the runner | output prefix formats, `continue_if_error` mapping |

Benchmarks and monitors are tested by instantiating the **real class** with a test
configuration and injecting a `FakeTransport`-backed runner - not by stubbing constructors
and not with `MagicMock` objects standing in for domain types. A sketch:

```python
def test_collectl_start_issues_expected_command() -> None:
    transport = FakeTransport()
    runner = CommandRunner(local=transport, remote=transport, config=RunnerConfig())
    monitor = CollectlMonitoring(nodes="n1,n2", runner=runner, config={})

    monitor.start("/tmp/cbt/run1")

    assert transport.launched[-1].command.endswith("collectl -s+mYZ -i 1:10 -F0 -f /tmp/cbt/run1/collectl"), (
        "collectl must be started with the documented flags and output directory"
    )
```

### 12.2 Python 3.9 and tooling compliance

| Concern | How the design complies |
|---|---|
| Syntax | `list[str]`, `dict[...]`, `tuple[str, ...]` (PEP 585, 3.9); `Optional` / `Union` instead of `X \| Y`; no `match`, no `kw_only`/`slots` dataclass options, no `zip(strict=)`. `shlex.join` (3.8), `typing.Protocol` (3.8). |
| mypy strict | Every parameter, return and `__exit__` fully annotated; no `Any`; no entries added to the mypy override blocks; legacy untyped modules are not called from new code (`remote/nodes.py`, `RunnerConfig`). |
| ruff `N818` | Exception names end in `Error`. |
| ruff `B` / `UP` | `signal.SIGKILL` instead of the literal `9`; `start_new_session=True` instead of `preexec_fn`. |
| pylint W0105 | Field documentation uses `#` comments or class docstrings, not strings after fields. |
| pylint R0913/R0917/R0902 | Parameter bundles (e.g. the `parse_pdsh_output` input) and a deliberately small attribute count per class. |
| pylint R1732 | `Popen` is created inside `ManagedProcess`, with a single justified `# pylint: disable=consider-using-with` there, because the process must outlive the call. |
| Guidelines | No functions nested inside functions; no `else` after `return`; options compared as strings where relevant; docstrings on public classes and functions; shared behaviour in one base location rather than per backend. |
| Time | `time.monotonic()` for durations. |
| Decoding | `errors="replace"`; output is not `.strip()`ped at capture time (`message()` strips for display only). |

### 12.3 Observability

CBT's dual logging (concise CLI progress, exhaustive file log) is met as follows:

- The runner logs at `debug` only, which goes to the file log: command text, node count,
  per-node exit code and duration, and full stdout/stderr.
- `warning` is used only when `check=False` and a node failed.
- Concise CLI progress (`info`) remains the caller's responsibility, because only the caller
  knows what the command means ("Running fio randwrite test").

---

## 13. Open Questions and Risks

Questions needing maintainer sign-off are marked **(decision)**.

| # | Question / risk | Proposed answer |
|---|---|---|
| Q1 | **(decision)** New modules under the existing `remote/` package: `nodes.py`, `results.py`, `job.py`, `transport.py` (protocol + `PullLayout`), `local_transport.py`, `ssh_transport.py`, `pdsh_transport.py`, `command_runner.py` (incl. `RunnerConfig` and factory), `cluster_ops.py`, `legacy_adapter.py`. `STRUCTURE.md` must be updated alongside. | Approve placement in `remote/`, rather than a new top-level package. |
| Q2 | Does the `setsid` + pidfile stop wrapper work reliably without a tty, and when the process runs under `sudo`? | Phase 0 spike. If not, fall back to a transport-specific mechanism and document it. |
| Q3 | Does real pdsh output attribute per-node exit codes as described in 7.4 on all supported pdsh versions? | Phase 0 fixtures. If not, wrap the command to echo its own exit status per node. |
| Q4 | **(decision)** Default `ssh_host_key_checking`: `accept-new` (secure default) vs `no` (current behaviour). | `accept-new`, with the setting documented. Behaviour change for clusters whose host keys change between runs. |
| Q5 | **(decision)** Canonical pull layout. Legacy benchmarks use `SUFFIX`; Elbencho uses `SUBDIR`. | Support both now (default `SUFFIX`); align Elbencho's post-processing and drop `SUBDIR` later. |
| Q6 | **(decision)** Mixed local/remote node lists are split (legacy runs everything locally if the first node is local). | Split. Behaviour change; correct for all-remote and all-local lists, which are the only cases in current configurations. |
| Q7 | Per-process threads and 3 FDs per node limit very large clusters. | Documented; a `max_parallel` setting is deferred until a real cluster hits it. |
| Q8 | `auto` prefers pdsh during migration, so ssh-transport bugs are not exercised in the default configuration. | Run the test suite and one CI job with `command_runner: ssh` from Phase 1. |
| R1 | Behaviour parity of the legacy adapter for patterns that parse output. | Golden tests on every format callers consume (Phase 3). |
| R2 | `PdshTransport` is throwaway work. | Keep it minimal; delete in Phase 7. |

---

## Appendix A: Mapping from Legacy APIs

| Legacy | New |
|---|---|
| `common.pdsh(n, c).communicate()` | `runner.run(n, c, check=False)` (legacy default) or `check=True` |
| `common.pdsh(n, c, continue_if_error=False)` | `runner.run(n, c)` |
| `common.sh(local_node, c)` | `runner.run("localhost", c)` (routed locally) |
| `RemoteExecutor.run_command(n, c, continue_if_error)` | `runner.run(n, c, check=not continue_if_error)` |
| `RemoteExecutor.run_command_with_error_checking(n, c)` | `runner.run(n, c)` |
| `RemoteExecutor.make_remote_dir` / `clean_remote_dir` | `cluster_ops.make_remote_dir` / `clean_remote_dir` |
| `RemoteExecutor.sync_files(n, remote, local)` | `cluster_ops.collect_results(..., layout=PullLayout.SUBDIR)` |
| `common.pdcp(n, flags, src, dst)` | `runner.push(n, src, dst, recursive="-r" in flags)` |
| `common.rpdcp(n, flags, src, dst)` | `runner.pull(n, src, dst, recursive=...)` |
| `CheckedPopen.kill(sig)` | `job.send_signal(sig)` |
| `CheckedPopen.communicate()` | `job.wait()` |

## Appendix B: Comparison Matrix

| Feature | Legacy `common.pdsh` | `AsyncSSHExecutor` | `CommandRunner` |
|---|---|---|---|
| Local dispatch | `sh()` short-circuit (first node only) | none | automatic, all nodes inspected |
| Remote dispatch | pdsh | asyncio + ssh | pluggable `PdshTransport` / `SshTransport` |
| Return type | `CheckedPopen` (tuple of strings) | `list[tuple]` | `list[CommandResult]` |
| Per-node exit code | no (aggregate) | yes | yes |
| Error type | `Exception` | `RuntimeError` | `CommandExecutionError` (all failed nodes) |
| Timeout | none | none | per command; per-node result; remote process group killed |
| Background jobs | un-drained pipes, manual `kill` | none | `Job` with drained output, remote-aware stop |
| Cleanup on exit | none | none | `close()` + `atexit` |
| File transfer | `pdcp` / `rpdcp` / `scp` (different layouts) | `scp -r` pull | `push` / `pull` with explicit layout |
| Host key checking | pdsh settings | disabled | `accept-new` by default, configurable |
