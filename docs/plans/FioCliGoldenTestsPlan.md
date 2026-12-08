# FIO CLI Golden Tests — Plan

## Purpose

The FIO benchmark refactor replaced hand-built string concatenation in each
benchmark class's `run()` method with a structured Command object hierarchy
(`RbdFioCommand`, `LibaioFioCommand`, `EndpointFioCommand`).  The old
string-builder methods (`mkfiocmd`, `run_command`, `_build_fio_cmd`) were
deleted in Phase C/D of the refactor.

The existing `test_io_loop.py` tests verify structural properties of the
generated commands (correct number of pdsh calls, target path present, output
path structure, iodepth distribution) but do **not** verify the complete set
of FIO flags for a representative parameter set.  This means a change to the
Command layer or `_populate_common_io_options()` that silently drops or adds a
flag would not be caught.

This plan defines golden CLI output tests that close that gap for all five FIO
benchmark classes.

---

## Intent

Each golden test class:

1. Instantiates a benchmark with a **representative config** (derived from the
   example YAML files in `example/`) — not a minimal stub.
2. Runs `_run_io_loop()` with `common.pdsh` mocked.
3. Asserts the **presence and value** of every FIO flag expected in the
   generated CLI string.
4. Asserts the **absence** of flags that must not appear (e.g. `--runtime` when
   `time:` is not configured).
5. Pins known **deliberate behavioural differences** from the old code with an
   explanatory comment so future readers understand why the test asserts what
   it does.

The tests are **not** character-for-character string comparisons.  They assert
individual flags so that unrelated changes (e.g. flag ordering within the
Command class) do not cause spurious failures.

---

## File

`tests/test_fio_cli_golden.py`

One test class per benchmark.  All five classes in the same file for easy
cross-reference.

---

## Known Deliberate Differences from the Old Code

These are documented here so the test assertions are understood in context.
Each difference must have a comment in the test that references this section.

### D1 — `--runtime` / `--ramp_time` not emitted by default (RawFio, KvmRbdFio)

Old `RawFio.__init__` and `KvmRbdFio.__init__` stored:
```python
self.time = str(config.get('time', '300'))
self.ramp = str(config.get('ramp', '0'))
```
and unconditionally appended `--runtime=300` and `--ramp_time=0` to the CLI.

New `FioBenchmark.__init__` stores `time` and `ramp` as `Optional[int]`
defaulting to `None`.  When not configured, neither flag is emitted.

**Why this is correct:** Every example YAML (`example/example-kvmrbdfio.yaml`,
`example/example-raw.yaml`) explicitly sets `time:` and `ramp:`.  The old
defaults were incidental values, never documented as intentional.  When not
set, fio runs until the configured `size` is exhausted, which is the correct
fio default behaviour.

**Test assertions:** One test asserts the flag IS emitted when configured.
One test asserts the flag is NOT emitted when omitted from config.

### D2 — `--runtime=None` / `--ramp_time=None` never emitted (RbdFio)

Old `RbdFio.__init__` stored:
```python
self.time = str(config.get('time', None))   # → 'None' when not configured
self.ramp = str(config.get('ramp', None))   # → 'None' when not configured
```
and conditionally emitted `--runtime=None` / `--ramp_time=None`.  This was a
documented bug (Phase A of the completion plan).

New code: `Optional[int]`, never emitted when `None`.

**Test assertion:** Explicit test that `--runtime=None` and `--ramp_time=None`
never appear in the output.

### D3 — `--log_avg_msec` appears before `>` redirect (RbdFio)

Old `RbdFio._build_fio_cmd()` / `mkfiocmd()` appended `--log_avg_msec` after
the `self.names > out_file` tail, placing it after the shell redirect — a bug
that caused fio to silently ignore it.

New code: `FioCommand._parse_options()` places it with the other options,
before `_generate_full_command()` appends the redirect.

**Test assertion:** When `log_avg_msec:` is configured, `--log_avg_msec=N`
appears at a position before `>` in the string.

### D4 — `--end_fsync=0` always emitted (RawFio, KvmRbdFio)

Old string builders for `RawFio` and `KvmRbdFio` did not emit `--end_fsync`.
New `FioCommand._parse_options()` always emits it (defaulting to `0`).

**Why this is harmless:** `end_fsync=0` is fio's own default.  Explicitly
passing it changes nothing.

**Test assertion:** `--end_fsync=0` is present.

### D5 — `--invalidate=0` always emitted (RawFio, KvmRbdFio)

Old string builders for `RawFio` and `KvmRbdFio` did not emit `--invalidate`.
New `FioCommand._REQUIRED_OPTIONS` always emits it.

**Why this is harmless:** Same reasoning as D4.

**Test assertion:** `--invalidate=0` is present.

### D6 — `--direct=1` always emitted, not configurable (Fio)

Old `Fio.run_command()` emitted `--direct=%s % self.direct`, allowing `direct:
0` in the YAML to produce `--direct=0`.  New code: `FioCommand._REQUIRED_OPTIONS`
always emits `--direct=1`.

**Why this is correct:** `direct` is a Command-layer concern.  The `Fio`
benchmark always targets endpoint abstractions (directories, RBD images) where
`O_DIRECT` is required for correct results.  The old configurability was never
exercised in any example config.

**Test assertion:** `--direct=1` is always present.

---

## Test Matrix per Benchmark Class

### `TestLibrbdFioCliGolden`

Representative config: `volumes_per_client=1`, `iodepth=16`, `numjobs=1`,
`mode=write`, `op_size=4194304`, `vol_size=65536`, `time=60`, `ramp=5`.

Flags to assert present:
- `sudo` prefix (when `no_sudo` not set)
- `--ioengine=rbd`
- `--rw=write`
- `--bs=4194304`
- `--iodepth=16`
- `--numjobs=1`
- `--direct=1`
- `--invalidate=0`
- `--end_fsync=0`
- `--output-format=json,normal`
- `--runtime=60`
- `--ramp_time=5`
- `--pool=cbt-librbdfio`
- `--write_iops_log=`, `--write_bw_log=`, `--write_lat_log=` present
- `> ... output.0` redirect

Flags to assert absent when not configured:
- `--norandommap`
- `--random_distribution`
- `--rate_iops`
- `--log_avg_msec`
- `--time_based`

Additional cases:
- D2: `--runtime=None` never emitted
- D3: `--log_avg_msec` before `>` when configured
- `randrw` mode emits `--rwmixread` / `--rwmixwrite`
- `no_sudo=True` drops `sudo` prefix
- `recovery_test` adds `--time_based`

---

### `TestRbdFioCliGolden`

Representative config: `concurrent_procs=1`, `iodepth=16`, `numjobs=1`,
`mode=write`, `op_size=4194304`, `vol_size=65536`, `time=300`, `ramp=10`.

Flags to assert present: same structural set as LibrbdFio but via
`LibaioFioCommand` — `--ioengine=libaio`, `--size=58982M`,
`cbt-kernelrbdfio-` in names string.

Additional cases:
- D2: `--runtime=None` / `--ramp_time=None` never emitted
- D3: `--log_avg_msec` before `>` when configured

---

### `TestRawFioCliGolden`

Representative config: from `example/example-raw.yaml` —
`block_devices=/dev/vdb`, `concurrent_procs=1`, `iodepth=16`, `numjobs=1`,
`mode=write`, `ioengine=libaio`, `op_size=4096000`, `vol_size=1024`,
`time=60`, `ramp=0`.

Flags to assert present: `--ioengine=libaio`, `--rw=write`, `--bs=4096000`,
`--size=922M`, `--runtime=60`, `--ramp_time=0`, `--output-format=json`
(not `json,normal`), `--end_fsync=0` (D4), `--invalidate=0` (D5).

Additional cases:
- D1: no `--runtime` / `--ramp_time` when `time`/`ramp` not configured
- `startdelay` present/absent
- Logging suppressed when `log_iops/bw/lat=False`
- `log_avg_msec` before `>` redirect

---

### `TestKvmRbdFioCliGolden`

Representative config: from `example/example-kvmrbdfio.yaml` —
`block_devices=/dev/vdb`, `concurrent_procs=1`, `iodepth=2`, `numjobs=1`,
`mode=randwrite`, `op_size=4096`, `vol_size=64`, `time=60`, `ramp=20`,
`startdelay=10`, `rate_iops=2`.

Flags to assert present: `--ioengine=libaio`, `--rw=randwrite`, `--bs=4096`,
`--size=58M`, `--runtime=60`, `--ramp_time=20`, `--startdelay=10`,
`--rate_iops=2`, `--end_fsync=0` (D4), `--invalidate=0` (D5).

Additional cases:
- D1: no `--runtime` / `--ramp_time` when not configured
- `randrw` mode emits `--rwmixread` / `--rwmixwrite`
- `recovery_test` adds `--time_based`

---

### `TestFioCliGolden`

Representative config: `endpoint_type=directory`, `endpoints_per_client=1`,
`iodepth=16`, `numjobs=1`, `mode=write`, `ioengine=libaio`, `op_size=4194304`,
`size=4096`, `logging=True`, `time=60`, `ramp=5`.

Flags to assert present: `--ioengine=libaio`, `--rw=write`, `--bs=4194304`,
`--size=4096M`, `--iodepth=16`, `--numjobs=1`, `--direct=1` (D6),
`--runtime=60`, `--ramp_time=5`, `--write_iops_log=`, `--write_bw_log=`,
`--write_lat_log=`.

Additional cases:
- D6: `--direct=1` always present regardless of config
- `logging=False` suppresses all three log flags
- `log_avg_msec` only emitted when `logging=True`
- `bssplit` wins over `op_size`
- `bsrange` wins over `op_size` but loses to `bssplit`
- `bs` wins over `op_size` but loses to `bssplit`/`bsrange`
- `sync` flag emitted when configured
- `randrw` mode emits `--rwmixread` / `--rwmixwrite`
- `recovery_test` adds `--time_based`
- `norandommap` emitted when configured

---

## Implementation Notes

- All benchmark factories follow the same pattern as `test_io_loop.py`:
  `patch("settings.cluster", ...)`, `patch("settings.getnodes", ...)`,
  `patch("common.get_osd_ra", ...)`.
- `_run_io_loop()` is called with `common.pdsh` mocked; CLI strings extracted
  from `call_args_list`.
- `Fio` tests stub `endpoint_type`, `endpoints_per_client`, and `endpoints`
  directly on the benchmark object after construction (same pattern as
  `test_io_loop.py`).
- `LibrbdFio` tests stub `common.get_fqdn_cmd` to return a fixed string so
  the rbdname is deterministic.
- Tests use `assertIn` / `assertNotIn` for individual flags, not full-string
  comparison, so flag ordering changes within the Command class do not cause
  spurious failures.
- Each difference from the old behaviour (D1–D6) gets a comment referencing
  this plan document and the section number.
