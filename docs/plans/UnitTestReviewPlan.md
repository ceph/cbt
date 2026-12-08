# Implementation Plan: Unit Test Suite Remediation

> **Status:** In progress. **Stage 0 is complete and merged into `main`** (2 commits, `b2ea379` and `f0a8aff`, merged in
> PR #401). **Stage 1 is complete** (8 commits on
> `ch_wip_unit_test_review_stage1`, branched from `main`; not yet pushed). Stages 2-11 not started. Based on a review of
> all 70 files under `tests/` (1,224 passed, 3 skipped at review time and after Stage 0; 1,242 passed, 3 skipped after Stage 1 rebased on `main` at PR #397).
> **Scope:** `tests/` and the production defects the tests were hiding. No new features.
> **How to use this document:** each stage in section 4 is independent enough to be picked up on its own.
> Stages state *what* changes, *why*, how to *verify*, and the commits/PR split. Stage order is the suggested delivery order.

---

## 1. Summary of findings (read this first)

The suite is fast and green, but green does not mean the code is correct. About 100 mutation experiments
(deliberately breaking production code on a throwaway copy, then running the tests) showed many breakages going
unnoticed. The problems fall into five groups:

| # | Problem | What it means in practice | Stage |
|---|---------|---------------------------|-------|
| A | **Tests that do not test what they say** | The test name/docstring promises X; the test cannot fail if X breaks | 1, 2 |
| B | **Production bugs hidden by the tests** | Real defects exist and no test notices | 1 |
| C | **Over-mocked / assertion-free tests** | Tests only prove a mock was called, or assert nothing | 3, 8 |
| D | **Snapshot tests of defaults** (`test_bm_*.py`) | ~330 tests compare an object with a file produced from that same object; no CLI, option or error coverage | 4 |
| E | **Duplication** | The same code path is asserted in several files, or the same test is copy-pasted per benchmark/monitor/plotter | 5, 6, 7 |

Also: global state leaks between tests (Stage 8), missing coverage for core paths (Stage 9), and a few design
questions the tests currently paper over (Stage 10).

### 1.1 Production bugs found (to be confirmed by a failing test first)

| ID | Bug | Location | Verified by me? |
|----|-----|----------|-----------------|
| B1 | `self._files.remove(...)` while iterating `self._files`: a precondition file listed before real files silently drops a real file (reviewer repro: `iops` 2.0 instead of 3.0) | `post_processing/run_results/run_result.py:176` | Code read, yes. Repro by reviewer. **Fixed in stage 1 (6493df4)** |
| B2 | Boolean flags use `"true" if options.get(key) else None`; the workloads layer stringifies `False` to `"false"` which is truthy, so `deldirs: false` still emits `--deldirs` | `command/elbencho_command.py:99` | Code read, yes. Repro by reviewer. **Fixed in stage 1 (301450c)** |
| B3 | `CliOptions.__update__` is never called; `update()`/`__setitem__` overwrite existing keys, contradicting the class docstring | `cli_options.py` | Code read, yes |
| B4 | `OsdTopMonitoring.start()` never sets `_running_cmd`, so inherited `TopMonitoring.stop()` issues no `pkill` | `monitoring/top_monitoring.py:53,70,91` | Code read, yes. Repro by reviewer |
| B5 | `FIO._get_global_options()` does not copy `log_avg_msec`, so the validation in `_get_log_avg_msec()` is unreachable from real input. Worse than first thought: the time series window is always 1000 ms, so for a run with `log_avg_msec: 100` each window sums about 10 already averaged samples and IOPS is inflated about 10x (real fio 3.39 output: mean 30,432 against fio's 3,074) | `post_processing/run_results/benchmarks/fio.py:42,245` | Confirmed on real fio output (`"log_avg_msec" : "100"` is in `"global options"`). **Fixed in stage 1** |
| B6 | `file_is_precondition` is a bare substring match (`"precond" in str(path)`), so e.g. `/home/precond_user/...` matches | `post_processing/common.py:489` | Code read, yes |
| B7 | `TimestampAligner` percentile labels use `int(q*100)`: 29 becomes `p28`; windows floor with float division so exact 100 ms boundaries land in the previous window | `post_processing/parsers/timestamp_aligner.py` | Reviewer repro only |
| B8 | `bool(config.get("force_prefill"))` turns the string `"false"` into `True` | `benchmark/benchmark.py:54` | Reviewer repro only |
| B9 | `Monitoring.__init__` evaluates `DEFAULT_NODES` eagerly so an explicit `nodes` value still raises `AttributeError` for subclasses without it | `monitoring/monitoring.py:20` | Reviewer repro only |
| B10 | `CollectlMonitoring` raises raw `KeyError` for an unknown `{placeholder}`; perf/top raise a clear `ValueError` | `monitoring/collectl_monitoring.py` | Reviewer repro only |
| B11 | Run-dir for getput contains `//osd_ra-.../None`; baseline snapshot enshrines it | `benchmark/getput.py` (see `tools/baseline.json`) | Reviewer observation |
| B12 | `MonitoringFactory.start()` and `.stop()` build separate instances so per-instance runner state is lost | `monitoring/monitoring_factory.py` | Reviewer observation; test pins it |
| B13 | `collectl_dir.glob("*.cpu")` and `iterdir()` are unsorted so file selection is filesystem-order dependent | `post_processing/run_results/resources/collectl_resource.py:55`, `run_result_factory.py:59` | Reviewer observation |
| B14 | Time series bandwidth is wrong for fio logs. fio's bw log value is a rate (KiB/s) for each log entry, and `TimestampAligner` sums it per window. With per-I/O logs (`log_avg_msec` unset) a 1 s window of about 2,700 entries sums to about 7.0e10 B/s against a true 9.0e7 B/s (774x too high; pipeline `maximum_bandwidth` 79 GB/s for a run fio reports at 80 MB/s). With averaged logs the same sum of rates applies; before the B5 fix the 1000 ms window summed about 10 samples of a 100 ms log (first window 753,685,504 B/s against fio's 100,783,752 B/s). After the B5 fix a synthetic averaged 100 ms log gives 100,783,104 B/s (98,421 KiB/s x 1024), which matches fio, so averaged logs are correct when the window equals the log interval. IOPS is not affected for per-I/O logs: each entry has value 1, so the window sums add up to `total_ios` (219,970 against fio's 219,967) | `post_processing/parsers/timestamp_aligner.py`, `post_processing/run_results/benchmarks/fio.py:332` | Confirmed on real fio 3.39 output with and without `log_avg_msec`. **Not fixed in stage 1**: what a bandwidth sample means differs per log type, so it needs its own review |

**Rule for every bug above:** do not fix production code until a failing test demonstrates it (guidelines: tests first).
If on inspection a "bug" is intended behaviour, record the decision in the PR and test the intended behaviour instead.
Items B7-B13 need a decision from the maintainers before a fix; Stage 10 covers them.

### 1.2 Tests that cannot fail (examples; full list in Stage 1/2)

| Test | Why it cannot fail |
|------|--------------------|
| `test_fio_benchmarks.py::TestFIOGetLogAvgMsec::test_get_log_avg_msec_invalid_negative` / `_invalid_string` | `log_avg_msec` is never copied into `_global_options`, so the default is returned for the wrong reason |
| `test_run_result.py::test_process_precondition_file` | Path has no `precond` in it so the file is processed; only assertion is `_has_been_processed is True` |
| `test_bm_elbencho.py::test_run_does_not_call_pdsh` | `workloads={}` makes `run()` return early; every `patch` is dead; patches `common.pdsh` but `pdsh` is imported by name elsewhere |
| `test_logging_configuration.py::test_post_processing_loggers_propagate_to_cbt` | Tests Python's logger hierarchy, no CBT code |
| `test_post_processing_types.py` (whole file) | Language-feature tests; passes if aliases are redefined as `int` |
| `test_fio.py::test_do_nothing` | `assertTrue(True)` |
| `test_common.py::test_pdsh_no_cmd`, `test_pdcp_rpdcp` | Assert the opposite of the docstring / tautological; all three are skipped forever (need `CBT_TEST_NODES`) |

---

## 2. Ground rules for every stage

1. **Environment:** `cd /home/harriscr/cbt && source ceph.venv/bin/activate && export PYTHONPATH=/home/harriscr/cbt`.
2. **Baseline before each stage:** `pytest -c pyproject.toml tests/` must be green. Record the count; the stage's PR
   description states the before/after test count and why it changed.
3. **Gates per changed `.py` file** (project rule): `black --config pyproject.toml`, `ruff check --config pyproject.toml`,
   `mypy --config-file pyproject.toml`, and `pylint --rcfile pyproject.toml <file>` (one invocation per file, score 10.0).
   See rule 11: a file a stage touches must **leave** the stage clean, not merely no worse than it started.
4. **Tests first** for any production fix: commit N adds the failing test (marked `xfail(strict=True)` only if it must
   land separately), commit N+1 fixes production and removes the marker. Prefer one commit containing test + fix if
   the diff is small, so every commit is green.
5. **Mutation check (the real acceptance test).** For each strengthened or new test, apply the named production
   mutation on a scratch copy (`cp -r` to `/tmp`, never edit the repo to experiment) and confirm the test goes red.
   Each stage lists the mutations that must be caught.
6. **Do not lose coverage when deleting/merging.** Before removing or merging tests, confirm with
   `pytest --cov=<module> --cov-report=term-missing` on the touched module that covered lines/branches do not drop.
7. **Commit conventions:** subject `component: Sentence-case summary`; body explains *why*; `git commit -s`; add the
   `Assisted-by: LLM` trailer manually.
8. **Keep `STRUCTURE.md` current:** any added/renamed/deleted test file is updated in `STRUCTURE.md` in the same commit.
9. **Style for new/rewritten tests** (from `docs/dev/coding-guidelines.md` and the `writing-unit-tests` skill):
   real instantiation (no constructor stubs), mock only the remote boundary (`AsyncSSHExecutor` methods or
   `common.pdsh` at its import site), exact command/path strings, negative paths, descriptive assertion messages,
   `patch.object`/fixtures that restore global state, `tempfile`/`tmp_path` instead of patching `open`.
10. **Type hints on all tests** (`-> None`); no `# Made with Bob`/debug `print` leftovers.
11. **Files a stage touches leave it pylint 10.00 and mypy clean.** At the time of writing 41 of 68 test files score
    below 10.00 and mypy reports hundreds of errors, so this is an acceptance criterion for every stage, not
    something to fix in a separate sweep: most findings sit in code the later stages rewrite or delete, and fixing
    them first would mean doing the work twice. Files no stage touches are cleaned up in Stage 11. This does not
    apply retrospectively to Stage 0, which was mechanical (see the note under Stage 0).
12. **Protected access (`protected-access`, W0212): prefer the public interface.** If a test can reach the same
    behaviour through a public method, property or the constructor, it must. Where it genuinely cannot (a private
    helper with real logic and no public route, or a test that exists to pin an internal contract), use a narrowly
    scoped disable **with a comment saying why the public interface is not used**:
    ```python
    # The public get() would parse the whole file; this test pins the single-line parse only.
    # pylint: disable-next=protected-access
    result = parser._parse_line(line)
    ```
    Rules: (a) `disable-next` on the line, not a file- or module-wide `disable` (a block `disable`/`enable` pair
    only where several consecutive lines need the same justification); (b) the reason comment is mandatory and
    must be specific - "testing private method" is not a reason; (c) never use the pragma to set up state
    (`obj._data = ...`): construct the object properly or use a fixture (see Stage 8); (d) a reviewer may reject
    any pragma whose justification is weak.

---

## 3. Stage overview and PR plan

| Stage | Title | Nature | Commits | Suggested PR | Risk | Status |
|-------|-------|--------|---------|--------------|------|--------|
| 0 | Test-file lint hygiene | Mechanical | 2 | PR-0 (can merge with PR-1a) | Very low | **Complete; merged into `main`** (#401) |
| 1 | False-positive tests and the bugs they hide | Tests + small prod fixes | 5 (8 as delivered) | PR-1a..PR-1c | Low-Med | **Complete** (PR to be opened) |
| 2 | Delete tests that cannot fail | Deletion | 3 | PR-2 | Low | Not started |
| 3 | Make the core run-path tests real | Test rewrite | 5 | PR-3a, PR-3b | Medium | Not started |
| 4 | Replace snapshot tests with data-driven and golden tests | Test rewrite + tooling | 5 | PR-4a, PR-4b | Medium | Not started |
| 5 | Consolidate monitoring tests | Refactor tests | 5 | PR-5a, PR-5b | Low-Med | Not started |
| 6 | Post-processing result/factory tests | Dedupe + strengthen | 6 | PR-6a, PR-6b | Low-Med | Not started |
| 7 | Plotter, formatter and report-generator tests | Dedupe + strengthen | 6 | PR-7a, PR-7b | Low-Med | Not started |
| 8 | Global-state leakage, logging and progress | Test fixes | 3 | PR-8 | Low | Not started |
| 9 | Fill coverage gaps in core infrastructure | New tests | 4 | PR-9 | Low | Not started |
| 10 | Design decisions and remaining bugs | Needs maintainer input | 1 per bug | One PR per decision | Varies | Not started |
| 11 | Residual pylint/mypy cleanup | Mechanical + small fixes | 3 | PR-11 | Very low | Not started |

**Dependencies:** Stage 0 first (so later diffs are clean). Stage 1 before 2 (some "false positives" are rewritten,
not deleted). Stage 4 should precede Stage 3b only if you want the `getput` path fixed in the same sweep; otherwise
stages 3-9 are independent and can be parallelised across people. Stage 10 items can be pulled forward whenever the
maintainers decide.

```mermaid
flowchart LR
    S0[0 Lint hygiene] --> S1[1 False positives + bugs]
    S1 --> S2[2 Delete vacuous tests]
    S2 --> S3[3 Core run-path tests]
    S2 --> S4[4 Snapshot replacement]
    S2 --> S5[5 Monitoring]
    S2 --> S6[6 Post-proc results]
    S2 --> S7[7 Plotters/formatters/reports]
    S3 --> S8[8 Global state]
    S5 --> S8
    S2 --> S9[9 Coverage gaps]
    S1 -.decisions.-> S10[10 Design decisions]
    S8 --> S11[11 Residual pylint/mypy]
    S9 --> S11
    S6 --> S11
    S7 --> S11
```

---

## 4. Stages


### Stage 0 - Test-file lint hygiene

> **Status: complete and merged into `main`** (commits `b2ea379`, `f0a8aff`, merged in PR #401). Stage 0 was
> deliberately limited to `black` and `ruff`. It did not take pylint or mypy to 10.00/clean on the files it touched:
> that would have mixed behavioural clean-up into a mechanical commit, and rule 11 applies to the stages that follow.
> The Stage 0 commits therefore do not need amending.

**What changes:** formatting and lint only in `tests/`. No behaviour change.
- `black` reformat of the 16 files that currently fail `--check`: `test_common.py`, `test_bm_{nullbench,cephtestrados,hsbench,getput,kvmrbdfio,rbdfio,rawfio,fio,radosbench,librbdfio}.py`, `test_simple_report_generator.py`, `test_elbencho_command.py`, `test_workload.py`, `test_file_comparison_plotter.py`, `test_timestamp_aligner.py`.
- `ruff --fix` for auto-fixable rules: `I001` (11), `UP015` (10), `F401` unused `numpy` in `test_timestamp_aligner.py`.
- Manual fixes: `B017` at `test_run_result.py:348` (`pytest.raises(Exception)` -> `ValueError, match="is empty"`), `RUF043` (1), `RUF005` (3).
- `RUF012` (32, mutable class defaults) is **not** fixed here: it is concentrated in the generated `test_bm_*.py` files that Stage 4 replaces. Do not touch them twice.

**Why:** later stages produce large diffs; separating mechanical churn keeps those diffs reviewable. Also removes the "baseline is not clean" excuse.

**Verify:** `black --check` and `ruff check` on `tests/` show only the 32 `RUF012` findings; `pytest` count unchanged.

**Commits / PR**
1. `tests: Apply black formatting to test files` (pure formatting - reviewer can skip)
2. `tests: Fix ruff findings in test files` (small, reviewable)

One PR (PR-0). Can be merged into PR-1a if maintainers prefer fewer PRs.

---

### Stage 1 - False-positive tests and the bugs they hide

> **Status: complete** on branch `ch_wip_unit_test_review_stage1` (rebased onto `main` after PR #397; not yet pushed). Eight commits, because
> rule 11 (leave every touched test file at pylint 10.00) put each file's lint cleanup in its own commit, separate from
> the fix. The suite went from 1,224 to 1,232 passed on the original base, and from 1,236 (`main` after PR #397) to 1,242 after the rebase (3 skipped, unchanged). Every fix and rewritten test was checked
> with mutations on a scratch copy.
>
> | Plan commit | Delivered as |
> |-------------|--------------|
> | 1 (B1) | `caf40e7` run_result: Fix precondition file skipping dropping real volumes |
> | 2 (B2) | `71b9225` elbencho: Fix boolean options set to false still emitting their flag; `c80ba7d` tests: Bring elbencho tests to pylint 10.00 and mypy clean |
> | 3 (B5) | `675173c` fio: Fix time series IOPS inflated by ignoring log_avg_msec; `1c4bade` tests: Bring fio benchmark tests to pylint 10.00 |
> | 4 | `614d7c7` tests: Make the elbencho no-pdsh run test able to fail |
> | 5 | `5ebcfb0` tests: Make the plotter no-error-bars and colour tests able to fail; `9784496` tests: Bring the plotter tests to pylint 10.00 |
>
> Deviations from the table below:
> - **Commit 3:** B5 was fixed (not injected) because real fio 3.39 output confirmed it (time series IOPS about 10x too
>   high with `log_avg_msec=100`). That evidence was taken as the maintainer confirmation the plan asked for. The old
>   `_global_options` injection tests were replaced by tests that write real fio output and log files and call
>   `get_timeseries_data()`.
> - **Commit 4:** `Elbencho.run()` is exercised with one real workload, with `common.pdsh` and `workloads.workloads.pdsh`
>   both patched and asserted not called.
> - **Commit 5:** `test_memory_plotter.py` `add_y_data` and initialisation tests now go through `plot()` instead of
>   reading `_y_data_by_source` and `_main_axes`.
> - **Left alone, outside this stage:** `run_result.py` scores pylint 9.95 on `main` too (`too-many-locals`), and
>   `command/elbencho_command.py` is not black-formatted and has two `RUF012` findings.
> - **Found while doing B5:** B14, time series bandwidth, is not fixed here (see section 1.1).

**What changes:** rewrite tests that cannot fail so they exercise the code they name; add failing tests for B1, B2, B5 and fix production where the behaviour is unambiguously wrong.

| Commit | Test change | Production change | Mutation that must now be caught |
|--------|-------------|-------------------|----------------------------------|
| 1 | `test_run_result.py::test_process_precondition_file`: put the precondition file under a path containing `precond`, a real file elsewhere; assert `_processed_data` holds only the real file's data and `_files` excludes the precondition. Add a variant with the precondition listed **first** (exposes B1) | `run_result.py:176`: iterate over `list(self._files)` or build a filtered list instead of `remove()` during iteration (B1) | Replace `if not file_is_precondition(...)` with `if True`; remove `_files.remove` |
| 2 | `command/elbencho` tests: add `deldirs/mkdirs/s3nompcheck` = `False` and `"false"` -> flags absent (both `test_elbencho_command.py` and one end-to-end case via `Elbencho` in `test_bm_elbencho.py`) | `elbencho_command.py:99`: compare against `"true"` per coding-guidelines line 76 (B2) | `"true" if options.get(key) else None` |
| 3 | `test_fio_benchmarks.py::TestFIOGetLogAvgMsec`: make `_invalid_negative`/`_invalid_string` reach the validation (either via real input once B5 is fixed, or inject `_global_options["log_avg_msec"]`). Assert the logged warning with `assertLogs` | `fio.py:42`: copy `log_avg_msec` in `_get_global_options()` **only if** maintainers confirm this is intended (B5; otherwise inject and note) | Remove the `<= 0` check; remove the `except (ValueError, TypeError)` |
| 4 | `test_bm_elbencho.py::test_run_does_not_call_pdsh` -> replaced by a real lifecycle test (see Stage 3a). In this stage only: give it one real workload and patch `workloads.workloads.pdsh` so it is no longer vacuous | none | Add a `pdsh` call in `Elbencho.run()` |
| 5 | `test_directory_comparison_plotter.py:190` and `test_file_comparison_plotter.py:189` `test_draw_and_save_no_error_bars`: assert `errorbar` not called / `plot_error_bars=False`; `test_memory_plotter.py:120` assert colour used is `MEMORY_SOURCE_COLOURS["default"]` and not the supplied one | none | Enable error bars in comparison mode; honour the custom colour |

**Why:** these are the highest-value items - tests that give false assurance, and two real bugs (B1, B2) users can hit today.

**Verify:** each new/changed test fails on the unfixed code and on the listed mutation, passes after the fix. Full suite green.

**PRs:** PR-1a = commits 1-2 (two real bugs, small prod diffs). PR-1b = commits 3-4. PR-1c = commit 5 (test-only, plotters).

---

### Stage 2 - Delete tests that cannot fail

**What changes:** remove tests with no behavioural value. Pure deletions plus `STRUCTURE.md` updates.

| Commit | Remove | Reason |
|--------|--------|--------|
| 1 | `tests/test_post_processing_types.py` (322 lines) | Tests enum equality, `NamedTuple` stdlib methods and `isinstance(dict)` on literals; survives redefining aliases as `int`. `CPUPlotType` is unused by production. **Decision needed:** also delete the dead `CPUPlotType` enum (separate commit) or keep and leave untested. Keep one `ReportOptions` keyword-construction test only if a maintainer wants it |
| 2 | `test_fio.py::test_do_nothing`; constants-restating tests: `test_cpu_constants`, `test_io_constants`, `test_bandwidth_constants`, `test_iops_constants`, `TestCommonFormatPlotterConstants`, `test_constants` (report generator), `test_title_conversion_dict` if no user-visible contract, `TestLogSupportConstants` (replace by one real format test in Stage 8) | Restate literals; cannot fail unless the literal is edited |
| 3 | `test_logging_configuration.py::test_post_processing_loggers_propagate_to_cbt`; `test_common.py` three skipped `CBT_TEST_NODES` tests and unused `import unittest.mock` | Tests Python logger hierarchy; stale integration tests that never run and assert wrongly. Move their intent to Stage 9 (`CheckedPopen`/`pdsh` unit tests). Update `docs/AutomaticUnitTestGeneration.md:46` which documents `CBT_TEST_NODES` |

**Why:** each dead test costs reading time and gives false confidence. Fewer, stronger tests are easier to maintain.

**Verify:** before deleting, run `pytest --cov` on the touched modules and confirm no covered line becomes uncovered (expected: none). Test count falls by roughly 40.

**PR:** one PR (PR-2), three commits as above.

---

### Stage 3 - Make the core run-path tests real

**What changes:** the tests around `Elbencho.run()`, `Workloads.run()` and `Workload` currently mock almost everything and assert that mocks were called. Rewrite them to mock **only the remote boundary** (`AsyncSSHExecutor` methods; `workloads.workloads.pdsh` for legacy paths) and assert exact commands, nodes, order and `continue_if_error`.

**Why:** these are the most important code paths in CBT. Mutation runs showed these all survive today: skipping `sync_files`, skipping `dropcaches`/`dump_config`, swapping clean/make order, using `osds` instead of `clients`, `shlex.join` -> `' '.join`, broken auth flattening, `process.wait()` removed, fio commands never sent or sent to the wrong nodes, "no workloads" guard removed.

#### Stage 3a - Elbencho (`test_bm_elbencho.py`, `test_elbencho_command.py`)
| Commit | Change |
|--------|--------|
| 1 | New `TestElbenchoLifecycle`: real workload, `AsyncSSHExecutor` boundary mocked via an attached manager mock; assert exact call order `dropcaches -> make_remote_dir -> dump_config -> run_command(...) -> sync_files`, node lists equal `settings.getnodes("clients")`, `continue_if_error=False`, monitoring `start(output_dir)`/`stop`. Include `initialize()` (`test -x cmd_path` pre-flight, `cleandir`, `osd_ra` branch) and one negative case where `run_command_with_error_checking` raises |
| 2 | Auth end to end: `auth={"config": "...;url=http://rgw:7480", "s3_session_token": "tok"}` yields exact `--s3endpoints/--s3key/--s3secret/--s3sessiontoken`; add quoting golden test (space, `;`, `$`, `'` in bucket/secret) and `=`/`==` inside secret values |
| 3 | Tighten assertions: exact run-dir paths instead of `any("..." in d)`; `get_names()` exact string; `test_scalar_threads_and_iodepth` and `test_call_count_matches_run_matrix` assert the eight distinct `(--block,--threads,--iodepth)` tuples; fold duplicate instance-check tests and six copy-pasted `setUpClass/_make` into one base class; restore `settings.benchmarks` with `patch.object` |

#### Stage 3b - Workloads (`test_workloads.py`, `test_workload.py`)
| Commit | Change |
|--------|--------|
| 4 | `Workloads.run()`: patch only the pdsh boundary; assert fio command strings sent to `getnodes("clients")`, `process.wait()` awaited, script runs before ramp sleep before `MonitoringFactory.start`; "without benchmark type/executable/workloads" tests patch `pdsh`, `assertLogs("cbt","ERROR")` and `assert_not_called()`. Remove duplicate init/exist/get_names tests and `assertIsNotNone` tautologies |
| 5 | `Workload`: remove the `all_configs` patch in `test_get_output_directories`; build from real options; assert exact `(output_directory, [commands])` tuples, the 2x2x1 fan-out count and `volumes_per_client`; add `get_commands_list`, `phase_duration_secs`, `param_set_count`, `Workloads.command_groups`/`estimate_duration`; assert concrete command classes (`RbdFioCommand`, `ElbenchoCommand`) not the base; replace the setter-echo tests |

**Verify:** run each of the mutations above on a scratch copy and confirm a failure. `pytest tests/test_bm_elbencho.py tests/test_elbencho_command.py tests/test_workload.py tests/test_workloads.py` green.

**PRs:** PR-3a (Elbencho, 3 commits) and PR-3b (Workloads, 2 commits). Independent of each other.

---

### Stage 4 - Replace snapshot tests with data-driven and golden tests

**What changes:** the ten generated `test_bm_*.py` files (`cephtestrados, fio, getput, hsbench, nullbench, radosbench, kvmrbdfio, librbdfio, rawfio, rbdfio`; about 330 tests) compare each attribute with `tools/baseline.json`, which `tools/serialise_benchmark.py` writes from `b.__dict__` of the same code. Replace with:
1. **One data-driven module** `tests/test_bm_defaults.py`: build each benchmark once per class, loop over baseline keys with `subTest`, skip the keys the generator already skips (`cluster`, `acceptable`, `_workloads`, `_iodepth_per_volume`), keep a single md5 integrity check. This preserves the "constructor is deterministic" contract with one constructor call per benchmark instead of ~35.
2. **Per-benchmark golden tests** for behaviour the snapshots never reach.

**Why:** the snapshot is derived from the code under test, so regenerating it hides regressions. Mutating `self.ioengine = config.get(...)` to a constant still passes. About half of the pinned values are `None`/`""`/`False`/`0`. There is no CLI, option-propagation or negative-path coverage, against coding-guidelines lines 131-134. Also: the shared class-level `iteration` dict is mutated by `config.pop("acceptable")`, and tests need the repo root as CWD.

| Commit | Change |
|--------|--------|
| 1 | Add `tests/test_bm_defaults.py` (data-driven) alongside the old files; green. Use an absolute path from `__file__` for `tools/` fixtures; deep-copy the config per construction |
| 2 | Golden CLI/path/validation tests for the fio family: `fio` run + prefill command strings, `librbdfio.mkfiocmd`, `_calculate_iodepth_per_volume` (remainder distribution, total_iodepth < volumes), `rbdfio`/`rawfio`/`kvmrbdfio` `run_dir`/`out_dir`, `estimate_duration`, `rawfio` comma-separated `block_devices`, fio rbd + non-rbd ioengine error. Mock only `common.pdsh` |
| 3 | Golden tests for `radosbench` (commands, `read_only`+`write_only` error, cell expansion in `run_dir`), `hsbench` run command, `getput` `mkgetputcmd` and path (see B11), `cephtestrados`, `nullbench` |
| 4 | Strengthen `test_bm_force_prefill.py`: assert full prefill command and pdsh node arg; fold duplicate default/baseline tests with `subTest`; move `test_force_prefill_is_not_a_workload_global_option` next to `test_workloads.py:124`; add the `"false"` string case (B8, Stage 10) |
| 5 | Delete the ten old generated files and their md5 tests; update `tools/serialise_benchmark.py` to emit only the baseline (not test files) or the data-driven module; update `docs/AutomaticUnitTestGeneration.md` and `STRUCTURE.md` (line 110); `tools/test_bm_template.py` either removed or updated |

**Decision for the maintainers (before commit 5):** keep the generator at all? Recommended: keep `baseline.json` generation only; the data-driven module consumes it.

**Verify:** mutation list: `self.ioengine = "libaio"` constant in `benchmark/fio.py`; `--bs=4M`->`8M` in fio and librbdfio prefill; `all_configs` `acceptable` special-case removed; `deepcopy`->`copy.copy`. Count of tests falls by roughly 250 while coverage of `benchmark/*.py` must not drop (`pytest --cov=benchmark`).

**PRs:** PR-4a = commits 1-4 (additive, safe to merge). PR-4b = commit 5 (deletion + tooling/docs), after PR-4a merges.

---

### Stage 5 - Consolidate monitoring tests

**What changes:** `test_monitoring_{base,monitoring,collectl,blktrace,perf,top}.py` and `test_monitoring_factory.py` (about 150 tests).

**Why:** perf and top mirror each other test-for-test (default nodes, `issubclass`, "no pid attrs", local/remote start/stop, tool-missing, placeholders). `OsdPidMonitoring._start_per_pid` is tested four times via subclasses and never directly. Many tests are strict subsets of others (`*_proceeds_when_*_is_installed`). Meanwhile real gaps survive mutation: `Monitoring._user` read from wrong key, blktrace seekwatcher hard-coded to `/home/ceph`, `MonitoringFactory.get_all` order reversed, `hasattr` vs `isinstance` in `get_cpu_cycles`, and `OsdTopMonitoring.stop` issuing no `pkill` (B4).

| Commit | Change |
|--------|--------|
| 1 | Merge `test_monitoring_base.py` into `test_monitoring_monitoring.py`; drop `test_init_calls_settings_getnodes_with_resolved_nodes`, `..._fatal_false_does_not_raise...`; add `_user` from `cluster["user"]` test using a distinct value; tighten `logs_warning` to exact message |
| 2 | New `tests/test_monitoring_osd_pid.py` for `OsdPidMonitoring` with a minimal stub (no PID files warning, remote loop). Remove the four duplicated subclass tests |
| 3 | Parametrise perf/top shared behaviour over `(PerfMonitoring, TopMonitoring)` and `(OsdPerf, OsdTop)` with per-backend `(args, expected_cmd)`; delete structural tests (`issubclass`, `stop is Parent.stop`, default-nodes constants, "proceeds when installed" subsets); assert exact commands (`sudo perf stat -p 123 -o /tmp/output/perf/perf_stat.123`); use `match=r"\{unknown\}"`; replace `os.path.isdir/listdir/open` patching in `get_cpu_cycles` tests with `tmp_path` files; add `<not supported> cycles` case (**already added on branch `ch_fix_perf_cpu_cycles_parsing`**, together with a `cpu-cycles ... cycles_frequency` case and a mixed supported/unsupported case; port those tests to `tmp_path` here rather than adding duplicates) |
| 4 | Add OSD top start-then-stop test asserting a `pkill` (**fails today - B4**; fix in Stage 10 or here if the maintainers agree it is a bug). Collectl: assert literal command string (not built from `_args.format`) and add custom-args and unknown-placeholder negative test (B10). Blktrace: patch only `common.pdsh`, drop `patch.object(monitor, "_make_movies")`, use `user="admin"`, assert `call_count == 1` after failed tool check, missing `osds_per_node` validation |
| 5 | `test_monitoring_factory.py`: one parametrised `get_object` table asserting `type(x) is Cls` (not `isinstance`); assert promotion warning; reverse insertion order and `assert_has_calls` for `get_all` ordering; fix tautological `get_cpu_cycles_skips_non_perf_monitors` using real `CollectlMonitoring`; delete dead `get_all_calls`/`_get_all_side_effect` (lines 234-238); mark `test_stop_calls_get_all_independently...` `xfail(strict=True, reason="B12")` or remove if B12 is fixed |

**Verify:** mutation list in "Why". Test count drops by 25-30 with `pytest --cov=monitoring` unchanged or higher.

**PRs:** PR-5a = commits 1-2 (structure). PR-5b = commits 3-5 (parametrisation and bug-exposing tests).

---

### Stage 6 - Post-processing result and factory tests

**What changes:** `test_run_result*.py`, `test_resource_result*.py`, `test_fio_*result*.py`, `test_benchmark_result.py`, `test_collectl_resource.py`, `test_top_resource.py`, `test_fio_log_parser.py`, `test_timestamp_aligner.py`, `test_post_processing_common.py`, `test_fio.py`, `test_fio_benchmarks.py`, `test_rbdfio.py`.

**Why:** duplicated and misleading tests; important documented behaviour (`_merge_resource_data` memory aggregation and zero-reading guard, within-file duplicate timestamps, IPv6 stripping) survives mutation.

| Commit | Change |
|--------|--------|
| 1 | `test_run_result_factory.py`: replace ~25 tests with ~6 parametrised (map keys -> class; directory-name table incl. `NotImplementedError` cases; real assertion on `file_name_root` via `_files == [custom_output.0]`; `include_timeseries` propagation). Fix `test_multiple_subdirectories_uses_first` once B13 is decided (sorted scan) |
| 2 | `test_resource_result_factory.py`: parametrise FIO-only and collectl+FIO cases with a directory-layout helper; remove identical pairs (23/49, 179/200, 368/384, 399/422); rename the "graceful" tests to what they check (lazy construction) or make production graceful; assert exact values in the two "both sources" tests |
| 3 | `test_run_result_directory_detection.py`: keep one parent-fallback test and the integration test; delete the `find_iodepth_directory` re-tests (already in `test_post_processing_common.py:331`) and the `json.dump`/`Path.mkdir` mock tests; use real `RBDFIO(tmp, "x")` instead of `MagicMock(spec=RunResult)`. `test_run_result.py`: add `_merge_resource_data` non-zero memory, zero-reading-from-shared-source guard (pins the current zero-as-missing behaviour; revisit once D13 in `docs/plans/MultiNodePostProcessingPlan.md` is decided), source missing in new data; remove `test_volume_counter_not_stored_in_processed_data` (key does not exist); one JSON builder instead of five copies |
| 4 | Fio family: delete `MockFIO` and merge `test_fio.py` into `test_fio_result.py` using real `FIO` and fixtures; exact-dict `test_get_io_details`; add iodepth file-larger-than-path case; negative paths (`_extract_*_metric` `ValueError`, `total_ios == 0`, missing `clat_ns`); `test_fio_benchmarks.py`: one shared FIO fixture helper (~400 lines saved) and real log fixtures instead of mocked parsers; rename `test_rbdfio.py` -> `test_rbdfio_result.py` and assert exact aggregated values in `test_process_results` |
| 5 | Resource files: `test_resource_result.py` stub must read from file and tests assert against `test_data` (+ cache test); `test_collectl_resource.py` distinct values per sample, helper + parametrise, fix `uses_first` once sorted (B13); `test_top_resource.py` use `wraps` call-count for parse-once, add mixed good/bad row; `test_benchmark_result.py` replace stub-echo tests with one real `FIO` round trip, add `match=` and missing-file case; `test_fio_resource_result.py` negative paths and output-string format |
| 6 | `test_fio_log_parser.py`: within-file duplicate timestamps, partial-malformed, `assert_frame_equal`; `test_timestamp_aligner.py`: `rel=1e-9`, assert values in percentile/multi-window/multi-dataframe tests, `test_merge_removes_duplicate_columns` with different values, boundary and non-round-percentile cases (**exposes B7**); `test_post_processing_common.py`: exact SD value, IPv6, repeated-hostname id, invalid JSON for `read_intermediate_file`, `strptime` date check, parametrise blocksize tests |

**Verify:** mutations: `merged_mem` unchanged; `if False` for zero-guard; `cpu_files[-1]`; `get()` re-parse; keep-first-dataframe; removed IPv6 substitution; plain column selection instead of first `groupby`. Count falls ~60; `pytest --cov=post_processing` must not drop.

**PRs:** PR-6a = commits 1-3 (run_result and factories). PR-6b = commits 4-6 (fio family, resources, parsers).

---

### Stage 7 - Plotter, formatter and report-generator tests

**What changes:** all `test_*plotter*.py`, `test_*formatter*.py`, `test_report*.py`, `test_*report_generator.py`, `test_visualisation_directory_helpers.py`.

**Why:** the three metric plotter files duplicate base-class tests; comparison plotters repeat ~25 lines of mock setup four times; formatter base methods are tested in three files; the core `CommonOutputFormatter.process()` has no test; five tests in `test_time_series_plotter.py` assert nothing.

| Commit | Change |
|--------|--------|
| 1 | Plotters: test `TimeSeriesMetricPlotter` once (base-class test with a concrete subclass); `iops`/`bandwidth` files keep only the three getters and `_convert_value`; parametrise latency `add_*_data`; remove duplicated `bandwidth_conversion_to_mb` in `test_time_series_plotter.py:497`; one helper for the 45-line `zero_data`, parametrised over (method, metric) |
| 2 | Assertion-free tests (`test_time_series_plotter.py:236,422,429,465,475`) use `assertLogs("cbt.plotter", ...)` and assert no output side effects; `CPUPlotter`/`MemoryPlotter` invalid-value tests (`0.0` appended + warning); assert actual `plot`/`fill_between` arguments (colours, labels, line styles) in axis/cpu/latency tests; `test_simple_plotter.py`: exact `savefig` path, `_timeseries` filter test; `test_memory_plotter.py` -> `unittest.TestCase`; fix `axis_plotter` getter tests to use the public setter |
| 3 | Comparison plotters: shared mock-context helper for `test_directory_comparison_plotter.py` and `test_file_comparison_plotter.py`; convert bare `assert` to `self.assert*` |
| 4 | Formatters: keep `_find_all_testrun_ids`/`_get_testrun_directories` tests only in `test_base_formatter.py`; drop `test_path_property_consistency`; merge the three `ensure_output_directory` tests; rename `test_time_series_formatter.py` -> `test_fio_time_series_parser.py`; `TestProcess` in `test_time_series_output_formatter.py` runs `process()` on a real tmp tree, remove the empty-dict tautology |
| 5 | `CommonOutputFormatter`: add `process()`, `_write_operation_results()`, `_process_single_testrun()`, `_merge_results()` tests on a real tmp directory with sample FIO output, asserting generated JSON |
| 6 | Reports: parametrise `parse_namespace_to_options`, the three `skips_regeneration` tests (`_archive_has_intermediate_files`), the 20-differences true/false pair, `get_plot_file_stem`, empty-directory helper tests; remove duplicate sort tests across the four generator files (keep one in `test_report_generator.py`); real trigger of `result_code` through a failing `generate(throw_exception=False)`; exact title/filename regex in `test_simple_report_generator.py`; `test_report_script_exit_codes.py` success path runs against a minimal fixture archive |

**Verify:** mutations: enable error bars in comparison mode; use custom colour in memory plotter; drop first dataframe; remove `_timeseries` skip. `pytest --cov=post_processing` must not drop; `CommonOutputFormatter` coverage rises.

**PRs:** PR-7a = commits 1-3 (plotters). PR-7b = commits 4-6 (formatters, reports). Update `STRUCTURE.md` for renamed files.

---

### Stage 8 - Global-state leakage, logging and progress

**What changes:** `test_progress.py`, `test_logging_configuration.py`, `test_cli_options.py`, `test_async_ssh.py`.

**Why:** tests pass only because of alphabetical file order: `settings.cluster = {...}` rebinding and `progress._disabled` are never restored; a `MagicMock(spec=FileHandler)` stays on the global `cbt` logger and breaks the next `logger.info()` if run alone.

| Commit | Change |
|--------|--------|
| 1 | `test_progress.py`: `patch.object`/fixtures for `settings.cluster` and `progress._disabled`; real enabled bar with `StringIO` stream asserting `pbar.n/total` for `OverallBar.advance`, snap-to-100%, `get_overall_bar()`, `_logging_redirect` restore; `_tick` clamp case with `n=57`; ticker test asserts target/daemon/stop-event; parametrise `TestSetup` truth table; move `TestEstimateDuration` into the benchmark's own test file and bootstrap with `mock_initialize` + `Ceph.mockinit` |
| 2 | `test_logging_configuration.py`: save/restore handlers in `setUp/tearDown`; `test_setup_loggers_with_log_fname_adds_file_handler` uses a temp dir, emits a DEBUG record and reads the file; replace the constants tests by one test formatting a real `LogRecord` (incl. padding source and the `has_a_tty=True` branch); fix misleading `pads_levelname` test |
| 3 | `test_cli_options.py`: add duplicate-key test (**exposes B3**, fix in Stage 10 decision); remove `try/except KeyError: pytest.fail`; `test_async_ssh.py`: add `sync_files`, `_scp_pull_one/_all` golden argv, `make_remote_dir`/`clean_remote_dir` incl. unsafe-dir `SystemExit`; assert node set in fan-out, error message text; annotate helpers |

**Verify:** run the affected files **individually and in reverse order** (`pytest -p no:randomly tests/test_progress.py tests/test_workload.py ...`) and with `pytest -p no:cacheprovider tests/ --co` ordering reversed to prove no leakage. Mutations: stop restoring handler; remove `setup_loggers` file handler; remove `OverallBar.advance`.

**PR:** PR-8, three commits.

---

### Stage 9 - Fill coverage gaps in core infrastructure

**What changes:** new tests only.
- `common.py`: `pdsh` argv (`-S` placement, `-f` fanout, `PDSH_SSH_ARGS`), `CheckedPopen.communicate` (raises on non-zero, warns when `continue_if_error=True`) via patching `subprocess.Popen`, `pdcp`/`rpdcp` basenames (`<basename>.<node>`), `get_localnode`, `mkdirp` idempotent `EEXIST` and blocked-by-file.
- `benchmarkfactory`: `get_object` returns the right type for every registered name, unknown name -> `None`, `get_all` ordering/fan-out. Rename or move the existing `all_configs` tests into `test_common.py`/`test_all_configs.py` and parametrise `test_permutations_0/1/2`; add empty-list (zero configs) and nested-list cases.
- Benchmark validation negatives not covered by Stage 4 (if any remain).

**Why:** the `CBT_TEST_NODES` tests never ran, so `pdsh`/`CheckedPopen` have no unit coverage; `test_benchmarkfactory.py` tests `all_configs`, not the factory.

| Commit | Change |
|--------|--------|
| 1 | `tests/test_common.py` rewrite: unit tests for `pdsh`, `CheckedPopen`, `pdcp/rpdcp`, `mkdirp` |
| 2 | `tests/test_benchmarkfactory.py`: real factory tests |
| 3 | Move/parametrise `all_configs` tests, add edge cases |
| 4 | Update `docs/AutomaticUnitTestGeneration.md` (remove `CBT_TEST_NODES` text) |

**Verify:** mutations: remove `-S`, alter `continue_if_error` handling, delete a factory map entry, remove `acceptable` special-case. Coverage of `common.py` and `benchmarkfactory.py` rises.

**PR:** PR-9.

---

### Stage 10 - Design decisions and remaining bugs (maintainer input needed)

Each item is **one small PR** with: failing test (from the stage that exposed it) + fix + decision recorded in the PR body. Do not start until a maintainer answers the question.

| Bug | Question | Likely resolution |
|-----|----------|-------------------|
| B3 `CliOptions` | Should duplicate keys be preserved (docstring) or overwrite (current)? Which callers rely on which? Check `command/command.py`, `fio_command.py`, `elbencho_command.py` | Either override `__setitem__` to match docstring, or delete dead `__update__` and fix docstring |
| B4 `OsdTopMonitoring.stop` | Intended to `pkill`? | Set `_running_cmd` (or override `stop`); test from Stage 5 |
| B5 `log_avg_msec` | **Done in Stage 1** (`9375a1e`), confirmed on real fio 3.39 output | n/a |
| B6 `file_is_precondition` | Match job name / directory component instead of substring? | Check path parts or JSON `jobname` |
| B7 TimestampAligner | Round percentile labels; use integer ms windows | Use `round(q*100, ...)` / integer arithmetic |
| B8 `force_prefill` | Accept `"false"`? (workloads layer stringifies) | Parse string booleans consistently with coding-guidelines line 76 |
| B9/B10 monitoring | Lazy default nodes; raise `ValueError` for unknown placeholder in collectl | Align collectl with perf/top |
| B11 getput path | What is the intended `run_dir`/`out_dir`? | Fix doubled segment and `None`; update baseline via Stage 4 |
| B12 `MonitoringFactory` | Share instances between `start` and `stop`? | Context manager already does; make `start/stop` module-level use it |
| B13 unsorted globs | Deterministic selection? | `sorted(...)`, assert exact value |

---

### Stage 11 - Residual pylint and mypy cleanup

**What changes:** bring every test file that no earlier stage touched up to the project bar: `pylint --rcfile
pyproject.toml` at 10.00 and `mypy --config-file pyproject.toml` clean. Files that earlier stages touched already meet
this under rule 11, so Stage 11 should be small. **Re-measure first** (see Verify) and only list files that still fail.

**Why:** rule 11 only covers files a stage edits. Without a final sweep, untouched files would stay below the bar and
the definition of done ("clean") could not be met. Doing it last avoids fixing code that Stages 2-9 rewrite or delete.

**Baseline when this plan was written (68 test files):** 27 at pylint 10.00, 41 below. Message counts across `tests/`:

| Message | Count | Fix |
|---------|-------|-----|
| `protected-access` | 338 | Use the public interface; otherwise a `disable-next` with a reason (rule 12). Expect most of these to disappear in Stages 3, 6 and 7 |
| `missing-function-docstring` | 78 | Add a one-line docstring saying what behaviour is checked |
| `unspecified-encoding` | 54 | `encoding="utf8"` (matches production code) |
| `unused-argument` | 33 | Remove unused mock parameters; if the decorator must stay, use `_` prefix names |
| `missing-class-docstring` | 15 | One-line docstring |
| `too-many-public-methods` | 12 | Split the class or parametrise; a disable is acceptable only for a deliberately flat suite (state why) |
| `line-too-long`, `too-many-(positional-)arguments`, `import-outside-toplevel`, `too-few-public-methods`, `consider-using-dict-items` | about 44 | Fix case by case |

mypy: the generated `test_bm_*.py` files and many untyped helpers dominate the error count. Those files go in Stage 4,
so Stage 11 covers only what is left.

**Rules (same as rule 12):**
- No new file- or module-wide `# pylint: disable=...`. Narrow `disable-next` with a reason only.
- Do not add test modules to the mypy override blocks in `pyproject.toml` (coding-guidelines, Typing section).
- Do not change test behaviour. If a fix would change what a test asserts, it belongs in an earlier stage.

| Commit | Change |
|--------|--------|
| 1 | Mechanical: `encoding=` arguments, missing docstrings, unused arguments (one commit, easy to skim) |
| 2 | `protected-access`: switch to public interfaces where one exists; add reasoned `disable-next` for the rest |
| 3 | Typing: annotate remaining helpers and fixtures; resolve mypy errors without suppressions |

**Verify:**
```bash
source ceph.venv/bin/activate && export PYTHONPATH=$PWD
for f in tests/test_*.py; do echo "$(pylint --rcfile pyproject.toml $f 2>&1 | grep -o 'rated at [0-9.]*') $f"; done | grep -v "rated at 10.00"
mypy --config-file pyproject.toml tests/
```
Both must print nothing. Also `grep -rn "pylint: disable" tests/` - every hit must be a `disable-next` followed (or
preceded) by a comment giving a specific reason; review them in the PR description as a list.

**PR:** PR-11, three commits. Run last.

---

## 5. Suggested delivery order

1. **PR-0** lint hygiene.
2. **PR-1a, PR-1b, PR-1c** (bugs and false positives) - highest value, reviewable on their own.
3. **PR-2** deletions.
4. In parallel as people are available: **PR-3a, PR-3b**, **PR-4a then PR-4b**, **PR-5a/b**, **PR-6a/b**, **PR-7a/b**.
5. **PR-8** after 3 and 5 (they touch the same fixtures).
6. **PR-9**.
7. **Stage 10** PRs as decisions are made.
8. **PR-11** residual pylint/mypy cleanup, last.

Approximate size: 47 commits across 18 PRs, plus about 10 small Stage 10 PRs; net effect is roughly 250-330 fewer tests, with more behaviour covered.

## 6. Definition of done (whole programme)

- Every test named in section 1.2 is fixed or deleted.
- Every bug B1-B13 is either fixed with a test, or recorded as intended behaviour with a test pinning it.
- No test relies on file execution order (reverse-order and single-file runs pass).
- `black`, `ruff`, `mypy` clean and `pylint` at 10.00 on **every** file under `tests/` (not only changed ones, once
  Stage 11 is done); `RUF012` gone with the generated files.
- Every `# pylint: disable` in `tests/` is a `disable-next` with a specific reason comment; none are file-wide.
- All mutations listed in the stage "Verify" sections are caught.
- `STRUCTURE.md` and `docs/AutomaticUnitTestGeneration.md` match the final file set.

## 7. Appendix - how to run a mutation check

```bash
rm -rf /tmp/cbtmut && cp -r /home/harriscr/cbt /tmp/cbtmut && cd /tmp/cbtmut
# edit ONE production line, e.g. sed -i 's/"true" if options.get(key) else None/"true"/' command/elbencho_command.py
source /home/harriscr/cbt/ceph.venv/bin/activate && export PYTHONPATH=/tmp/cbtmut
python -m pytest -c pyproject.toml tests/<file> -q -o addopts=""   # must FAIL after the strengthening commit
```
Never run mutations in the repo working tree. Delete `/tmp/cbtmut` afterwards.
