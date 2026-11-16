# CBT Regression Detection Tool

`tools/check_regression.py` compares two CBT benchmark archive directories (a baseline and a candidate) and reports whether performance regressions occurred.

---

## Prerequisites

- **Intermediate JSON files:** The tool expects intermediate JSON files in a `visualisation/` directory within each archive.
  - In teuthology runs with a `report:` section in the CBT YAML (e.g., `results_file_root: "output"`), these files are generated automatically.
  - For archives without pre-existing intermediate files, generate them first using `tools/fio_common_output_wrapper.py`.
- **Matching Workloads:** Baseline and candidate runs should use the same or comparable workload configurations.
- *Note:* Automatic generation of missing intermediate files may be added in a post-MVP update.

---

## Usage

```bash
PYTHONPATH=. python3 tools/check_regression.py \
  --baseline <path/to/baseline_archive> \
  --candidate <path/to/candidate_archive> \
  [--weak 0.08] \
  [--strong 0.12] \
  [--no-color]
```

### Options

| Option | Type | Default | Description |
|---|---|---|---|
| `--baseline` | `str` (required) | — | Path to the baseline CBT archive directory. |
| `--candidate` | `str` (required) | — | Path to the candidate CBT archive directory. |
| `--weak` | `float` | `0.08` | Fractional worsening threshold for WEAK flags (default: 0.08 / 8%). Note: H3 low-depth latency uses fixed overriding thresholds (25% weak, 35% strong) due to higher noise floor. |
| `--strong` | `float` | `0.12` | Fractional worsening threshold for STRONG flags (default: 0.12 / 12%). |
| `--no-color` | `bool` | `False` | Disable ANSI terminal color codes in output. |

Thresholds are fractions, not percentages: `0.12` means 12%. Values of `1.0` or more are
accepted, since a latency or CPU rise can exceed 100%.

### Exit Codes

| Exit Code | Decision | Meaning |
|---|---|---|
| `0` | **PASS** | No significant regression detected. |
| `1` | **REVIEW** | Possible regression (or multiple weak signals) requiring human review. |
| `2` | **FAIL** | Clear regression detected exceeding the strong threshold. |
| `3` | **ERROR** | Input problem (e.g. missing directory, unparseable JSON, no matching workloads). |

The tool searches each archive recursively for `visualisation/` directories containing
intermediate JSON, so no particular archive layout is required.

---

## How Decisions Are Made

Each workload (one intermediate JSON file, e.g. `4096_1_randread`) present in both archives is
checked against six flags.

| Flag | Tier | Metric | Fires when |
|---|---|---|---|
| H1 | High | `maximum_iops` | drops |
| H2 | High | `maximum_bandwidth` | drops |
| H3 | High | latency at low iodepths | rises; uses 25% / 35% thresholds |
| M1 | Medium | `maximum_cpu_usage` | rises |
| M2 | Medium | `maximum_memory_usage` | rises |
| M3 | Medium | latency at high iodepths | rises |

Each flag lands in one band:

| Band | Meaning |
|---|---|
| VALID | Worsening within the weak threshold, or an improvement. |
| WEAK | Worsening at or above the weak threshold. |
| STRONG | Worsening at or above the strong threshold. |
| NOT_EVALUABLE | Value missing or non-numeric, fewer than 3 common iodepths (H3, M3), or a baseline of 0 with a non-zero candidate (H3, M1, M2, M3). |

### Workload decision

| Decision | Rule |
|---|---|
| FAIL | Any H flag is STRONG. |
| REVIEW | Any H flag is WEAK, any M flag is WEAK or STRONG, or any flag is NOT_EVALUABLE. |
| PASS | Otherwise. |

> *A workload in the baseline but missing from the candidate counts as REVIEW.*

### Run decision

`N` is the number of baseline workloads (paired plus missing).  
The number of failing workloads needed to fail the run is `fail_target = max(1, min(3, ceil(N × 0.5)))`:

| N | 1 | 2 | 3 | 4 | 5 | 6+ |
|---|---|---|---|---|---|---|
| `fail_target` | 1 | 1 | 2 | 2 | 3 | 3 |

| Decision | Rule |
|---|---|
| FAIL | `fail_count >= fail_target` |
| REVIEW | `fail_count > 0`, `review_count > 1`, any workload missing, or `review_count == 1` with `N < 3` |
| PASS | Otherwise. |

For 6 or more workloads, 3 failing workloads fail the run regardless of `N`.  
A single REVIEW workload with no additional FAILs is tolerable when `N >= 3`.

---

## Relationship to `tools/is-regression.py`

The two tools answer different questions and are used alongside each other.

- `tools/is-regression.py` takes two sets of repeated throughput or response-time samples and runs a t-test with a variance check.
- `tools/check_regression.py` compares one baseline CBT archive against one candidate archive,
  workload by workload, using fixed thresholds on the response-curve data.

---
### Note
> **Duplicate workload files are not aggregated.** If the same workload file appears in more
>  than one `visualisation/` directory (e.g. several iterations or client hosts), the first in
>  path order is used and the rest are ignored with a warning.