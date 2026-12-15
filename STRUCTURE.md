# CBT Repository Structure

Git-tracked source files only. Excludes `__init__.py`, images, JS/CSS/TeX assets, and untracked/ignored local files.

```
cbt/
├── cbt.py                          # entry point — parses config, drives the run
├── benchmarkfactory.py             # maps benchmark name → benchmark class
├── client_endpoints_factory.py     # maps endpoint name → client_endpoints class
├── settings.py                     # global settings object (singleton)
├── cbt_types.py                    # shared type aliases
├── common.py                       # shared utilities (pdsh, async SSH wrappers, paths)
├── cli_options.py                  # argparse CLI definition
├── logging_configuration.py        # logging setup
├── compare.py                      # result comparison helpers
├── plot_results.py                 # standalone plot-results script
├── progress.py                     # progress bar / ETA tracking
├── pyproject.toml                  # project settings for unit tests and code quality tools
├── statistic.py                    # statistical helpers
├── requirements.txt                # runtime deps for teuthology (pip); kept in sync with pyproject.toml by a test
├── setup.sh
│
├── benchmark/                      # one module per benchmark tool
│   ├── benchmark.py                # abstract Benchmark base class
│   ├── elbencho.py                 # Elbencho (file/S3) benchmark
│   ├── fio.py
│   ├── rbdfio.py
│   ├── kvmrbdfio.py
│   ├── librbdfio.py
│   ├── rawfio.py
│   ├── radosbench.py
│   ├── cephtestrados.py
│   ├── cosbench.py
│   ├── hsbench.py
│   ├── getput.py
│   ├── nullbench.py
│   └── lis.py
│
├── command/                        # CLI command builders (separate from benchmark logic)
│   ├── command.py                  # abstract Command base class
│   ├── elbencho_command.py         # builds elbencho CLI invocations
│   ├── fio_command.py
│   └── rbd_fio_command.py
│
├── workloads/                      # workload iteration (iodepth/bs/threads sweeps)
│   ├── workload.py                 # Workload base class + sweep logic
│   ├── workloads.py                # Workloads collection / run orchestration
│   └── workload_types.py           # type aliases for workload config dicts
│
├── cluster/
│   ├── cluster.py                  # abstract Cluster base class
│   └── ceph.py                     # Ceph cluster lifecycle (start/stop/dump logs)
│
├── client_endpoints/               # storage access layer per protocol
│   ├── client_endpoints.py         # abstract base
│   ├── ceph_client_endpoints.py
│   ├── rgws3_client_endpoints.py   # RGW/S3 endpoint
│   ├── cephfsfuse_client_endpoints.py
│   ├── cephfskernel_client_endpoints.py
│   ├── librbd_client_endpoints.py
│   ├── rbdfuse_client_endpoints.py
│   ├── rbdkernel_client_endpoints.py
│   ├── rbdnbd_client_endpoints.py
│   └── rbdtcmu_client_endpoints.py
│
├── remote/                         # remote execution layer
│   ├── remote_executor.py          # RemoteExecutor abstract base (transport-agnostic)
│   └── async_ssh.py                # asyncio SSH executor (pdsh-free)
│
├── monitoring/                     # in-run monitoring plugins
│   ├── monitoring.py               # abstract base
│   ├── monitoring_factory.py
│   ├── collectl_monitoring.py
│   ├── blktrace_monitoring.py
│   ├── perf_monitoring.py
│   └── top_monitoring.py
│
├── parsing/                        # legacy HTML/DB result parsing
│   ├── database.py
│   └── htmlgenerator.py
│
├── post_processing/                # result post-processing pipeline
│   ├── common.py
│   ├── post_processing_types.py
│   ├── report.py
│   ├── regression/                 # regression detection (POC)
│   │   ├── loader.py
│   │   ├── flags.py
│   │   ├── decisions.py
│   │   ├── summary.py
│   │   └── runner.py
│   ├── formatter/
│   │   ├── base_formatter.py
│   │   ├── common_output_formatter.py
│   │   └── time_series_output_formatter.py
│   ├── parsers/
│   │   ├── elbencho_json_parser.py   # reads the phases of an elbencho --jsonfile
│   │   ├── fio_log_parser.py
│   │   ├── fio_time_series_parser.py
│   │   └── timestamp_aligner.py
│   ├── plotter/                    # ~15 plotter modules (io, cpu, memory, time-series…)
│   ├── reports/
│   │   ├── report_generator.py
│   │   ├── simple_report_generator.py
│   │   ├── comparison_report_generator.py
│   │   └── time_series_report_generator.py
│   └── run_results/
│       ├── run_result.py
│       ├── run_result_factory.py
│       ├── elbencho_s3.py          # elbencho workload results → common format
│       ├── benchmark_result.py
│       ├── resource_result.py
│       ├── resource_result_factory.py
│       ├── benchmarks/fio.py
│       ├── benchmarks/elbencho.py
│       └── resources/              # collectl_resource, elbencho_resource, fio_resource, top_resource
│
├── tests/                          # pytest suite — mirrors src layout
│   ├── test_bm_<name>.py           # benchmark unit tests (one per benchmark)
│   ├── test_bm_elbencho_total_iodepth.py  # elbencho total_iodepth / num_buckets validation and run loop
│   ├── test_bm_force_prefill.py    # force_prefill option across librbdfio / fio / hsbench
│   ├── test_fio_command.py         # FioCommand option handling (via RbdFioCommand)
│   ├── test_elbencho_command.py
│   ├── test_elbencho_results.py    # elbencho results → common format, end to end
│   ├── test_workload.py
│   ├── test_workloads.py
│   ├── test_async_ssh.py
│   ├── test_monitoring_*.py
│   ├── test_report_script_exit_codes.py  # exit status of tools/ report scripts
│   ├── test_requirements_sync.py   # requirements.txt lists the same packages as pyproject.toml
│   ├── test_regression_loader.py
│   ├── test_regression_flags.py
│   ├── test_regression_decisions.py
│   ├── test_regression_summary.py
│   ├── test_check_regression.py      # tools/check_regression.py CLI exit codes
│   └── test_post_processing_*.py / test_*_plotter.py / test_*_formatter.py …
│
├── tools/                          # standalone offline analysis scripts (not imported)
│   ├── check_regression.py         # compare candidate archive against baseline for regressions
│   ├── config_wizard.py
│   ├── serialise_benchmark.py
│   ├── crimson/                    # Crimson OSD-specific bench helpers
│   ├── fio_objectstore_tools/
│   ├── fio_visualize_data/
│   └── fio-parse-jsons/
│
├── example/                        # reference YAML configs for various setups
│   └── wip-elbencho/elbencho_ex.yaml
│
├── docs/
│   ├── ARCHITECTURE.md             # architecture boundaries & execution contracts
│   ├── check-regression.md         # regression detection POC guide and examples
│   ├── dev/coding-guidelines.md    # ← read before writing any code (see AGENTS.md)
│   ├── workloads/elbencho-s3.md    # Elbencho S3 feature doc
│   ├── ForcePrefill.md             # force_prefill option (override use_existing_volumes / prefill: False)
│   ├── BufferPattern.md            # buffer_pattern option (librbdfio: data fio writes, per workload)
│   ├── plans/                      # working plans for planned/in-progress work (index: plans/README.md)
│   │   ├── README.md               # plan index, status and dependencies
│   │   ├── BenchmarkModernisationPlan.md  # coordinating plan: FIO + client_endpoints + RemoteExecutor (pdsh and OpenSSH backends)
│   │   ├── FioConsolidationPlan.md        # one Fio benchmark class and one fio command builder
│   │   ├── ClientEndpointsPlan.md         # typed client_endpoints as the FIO target layer
│   │   ├── RemoteExecutorPlan.md          # one remote/local executor interface, pdsh and OpenSSH backends
│   │   ├── MultiNodePostProcessingPlan.md # multi-node post-processing
│   │   ├── UnitTestReviewPlan.md          # unit test suite remediation
│   │   └── FioCliGoldenTestsPlan.md       # golden tests for the generated FIO CLI flags
│   └── *.md                        # design/release/integration docs
│
└── .agents/
    └── skills/
        ├── executing-plans/SKILL.md
        ├── writing-unit-tests/SKILL.md
        └── parallel-review-changes/SKILL.md
```
