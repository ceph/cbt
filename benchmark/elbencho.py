"""Elbencho S3 benchmark, driven by the shared Workloads pipeline.

The generated commands are fanned out to the client nodes through the pdsh-free
``RemoteExecutor``."""

import logging
import os
from typing import Any

import yaml

import settings
from command.command import require_int
from command.elbencho_command import ElbenchoCommand
from monitoring.monitoring_factory import MonitoringFactory
from remote.async_ssh import AsyncSSHExecutor
from remote.remote_executor import RemoteExecutor
from workloads.workload_types import WorkloadType

from .benchmark import Benchmark

logger = logging.getLogger("cbt")


class Elbencho(Benchmark):
    """Elbencho S3 benchmark driven by the shared Workloads pipeline."""

    def __init__(self, archive_dir: str, cluster: Any, config: dict[str, Any]) -> None:
        # auth comes in from the YAML as a nested dict; flatten it to
        # strings now so the Workloads pipeline (which stringifies everything)
        # doesn't mangle it.
        self.auth = config.get("auth", {})
        config["s3_auth_config"] = self.auth.get("config", "")
        config["s3_session_token"] = self.auth.get("s3_session_token", "")
        config.pop("auth", None)

        # Before super().__init__(), which builds the Workloads and would hit
        # an AttributeError on a malformed section first.
        self._validate_workloads_shape(config.get("workloads", {}))

        super().__init__(archive_dir, cluster, config)  # type: ignore[no-untyped-call]

        self.cmd_path = config.get("cmd_path", "/usr/local/bin/elbencho")

        # RemoteExecutor is the ABC which allows us to easily
        # swap out AsyncIO as the fan-out tool later if needed.
        self._remote: RemoteExecutor = AsyncSSHExecutor()

        self.base_run_dir = self.run_dir

        self._validate_workloads()

        for wl_name, wl_params in config.get("workloads", {}).items():
            logger.info("Elbencho workload '%s': %s", wl_name, wl_params)

    # ------------------------------------------------------------------
    # Duration estimation
    # ------------------------------------------------------------------

    def estimate_duration(self) -> int:
        """Estimate total wall-clock seconds for all elbencho workloads.

        Delegates to :meth:`~workloads.workloads.Workloads.estimate_duration`,
        which in turn uses :meth:`~workloads.workload.Workload.phase_duration_secs`
        to handle the ``duration`` key used by elbencho workloads.
        """
        return self._workloads.estimate_duration()

    # ------------------------------------------------------------------
    # Lifecycle overrides (pdsh-free)
    # ------------------------------------------------------------------

    def exists(self) -> bool:
        if os.path.exists(self.archive_dir):
            logger.info("Skipping existing Elbencho results in %s.", self.archive_dir)
            return True
        return False

    def initialize(self) -> None:
        super().initialize()  # type: ignore[no-untyped-call]

        logger.info("Verifying elbencho binary is executable on all client nodes: %s", self.cmd_path)
        self._remote.run_command_with_error_checking(
            settings.getnodes("clients"),  # type: ignore[no-untyped-call]
            f"test -x {self.cmd_path}",
        )

        self.cleandir()

        if not os.path.exists(self.archive_dir):
            os.makedirs(self.archive_dir)

    def cleandir(self) -> None:
        clients = settings.getnodes("clients")  # type: ignore[no-untyped-call]
        self._remote.clean_remote_dir(clients, self.run_dir)
        self._remote.make_remote_dir(clients, self.run_dir)

    def dropcaches(self) -> None:
        nodes = settings.getnodes("clients", "osds")  # type: ignore[no-untyped-call]
        self._remote.run_command(nodes, "sync", continue_if_error=False)
        self._remote.run_command(
            nodes,
            "echo 3 | sudo tee /proc/sys/vm/drop_caches",
            continue_if_error=False,
        )

    def run(self) -> None:
        if self.osd_ra and self.osd_ra_changed:
            logger.info("Setting OSD Read Ahead to: %s", self.osd_ra)
            self.cluster.set_osd_param("read_ahead_kb", self.osd_ra)

        config_file = os.path.join(self.archive_dir, "benchmark_config.yaml")
        if not os.path.exists(self.archive_dir):
            os.makedirs(self.archive_dir)
        if not os.path.exists(config_file):
            config_dict = {"cluster": self.config}
            with open(config_file, "w", encoding="utf-8") as fd:
                yaml.dump(config_dict, fd, default_flow_style=False)

        if not self._workloads.exist():
            logger.warning("Elbencho: no workloads defined — nothing to run.")
            return

        self.dropcaches()
        # TODO: call super().run() once Benchmark.run() is executor-driven and
        # is no longer using pdsh.
        self._remote.make_remote_dir(settings.getnodes("clients"), self.run_dir)  # type: ignore[no-untyped-call]
        self.cluster.dump_config(self.run_dir)

        self._run_workloads()

        self._remote.sync_files_in_workloads_layout(
            settings.getnodes("clients"),  # type: ignore[no-untyped-call]
            self.run_dir,
            self.archive_dir,
        )

    def cleanup(self) -> None:
        pass

    # ------------------------------------------------------------------
    # Validation
    # ------------------------------------------------------------------

    @staticmethod
    def _validate_workloads_shape(workloads: Any) -> None:
        """Reject a malformed workloads section with a message naming the culprit."""
        if not isinstance(workloads, dict):
            raise ValueError(f"workloads must be a dict, got {type(workloads).__name__}")

        for name, params in workloads.items():
            if not isinstance(params, dict):
                raise ValueError(f"workload '{name}' must be a dict")

    def _validate_workloads(self) -> None:
        """Fail early with a precise error rather than mid-run inside the pipeline.

        Validates the options the Workloads pipeline resolved, so what is
        checked is exactly what the commands are built from: globals merged in,
        null keys dropped, every value stringified. A value that passes here
        therefore also passes require_int() later.
        """
        for name, options in self._workloads.merged_options():
            self._validate_workload_options(name, options)

    @staticmethod
    def _validate_workload_options(name: str, options: WorkloadType) -> None:
        """Check one workload's fully merged options."""
        for field in ("mode", "s3_bucket"):
            if field not in options:
                raise ValueError(f"workload '{name}' missing required key '{field}'")

        for field, values in options.items():
            if isinstance(values, list) and field not in ElbenchoCommand.OUTPUT_PATH_OPTIONS:
                raise ValueError(
                    f"workload '{name}': '{field}' cannot be a list, because its run cells would share a result file"
                )

        modes = options["mode"]
        if isinstance(modes, list):
            mode_flags = [flag for mode in modes for flag in ElbenchoCommand.mode_flags(mode)]
            repeated_flags = sorted({flag for flag in mode_flags if mode_flags.count(flag) > 1})
            if repeated_flags:
                raise ValueError(
                    f"workload '{name}': more than one of modes {modes} passes {', '.join(repeated_flags)}, "
                    "so post-processing would add their results together; put them in separate workloads"
                )

        if "iodepth" in options and "total_iodepth" in options:
            raise ValueError(f"workload '{name}': 'iodepth' and 'total_iodepth' are mutually exclusive — set only one")

        # total_iodepth and num_buckets drive the per-bucket split, so a
        # zero or negative value would divide by zero or yield no commands;
        # require them to be >= 1.
        positive_fields = ("total_iodepth", "num_buckets")
        for field in ("threads", "iodepth", "total_iodepth", "num_buckets"):
            values = options.get(field)
            if values is None:
                continue
            for value in (values if isinstance(values, list) else [values]):
                parsed = require_int(f"workload '{name}': {field}", value)
                if field in positive_fields and parsed < 1:
                    raise ValueError(f"workload '{name}': {field} value {value!r} must be >= 1")

    # ------------------------------------------------------------------
    # Run loop
    # ------------------------------------------------------------------

    def _run_workloads(self) -> None:
        clients = settings.getnodes("clients")  # type: ignore[no-untyped-call]

        self._workloads.set_benchmark_type("elbencho")
        self._workloads.set_executable(self.cmd_path)

        # An uneven total_iodepth split gives a cell's commands different
        # iodepth-* directories, so create every one of them up front (as the
        # fio path does) rather than only the first command's.
        for directory in self._workloads.get_output_directories():
            self._remote.make_remote_dir(clients, directory)

        for output_directory, commands in self._workloads.command_groups():
            live_commands = [cmd for cmd in commands if cmd]
            if not live_commands:
                continue

            logger.info("Elbencho: running %d command(s) → %s", len(live_commands), output_directory)
            for cmd in live_commands:
                logger.debug("Elbencho cmd: %s", cmd)

            # Per-bucket commands must run at once to produce the aggregate load
            # total_iodepth describes, so launch the whole cell concurrently.
            MonitoringFactory.start(output_directory)
            try:
                self._remote.run_commands(clients, live_commands, continue_if_error=False)
            finally:
                # run_commands raises if any bucket's process fails; the
                # collectors must still be stopped.
                MonitoringFactory.stop()

        logger.info("Elbencho: all workloads complete.")
