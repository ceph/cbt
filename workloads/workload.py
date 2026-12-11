"""
The workload class that encapsulates a single workload that can be
run by any benchmark
"""

from collections.abc import Generator
from logging import Logger, getLogger
from typing import Optional

from command.command import Command, require_int
from command.elbencho_command import ElbenchoCommand
from command.rbd_fio_command import RbdFioCommand
from common import all_configs  # pyright: ignore[reportUnknownVariableType]
from workloads.workload_types import WorkloadType

log: Logger = getLogger("cbt")

# The Command subclass to build for each benchmark type. Anything that differs
# between benchmarks (fan-out, output path layout) is asked of the class rather
# than branched on here, so this stays the only place that names a benchmark.
_COMMAND_CLASSES: dict[str, type[Command]] = {
    "rbdfio": RbdFioCommand,
    "elbencho": ElbenchoCommand,
}


class Workload:
    """
    A single workload that is expected to be run against a client system.
    This workload can contain one or more Command objects, representing a
    single invocation of an I/O exerciser. Typically there will be a Command
    object for each volume_per_client, as specified in the configuration
    yaml
    """

    def __init__(self, name: str, options: WorkloadType, base_run_directory: str) -> None:
        self._name: str = name
        self._base_run_directory: str = base_run_directory
        self._commands: dict[int, list[Command]] = {}
        self._parent_benchmark_type: Optional[str] = None
        self._all_options: WorkloadType = options.copy()
        self._executable_path: str
        self._script: str = f"{options.get('pre_workload_script', '')}"

    def get_commands_list(self) -> Generator[tuple[str, list[str]], None, None]:
        """
        Return all I/O exerciser commands that need to be run to fully execute
        this workload
        """
        if not self._commands:
            self._create_commands_from_options()

        if not self._commands:
            log.warning("There are no commands for workload %s", self._name)
            return

        for command_list in self._commands.values():
            commands_list: list[str] = []
            output_directory: str = command_list[0].output_directory
            for command in command_list:
                command.set_executable(self._executable_path)
                commands_list.append(command.get())

            yield (output_directory, commands_list)
        return

    def get_output_directories(self) -> Generator[str, None, None]:
        """
        For each individual run of the I/O exerciser get the output directory
        for the results.

        Eventually the idea is to change this to 'create_output_directories()'
        and have the workload be able to create what is needed, but that will
        require more re-factoring in the CBT code that is outwith the scope of
        this change
        """
        if not self._commands:
            self._create_commands_from_options()

        unique_output_directories: set[str] = set()

        for command_list in self._commands.values():
            for command in command_list:
                unique_output_directories.add(command.output_directory)

        yield from unique_output_directories

    def phase_duration_secs(self) -> Optional[int]:
        """Return the estimated duration in seconds for a single parameter-set run.

        Uses the workload's own resolved options (workload-level values take
        precedence over global benchmark values via :meth:`add_global_options`),
        so this matches the ``--runtime`` and ``--ramp_time`` values that will
        actually be passed to the I/O exerciser.

        Benchmarks that express run length as ``duration`` (e.g. elbencho) are
        supported.  Setting both ``time`` and ``duration`` in the same workload
        is a configuration error and raises :exc:`ValueError`.

        Returns ``None`` when neither ``time`` nor ``duration`` is configured.
        """
        has_time = self._all_options.get("time") is not None
        has_duration = self._all_options.get("duration") is not None
        if has_time and has_duration:
            raise ValueError(f"Workload '{self._name}': 'time' and 'duration' are mutually exclusive — set only one.")
        if has_time:
            run_secs = int(str(self._all_options["time"]))
            ramp_secs = int(str(self._all_options.get("ramp", 0))) or 0
            return run_secs + ramp_secs
        if has_duration:
            return int(str(self._all_options["duration"]))
        return None

    def param_set_count(self) -> int:
        """Return the number of parameter-set iterations this workload will run.

        This is the product of the lengths of all list-valued options — the
        same expansion that ``all_configs`` performs — without constructing
        full config objects.  Used by :meth:`Workloads.estimate_duration`.
        """
        count = 1
        for value in self._all_options.values():
            if isinstance(value, list):
                count *= len(value)
        return max(count, 1)

    def get_name(self) -> str:
        """
        Return the name of this workload
        """
        return self._name

    def get_all_options(self) -> WorkloadType:
        """
        Return a copy of the workload's options with any global options merged
        in, which is the dictionary every command for this workload is built
        from.

        Lets a benchmark validate exactly what the pipeline will run rather
        than re-deriving the merge from the configuration yaml.
        """
        return self._all_options.copy()

    def has_script(self) -> bool:
        """
        The test plan .yaml can specify a pre_workload_script that is to be run
        before every workload (see https://github.com/ceph/cbt/pull/329).

        We need to know if the user has specified a script to run before this
        particular workload.
        return True of there is a script, otherwise False
        """
        return self._script != ""

    def get_script_command(self) -> Optional[str]:
        """
        If the test plan yaml specifies a script to be run before this workload
        then return the command line invocation, otherwise return None
        """
        return self._script or None

    def set_executable(self, executable_path: str) -> None:
        """
        Set the executable to be used for the workload
        """
        self._executable_path = executable_path

    def set_benchmark_type(self, parent_benchmark_type: str) -> None:
        """
        Set the type of the parent benchmark for this workload. This
        determines which Command sub class we need to instantiate for this
        particular workload
        """
        self._parent_benchmark_type = parent_benchmark_type

    def add_global_options(self, global_options: WorkloadType) -> None:
        """
        Set any options for the workload that are not included in the
        'workloads' section of the configuration yaml

        if a value exists already in the configuration then ignore it
        """
        for key, value in global_options.items():
            if key not in self._all_options:
                self._all_options[key] = value

    def _command_class(self) -> type[Command]:
        """
        The Command subclass that builds the command lines for this workload
        """
        command_class: Optional[type[Command]] = _COMMAND_CLASSES.get(self._parent_benchmark_type or "")
        if command_class is None:
            log.error("Benchmark Class %s is not supported by workloads yet", self._parent_benchmark_type)
            raise NotImplementedError

        return command_class

    def _create_command_class(self, options: dict[str, str]) -> Command:
        """
        Create the concrete command classes for each command for this workload
        """
        command_class: type[Command] = self._command_class()

        return command_class(options, command_class.workload_output_directory(self._base_run_directory, self._name))

    def _create_commands_from_options(self) -> None:
        unique_options: dict[str, str]
        command_class: type[Command] = self._command_class()

        for set_number, unique_options in enumerate(all_configs(self._all_options)):  # type: ignore[no-untyped-call]
            iodepth_key: str = self._get_iodepth_key(list(unique_options.keys()))
            unique_options["iodepth_key"] = iodepth_key
            iodepth: int = require_int(iodepth_key, unique_options.get(iodepth_key, 16))
            iodepth_per_target: dict[int, int] = self._calculate_iodepth_per_target(
                command_class.target_count(unique_options), iodepth, iodepth_key
            )
            unique_options["name"] = self._name

            # The fan-out actually used, which is not always the requested one:
            # a total_iodepth too small to give every target a depth of 1 runs
            # fewer targets. Commands that behave differently when they are one
            # of several must read this rather than re-deriving it from the
            # requested count, or the two answers can disagree.
            unique_options["target_count"] = f"{len(iodepth_per_target)}"

            command_list: list[Command] = []
            for target_number, iodepth in iodepth_per_target.items():
                unique_options["iodepth"] = f"{iodepth}"

                unique_options["target_number"] = f"{target_number}"
                command_list.append(self._create_command_class(unique_options))

            self._commands[set_number] = command_list

            # The above will overwrite the iodepth to be used for the command,
            # while still retaining a total_iodepth value if one is passed. We can then
            # use the total_iodepth value to add into the output_dir so we can read it
            # in post-processing.

    def _get_iodepth_key(self, configuration_keys: list[str]) -> str:
        """
        Get the range of iodepth values to use for this test. This will either
        be the list of total_iodepth values if the total_iodepth key exists,
        or the iodepth value if it does not
        """
        iodepth_key: str = "iodepth"
        if "total_iodepth" in configuration_keys:
            iodepth_key = "total_iodepth"

        return iodepth_key

    def _calculate_iodepth_per_target(self, number_of_targets: int, iodepth: int, iodepth_key: str) -> dict[int, int]:
        """
        Calculate the desired iodepth per target for a single benchmark run.
        If total_iodepth is to be used calculate what the iodepth per target
        should be and return that, otherwise return the iodepth value for each
        target
        """
        if iodepth_key == "total_iodepth":
            return self._calculate_iodepth_per_target_from_total_iodepth(number_of_targets, iodepth)

        return self._set_iodepth_for_every_target(number_of_targets, iodepth)

    def _calculate_iodepth_per_target_from_total_iodepth(
        self, number_of_targets: int, total_desired_iodepth: int
    ) -> dict[int, int]:
        """
        Given the total desired iodepth and the number of targets from the
        configuration yaml file, calculate the iodepth for each target

        If the iodepth specified in total_iodepth is too small to allow
        an iodepth of 1 per target, then reduce the number of targets
        used to allow an iodepth of 1 per volume.
        """
        queue_depths: dict[int, int] = {}

        if number_of_targets > total_desired_iodepth:
            log.warning(
                "The total iodepth requested: %s is less than 1 per target (%s)",
                total_desired_iodepth,
                number_of_targets,
            )
            log.warning(
                "Number of volumes per client will be reduced from %s to %s", number_of_targets, total_desired_iodepth
            )
            number_of_targets = total_desired_iodepth

        iodepth_per_target: int = total_desired_iodepth // number_of_targets
        remainder: int = total_desired_iodepth % number_of_targets

        for target_id in range(number_of_targets):
            iodepth: int = iodepth_per_target

            if remainder > 0:
                iodepth += 1
                remainder -= 1
            queue_depths[target_id] = iodepth

        return queue_depths

    def _set_iodepth_for_every_target(self, number_of_targets: int, iodepth: int) -> dict[int, int]:
        """
        Given an iodepth value and the number of targets return a dictionary
        that contains the desired iodepth value for each target
        """
        queue_depths: dict[int, int] = {}
        for target_id in range(number_of_targets):
            queue_depths[target_id] = iodepth

        return queue_depths

    def __str__(self) -> str:
        return f"Name: {self._name}."
