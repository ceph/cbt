"""Unit tests for ElbenchoCommand (command/elbencho_command.py).

These tests pin the exact elbencho command line produced for a run cell, the
exact S3 auth-flag translation, and blocksize parsing — including the negative
cases (optional flags omitted when unset) and error/edge conditions.
"""

import unittest
from typing import Optional, Union

from command.elbencho_command import ElbenchoCommand

_AUTH: dict[str, str] = {"config": "access_key=AK;secret_key=SK;url=http://rgw:7480"}


def _to_str(value: Union[str, int, bool]) -> str:
    """Stringify one option the way Workloads._normalise_options() does."""
    return str(value).lower() if isinstance(value, bool) else str(value)


def _cmd(
    workload: dict[str, Union[str, int, bool]],
    bs: str = "4k",
    threads: int = 1,
    iodepth: int = 1,
    run_dir: str = "/tmp/run",
    auth: Optional[dict[str, str]] = None,
    cmd_path: str = "/usr/local/bin/elbencho",
    set_executable: bool = True,
) -> str:
    if auth is None:
        auth = _AUTH
    # Auth reaches the command as flat string options (as it does through the
    # Workloads pipeline), not a separate constructor argument.
    #
    # Everything is stringified here because that is what the command sees in
    # production: Workloads._normalise_options() converts every value, so a
    # test that hands it a real bool or int exercises a path the running code
    # never takes.
    options = {
        **{key: _to_str(value) for key, value in workload.items()},
        "blocksize": bs,
        "threads": str(threads),
        "iodepth": str(iodepth),
        "s3_auth_config": auth.get("config", ""),
        "s3_session_token": auth.get("s3_session_token", ""),
    }
    command = ElbenchoCommand(options, run_dir)
    if set_executable:
        command.set_executable(cmd_path)
    return command.get()


class TestParseBlocksizeToBytes(unittest.TestCase):

    def test_valid_conversions(self) -> None:
        cases = {
            "4k": 4096,
            "128k": 131072,
            "1m": 1048576,
            "1g": 1073741824,
            "512": 512,  # no suffix -> raw bytes
            "4K": 4096,  # case-insensitive
            "2M": 2097152,
            "1.5k": 1536,  # fractional multiplier
            " 4k ": 4096,  # surrounding whitespace tolerated
        }
        for text, expected in cases.items():
            with self.subTest(blocksize=text):
                self.assertEqual(expected, ElbenchoCommand.parse_blocksize_to_bytes(text))

    def test_invalid_forms_raise(self) -> None:
        for text in ["", "abc", "4kb", "1.2.3k", "k", "-4k", "4 k", "4tb"]:
            with self.subTest(blocksize=text), self.assertRaises(ValueError):
                ElbenchoCommand.parse_blocksize_to_bytes(text)


class TestBuildAuthFlags(unittest.TestCase):

    def test_full_config_exact_order(self) -> None:
        # retry=9 is an unknown key and must be dropped; the emitted flags must
        # be endpoints -> key -> secret in that order.
        flags = ElbenchoCommand.build_auth_flags({"config": "access_key=AK;secret_key=SK;url=http://rgw:7480;retry=9"})
        self.assertEqual(
            ["--s3endpoints", "http://rgw:7480", "--s3key", "AK", "--s3secret", "SK"],
            flags,
        )

    def test_config_without_url_omits_endpoints(self) -> None:
        self.assertEqual(
            ["--s3key", "AK", "--s3secret", "SK"],
            ElbenchoCommand.build_auth_flags({"config": "access_key=AK;secret_key=SK"}),
        )

    def test_config_url_only(self) -> None:
        self.assertEqual(
            ["--s3endpoints", "http://rgw:7480"],
            ElbenchoCommand.build_auth_flags({"config": "url=http://rgw:7480"}),
        )

    def test_malformed_entries_are_skipped(self) -> None:
        # "garbage" has no '=' and must be ignored rather than crash.
        self.assertEqual(
            ["--s3key", "AK", "--s3secret", "SK"],
            ElbenchoCommand.build_auth_flags({"config": "access_key=AK;garbage;secret_key=SK"}),
        )

    def test_session_token_appended_after_config(self) -> None:
        self.assertEqual(
            ["--s3endpoints", "http://rgw:7480", "--s3key", "AK", "--s3secret", "SK", "--s3authtoken", "tok"],
            ElbenchoCommand.build_auth_flags(
                {"config": "access_key=AK;secret_key=SK;url=http://rgw:7480", "s3_session_token": "tok"}
            ),
        )

    def test_token_only(self) -> None:
        self.assertEqual(["--s3authtoken", "tok"], ElbenchoCommand.build_auth_flags({"s3_session_token": "tok"}))

    def test_empty_auth_and_empty_config_emit_nothing(self) -> None:
        self.assertEqual([], ElbenchoCommand.build_auth_flags({}))
        self.assertEqual([], ElbenchoCommand.build_auth_flags({"config": ""}))


class TestGenerateFullCommand(unittest.TestCase):

    def test_minimal_write_command_exact(self) -> None:
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write"})
        self.assertEqual(
            "/usr/local/bin/elbencho --write --threads 1 --block 4k --iodepth 1 "
            "--s3endpoints http://rgw:7480 --s3key AK --s3secret SK "
            "--s3region default "
            "--resfile /tmp/run/elbencho/write_4096/threads-001/iodepth-001/result.csv "
            "s3://bkt/$(hostname -f)",
            cmd,
        )

    def test_all_options_command_exact(self) -> None:
        # Every optional field set, plus a session token, at a custom exe/run dir.
        # Pins flag ordering end-to-end.
        workload: dict[str, Union[str, int, bool]] = {
            "s3_bucket": "bkt",
            "mode": "write",
            "size": "4g",
            "num_objects": 100,
            "num_dirs": 4,
            "duration": 30,
            "deldirs": True,
            "s3nompcheck": True,
            "hosts": "c1,c2",
            "s3_region": "us-east-1",
            "mkdirs": True,
        }
        cmd = _cmd(
            workload,
            bs="128k",
            threads=8,
            iodepth=16,
            run_dir="/tmp/myrun",
            cmd_path="/opt/elbencho",
            auth={"config": "access_key=AK;secret_key=SK;url=http://rgw:7480", "s3_session_token": "tok"},
        )
        self.assertEqual(
            "/opt/elbencho --write --threads 8 --block 128k --iodepth 16 "
            "--size 4g --files 100 --dirs 4 --timelimit 30 --deldirs --s3nompcheck "
            "--hosts c1,c2 --s3endpoints http://rgw:7480 --s3key AK --s3secret SK "
            "--s3authtoken tok --s3region us-east-1 "
            "--resfile /tmp/myrun/elbencho/write_131072/threads-008/iodepth-016/result.csv "
            "--mkdirs s3://bkt/$(hostname -f)",
            cmd,
        )

    def test_optional_flags_absent_when_unset(self) -> None:
        # A minimal workload must not leak flags for options the user didn't set
        # (e.g. "--files None" or an always-on "--mkdirs").
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write"})
        for flag in [
            "--size",
            "--files",
            "--dirs",
            "--timelimit",
            "--deldirs",
            "--s3nompcheck",
            "--hosts",
            "--mkdirs",
            "--s3authtoken",
        ]:
            with self.subTest(flag=flag):
                self.assertNotIn(flag, cmd)

    def test_false_boolean_flags_are_not_emitted(self) -> None:
        # Booleans reach the command as the strings "true"/"false", and
        # "false" is a truthy string: these flags must be compared, not tested
        # for truthiness, or `deldirs: false` would delete the user's data.
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write", "deldirs": False, "s3nompcheck": False, "mkdirs": False})
        for flag in ["--deldirs", "--s3nompcheck", "--mkdirs"]:
            with self.subTest(flag=flag):
                self.assertNotIn(flag, cmd)

    def test_true_boolean_flags_are_emitted(self) -> None:
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write", "deldirs": True, "s3nompcheck": True, "mkdirs": True})
        for flag in ["--deldirs", "--s3nompcheck", "--mkdirs"]:
            with self.subTest(flag=flag):
                self.assertIn(flag, cmd)

    def test_num_objects_zero_still_emits_files_flag(self) -> None:
        # 0 is a meaningful value: the builder keys off "is not None", so
        # num_objects=0 must produce "--files 0", not be dropped as falsy.
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write", "num_objects": 0})
        self.assertIn("--files 0", cmd)

    def test_block_uses_raw_blocksize_not_bytes(self) -> None:
        # The command must pass elbencho the human blocksize (128k), never the
        # byte count used elsewhere for directory naming.
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write"}, bs="128k")
        self.assertIn("--block 128k", cmd)
        self.assertNotIn("--block 131072", cmd)

    def test_write_mode_is_exclusive(self) -> None:
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write"})
        self.assertIn("--write", cmd)
        self.assertNotIn("--read", cmd)

    def test_read_mode_is_exclusive(self) -> None:
        cmd = _cmd({"s3_bucket": "bkt", "mode": "read"})
        self.assertIn("--read", cmd)
        self.assertNotIn("--write", cmd)

    def test_readwrite_emits_both_flags_in_order(self) -> None:
        cmd = _cmd({"s3_bucket": "bkt", "mode": "readwrite"})
        self.assertIn("--write --read", cmd)

    def test_unknown_mode_raises_naming_the_mode(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            _cmd({"s3_bucket": "bkt", "mode": "bogus"})
        self.assertIn("bogus", str(ctx.exception))

    def test_unsupported_modes_return_empty_string(self) -> None:
        # stat/list are recognised by elbencho but not yet formatter-supported,
        # so the builder yields "" and the run loop skips them.
        for mode in ["stat", "list"]:
            with self.subTest(mode=mode):
                self.assertEqual("", _cmd({"s3_bucket": "bkt", "mode": mode}))

    def test_no_executable_returns_empty_string(self) -> None:
        # Without set_executable() there is nothing to run; get() must refuse
        # rather than emit a command starting with "None".
        self.assertEqual("", _cmd({"s3_bucket": "bkt", "mode": "write"}, set_executable=False))


class TestTargetCount(unittest.TestCase):
    """How many parallel processes the Workload should build for one run cell.

    This is the only place the num_buckets rule lives; the command line itself
    keys off the resulting target_count, never off num_buckets.
    """

    def test_num_buckets_divides_a_total_iodepth(self) -> None:
        self.assertEqual(4, ElbenchoCommand.target_count({"total_iodepth": "16", "num_buckets": "4"}))

    def test_num_buckets_alone_runs_a_single_process(self) -> None:
        # num_buckets exists to divide an aggregate depth; with a plain iodepth
        # there is nothing to divide.
        self.assertEqual(1, ElbenchoCommand.target_count({"iodepth": "4", "num_buckets": "4"}))

    def test_total_iodepth_alone_runs_a_single_process(self) -> None:
        self.assertEqual(1, ElbenchoCommand.target_count({"total_iodepth": "16"}))

    def test_non_integer_num_buckets_raises_naming_key(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            ElbenchoCommand.target_count({"total_iodepth": "8", "num_buckets": "many"})
        self.assertIn("num_buckets", str(ctx.exception))


class TestTotalIodepthAndMultiBucket(unittest.TestCase):
    """total_iodepth directory segment and per-bucket naming in the command line.

    target_count is what the Workload actually fanned the cell out to, which is
    not always num_buckets — a total_iodepth too small to split runs fewer
    processes. The command must key off the former.
    """

    def test_total_iodepth_inserts_directory_segment(self) -> None:
        # The total_iodepth segment sits between threads- and iodepth- so the
        # post-processor can recover the aggregate depth from the path.
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write", "total_iodepth": 16}, threads=8, iodepth=4)
        self.assertIn(
            "--resfile /tmp/run/elbencho/write_4096/threads-008/total_iodepth-16/iodepth-004/result.csv",
            cmd,
        )

    def test_no_total_iodepth_segment_when_unset(self) -> None:
        cmd = _cmd({"s3_bucket": "bkt", "mode": "write"}, iodepth=4)
        self.assertNotIn("total_iodepth-", cmd)

    def test_multi_bucket_suffixes_target_index(self) -> None:
        # One of several concurrent processes: each targets its own bucket.
        cmd = _cmd(
            {"s3_bucket": "cbt", "mode": "write", "total_iodepth": 16, "target_count": 4, "target_number": 2},
            iodepth=4,
        )
        self.assertTrue(cmd.endswith("s3://cbt-2/$(hostname -f)"), f"expected bucket suffix -2 in: {cmd}")

    def test_single_bucket_uses_base_name_even_with_total_iodepth(self) -> None:
        cmd = _cmd(
            {"s3_bucket": "cbt", "mode": "write", "total_iodepth": 16, "target_count": 1, "target_number": 0},
            iodepth=16,
        )
        self.assertTrue(cmd.endswith("s3://cbt/$(hostname -f)"), f"expected unsuffixed bucket in: {cmd}")

    def test_reduced_fan_out_uses_base_name_despite_num_buckets(self) -> None:
        # total_iodepth=1 cannot be split over 4 buckets, so the Workload runs
        # one process and reports target_count=1. The command must follow that,
        # not the num_buckets the user asked for: a lone process writing to
        # cbt-0 would leave the results somewhere the single-bucket path does
        # not look.
        cmd = _cmd(
            {
                "s3_bucket": "cbt",
                "mode": "write",
                "total_iodepth": 1,
                "num_buckets": 4,
                "target_count": 1,
                "target_number": 0,
            },
            iodepth=1,
        )
        self.assertTrue(cmd.endswith("s3://cbt/$(hostname -f)"), f"expected unsuffixed bucket in: {cmd}")
        self.assertIn("/result.csv", cmd)
        self.assertNotIn("result-0.csv", cmd)

    def test_num_buckets_without_total_iodepth_is_ignored(self) -> None:
        # num_buckets is only meaningful alongside total_iodepth; on its own it
        # must not rename the bucket (contract in docs/workloads/elbencho-s3.md).
        cmd = _cmd(
            {"s3_bucket": "cbt", "mode": "write", "num_buckets": 4, "target_number": 3},
            iodepth=4,
        )
        self.assertTrue(cmd.endswith("s3://cbt/$(hostname -f)"), f"expected unsuffixed bucket in: {cmd}")
        self.assertNotIn("total_iodepth-", cmd)

    def test_mkdirs_precedes_suffixed_bucket(self) -> None:
        cmd = _cmd(
            {
                "s3_bucket": "cbt",
                "mode": "write",
                "total_iodepth": 8,
                "target_count": 2,
                "target_number": 1,
                "mkdirs": True,
            },
            iodepth=4,
        )
        self.assertIn("--mkdirs s3://cbt-1/$(hostname -f)", cmd)

    def test_multi_bucket_resfiles_are_target_specific(self) -> None:
        # Concurrent per-bucket processes in one run cell must write distinct
        # result files; a shared result.csv would clobber all but one bucket.
        cmd0 = _cmd(
            {"s3_bucket": "cbt", "mode": "write", "total_iodepth": 16, "target_count": 4, "target_number": 0},
            iodepth=4,
        )
        cmd1 = _cmd(
            {"s3_bucket": "cbt", "mode": "write", "total_iodepth": 16, "target_count": 4, "target_number": 1},
            iodepth=4,
        )
        self.assertIn("/total_iodepth-16/iodepth-004/result-0.csv", cmd0)
        self.assertIn("/total_iodepth-16/iodepth-004/result-1.csv", cmd1)

    def test_single_bucket_resfile_is_plain_result_csv(self) -> None:
        # Single-bucket runs keep the established result.csv name (no suffix).
        cmd = _cmd(
            {"s3_bucket": "cbt", "mode": "write", "total_iodepth": 16, "target_count": 1, "target_number": 0},
            iodepth=16,
        )
        self.assertIn("/iodepth-016/result.csv", cmd)
        self.assertNotIn("result-0.csv", cmd)


if __name__ == "__main__":
    unittest.main()
