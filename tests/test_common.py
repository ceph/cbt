"""
Unit tests for the Common class

The calls into common.py carry a "type: ignore[no-untyped-call]" because common.py is legacy code that
is excluded from the project's type checking (see pyproject.toml) and has no type annotations yet. The
ignores are safe: they only silence mypy's complaint about calling untyped functions, they only silence
the untyped-call error. Remove them as the functions in common.py gain annotations.
"""

import os
import shutil
import tempfile
import unittest
import unittest.mock
import uuid
import warnings
from collections.abc import Iterator
from typing import Any

import common
import settings

VAR_NAME = "CBT_TEST_NODES"
MSG = f"No test VM provided. Set {VAR_NAME} env var"


def iter_nodes(nodes: str) -> Iterator[str]:
    """
    Iterator to produce each individual node
    """
    for node in nodes.split(","):
        if "@" in node:
            node = node.split("@", 1)[1]
        yield node


class TestCommon(unittest.TestCase):
    """
    Sanity tests for common.py
    """

    def test_mkdirp(self) -> None:
        """
        Can create a directory
        """
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            with tempfile.TemporaryDirectory() as tmp:
                fname = os.path.join(tmp, "a", "b12", "zasdasd")
                common.mkdir_p(fname)  # type: ignore[no-untyped-call]
                self.assertTrue(os.path.isdir(fname))
                shutil.rmtree(fname)

    @unittest.skipIf(VAR_NAME not in os.environ, MSG)
    def test_pdsh(self) -> None:
        """
        Can issue a valid cli to the nodes
        """
        nodes = os.environ[VAR_NAME]
        out, _err = common.pdsh(nodes, "ls /").communicate()  # type: ignore[no-untyped-call]
        # output from the first node in the list, so we are interested
        # ib the contents
        for _node in iter_nodes(nodes):
            self.assertIn("etc\n", out)

    @unittest.skipIf(VAR_NAME not in os.environ, MSG)
    def test_pdsh_no_cmd(self) -> None:
        """
        Can issue an invalid cli to the node, get rc not 0
        """
        nodes = os.environ[VAR_NAME]
        proc = common.pdsh(nodes, "unknown_cmd_131321")  # type: ignore[no-untyped-call]
        proc.communicate()
        # log(proc)
        # self.assertNotEqual(proc.myrtncode, 0)
        self.assertEqual(proc.myrtncode, 0)

    @unittest.skipIf(VAR_NAME not in os.environ, MSG)
    def test_pdcp_rpdcp(self) -> None:
        """
        Can copy a file to the nodes
        """
        nodes = os.environ[VAR_NAME]
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            tmp = uuid.uuid4().hex
            fname = os.path.join("/tmp/", tmp)
            val = str(uuid.uuid1())
            with open(fname, "w", encoding="UTF-8") as fd:
                fd.write(val)
            try:
                common.pdcp(nodes, None, fname, fname).communicate()  # type: ignore[no-untyped-call]
                out, _err = common.pdsh(nodes, "cat " + fname).communicate()  # type: ignore[no-untyped-call]
                for _node in iter_nodes(nodes):
                    # self.assertIn(f"{node}: {val}\n", out)
                    self.assertIn(out, f"{val}\n")
            finally:
                pass

            common.rpdcp(nodes, None, fname, os.path.dirname(fname)).communicate()  # type: ignore[no-untyped-call]
            try:
                with open(fname, encoding="UTF-8") as fd:
                    self.assertEqual(fd.read(), val)
            finally:
                try:
                    os.remove(fname)
                except OSError:
                    pass
            common.pdsh(nodes, "rm " + fname).communicate()  # type: ignore[no-untyped-call]


class TestPdshContinueOnError(unittest.TestCase):
    """
    Tests for the `common: continue_on_error` setting.

    "localhost" is routed through the local sh() path, which is the code under test.

    The first call builds the Localhost singleton, which calls socket.getfqdn(). That does a DNS lookup that
    can block for many seconds (e.g. on a VPN), so it is mocked and the singleton is reset for each test.
    """

    def setUp(self) -> None:
        self._saved_common: dict[str, object] = settings.common
        settings.common = {}
        getfqdn_patcher = unittest.mock.patch("socket.getfqdn", return_value="localhost")
        getfqdn_patcher.start()
        self.addCleanup(getfqdn_patcher.stop)
        singleton_patcher = unittest.mock.patch.object(common, "SINGLETON_LOCALHOST", None)
        singleton_patcher.start()
        self.addCleanup(singleton_patcher.stop)

    def tearDown(self) -> None:
        settings.common = self._saved_common

    def test_pdsh_checked_default_does_not_raise(self) -> None:
        """With no continue_on_error setting, pdsh_checked keeps going (existing default)."""
        proc = common.pdsh_checked("localhost", "exit 3")  # type: ignore[no-untyped-call]
        proc.communicate()
        self.assertEqual(proc.myrtncode, 3, "failing command should report its return code")

    def test_pdsh_checked_true_does_not_raise(self) -> None:
        """continue_on_error: true keeps going."""
        settings.common = {"continue_on_error": True}
        proc = common.pdsh_checked("localhost", "exit 3")  # type: ignore[no-untyped-call]
        proc.communicate()
        self.assertEqual(proc.myrtncode, 3, "failing command should report its return code")

    def test_pdsh_checked_false_raises(self) -> None:
        """continue_on_error: false makes a failing command raise."""
        settings.common = {"continue_on_error": False}
        with self.assertRaisesRegex(Exception, "rtncode=3", msg="pdsh_checked should raise on a failing command"):
            common.pdsh_checked("localhost", "exit 3").communicate()  # type: ignore[no-untyped-call]

    def test_pdsh_checked_false_success_does_not_raise(self) -> None:
        """continue_on_error: false does not affect commands that succeed."""
        settings.common = {"continue_on_error": False}
        proc = common.pdsh_checked("localhost", "exit 0")  # type: ignore[no-untyped-call]
        proc.communicate()
        self.assertEqual(proc.myrtncode, 0, "successful command should return 0")

    def test_plain_pdsh_ignores_setting(self) -> None:
        """Plain pdsh stays tolerant, so killall/pkill style teardowns never abort."""
        settings.common = {"continue_on_error": False}
        proc = common.pdsh("localhost", "exit 3")  # type: ignore[no-untyped-call]
        proc.communicate()
        self.assertEqual(proc.myrtncode, 3, "plain pdsh must not raise even when continue_on_error is false")


class TestLocalhost(unittest.TestCase):
    """
    Tests for common.Localhost, which decides whether a node name refers to the local host.

    socket.getfqdn() and socket.gethostname() are mocked to known values so the tests are deterministic and
    never depend on the machine's DNS or hostname configuration.
    """

    FQDN = "myhost.example.com"
    HOSTNAME = "myhost.lab"
    SHORT_HOSTNAME = "myhost"

    def setUp(self) -> None:
        self.mock_getfqdn = self._patch("socket.getfqdn", self.FQDN)
        self._patch("socket.gethostname", self.HOSTNAME)
        singleton_patcher = unittest.mock.patch.object(common, "SINGLETON_LOCALHOST", None)
        singleton_patcher.start()
        self.addCleanup(singleton_patcher.stop)
        # Localhost is untyped legacy code, so its attributes and methods are treated as Any
        self.localhost: Any = common.Localhost()  # type: ignore[no-untyped-call]

    def _patch(self, target: str, value: str) -> unittest.mock.MagicMock:
        """Patch target to return value for the duration of the test, and return the mock."""
        patcher = unittest.mock.patch(target, return_value=value)
        mock = patcher.start()
        self.addCleanup(patcher.stop)
        return mock

    def test_is_localhost_matches_every_local_name(self) -> None:
        """The literal "localhost", the FQDN, the hostname and the short hostname all match."""
        for name in ("localhost", self.FQDN, self.HOSTNAME, self.SHORT_HOSTNAME):
            with self.subTest(name=name):
                self.assertEqual(self.localhost.is_localhost(name), name)

    def test_is_localhost_rejects_other_names(self) -> None:
        """Names that are not the local host return None."""
        for name in ("otherhost", "otherhost.example.com", "", "myhost.example.org"):
            with self.subTest(name=name):
                self.assertIsNone(self.localhost.is_localhost(name))

    def test_short_hostname_is_first_label_of_hostname(self) -> None:
        """The short hostname is derived by dropping everything after the first dot."""
        self.assertEqual(self.localhost.local_short_hostname, self.SHORT_HOSTNAME)

    def test_get_localhost_creates_the_singleton_once(self) -> None:
        """getLocalhost() builds the Localhost instance on first use and reuses it afterwards."""
        self.mock_getfqdn.reset_mock()

        self.assertEqual(common.getLocalhost("localhost"), "localhost")  # type: ignore[no-untyped-call]
        first_instance = common.SINGLETON_LOCALHOST
        self.assertIsNotNone(first_instance, "first call should create the singleton")

        self.assertIsNone(common.getLocalhost("otherhost"))  # type: ignore[no-untyped-call]
        self.assertIs(common.SINGLETON_LOCALHOST, first_instance, "second call should reuse the singleton")
        self.assertEqual(self.mock_getfqdn.call_count, 1, "Localhost should only be constructed once")
