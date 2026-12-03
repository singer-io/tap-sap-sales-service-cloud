"""Unit tests for probe skipping (probe_control, discover, do_discover)."""

import importlib
import json
import os
import tempfile
import unittest
from unittest import mock

from tap_sap_sales_service_cloud import do_discover
from tap_sap_sales_service_cloud.discover import discover
from tap_sap_sales_service_cloud.probe_control import (SKIP_PROBE_KEY,
                                                       mark_probe_completed,
                                                       should_skip_probe)

# The package attribute ``discover`` is the function, so fetch the module.
DISCOVER_MODULE = importlib.import_module("tap_sap_sales_service_cloud.discover")

STREAM_DEFS = {
    "a": {"key_properties": ["id"]},
    "b": {"key_properties": ["id"]},
}
SCHEMAS = {"a": {"type": "object"}, "b": {"type": "object"}}


class TestShouldSkipProbe(unittest.TestCase):
    """Tests for should_skip_probe."""

    def test_missing_flag_runs_probe(self):
        self.assertFalse(should_skip_probe({}))

    def test_false_runs_probe(self):
        self.assertFalse(should_skip_probe({SKIP_PROBE_KEY: False}))
        self.assertFalse(should_skip_probe({SKIP_PROBE_KEY: "False"}))

    def test_true_skips_probe(self):
        self.assertTrue(should_skip_probe({SKIP_PROBE_KEY: True}))
        self.assertTrue(should_skip_probe({SKIP_PROBE_KEY: "true"}))


class TestMarkProbeCompleted(unittest.TestCase):
    """Tests for mark_probe_completed."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = os.path.join(self.tmp.name, "config.json")

    def test_writes_flag_and_preserves_other_keys(self):
        with open(self.path, "w", encoding="utf-8") as file:
            json.dump({"username": "u", "access_token": "rotated"}, file)
        config = {"username": "u"}

        mark_probe_completed(config, self.path)

        with open(self.path, encoding="utf-8") as file:
            self.assertEqual(
                json.load(file),
                {"username": "u", "access_token": "rotated",
                 SKIP_PROBE_KEY: True},
            )
        self.assertTrue(config[SKIP_PROBE_KEY])

    def test_failed_write_keeps_original_config(self):
        original = {"username": "u", "password": "secret"}
        with open(self.path, "w", encoding="utf-8") as file:
            json.dump(original, file)

        with mock.patch(
            "tap_sap_sales_service_cloud.probe_control.json.dump",
            side_effect=OSError("disk full"),
        ):
            mark_probe_completed({}, self.path)

        with open(self.path, encoding="utf-8") as file:
            self.assertEqual(json.load(file), original)
        self.assertEqual(os.listdir(self.tmp.name), ["config.json"])

    def test_preserves_file_permissions(self):
        with open(self.path, "w", encoding="utf-8") as file:
            json.dump({}, file)
        os.chmod(self.path, 0o600)

        mark_probe_completed({}, self.path)

        self.assertEqual(os.stat(self.path).st_mode & 0o777, 0o600)

    def test_unwritable_config_does_not_raise(self):
        config = {}
        mark_probe_completed(config, os.path.join(self.tmp.name, "missing.json"))
        self.assertTrue(config[SKIP_PROBE_KEY])


@mock.patch.object(
    DISCOVER_MODULE,
    "discover_dynamic_streams",
    return_value=(SCHEMAS, {"a": [], "b": []}, STREAM_DEFS),
)
class TestDiscoverProbe(unittest.TestCase):
    """Tests for the skip_probe switch in discover()."""

    @mock.patch.object(
        DISCOVER_MODULE, "probe_all_streams", return_value={"b"}
    )
    def test_probe_runs_by_default(self, mock_probe, _mock_meta):
        catalog = discover(mock.MagicMock())
        mock_probe.assert_called_once()
        self.assertEqual([e.stream for e in catalog.streams], ["a"])

    @mock.patch.object(DISCOVER_MODULE, "probe_all_streams")
    def test_probe_skipped(self, mock_probe, _mock_meta):
        catalog = discover(mock.MagicMock(), skip_probe=True)
        mock_probe.assert_not_called()
        self.assertEqual([e.stream for e in catalog.streams], ["a", "b"])


@mock.patch("tap_sap_sales_service_cloud.json.dump")
@mock.patch("tap_sap_sales_service_cloud.mark_probe_completed")
@mock.patch("tap_sap_sales_service_cloud.discover")
class TestDoDiscover(unittest.TestCase):
    """Tests for do_discover flag handling."""

    def test_first_discovery_probes_and_marks_complete(
        self, mock_discover, mock_mark, _dump
    ):
        client = mock.MagicMock(config={})
        do_discover(client, "/cfg.json")
        mock_discover.assert_called_once_with(client, skip_probe=False)
        mock_mark.assert_called_once_with(client.config, "/cfg.json")

    def test_later_discovery_skips_probe_and_does_not_rewrite(
        self, mock_discover, mock_mark, _dump
    ):
        client = mock.MagicMock(config={SKIP_PROBE_KEY: True})
        do_discover(client, "/cfg.json")
        mock_discover.assert_called_once_with(client, skip_probe=True)
        mock_mark.assert_not_called()

    def test_discovery_failure_does_not_mark_complete(
        self, mock_discover, mock_mark, _dump
    ):
        mock_discover.side_effect = RuntimeError("boom")
        with self.assertRaises(RuntimeError):
            do_discover(mock.MagicMock(config={}), "/cfg.json")
        mock_mark.assert_not_called()
