"""Unit tests for tap_sap_sales_service_cloud.discover."""

import importlib
import unittest
from unittest import mock

# The package attribute ``discover`` is the function, so fetch the module.
DISCOVER_MODULE = importlib.import_module("tap_sap_sales_service_cloud.discover")

STREAM_DEFS = {
    "account_collection": {"key_properties": ["object_id"]},
    "restricted_collection": {"key_properties": ["object_id"]},
}
SCHEMAS = {name: {"type": "object", "properties": {}} for name in STREAM_DEFS}
FIELD_METADATA = {name: [] for name in STREAM_DEFS}


class TestDiscoverWithoutProbe(unittest.TestCase):
    """Discovery must only read $metadata and keep every entity set."""

    @mock.patch("requests.get")
    @mock.patch("requests.Session.request")
    @mock.patch.object(DISCOVER_MODULE, "discover_dynamic_streams")
    def test_no_per_stream_requests_and_all_streams_kept(
        self, mock_dynamic, mock_session_request, mock_requests_get
    ):
        mock_dynamic.return_value = (SCHEMAS, FIELD_METADATA, STREAM_DEFS)
        client = mock.MagicMock()

        catalog = DISCOVER_MODULE.discover(client)

        mock_dynamic.assert_called_once_with(client)
        mock_requests_get.assert_not_called()
        mock_session_request.assert_not_called()
        client.get.assert_not_called()
        self.assertEqual(
            [entry.tap_stream_id for entry in catalog.streams],
            list(STREAM_DEFS),
        )

    def test_stream_probe_module_removed(self):
        with self.assertRaises(ImportError):
            importlib.import_module("tap_sap_sales_service_cloud.stream_probe")
