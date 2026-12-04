"""Unit tests for tap_sap_sales_service_cloud.streams.abstracts."""

import copy
import re
import unittest
from unittest.mock import MagicMock, patch

from parameterized import parameterized
from requests.exceptions import Timeout
from singer import get_bookmark
from singer import metadata as md

from tap_sap_sales_service_cloud.exceptions import (
    SAPSalesServiceCloudBadRequestError,
    SAPSalesServiceCloudError,
    SAPSalesServiceCloudInternalServerError,
)
from tap_sap_sales_service_cloud.metadata_discovery import MDATA_NS
from tap_sap_sales_service_cloud.streams.abstracts import (
    DEFAULT_PAGE_SIZE, ODATA_DATE_RE, _and_filter,
)

# ---------------------------------------------------------------------------
# Module-level helpers
# ---------------------------------------------------------------------------


def _make_catalog(
    stream_id="test_stream",
    replication_method="INCREMENTAL",
    replication_keys=None,
    selected=True,
    edm_type="Edm.DateTimeOffset",
):
    """Build a minimal Singer CatalogEntry mock."""
    replication_keys = replication_keys or ["ChangedOn"]
    catalog = MagicMock()
    catalog.tap_stream_id = stream_id
    catalog.schema = MagicMock()
    catalog.schema.to_dict.return_value = {
        "type": "object",
        "properties": {
            "ObjectID": {"type": ["string", "null"]},
            "ChangedOn": {
                "format": "date-time",
                "type": ["string", "null"],
            },
            "Name": {"type": ["string", "null"]},
        },
    }
    mdata = md.new()
    mdata = md.write(mdata, (), "selected", selected)
    mdata = md.write(mdata, (), "forced-replication-method", replication_method)
    mdata = md.write(
        mdata, (), "valid-replication-keys", replication_keys
    )
    mdata = md.write(
        mdata, (), f"{MDATA_NS}.replication-key-edm-type", edm_type
    )
    catalog.metadata = md.to_list(mdata)
    return catalog


def _make_client(start_date="2024-01-01T00:00:00Z", page_size=1000):
    client = MagicMock()
    client.config = {
        "start_date": start_date,
        "page_size": page_size,
        "lookback_window": 0,
    }
    return client


def _make_stream(
    stream_id="test_stream",
    replication_method="INCREMENTAL",
    replication_keys=None,
    selected=True,
    edm_type="Edm.DateTimeOffset",
    start_date="2024-01-01T00:00:00Z",
):
    """Instantiate a DynamicStream with a minimal catalog."""
    from tap_sap_sales_service_cloud.streams.dynamic import DynamicStream

    catalog = _make_catalog(
        stream_id=stream_id,
        replication_method=replication_method,
        replication_keys=replication_keys,
        selected=selected,
        edm_type=edm_type,
    )
    client = _make_client(start_date=start_date)
    return DynamicStream(client, catalog)


def _make_odata_page(n, offset=0, total_count=None):
    """Build an OData V2 ``{"d": {"results": [...]}}`` payload.

    Defined at module level so it is accessible inside
    ``@parameterized.expand`` decorators, which are evaluated at
    class-definition time (before any instance methods exist).
    """
    results = [
        {
            "ObjectID": str(offset + i),
            "ChangedOn": "2024-01-01T00:00:00.000000Z",
        }
        for i in range(n)
    ]
    d = {"results": results}
    if total_count is not None:
        d["__count"] = str(total_count)
    return {"d": d}


# ---------------------------------------------------------------------------
# OData regex
# ---------------------------------------------------------------------------

class TestODataDateRe(unittest.TestCase):

    @parameterized.expand(
        [
            ("positive_millis", "/Date(1609459200000)/", "1609459200000", None),
            ("negative_millis", "/Date(-62135769600000)/", "-62135769600000", None),
            ("positive_offset", "/Date(1609459200000+0530)/", "1609459200000", "+0530"),
            ("negative_offset", "/Date(1609459200000-0800)/", "1609459200000", "-0800"),
        ]
    )
    def test_matches(self, _, value, exp_millis, exp_offset):
        m = ODATA_DATE_RE.match(value)
        self.assertIsNotNone(m)
        self.assertEqual(m.group("millis"), exp_millis)
        self.assertEqual(m.group("offset"), exp_offset)

    @parameterized.expand(
        [
            ("plain_iso_string", "2024-01-01T00:00:00Z"),
            ("empty_string", ""),
        ]
    )
    def test_no_match(self, _, value):
        self.assertIsNone(ODATA_DATE_RE.match(value))


# ---------------------------------------------------------------------------
# _coerce_odata_datetime
# ---------------------------------------------------------------------------

class TestCoerceOdataDatetime(unittest.TestCase):

    def setUp(self):
        self.stream = _make_stream()

    @parameterized.expand(
        [
            ("unix_epoch", "/Date(0)/", "1970-01-01T00:00:00.000000Z"),
            ("known_date", "/Date(1609459200000)/", "2021-01-01"),
            ("sap_max_sentinel_9999", "/Date(253402214400000)/", "9999"),
            ("offset_applied", "/Date(0+0530)/", "T"),
            ("non_date_string", "some-random-string", "some-random-string"),
            ("rfc3339_passthrough", "2024-01-01T00:00:00Z", "2024-01-01"),
        ]
    )
    def test_returns_valid_string_containing(self, _, value, expected_substr):
        """Coercion returns a non-None string containing *expected_substr*."""
        result = self.stream._coerce_odata_datetime(value)
        self.assertIsNotNone(result)
        self.assertIn(expected_substr, result)

    @parameterized.expand(
        [
            ("dot_net_min_value", "/Date(-62135769600000)/"),
            ("all_zeros_sentinel", "00000000"),
        ]
    )
    def test_returns_none(self, _, value):
        """Sentinel / out-of-range values are coerced to None."""
        self.assertIsNone(self.stream._coerce_odata_datetime(value))

    def test_non_string_passthrough(self):
        """Non-string values are returned unchanged."""
        self.assertEqual(self.stream._coerce_odata_datetime(42), 42)
        self.assertIsNone(self.stream._coerce_odata_datetime(None))


# ---------------------------------------------------------------------------
# _normalize_datetimes_with_schema
# ---------------------------------------------------------------------------

class TestNormalizeDatetimesWithSchema(unittest.TestCase):

    def setUp(self):
        self.stream = _make_stream()

    def _normalize(self, record, schema):
        return self.stream._normalize_datetimes_with_schema(
            record, schema
        )

    def test_date_field_coerced(self):
        schema = {
            "type": "object",
            "properties": {
                "ChangedOn": {
                    "format": "date-time",
                    "type": ["string", "null"],
                },
            },
        }
        result = self._normalize(
            {"ChangedOn": "/Date(1609459200000)/"}, schema
        )
        self.assertIn("2021-01-01", result["ChangedOn"])

    def test_non_date_string_unchanged(self):
        schema = {
            "type": "object",
            "properties": {"Name": {"type": ["string", "null"]}},
        }
        result = self._normalize({"Name": "Alice"}, schema)
        self.assertEqual(result["Name"], "Alice")

    def test_null_date_value(self):
        schema = {
            "type": "object",
            "properties": {
                "ChangedOn": {
                    "format": "date-time",
                    "type": ["string", "null"],
                },
            },
        }
        self.assertIsNone(
            self._normalize({"ChangedOn": None}, schema)["ChangedOn"]
        )

    def test_nested_dict(self):
        schema = {
            "type": "object",
            "properties": {
                "Inner": {
                    "type": "object",
                    "properties": {
                        "CreatedOn": {
                            "format": "date-time",
                            "type": ["string", "null"],
                        },
                    },
                },
            },
        }
        result = self._normalize(
            {"Inner": {"CreatedOn": "/Date(1609459200000)/"}}, schema
        )
        self.assertIn("2021-01-01", result["Inner"]["CreatedOn"])

    def test_list_of_date_items(self):
        schema = {
            "type": "array",
            "items": {
                "format": "date-time",
                "type": ["string", "null"],
            },
        }
        result = self._normalize(
            ["/Date(1609459200000)/", "/Date(0)/"], schema
        )
        self.assertIn("2021-01-01", result[0])
        self.assertIn("1970-01-01", result[1])


# ---------------------------------------------------------------------------
# build_params
# ---------------------------------------------------------------------------

class TestBuildParams(unittest.TestCase):

    @parameterized.expand(
        [
            ("datetimeoffset", "Edm.DateTimeOffset", "ChangedOn", "datetimeoffset'", None),
            ("datetime", "Edm.DateTime", "LastUpdatedOn", "datetime'", "datetimeoffset"),
        ]
    )
    def test_incremental_filter_keyword(
        self, _, edm_type, rep_key, exp_in, exp_not_in
    ):
        """Correct OData keyword emitted for each Edm type."""
        stream = _make_stream(edm_type=edm_type)
        stream.replication_keys = [rep_key]
        stream.replication_method = "INCREMENTAL"
        stream.replication_key_edm_type = edm_type
        stream.effective_bookmark = "2024-06-01T00:00:00Z"
        params = stream.build_params(state={})
        self.assertIn("$filter", params)
        self.assertIn(exp_in, params["$filter"])
        if exp_not_in:
            self.assertNotIn(exp_not_in, params["$filter"])

    def test_full_table_no_filter(self):
        stream = _make_stream(
            replication_method="FULL_TABLE", replication_keys=[]
        )
        stream.replication_method = "FULL_TABLE"
        stream.replication_keys = []
        self.assertNotIn("$filter", stream.build_params(state={}))

    def test_synthetic_replication_key_no_filter(self):
        """Synthetic (parent-derived) replication keys do not exist on
        the child entity server-side, so no $filter should be sent."""
        stream = _make_stream()
        stream.replication_method = "INCREMENTAL"
        stream.replication_keys = ["account_collection_ChangedOn"]
        stream.synthetic_replication_key = True
        stream.parent_replication_key = "ChangedOn"
        stream.effective_bookmark = "2024-06-01T00:00:00Z"
        self.assertNotIn("$filter", stream.build_params(state={}))

    def test_orderby_added_when_set(self):
        stream = _make_stream()
        stream.effective_bookmark = "2024-01-01T00:00:00Z"
        stream.orderby_field = "ChangedOn"
        self.assertEqual(
            stream.build_params(state={}).get("$orderby"), "ChangedOn"
        )

    def test_parent_filter_appended(self):
        stream = _make_stream(
            replication_method="FULL_TABLE", replication_keys=[]
        )
        stream.replication_method = "FULL_TABLE"
        stream.replication_keys = []
        stream.parent_filter_field = "ParentID"
        stream.parent_key_field = "ObjectID"
        params = stream.build_params(
            state={}, parent_obj={"ObjectID": "ABC123"}
        )
        self.assertIn("ParentID eq 'ABC123'", params["$filter"])

    def test_parent_filter_combined_with_replication_filter(self):
        stream = _make_stream(edm_type="Edm.DateTimeOffset")
        stream.replication_keys = ["ChangedOn"]
        stream.replication_method = "INCREMENTAL"
        stream.replication_key_edm_type = "Edm.DateTimeOffset"
        stream.effective_bookmark = "2024-06-01T00:00:00Z"
        stream.parent_filter_field = "ParentID"
        stream.parent_key_field = "ObjectID"
        params = stream.build_params(
            state={}, parent_obj={"ObjectID": "XYZ"}
        )
        self.assertIn("datetimeoffset'", params["$filter"])
        self.assertIn("ParentID eq 'XYZ'", params["$filter"])


# ---------------------------------------------------------------------------
# modify_object
# ---------------------------------------------------------------------------

class TestModifyObject(unittest.TestCase):

    def test_synthetic_replication_key_populated_from_parent(self):
        stream = _make_stream()
        stream.parent = "account_collection"
        stream.parent_key_field = "ID"
        stream.replication_keys = ["account_collection_ChangedOn"]
        stream.synthetic_replication_key = True
        stream.parent_replication_key = "ChangedOn"
        parent_record = {"ID": "ACC1", "ChangedOn": "2024-06-01T00:00:00Z"}
        record = stream.modify_object({}, parent_record)
        self.assertEqual(
            record["account_collection_ChangedOn"],
            "2024-06-01T00:00:00Z",
        )

    def test_non_synthetic_stream_unaffected(self):
        stream = _make_stream()
        stream.parent = "account_collection"
        stream.parent_key_field = "ID"
        stream.replication_keys = ["ChangedOn"]
        stream.synthetic_replication_key = False
        parent_record = {"ID": "ACC1", "ChangedOn": "2024-06-01T00:00:00Z"}
        record = stream.modify_object({}, parent_record)
        self.assertNotIn("ChangedOn", record)


# ---------------------------------------------------------------------------
# is_selected
# ---------------------------------------------------------------------------

class TestIsSelected(unittest.TestCase):

    @parameterized.expand(
        [
            ("true", True, True),
            ("false", False, False),
        ]
    )
    def test_is_selected(self, _, selected_flag, expected):
        self.assertEqual(
            _make_stream(selected=selected_flag).is_selected(), expected
        )


# ---------------------------------------------------------------------------
# get_bookmark / write_bookmark
# ---------------------------------------------------------------------------

class TestBookmarkHelpers(unittest.TestCase):

    def test_get_bookmark_returns_start_date_when_no_bookmark(self):
        stream = _make_stream(start_date="2024-01-01T00:00:00Z")
        result = stream.get_bookmark({"bookmarks": {}}, "test_stream")
        self.assertEqual(result, "2024-01-01T00:00:00Z")

    def test_get_bookmark_returns_stored_value(self):
        stream = _make_stream()
        state = {
            "bookmarks": {
                "test_stream": {"ChangedOn": "2024-06-01T00:00:00Z"},
            }
        }
        self.assertEqual(
            stream.get_bookmark(state, "test_stream"),
            "2024-06-01T00:00:00Z",
        )

    @parameterized.expand(
        [
            (
                "advances_forward",
                "2024-01-01T00:00:00Z",
                "2024-06-01T00:00:00Z",
                "2024-06-01T00:00:00Z",
            ),
        ]
    )
    def test_write_bookmark(self, _, existing, new_value, expected):
        stream = _make_stream()
        state = {
            "bookmarks": {"test_stream": {"ChangedOn": existing}}
        }
        stream.write_bookmark(state, "test_stream", value=new_value)
        self.assertEqual(
            get_bookmark(state, "test_stream", "ChangedOn"), expected
        )

    def test_write_bookmark_writes_selected_own_key(self):
        """Selected stream: own bookmark key is written."""
        stream = _make_stream(selected=True)
        state = {"bookmarks": {}}
        stream.write_bookmark(
            state, "test_stream", value="2024-06-01T00:00:00Z"
        )
        self.assertEqual(
            get_bookmark(state, "test_stream", "ChangedOn"),
            "2024-06-01T00:00:00Z",
        )

    def test_write_bookmark_skips_own_key_when_not_selected(self):
        """Unselected stream (parent added to drive children):
        own bookmark key must NOT be written."""
        stream = _make_stream(selected=False)
        state = {"bookmarks": {}}
        stream.write_bookmark(
            state, "test_stream", value="2024-06-01T00:00:00Z"
        )
        self.assertIsNone(
            get_bookmark(state, "test_stream", "ChangedOn", None)
        )

    def test_write_bookmark_writes_child_alignment_key(self):
        """Parent alignment key is written on each child regardless of
        whether the parent itself is selected."""
        from tap_sap_sales_service_cloud.streams.dynamic import DynamicStream
        parent = _make_stream(selected=True)
        child_catalog = _make_catalog(stream_id="child_stream")
        child = DynamicStream(
            client=_make_client(), catalog=child_catalog
        )
        parent.child_to_sync = [child]
        state = {"bookmarks": {}}
        parent.write_bookmark(
            state, "test_stream", value="2024-06-01T00:00:00Z"
        )
        self.assertEqual(
            get_bookmark(
                state,
                "child_stream",
                "test_stream_ChangedOn",
                None,
            ),
            "2024-06-01T00:00:00Z",
        )


# ---------------------------------------------------------------------------
# sync() - bookmark and is_selected behaviour
# ---------------------------------------------------------------------------

_WR = "tap_sap_sales_service_cloud.streams.abstracts.write_record"


class TestSync(unittest.TestCase):

    def _make_sync_stream(
        self, records, selected=True,
        start_date="2000-01-01T00:00:00Z",
    ):
        stream = _make_stream(selected=selected, start_date=start_date)
        stream.get_records = MagicMock(return_value=iter(records))
        stream.path = "/TestCollection"
        return stream

    @staticmethod
    def _transformer():
        t = MagicMock()
        t.transform.side_effect = lambda r, s, m: r
        return t

    def test_unselected_stream_emits_no_records(self):
        stream = self._make_sync_stream(
            [{"ObjectID": "1",
              "ChangedOn": "2024-06-01T00:00:00.000000Z",
              "Name": "A"}],
            selected=False,
        )
        with patch(_WR) as mock_write:
            stream.sync(state={}, transformer=self._transformer())
        mock_write.assert_not_called()

    def test_records_below_bookmark_not_emitted(self):
        stream = self._make_sync_stream([
            {"ObjectID": "1",
             "ChangedOn": "2023-01-01T00:00:00.000000Z",
             "Name": "old"},
            {"ObjectID": "2",
             "ChangedOn": "2025-01-01T00:00:00.000000Z",
             "Name": "new"},
        ])
        state = {
            "bookmarks": {
                "test_stream": {"ChangedOn": "2024-01-01T00:00:00Z"},
            }
        }
        written = []
        with patch(_WR, side_effect=lambda s, r: written.append(r)):
            stream.sync(state=state, transformer=self._transformer())
        self.assertEqual(len(written), 1)
        self.assertEqual(written[0]["ObjectID"], "2")

    def test_null_replication_key_record_still_emitted(self):
        """Rows with a NULL replication key can't be bookmark-compared and
        must not be silently dropped a second time client-side (the API
        already returns them via the 'eq null' $filter clause)."""
        stream = self._make_sync_stream([
            {"ObjectID": "1", "ChangedOn": None, "Name": "legacy-null"},
            {"ObjectID": "2",
             "ChangedOn": "2025-01-01T00:00:00.000000Z",
             "Name": "new"},
        ])
        state = {
            "bookmarks": {
                "test_stream": {"ChangedOn": "2024-01-01T00:00:00Z"},
            }
        }
        written = []
        with patch(_WR, side_effect=lambda s, r: written.append(r)):
            stream.sync(state=state, transformer=self._transformer())
        self.assertEqual({r["ObjectID"] for r in written}, {"1", "2"})
        # NULL-valued record must not regress the advanced bookmark.
        self.assertEqual(
            get_bookmark(state, "test_stream", "ChangedOn"),
            "2025-01-01T00:00:00.000000Z",
        )

    def test_bookmark_advances_to_max_record_value(self):
        stream = self._make_sync_stream([
            {"ObjectID": "1",
             "ChangedOn": "2024-03-01T00:00:00.000000Z",
             "Name": "A"},
            {"ObjectID": "2",
             "ChangedOn": "2024-06-01T00:00:00.000000Z",
             "Name": "B"},
        ])
        state = {}
        with patch(_WR):
            stream.sync(state=state, transformer=self._transformer())
        self.assertEqual(
            get_bookmark(state, "test_stream", "ChangedOn"),
            "2024-06-01T00:00:00.000000Z",
        )

    def test_zero_records_does_not_write_bookmark(self):
        stream = self._make_sync_stream([])
        state = {}
        with patch(_WR):
            stream.sync(state=state, transformer=self._transformer())
        self.assertNotIn("bookmarks", state)

    def test_child_bookmark_written_after_sync(self):
        stream = self._make_sync_stream([
            {"ObjectID": "P1",
             "ChangedOn": "2024-06-01T00:00:00.000000Z",
             "Name": "Parent"},
        ])
        child = MagicMock()
        child.tap_stream_id = "child_stream"
        child.sync.return_value = 0
        stream.child_to_sync = [child]
        state = {}
        with patch(_WR):
            stream.sync(state=state, transformer=self._transformer())
        self.assertEqual(
            get_bookmark(state, "child_stream", "test_stream_ChangedOn"),
            "2024-06-01T00:00:00.000000Z",
        )

    @parameterized.expand(
        [
            ("zero_records", [], 0),
            (
                "one_record",
                [{"ObjectID": "1", "ChangedOn": "2024-06-01T00:00:00.000000Z", "Name": "A"}],
                1,
            ),
            (
                "two_records",
                [
                    {"ObjectID": "1", "ChangedOn": "2024-06-01T00:00:00.000000Z", "Name": "A"},
                    {"ObjectID": "2", "ChangedOn": "2024-07-01T00:00:00.000000Z", "Name": "B"},
                ],
                2,
            ),
        ]
    )
    def test_sync_returns_record_count(self, _, records, expected_count):
        stream = self._make_sync_stream(records)
        with patch(_WR):
            count = stream.sync(
                state={}, transformer=self._transformer()
            )
        self.assertEqual(count, expected_count)


# ---------------------------------------------------------------------------
# sync() - out-of-order parent bookmark safety (child streams are invoked
# once per parent record within a single run; these simulate two such
# invocations on the same stream instance in a non-chronological order).
# ---------------------------------------------------------------------------

class TestSyncBookmarkFreezeAcrossRun(unittest.TestCase):

    def _make_child_stream(self, start_date="2024-01-01T00:00:00Z"):
        stream = _make_stream(selected=True, start_date=start_date)
        stream.parent = "parent_stream"
        stream.path = "/TestCollection"
        return stream

    @staticmethod
    def _transformer():
        t = MagicMock()
        t.transform.side_effect = lambda r, s, m: r
        return t

    def test_out_of_order_parent_does_not_silently_drop_records(self):
        """A later-processed parent with an OLDER replication-key value
        must not have its child rows dropped just because an
        earlier-processed parent already advanced the stored bookmark."""
        stream = self._make_child_stream()
        state = {
            "bookmarks": {
                "test_stream": {"ChangedOn": "2024-01-01T00:00:00Z"},
            }
        }
        transformer = self._transformer()

        # First invocation: a "later" parent (e.g. Mar) processed first.
        stream.get_records = MagicMock(return_value=iter([
            {"ObjectID": "1",
             "ChangedOn": "2024-06-01T00:00:00.000000Z",
             "Name": "from-later-parent"},
        ]))
        written = []
        with patch(_WR, side_effect=lambda s, r: written.append(r)):
            stream.sync(state=state, transformer=transformer)

        # Second invocation: an out-of-order "earlier" parent (e.g. Feb)
        # processed after the above. Its own ChangedOn value is still above
        # the run-start bookmark, so it must be retained.
        stream.get_records = MagicMock(return_value=iter([
            {"ObjectID": "2",
             "ChangedOn": "2024-03-01T00:00:00.000000Z",
             "Name": "from-earlier-parent"},
        ]))
        with patch(_WR, side_effect=lambda s, r: written.append(r)):
            stream.sync(state=state, transformer=transformer)

        self.assertEqual(
            {r["ObjectID"] for r in written}, {"1", "2"}
        )

    def test_final_bookmark_does_not_regress_across_invocations(self):
        """The persisted bookmark must converge to the true max across all
        per-parent invocations in the run, even if a later invocation's own
        max is lower than a value already written by an earlier one."""
        stream = self._make_child_stream()
        state = {
            "bookmarks": {
                "test_stream": {"ChangedOn": "2024-01-01T00:00:00Z"},
            }
        }
        transformer = self._transformer()

        stream.get_records = MagicMock(return_value=iter([
            {"ObjectID": "1",
             "ChangedOn": "2024-06-01T00:00:00.000000Z",
             "Name": "from-later-parent"},
        ]))
        with patch(_WR):
            stream.sync(state=state, transformer=transformer)

        stream.get_records = MagicMock(return_value=iter([
            {"ObjectID": "2",
             "ChangedOn": "2024-03-01T00:00:00.000000Z",
             "Name": "from-earlier-parent"},
        ]))
        with patch(_WR):
            stream.sync(state=state, transformer=transformer)

        self.assertEqual(
            get_bookmark(state, "test_stream", "ChangedOn"),
            "2024-06-01T00:00:00.000000Z",
        )


# ---------------------------------------------------------------------------
# get_records() â€” $skip/$top pagination
# ---------------------------------------------------------------------------

class TestGetRecords(unittest.TestCase):
    """Tests for BaseStream.get_records() OData $skip/$top pagination."""

    # ------------------------------------------------------------------
    # Class-level helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _ft_stream(page_size=1000):
        """Return a FULL_TABLE DynamicStream with no replication keys."""
        stream = _make_stream(
            replication_method="FULL_TABLE",
            replication_keys=[],
        )
        stream.client.config["page_size"] = page_size
        return stream

    def _params_of_call(self, stream, call_index=0):
        """Return the ``params`` kwarg from the nth ``client.get`` call."""
        return stream.client.get.call_args_list[
            call_index
        ].kwargs["params"]

    @staticmethod
    def _capturing_side_effect(pages):
        """Return (side_effect_fn, snapshots) that copies params at call time.

        ``params`` is a single dict mutated in-place between pages
        ($skip increments, $inlinecount is popped), so call_args_list
        always reflects the *final* state.  This helper snapshots the
        dict at the moment of each call.
        """
        snapshots = []
        page_iter = iter(pages)

        def _get(path, params=None, headers=None):
            snapshots.append(dict(params or {}))
            return next(page_iter)

        return _get, snapshots

    # ------------------------------------------------------------------
    # Termination conditions (parameterized)
    # ------------------------------------------------------------------

    @parameterized.expand(
        [
            ("partial_first_page", [_make_odata_page(3)], 100, 3, 1),
            ("empty_first_page", [_make_odata_page(0)], 1000, 0, 1),
            ("none_payload_first_page", [None], 1000, 0, 1),
            ("two_pages_full_then_partial", [_make_odata_page(3, offset=0), _make_odata_page(1, offset=3)], 3, 4, 2),
            (
                "three_pages_full_then_empty",
                [_make_odata_page(2, offset=0), _make_odata_page(2, offset=2), _make_odata_page(0)],
                2, 4, 3,
            ),
            ("none_on_second_page", [_make_odata_page(2, offset=0), None], 2, 2, 2),
        ]
    )
    def test_termination(
        self, _, pages, page_size, exp_records, exp_calls
    ):
        """Loop exits correctly under each stopping condition."""
        stream = self._ft_stream(page_size=page_size)
        stream.client.get.side_effect = pages
        records = list(stream.get_records(state={}))
        self.assertEqual(len(records), exp_records)
        self.assertEqual(stream.client.get.call_count, exp_calls)

    # ------------------------------------------------------------------
    # Query parameter correctness
    # ------------------------------------------------------------------

    def test_skip_starts_at_zero(self):
        """First request always sends $skip=0."""
        stream = self._ft_stream()
        stream.client.get.return_value = _make_odata_page(1)
        list(stream.get_records(state={}))
        self.assertEqual(self._params_of_call(stream, 0)["$skip"], 0)

    def test_skip_increments_by_page_size(self):
        """$skip advances by page_size on each subsequent request."""
        stream = self._ft_stream(page_size=5)
        get_fn, snapshots = self._capturing_side_effect([
            _make_odata_page(5, offset=0),
            _make_odata_page(5, offset=5),
            _make_odata_page(2, offset=10),
        ])
        stream.client.get.side_effect = get_fn
        list(stream.get_records(state={}))
        self.assertEqual(
            [p["$skip"] for p in snapshots], [0, 5, 10]
        )

    @parameterized.expand(
        [
            ("page_size_42", 42),
            ("page_size_500", 500),
            ("page_size_1000", 1000),
        ]
    )
    def test_top_matches_page_size(self, _, page_size):
        """$top equals the configured page_size."""
        stream = self._ft_stream(page_size=page_size)
        stream.client.get.return_value = _make_odata_page(1)
        list(stream.get_records(state={}))
        self.assertEqual(
            self._params_of_call(stream, 0)["$top"], page_size
        )

    def test_top_defaults_when_page_size_not_in_config(self):
        """$top falls back to DEFAULT_PAGE_SIZE when config omits page_size."""
        stream = self._ft_stream()
        del stream.client.config["page_size"]
        stream.client.get.return_value = _make_odata_page(1)
        list(stream.get_records(state={}))
        self.assertEqual(
            self._params_of_call(stream, 0)["$top"], DEFAULT_PAGE_SIZE
        )

    def test_inlinecount_only_on_first_page(self):
        """$inlinecount=allpages on page 1 only; absent on subsequent pages."""
        stream = self._ft_stream(page_size=2)
        get_fn, snapshots = self._capturing_side_effect([
            _make_odata_page(2, offset=0),
            _make_odata_page(1, offset=2),
        ])
        stream.client.get.side_effect = get_fn
        list(stream.get_records(state={}))
        self.assertEqual(snapshots[0].get("$inlinecount"), "allpages")
        self.assertNotIn("$inlinecount", snapshots[1])

    def test_total_count_in_first_page_does_not_break(self):
        """A __count field in the first page payload is consumed silently."""
        stream = self._ft_stream()
        stream.client.get.return_value = _make_odata_page(
            3, total_count=999
        )
        self.assertEqual(
            len(list(stream.get_records(state={}))), 3
        )

    @parameterized.expand(
        [
            ("present_when_set", "ObjectID", True),
            ("absent_when_empty", "", False),
        ]
    )
    def test_orderby_in_params(self, _, orderby_field, should_be_present):
        """$orderby present iff orderby_field is non-empty."""
        stream = self._ft_stream()
        stream.orderby_field = orderby_field
        stream.client.get.return_value = _make_odata_page(1)
        list(stream.get_records(state={}))
        params = self._params_of_call(stream, 0)
        if should_be_present:
            self.assertEqual(params.get("$orderby"), orderby_field)
        else:
            self.assertNotIn("$orderby", params)

    # ------------------------------------------------------------------
    # INCREMENTAL filter (parameterized)
    # ------------------------------------------------------------------

    @parameterized.expand(
        [
            ("datetimeoffset", "Edm.DateTimeOffset", "ChangedOn ge datetimeoffset'", True),
            ("datetime", "Edm.DateTime", "ChangedOn ge datetime'", False),
        ]
    )
    def test_incremental_filter_format(
        self, _, edm_type, exp_in_filter, ends_with_z
    ):
        """Correct OData literal keyword used for each Edm type."""
        stream = _make_stream(
            replication_method="INCREMENTAL",
            replication_keys=["ChangedOn"],
            edm_type=edm_type,
            start_date="2024-06-01T00:00:00Z",
        )
        stream.client.get.return_value = _make_odata_page(1)
        list(stream.get_records(state={}))
        flt = self._params_of_call(stream, 0)["$filter"]
        self.assertIn(exp_in_filter, flt)
        self.assertIn("ChangedOn eq null or ", flt)
        if ends_with_z:
            self.assertTrue(flt.endswith("Z')"))
        else:
            self.assertNotIn("Z'", flt)

    def test_incremental_bookmark_takes_precedence_over_start_date(self):
        """Stored bookmark is used in $filter instead of start_date."""
        stream = _make_stream(
            replication_method="INCREMENTAL",
            replication_keys=["ChangedOn"],
            edm_type="Edm.DateTimeOffset",
            start_date="2020-01-01T00:00:00Z",
        )
        stream.client.get.return_value = _make_odata_page(1)
        state = {
            "bookmarks": {
                "test_stream": {"ChangedOn": "2025-03-15T00:00:00Z"},
            }
        }
        list(stream.get_records(state=state))
        flt = self._params_of_call(stream, 0)["$filter"]
        self.assertIn("2025-03-15", flt)

    def test_full_table_has_no_filter(self):
        """FULL_TABLE streams send no $filter parameter."""
        stream = self._ft_stream()
        stream.client.get.return_value = _make_odata_page(1)
        list(stream.get_records(state={}))
        self.assertNotIn("$filter", self._params_of_call(stream, 0))

    # ------------------------------------------------------------------
    # Parent-child FK injection
    # ------------------------------------------------------------------

    def test_parent_filter_field_injected(self):
        """parent_obj ObjectID becomes a $filter clause on child streams."""
        stream = self._ft_stream()
        stream.parent_filter_field = "ParentID"
        stream.parent_key_field = "ObjectID"
        stream.client.get.return_value = _make_odata_page(1)
        list(
            stream.get_records(state={}, parent_obj={"ObjectID": "ABC"})
        )
        params = self._params_of_call(stream, 0)
        self.assertIn("$filter", params)
        self.assertIn("ParentID eq 'ABC'", params["$filter"])

    def test_parent_filter_combined_with_incremental_filter(self):
        """Parent FK and incremental $filter are ANDed together."""
        stream = _make_stream(
            replication_method="INCREMENTAL",
            replication_keys=["ChangedOn"],
            edm_type="Edm.DateTimeOffset",
            start_date="2024-01-01T00:00:00Z",
        )
        stream.parent_filter_field = "ParentID"
        stream.parent_key_field = "ObjectID"
        stream.client.get.return_value = _make_odata_page(1)
        list(
            stream.get_records(
                state={}, parent_obj={"ObjectID": "XYZ"}
            )
        )
        flt = self._params_of_call(stream, 0)["$filter"]
        self.assertIn("ChangedOn ge datetimeoffset'", flt)
        self.assertIn("ParentID eq 'XYZ'", flt)
        self.assertIn(" and ", flt)

    # ------------------------------------------------------------------
    # $expand delegation
    # ------------------------------------------------------------------

    def test_expand_delegates_to_expand_method(self):
        """expand_nav_property + parent set â†’ _get_records_via_expand."""
        stream = self._ft_stream()
        stream.expand_nav_property = "Items"
        stream.expand_parent_entity_set = "OrderCollection"
        expected = [{"ItemID": "X"}]
        with patch.object(
            stream,
            "_get_records_via_expand",
            return_value=iter(expected),
        ) as mock_expand:
            records = list(
                stream.get_records(
                    state={}, parent_obj={"ObjectID": "P1"}
                )
            )
        mock_expand.assert_called_once_with({}, {"ObjectID": "P1"})
        self.assertEqual(records, expected)
        stream.client.get.assert_not_called()

    def test_no_expand_when_only_nav_property_set(self):
        """Only expand_nav_property, no parent set normal pagination."""
        stream = self._ft_stream()
        stream.expand_nav_property = "Items"
        stream.expand_parent_entity_set = ""
        stream.client.get.return_value = _make_odata_page(2)
        records = list(stream.get_records(state={}))
        self.assertEqual(len(records), 2)


# ---------------------------------------------------------------------------
# Batched child sync
# ---------------------------------------------------------------------------

_CHILD_ROWS = {
    "P1": [{"ObjectID": "C1", "ParentObjectID": "P1"},
           {"ObjectID": "C2", "ParentObjectID": "P1"}],
    "P2": [],
    "P3": [{"ObjectID": "C3", "ParentObjectID": "P3"}],
    "P4": [{"ObjectID": "C4", "ParentObjectID": "P4"}],
    "P5": [{"ObjectID": "C5", "ParentObjectID": "P5"}],
}


class _FakeChildServer:
    """Serves child rows by evaluating 'ParentObjectID eq ...' filters."""

    def __init__(self, rows=None, on_request=None):
        self.rows = rows or _CHILD_ROWS
        self.on_request = on_request
        self.data_filters = []

    def __call__(self, path, params=None, headers=None):
        ids = re.findall(r"ParentObjectID eq '([^']*)'", params["$filter"])
        if self.on_request:
            self.on_request(ids, params)
        rows = [r for pid in ids for r in self.rows.get(pid, [])]
        if params["$top"] != 1:
            self.data_filters.append(ids)
        skip = params.get("$skip", 0)
        page = rows[skip:skip + params["$top"]]
        return {"d": {"results": [dict(r) for r in page],
                      "__count": str(len(rows))}}


class TestBatchedChildSync(unittest.TestCase):

    PARENT_IDS = ["P1", "P2", "P3", "P4", "P5"]

    @staticmethod
    def _transformer():
        t = MagicMock()
        t.transform.side_effect = lambda r, s, m: r
        return t

    def _make_pair(self, server, parent_ids=None, child_kwargs=None):
        parent = _make_stream(
            stream_id="test_stream", start_date="2000-01-01T00:00:00Z"
        )
        parent.get_records = MagicMock(return_value=iter([
            {"ObjectID": pid, "ChangedOn": "2024-06-01T00:00:00.000000Z"}
            for pid in (parent_ids or self.PARENT_IDS)
        ]))
        stream_kwargs = {"replication_method": "FULL_TABLE"}
        stream_kwargs.update(child_kwargs or {})
        child = _make_stream(stream_id="child_stream", **stream_kwargs)
        child.parent = "test_stream"
        child.parent_filter_field = "ParentObjectID"
        child.parent_key_field = "ObjectID"
        child.path = "/ChildCollection"
        child.schema["properties"]["ParentObjectID"] = {
            "type": ["string", "null"]
        }
        child.client.get.side_effect = server
        child.client.config["page_size"] = 1000
        child._batch_max_parents = 2
        parent.child_to_sync = [child]
        return parent, child

    def _run(self, parent):
        written = []
        with patch(_WR, side_effect=lambda s, r: written.append((s, r))):
            parent.sync(state={}, transformer=self._transformer())
        return [
            (s, r["ObjectID"], r.get("__parent_test_stream_ObjectID"))
            for s, r in written if s == "child_stream"
        ]

    def _per_parent_output(self, parent_ids=None, child_kwargs=None):
        parent, child = self._make_pair(
            _FakeChildServer(), parent_ids, child_kwargs
        )
        child._batching_disabled = True
        return self._run(parent)

    def test_batched_output_matches_per_parent(self):
        expected = self._per_parent_output()
        server = _FakeChildServer()
        parent, child = self._make_pair(server)
        self.assertEqual(sorted(self._run(parent)), sorted(expected))
        self.assertTrue(child._batch_verified)
        self.assertEqual(server.data_filters, [["P1", "P2"], ["P3", "P4"],
                                               ["P5"]])

    def test_duplicate_parent_key_syncs_children_per_occurrence(self):
        ids = ["P1", "P1", "P3"]
        expected = self._per_parent_output(ids)
        parent, _ = self._make_pair(_FakeChildServer(), ids)
        self.assertEqual(sorted(self._run(parent)), sorted(expected))

    def test_count_mismatch_falls_back_to_per_parent(self):
        def drop_rows(ids, params):
            if len(ids) > 1:
                server.rows = {"P1": _CHILD_ROWS["P1"][:1]}
            else:
                server.rows = _CHILD_ROWS

        server = _FakeChildServer(on_request=drop_rows)
        parent, child = self._make_pair(server)
        self.assertEqual(
            sorted(self._run(parent)), sorted(self._per_parent_output())
        )
        self.assertTrue(child._batching_disabled)
        self.assertTrue(all(len(ids) == 1 for ids in server.data_filters))

    @parameterized.expand([
        ("bad_request", SAPSalesServiceCloudBadRequestError),
        ("server_error", SAPSalesServiceCloudInternalServerError),
    ])
    def test_rejected_batch_is_split(self, _, exc_cls):
        def reject_batches(ids, params):
            if len(ids) > 1:
                raise exc_cls("rejected")

        # INCREMENTAL so the NULL-inclusive filter fallback is in play.
        kwargs = {"replication_method": "INCREMENTAL"}
        parent, child = self._make_pair(
            _FakeChildServer(on_request=reject_batches), child_kwargs=kwargs
        )
        child._batch_verified = True
        self.assertEqual(
            sorted(self._run(parent)),
            sorted(self._per_parent_output(child_kwargs=kwargs)),
        )
        self.assertGreaterEqual(child._batch_rejections, 1)
        self.assertFalse(child._skip_null_filter)

    def test_null_filter_error_retries_same_batch_without_clause(self):
        def reject_null_clause(ids, params):
            if "eq null" in params["$filter"]:
                raise SAPSalesServiceCloudInternalServerError(
                    "exception 70023000: rootWhere == nullptr"
                )

        kwargs = {"replication_method": "INCREMENTAL"}
        server = _FakeChildServer(on_request=reject_null_clause)
        parent, child = self._make_pair(server, child_kwargs=kwargs)
        self.assertEqual(
            sorted(self._run(parent)),
            sorted(self._per_parent_output(child_kwargs=kwargs)),
        )
        self.assertTrue(child._skip_null_filter)
        self.assertEqual(child._batch_max_parents, 2)
        self.assertEqual(child._batch_rejections, 0)
        self.assertEqual(
            server.data_filters, [["P1", "P2"], ["P3", "P4"], ["P5"]]
        )

    def test_null_filter_error_unrelated_to_clause_splits_and_keeps_it(self):
        def reject_batches(ids, params):
            if len(ids) > 1:
                raise SAPSalesServiceCloudInternalServerError(
                    "exception 70023000: rootWhere == nullptr"
                )

        kwargs = {"replication_method": "INCREMENTAL"}
        parent, child = self._make_pair(
            _FakeChildServer(on_request=reject_batches), child_kwargs=kwargs
        )
        child._batch_verified = True
        self.assertEqual(
            sorted(self._run(parent)),
            sorted(self._per_parent_output(child_kwargs=kwargs)),
        )
        self.assertFalse(child._skip_null_filter)
        self.assertGreaterEqual(child._batch_rejections, 1)

    def test_timeout_on_null_filter_retry_restores_clause_and_splits(self):
        def fail_batches(ids, params):
            if len(ids) > 1:
                if "eq null" in params["$filter"]:
                    raise SAPSalesServiceCloudInternalServerError(
                        "exception 70023000: rootWhere == nullptr"
                    )
                raise Timeout("read timed out")

        kwargs = {"replication_method": "INCREMENTAL"}
        parent, child = self._make_pair(
            _FakeChildServer(on_request=fail_batches), child_kwargs=kwargs
        )
        child._batch_verified = True
        self.assertEqual(
            sorted(self._run(parent)),
            sorted(self._per_parent_output(child_kwargs=kwargs)),
        )
        self.assertFalse(child._skip_null_filter)
        self.assertGreaterEqual(child._batch_rejections, 1)

    def test_batch_limit_reduction_is_logged(self):
        def reject_batches(ids, params):
            if len(ids) > 1:
                raise SAPSalesServiceCloudBadRequestError("rejected")

        parent, child = self._make_pair(
            _FakeChildServer(on_request=reject_batches)
        )
        child._batch_verified = True
        with patch(
            "tap_sap_sales_service_cloud.streams.abstracts.LOGGER"
        ) as logger:
            self._run(parent)
        messages = [c.args[0] % c.args[1:] for c in logger.warning.call_args_list]
        self.assertTrue(any("limit 2 -> 1" in m for m in messages))

    def test_unmatched_batched_record_aborts(self):
        rows = dict(_CHILD_ROWS)
        rows["P1"] = [{"ObjectID": "C1", "ParentObjectID": "OTHER"}]
        parent, child = self._make_pair(_FakeChildServer(rows=rows))
        child._batch_verified = True
        with self.assertRaises(SAPSalesServiceCloudError):
            self._run(parent)

    def test_failure_after_records_received_is_not_split(self):
        def fail_second_page(ids, params):
            if len(ids) > 1 and params.get("$skip", 0) > 0:
                raise SAPSalesServiceCloudBadRequestError("page 2")

        parent, child = self._make_pair(
            _FakeChildServer(on_request=fail_second_page)
        )
        child.client.config["page_size"] = 1
        child._batch_verified = True
        with self.assertRaises(SAPSalesServiceCloudBadRequestError):
            self._run(parent)
        self.assertEqual(child._batch_max_parents, 2)

    @parameterized.expand([
        ("secondary_filter",
         {"parent_secondary_filter_field": "Type",
          "parent_secondary_key_field": "Type"}),
        ("expand",
         {"expand_nav_property": "Items",
          "expand_parent_entity_set": "ParentCollection"}),
    ])
    def test_ineligible_child_not_batched(self, _, attrs):
        _, child = self._make_pair(_FakeChildServer())
        self.assertTrue(child.supports_batching)
        for attr, value in attrs.items():
            setattr(child, attr, value)
        self.assertFalse(child.supports_batching)

    def test_date_time_foreign_key_not_batched(self):
        _, child = self._make_pair(_FakeChildServer())
        child.schema["properties"]["ParentObjectID"]["format"] = "date-time"
        self.assertFalse(child.supports_batching)


class TestBatchLimitRecovery(unittest.TestCase):
    """SAC-32736: a rejection must not pin the batch limit for the whole run."""

    PARENT_IDS = TestBatchedChildSync.PARENT_IDS
    _transformer = staticmethod(TestBatchedChildSync._transformer)
    _make_pair = TestBatchedChildSync._make_pair
    _run = TestBatchedChildSync._run
    _per_parent_output = TestBatchedChildSync._per_parent_output

    def _add_child(self, parent, stream_id, server, limit):
        child = _make_stream(stream_id=stream_id,
                             replication_method="FULL_TABLE")
        child.parent = "test_stream"
        child.parent_filter_field = "ParentObjectID"
        child.parent_key_field = "ObjectID"
        child.path = f"/{stream_id}"
        child.schema["properties"]["ParentObjectID"] = {
            "type": ["string", "null"]
        }
        child.client.get.side_effect = server
        child.client.config["page_size"] = 1000
        child._batch_max_parents = limit
        child._batch_verified = True
        parent.child_to_sync.append(child)
        return child

    def test_limit_recovers_after_3_to_1_halving(self):
        # Same shape as conn 13917: a batch of 3 is rejected, 2 is accepted.
        def reject_3_plus(ids, params):
            if len(ids) >= 3:
                raise SAPSalesServiceCloudInternalServerError("TREX 500")

        server = _FakeChildServer(on_request=reject_3_plus)
        parent, child = self._make_pair(server)
        child._batch_max_parents = 3
        child._batch_verified = True
        self.assertEqual(sorted(self._run(parent)),
                         sorted(self._per_parent_output()))
        # Halving 3 -> 1 must not stick: the 2-parent half succeeded.
        self.assertEqual(child._batch_max_parents, 2)
        self.assertIn(["P4", "P5"], server.data_filters)

    def test_limit_grows_back_after_successes(self):
        state = {"rejected": False}

        def reject_first(ids, params):
            if len(ids) > 1 and not state["rejected"]:
                state["rejected"] = True
                raise SAPSalesServiceCloudInternalServerError("TREX 500")

        ids = [f"P{i}" for i in range(1, 61)]
        server = _FakeChildServer(on_request=reject_first)
        parent, child = self._make_pair(server, parent_ids=ids)
        child._batch_max_parents = 8
        child._batch_verified = True
        self.assertEqual(sorted(self._run(parent)),
                         sorted(self._per_parent_output(ids)))
        # Shrunk to 4 by the rejection, then grown back past the old size.
        self.assertGreaterEqual(child._batch_max_parents, 8)
        self.assertTrue(any(len(f) >= 8 for f in server.data_filters[1:]))

    def test_limit_recovers_from_2_to_1_via_singleton_successes(self):
        state = {"rejected": False}

        def reject_first(ids, params):
            if len(ids) > 1 and not state["rejected"]:
                state["rejected"] = True
                raise SAPSalesServiceCloudInternalServerError("TREX 500")

        ids = [f"P{i}" for i in range(1, 8)]
        parent, child = self._make_pair(
            _FakeChildServer(on_request=reject_first), parent_ids=ids
        )
        child._batch_verified = True
        self.assertEqual(sorted(self._run(parent)),
                         sorted(self._per_parent_output(ids)))
        # The 2-parent rejection pins the limit at 1; only singleton
        # successes can lift it, and 5 of them double it back to 2.
        self.assertEqual(child._batch_max_parents, 2)

    def test_one_throttled_child_does_not_throttle_others(self):
        def reject_batches(ids, params):
            if len(ids) > 1:
                raise SAPSalesServiceCloudInternalServerError("TREX 500")

        throttled_server = _FakeChildServer(on_request=reject_batches)
        parent, throttled = self._make_pair(throttled_server)
        throttled._batch_verified = True
        healthy_server = _FakeChildServer()
        self._add_child(parent, "child_b", healthy_server, limit=2)

        written = []
        with patch(_WR, side_effect=lambda s, r: written.append((s, r))):
            parent.sync(state={}, transformer=self._transformer())

        self.assertGreaterEqual(throttled._batch_rejections, 1)
        # The healthy child still sends multi-parent batches.
        self.assertEqual(healthy_server.data_filters,
                         [["P1", "P2"], ["P3", "P4"], ["P5"]])
        got_b = sorted(r["ObjectID"] for s, r in written if s == "child_b")
        self.assertEqual(got_b, ["C1", "C2", "C3", "C4", "C5"])


_WS = "tap_sap_sales_service_cloud.streams.abstracts.write_state"


class TestFullTableCheckpoint(unittest.TestCase):
    """FULL_TABLE root streams checkpoint their first key after each page."""

    _transformer = staticmethod(TestBatchedChildSync._transformer)

    @staticmethod
    def _records(keys):
        return [{"ObjectID": key, "Name": f"n-{key}"} for key in keys]

    @staticmethod
    def _enable(stream, page_size=2):
        stream.replication_method = "FULL_TABLE"
        stream.replication_keys = []
        stream.key_properties = ["ObjectID"]
        stream.orderby_field = "ObjectID"
        stream.orderby_edm_type = "Edm.String"
        stream.client.config["page_size"] = page_size
        stream._key_comparison_ok = True
        return stream

    def _stream(self, keys=("K1", "K2", "K3", "K4", "K5"), **kwargs):
        stream = self._enable(_make_stream(**kwargs))
        stream.get_records = MagicMock(
            return_value=iter(self._records(keys))
        )
        return stream

    def _sync(self, stream, state):
        snapshots = []
        with patch(_WR), patch(
            _WS, side_effect=lambda s: snapshots.append(copy.deepcopy(s))
        ):
            stream.sync(state=state, transformer=self._transformer())
        return snapshots

    @staticmethod
    def _saved(snapshot, stream="test_stream"):
        return snapshot.get("bookmarks", {}).get(stream, {})

    def test_checkpoint_after_each_full_page_then_cleared(self):
        state = {"bookmarks": {"other": {"k": "v"}}}
        snapshots = self._sync(self._stream(), state)
        self.assertEqual(
            [self._saved(s) for s in snapshots],
            [{"last_key_value": "K2", "orderby_field": "ObjectID"},
             {"last_key_value": "K4", "orderby_field": "ObjectID"}],
        )
        self.assertEqual(snapshots[0]["bookmarks"]["other"], {"k": "v"})
        self.assertEqual(state, {"bookmarks": {"other": {"k": "v"}}})

    def test_stale_checkpoint_removed_when_stream_completes(self):
        state = {"bookmarks": {"test_stream": {
            "last_key_value": "K1", "orderby_field": "ObjectID"}}}
        self._sync(self._stream(keys=("K1", "K2")), state)
        self.assertEqual(state, {"bookmarks": {}})

    def test_ineligible_streams_write_no_state(self):
        def guid(s):
            s.orderby_edm_type = "Edm.Guid"

        def other_order(s):
            s.orderby_field = "Name"

        def no_edm_type(s):
            s.orderby_edm_type = ""

        def child(s):
            s.parent = "parent"

        def expand(s):
            s.expand_nav_property = "Nav"

        def no_orderby(s):
            # Not sortable, so build_params sends no $orderby.
            s.orderby_field = ""

        def blank_key_and_orderby(s):
            s.key_properties = [""]
            s.orderby_field = ""

        for tweak in (guid, other_order, no_edm_type, child, expand,
                      no_orderby, blank_key_and_orderby):
            stream = self._stream()
            tweak(stream)
            self.assertFalse(stream._can_checkpoint_full_table(),
                             tweak.__name__)
            self.assertEqual(self._sync(stream, {}), [], tweak.__name__)
        self.assertEqual(
            self._sync(self._stream(selected=False), {}), []
        )

    def test_page_size_not_reached_writes_no_state(self):
        stream = self._stream(keys=("K1", "K2", "K3"))
        stream.client.config["page_size"] = 10
        self.assertEqual(self._sync(stream, {}), [])

    def test_resume_filters_from_checkpoint(self):
        stream = self._enable(_make_stream())
        state = {"bookmarks": {"test_stream": {
            "last_key_value": "K4", "orderby_field": "ObjectID"}}}
        params = stream.build_params(state)
        self.assertEqual(params["$filter"], "ObjectID ge 'K4'")
        self.assertEqual(params["$orderby"], "ObjectID")

    def test_resume_escapes_quotes(self):
        stream = self._enable(_make_stream())
        state = {"bookmarks": {"test_stream": {
            "last_key_value": "O'Neil", "orderby_field": "ObjectID"}}}
        self.assertEqual(
            stream.build_params(state)["$filter"], "ObjectID ge 'O''Neil'"
        )

    def test_no_resume_filter_without_matching_checkpoint(self):
        stream = self._enable(_make_stream())
        self.assertNotIn("$filter", stream.build_params({}))
        state = {"bookmarks": {"test_stream": {
            "last_key_value": "K4", "orderby_field": "Name"}}}
        self.assertNotIn("$filter", stream.build_params(state))
        stream.orderby_edm_type = "Edm.Guid"
        state["bookmarks"]["test_stream"]["orderby_field"] = "ObjectID"
        self.assertNotIn("$filter", stream.build_params(state))

    def test_out_of_order_records_disable_checkpointing(self):
        state = {}
        stream = self._stream(keys=("K3", "K4", "K1", "K2", "K5", "K6"))
        snapshots = self._sync(stream, state)
        # K4 was checkpointed, then K1 proved the order unreliable: the
        # checkpoint is withdrawn and no later page writes a new one.
        self.assertEqual(self._saved(snapshots[0])["last_key_value"], "K4")
        self.assertEqual(len(snapshots), 2)
        self.assertEqual(self._saved(snapshots[1]), {})

    def test_blank_or_non_string_key_disables_checkpointing(self):
        for bad in ("", None, 123, 1.5, True, ["K2"]):
            for keys in (("K1", bad, "K3", "K4"), (bad, "K2", "K3", "K4")):
                stream = self._stream(keys=keys)
                self.assertEqual(self._sync(stream, {}), [], repr(keys))

    def test_batched_children_flushed_before_checkpoint(self):
        parent, child = TestBatchedChildSync()._make_pair(_FakeChildServer())
        child._batch_verified = True
        self._enable(parent)
        parent.get_records = MagicMock(return_value=iter(
            self._records(["P1", "P2", "P3", "P4", "P5"])
        ))
        written, at_checkpoint = [], []

        def record_state(snapshot):
            at_checkpoint.append((
                self._saved(snapshot)["last_key_value"],
                sorted(r["ObjectID"] for s, r in written
                       if s == "child_stream"),
            ))

        with patch(_WR, side_effect=lambda s, r: written.append((s, r))), \
                patch(_WS, side_effect=record_state):
            parent.sync(state={}, transformer=self._transformer())
        # Children of P1 and P2 were queued when the first page ended.
        self.assertEqual(at_checkpoint, [
            ("P2", ["C1", "C2"]),
            ("P4", ["C1", "C2", "C3", "C4"]),
        ])
        self.assertEqual(
            sorted(r["ObjectID"] for s, r in written if s == "child_stream"),
            ["C1", "C2", "C3", "C4", "C5"],
        )


class _FilterServer:
    """Evaluates '<key> ge|lt|eq 'v'' filters over a list of key values.

    ``mode="equality"`` mimics the context-keyed code lists: every
    comparison operator behaves like 'eq'.
    """

    CLAUSE = re.compile(r"(\w+) (ge|lt|eq) '((?:[^']|'')*)'")

    _LEN = object()

    def __init__(self, keys, mode="real", fail=False, error=None,
                 probe_error=None, count=_LEN):
        self.keys = list(keys)
        self.mode = mode
        self.fail = fail
        # Raised on every request / only on the probe's '$top=1' requests.
        self.error = error
        self.probe_error = probe_error
        # Value for '__count': None omits it, otherwise sent as given.
        self.count = count
        self.calls = 0
        self.requests = []

    def _matches(self, key, op, value):
        if self.mode == "equality" or op == "eq":
            return key == value
        return key >= value if op == "ge" else key < value

    def __call__(self, path, params=None, headers=None):
        self.calls += 1
        self.requests.append(dict(params))
        if self.fail:
            raise SAPSalesServiceCloudBadRequestError("no")
        if self.error is not None:
            raise self.error
        if self.probe_error is not None and params["$top"] == 1:
            raise self.probe_error
        clauses = self.CLAUSE.findall(params.get("$filter", ""))
        rows = [
            {"ObjectID": key} for key in self.keys
            if all(self._matches(key, op, val.replace("''", "'"))
                   for _, op, val in clauses)
        ]
        if "$orderby" in params:
            rows.sort(key=lambda row: row["ObjectID"])
        skip = params.get("$skip", 0)
        data = {"results": rows[skip:skip + params["$top"]]}
        if self.count is self._LEN:
            data["__count"] = str(len(rows))
        elif self.count is not None:
            data["__count"] = self.count
        return {"d": data}


_KEYS = ["K1", "K2", "K3", "K4", "K5"]


class TestFullTableKeyComparisonProbe(unittest.TestCase):
    """Entities that treat 'ge' as equality must not be checkpointed."""

    _transformer = staticmethod(TestBatchedChildSync._transformer)

    def _stream(self, server, keys=("K1", "K2", "K3", "K4", "K5")):
        stream = TestFullTableCheckpoint._enable(_make_stream())
        stream._key_comparison_ok = None
        stream.client.get.side_effect = server
        stream.get_records = MagicMock(return_value=iter(
            TestFullTableCheckpoint._records(keys)
        ))
        return stream

    @parameterized.expand([
        ("real_comparison", lambda: _FilterServer(_KEYS), "K3", True),
        ("real_comparison_smallest_key", lambda: _FilterServer(_KEYS), "K1",
         True),
        ("equality_unequal_groups",
         lambda: _FilterServer(["A"] * 4 + ["B"] * 2, "equality"), "A", False),
        # ge and lt both return the same 3 rows and 3 + 3 equals the total,
        # so only the boundary-key sample can reject this backend.
        ("equality_two_equal_groups",
         lambda: _FilterServer(["A"] * 3 + ["B"] * 3, "equality"), "A", False),
        ("equality_checkpoint_key_missing",
         lambda: _FilterServer(["A"] * 3 + ["B"] * 3, "equality"), "C", False),
        ("count_unavailable", lambda: _FilterServer([]), "K2", False),
        ("request_fails", lambda: _FilterServer(_KEYS, fail=True), "K2",
         False),
        ("timeout",
         lambda: _FilterServer(_KEYS, error=Timeout("slow")), "K2", False),
        ("server_error",
         lambda: _FilterServer(
             _KEYS, error=SAPSalesServiceCloudInternalServerError("500")),
         "K2", False),
        ("count_missing", lambda: _FilterServer(_KEYS, count=None), "K2",
         False),
        ("count_non_numeric", lambda: _FilterServer(_KEYS, count="many"),
         "K2", False),
    ])
    def test_probe_result(self, _, make_server, value, expected):
        stream = self._stream(make_server())
        self.assertEqual(stream._first_key_comparison_works(value), expected)

    def test_probe_runs_once_per_stream(self):
        server = _FilterServer(_KEYS)
        stream = self._stream(server)
        stream._first_key_comparison_works("K2")
        stream._first_key_comparison_works("K4")
        self.assertEqual(server.calls, 3)

    def test_unsupported_stream_writes_no_checkpoint(self):
        stream = self._stream(_FilterServer(_KEYS, "equality"))
        snapshots = []
        with patch(_WR), patch(
            _WS, side_effect=lambda s: snapshots.append(copy.deepcopy(s))
        ):
            stream.sync(state={}, transformer=self._transformer())
        self.assertEqual(snapshots, [])

    def test_supported_stream_writes_checkpoints(self):
        stream = self._stream(_FilterServer(_KEYS))
        snapshots = []
        with patch(_WR), patch(
            _WS, side_effect=lambda s: snapshots.append(copy.deepcopy(s))
        ):
            stream.sync(state={}, transformer=self._transformer())
        self.assertEqual(len(snapshots), 2)

    def test_unsupported_stream_ignores_saved_checkpoint(self):
        stream = self._stream(_FilterServer(_KEYS, "equality"))
        state = {"bookmarks": {"test_stream": {
            "last_key_value": "K2", "orderby_field": "ObjectID"}}}
        seen = []
        stream.get_records.side_effect = lambda **kw: (
            seen.append(copy.deepcopy(kw["state"])) or iter([])
        )
        with patch(_WR), patch(_WS):
            stream.sync(state=state, transformer=self._transformer())
        self.assertEqual(seen, [{"bookmarks": {}}])
        self.assertNotIn("$filter", stream.build_params(seen[0]))


class TestFullTableProbeFailureFallback(unittest.TestCase):
    """A failing probe falls back to a full load instead of aborting."""

    _transformer = staticmethod(TestBatchedChildSync._transformer)
    KEYS = [f"K{i:02d}" for i in range(1, 10)]

    @parameterized.expand([
        ("timeout", lambda: Timeout("slow")),
        ("server_error",
         lambda: SAPSalesServiceCloudInternalServerError("500")),
    ])
    def test_probe_error_during_fresh_load(self, _, make_error):
        server = _FilterServer(self.KEYS, probe_error=make_error())
        emitted, _, checkpoints = TestFullTableResumeSync()._run(server, {})
        self.assertEqual(emitted, self.KEYS)
        self.assertEqual(checkpoints, [])

    @parameterized.expand([
        ("timeout", lambda: Timeout("slow")),
        ("count_missing", None),
    ])
    def test_probe_error_on_resume_reloads_and_clears(self, _, make_error):
        server = (
            _FilterServer(self.KEYS, probe_error=make_error())
            if make_error else _FilterServer(self.KEYS, count=None)
        )
        state = TestFullTableResumeSync._saved_state("K04")
        emitted, _, checkpoints = TestFullTableResumeSync()._run(
            server, state
        )
        self.assertEqual(emitted, self.KEYS)
        self.assertEqual(checkpoints, [])
        self.assertEqual(state, {"bookmarks": {}})


class TestFullTableCheckpointStateHandling(unittest.TestCase):
    """Saved state is validated, snapshots are isolated, loads clear it."""

    _transformer = staticmethod(TestBatchedChildSync._transformer)

    @staticmethod
    def _saved(snapshot, stream="test_stream"):
        return snapshot.get("bookmarks", {}).get(stream, {})

    def test_non_string_saved_key_is_ignored(self):
        stream = TestFullTableCheckpoint._enable(_make_stream())
        for bad in (123, 1.5, ["K1"], {"k": 1}, True, ""):
            state = {"bookmarks": {"test_stream": {
                "last_key_value": bad, "orderby_field": "ObjectID"}}}
            self.assertIsNone(stream._full_table_resume_value(state), bad)
            self.assertNotIn("$filter", stream.build_params(state), bad)

    def test_sync_falls_back_to_full_load_on_non_string_saved_key(self):
        stream = TestFullTableCheckpoint._enable(_make_stream())
        stream.client.get.side_effect = _FilterServer(_KEYS)
        stream.get_records = MagicMock(return_value=iter(
            TestFullTableCheckpoint._records(_KEYS)
        ))
        state = {"bookmarks": {"test_stream": {
            "last_key_value": 123, "orderby_field": "ObjectID"}}}
        written = []
        with patch(_WR, side_effect=lambda s, r: written.append(r)), \
                patch(_WS):
            stream.sync(state=state, transformer=self._transformer())
        self.assertEqual(len(written), 5)
        self.assertEqual(state, {"bookmarks": {}})

    def _parent_with_incremental_child(self):
        parent, child = TestBatchedChildSync()._make_pair(_FakeChildServer())
        child._batch_verified = True
        child.replication_method = "INCREMENTAL"
        child.replication_keys = ["ChangedOn"]
        TestFullTableCheckpoint._enable(parent)
        parent.get_records = MagicMock(return_value=iter(
            TestFullTableCheckpoint._records(["P1", "P2", "P3", "P4", "P5"])
        ))
        # The child's own bookmark advances in memory as batches finish.
        original = child.sync_parent_batch

        def advance_child_bookmark(st, tr, parents):
            original(st, tr, parents)
            st.setdefault("bookmarks", {}).setdefault(
                "child_stream", {})["ChangedOn"] = "2099-01-01T00:00:00Z"

        child.sync_parent_batch = advance_child_bookmark
        return parent, child

    def test_snapshot_excludes_descendant_bookmarks_advanced_in_memory(self):
        parent, _ = self._parent_with_incremental_child()
        state = {"bookmarks": {"child_stream": {
            "ChangedOn": "2020-03-01T00:00:00Z"}}}
        snapshots = []
        with patch(_WR), patch(
            _WS, side_effect=lambda s: snapshots.append(copy.deepcopy(s))
        ):
            parent.sync(state=state, transformer=self._transformer())
        self.assertEqual(len(snapshots), 2)
        for snapshot in snapshots:
            self.assertEqual(
                snapshot["bookmarks"]["child_stream"]["ChangedOn"],
                "2020-03-01T00:00:00Z",
            )
        self.assertEqual(
            [self._saved(s)["last_key_value"] for s in snapshots],
            ["P2", "P4"],
        )
        # The live state still carries the child's completed bookmark.
        self.assertEqual(
            state["bookmarks"]["child_stream"]["ChangedOn"],
            "2099-01-01T00:00:00Z",
        )

    def test_withdrawn_checkpoint_snapshot_excludes_descendant_bookmarks(self):
        parent, _ = self._parent_with_incremental_child()
        parent.get_records = MagicMock(return_value=iter(
            TestFullTableCheckpoint._records(["P1", "P2", "P3", "P0", "P5"])
        ))
        state = {"bookmarks": {"child_stream": {
            "ChangedOn": "2020-03-01T00:00:00Z"}}}
        snapshots = []
        with patch(_WR), patch(
            _WS, side_effect=lambda s: snapshots.append(copy.deepcopy(s))
        ):
            parent.sync(state=state, transformer=self._transformer())
        self.assertEqual(len(snapshots), 2)
        self.assertEqual(self._saved(snapshots[1]), {})
        self.assertEqual(
            snapshots[1]["bookmarks"]["child_stream"]["ChangedOn"],
            "2020-03-01T00:00:00Z",
        )

    def test_withdraw_also_clears_checkpoint_carried_in_state(self):
        stream = TestFullTableCheckpoint._enable(_make_stream())
        stream.client.get.side_effect = _FilterServer(_KEYS)
        stream.get_records = MagicMock(return_value=iter(
            TestFullTableCheckpoint._records(["K2", "K1", "K3"])
        ))
        state = {"bookmarks": {"test_stream": {
            "last_key_value": "K2", "orderby_field": "ObjectID"}}}
        snapshots = []
        with patch(_WR), patch(
            _WS, side_effect=lambda s: snapshots.append(copy.deepcopy(s))
        ):
            stream.sync(state=state, transformer=self._transformer())
        self.assertEqual(len(snapshots), 1)
        self.assertEqual(self._saved(snapshots[0]), {})

    def _ineligible_stream(self, tweak):
        stream = TestFullTableCheckpoint._enable(_make_stream())
        tweak(stream)
        stream.get_records = MagicMock(return_value=iter(
            TestFullTableCheckpoint._records(_KEYS)
        ))
        return stream

    def test_stale_checkpoint_cleared_after_fallback_load(self):
        def guid(s):
            s.orderby_edm_type = "Edm.Guid"

        def other_order(s):
            s.orderby_field = "Name"

        def to_incremental(s):
            s.replication_method = "INCREMENTAL"
            s.replication_keys = ["ChangedOn"]

        for tweak in (guid, other_order, to_incremental):
            state = {"bookmarks": {"other": {"k": "v"}, "test_stream": {
                "last_key_value": "K2", "orderby_field": "ObjectID"}}}
            stream = self._ineligible_stream(tweak)
            with patch(_WR), patch(_WS):
                stream.sync(state=state, transformer=self._transformer())
            self.assertNotIn(
                "last_key_value", state["bookmarks"].get("test_stream", {}),
                tweak.__name__,
            )
            self.assertEqual(state["bookmarks"]["other"], {"k": "v"})

    def test_unselected_stream_keeps_its_checkpoint(self):
        state = {"bookmarks": {"test_stream": {
            "last_key_value": "K2", "orderby_field": "ObjectID"}}}
        stream = TestFullTableCheckpoint._enable(
            _make_stream(selected=False)
        )
        stream.get_records = MagicMock(return_value=iter([]))
        with patch(_WR), patch(_WS):
            stream.sync(state=state, transformer=self._transformer())
        self.assertEqual(
            state["bookmarks"]["test_stream"]["last_key_value"], "K2"
        )


class TestFullTableResumeSync(unittest.TestCase):
    """sync() resuming from a saved checkpoint, using the real get_records."""

    _transformer = staticmethod(TestBatchedChildSync._transformer)
    KEYS = [f"K{i:02d}" for i in range(1, 10)]

    def _run(self, server, state):
        stream = TestFullTableCheckpoint._enable(_make_stream())
        stream._key_comparison_ok = None
        stream.client.get.side_effect = server
        emitted, live_keys, snapshots = [], [], []

        def record(_, rec):
            emitted.append(rec["ObjectID"])
            live_keys.append(
                state.get("bookmarks", {}).get("test_stream", {})
                .get("last_key_value")
            )

        with patch(_WR, side_effect=record), patch(
            _WS, side_effect=lambda st: snapshots.append(copy.deepcopy(st))
        ):
            stream.sync(state=state, transformer=self._transformer())
        checkpoints = [
            s["bookmarks"]["test_stream"]["last_key_value"]
            for s in snapshots
            if "last_key_value" in s.get("bookmarks", {}).get(
                "test_stream", {})
        ]
        return emitted, live_keys, checkpoints

    @staticmethod
    def _saved_state(key):
        return {"bookmarks": {"test_stream": {
            "last_key_value": key, "orderby_field": "ObjectID"}}}

    def test_resume_reads_only_remaining_keys_across_pages(self):
        server = _FilterServer(self.KEYS)
        state = self._saved_state("K04")
        emitted, live_keys, checkpoints = self._run(server, state)

        # K04 is read again (boundary), nothing before it is.
        self.assertEqual(emitted, ["K04", "K05", "K06", "K07", "K08", "K09"])
        # Probed with the saved value, then paged with the resume filter.
        filters = [r.get("$filter") for r in server.requests]
        self.assertIn("ObjectID lt 'K04'", filters)
        data_requests = [r for r in server.requests if r["$top"] == 2]
        self.assertEqual(
            [r["$filter"] for r in data_requests],
            ["ObjectID ge 'K04'"] * 4,
        )
        self.assertEqual([r["$skip"] for r in data_requests], [0, 2, 4, 6])
        self.assertTrue(all(r["$orderby"] == "ObjectID"
                            for r in data_requests))
        # New checkpoints continue from the resumed position.
        self.assertEqual(checkpoints, ["K05", "K07", "K09"])
        # The saved checkpoint is untouched until the stream completes...
        self.assertEqual(set(live_keys), {"K04"})
        # ...and removed afterwards.
        self.assertEqual(state, {"bookmarks": {}})

    def test_resume_with_failing_probe_reloads_everything(self):
        server = _FilterServer(self.KEYS, mode="equality")
        state = self._saved_state("K04")
        emitted, _, checkpoints = self._run(server, state)

        self.assertEqual(emitted, self.KEYS)
        data_requests = [r for r in server.requests if r["$top"] == 2]
        self.assertTrue(data_requests)
        self.assertTrue(all("$filter" not in r for r in data_requests))
        self.assertEqual(checkpoints, [])
        self.assertEqual(state, {"bookmarks": {}})

    def test_fresh_load_checkpoints_every_page_and_clears_at_the_end(self):
        server = _FilterServer(self.KEYS)
        state = {}
        emitted, _, checkpoints = self._run(server, state)

        self.assertEqual(emitted, self.KEYS)
        self.assertEqual(checkpoints, ["K02", "K04", "K06", "K08"])
        self.assertEqual(state, {})


class TestAndFilter(unittest.TestCase):

    def test_no_existing_filter_returns_the_clause(self):
        self.assertEqual(_and_filter(None, "Code ge 'K4'"), "Code ge 'K4'")
        self.assertEqual(_and_filter("", "Code ge 'K4'"), "Code ge 'K4'")

    def test_existing_filter_is_parenthesised(self):
        # Without the parentheses this would read 'A or (B and Code ge x)'.
        self.assertEqual(
            _and_filter("A eq 1 or B eq 2", "Code ge 'K4'"),
            "(A eq 1 or B eq 2) and Code ge 'K4'",
        )
