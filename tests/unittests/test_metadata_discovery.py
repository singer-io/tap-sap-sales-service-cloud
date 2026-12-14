"""Unit tests for tap_sap_sales_service_cloud.metadata_discovery."""

import unittest
import xml.etree.ElementTree as ET
from unittest import mock

from singer import metadata

from tap_sap_sales_service_cloud.metadata_discovery import (
    KNOWN_PARENT_OVERRIDES, MDATA_NS, REPLICATION_KEY_CANDIDATES, _find_child,
    _find_children, _get_sap_attrib, _is_filterable, _to_snake_case,
    _dedup_case_insensitive_properties, discover_dynamic_streams)


class _FakeResponse:
    def __init__(self, text):
        self.text = text


class _FakeClient:
    def __init__(self, metadata_xml):
        self.base_url = "https://example.crm.ondemand.com"
        self.odata_path = "/sap/c4c/odata/v1/c4codataapi"
        self._metadata_xml = metadata_xml

    def get_auth_header(self):
        return "Basic dGVzdDp0ZXN0"

    def request_raw(self, method, endpoint, headers=None):
        self.last_request = {
            "method": method,
            "endpoint": endpoint,
            "headers": headers or {},
        }
        return _FakeResponse(self._metadata_xml)


class TestToSnakeCase(unittest.TestCase):
    """Tests for _to_snake_case helper."""

    def test_pascal_to_snake(self):
        self.assertEqual(
            _to_snake_case("AccountCollection"), "account_collection"
        )

    def test_camel_to_snake(self):
        self.assertEqual(
            _to_snake_case("serviceRequest"), "service_request"
        )

    def test_all_caps_acronym(self):
        self.assertEqual(
            _to_snake_case("CRMOpportunity"), "crm_opportunity"
        )

    def test_already_snake(self):
        self.assertEqual(
            _to_snake_case("already_snake"), "already_snake"
        )

    def test_single_word(self):
        self.assertEqual(_to_snake_case("Lead"), "lead")


class TestFindChildrenHelpers(unittest.TestCase):
    """Tests for _find_child / _find_children XML helpers."""

    def _make_root(self, xml_string):
        return ET.fromstring(xml_string)

    def test_find_children_by_local_name(self):
        root = self._make_root(
            "<Root><Child name='a'/><Child name='b'/><Other/></Root>"
        )
        children = _find_children(root, "Child")
        self.assertEqual(len(children), 2)

    def test_find_child_returns_first(self):
        root = self._make_root(
            "<Root><Child name='a'/><Child name='b'/></Root>"
        )
        child = _find_child(root, "Child")
        self.assertIsNotNone(child)
        self.assertEqual(child.attrib["name"], "a")

    def test_find_child_returns_none_when_missing(self):
        root = self._make_root("<Root/>")
        self.assertIsNone(_find_child(root, "Missing"))

    def test_find_children_with_namespace(self):
        root = self._make_root(
            "<Root xmlns:m='http://example.com'>"
            "<m:Child/><m:Child/></Root>"
        )
        children = _find_children(root, "Child")
        self.assertEqual(len(children), 2)


class TestGetSapAttrib(unittest.TestCase):
    """Tests for _get_sap_attrib namespace-aware attribute lookup."""

    _SAP_NS = "http://www.sap.com/Protocols/SAPData"

    def _make_prop(self, attrib_dict):
        elem = ET.Element("Property")
        elem.attrib.update(attrib_dict)
        return elem

    def test_canonical_namespace(self):
        prop = self._make_prop(
            {f"{{{self._SAP_NS}}}filterable": "false"}
        )
        self.assertEqual(_get_sap_attrib(prop, "filterable"), "false")

    def test_returns_none_when_absent(self):
        prop = self._make_prop({})
        self.assertIsNone(_get_sap_attrib(prop, "filterable"))


class TestIsFilterable(unittest.TestCase):
    """Tests for _is_filterable helper."""

    _SAP_NS = "http://www.sap.com/Protocols/SAPData"

    def _make_prop(self, filterable_value=None):
        elem = ET.Element("Property")
        if filterable_value is not None:
            elem.attrib[
                f"{{{self._SAP_NS}}}filterable"
            ] = filterable_value
        return elem

    def test_default_is_filterable(self):
        self.assertTrue(_is_filterable(self._make_prop()))

    def test_explicit_true(self):
        self.assertTrue(_is_filterable(self._make_prop("true")))

    def test_explicit_false(self):
        self.assertFalse(_is_filterable(self._make_prop("false")))


class TestReplicationKeyCandidates(unittest.TestCase):
    """Verify that expected replication key names are present."""

    def test_changed_on_is_candidate(self):
        self.assertIn("ChangedOn", REPLICATION_KEY_CANDIDATES)

    def test_change_date_time_is_candidate(self):
        self.assertIn("ChangeDateTime", REPLICATION_KEY_CANDIDATES)

    def test_last_modified_on_is_candidate(self):
        self.assertIn("LastModifiedOn", REPLICATION_KEY_CANDIDATES)

    def test_entity_last_changed_on_is_candidate(self):
        self.assertIn("EntityLastChangedOn", REPLICATION_KEY_CANDIDATES)

    def test_last_changed_on_is_candidate(self):
        self.assertIn("LastChangedOn", REPLICATION_KEY_CANDIDATES)

    def test_last_updated_on_is_candidate(self):
        self.assertIn("LastUpdatedOn", REPLICATION_KEY_CANDIDATES)

    def test_candidates_are_ordered_list(self):
        self.assertIsInstance(REPLICATION_KEY_CANDIDATES, list)
        self.assertGreater(len(REPLICATION_KEY_CANDIDATES), 0)

    def test_primary_candidates_precede_secondary(self):
        """EntityLastChangedOn must come before ChangedOn in priority."""
        idx_primary = REPLICATION_KEY_CANDIDATES.index("ChangedOn")
        idx_secondary = REPLICATION_KEY_CANDIDATES.index(
            "EntityLastChangedOn"
        )
        self.assertLess(idx_secondary, idx_primary)


class TestParentChildDiscovery(unittest.TestCase):
    """Verify parent-child relationship discovery from EDMX metadata."""

    def _discover(self, metadata_xml):
        client = _FakeClient(metadata_xml)
        return discover_dynamic_streams(client)

    def test_referential_constraint_relationship_discovered(self):
        metadata_xml = """
        <Edmx>
          <DataServices>
            <Schema Namespace="TestModel"
                    xmlns:sap="http://www.sap.com/Protocols/SAPData">
              <EntityType Name="Account">
                <Key><PropertyRef Name="ID" /></Key>
                <Property Name="ID" Type="Edm.String"
                          sap:filterable="true" />
              </EntityType>
              <EntityType Name="Address">
                <Key><PropertyRef Name="AddressID" /></Key>
                <Property Name="AddressID" Type="Edm.String"
                          sap:filterable="true" />
                <Property Name="AccountID" Type="Edm.String"
                          sap:filterable="true" />
                <NavigationProperty Name="AccountNav"
                    Relationship="TestModel.Account_Address"
                    FromRole="Address" ToRole="Account" />
              </EntityType>
              <Association Name="Account_Address">
                <End Role="Account" Type="TestModel.Account"
                     Multiplicity="1" />
                <End Role="Address" Type="TestModel.Address"
                     Multiplicity="*" />
                <ReferentialConstraint>
                  <Principal Role="Account">
                    <PropertyRef Name="ID" />
                  </Principal>
                  <Dependent Role="Address">
                    <PropertyRef Name="AccountID" />
                  </Dependent>
                </ReferentialConstraint>
              </Association>
              <EntityContainer Name="DefaultContainer">
                <EntitySet
                    Name="AccountCollection"
                    EntityType="TestModel.Account" />
                <EntitySet
                    Name="AddressCollection"
                    EntityType="TestModel.Address" />
              </EntityContainer>
            </Schema>
          </DataServices>
        </Edmx>
        """

        schemas, field_metadata, stream_defs = self._discover(metadata_xml)

        child_def = stream_defs["address_collection"]
        self.assertEqual(child_def["parent_stream"], "account_collection")
        self.assertEqual(child_def["parent_filter_field"], "AccountID")
        self.assertEqual(child_def["parent_key_field"], "ID")
        self.assertEqual(
            child_def["relationship_name"],
            "TestModel.Account_Address",
        )
        self.assertEqual(
            child_def["relationship_inference"],
            "referential_constraint",
        )
        self.assertIn(
            "__parent_account_collection_ID",
            schemas["address_collection"]["properties"],
        )

        root_metadata = metadata.to_map(
            field_metadata["address_collection"]
        ).get((), {})
        self.assertEqual(
            root_metadata[f"{MDATA_NS}.parent-stream"],
            "account_collection",
        )
        self.assertEqual(
            root_metadata[f"{MDATA_NS}.parent-filter-field"],
            "AccountID",
        )
        self.assertEqual(
            root_metadata[f"{MDATA_NS}.parent-key-field"],
            "ID",
        )

    def test_multiplicity_heuristic_relationship_discovered(self):
        metadata_xml = """
        <Edmx>
          <DataServices>
            <Schema Namespace="TestModel"
                    xmlns:sap="http://www.sap.com/Protocols/SAPData">
              <EntityType Name="Opportunity">
                <Key><PropertyRef Name="ObjectID" /></Key>
                <Property Name="ObjectID" Type="Edm.String"
                          sap:filterable="true" />
              </EntityType>
              <EntityType Name="OpportunityItem">
                <Key><PropertyRef Name="ItemID" /></Key>
                <Property Name="ItemID" Type="Edm.String"
                          sap:filterable="true" />
                <Property Name="OpportunityObjectID"
                          Type="Edm.String"
                          sap:filterable="true" />
                <NavigationProperty Name="Opportunity"
                    Relationship="TestModel.Opportunity_Item"
                    FromRole="OpportunityItem"
                    ToRole="Opportunity" />
              </EntityType>
              <Association Name="Opportunity_Item">
                <End Role="Opportunity"
                     Type="TestModel.Opportunity"
                     Multiplicity="1" />
                <End Role="OpportunityItem"
                     Type="TestModel.OpportunityItem"
                     Multiplicity="*" />
              </Association>
              <EntityContainer Name="DefaultContainer">
                <EntitySet
                    Name="OpportunityCollection"
                    EntityType="TestModel.Opportunity" />
                <EntitySet
                    Name="OpportunityItemCollection"
                    EntityType="TestModel.OpportunityItem" />
              </EntityContainer>
            </Schema>
          </DataServices>
        </Edmx>
        """

        _schemas, _field_metadata, stream_defs = self._discover(metadata_xml)

        child_def = stream_defs["opportunity_item_collection"]
        self.assertEqual(
            child_def["parent_stream"],
            "opportunity_collection",
        )
        self.assertEqual(
            child_def["parent_filter_field"],
            "OpportunityObjectID",
        )
        self.assertEqual(child_def["parent_key_field"], "ObjectID")
        self.assertEqual(
            child_def["relationship_name"],
            "TestModel.Opportunity_Item",
        )
        self.assertEqual(
            child_def["relationship_inference"],
            "multiplicity_heuristic",
        )

    @mock.patch.dict(
        KNOWN_PARENT_OVERRIDES,
        {
            "opportunity_item_collection": {
                "parent-stream": "opportunity_collection",
                "parent-filter-field": "OpportunityID",
                "parent-key-field": "ObjectID",
            }
        },
        clear=True,
    )
    def test_manual_parent_override_applied(self):
        metadata_xml = """
        <Edmx>
          <DataServices>
            <Schema Namespace="TestModel"
                    xmlns:sap="http://www.sap.com/Protocols/SAPData">
              <EntityType Name="Opportunity">
                <Key><PropertyRef Name="ObjectID" /></Key>
                <Property Name="ObjectID" Type="Edm.String"
                          sap:filterable="true" />
              </EntityType>
              <EntityType Name="OpportunityItem">
                <Key><PropertyRef Name="ItemID" /></Key>
                <Property Name="ItemID" Type="Edm.String"
                          sap:filterable="true" />
                <Property Name="OpportunityID" Type="Edm.String"
                          sap:filterable="true" />
              </EntityType>
              <EntityContainer Name="DefaultContainer">
                <EntitySet
                    Name="OpportunityCollection"
                    EntityType="TestModel.Opportunity" />
                <EntitySet
                    Name="OpportunityItemCollection"
                    EntityType="TestModel.OpportunityItem" />
              </EntityContainer>
            </Schema>
          </DataServices>
        </Edmx>
        """

        schemas, field_metadata, stream_defs = self._discover(metadata_xml)

        child_def = stream_defs["opportunity_item_collection"]
        self.assertEqual(
            child_def["parent_stream"],
            "opportunity_collection",
        )
        self.assertEqual(child_def["parent_filter_field"], "OpportunityID")
        self.assertEqual(child_def["parent_key_field"], "ObjectID")
        self.assertIsNone(child_def["relationship_name"])
        self.assertEqual(
            child_def["relationship_inference"],
            "manual_override",
        )
        self.assertIn(
            "__parent_opportunity_collection_ObjectID",
            schemas["opportunity_item_collection"]["properties"],
        )

        root_metadata = metadata.to_map(
            field_metadata["opportunity_item_collection"]
        ).get((), {})
        self.assertEqual(
            root_metadata["parent-tap-stream-id"],
            "opportunity_collection",
        )

    def test_entity_last_changed_on_used_as_replication_key(self):
        """EntityLastChangedOn is picked when no primary candidate exists.

        Simulates a has-entity (e.g. CorporateAccountHasContactPerson)
        that carries EntityLastChangedOn but none of the primary
        candidates (ChangedOn, ChangeDateTime, …).
        """
        metadata_xml = """
        <Edmx>
          <DataServices>
            <Schema Namespace="TestModel"
                    xmlns:sap="http://www.sap.com/Protocols/SAPData">
              <EntityType Name="AccountHasContact">
                <Key><PropertyRef Name="ObjectID" /></Key>
                <Property Name="ObjectID" Type="Edm.String"
                          sap:filterable="true" />
                <Property Name="AccountID" Type="Edm.String"
                          sap:filterable="true" />
                <Property Name="EntityLastChangedOn"
                          Type="Edm.DateTime"
                          sap:filterable="true" />
              </EntityType>
              <EntityContainer Name="DefaultContainer">
                <EntitySet
                    Name="AccountHasContactCollection"
                    EntityType="TestModel.AccountHasContact" />
              </EntityContainer>
            </Schema>
          </DataServices>
        </Edmx>
        """
        _schemas, _fmeta, stream_defs = self._discover(metadata_xml)
        stream = stream_defs["account_has_contact_collection"]
        self.assertEqual(stream["replication_method"], "INCREMENTAL")
        self.assertEqual(
            stream["replication_keys"],
            ["EntityLastChangedOn"],
        )


class TestSyntheticReplicationKeyConversion(unittest.TestCase):
    """FULL_TABLE child of an INCREMENTAL parent gets converted to
    INCREMENTAL with a synthesized parent-derived replication key."""

    def _discover(self, metadata_xml):
        client = _FakeClient(metadata_xml)
        return discover_dynamic_streams(client)

    _METADATA_XML = """
    <Edmx>
      <DataServices>
        <Schema Namespace="TestModel"
                xmlns:sap="http://www.sap.com/Protocols/SAPData">
          <EntityType Name="Account">
            <Key><PropertyRef Name="ID" /></Key>
            <Property Name="ID" Type="Edm.String"
                      sap:filterable="true" />
            <Property Name="ChangedOn" Type="Edm.DateTime"
                      sap:filterable="true" />
          </EntityType>
          <EntityType Name="Address">
            <Key><PropertyRef Name="AddressID" /></Key>
            <Property Name="AddressID" Type="Edm.String"
                      sap:filterable="true" />
            <Property Name="AccountID" Type="Edm.String"
                      sap:filterable="true" />
            <NavigationProperty Name="AccountNav"
                Relationship="TestModel.Account_Address"
                FromRole="Address" ToRole="Account" />
          </EntityType>
          <Association Name="Account_Address">
            <End Role="Account" Type="TestModel.Account"
                 Multiplicity="1" />
            <End Role="Address" Type="TestModel.Address"
                 Multiplicity="*" />
            <ReferentialConstraint>
              <Principal Role="Account">
                <PropertyRef Name="ID" />
              </Principal>
              <Dependent Role="Address">
                <PropertyRef Name="AccountID" />
              </Dependent>
            </ReferentialConstraint>
          </Association>
          <EntityContainer Name="DefaultContainer">
            <EntitySet
                Name="AccountCollection"
                EntityType="TestModel.Account" />
            <EntitySet
                Name="AddressCollection"
                EntityType="TestModel.Address" />
          </EntityContainer>
        </Schema>
      </DataServices>
    </Edmx>
    """

    def test_parent_incremental_child_full_table_is_converted(self):
        schemas, field_metadata, stream_defs = self._discover(
            self._METADATA_XML
        )

        parent_def = stream_defs["account_collection"]
        self.assertEqual(parent_def["replication_method"], "INCREMENTAL")
        self.assertEqual(parent_def["replication_keys"], ["ChangedOn"])

        child_def = stream_defs["address_collection"]
        self.assertEqual(child_def["replication_method"], "INCREMENTAL")
        self.assertEqual(
            child_def["replication_keys"],
            ["account_collection_ChangedOn"],
        )

    def test_synthetic_key_added_to_schema(self):
        schemas, _field_metadata, _stream_defs = self._discover(
            self._METADATA_XML
        )
        self.assertIn(
            "account_collection_ChangedOn",
            schemas["address_collection"]["properties"],
        )

    def test_synthetic_key_metadata_written(self):
        _schemas, field_metadata, _stream_defs = self._discover(
            self._METADATA_XML
        )
        root_metadata = metadata.to_map(
            field_metadata["address_collection"]
        ).get((), {})
        # 'replication-method' is non-discoverable and must never be
        # written; only 'forced-replication-method' is read by DynamicStream.
        self.assertEqual(
            root_metadata["forced-replication-method"], "INCREMENTAL"
        )
        self.assertNotIn("replication-method", root_metadata)
        self.assertEqual(
            root_metadata["valid-replication-keys"],
            ["account_collection_ChangedOn"],
        )
        self.assertTrue(
            root_metadata[f"{MDATA_NS}.synthetic-replication-key"]
        )
        self.assertEqual(
            root_metadata[f"{MDATA_NS}.parent-replication-key"],
            "ChangedOn",
        )
        field_meta = metadata.to_map(
            field_metadata["address_collection"]
        ).get(("properties", "account_collection_ChangedOn"), {})
        self.assertEqual(field_meta["inclusion"], "automatic")

    def test_full_table_child_of_full_table_parent_is_untouched(self):
        metadata_xml = """
        <Edmx>
          <DataServices>
            <Schema Namespace="TestModel"
                    xmlns:sap="http://www.sap.com/Protocols/SAPData">
              <EntityType Name="Account">
                <Key><PropertyRef Name="ID" /></Key>
                <Property Name="ID" Type="Edm.String"
                          sap:filterable="true" />
              </EntityType>
              <EntityType Name="Address">
                <Key><PropertyRef Name="AddressID" /></Key>
                <Property Name="AddressID" Type="Edm.String"
                          sap:filterable="true" />
                <Property Name="AccountID" Type="Edm.String"
                          sap:filterable="true" />
                <NavigationProperty Name="AccountNav"
                    Relationship="TestModel.Account_Address"
                    FromRole="Address" ToRole="Account" />
              </EntityType>
              <Association Name="Account_Address">
                <End Role="Account" Type="TestModel.Account"
                     Multiplicity="1" />
                <End Role="Address" Type="TestModel.Address"
                     Multiplicity="*" />
                <ReferentialConstraint>
                  <Principal Role="Account">
                    <PropertyRef Name="ID" />
                  </Principal>
                  <Dependent Role="Address">
                    <PropertyRef Name="AccountID" />
                  </Dependent>
                </ReferentialConstraint>
              </Association>
              <EntityContainer Name="DefaultContainer">
                <EntitySet
                    Name="AccountCollection"
                    EntityType="TestModel.Account" />
                <EntitySet
                    Name="AddressCollection"
                    EntityType="TestModel.Address" />
              </EntityContainer>
            </Schema>
          </DataServices>
        </Edmx>
        """
        _schemas, _field_metadata, stream_defs = self._discover(metadata_xml)

        self.assertEqual(
            stream_defs["account_collection"]["replication_method"],
            "FULL_TABLE",
        )
        child_def = stream_defs["address_collection"]
        self.assertEqual(child_def["replication_method"], "FULL_TABLE")
        self.assertEqual(child_def["replication_keys"], [])

    def test_multi_level_cascade_is_converted(self):
        """Grandchild (FULL_TABLE) whose immediate parent (FULL_TABLE) is
        itself only converted in this same pass must also be converted,
        using the now-synthetic replication key of its immediate parent."""
        metadata_xml = """
        <Edmx>
          <DataServices>
            <Schema Namespace="TestModel"
                    xmlns:sap="http://www.sap.com/Protocols/SAPData">
              <EntityType Name="Account">
                <Key><PropertyRef Name="ID" /></Key>
                <Property Name="ID" Type="Edm.String"
                          sap:filterable="true" />
                <Property Name="ChangedOn" Type="Edm.DateTime"
                          sap:filterable="true" />
              </EntityType>
              <EntityType Name="Address">
                <Key><PropertyRef Name="AddressID" /></Key>
                <Property Name="AddressID" Type="Edm.String"
                          sap:filterable="true" />
                <Property Name="AccountID" Type="Edm.String"
                          sap:filterable="true" />
                <NavigationProperty Name="AccountNav"
                    Relationship="TestModel.Account_Address"
                    FromRole="Address" ToRole="Account" />
              </EntityType>
              <EntityType Name="AddressDetail">
                <Key><PropertyRef Name="DetailID" /></Key>
                <Property Name="DetailID" Type="Edm.String"
                          sap:filterable="true" />
                <Property Name="AddressID" Type="Edm.String"
                          sap:filterable="true" />
                <NavigationProperty Name="AddressNav"
                    Relationship="TestModel.Address_AddressDetail"
                    FromRole="AddressDetail" ToRole="Address" />
              </EntityType>
              <Association Name="Account_Address">
                <End Role="Account" Type="TestModel.Account"
                     Multiplicity="1" />
                <End Role="Address" Type="TestModel.Address"
                     Multiplicity="*" />
                <ReferentialConstraint>
                  <Principal Role="Account">
                    <PropertyRef Name="ID" />
                  </Principal>
                  <Dependent Role="Address">
                    <PropertyRef Name="AccountID" />
                  </Dependent>
                </ReferentialConstraint>
              </Association>
              <Association Name="Address_AddressDetail">
                <End Role="Address" Type="TestModel.Address"
                     Multiplicity="1" />
                <End Role="AddressDetail" Type="TestModel.AddressDetail"
                     Multiplicity="*" />
                <ReferentialConstraint>
                  <Principal Role="Address">
                    <PropertyRef Name="AddressID" />
                  </Principal>
                  <Dependent Role="AddressDetail">
                    <PropertyRef Name="AddressID" />
                  </Dependent>
                </ReferentialConstraint>
              </Association>
              <EntityContainer Name="DefaultContainer">
                <EntitySet
                    Name="AccountCollection"
                    EntityType="TestModel.Account" />
                <EntitySet
                    Name="AddressCollection"
                    EntityType="TestModel.Address" />
                <EntitySet
                    Name="AddressDetailCollection"
                    EntityType="TestModel.AddressDetail" />
              </EntityContainer>
            </Schema>
          </DataServices>
        </Edmx>
        """
        schemas, field_metadata, stream_defs = self._discover(metadata_xml)

        child_def = stream_defs["address_collection"]
        self.assertEqual(child_def["replication_method"], "INCREMENTAL")
        self.assertEqual(
            child_def["replication_keys"], ["account_collection_ChangedOn"]
        )

        grandchild_def = stream_defs["address_detail_collection"]
        self.assertEqual(grandchild_def["replication_method"], "INCREMENTAL")
        synthetic_key = "address_collection_account_collection_ChangedOn"
        self.assertEqual(grandchild_def["replication_keys"], [synthetic_key])
        self.assertIn(
            synthetic_key,
            schemas["address_detail_collection"]["properties"],
        )

        root_metadata = metadata.to_map(
            field_metadata["address_detail_collection"]
        ).get((), {})
        self.assertEqual(
            root_metadata["forced-replication-method"], "INCREMENTAL"
        )
        self.assertEqual(
            root_metadata[f"{MDATA_NS}.parent-replication-key"],
            "account_collection_ChangedOn",
        )


# ---------------------------------------------------------------------------
# _dedup_case_insensitive_properties
# ---------------------------------------------------------------------------

class TestDedupCaseInsensitiveProperties(unittest.TestCase):
    """Unit tests for the case-duplicate property deduplication helper."""

    def _run(self, prop_names):
        """Build minimal tracking structures from *prop_names* and run dedup.

        Returns (properties, filterable_props, sortable_props,
                 prop_edm_types, key_names) after deduplication.
        """
        properties = {n: {"type": ["string", "null"]} for n in prop_names}
        filterable_props = set(prop_names)
        sortable_props = set(prop_names)
        prop_edm_types = {n: "Edm.String" for n in prop_names}
        key_names = list(prop_names)

        _dedup_case_insensitive_properties(
            "TestEntity",
            properties,
            filterable_props,
            sortable_props,
            prop_edm_types,
            key_names,
        )
        return properties, filterable_props, sortable_props, prop_edm_types, key_names

    # -- basic dedup --------------------------------------------------------

    def test_no_duplicates_unchanged(self):
        """Uniquely-cased properties must survive untouched."""
        props, _, _, _, _ = self._run(["ObjectID", "LanguageCode", "Name"])
        self.assertEqual(set(props), {"ObjectID", "LanguageCode", "Name"})

    def test_pascal_case_kept_over_lower(self):
        """PascalCase 'LanguageCode' must win over 'languageCode'."""
        props, _, _, _, _ = self._run(["languageCode", "LanguageCode"])
        self.assertIn("LanguageCode", props)
        self.assertNotIn("languageCode", props)

    def test_pascal_case_kept_when_seen_second(self):
        """PascalCase must be preferred even if it appears after the lower-case variant."""
        props, _, _, _, _ = self._run(["languagecode", "LanguageCode"])
        self.assertIn("LanguageCode", props)
        self.assertNotIn("languagecode", props)

    def test_first_seen_kept_when_no_pascal(self):
        """When neither variant starts with a lower letter, the upper-first
        variant is preferred (isupper() check on first character).
        'LANGUAGECODE' starts with an upper letter so it beats 'languagecode'.
        """
        props, _, _, _, _ = self._run(["languagecode", "LANGUAGECODE"])
        self.assertIn("LANGUAGECODE", props)
        self.assertNotIn("languagecode", props)

    def test_exact_duplicates_deduped_to_one(self):
        """Only one entry must survive when two names share the same lower form."""
        props, _, _, _, _ = self._run(["LanguageCode", "languageCode"])
        self.assertEqual(len(props), 1)

    # -- auxiliary structure consistency ------------------------------------

    def test_filterable_props_updated(self):
        """Dropped property must be removed from filterable_props."""
        _, filterable, _, _, _ = self._run(["languageCode", "LanguageCode"])
        self.assertIn("LanguageCode", filterable)
        self.assertNotIn("languageCode", filterable)

    def test_sortable_props_updated(self):
        """Dropped property must be removed from sortable_props."""
        _, _, sortable, _, _ = self._run(["languageCode", "LanguageCode"])
        self.assertIn("LanguageCode", sortable)
        self.assertNotIn("languageCode", sortable)

    def test_prop_edm_types_updated(self):
        """Dropped property must be removed from prop_edm_types."""
        _, _, _, edm_types, _ = self._run(["languageCode", "LanguageCode"])
        self.assertIn("LanguageCode", edm_types)
        self.assertNotIn("languageCode", edm_types)

    def test_key_names_updated(self):
        """Dropped property must be removed from key_names."""
        _, _, _, _, key_names = self._run(["languageCode", "LanguageCode"])
        self.assertIn("LanguageCode", key_names)
        self.assertNotIn("languageCode", key_names)

    # -- multi-duplicate groups ---------------------------------------------

    def test_multiple_duplicate_groups(self):
        """Two independent duplicate groups must each be resolved."""
        props, _, _, _, _ = self._run(
            ["languageCode", "LanguageCode", "objectid", "ObjectID"]
        )
        self.assertIn("LanguageCode", props)
        self.assertIn("ObjectID", props)
        self.assertNotIn("languageCode", props)
        self.assertNotIn("objectid", props)

    # -- integration via discover_dynamic_streams ---------------------------

    def test_discover_deduplicates_case_variant_in_schema(self):
        """discover_dynamic_streams must drop languageCode and keep LanguageCode."""
        metadata_xml = """
        <Edmx>
          <DataServices>
            <Schema Namespace="TestModel"
                    xmlns:sap="http://www.sap.com/Protocols/SAPData">
              <EntityType Name="MemoActivityText">
                <Key><PropertyRef Name="ObjectID" /></Key>
                <Property Name="ObjectID" Type="Edm.String"
                          sap:filterable="true" />
                <Property Name="LanguageCode" Type="Edm.String"
                          sap:filterable="true" />
                <Property Name="languageCode" Type="Edm.String"
                          sap:filterable="true" />
                <Property Name="TextContent" Type="Edm.String"
                          sap:filterable="false" />
              </EntityType>
              <EntityContainer Name="DefaultContainer">
                <EntitySet
                    Name="MemoActivityTextCollection"
                    EntityType="TestModel.MemoActivityText" />
              </EntityContainer>
            </Schema>
          </DataServices>
        </Edmx>
        """
        client = _FakeClient(metadata_xml)
        schemas, _, _ = discover_dynamic_streams(client)

        schema_props = schemas["memo_activity_text_collection"]["properties"]
        self.assertIn("LanguageCode", schema_props)
        self.assertNotIn("languageCode", schema_props)
        # Unrelated fields must be unaffected.
        self.assertIn("ObjectID", schema_props)
        self.assertIn("TextContent", schema_props)


class TestOrderbyEdmTypeMetadata(unittest.TestCase):
    """FULL_TABLE streams record the Edm type of their $orderby field."""

    _METADATA_XML = """
    <Edmx>
      <DataServices>
        <Schema Namespace="TestModel"
                xmlns:sap="http://www.sap.com/Protocols/SAPData">
          <EntityType Name="Color">
            <Key><PropertyRef Name="Code" /></Key>
            <Property Name="Code" Type="Edm.String" sap:filterable="true" />
          </EntityType>
          <EntityType Name="Widget">
            <Key><PropertyRef Name="Id" /></Key>
            <Property Name="Id" Type="Edm.Guid" sap:filterable="true" />
          </EntityType>
          <EntityType Name="Account">
            <Key><PropertyRef Name="ID" /></Key>
            <Property Name="ID" Type="Edm.String" sap:filterable="true" />
            <Property Name="ChangedOn" Type="Edm.DateTime"
                      sap:filterable="true" />
          </EntityType>
          <EntityContainer Name="DefaultContainer">
            <EntitySet Name="ColorCollection" EntityType="TestModel.Color" />
            <EntitySet Name="WidgetCollection"
                       EntityType="TestModel.Widget" />
            <EntitySet Name="AccountCollection"
                       EntityType="TestModel.Account" />
          </EntityContainer>
        </Schema>
      </DataServices>
    </Edmx>
    """

    def _root_metadata(self, stream):
        _schemas, field_metadata, _defs = discover_dynamic_streams(
            _FakeClient(self._METADATA_XML)
        )
        return metadata.to_map(field_metadata[stream]).get((), {})

    def test_full_table_records_orderby_edm_type(self):
        self.assertEqual(
            self._root_metadata("color_collection")[
                f"{MDATA_NS}.orderby-edm-type"],
            "Edm.String",
        )
        self.assertEqual(
            self._root_metadata("widget_collection")[
                f"{MDATA_NS}.orderby-edm-type"],
            "Edm.Guid",
        )

    def test_incremental_stream_does_not_record_it(self):
        self.assertNotIn(
            f"{MDATA_NS}.orderby-edm-type",
            self._root_metadata("account_collection"),
        )
