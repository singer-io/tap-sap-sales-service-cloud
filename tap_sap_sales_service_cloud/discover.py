"""discover.py — Run OData $metadata-based discovery for SAP C4C.

Discovery parses the OData ``$metadata`` document to build schemas, Singer
metadata, and stream definitions for every entity set.  No per-stream API
requests are made, so every entity set is emitted in the catalog.
"""

import singer
from singer.catalog import Catalog, CatalogEntry, Schema

from tap_sap_sales_service_cloud.metadata_discovery import \
    discover_dynamic_streams

LOGGER = singer.get_logger()


def discover(client=None) -> Catalog:
    """Run metadata-driven discovery and return a Singer Catalog.

    Parameters
    ----------
    client:
        An authenticated
        :class:`~tap_sap_sales_service_cloud.client.SAPSalesServiceCloudClient`
        instance.

    Returns
    -------
    singer.catalog.Catalog
        Catalog containing a CatalogEntry for every entity set exposed by
        the tenant's OData API.
    """
    LOGGER.info("Discovering entity sets from OData $metadata ...")
    schemas, field_metadata, stream_defs = discover_dynamic_streams(client)
    LOGGER.info("Discovered %d entity sets.", len(stream_defs))

    # Build Catalog entries.
    entries = []
    for stream_name, stream_def in stream_defs.items():
        schema = schemas.get(stream_name, {})
        mdata = field_metadata.get(stream_name, [])
        key_properties = stream_def.get("key_properties", [])

        entry = CatalogEntry(
            stream=stream_name,
            tap_stream_id=stream_name,
            key_properties=key_properties,
            schema=Schema.from_dict(schema),
            metadata=mdata
        )
        entries.append(entry)

    LOGGER.info(
        "Discovery complete: %d stream(s) in catalog.", len(entries)
    )
    return Catalog(entries)
