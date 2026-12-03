"""tap_sap_sales_service_cloud — Singer tap for SAP Sales and Service Cloud.

Entry point and CLI dispatch.
"""

import json
import sys

import singer

from tap_sap_sales_service_cloud.client import SAPSalesServiceCloudClient
from tap_sap_sales_service_cloud.discover import discover
from tap_sap_sales_service_cloud.probe_control import (mark_probe_completed,
                                                       should_skip_probe)
from tap_sap_sales_service_cloud.sync import sync

LOGGER = singer.get_logger()

# Minimum required configuration keys.
REQUIRED_CONFIG_KEYS = ["api_server", "start_date",
                        "username", "password"]


def do_discover(
    client: SAPSalesServiceCloudClient, config_path: str = None
) -> None:
    """Run discovery mode and emit the catalog to stdout.

    The probe is skipped when ``skip_probe`` is true in the config; after a
    probed discovery, ``skip_probe: true`` is written back to the config file.
    """
    LOGGER.info("Starting discover")
    skip_probe = should_skip_probe(client.config)
    catalog = discover(client, skip_probe=skip_probe)
    json.dump(catalog.to_dict(), sys.stdout, indent=2)
    if not skip_probe and config_path:
        mark_probe_completed(client.config, config_path)
    LOGGER.info("Finished discover")


@singer.utils.handle_top_exception(LOGGER)
def main() -> None:
    """Tap entry point: parse args then dispatch to discover or sync."""
    parsed_args = singer.utils.parse_args(REQUIRED_CONFIG_KEYS)
    config = parsed_args.config

    with SAPSalesServiceCloudClient(config) as client:
        state = {}
        if parsed_args.state:
            state = parsed_args.state

        if parsed_args.discover:
            do_discover(client, parsed_args.config_path)
        elif parsed_args.catalog:
            sync(
                client=client,
                config=config,
                catalog=parsed_args.catalog,
                state=state,
            )


if __name__ == "__main__":
    main()
