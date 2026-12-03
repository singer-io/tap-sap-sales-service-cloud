"""probe_control.py — Skip the discovery probe after it has run once.

The system-managed, mutable config property ``skip_probe`` controls this:
missing or ``false`` runs the probe; ``true`` skips it.  After a discovery
that ran the probe, ``skip_probe: true`` is written back to the config file.

"""

import json

import singer

LOGGER = singer.get_logger()

SKIP_PROBE_KEY = "skip_probe"


def should_skip_probe(config: dict) -> bool:
    """Return ``True`` only when ``skip_probe`` is explicitly true."""
    return str(config.get(SKIP_PROBE_KEY, False)).strip().lower() == "true"


def mark_probe_completed(config: dict, config_path: str) -> None:
    """Write ``skip_probe: true`` to the config file and in memory."""
    config[SKIP_PROBE_KEY] = True
    try:
        with open(config_path, encoding="utf-8") as file:
            file_config = json.load(file)

        file_config[SKIP_PROBE_KEY] = True

        with open(config_path, "w", encoding="utf-8") as file:
            json.dump(file_config, file, indent=2)
    except OSError as exc:
        # Not fatal: the next discovery just probes again.
        LOGGER.warning("Could not persist '%s': %s", SKIP_PROBE_KEY, exc)
