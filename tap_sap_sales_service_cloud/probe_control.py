"""probe_control.py — Skip the discovery probe after it has run once.

The system-managed, mutable config property ``skip_probe`` controls this:
missing or ``false`` runs the probe; ``true`` skips it.  After a discovery
that ran the probe, ``skip_probe: true`` is written back to the config file.

"""

import json
import os
import shutil
import tempfile

import singer

LOGGER = singer.get_logger()

SKIP_PROBE_KEY = "skip_probe"


def should_skip_probe(config: dict) -> bool:
    """Return ``True`` only when ``skip_probe`` is explicitly true."""
    return str(config.get(SKIP_PROBE_KEY, False)).strip().lower() == "true"


def mark_probe_completed(config: dict, config_path: str) -> None:
    """Write ``skip_probe: true`` to the config file and in memory.

    The file is replaced atomically so a failed write cannot corrupt the
    original config.
    """
    config[SKIP_PROBE_KEY] = True
    tmp_path = None
    try:
        with open(config_path, encoding="utf-8") as file:
            file_config = json.load(file)

        file_config[SKIP_PROBE_KEY] = True

        fd, tmp_path = tempfile.mkstemp(
            dir=os.path.dirname(os.path.abspath(config_path)), suffix=".tmp"
        )
        with os.fdopen(fd, "w", encoding="utf-8") as file:
            json.dump(file_config, file, indent=2)
        shutil.copymode(config_path, tmp_path)
        os.replace(tmp_path, config_path)
        tmp_path = None
    except (OSError, ValueError) as exc:
        # Not fatal: the next discovery just probes again.
        LOGGER.warning("Could not persist '%s': %s", SKIP_PROBE_KEY, exc)
    finally:
        if tmp_path and os.path.exists(tmp_path):
            os.remove(tmp_path)
