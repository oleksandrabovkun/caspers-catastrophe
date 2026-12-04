"""Read required app settings from the bundle's gitignored ``.env`` file.

``.env`` sits next to ``databricks.yml``. ``databricks bundle deploy`` syncs it
to the workspace with the rest of the bundle, so the initializer notebooks read
it from ``<bundle root>/.env``. No bundle variable, job parameter, or CLI flag.
"""

from __future__ import annotations

from pathlib import Path
from typing import Optional

CARTO_KEY_NAME = "CARTO_BASEMAP_KEY"


def read_dotenv(path: Path) -> dict[str, str]:
    """Parse simple ``KEY=value`` lines. Ignores blanks and ``#`` comments."""
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export "):].lstrip()
        key, _, value = line.partition("=")
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        values[key.strip()] = value
    return values


def require_carto_key(bundle_root: Optional[Path] = None) -> str:
    """Return the CARTO basemap key from ``.env`` or raise with fix steps.

    ``bundle_root`` defaults to the parent of ``utils/`` (the bundle root).
    """
    root = bundle_root or Path(__file__).resolve().parent.parent
    key = read_dotenv(root / ".env").get(CARTO_KEY_NAME, "").strip()
    if not key:
        raise RuntimeError(
            f"{CARTO_KEY_NAME} is missing. Create a .env file next to "
            f"databricks.yml containing {CARTO_KEY_NAME}=<your CARTO basemap key> "
            "(see .env.example), then run `databricks bundle deploy` again "
            "so the file syncs to the workspace."
        )
    return key
