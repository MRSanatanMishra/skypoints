"""Configuration loaders for country normalization and source schemas."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any


PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = PROJECT_ROOT / "configs"


@dataclass(frozen=True)
class CountryInfo:
    """Normalized country metadata and target table mapping."""

    raw_code: str
    iso3: str
    country_name: str
    target_table: str


def load_country_mapping(config_path: Path | None = None) -> dict[str, CountryInfo]:
    """Load canonical country code mappings keyed by uppercase raw code."""
    path = config_path or (CONFIG_DIR / "country_mapping.json")
    data = json.loads(path.read_text(encoding="utf-8"))
    raw_map: dict[str, dict[str, str]] = data["country_normalization"]
    return {
        code.strip().upper(): CountryInfo(
            raw_code=code.strip().upper(),
            iso3=entry["iso3"],
            country_name=entry["country_name"],
            target_table=entry["target_table"],
        )
        for code, entry in raw_map.items()
    }


def load_schemas(config_path: Path | None = None) -> dict[str, Any]:
    """Load source schema definitions from configs/schemas.json."""
    path = config_path or (CONFIG_DIR / "schemas.json")
    return json.loads(path.read_text(encoding="utf-8"))
