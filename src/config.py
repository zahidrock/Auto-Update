"""Configuration loader."""

import os
from pathlib import Path
from typing import Any, Dict, Optional
import yaml


_CONFIG_CACHE: Optional[Dict[str, Any]] = None


def get_project_root() -> Path:
    """Return project root directory."""
    return Path(__file__).resolve().parent.parent


def load_config() -> Dict[str, Any]:
    """Load configuration from config.yaml."""
    global _CONFIG_CACHE
    if _CONFIG_CACHE is not None:
        return _CONFIG_CACHE

    config_path = get_project_root() / "config.yaml"
    if not config_path.exists():
        return {}

    with open(config_path, "r", encoding="utf-8") as f:
        _CONFIG_CACHE = yaml.safe_load(f) or {}

    return _CONFIG_CACHE


def get_setting(key: str, default: Any = None) -> Any:
    """Get a specific setting value."""
    config = load_config()
    settings = config.get("settings", {})
    return settings.get(key, default)
