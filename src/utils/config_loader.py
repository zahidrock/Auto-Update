from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict

import yaml


def load_config(path: str) -> Dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


@dataclass(frozen=True)
class AppConfig:
    raw: Dict[str, Any]

    @property
    def scrapers(self) -> Dict[str, Any]:
        return (self.raw.get("scrapers") or {})

    @property
    def health_check(self) -> Dict[str, Any]:
        return (self.raw.get("health_check") or {})

    @property
    def optimization(self) -> Dict[str, Any]:
        return (self.raw.get("optimization") or {})

    @property
    def playlist(self) -> Dict[str, Any]:
        return (self.raw.get("playlist") or {})

    @property
    def logging(self) -> Dict[str, Any]:
        return (self.raw.get("logging") or {})


def get_app_config(path: str) -> AppConfig:
    return AppConfig(raw=load_config(path))
