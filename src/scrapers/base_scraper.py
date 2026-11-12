from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Dict, List

class BaseScraper(ABC):
    def __init__(self, source_name: str, config: Dict):
        self.source_name = source_name
        self.config = config
        self.channels: List[Dict] = []

    @abstractmethod
    def scrape(self) -> List[Dict]:
        pass
