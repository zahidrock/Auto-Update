"""Search Engine Collector Module

This module contains the Search Engine Collector responsible for discovering
and collecting sources from search engines such as Google, Bing, Brave,
DuckDuckGo, Mojeek, and Yandex.
"""

from ..base import SourceCollector, DiscoveryInterface

__all__ = [
    'SearchEngineCollector',
]