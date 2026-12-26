"""IPTV Repository Collector Module

This module contains the IPTV Repository Collector responsible for discovering
and collecting sources from public IPTV repository sources such as IPTV-org,
Free-TV, BDIX IPTV, and other public playlist repositories.
"""

from ..base import SourceCollector, DiscoveryInterface

__all__ = [
    'IPTVRepositoryCollector',
]