"""Channel Database Collector Module

This module contains the Channel Database Collector responsible for discovering
and collecting sources from channel database providers such as IPTV-org Database,
TVmaze, TMDB, and Wikidata.
"""

from ..base import SourceCollector, DiscoveryInterface

__all__ = [
    'ChannelDatabaseCollector',
]