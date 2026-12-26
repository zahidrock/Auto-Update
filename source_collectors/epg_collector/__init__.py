"""EPG Collector Module

This module contains the EPG Collector responsible for discovering
and collecting sources from EPG (Electronic Program Guide) providers
such as XMLTV and IPTV-org EPG.
"""

from ..base import SourceCollector, DiscoveryInterface

__all__ = [
    'EPGCollector',
]