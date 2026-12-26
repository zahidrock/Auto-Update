"""ISP/BDIX Collector Module

This module contains the ISP/BDIX Collector responsible for discovering
and collecting sources from ISP and BDIX (Bangla Desh Internet Exchange)
IPTV catalogs and public playlist sources.
"""

from ..base import SourceCollector, DiscoveryInterface

__all__ = [
    'ISPBDIXCollector',
]