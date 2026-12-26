"""Source Collectors for IPTV Source Discovery System

This module contains all source collectors organized by category.
Each collector is responsible for discovering sources from a specific
category (OTT, CDN, IPTV Repository, etc.).
"""

from .base import SourceCollector

__all__ = [
    'SourceCollector',
    'OTTCollector',
    'CDNCollector', 
    'IPTVRepositoryCollector',
    'CodeRepositoryCollector',
    'PlaylistDirectoryCollector',
    'PasteFileCollector',
    'StreamingInfrastructureCollector',
    'ChannelDatabaseCollector',
    'EPGCollector',
    'SatelliteDatabaseCollector',
    'ISPBDIXCollector',
    'SearchEngineCollector',
    'OpenMediaCatalogCollector',
]