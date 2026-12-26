"""Open Media Catalog Collector Module

This module contains the Open Media Catalog Collector responsible for discovering
and collecting sources from open media repositories such as Internet Archive,
Wikimedia Commons, Europeana, and Library of Congress.
"""

from ..base import SourceCollector, DiscoveryInterface

__all__ = [
    'OpenMediaCatalogCollector',
]