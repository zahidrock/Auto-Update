"""CDN Collector Module

This module contains the CDN Collector responsible for discovering and
collecting CDN (Content Delivery Network) provider information from
various sources.

The CDN Collector identifies CDN providers from stream URLs, DNS
records, and HTTP response headers, but does NOT treat CDN providers
as direct channel sources or playable stream sources.
"""

from ..base import SourceCollector, DiscoveryInterface

__all__ = [
    'CDNCollector',
]