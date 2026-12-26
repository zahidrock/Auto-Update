"""Streaming Infrastructure Collector Module

This module contains the Streaming Infrastructure Collector responsible for
discovering and collecting sources from streaming infrastructure providers
such as AWS Elemental, Wowza, Flussonic, and other streaming servers.
"""

from ..base import SourceCollector, DiscoveryInterface

__all__ = [
    'StreamingInfrastructureCollector',
]