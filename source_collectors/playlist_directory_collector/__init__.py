"""Playlist Directory Collector Module

This module contains the Playlist Directory Collector responsible for discovering
and collecting sources from public M3U/M3U8 playlist directories and indexes.
"""

from ..base import SourceCollector, DiscoveryInterface

__all__ = [
    'PlaylistDirectoryCollector',
]