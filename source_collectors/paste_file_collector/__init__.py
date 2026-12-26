"""Paste File Collector Module

This module contains the Paste File Collector responsible for discovering
and collecting sources from public paste file services such as Pastebin,
Rentry, paste.rs, and other public file sharing platforms.
"""

from ..base import SourceCollector, DiscoveryInterface

__all__ = [
    'PasteFileCollector',
]