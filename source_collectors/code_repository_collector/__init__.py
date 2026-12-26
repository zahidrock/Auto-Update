"""Code Repository Collector Module

This module contains the Code Repository Collector responsible for discovering
and collecting sources from code hosting platforms such as GitHub, GitLab,
Codeberg, Bitbucket, and SourceForge.
"""

from ..base import SourceCollector, DiscoveryInterface

__all__ = [
    'CodeRepositoryCollector',
]