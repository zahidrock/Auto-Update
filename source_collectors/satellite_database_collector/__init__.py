"""Satellite Database Collector Module

This module contains the Satellite Database Collector responsible for discovering
and collecting sources from satellite database providers such as LyngSat,
KingOfSat, FlySat, and SatBeams.
"""

from ..base import SourceCollector, DiscoveryInterface

__all__ = [
    'SatelliteDatabaseCollector',
]