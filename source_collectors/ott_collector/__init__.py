"""OTT Collector Module

This module contains the OTT Collector responsible for discovering and
collecting sources from various OTT (Over-The-Top) streaming platforms.

The OTT Collector manages multiple OTT platform sources under a single
collector framework, following the ONE SOURCE GROUP = ONE MAIN COLLECTOR
= MULTIPLE SOURCE ADAPTERS architecture principle.
"""

from ..base import SourceCollector, DiscoveryInterface

# Initialize discovery interface
discovery_interface = DiscoveryInterface()

# OTT Platform sources as defined in the architecture
OTT_PLATFORMS = [
    "AynaOTT",
    "JagoBD", 
    "Toffee",
    "Bioscope+",
    "AKASH GO",
    "DeeptoPlay",
    "Bongo",
    "Chorki",
    "JioHotstar",
    "ZEE5",
    "SonyLIV",
    "Airtel Xstream Play",
    "Tata Play Binge",
    "Sun NXT",
    "Aha",
    "Hoichoi",
    "Plex",
    "Pluto TV",
    "Tubi",
    "Xumo",
    "Roku Channel",
    "Samsung TV Plus",
    "DistroTV"
]

__all__ = [
    'OTTCollector',
    'discovery_interface',
    'OTT_PLATFORMS'
]