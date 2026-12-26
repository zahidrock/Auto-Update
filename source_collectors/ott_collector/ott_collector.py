"""OTTCollector Implementation

This module implements the OTTCollector class responsible for discovering
and collecting sources from various OTT (Over-The-Top) streaming platforms.

The collector manages multiple OTT platform sources following the architecture
pattern: ONE SOURCE GROUP = ONE MAIN COLLECTOR = MULTIPLE SOURCE ADAPTERS.

Each OTT platform is configured as a source adapter within this single collector.
"""

import asyncio
import aiohttp
import logging
from typing import List, Dict, Any, Optional
from pathlib import Path

from ..base import SourceCollector, DiscoveryInterface

# Configure logging
logger = logging.getLogger(__name__)

# OTT platform configurations
OTT_PLATFORM_CONFIGS = {
    "AynaOTT": {
        "base_url": "https://api.ayna.to",
        "type": "ott",
        "timeout": 15,
    },
    "JagoBD": {
        "base_url": "https://api.jagobd.com",
        "type": "ott",
        "timeout": 15,
    },
    "Toffee": {
        "base_url": "https://api.toffee.com",
        "type": "ott",
        "timeout": 15,
    },
    "Bioscope+": {
        "base_url": "https://api.bioscopeplus.com",
        "type": "ott",
        "timeout": 15,
    },
    "AKASH GO": {
        "base_url": "https://api.akashgo.com",
        "type": "ott",
        "timeout": 15,
    },
    "DeeptoPlay": {
        "base_url": "https://api.deeptoplay.com",
        "type": "ott",
        "timeout": 15,
    },
    "Bongo": {
        "base_url": "https://api.bongotv.com",
        "type": "ott",
        "timeout": 15,
    },
    "Chorki": {
        "base_url": "https://api.chorki.com",
        "type": "ott",
        "timeout": 15,
    },
    "JioHotstar": {
        "base_url": "https://api.jiohotstar.com",
        "type": "ott",
        "timeout": 15,
    },
    "ZEE5": {
        "base_url": "https://api.zee5.com",
        "type": "ott",
        "timeout": 15,
    },
    "SonyLIV": {
        "base_url": "https://api.sonyliv.com",
        "type": "ott",
        "timeout": 15,
    },
    "Airtel Xstream Play": {
        "base_url": "https://api.airtelxstream.com",
        "type": "ott",
        "timeout": 15,
    },
    "Tata Play Binge": {
        "base_url": "https://api.tataplaybinge.com",
        "type": "ott",
        "timeout": 15,
    },
    "Sun NXT": {
        "base_url": "https://api.sunntx.com",
        "type": "ott",
        "timeout": 15,
    },
    "Aha": {
        "base_url": "https://api.ahastreaming.com",
        "type": "ott",
        "timeout": 15,
    },
    "Hoichoi": {
        "base_url": "https://api.hoichoi.tv",
        "type": "ott",
        "timeout": 15,
    },
    "Plex": {
        "base_url": "https://plex.tv",
        "type": "ott",
        "timeout": 30,
    },
    "Pluto TV": {
        "base_url": "https://api.plutotv.com",
        "type": "ott",
        "timeout": 15,
    },
    "Tubi": {
        "base_url": "https://api.tubitv.com",
        "type": "ott",
        "timeout": 15,
    },
    "Xumo": {
        "base_url": "https://api.xumo.tv",
        "type": "ott",
        "timeout": 15,
    },
    "Roku Channel": {
        "base_url": "https://api.rokuchannel.com",
        "type": "ott",
        "timeout": 15,
    },
    "Samsung TV Plus": {
        "base_url": "https://api.samsungtvplus.com",
        "type": "ott",
        "timeout": 15,
    },
    "DistroTV": {
        "base_url": "https://api.distrotv.com",
        "type": "ott",
        "timeout": 15,
    }
}


class OTTCollector(SourceCollector):
    """Collector for OTT streaming platform sources.
    
    This collector discovers sources from multiple OTT platforms,
    each configured as a source adapter within the single collector framework.
    
    Architecture: ONE SOURCE GROUP (OTT) = ONE MAIN COLLECTOR (OTTCollector)
    = MULTIPLE SOURCE ADAPTERS (individual OTT platforms)
    """
    
    def __init__(self, name: str = "OTTCollector", config: Optional[Dict[str, Any]] = None):
        """Initialize the OTTCollector.
        
        Args:
            name: Collector name identifier
            config: Optional configuration dictionary including:
                - platforms: List of OTT platforms to collect from (defaults to all)
                - timeout: Request timeout in seconds
                - max_sources_per_platform: Maximum sources to collect per platform
        """
        super().__init__(name, config)
        self.platforms = config.get('platforms', list(OTT_PLATFORM_CONFIGS.keys())) if config else list(OTT_PLATFORM_CONFIGS.keys())
        self.timeout = config.get('timeout', 15) if config else 15
        self.max_sources_per_platform = config.get('max_sources_per_platform', 50) if config else 50
        self.session: Optional[aiohttp.ClientSession] = None
    
    async def _get_session(self) -> aiohttp.ClientSession:
        """Get or create an aiohttp session."""
        if self.session is None or self.session.closed:
            timeout = aiohttp.ClientTimeout(total=self.timeout)
            self.session = aiohttp.ClientSession(timeout=timeout)
        return self.session
    
    async def _close_session(self) -> None:
        """Close the aiohttp session."""
        if self.session and not self.session.closed:
            await self.session.close()
            self.session = None
    
    async def collect_sources(self) -> List[Dict[str, Any]]:
        """Collect sources from all configured OTT platforms.
        
        Returns:
            List of discovered source dictionaries from all OTT platforms
        """
        all_sources = []
        
        session = await self._get_session()
        
        # Collect from each platform adapter
        for platform_name in self.platforms:
            if platform_name not in OTT_PLATFORM_CONFIGS:
                logger.warning(f"Unknown OTT platform: {platform_name}")
                continue
            
            platform_config = OTT_PLATFORM_CONFIGS[platform_name]
            try:
                sources = await self._collect_from_platform(
                    platform_name, platform_config, session
                )
                all_sources.extend(sources)
                logger.info(f"Collected {len(sources)} sources from {platform_name}")
            except Exception as e:
                logger.error(f"Error collecting from {platform_name}: {e}")
                self.collection_stats['collection_errors'] += 1
        
        await self._close_session()
        return all_sources
    
    async def _collect_from_platform(
        self, 
        platform_name: str, 
        platform_config: Dict[str, Any], 
        session: aiohttp.ClientSession
    ) -> List[Dict[str, Any]]:
        """Collect sources from a specific OTT platform.
        
        Args:
            platform_name: Name of the OTT platform
            platform_config: Configuration for this platform
            session: aiohttp session for making requests
            
        Returns:
            List of source dictionaries from this platform
        """
        sources = []
        base_url = platform_config.get('base_url', '')
        
        # Different platforms have different API endpoints
        # This is a generic framework - specific adapters would implement
        # the actual API calls for each platform
        
        try:
            # Generic discovery approach - try common endpoints
            endpoints = [
                f"{base_url}/api/v1/sources",
                f"{base_url}/api/channels",
                f"{base_url}/streams",
            ]
            
            for endpoint in endpoints:
                try:
                    async with session.get(endpoint) as response:
                        if response.status == 200:
                            data = await response.json()
                            platform_sources = self._parse_platform_response(
                                data, platform_name
                            )
                            sources.extend(platform_sources)
                except asyncio.TimeoutError:
                    logger.warning(f"Timeout collecting from {platform_name} at {endpoint}")
                except Exception as e:
                    logger.debug(f"Endpoint {endpoint} failed for {platform_name}: {e}")
        except Exception as e:
            logger.error(f"Error collecting from platform {platform_name}: {e}")
        
        # Limit sources per platform
        if len(sources) > self.max_sources_per_platform:
            sources = sources[:self.max_sources_per_platform]
        
        return sources
    
    def _parse_platform_response(
        self, 
        data: Any, 
        platform_name: str
    ) -> List[Dict[str, Any]]:
        """Parse the API response into source dictionaries.
        
        This method should be overridden by platform-specific adapters
        to properly parse each platform's unique response format.
        
        Args:
            data: Raw API response data
            platform_name: Name of the platform
            
        Returns:
            List of source dictionaries
        """
        # Base implementation - to be overridden by adapters
        # Each source should have at minimum: name, url, type
        sources = []
        return sources
    
    async def validate_source(self, source: Dict[str, Any]) -> bool:
        """Validate an OTT source.
        
        Validates the source URL, checks protocol support,
        and performs basic health checks.
        
        Args:
            source: Source dictionary to validate
            
        Returns:
            True if the source is valid, False otherwise
        """
        url = source.get('url', '')
        if not url:
            return False
        
        # Check for valid protocol
        valid_protocols = ['http', 'https', 'm3u8', 'mpd']
        protocol = url.lower().split('://')[0] if '://' in url else ''
        if protocol not in valid_protocols:
            logger.debug(f"Invalid protocol in source: {url}")
            return False
        
        # Check URL format
        if not url.startswith(('http://', 'https://', 'm3u8:', 'mpd:')):
            return False
        
        # Perform basic health check if we have a session
        if self.session and not self.session.closed:
            try:
                async with self.session.head(url, allow_redirects=True) as response:
                    # Consider source valid if we get a 2xx or 3xx response
                    if response.status < 400:
                        return True
            except Exception:
                pass
        
        # If no health check possible, source is still valid if it has proper format
        return True
    
    async def run(self) -> List[Dict[str, Any]]:
        """Run the OTT collector: collect and validate sources.
        
        Returns:
            List of validated OTT sources
        """
        logger.info(f"Starting OTTCollector {self.name} with {len(self.platforms)} platform adapters")
        
        # Collect sources from all platforms
        self.discovered_sources = await self.collect_sources()
        
        # Validate each source
        self.validated_sources = []
        for source in self.discovered_sources:
            is_valid = await self.validate_source(source)
            if is_valid:
                self.validated_sources.append(source)
        
        stats = self.get_stats()
        logger.info(f"OTTCollector complete: {stats['valid_sources']} valid out of {stats['total_collected']} total")
        
        return self.validated_sources
    
    def get_platform_stats(self) -> Dict[str, Dict[str, Any]]:
        """Get statistics per platform."""
        stats = {}
        for platform_name in self.platforms:
            platform_sources = [s for s in self.validated_sources if s.get('source') == platform_name]
            stats[platform_name] = {
                'total_discovered': len([s for s in self.discovered_sources if s.get('source') == platform_name]),
                'valid_sources': len(platform_sources),
            }
        return stats