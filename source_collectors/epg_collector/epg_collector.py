"""EPGCollector Implementation

This module implements the EPGCollector class responsible for
discovering and collecting sources from EPG (Electronic Program Guide) providers.

Sources collected include:
- XMLTV guides
- IPTV-org EPG
- Other public EPG sources

The collector provides program guide data including:
- Channel listings with program schedules
- Show names, descriptions, and categories
- Start/stop times for programs
- Episode information and series data
- Language and category metadata
"""

import asyncio
import aiohttp
import logging
from typing import List, Dict, Any, Optional
from pathlib import Path

from ..base import SourceCollector, DiscoveryInterface

# Configure logging
logger = logging.getLogger(__name__)

# EPG source providers
EPG_SOURCES = {
    "XMLTV": {
        "xmltv_url": "https://xmltv.org/dtd/define.php",
        "type": "epg",
        "timeout": 30,
    },
    "IPTV-org EPG": {
        "epg_url": "https://iptv-org.github.io/iptv/epg.xml",
        "type": "epg",
        "timeout": 30,
    },
}


class EPGCollector(SourceCollector):
    """Collector for EPG (Electronic Program Guide) sources.
    
    This collector discovers and collects EPG data from
    Electronic Program Guide providers such as XMLTV and IPTV-org.
    
    The collector provides program guide data including channel
    listings, program schedules, and programme metadata.
    """
    
    def __init__(self, name: str = "EPGCollector", config: Optional[Dict[str, Any]] = None):
        """Initialize the EPGCollector.
        
        Args:
            name: Collector name identifier
            config: Optional configuration dictionary including:
                - sources: List of EPG source names to query
                - timeout: Request timeout in seconds
                - xmltv_compatible: Whether to output XMLTV-compatible format
        """
        super().__init__(name, config)
        self.sources = config.get('sources', list(EPG_SOURCES.keys())) if config else list(EPG_SOURCES.keys())
        self.timeout = config.get('timeout', 30) if config else 30
        self.xmltv_compatible = config.get('xmltv_compatible', True) if config else True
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
        """Collect EPG sources from all configured providers.
        
        Fetches EPG data from each source and extracts programme
        information and channel data.
        
        Returns:
            List of source dictionaries containing EPG data
        """
        all_sources = []
        
        session = await self._get_session()
        
        for source_name in self.sources:
            if source_name not in EPG_SOURCES:
                logger.warning(f"Unknown EPG source: {source_name}")
                continue
            
            source_config = EPG_SOURCES[source_name]
            try:
                epg_sources = await self._fetch_epg_data(
                    source_name, source_config, session
                )
                all_sources.extend(epg_sources)
                logger.info(f"Collected EPG from {source_name}: {len(epg_sources)} entries")
            except Exception as e:
                logger.error(f"Error collecting EPG from {source_name}: {e}")
                self.collection_stats['collection_errors'] += 1
        
        await self._close_session()
        return all_sources
    
    async def _fetch_epg_data(
        self, 
        source_name: str, 
        source_config: Dict[str, Any], 
        session: aiohttp.ClientSession
    ) -> List[Dict[str, Any]]:
        """Fetch EPG data from a specific provider.
        
        Args:
            source_name: Name of the EPG source
            source_config: Configuration for this source
            session: aiohttp session for making requests
            
        Returns:
            List of EPG source dictionaries
        """
        sources = []
        
        if source_name == "XMLTV":
            sources = await self._fetch_xmltv_data(session)
        elif source_name == "IPTV-org EPG":
            sources = await self._fetch_iptv_org_epg(session)
        
        return sources
    
    async def _fetch_xmltv_data(self, session: aiohttp.ClientSession) -> List[Dict[str, Any]]:
        """Fetch XMLTV format EPG data.
        
        Returns:
            List of EPG entries in XMLTV format
        """
        sources = []
        # XMLTV is a format specification, not a direct API
        # This would typically read from an XMLTV file or guide
        logger.debug("XMLTV EPG collection - format reference only")
        return sources
    
    async def _fetch_iptv_org_epg(self, session: aiohttp.ClientSession) -> List[Dict[str, Any]]:
        """Fetch IPTV-org EPG data.
        
        Returns:
            List of EPG entries from IPTV-org
        """
        sources = []
        try:
            async with session.get("https://iptv-org.github.io/iptv/epg.xml") as response:
                if response.status == 200:
                    data = await response.text()
                    # Parse XMLTV format EPG data
                    epg_entries = self._parse_iptv_epg_xml(data)
                    sources.extend(epg_entries)
        except asyncio.TimeoutError:
            logger.warning("Timeout fetching IPTV-org EPG")
        except Exception as e:
            logger.error(f"Error fetching IPTV-org EPG: {e}")
        return sources
    
    def _parse_iptv_epg_xml(self, xml_data: str) -> List[Dict[str, Any]]:
        """Parse IPTV-org EPG XML data.
        
        Args:
            xml_data: Raw XML EPG data
            
        Returns:
            List of EPG entry dictionaries
        """
        sources = []
        try:
            import xml.etree.ElementTree as ET
            root = ET.fromstring(xml_data)
            
            # Parse channel and programme elements
            channels = root.findall('.//channel')
            for channel in channels[:10]:  # Limit per fetch
                channel_id = channel.get('id', '')
                channel_name = channel.get('name', '')
                
                programmes = channel.findall('.//programme')
                for programme in programmes[:3]:  # Limit per channel
                    start = programme.get('start', '')
                    stop = programme.get('stop', '')
                    title = programme.get('title', '')
                    desc = programme.get('desc', '')
                    
                    source = {
                        'name': f"EPG_{channel_name}_{title}",
                        'url': '',
                        'source': 'IPTV-org EPG',
                        'type': 'epg',
                        'channel_name': channel_name,
                        'channel_id': channel_id,
                        'programme_title': title,
                        'programme_description': desc,
                        'start_time': start,
                        'stop_time': stop,
                    }
                    sources.append(source)
        except Exception as e:
            logger.error(f"Error parsing IPTV-org EPG XML: {e}")
        return sources
    
    async def validate_source(self, source: Dict[str, Any]) -> bool:
        """Validate an EPG source.
        
        Validates that the source has valid EPG data structure.
        
        Args:
            source: Source dictionary to validate
            
        Returns:
            True if the source is valid
        """
        source_type = source.get('type', '')
        if source_type != 'epg':
            return False
        
        # EPG source must have type 'epg'
        # Additional validation based on available data
        name = source.get('name', '')
        if not name:
            return False
        
        # Source with valid EPG type and name is valid
        return True
    
    async def run(self) -> List[Dict[str, Any]]:
        """Run the EPG collector.
        
        Returns:
            List of validated EPG sources
        """
        logger.info(f"Starting EPGCollector {self.name} with {len(self.sources)} sources")
        
        self.discovered_sources = await self.collect_sources()
        
        # Validate sources
        self.validated_sources = []
        for source in self.discovered_sources:
            is_valid = await self.validate_source(source)
            if is_valid:
                self.validated_sources.append(source)
        
        stats = self.get_stats()
        logger.info(f"EPGCollector complete: {stats['valid_sources']} valid out of {stats['total_collected']} total")
        
        return self.validated_sources
    
    def get_stats(self) -> Dict[str, Any]:
        """Get EPG collector statistics."""
        return {
            'collector_name': self.name,
            'sources_configured': len(self.sources),
            'total_collected': self.collection_stats.get('total_collected', 0),
            'valid_sources': self.collection_stats.get('valid_sources', 0),
        }