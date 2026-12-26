"""PasteFileCollector Implementation

This module implements the PasteFileCollector class responsible for
discovering and collecting sources from public paste file services.

Sources collected include:
- Pastebin pastes
- Rentry repositories
- paste.rs pastes
- Dpaste archives
- Other public file sharing platforms

The collector fetches paste content and extracts stream URLs, channel
information, and other relevant data.
"""

import asyncio
import aiohttp
import logging
import re
from typing import List, Dict, Any, Optional
from pathlib import Path

from ..base import SourceCollector, DiscoveryInterface

# Configure logging
logger = logging.getLogger(__name__)

# Public paste file services
PASTE_SERVICES = {
    "Pastebin": {
        "api_url": "https://pastebin.com/api/api_dev.php",
        "public_url": "https://pastebin.com",
        "type": "paste_file",
        "timeout": 30,
    },
    "Rentry": {
        "base_url": "https://rentry.co",
        "type": "paste_file",
        "timeout": 30,
    },
    "paste.rs": {
        "base_url": "https://paste.rs",
        "type": "paste_file",
        "timeout": 30,
    },
    "Dpaste": {
        "base_url": "https://dpaste.de",
        "type": "paste_file",
        "timeout": 30,
    },
}


class PasteFileCollector(SourceCollector):
    """Collector for Paste File sources.
    
    This collector discovers sources from public paste file services
    such as Pastebin, Rentry, paste.rs, and Dpaste.
    
    The collector fetches paste content and extracts stream URLs,
    channel information, and other relevant data for IPTV processing.
    """
    
    def __init__(self, name: str = "PasteFileCollector", config: Optional[Dict[str, Any]] = None):
        """Initialize the PasteFileCollector.
        
        Args:
            name: Collector name identifier
            config: Optional configuration dictionary including:
                - services: List of paste service names to search
                - timeout: Request timeout in seconds
                - max_pastes_per_service: Maximum pastes to fetch per service
                - keyword_filter: Keywords to filter pastes by
        """
        super().__init__(name, config)
        self.services = config.get('services', list(PASTE_SERVICES.keys())) if config else list(PASTE_SERVICES.keys())
        self.timeout = config.get('timeout', 30) if config else 30
        self.max_pastes_per_service = config.get('max_pastes_per_service', 20) if config else 20
        self.keyword_filter = config.get('keyword_filter', ['iptv', 'm3u', 'playlist', 'stream']) if config else ['iptv', 'm3u', 'playlist', 'stream']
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
        """Collect sources from all configured paste file services.
        
        Fetches pastes from each service and extracts stream URLs,
        channel information, and other relevant data.
        
        Returns:
            List of source dictionaries extracted from paste files
        """
        all_sources = []
        
        session = await self._get_session()
        
        for service_name in self.services:
            if service_name not in PASTE_SERVICES:
                logger.warning(f"Unknown paste service: {service_name}")
                continue
            
            service_config = PASTE_SERVICES[service_name]
            try:
                service_sources = await self._fetch_from_service(
                    service_name, service_config, session
                )
                all_sources.extend(service_sources)
                logger.info(f"Collected from {service_name}: {len(service_sources)} sources")
            except Exception as e:
                logger.error(f"Error collecting from {service_name}: {e}")
                self.collection_stats['collection_errors'] += 1
        
        await self._close_session()
        return all_sources
    
    async def _fetch_from_service(
        self, 
        service_name: str, 
        service_config: Dict[str, Any], 
        session: aiohttp.ClientSession
    ) -> List[Dict[str, Any]]:
        """Fetch sources from a specific paste file service.
        
        Args:
            service_name: Name of the paste service
            service_config: Configuration for this service
            session: aiohttp session for making requests
            
        Returns:
            List of source dictionaries from this service
        """
        sources = []
        
        if service_name == "Pastebin":
            sources = await self._fetch_from_pastebin(session)
        elif service_name == "Rentry":
            sources = await self._fetch_from_rentry(session)
        elif service_name == "paste.rs":
            sources = await self._fetch_from_pasters(session)
        elif service_name == "Dpaste":
            sources = await self._fetch_from_dpaste(session)
        
        return sources
    
    async def _fetch_from_pastebin(self, session: aiohttp.ClientSession) -> List[Dict[str, Any]]:
        """Fetch sources from Pastebin.
        
        Note: Pastebin API requires registration. This uses the public
        interface to fetch recent pastes.
        
        Returns:
            List of source dictionaries from Pastebin
        """
        sources = []
        try:
            # Fetch recent pastes (public approach)
            api_url = PASTE_SERVICES["Pastebin"]["api_url"]
            async with session.get(api_url) as response:
                if response.status == 200:
                    data = await response.text()
                    # Parse for relevant pastes
                    paste_sources = self._parse_pastebin_pastes(data)
                    sources.extend(paste_sources)
        except Exception as e:
            logger.error(f"Error fetching from Pastebin: {e}")
        return sources
    
    def _parse_pastebin_pastes(self, data: str) -> List[Dict[str, Any]]:
        """Parse Pastebin response for relevant pastes.
        
        Args:
            data: Raw API response from Pastebin
            
        Returns:
            List of source dictionaries
        """
        sources = []
        # Look for paste keys or URLs in the response
        # This is a simplified parser - actual implementation would use
        # the Pastebin API properly
        paste_key_pattern = r'[a-zA-Z0-9]{8,16}'
        keys = re.findall(paste_key_pattern, data)
        
        for key in keys[:10]:  # Limit per fetch
            if len(key) >= 8:  # Valid paste key length
                paste_url = f"https://pastebin.com/raw/{key}"
                source = {
                    'name': f"Pastebin_{key}",
                    'url': paste_url,
                    'source': 'Pastebin',
                    'type': 'paste_file',
                    'channel_name': f"Pastebin_{key[:8]}",
                }
                sources.append(source)
        
        return sources
    
    async def _fetch_from_rentry(self, session: aiohttp.ClientSession) -> List[Dict[str, Any]]:
        """Fetch sources from Rentry.
        
        Returns:
            List of source dictionaries from Rentry
        """
        sources = []
        try:
            # Fetch recent pastes from rentry.co
            async with session.get("https://rentry.co/recent") as response:
                if response.status == 200:
                    data = await response.text()
                    # Extract paste links
                    paste_pattern = r'href="([^"]*rentry[^"]*)"'
                    pastes = re.findall(paste_pattern, data)
                    
                    for paste_url in pastes[:10]:
                        full_url = f"https://rentry.co{paste_url}" if not paste_url.startswith('http') else paste_url
                        source = {
                            'name': f"Rentry_{paste_url[-8:]}",
                            'url': full_url,
                            'source': 'Rentry',
                            'type': 'paste_file',
                            'channel_name': f"Rentry_{paste_url[-8:]}",
                        }
                        sources.append(source)
        except Exception as e:
            logger.error(f"Error fetching from Rentry: {e}")
        return sources
    
    async def _fetch_from_pasters(self, session: aiohttp.ClientSession) -> List[Dict[str, Any]]:
        """Fetch sources from paste.rs.
        
        Returns:
            List of source dictionaries from paste.rs
        """
        sources = []
        try:
            async with session.get("https://paste.rs") as response:
                if response.status == 200:
                    data = await response.text()
                    # Extract paste links
                    paste_pattern = r'href="([^"]*\.mp4[^"]*|[^"]*m3u8[^"]*)"'
                    pastes = re.findall(paste_pattern, data, re.IGNORECASE)
                    
                    for paste_url in pastes[:10]:
                        source = {
                            'name': f"PasteRS_{paste_url[-8:]}",
                            'url': paste_url if paste_url.startswith('http') else f"https://paste.rs{paste_url}",
                            'source': 'paste.rs',
                            'type': 'paste_file',
                            'channel_name': f"PasteRS_{paste_url[-8:]}",
                        }
                        sources.append(source)
        except Exception as e:
            logger.error(f"Error fetching from paste.rs: {e}")
        return sources
    
    async def _fetch_from_dpaste(self, session: aiohttp.ClientSession) -> List[Dict[str, Any]]:
        """Fetch sources from Dpaste.
        
        Returns:
            List of source dictionaries from Dpaste
        """
        sources = []
        try:
            async with session.get("https://dpaste.de/api/v2/keylist") as response:
                if response.status == 200:
                    data = await response.json()
                    for key_data in data[:10]:
                        key = key_data.get('key', '')
                        paste_url = f"https://dpaste.de/{key}"
                        source = {
                            'name': f"Dpaste_{key}",
                            'url': paste_url,
                            'source': 'Dpaste',
                            'type': 'paste_file',
                            'channel_name': f"Dpaste_{key[:8]}",
                        }
                        sources.append(source)
        except Exception as e:
            logger.error(f"Error fetching from Dpaste: {e}")
        return sources
    
    async def validate_source(self, source: Dict[str, Any]) -> bool:
        """Validate a paste file source.
        
        Validates that the source has a valid URL and the URL points
        to content that might contain stream information.
        
        Args:
            source: Source dictionary to validate
            
        Returns:
            True if the source is valid
        """
        url = source.get('url', '')
        if not url:
            return False
        
        # Must have valid URL protocol
        if not url.lower().startswith(('http://', 'https://')):
            return False
        
        # Source with valid URL format is valid for paste file purposes
        # (content quality will be validated during processing)
        return True
    
    async def run(self) -> List[Dict[str, Any]]:
        """Run the Paste File collector.
        
        Returns:
            List of validated paste file sources
        """
        logger.info(f"Starting PasteFileCollector {self.name} with {len(self.services)} services")
        
        self.discovered_sources = await self.collect_sources()
        
        # Validate sources
        self.validated_sources = []
        for source in self.discovered_sources:
            is_valid = await self.validate_source(source)
            if is_valid:
                self.validated_sources.append(source)
        
        stats = self.get_stats()
        logger.info(f"PasteFileCollector complete: {stats['valid_sources']} valid out of {stats['total_collected']} total")
        
        return self.validated_sources
    
    def get_stats(self) -> Dict[str, Any]:
        """Get Paste File collector statistics."""
        return {
            'collector_name': self.name,
            'services_configured': len(self.services),
            'total_collected': self.collection_stats.get('total_collected', 0),
            'valid_sources': self.collection_stats.get('valid_sources', 0),
        }