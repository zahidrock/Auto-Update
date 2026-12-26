"""StreamingInfrastructureCollector Implementation

This module implements the StreamingInfrastructureCollector class responsible for
discovering and collecting sources from streaming infrastructure providers.

Sources collected include:
- AWS Elemental
- Wowza
- Flussonic
- Nimble Streamer
- Ant Media
- Mux
- And other streaming server providers

The collector identifies streaming infrastructure from server headers,
API endpoints, and metadata associated with stream URLs.
"""

import asyncio
import aiohttp
import logging
from typing import List, Dict, Any, Optional
from pathlib import Path

from ..base import SourceCollector, DiscoveryInterface

# Configure logging
logger = logging.getLogger(__name__)

# Streaming infrastructure providers
STREAMING_PROVIDERS = {
    "AWS Elemental": {
        "headers": ["x-amz-id-2", "x-amz-request-id"],
        "api_patterns": ["/elemental/"],
        "type": "streaming_infrastructure",
        "timeout": 30,
    },
    "Wowza": {
        "headers": ["x-wowza-server", "x-wowza-version"],
        "api_patterns": ["/wowza/"],
        "type": "streaming_infrastructure",
        "timeout": 30,
    },
    "Flussonic": {
        "headers": ["x-flussonic", "server: flussonic"],
        "api_patterns": ["/flussonic/"],
        "type": "streaming_infrastructure",
        "timeout": 30,
    },
    "Nimble Streamer": {
        "headers": ["x-nimble-server", "server: nimble"],
        "api_patterns": ["/nimble/"],
        "type": "streaming_infrastructure",
        "timeout": 30,
    },
    "Ant Media": {
        "headers": ["x-ant-media-server", "server: ant-media"],
        "api_patterns": ["/antmedia/"],
        "type": "streaming_infrastructure",
        "timeout": 30,
    },
    "Mux": {
        "headers": ["x-mux-token", "x-mux-id"],
        "api_patterns": ["/mux/"],
        "type": "streaming_infrastructure",
        "timeout": 30,
    },
}


class StreamingInfrastructureCollector(SourceCollector):
    """Collector for Streaming Infrastructure sources.
    
    This collector discovers streaming infrastructure providers from
    stream URLs, server headers, and API endpoints.
    
    The collector identifies the streaming server technology used
    for content delivery, which is useful for routing and management.
    """
    
    def __init__(self, name: str = "StreamingInfrastructureCollector", config: Optional[Dict[str, Any]] = None):
        """Initialize the StreamingInfrastructureCollector.
        
        Args:
            name: Collector name identifier
            config: Optional configuration dictionary including:
                - providers: List of provider names to detect
                - timeout: Request timeout in seconds
                - check_headers: Whether to check HTTP response headers
        """
        super().__init__(name, config)
        self.providers = config.get('providers', list(STREAMING_PROVIDERS.keys())) if config else list(STREAMING_PROVIDERS.keys())
        self.timeout = config.get('timeout', 30) if config else 30
        self.check_headers = config.get('check_headers', True) if config else True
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
        """Collect streaming infrastructure sources.
        
        This method analyzes stream sources to identify their
        streaming infrastructure provider.
        
        Returns:
            List of source dictionaries with streaming infrastructure info
        """
        logger.info("StreamingInfrastructureCollector collecting infrastructure data")
        return []
    
    async def identify_infrastructure(self, stream_url: str,
                                     response_headers: Optional[Dict[str, str]] = None) -> Optional[str]:
        """Identify the streaming infrastructure provider for a stream.
        
        Uses multiple methods to identify infrastructure:
        1. HTTP response header analysis
        2. Server token/name analysis
        3. URL path patterns
        
        Args:
            stream_url: The stream URL to analyze
            response_headers: HTTP response headers (if available)
            
        Returns:
            Infrastructure provider name if identified, None otherwise
        """
        infrastructure = None
        
        # Method 1: Header-based detection
        if self.check_headers and response_headers:
            infrastructure = self._detect_by_headers(response_headers)
        
        # Method 2: URL pattern analysis
        if not infrastructure:
            infrastructure = self._detect_by_url_pattern(stream_url)
        
        return infrastructure
    
    def _detect_by_headers(self, headers: Dict[str, str]) -> Optional[str]:
        """Detect infrastructure from HTTP response headers.
        
        Args:
            headers: HTTP response headers
            
        Returns:
            Infrastructure provider name or None
        """
        headers_lower = {k.lower(): v for k, v in headers.items()}
        
        for provider_name, signatures in STREAMING_PROVIDERS.items():
            for header_name in signatures.get('headers', []):
                if header_name in headers_lower:
                    logger.debug(f"Detected infrastructure {provider_name} from header: {header_name}")
                    return provider_name
        return None
    
    def _detect_by_url_pattern(self, stream_url: str) -> Optional[str]:
        """Detect infrastructure from URL path patterns.
        
        Args:
            stream_url: The stream URL to analyze
            
        Returns:
            Infrastructure provider name or None
        """
        url_lower = stream_url.lower()
        
        for provider_name, signatures in STREAMING_PROVIDERS.items():
            for pattern in signatures.get('api_patterns', []):
                if pattern in url_lower:
                    logger.debug(f"Detected infrastructure {provider_name} from URL pattern: {pattern}")
                    return provider_name
        return None
    
    async def collect_infrastructure_from_streams(self, streams: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Add streaming infrastructure info to a list of streams.
        
        Analyzes each stream to identify its infrastructure provider
        and adds the information to the stream dictionary.
        
        Args:
            streams: List of stream dictionaries to analyze
            
        Returns:
            List of streams with infrastructure provider info added
        """
        if not streams:
            return []
        
        session = await self._get_session()
        results = []
        
        for stream in streams:
            stream_url = stream.get('stream_url', '')
            if not stream_url:
                stream['infrastructure'] = None
                results.append(stream)
                continue
            
            # Get response headers if possible
            response_headers = None
            try:
                async with session.head(stream_url, allow_redirects=True) as response:
                    response_headers = dict(response.headers)
            except Exception:
                pass
            
            # Identify infrastructure
            infra = await self.identify_infrastructure(stream_url, response_headers=response_headers)
            stream['infrastructure'] = infra
            results.append(stream)
        
        await self._close_session()
        return results
    
    async def validate_source(self, source: Dict[str, Any]) -> bool:
        """Validate a streaming infrastructure source.
        
        Validates that the source has a valid URL format.
        
        Args:
            source: Source dictionary to validate
            
        Returns:
            True if the source is valid
        """
        url = source.get('url', '')
        if not url:
            return False
        
        # Must have valid URL protocol
        if not url.lower().startswith(('http://', 'https://', 'm3u8:', 'mpd:')):
            return False
        
        # Source with valid URL format is valid for infrastructure analysis
        return True
    
    async def run(self) -> List[Dict[str, Any]]:
        """Run the Streaming Infrastructure collector.
        
        Returns:
            List of sources with infrastructure information
        """
        logger.info(f"Starting StreamingInfrastructureCollector {self.name} with {len(self.providers)} providers")
        # Infrastructure collection typically works on streams from other collectors
        return []

    def get_stats(self) -> Dict[str, Any]:
        """Get Streaming Infrastructure collector statistics."""
        return {
            'collector_name': self.name,
            'providers_configured': len(self.providers),
            'header_checks_enabled': self.check_headers,
        }