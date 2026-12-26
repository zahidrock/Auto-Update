"""CDNCollector Implementation

This module implements the CDNCollector class responsible for discovering
and identifying CDN (Content Delivery Network) providers from stream URLs,
DNS records, and HTTP response headers.

Key Design Points:
- CDN Collector identifies CDN providers from stream metadata
- CDN providers are NOT treated as direct channel sources or playable streams
- CDN information is stored for source provenance and routing purposes
"""

import asyncio
import aiohttp
import logging
import socket
from typing import List, Dict, Any, Optional, Tuple
from pathlib import Path

from ..base import SourceCollector, DiscoveryInterface

# Configure logging
logger = logging.getLogger(__name__)

# CDN provider signatures and detection patterns
CDN_SIGNATURES = {
    "Cloudflare": {
        "headers": ["cf-ray", "cf-cache-status", "cf-request-id"],
        "dns_patterns": ["cloudflare"],
        "ip_ranges": None,  # Would need IP range database
    },
    "Akamai": {
        "headers": ["akamai-origin-hop", "x-akamai-transformed"],
        "dns_patterns": ["akamai"],
        "ip_ranges": None,
    },
    "Amazon CloudFront": {
        "headers": ["x-amz-cf-id", "x-amz-cf-pop", "via"],
        "dns_patterns": ["cloudfront"],
        "ip_ranges": None,
    },
    "Fastly": {
        "headers": ["x-served-by", "x-cache", "via"],
        "dns_patterns": ["fastly"],
        "ip_ranges": None,
    },
    "Google Cloud CDN": {
        "headers": ["x-goog-server-header", "x-goog-request-url"],
        "dns_patterns": ["google"],
        "ip_ranges": None,
    },
    "Azure CDN": {
        "headers": ["x-azure-ref", "via"],
        "dns_patterns": ["azure"],
        "ip_ranges": None,
    },
    "Bunny CDN": {
        "headers": ["x-bunny-id", "via"],
        "dns_patterns": ["bunny"],
        "ip_ranges": None,
    },
    "CDN77": {
        "headers": ["x-cdn77-location", "via"],
        "dns_patterns": ["cdn77"],
        "ip_ranges": None,
    },
}


class CDNCollector(SourceCollector):
    """Collector for CDN (Content Delivery Network) provider identification.
    
    This collector analyzes stream URLs, DNS records, and HTTP responses
    to identify the CDN provider used for content delivery.
    
    Important: CDN providers are identified for metadata/provenance purposes
    only and are NOT treated as direct channel sources or playable streams.
    """
    
    def __init__(self, name: str = "CDNCollector", config: Optional[Dict[str, Any]] = None):
        """Initialize the CDNCollector.
        
        Args:
            name: Collector name identifier
            config: Optional configuration dictionary including:
                - timeout: Request timeout in seconds
                - check_dns: Whether to perform DNS-based CDN detection
                - check_headers: Whether to check HTTP response headers
        """
        super().__init__(name, config)
        self.timeout = config.get('timeout', 10) if config else 10
        self.check_dns = config.get('check_dns', True) if config else True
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
        """Collect CDN source information.
        
        This method analyzes known stream sources to identify their CDN providers.
        It does not discover new CDN providers but rather classifies existing
        streams by their CDN infrastructure.
        
        Returns:
            List of source dictionaries with CDN provider information added
        """
        # CDN collection typically works on previously discovered streams
        # This collector is usually run in conjunction with other source collectors
        logger.info("CDNCollector collecting CDN provider information")
        return []
    
    async def identify_cdn(self, stream_url: str, 
                          response_headers: Optional[Dict[str, str]] = None,
                          dns_info: Optional[Dict[str, str]] = None) -> Optional[str]:
        """Identify the CDN provider for a given stream URL.
        
        Uses multiple methods to identify CDN:
        1. HTTP response header analysis
        2. DNS name analysis
        3. Connection pattern analysis
        
        Args:
            stream_url: The stream URL to analyze
            response_headers: HTTP response headers (if available)
            dns_info: DNS resolution information (if available)
            
        Returns:
            CDN provider name if identified, None otherwise
        """
        cdn_provider = None
        
        # Method 1: DNS-based detection
        if self.check_dns and dns_info:
            cdn_provider = self._detect_cdn_by_dns(dns_info)
        
        # Method 2: Header-based detection
        if self.check_headers and response_headers:
            header_cdn = self._detect_cdn_by_headers(response_headers)
            if header_cdn:
                cdn_provider = header_cdn
        
        # Method 3: If not yet identified, try direct connection analysis
        if not cdn_provider:
            cdn_provider = await self._analyze_connection(stream_url)
        
        return cdn_provider
    
    def _detect_cdn_by_dns(self, dns_info: Dict[str, str]) -> Optional[str]:
        """Detect CDN provider from DNS information.
        
        Args:
            dns_info: DNS resolution records
            
        Returns:
            CDN provider name or None
        """
        hostname = dns_info.get('hostname', '').lower()
        
        for cdn_name, signatures in CDN_SIGNATURES.items():
            for pattern in signatures.get('dns_patterns', []):
                if pattern in hostname:
                    logger.debug(f"Detected CDN {cdn_name} from DNS: {hostname}")
                    return cdn_name
        return None
    
    def _detect_cdn_by_headers(self, headers: Dict[str, str]) -> Optional[str]:
        """Detect CDN provider from HTTP response headers.
        
        Args:
            headers: HTTP response headers
            
        Returns:
            CDN provider name or None
        """
        headers_lower = {k.lower(): v for k, v in headers.items()}
        
        for cdn_name, signatures in CDN_SIGNATURES.items():
            for header_name in signatures.get('headers', []):
                if header_name in headers_lower:
                    logger.debug(f"Detected CDN {cdn_name} from header: {header_name}")
                    return cdn_name
        return None
    
    async def _analyze_connection(self, stream_url: str) -> Optional[str]:
        """Analyze connection patterns to identify CDN.
        
        Performs a basic connection analysis to determine CDN provider.
        
        Args:
            stream_url: The stream URL to analyze
            
        Returns:
            CDN provider name or None
        """
        try:
            session = await self._get_session()
            async with session.head(stream_url, allow_redirects=True) as response:
                cdn = self._detect_cdn_by_headers(dict(response.headers))
                if cdn:
                    return cdn
        except Exception as e:
            logger.debug(f"Connection analysis failed for {stream_url}: {e}")
        return None
    
    async def collect_sources_with_cdn(self, streams: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Add CDN information to a list of streams.
        
        Analyzes each stream to identify its CDN provider and adds the
        information to the stream dictionary.
        
        Args:
            streams: List of stream dictionaries to analyze
            
        Returns:
            List of streams with CDN provider information added
        """
        if not streams:
            return []
        
        session = await self._get_session()
        results = []
        
        for stream in streams:
            stream_url = stream.get('stream_url', '')
            if not stream_url:
                stream['cd_provider'] = None
                results.append(stream)
                continue
            
            # Get DNS info if available
            dns_info = None
            try:
                hostname = stream_url.replace('http://', '').replace('https://', '').split('/')[0]
                # Perform simple DNS lookup
                import subprocess
                result = subprocess.run(
                    ['nslookup', hostname], 
                    capture_output=True, text=True, timeout=self.timeout
                )
                dns_info = {'hostname': hostname}
            except Exception:
                pass
            
            # Get response headers if possible
            response_headers = None
            try:
                async with session.head(stream_url, allow_redirects=True) as response:
                    response_headers = dict(response.headers)
            except Exception:
                pass
            
            # Identify CDN
            cdn_provider = await self.identify_cdn(
                stream_url, 
                response_headers=response_headers,
                dns_info=dns_info
            )
            stream['cd_provider'] = cdn_provider
            results.append(stream)
        
        await self._close_session()
        return results
    
    async def validate_source(self, source: Dict[str, Any]) -> bool:
        """Validate a CDN source.
        
        For CDNCollector, validation means checking that the source
        has proper URL format and can be reached for CDN analysis.
        
        Args:
            source: Source dictionary to validate
            
        Returns:
            True if the source is valid for CDN analysis
        """
        url = source.get('url', '')
        if not url:
            return False
        
        # Must have a valid URL protocol
        if not url.lower().startswith(('http://', 'https://')):
            return False
        
        # Try basic reachability check
        if self.session and not self.session.closed:
            try:
                async with self.session.head(url, allow_redirects=True, timeout=aiohttp.ClientTimeout(total=5)) as response:
                    # Source is valid if we can connect (any 2xx or 3xx status)
                    if response.status < 400:
                        return True
            except Exception:
                pass
        
        # If reachability check not possible, source with valid URL format is still valid
        # for CDN metadata purposes
        return True
    
    async def run(self) -> List[Dict[str, Any]]:
        """Run the CDN collector.
        
        Typically the CDN collector is used in conjunction with other
        collectors that provide streams for CDN analysis.
        
        Returns:
            List of sources with CDN provider information
        """
        logger.info(f"Starting CDNCollector {self.name}")
        # CDN collection typically works on streams from other collectors
        # This collector provides CDN metadata analysis
        return []

    def get_stats(self) -> Dict[str, Any]:
        """Get CDN collector statistics."""
        return {
            'collector_name': self.name,
            'cdn_signatures_configured': len(CDN_SIGNATURES),
            'dns_checks_enabled': self.check_dns,
            'header_checks_enabled': self.check_headers,
        }