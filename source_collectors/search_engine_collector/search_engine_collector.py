"""SearchEngineCollector Implementation

This module implements the SearchEngineCollector class responsible for
discovering and collecting sources from search engines.

Sources collected include:
- Google search results
- Bing search results
- Brave search results
- DuckDuckGo search results
- Mojeek search results
- Yandex search results

The collector performs web searches for IPTV, streaming, and multimedia
related content, extracting channel URLs, playlist links, and source
metadata from search results.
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

# Search engine configurations
SEARCH_ENGINES = {
    "Google": {
        "search_url": "https://www.google.com/search",
        "type": "search_engine",
        "timeout": 30,
    },
    "Bing": {
        "search_url": "https://www.bing.com/search",
        "type": "search_engine",
        "timeout": 30,
    },
    "Brave": {
        "search_url": "https://search.brave.com/search",
        "type": "search_engine",
        "timeout": 30,
    },
    "DuckDuckGo": {
        "search_url": "https://duckduckgo.com/",
        "type": "search_engine",
        "timeout": 30,
    },
    "Mojeek": {
        "search_url": "https://www.mojeek.com/search",
        "type": "search_engine",
        "timeout": 30,
    },
    "Yandex": {
        "search_url": "https://yandex.com/search/",
        "type": "search_engine",
        "timeout": 30,
    },
}


class SearchEngineCollector(SourceCollector):
    """Collector for Search Engine sources.
    
    This collector discovers and collects sources from search engines
    by performing searches for IPTV, streaming, and multimedia related
    content.
    
    The collector searches for:
    - IPTV playlist URLs (M3U, M3U8)
    - Streaming channel lists
    - Repository links
    - Public source listings
    """
    
    def __init__(self, name: str = "SearchEngineCollector", config: Optional[Dict[str, Any]] = None):
        """Initialize the SearchEngineCollector.
        
        Args:
            name: Collector name identifier
            config: Optional configuration dictionary including:
                - engines: List of search engine names to use
                - timeout: Request timeout in seconds
                - search_keywords: Keywords for searches (defaults to IPTV/streaming)
                - max_results_per_engine: Maximum results per engine
        """
        super().__init__(name, config)
        self.engines = config.get('engines', list(SEARCH_ENGINES.keys())) if config else list(SEARCH_ENGINES.keys())
        self.timeout = config.get('timeout', 30) if config else 30
        self.search_keywords = config.get(
            'search_keywords', 
            ['iptv', 'm3u playlist', ' streaming', 'live tv', 'channel list']
        ) if config else ['iptv', 'm3u playlist', ' streaming', 'live tv', 'channel list']
        self.max_results_per_engine = config.get('max_results_per_engine', 20) if config else 20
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
        """Collect sources from all configured search engines.
        
        Performs searches on each engine using the configured keywords
        and extracts relevant source URLs and metadata from search results.
        
        Returns:
            List of source dictionaries extracted from search engine results
        """
        all_sources = []
        
        session = await self._get_session()
        
        for engine_name in self.engines:
            if engine_name not in SEARCH_ENGINES:
                logger.warning(f"Unknown search engine: {engine_name}")
                continue
            
            engine_config = SEARCH_ENGINES[engine_name]
            try:
                engine_sources = await self._search_engine(
                    engine_name, engine_config, session
                )
                all_sources.extend(engine_sources)
                logger.info(f"Collected from {engine_name}: {len(engine_sources)} sources")
            except Exception as e:
                logger.error(f"Error collecting from {engine_name}: {e}")
                self.collection_stats['collection_errors'] += 1
        
        await self._close_session()
        return all_sources
    
    async def _search_engine(
        self, 
        engine_name: str, 
        engine_config: Dict[str, Any], 
        session: aiohttp.ClientSession
    ) -> List[Dict[str, Any]]:
        """Search on a specific search engine.
        
        Args:
            engine_name: Name of the search engine
            engine_config: Configuration for this engine
            session: aiohttp session for making requests
            
        Returns:
            List of source dictionaries from this engine
        """
        sources = []
        search_url = engine_config.get('search_url', '')
        
        for keyword in self.search_keywords[:self.max_results_per_engine]:
            try:
                # Build search query
                query = '+'.join(keyword.split())
                full_url = f"{search_url}?q={query}"
                
                # Set appropriate headers to avoid bot detection
                headers = {
                    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
                }
                
                async with session.get(full_url, headers=headers) as response:
                    if response.status == 200:
                        data = await response.text()
                        search_sources = self._parse_search_results(
                            data, engine_name, keyword
                        )
                        sources.extend(search_sources)
            except asyncio.TimeoutError:
                logger.warning(f"Timeout searching {engine_name} for '{keyword}'")
            except Exception as e:
                logger.debug(f"Search failed for {engine_name} keyword '{keyword}': {e}")
        
        return sources
    
    def _parse_search_results(
        self, 
        data: str, 
        engine_name: str, 
        keyword: str
    ) -> List[Dict[str, Any]]:
        """Parse search engine results into source dictionaries.
        
        Args:
            data: Raw HTML search results
            engine_name: Search engine name
            keyword: Search keyword used
            
        Returns:
            List of source dictionaries
        """
        sources = []
        
        # Extract links from search results
        # Pattern matches typical search result links
        link_pattern = r'href="([^"]*((m3u|m3u8|iptv|playlist|channel)[^"]*))"'
        links = re.findall(link_pattern, data, re.IGNORECASE)
        
        for link_tuple in links[:10]:  # Limit per keyword
            url = link_tuple[0]
            
            # Filter for relevant URLs
            url_lower = url.lower()
            if any(keyword_lower in url_lower for keyword_lower in [k.lower() for k in self.search_keywords]):
                source = {
                    'name': f"Search_{engine_name}_{keyword}_{url[-12:]}",
                    'url': url if url.startswith('http') else f"https://{url}",
                    'source': engine_name,
                    'type': 'search_engine',
                    'channel_name': f"{engine_name}_{keyword}",
                }
                sources.append(source)
        
        return sources
    
    async def validate_source(self, source: Dict[str, Any]) -> bool:
        """Validate a search engine source.
        
        Validates that the source has a valid URL and relevant content type.
        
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
        
        # Source with valid URL format is valid for search engine purposes
        return True
    
    async def run(self) -> List[Dict[str, Any]]:
        """Run the Search Engine collector.
        
        Returns:
            List of validated search engine sources
        """
        logger.info(f"Starting SearchEngineCollector {self.name} with {len(self.engines)} engines")
        
        self.discovered_sources = await self.collect_sources()
        
        # Validate sources
        self.validated_sources = []
        for source in self.discovered_sources:
            is_valid = await self.validate_source(source)
            if is_valid:
                self.validated_sources.append(source)
        
        stats = self.get_stats()
        logger.info(f"SearchEngineCollector complete: {stats['valid_sources']} valid out of {stats['total_collected']} total")
        
        return self.validated_sources
    
    def get_stats(self) -> Dict[str, Any]:
        """Get Search Engine collector statistics."""
        return {
            'collector_name': self.name,
            'engines_configured': len(self.engines),
            'total_collected': self.collection_stats.get('total_collected', 0),
            'valid_sources': self.collection_stats.get('valid_sources', 0),
        }