"""ChannelDatabaseCollector Implementation

This module implements the ChannelDatabaseCollector class responsible for
discovering and collecting sources from channel database providers.

Sources collected include:
- IPTV-org Database
- TVmaze
- TMDB (The Movie Database)
- Wikidata

The collector provides channel metadata, EPG data, and channel mapping
information for the IPTV system.
"""

import asyncio
import aiohttp
import logging
from typing import List, Dict, Any, Optional
from pathlib import Path

from ..base import SourceCollector, DiscoveryInterface

# Configure logging
logger = logging.getLogger(__name__)

# Channel database sources
CHANNEL_DATABASES = {
    "IPTV-org Database": {
        "base_url": "https://iptv-org.github.io/iptv/",
        "type": "channel_database",
        "timeout": 30,
    },
    "TVmaze": {
        "api_url": "https://tvmaze.us/api/lookup",
        "type": "channel_database",
        "timeout": 30,
    },
    "TMDB": {
        "api_url": "https://api.themoviedb.org/3/search/multi",
        "type": "channel_database",
        "timeout": 30,
    },
    "Wikidata": {
        "sparql_endpoint": "https://query.wikidata.org/sparql",
        "type": "channel_database",
        "timeout": 30,
    },
}


class ChannelDatabaseCollector(SourceCollector):
    """Collector for Channel Database sources.
    
    This collector discovers and collects channel metadata from
    channel database providers such as IPTV-org, TVmaze, TMDB,
    and Wikidata.
    
    The collector provides channel information including:
    - Channel names and numbers
    - EPG metadata
    - Channel categories and genres
    - Channel logos and thumbnails
    - Language and location information
    """
    
    def __init__(self, name: str = "ChannelDatabaseCollector", config: Optional[Dict[str, Any]] = None):
        """Initialize the ChannelDatabaseCollector.
        
        Args:
            name: Collector name identifier
            config: Optional configuration dictionary including:
                - databases: List of database names to query
                - timeout: Request timeout in seconds
                - query_keywords: Keywords for channel searches
        """
        super().__init__(name, config)
        self.databases = config.get('databases', list(CHANNEL_DATABASES.keys())) if config else list(CHANNEL_DATABASES.keys())
        self.timeout = config.get('timeout', 30) if config else 30
        self.query_keywords = config.get('query_keywords', ['tv', 'channel', 'iptv', 'broadcast']) if config else ['tv', 'channel', 'iptv', 'broadcast']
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
        """Collect sources from all configured channel databases.
        
        Queries each database for channel information and extracts
        relevant channel data.
        
        Returns:
            List of source dictionaries containing channel metadata
        """
        all_sources = []
        
        session = await self._get_session()
        
        for db_name in self.databases:
            if db_name not in CHANNEL_DATABASES:
                logger.warning(f"Unknown channel database: {db_name}")
                continue
            
            db_config = CHANNEL_DATABASES[db_name]
            try:
                db_sources = await self._query_database(
                    db_name, db_config, session
                )
                all_sources.extend(db_sources)
                logger.info(f"Collected from {db_name}: {len(db_sources)} channels")
            except Exception as e:
                logger.error(f"Error collecting from {db_name}: {e}")
                self.collection_stats['collection_errors'] += 1
        
        await self._close_session()
        return all_sources
    
    async def _query_database(
        self, 
        db_name: str, 
        db_config: Dict[str, Any], 
        session: aiohttp.ClientSession
    ) -> List[Dict[str, Any]]:
        """Query a specific channel database.
        
        Args:
            db_name: Name of the database
            db_config: Configuration for this database
            session: aiohttp session for making requests
            
        Returns:
            List of channel source dictionaries from this database
        """
        sources = []
        
        if db_name == "IPTV-org Database":
            sources = await self._query_iptv_org(session)
        elif db_name == "TVmaze":
            sources = await self._query_tvmaze(session)
        elif db_name == "TMDB":
            sources = await self._query_tmdb(session)
        elif db_name == "Wikidata":
            sources = await self._query_wikidata(session)
        
        return sources
    
    async def _query_iptv_org(self, session: aiohttp.ClientSession) -> List[Dict[str, Any]]:
        """Query the IPTV-org database.
        
        Returns:
            List of channel sources from IPTV-org
        """
        sources = []
        try:
            # IPTV-org provides channel listings
            async with session.get("https://iptv-org.github.io/iptv/countries.json") as response:
                if response.status == 200:
                    data = await response.json()
                    for country, channels in data.items():
                        for channel in channels[:5]:  # Limit per country
                            source = {
                                'name': channel.get('name', country),
                                'url': channel.get('url', ''),
                                'source': 'IPTV-org Database',
                                'type': 'channel_database',
                                'channel_name': channel.get('name', country),
                                'country': country,
                            }
                            sources.append(source)
        except Exception as e:
            logger.error(f"Error querying IPTV-org: {e}")
        return sources
    
    async def _query_tvmaze(self, session: aiohttp.ClientSession) -> List[Dict[str, Any]]:
        """Query the TVmaze database.
        
        Returns:
            List of channel sources from TVmaze
        """
        sources = []
        try:
            for keyword in self.query_keywords[:3]:
                search_url = f"{CHANNEL_DATABASES['TVmaze']['api_url']}?q={keyword}"
                async with session.get(search_url) as response:
                    if response.status == 200:
                        data = await response.json()
                        for item in data[:5]:
                            source = {
                                'name': item.get('name', 'Unknown'),
                                'url': item.get('url', ''),
                                'source': 'TVmaze',
                                'type': 'channel_database',
                                'channel_name': item.get('name', 'Unknown'),
                            }
                            sources.append(source)
        except Exception as e:
            logger.error(f"Error querying TVmaze: {e}")
        return sources
    
    async def _query_tmdb(self, session: aiohttp.ClientSession) -> List[Dict[str, Any]]:
        """Query the TMDB database.
        
        Returns:
            List of channel sources from TMDB
        """
        sources = []
        # Note: TMDB requires API key, this is a placeholder
        # In production, would use proper API authentication
        logger.debug("TMDB collection requires API key - skipping default query")
        return sources
    
    async def _query_wikidata(self, session: aiohttp.ClientSession) -> List[Dict[str, Any]]:
        """Query the Wikidata database.
        
        Returns:
            List of channel sources from Wikidata
        """
        sources = []
        try:
            # Use SPARQL query for channel/infrastructure data
            sparql_query = """
            SELECT ?channel ?channelLabel WHERE {
                ?channel wdt:P31 wd:Q12136.  # Instance of TV channel
                SERVICE wikibase:label { bd:serviceParam wikibase:language "en". }
            }
            LIMIT 50
            """
            url = f"{CHANNEL_DATABASES['Wikidata']['sparql_endpoint']}?query={sparql_query.encode()} &format=json"
            async with session.get(url) as response:
                if response.status == 200:
                    data = await response.json()
                    for result in data.get('results', {}).get('bindings', []):
                        channel = result.get('channelLabel', {}).get('value', '')
                        if channel:
                            source = {
                                'name': channel,
                                'url': channel,
                                'source': 'Wikidata',
                                'type': 'channel_database',
                                'channel_name': channel,
                            }
                            sources.append(source)
        except Exception as e:
            logger.error(f"Error querying Wikidata: {e}")
        return sources
    
    async def validate_source(self, source: Dict[str, Any]) -> bool:
        """Validate a channel database source.
        
        Validates that the source has valid channel information.
        
        Args:
            source: Source dictionary to validate
            
        Returns:
            True if the source is valid
        """
        name = source.get('name', '')
        if not name:
            return False
        
        # Channel must have a name
        if len(name.strip()) < 1:
            return False
        
        # Source with valid channel name is valid for database purposes
        return True
    
    async def run(self) -> List[Dict[str, Any]]:
        """Run the Channel Database collector.
        
        Returns:
            List of validated channel database sources
        """
        logger.info(f"Starting ChannelDatabaseCollector {self.name} with {len(self.databases)} databases")
        
        self.discovered_sources = await self.collect_sources()
        
        # Validate sources
        self.validated_sources = []
        for source in self.discovered_sources:
            is_valid = await self.validate_source(source)
            if is_valid:
                self.validated_sources.append(source)
        
        stats = self.get_stats()
        logger.info(f"ChannelDatabaseCollector complete: {stats['valid_sources']} valid out of {stats['total_collected']} total")
        
        return self.validated_sources
    
    def get_stats(self) -> Dict[str, Any]:
        """Get Channel Database collector statistics."""
        return {
            'collector_name': self.name,
            'databases_configured': len(self.databases),
            'total_collected': self.collection_stats.get('total_collected', 0),
            'valid_sources': self.collection_stats.get('valid_sources', 0),
        }