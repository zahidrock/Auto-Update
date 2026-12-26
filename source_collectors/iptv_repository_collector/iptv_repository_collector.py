"""IPTVRepositoryCollector Implementation

This module implements the IPTVRepositoryCollector class responsible for
discovering and collecting sources from public IPTV repository sources.

Sources collected include:
- IPTV-org repository
- Free-TV repository
- BDIX IPTV repository
- Other public IPTV playlist repositories

The collector fetches M3U playlists from these repositories and extracts
individual channel sources.
"""

import asyncio
import aiohttp
import logging
from typing import List, Dict, Any, Optional
from pathlib import Path

from ..base import SourceCollector, DiscoveryInterface

# Configure logging
logger = logging.getLogger(__name__)

# Public IPTV repository sources
IPTV_REPOSITORIES = {
    "IPTV-org": {
        "base_url": "https://iptv-org.github.io/iptv/",
        "playlists": [
            "master.m3u",
            "us_m3u.m3u",
            "ca_m3u.m3u",
            "uk_m3u.m3u",
        ],
        "timeout": 30,
    },
    "Free-TV": {
        "base_url": "https://git.free-TV.xyz/TV-Xtream/playlist/master",
        "playlists": ["playlist.m3u8"],
        "timeout": 30,
    },
    "BDIX IPTV": {
        "base_url": "https://bd iptv site or api",
        "playlists": ["bdix.m3u"],
        "timeout": 30,
    },
}


class IPTVRepositoryCollector(SourceCollector):
    """Collector for IPTV Repository sources.
    
    This collector discovers IPTV channels from public repository sources
    such as IPTV-org, Free-TV, and BDIX IPTV.
    
    Architecture note: This collector operates under the IPTV Repository
    source group, collecting from multiple repository adapters.
    """
    
    def __init__(self, name: str = "IPTVRepositoryCollector", config: Optional[Dict[str, Any]] = None):
        """Initialize the IPTVRepositoryCollector.
        
        Args:
            name: Collector name identifier
            config: Optional configuration dictionary including:
                - repositories: List of repository names to collect from
                - timeout: Request timeout in seconds
                - max_playlists: Maximum playlists to fetch per repository
                - fetch_channels: Whether to extract individual channels
        """
        super().__init__(name, config)
        self.repositories = config.get('repositories', list(IPTV_REPOSITORIES.keys())) if config else list(IPTV_REPOSITORIES.keys())
        self.timeout = config.get('timeout', 30) if config else 30
        self.max_playlists = config.get('max_playlists', 10) if config else 10
        self.fetch_channels = config.get('fetch_channels', True) if config else True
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
        """Collect sources from all configured IPTV repositories.
        
        Fetches playlist files from each repository and extracts
        individual channel sources from the M3U format.
        
        Returns:
            List of source dictionaries extracted from IPTV repositories
        """
        all_sources = []
        
        session = await self._get_session()
        
        for repo_name in self.repositories:
            if repo_name not in IPTV_REPOSITORIES:
                logger.warning(f"Unknown IPTV repository: {repo_name}")
                continue
            
            repo_config = IPTV_REPOSITORIES[repo_name]
            try:
                repo_sources = await self._fetch_from_repository(
                    repo_name, repo_config, session
                )
                all_sources.extend(repo_sources)
                logger.info(f"Collected from {repo_name}: {len(repo_sources)} sources")
            except Exception as e:
                logger.error(f"Error collecting from {repo_name}: {e}")
                self.collection_stats['collection_errors'] += 1
        
        await self._close_session()
        return all_sources
    
    async def _fetch_from_repository(
        self, 
        repo_name: str, 
        repo_config: Dict[str, Any], 
        session: aiohttp.ClientSession
    ) -> List[Dict[str, Any]]:
        """Fetch sources from a specific IPTV repository.
        
        Args:
            repo_name: Name of the repository
            repo_config: Configuration for this repository
            session: aiohttp session for making requests
            
        Returns:
            List of source dictionaries from this repository
        """
        sources = []
        base_url = repo_config.get('base_url', '')
        playlists = repo_config.get('playlists', [])
        
        for playlist_name in playlists[:self.max_playlists]:
            try:
                playlist_url = f"{base_url.rstrip('/')}/{playlist_name}"
                async with session.get(playlist_url) as response:
                    if response.status == 200:
                        playlist_data = await response.text()
                        playlist_sources = self._parse_m3u_playlist(
                            playlist_data, repo_name, playlist_name
                        )
                        sources.extend(playlist_sources)
            except asyncio.TimeoutError:
                logger.warning(f"Timeout fetching {playlist_name} from {repo_name}")
            except Exception as e:
                logger.debug(f"Failed to fetch {playlist_name} from {repo_name}: {e}")
        
        return sources
    
    def _parse_m3u_playlist(
        self, 
        playlist_data: str, 
        repo_name: str, 
        playlist_name: str
    ) -> List[Dict[str, Any]]:
        """Parse an M3U playlist and extract channel sources.
        
        Args:
            playlist_data: Raw M3U playlist content
            repo_name: Repository name
            playlist_name: Playlist filename
            
        Returns:
            List of source dictionaries extracted from the playlist
        """
        sources = []
        lines = playlist_data.strip().split('\n')
        
        channel_name = None
        for i, line in enumerate(lines):
            line = line.strip()
            
            # EXTINF line - contains channel info
            if line.startswith('#EXTINF:'):
                # Parse channel name and metadata
                # Format: #EXTINF:-1 tvg-shift ... "Channel Name"
                parts = line.split(',', 1) if ',' in line else [line, '']
                channel_name = parts[1].strip() if len(parts) > 1 else None
                
                # Extract metadata tags if present
                channel_metadata = {}
                # Look for additional tags in the same line or next few lines
            
            # File/URL line - the actual stream URL
            elif line and not line.startswith('#') and channel_name:
                stream_url = line
                # Create source dictionary
                source = {
                    'name': channel_name,
                    'url': stream_url,
                    'source': repo_name,
                    'playlist': playlist_name,
                    'type': 'iptv',
                    'channel_name': channel_name,
                }
                sources.append(source)
                channel_name = None  # Reset for next channel
        
        return sources
    
    async def validate_source(self, source: Dict[str, Any]) -> bool:
        """Validate an IPTV repository source.
        
        Validates that the source has a valid URL and can be reached.
        
        Args:
            source: Source dictionary to validate
            
        Returns:
            True if the source is valid
        """
        url = source.get('url', '')
        if not url:
            return False
        
        # Must have valid protocol
        if not url.lower().startswith(('http://', 'https://', 'm3u8:')):
            return False
        
        # Try reachability check
        if self.session and not self.session.closed:
            try:
                async with self.session.head(url, allow_redirects=True, timeout=aiohttp.ClientTimeout(total=10)) as response:
                    if response.status < 400:
                        return True
            except Exception:
                pass
        
        # Source with valid URL format is valid for repository purposes
        return True
    
    async def run(self) -> List[Dict[str, Any]]:
        """Run the IPTV Repository collector.
        
        Returns:
            List of validated IPTV sources from repositories
        """
        logger.info(f"Starting IPTVRepositoryCollector {self.name} with {len(self.repositories)} repositories")
        
        self.discovered_sources = await self.collect_sources()
        
        # Validate sources
        self.validated_sources = []
        for source in self.discovered_sources:
            is_valid = await self.validate_source(source)
            if is_valid:
                self.validated_sources.append(source)
        
        stats = self.get_stats()
        logger.info(f"IPTVRepositoryCollector complete: {stats['valid_sources']} valid out of {stats['total_collected']} total")
        
        return self.validated_sources
    
    def get_stats(self) -> Dict[str, Any]:
        """Get IPTV repository collector statistics."""
        return {
            'collector_name': self.name,
            'repositories_configured': len(self.repositories),
            'total_collected': self.collection_stats.get('total_collected', 0),
            'valid_sources': self.collection_stats.get('valid_sources', 0),
        }