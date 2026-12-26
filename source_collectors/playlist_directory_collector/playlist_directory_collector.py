"""PlaylistDirectoryCollector Implementation

This module implements the PlaylistDirectoryCollector class responsible for
discovering and collecting sources from public M3U/M3U8 playlist directories
and indexes.

Sources collected include:
- Public M3U/M3U8 directory listings
- Playlist indexes and mirrors
- Repository playlist listings

The collector fetches directory listings and extracts individual playlist
URLs and metadata.
"""

import asyncio
import aiohttp
import logging
import os
from typing import List, Dict, Any, Optional
from pathlib import Path

from ..base import SourceCollector, DiscoveryInterface

# Configure logging
logger = logging.getLogger(__name__)

# Public playlist directory sources
PLAYLIST_DIRECTORIES = {
    "Public M3U Directory": {
        "base_url": "https://example.com/playlists/",  # Placeholder
        "type": "playlist_directory",
        "timeout": 30,
    },
    "Playlist Index": {
        "base_url": "https://playlist-index.example.com",
        "type": "playlist_directory",
        "timeout": 30,
    },
}


class PlaylistDirectoryCollector(SourceCollector):
    """Collector for Playlist Directory sources.
    
    This collector discovers playlist sources from public M3U/M3U8
    directory listings and indexes.
    
    Architecture note: This collector operates under the Playlist Directory
    source group, collecting from multiple directory adapters.
    """
    
    def __init__(self, name: str = "PlaylistDirectoryCollector", config: Optional[Dict[str, Any]] = None):
        """Initialize the PlaylistDirectoryCollector.
        
        Args:
            name: Collector name identifier
            config: Optional configuration dictionary including:
                - directories: List of directory names to search
                - timeout: Request timeout in seconds
                - max_dirs_per_platform: Maximum directories to fetch per platform
        """
        super().__init__(name, config)
        self.directories = config.get('directories', list(PLAYLIST_DIRECTORIES.keys())) if config else list(PLAYLIST_DIRECTORIES.keys())
        self.timeout = config.get('timeout', 30) if config else 30
        self.max_dirs_per_platform = config.get('max_dirs_per_platform', 10) if config else 10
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
        """Collect sources from all configured playlist directories.
        
        Fetches directory listings from each source and extracts
        individual playlist URLs and metadata.
        
        Returns:
            List of source dictionaries extracted from playlist directories
        """
        all_sources = []
        
        session = await self._get_session()
        
        for dir_name in self.directories:
            if dir_name not in PLAYLIST_DIRECTORIES:
                logger.warning(f"Unknown playlist directory: {dir_name}")
                continue
            
            dir_config = PLAYLIST_DIRECTORIES[dir_name]
            try:
                dir_sources = await self._fetch_from_directory(
                    dir_name, dir_config, session
                )
                all_sources.extend(dir_sources)
                logger.info(f"Collected from {dir_name}: {len(dir_sources)} sources")
            except Exception as e:
                logger.error(f"Error collecting from {dir_name}: {e}")
                self.collection_stats['collection_errors'] += 1
        
        await self._close_session()
        return all_sources
    
    async def _fetch_from_directory(
        self, 
        dir_name: str, 
        dir_config: Dict[str, Any], 
        session: aiohttp.ClientSession
    ) -> List[Dict[str, Any]]:
        """Fetch sources from a specific playlist directory.
        
        Args:
            dir_name: Name of the directory
            dir_config: Configuration for this directory
            session: aiohttp session for making requests
            
        Returns:
            List of source dictionaries from this directory
        """
        sources = []
        base_url = dir_config.get('base_url', '')
        
        try:
            async with session.get(base_url) as response:
                if response.status == 200:
                    directory_data = await response.text()
                    dir_sources = self._parse_directory_listing(
                        directory_data, dir_name
                    )
                    sources.extend(dir_sources)
        except asyncio.TimeoutError:
            logger.warning(f"Timeout fetching directory {dir_name}")
        except Exception as e:
            logger.debug(f"Failed to fetch directory {dir_name}: {e}")
        
        return sources
    
    def _parse_directory_listing(
        self, 
        directory_data: str, 
        dir_name: str
    ) -> List[Dict[str, Any]]:
        """Parse a directory listing and extract playlist sources.
        
        Args:
            directory_data: Raw directory listing content
            dir_name: Directory name
            
        Returns:
            List of source dictionaries extracted from the directory
        """
        sources = []
        lines = directory_data.strip().split('\n')
        
        for line in lines:
            line = line.strip()
            
            # Skip comment lines and empty lines
            if not line or line.startswith('#'):
                continue
            
            # Check if it's an M3U or M3U8 file
            if line.endswith('.m3u') or line.endswith('.m3u8'):
                source = {
                    'name': os.path.basename(line).replace('.m3u', '').replace('.m3u8', ''),
                    'url': line,
                    'source': dir_name,
                    'type': 'playlist_directory',
                    'channel_name': os.path.basename(line).replace('.m3u', '').replace('.m3u8', ''),
                }
                sources.append(source)
        
        return sources
    
    async def validate_source(self, source: Dict[str, Any]) -> bool:
        """Validate a playlist directory source.
        
        Validates that the source has a valid URL pointing to an M3U/M3U8 file.
        
        Args:
            source: Source dictionary to validate
            
        Returns:
            True if the source is valid
        """
        url = source.get('url', '')
        if not url:
            return False
        
        # Must point to an M3U or M3U8 file
        if not (url.lower().endswith('.m3u') or url.lower().endswith('.m3u8')):
            return False
        
        # Source with valid URL format is valid for playlist directory purposes
        return True
    
    async def run(self) -> List[Dict[str, Any]]:
        """Run the Playlist Directory collector.
        
        Returns:
            List of validated playlist directory sources
        """
        logger.info(f"Starting PlaylistDirectoryCollector {self.name} with {len(self.directories)} directories")
        
        self.discovered_sources = await self.collect_sources()
        
        # Validate sources
        self.validated_sources = []
        for source in self.discovered_sources:
            is_valid = await self.validate_source(source)
            if is_valid:
                self.validated_sources.append(source)
        
        stats = self.get_stats()
        logger.info(f"PlaylistDirectoryCollector complete: {stats['valid_sources']} valid out of {stats['total_collected']} total")
        
        return self.validated_sources
    
    def get_stats(self) -> Dict[str, Any]:
        """Get Playlist Directory collector statistics."""
        return {
            'collector_name': self.name,
            'directories_configured': len(self.directories),
            'total_collected': self.collection_stats.get('total_collected', 0),
            'valid_sources': self.collection_stats.get('valid_sources', 0),
        }