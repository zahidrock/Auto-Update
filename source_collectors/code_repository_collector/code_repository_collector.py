"""CodeRepositoryCollector Implementation

This module implements the CodeRepositoryCollector class responsible for
discovering and collecting sources from code hosting platforms.

Sources collected include:
- GitHub repositories
- GitLab repositories
- Codeberg repositories
- Bitbucket repositories
- SourceForge projects

The collector finds projects related to IPTV, streaming, multimedia,
and related topics.
"""

import asyncio
import aiohttp
import logging
from typing import List, Dict, Any, Optional
from pathlib import Path

from ..base import SourceCollector, DiscoveryInterface

# Configure logging
logger = logging.getLogger(__name__)

# Code repository platforms
CODE_REPOSITORIES = {
    "GitHub": {
        "search_api": "https://api.github.com/search/repositories",
        "type": "code",
        "timeout": 30,
    },
    "GitLab": {
        "search_api": "https://gitlab.com/api/v4/projects",
        "type": "code",
        "timeout": 30,
    },
    "Codeberg": {
        "search_api": "https://codeberg.org/api/v1/search/repositories",
        "type": "code",
        "timeout": 30,
    },
    "Bitbucket": {
        "search_api": "https://api.bitbucket.org/2.0/repositories",
        "type": "code",
        "timeout": 30,
    },
    "SourceForge": {
        "search_api": "https://sourceforge.io/api/",
        "type": "code",
        "timeout": 30,
    },
}


class CodeRepositoryCollector(SourceCollector):
    """Collector for Code Repository sources.
    
    This collector discovers code projects from code hosting platforms
    that are related to IPTV, streaming, multimedia, and related topics.
    
    The collector searches for repositories using relevant keywords
    and extracts project information for further processing.
    """
    
    def __init__(self, name: str = "CodeRepositoryCollector", config: Optional[Dict[str, Any]] = None):
        """Initialize the CodeRepositoryCollector.
        
        Args:
            name: Collector name identifier
            config: Optional configuration dictionary including:
                - repositories: List of repository platform names to search
                - timeout: Request timeout in seconds
                - max_repos_per_platform: Maximum repositories to fetch per platform
                - search_keywords: Keywords to search for (defaults to IPTV/streaming related)
        """
        super().__init__(name, config)
        self.repositories = config.get('repositories', list(CODE_REPOSITORIES.keys())) if config else list(CODE_REPOSITORIES.keys())
        self.timeout = config.get('timeout', 30) if config else 30
        self.max_repos_per_platform = config.get('max_repos_per_platform', 20) if config else 20
        self.search_keywords = config.get(
            'search_keywords', 
            ['iptv', 'streaming', 'm3u', 'playlist', 'media', 'pvr', 'fusion']
        ) if config else ['iptv', 'streaming', 'm3u', 'playlist', 'media', 'pvr', 'fusion']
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
        """Collect sources from all configured code repositories.
        
        Searches each code platform for repositories related to IPTV,
        streaming, and multimedia topics.
        
        Returns:
            List of source dictionaries extracted from code repositories
        """
        all_sources = []
        
        session = await self._get_session()
        
        for repo_name in self.repositories:
            if repo_name not in CODE_REPOSITORIES:
                logger.warning(f"Unknown code repository platform: {repo_name}")
                continue
            
            platform_config = CODE_REPOSITORIES[repo_name]
            try:
                repo_sources = await self._search_platform(
                    repo_name, platform_config, session
                )
                all_sources.extend(repo_sources)
                logger.info(f"Collected from {repo_name}: {len(repo_sources)} sources")
            except Exception as e:
                logger.error(f"Error collecting from {repo_name}: {e}")
                self.collection_stats['collection_errors'] += 1
        
        await self._close_session()
        return all_sources
    
    async def _search_platform(
        self, 
        repo_name: str, 
        platform_config: Dict[str, Any], 
        session: aiohttp.ClientSession
    ) -> List[Dict[str, Any]]:
        """Search for repositories on a specific platform.
        
        Args:
            repo_name: Name of the repository platform
            platform_config: Configuration for this platform
            session: aiohttp session for making requests
            
        Returns:
            List of source dictionaries from this platform
        """
        sources = []
        search_api = platform_config.get('search_api', '')
        
        for keyword in self.search_keywords[:self.max_repos_per_platform]:
            try:
                # GitHub-style search query
                query = f"{keyword}+in:name,description"
                search_url = f"{search_api}?q={query}&sort=stars&order=desc"
                
                async with session.get(search_url) as response:
                    if response.status == 200:
                        data = await response.json()
                        repo_sources = self._parse_search_results(
                            data, repo_name, keyword
                        )
                        sources.extend(repo_sources)
            except asyncio.TimeoutError:
                logger.warning(f"Timeout searching {repo_name} for keyword '{keyword}'")
            except Exception as e:
                logger.debug(f"Search failed for {repo_name} keyword '{keyword}': {e}")
        
        return sources
    
    def _parse_search_results(
        self, 
        data: Dict[str, Any], 
        repo_name: str, 
        keyword: str
    ) -> List[Dict[str, Any]]:
        """Parse search results into source dictionaries.
        
        Args:
            data: Raw API search response
            repo_name: Repository platform name
            keyword: Search keyword used
            
        Returns:
            List of source dictionaries
        """
        sources = []
        items = data.get('items', data.get('repositories', []))
        
        for item in items[:10]:  # Limit per keyword
            try:
                repo_url = item.get('html_url', item.get('url', ''))
                repo_name_val = item.get('name', item.get('full_name', ''))
                repo_description = item.get('description', '') or item.get('name', '')
                
                source = {
                    'name': repo_name_val,
                    'url': repo_url,
                    'source': repo_name,
                    'type': 'code_repository',
                    'channel_name': f"{repo_name_val} ({keyword})",
                    'description': repo_description,
                }
                sources.append(source)
            except Exception as e:
                logger.debug(f"Error parsing search result: {e}")
        
        return sources
    
    async def validate_source(self, source: Dict[str, Any]) -> bool:
        """Validate a code repository source.
        
        Validates that the source has a valid URL and repository name.
        
        Args:
            source: Source dictionary to validate
            
        Returns:
            True if the source is valid
        """
        url = source.get('url', '')
        if not url:
            return False
        
        # Must have valid URL format
        if not url.lower().startswith(('http://', 'https://', 'git://', 'ssh://')):
            return False
        
        # Source with valid URL is valid for code repository purposes
        return True
    
    async def run(self) -> List[Dict[str, Any]]:
        """Run the Code Repository collector.
        
        Returns:
            List of validated code repository sources
        """
        logger.info(f"Starting CodeRepositoryCollector {self.name} with {len(self.repositories)} platforms")
        
        self.discovered_sources = await self.collect_sources()
        
        # Validate sources
        self.validated_sources = []
        for source in self.discovered_sources:
            is_valid = await self.validate_source(source)
            if is_valid:
                self.validated_sources.append(source)
        
        stats = self.get_stats()
        logger.info(f"CodeRepositoryCollector complete: {stats['valid_sources']} valid out of {stats['total_collected']} total")
        
        return self.validated_sources
    
    def get_stats(self) -> Dict[str, Any]:
        """Get Code Repository collector statistics."""
        return {
            'collector_name': self.name,
            'platforms_configured': len(self.repositories),
            'total_collected': self.collection_stats.get('total_collected', 0),
            'valid_sources': self.collection_stats.get('valid_sources', 0),
        }