"""GitHub Repository Discoverer for IPTV projects.

Searches GitHub API for public repositories related to IPTV, M3U playlists,
and stream scrapers to discover new sources and scraping techniques.
"""

import os
import urllib.parse
from typing import Any, Dict, List, Optional
import httpx
from src.utils.logger import logger


class GitHubDiscoverer:
    """Discovers IPTV-related repositories via GitHub Search API."""

    BASE_URL = "https://api.github.com"

    def __init__(self, token: Optional[str] = None):
        self.token = token or os.environ.get("GITHUB_TOKEN")
        self.headers = {
            "Accept": "application/vnd.github.v3+json",
            "User-Agent": "IPTV-AutoBot-Learner/1.0",
        }
        if self.token:
            self.headers["Authorization"] = f"token {self.token}"

    def search_repositories(
        self,
        query: str,
        sort: str = "updated",
        order: str = "desc",
        max_results: int = 30,
    ) -> List[Dict[str, Any]]:
        """Search GitHub for repositories matching query."""
        repos = []
        encoded_query = urllib.parse.quote(query)
        url = f"{self.BASE_URL}/search/repositories?q={encoded_query}&sort={sort}&order={order}&per_page={min(max_results, 100)}"

        try:
            with httpx.Client(timeout=15.0, headers=self.headers) as client:
                resp = client.get(url)
                if resp.status_code == 200:
                    data = resp.json()
                    items = data.get("items", [])
                    for item in items[:max_results]:
                        repos.append({
                            "full_name": item.get("full_name"),
                            "name": item.get("name"),
                            "owner": item.get("owner", {}).get("login"),
                            "html_url": item.get("html_url"),
                            "description": item.get("description", "") or "",
                            "stars": item.get("stargazers_count", 0),
                            "forks": item.get("forks_count", 0),
                            "updated_at": item.get("updated_at"),
                            "language": item.get("language"),
                            "default_branch": item.get("default_branch", "main"),
                        })
                    logger.info(f"Discovered {len(repos)} repos for query: '{query}'")
                elif resp.status_code == 403:
                    logger.warning("GitHub API rate limit exceeded")
                else:
                    logger.warning(f"GitHub API returned {resp.status_code}: {resp.text[:200]}")
        except Exception as e:
            logger.error(f"Error searching GitHub: {e}")

        return repos

    def get_repo_contents(
        self,
        owner: str,
        repo: str,
        path: str = "",
        ref: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Get contents of a repository path."""
        url = f"{self.BASE_URL}/repos/{owner}/{repo}/contents/{path}"
        params = {}
        if ref:
            params["ref"] = ref

        try:
            with httpx.Client(timeout=15.0, headers=self.headers) as client:
                resp = client.get(url, params=params)
                if resp.status_code == 200:
                    data = resp.json()
                    if isinstance(data, list):
                        return data
                    return [data]
        except Exception as e:
            logger.debug(f"Error getting contents for {owner}/{repo}/{path}: {e}")

        return []

    def get_file_content(self, download_url: str) -> Optional[str]:
        """Download raw file content from raw.githubusercontent.com."""
        try:
            with httpx.Client(timeout=20.0, follow_redirects=True) as client:
                resp = client.get(download_url)
                if resp.status_code == 200:
                    return resp.text
        except Exception as e:
            logger.debug(f"Error downloading {download_url}: {e}")
        return None
