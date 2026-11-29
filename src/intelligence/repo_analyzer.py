"""Repo Analyzer that orchestrates reading and extracting knowledge from a repository."""

from typing import Any, Dict, List, Optional
from src.intelligence.code_parser import CodeParser
from src.intelligence.m3u_analyzer import M3UAnalyzer
from src.intelligence.github_discoverer import GitHubDiscoverer
from src.utils.logger import logger


class RepoAnalyzer:
    """Analyzes a single GitHub repository for IPTV intelligence."""

    INTERESTING_EXTENSIONS = (
        ".py", ".js", ".m3u", ".m3u8", ".json", ".yaml", ".yml", ".sh"
    )

    def __init__(self, discoverer: Optional[GitHubDiscoverer] = None):
        self.discoverer = discoverer or GitHubDiscoverer()
        self.code_parser = CodeParser()
        self.m3u_analyzer = M3UAnalyzer()

    def analyze_repo(self, repo_info: Dict[str, Any], max_files: int = 15) -> Dict[str, Any]:
        """Analyze a repository and extract all streaming intelligence."""
        owner = repo_info["owner"]
        repo = repo_info["name"]
        full_name = repo_info["full_name"]

        logger.info(f"Analyzing repo: {full_name}")

        knowledge = {
            "repo": full_name,
            "stars": repo_info.get("stars", 0),
            "updated_at": repo_info.get("updated_at"),
            "discovered_urls": [],
            "cdn_domains": [],
            "api_endpoints": [],
            "url_patterns": [],
            "headers_used": {},
            "regex_patterns": [],
        }

        try:
            contents = self.discoverer.get_repo_contents(owner, repo)
            files_analyzed = 0

            for item in contents:
                if files_analyzed >= max_files:
                    break

                if item.get("type") != "file":
                    continue

                filename = item.get("name", "")
                download_url = item.get("download_url")

                if not download_url:
                    continue

                if not any(filename.lower().endswith(ext) for ext in self.INTERESTING_EXTENSIONS):
                    continue

                content = self.discoverer.get_file_content(download_url)
                if not content:
                    continue

                files_analyzed += 1

                # Parse based on file type
                if filename.lower().endswith((".m3u", ".m3u8")):
                    m3u_data = self.m3u_analyzer.analyze(content)
                    knowledge["cdn_domains"].extend(m3u_data.get("unique_domains", []))
                    knowledge["url_patterns"].extend(m3u_data.get("url_patterns", []))

                elif filename.lower().endswith((".py", ".js", ".sh")):
                    urls = self.code_parser.extract_urls(content)
                    cdns = self.code_parser.extract_cdn_domains(content)
                    apis = self.code_parser.extract_api_endpoints(content)
                    headers = self.code_parser.extract_headers_used(content)
                    patterns = self.code_parser.extract_patterns(content)

                    knowledge["discovered_urls"].extend(urls)
                    knowledge["cdn_domains"].extend(cdns)
                    knowledge["api_endpoints"].extend(apis)
                    knowledge["headers_used"].update(headers)
                    knowledge["regex_patterns"].extend(patterns)

            # Deduplicate
            knowledge["discovered_urls"] = list(set(knowledge["discovered_urls"]))
            knowledge["cdn_domains"] = list(set(knowledge["cdn_domains"]))
            knowledge["api_endpoints"] = list(set(knowledge["api_endpoints"]))
            knowledge["url_patterns"] = list(set(knowledge["url_patterns"]))
            knowledge["regex_patterns"] = list(set(knowledge["regex_patterns"]))

            logger.info(
                f"Repo {full_name}: found {len(knowledge['discovered_urls'])} URLs, "
                f"{len(knowledge['cdn_domains'])} CDN domains"
            )

        except Exception as e:
            logger.error(f"Error analyzing repo {full_name}: {e}")

        return knowledge
