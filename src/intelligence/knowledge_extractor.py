"""Knowledge Extractor and Store.

Consolidates and persists all learned intelligence into the data/ directory.
"""

import json
from pathlib import Path
from typing import Any, Dict, List
from src.config import get_project_root
from src.utils.logger import logger


class KnowledgeStore:
    """Manages persistent learned intelligence data files."""

    def __init__(self):
        self.data_dir = get_project_root() / "data"
        self.data_dir.mkdir(exist_ok=True)

        self.sources_file = self.data_dir / "learned_sources.json"
        self.patterns_file = self.data_dir / "learned_patterns.json"
        self.domains_file = self.data_dir / "learned_domains.json"
        self.repos_file = self.data_dir / "github_repos_index.json"

    def _load_json(self, path: Path, default: Any) -> Any:
        if path.exists():
            try:
                with open(path, "r", encoding="utf-8") as f:
                    return json.load(f)
            except Exception as e:
                logger.warning(f"Error reading {path}: {e}")
        return default

    def _save_json(self, path: Path, data: Any):
        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
        except Exception as e:
            logger.error(f"Error saving {path}: {e}")

    def get_sources(self) -> List[Dict[str, Any]]:
        return self._load_json(self.sources_file, [])

    def save_sources(self, sources: List[Dict[str, Any]]):
        self._save_json(self.sources_file, sources)

    def get_domains(self) -> List[str]:
        return self._load_json(self.domains_file, [])

    def save_domains(self, domains: List[str]):
        self._save_json(self.domains_file, domains)

    def get_patterns(self) -> List[str]:
        return self._load_json(self.patterns_file, [])

    def save_patterns(self, patterns: List[str]):
        self._save_json(self.patterns_file, patterns)

    def get_repo_index(self) -> Dict[str, Any]:
        return self._load_json(self.repos_file, {})

    def save_repo_index(self, index: Dict[str, Any]):
        self._save_json(self.repos_file, index)

    def merge_knowledge(self, knowledge_list: List[Dict[str, Any]]):
        """Merge newly discovered knowledge into persistent storage."""
        existing_sources = {s.get("url"): s for s in self.get_sources()}
        existing_domains = set(self.get_domains())
        existing_patterns = set(self.get_patterns())
        repo_index = self.get_repo_index()

        new_urls_count = 0

        for item in knowledge_list:
            repo_name = item.get("repo", "unknown")
            repo_index[repo_name] = {
                "stars": item.get("stars", 0),
                "updated_at": item.get("updated_at"),
            }

            for url in item.get("discovered_urls", []):
                if url not in existing_sources:
                    existing_sources[url] = {
                        "url": url,
                        "discovered_from": repo_name,
                        "source_type": "stream_url",
                        "status": "pending_check",
                    }
                    new_urls_count += 1

            for domain in item.get("cdn_domains", []):
                existing_domains.add(domain)

            for pattern in item.get("url_patterns", []):
                existing_patterns.add(pattern)

        self.save_sources(list(existing_sources.values()))
        self.save_domains(list(existing_domains))
        self.save_patterns(list(existing_patterns))
        self.save_repo_index(repo_index)

        logger.info(
            f"Knowledge merged: {new_urls_count} new sources, "
            f"{len(existing_domains)} total CDN domains, "
            f"{len(existing_patterns)} total URL patterns"
        )
