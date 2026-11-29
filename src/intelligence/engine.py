"""Self-Learning Intelligence Orchestrator.

Ties together GitHub Discovery, Repo Analysis, and Knowledge Persistence.
"""

from typing import Any, Dict, List, Optional
from src.config import load_config
from src.intelligence.github_discoverer import GitHubDiscoverer
from src.intelligence.repo_analyzer import RepoAnalyzer
from src.intelligence.knowledge_extractor import KnowledgeStore
from src.intelligence.scraper_synthesizer import ScraperSynthesizer
from src.utils.logger import logger


class IntelligenceEngine:
    """Main intelligence orchestrator for autonomous learning."""

    def __init__(self, github_token: Optional[str] = None):
        self.discoverer = GitHubDiscoverer(token=github_token)
        self.analyzer = RepoAnalyzer(discoverer=self.discoverer)
        self.store = KnowledgeStore()
        self.synthesizer = ScraperSynthesizer()

    def run_learning_cycle(self, max_queries: int = 4) -> Dict[str, Any]:
        """Execute one complete learning cycle."""
        config = load_config()
        queries = config.get("intelligence", {}).get("github_search_queries", [
            "iptv bangla m3u",
            "bdix iptv stream",
            "hindi iptv m3u",
            "free iptv english channels",
        ])

        results = {
            "queries_run": 0,
            "repos_analyzed": 0,
            "new_sources_discovered": 0,
            "scrapers_generated": [],
            "analyzed_repos": [],
        }

        all_knowledge: List[Dict[str, Any]] = []
        analyzed_repo_names = set(self.store.get_repo_index().keys())

        # Select subset of queries per cycle to stay within API rate limits
        selected_queries = queries[:max_queries]

        for query in selected_queries:
            results["queries_run"] += 1
            repos = self.discoverer.search_repositories(query, max_results=5)

            for repo in repos:
                full_name = repo["full_name"]
                if full_name in analyzed_repo_names:
                    continue

                analyzed_repo_names.add(full_name)
                knowledge = self.analyzer.analyze_repo(repo)
                all_knowledge.append(knowledge)
                results["repos_analyzed"] += 1
                results["analyzed_repos"].append(full_name)

        if all_knowledge:
            self.store.merge_knowledge(all_knowledge)

        # Always try to grow new scraper tools from the full learned source set
        try:
            generated = self.synthesizer.synthesize(self.store.get_sources())
            results["scrapers_generated"] = generated
        except Exception as exc:
            logger.warning(f"Scraper synthesis failed: {exc}")

        logger.info(
            f"Learning cycle complete: {results['repos_analyzed']} repos analyzed across "
            f"{results['queries_run']} queries, {len(results['scrapers_generated'])} scraper(s) written"
        )
        return results
