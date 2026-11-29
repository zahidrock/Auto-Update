"""Dynamic Scraper that utilizes discovered sources from the Self-Learning Intelligence Engine."""

from typing import List, Optional
from src.intelligence.knowledge_extractor import KnowledgeStore
from src.models import Channel
from src.scrapers.base_scraper import BaseScraper
from src.utils.helpers import detect_category_from_name, detect_language_from_name
from src.utils.http_client import HttpClient
from src.utils.logger import logger


class DynamicScraper(BaseScraper):
    """Scrapes channels from dynamically discovered sources in data/learned_sources.json."""

    def __init__(self, http_client: Optional[HttpClient] = None):
        super().__init__(name="Learned Sources Scraper", language="multi", http_client=http_client)
        self.store = KnowledgeStore()

    async def scrape(self) -> List[Channel]:
        channels = []
        learned_sources = self.store.get_sources()

        logger.info(f"Loaded {len(learned_sources)} learned sources to evaluate")

        for item in learned_sources:
            url = item.get("url")
            if not url:
                continue

            # Derive channel name from URL
            # e.g., http://live.example.com/btv/index.m3u8 -> btv
            parts = url.split("/")
            name_candidate = "Stream"
            for part in reversed(parts):
                clean_part = part.replace(".m3u8", "").replace(".ts", "").replace(".mpd", "").strip()
                if clean_part and clean_part.lower() not in ("index", "master", "playlist", "chunklist", "live"):
                    name_candidate = clean_part.replace("_", " ").replace("-", " ").title()
                    break

            from src.utils.helpers import classify_target_channel, is_radio_channel
            if is_radio_channel(name_candidate, "", url):
                continue
            target_category = classify_target_channel(name_candidate, "", url)
            if not target_category:
                # Skip streams that don't match the user's specific target channel list
                continue

            lang = detect_language_from_name(name_candidate)

            channels.append(Channel(
                name=name_candidate,
                url=url,
                language=lang,
                category=target_category,
                group_title=target_category.replace("_", " ").title(),
                source_name=f"Learned ({item.get('discovered_from', 'unknown')})",
                tvg_name=name_candidate,
            ))

        return channels
