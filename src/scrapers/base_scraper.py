"""Abstract base scraper class that all channel scrapers inherit from."""

import abc
import time
from typing import List, Optional
from src.models import Channel, ScrapeResult
from src.utils.http_client import HttpClient
from src.utils.logger import logger


class BaseScraper(abc.ABC):
    """Abstract base class for all scrapers."""

    def __init__(self, name: str, language: str, http_client: Optional[HttpClient] = None):
        self.name = name
        self.language = language
        self.http = http_client or HttpClient()

    @abc.abstractmethod
    async def scrape(self) -> List[Channel]:
        """Perform scraping and return list of discovered channels."""
        pass

    async def run(self) -> ScrapeResult:
        """Run the scraper with timing and error handling."""
        start_time = time.time()
        result = ScrapeResult(source_name=self.name)

        try:
            logger.info(f"[{self.name}] Starting scrape...")
            channels = await self.scrape()
            result.channels = channels
            logger.info(f"[{self.name}] Scraped {len(channels)} channels successfully")
        except Exception as e:
            error_msg = f"[{self.name}] Error: {str(e)}"
            logger.error(error_msg)
            result.errors.append(error_msg)

        result.duration_seconds = round(time.time() - start_time, 2)
        return result
