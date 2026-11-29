"""IPTV AutoBot Main Orchestrator.

Ties together:
1. Self-Learning Intelligence (learns new sources from GitHub)
2. Scrapers (Bangla, Hindi, English, Dynamic)
3. Health Check & Validation
4. Smart Deduplication
5. Output Builders (M3U, JSON, EPG)
6. Reports & Analytics
"""

import asyncio
import os
import time
from typing import Dict, List
from src.analytics.learning_reporter import LearningReporter
from src.analytics.reporter import Reporter
from src.builders.epg_builder import EPGBuilder
from src.builders.json_builder import JSONBuilder
from src.builders.m3u_builder import M3UBuilder
from src.config import load_config
from src.intelligence.engine import IntelligenceEngine
from src.models import Channel
from src.scrapers.bangla.bangla_news_scraper import BanglaNewsScraper
from src.scrapers.bangla.bdix_scraper import BDIXScraper
from src.scrapers.bangla.btv_scraper import BTVScraper
from src.scrapers.dynamic_scraper import DynamicScraper
from src.scrapers.generated_loader import load_generated_scrapers
from src.scrapers.english.english_movies_scraper import EnglishMoviesScraper
from src.scrapers.english.english_music_scraper import EnglishMusicScraper
from src.scrapers.hindi.hindi_movies_scraper import HindiMoviesScraper
from src.scrapers.hindi.hindi_music_scraper import HindiMusicScraper
from src.scrapers.kolkata.kolkata_movies_scraper import KolkataMoviesScraper
from src.scrapers.kolkata.kolkata_music_scraper import KolkataMusicScraper
from src.utils.helpers import classify_target_channel, is_radio_channel
from src.protection.token_engine import TokenProtectionEngine
from src.utils.http_client import HttpClient
from src.utils.logger import logger
from src.validators.deduplicator import Deduplicator
from src.validators.health_check import HealthChecker


async def run_pipeline():
    """Execute complete IPTV collection, validation, and generation pipeline."""
    start_time = time.time()
    logger.info("==========================================")
    logger.info("   IPTV Auto-Collection Bot Starting      ")
    logger.info("==========================================")

    config = load_config()
    http_client = HttpClient(timeout=10)

    # ----------------------------------------------------
    # Step 1: Self-Learning Intelligence Cycle
    # ----------------------------------------------------
    learning_results = {}
    if config.get("intelligence", {}).get("enabled", True):
        logger.info("\n--- Phase 1: Self-Learning Intelligence ---")
        try:
            engine = IntelligenceEngine(github_token=os.environ.get("GITHUB_TOKEN"))
            learning_results = engine.run_learning_cycle(max_queries=2)
            LearningReporter().generate_report(learning_results)
        except Exception as e:
            logger.warning(f"Self-learning cycle encountered an issue: {e}")

    # ----------------------------------------------------
    # Step 2: Channel Scraping (All Sources)
    # ----------------------------------------------------
    logger.info("\n--- Phase 2: Targeted Channel Scraping ---")
    scrapers = [
        # 1. Bangladeshi All Channels
        BDIXScraper(http_client=http_client),
        BanglaNewsScraper(http_client=http_client),
        BTVScraper(http_client=http_client),
        # 2. Hindi Movies & Music (focus on paid/premium)
        HindiMoviesScraper(http_client=http_client),
        HindiMusicScraper(http_client=http_client),
        # 3. Kolkata Bangla Movies & Music
        KolkataMoviesScraper(http_client=http_client),
        KolkataMusicScraper(http_client=http_client),
        # 4. English Movies & Music (focus on paid/premium)
        EnglishMoviesScraper(http_client=http_client),
        EnglishMusicScraper(http_client=http_client),
        # 5. Dynamic (Discovered & Learned from GitHub intelligence)
        DynamicScraper(http_client=http_client),
    ]
    # 6. Auto-generated scraper tools written by the intelligence engine
    scrapers.extend(load_generated_scrapers(http_client=http_client))

    scrape_tasks = [s.run() for s in scrapers]
    scrape_results = await asyncio.gather(*scrape_tasks)

    all_channels: List[Channel] = []
    sources_summary: Dict[str, int] = {}

    target_categories = {
        "bd_channels",
        "hindi_movies",
        "hindi_music",
        "kolkata_movies",
        "kolkata_music",
        "english_movies",
        "english_music",
    }

    for res in scrape_results:
        for ch in res.channels:
            # Strictly reject any radio or audio-only streams
            if is_radio_channel(ch.name, ch.group_title or "", ch.url):
                continue

            # Ensure channel matches target categories
            cat = ch.category
            if cat not in target_categories:
                detected_cat = classify_target_channel(ch.name, ch.group_title or "", ch.url)
                if detected_cat:
                    ch.category = detected_cat
                    cat = detected_cat

            if cat in target_categories:
                all_channels.append(ch)

        sources_summary[res.source_name] = len(res.channels)

    logger.info(f"Total raw target channels scraped: {len(all_channels)}")

    # ----------------------------------------------------
    # Step 2.5: Token & DRM Protection Auto-Refresh
    # ----------------------------------------------------
    logger.info("\n--- Phase 2.5: Token & DRM Protection Processing ---")
    token_engine = TokenProtectionEngine(http_client=http_client)
    all_channels = await token_engine.refresh_channels(all_channels)

    # ----------------------------------------------------
    # Step 3: Stream Health Check
    # ----------------------------------------------------
    logger.info("\n--- Phase 3: Stream Validation & Health Check ---")
    health_checker = HealthChecker(http_client=http_client, max_concurrent=50, token_engine=token_engine)
    active_channels, dead_channels = await health_checker.validate_channels(all_channels)

    # ----------------------------------------------------
    # Step 4: Deduplication
    # ----------------------------------------------------
    logger.info("\n--- Phase 4: Smart Deduplication ---")
    deduplicator = Deduplicator(similarity_threshold=0.85)
    deduped_channels = deduplicator.deduplicate(active_channels)

    # ----------------------------------------------------
    # Step 5: Playlist & Output Generation
    # ----------------------------------------------------
    logger.info("\n--- Phase 5: Building Playlists & Metadata ---")
    m3u_builder = M3UBuilder()
    m3u_builder.build_all(deduped_channels)

    json_builder = JSONBuilder()
    json_builder.build(deduped_channels)

    epg_builder = EPGBuilder()
    epg_builder.build(deduped_channels)

    # ----------------------------------------------------
    # Step 6: Reporting & Analytics
    # ----------------------------------------------------
    logger.info("\n--- Phase 6: Generating Run Reports ---")
    duration = time.time() - start_time
    reporter = Reporter()
    reporter.generate_report(
        total_discovered=len(all_channels),
        active_channels=deduped_channels,
        dead_channels=dead_channels,
        duration_seconds=duration,
        sources_summary=sources_summary,
    )

    await http_client.close()

    logger.info("==========================================")
    logger.info(f" Pipeline Complete in {duration:.2f}s! ")
    logger.info(f" Active Channels Saved: {len(deduped_channels)}")
    logger.info("==========================================")


def main():
    """Synchronous entry point."""
    asyncio.run(run_pipeline())


if __name__ == "__main__":
    main()
