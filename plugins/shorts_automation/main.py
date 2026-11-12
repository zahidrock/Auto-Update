"""Main orchestrator for Shorts Automation."""
from __future__ import annotations
import os, sys, json, asyncio, argparse
from datetime import datetime, timezone
from pathlib import Path
from loguru import logger
from config import get_settings, init_config


async def process_content(source_url: str = None, topic: str = None,
                          language: str = "bilingual", schedule_at: str = None):
    """Main pipeline: scrape -> script -> voice -> video -> upload."""
    settings = get_settings()
    
    # Setup logging
    logger.add(
        "logs/pipeline_{time:YYYY-MM-DD}.log",
        rotation="10 MB",
        retention="7 days",
        level=settings.logging.level
    )
    
    logger.info("=" * 60)
    logger.info("SHORTS AUTOMATION PIPELINE STARTED")
    logger.info("=" * 60)
    
    try:
        # Step 1: Get content
        if source_url:
            logger.info(f"Step 1: Scraping URL: {source_url}")
            from scraper import WebScraper
            async with WebScraper() as scraper:
                content = await scraper.scrape_url(source_url)
            source_text = content.text
            topic = content.title
            images = content.images
        elif topic:
            logger.info(f"Step 1: Searching topic: {topic}")
            from scraper import TopicSearcher
            searcher = TopicSearcher()
            results = await searcher.search_topic(topic, num_results=3)
            if not results:
                logger.error("No search results found")
                return
            source_text = f"Topic: {topic}\n\n" + "\n".join(
                [r.get("snippet", "") for r in results if r.get("snippet")]
            )
            images = [r.get("link", "") for r in results if r.get("link")]
        else:
            logger.error("No source_url or topic provided")
            return
        
        logger.info(f"Content extracted: {len(source_text)} chars")
        
        # Step 2: Generate script
        logger.info("Step 2: Generating Shorts script")
        from script_writer import generate_short_script
        script = await generate_short_script(
            source_text, topic or "General", language, 45
        )
        logger.info(f"Script: {script.title} ({script.duration_estimate}s)")
        
        # Step 3: Generate voiceover
        logger.info("Step 3: Generating voiceover")
        from voice_generator import VoiceGenerator
        voice_gen = VoiceGenerator()
        
        if not await voice_gen.check_health():
            logger.error("VoiceStudio not running! Start it at http://localhost:3900")
            return
        
        voice_path = await voice_gen.generate_speech(
            script.script, language=language
        )
        logger.info(f"Voiceover saved: {voice_path}")
        
        # Step 4: Get background image
        bg_image = None
        if images:
            bg_image = images[0]
        else:
            bg_dir = Path(settings.paths.assets_dir) / "backgrounds"
            if bg_dir.exists():
                bg_files = list(bg_dir.glob("*.jpg")) + list(bg_dir.glob("*.png"))
                if bg_files:
                    bg_image = str(bg_files[0])
        
        # Step 5: Get background music
        bg_music = None
        music_dir = Path(settings.paths.assets_dir) / "music"
        if music_dir.exists():
            music_files = list(music_dir.glob("*.mp3"))
            if music_files:
                bg_music = str(music_files[0])
        
        # Step 6: Render video
        logger.info("Step 4: Rendering video")
        from video_renderer import render_shorts_video
        video_result = await render_shorts_video(
            text=script.script,
            voiceover_path=voice_path,
            background_image=bg_image,
            background_music=bg_music,
            title=script.title
        )
        
        if not video_result.success:
            logger.error(f"Video render failed: {video_result.error}")
            return
        
        logger.info(f"Video rendered: {video_result.video_path}")
        
        # Step 7: Upload
        logger.info("Step 5: Uploading")
        from uploader import VideoUploader
        uploader = VideoUploader()
        
        # Build description
        hashtags = " ".join(script.hashtags)
        full_description = f"{script.description}\n\n{hashtags}"
        
        results = await uploader.upload_both(
            video_result.video_path,
            script.title,
            full_description,
            script.hashtags,
            privacy="private",
            scheduled_at=schedule_at
        )
        
        for result in results:
            status = "OK" if result.success else "FAIL"
            logger.info(f"{result.platform}: {status} - {result.video_url}")
        
        logger.info("=" * 60)
        logger.info("PIPELINE COMPLETE")
        logger.info("=" * 60)
        
    except Exception as e:
        logger.exception(f"Pipeline failed: {e}")
        raise


def main():
    parser = argparse.ArgumentParser(description="Shorts Automation")
    parser.add_argument("--url", help="Website URL to scrape")
    parser.add_argument("--topic", help="Topic to search for")
    parser.add_argument("--language", default="bilingual", help="Voice language")
    parser.add_argument("--schedule", help="Schedule datetime (ISO format)")
    parser.add_argument("--config", help="Config file path")
    args = parser.parse_args()
    
    # Initialize config
    init_config(args.config)
    
    # Run pipeline
    asyncio.run(process_content(
        source_url=args.url,
        topic=args.topic,
        language=args.language,
        schedule_at=args.schedule
    ))


if __name__ == "__main__":
    main()