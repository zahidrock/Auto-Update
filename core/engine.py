"""Core Engine for IPTV Source Discovery and Playlist Management

This module contains the main engine that orchestrates the entire
source discovery, validation, and playlist generation process.
"""

import asyncio
import logging
from typing import List, Dict, Optional
from pathlib import Path

# Configure logging
logger = logging.getLogger(__name__)


class SourceCollector:
    """Base class for all source collectors."""

    def __init__(self, name: str, config: Optional[dict] = None):
        self.name = name
        self.config = config or {}
        self.discovered_sources: List[dict] = []
        self.validated_sources: List[dict] = []

    async def collect(self) -> List[dict]:
        """Collect sources from this collector. Must be implemented by subclasses."""
        raise NotImplementedError

    async def validate(self, source: dict) -> bool:
        """Validate a source. Returns True if valid."""
        raise NotImplementedError

    async def run(self) -> List[dict]:
        """Run the collector: collect and validate sources."""
        self.discovered_sources = await self.collect()
        self.validated_sources = [
            s for s in self.discovered_sources
            if await self.validate(s)
        ]
        return self.validated_sources


class DiscoveryEngine:
    """Engine that discovers and ranks sources."""

    def __init__(self, collectors: Optional[List[SourceCollector]] = None):
        self.collectors = collectors or []
        self.all_sources: List[dict] = []
        self.ranked_sources: List[dict] = []

    def add_collector(self, collector: SourceCollector) -> None:
        """Add a source collector to the engine."""
        self.collectors.append(collector)

    async def discover(self) -> List[dict]:
        """Run all collectors to discover sources."""
        all_discovered = []
        for collector in self.collectors:
            try:
                sources = await collector.run()
                all_discovered.extend(sources)
                logger.info(f"Collector {collector.name} discovered {len(sources)} sources")
            except Exception as e:
                logger.error(f"Error running collector {collector.name}: {e}")
        self.all_sources = all_discovered
        return self.all_sources

    def rank_sources(self) -> List[dict]:
        """Rank discovered sources by quality and reliability."""
        # Simple ranking based on source metadata
        def rank_key(source: dict):
            # Priority factors: success_rate, freshness, quality
            success_rate = source.get('success_rate', 0)
            freshness = source.get('freshness', 0)
            quality = source.get('quality', 0)
            return success_rate * 0.5 + freshness * 0.3 + quality * 0.2

        self.ranked_sources = sorted(
            self.all_sources, key=rank_key, reverse=True
        )
        return self.ranked_sources


class ChannelMatcher:
    """Matches channels across different sources to remove duplicates."""

    def __init__(self):
        self.channel_map: Dict[str, List[dict]] = {}

    def add_stream(self, channel_name: str, stream: dict) -> None:
        """Add a stream to the channel map."""
        if channel_name not in self.channel_map:
            self.channel_map[channel_name] = []
        self.channel_map[channel_name].append(stream)

    def get_best_stream(self, channel_name: str) -> Optional[dict]:
        """Get the best stream for a channel based on ranking."""
        if channel_name not in self.channel_map:
            return None
        streams = self.channel_map[channel_name]
        if not streams:
            return None
        # Return first (best ranked) stream
        return streams[0]


class PlaylistGenerator:
    """Generates M3U playlists from validated sources."""

    def __init__(self, output_dir: Path):
        self.output_dir = output_dir
        self.output_dir.mkdir(parents=True, exist_ok=True)

    async def generate_master_playlist(self, streams: List[dict]) -> str:
        """Generate the master M3U playlist file."""
        master_path = self.output_dir / "master.m3u"
        lines = ["#EXTM3U"]
        for stream in streams:
            # Basic M3U format
            channel_name = stream.get('channel_name', 'Unknown')
            stream_url = stream.get('stream_url', '')
            lines.append(f"#EXTINF:-1 {channel_name}")
            lines.append(stream_url)
        master_path.write_text('\n'.join(lines))
        return str(master_path)

    async def generate_backup_playlist(self, streams: List[dict]) -> str:
        """Generate backup streams playlist."""
        backup_path = self.output_dir / "backup_streams.m3u"
        lines = ["#EXTM3U"]
        for stream in streams:
            # Filter for backup-quality streams
            if stream.get('quality', '') in ['low', 'medium']:
                channel_name = stream.get('channel_name', 'Unknown')
                stream_url = stream.get('stream_url', '')
                lines.append(f"#EXTINF:-1 {channel_name}")
                lines.append(stream_url)
        backup_path.write_text('\n'.join(lines))
        return str(backup_path)


class SystemOrchestrator:
    """Main orchestrator that runs the complete system pipeline."""

    def __init__(self):
        self.collectors: List[SourceCollector] = []
        self.discovery_engine: Optional[DiscoveryEngine] = None
        self.channel_matcher: Optional[ChannelMatcher] = None
        self.playlist_generator: Optional[PlaylistGenerator] = None
        self.database: Optional['DatabaseManager'] = None

    def add_collector(self, collector: SourceCollector) -> None:
        """Add a collector to the orchestrator."""
        self.collectors.append(collector)

    def set_discovery_engine(self, engine: DiscoveryEngine) -> None:
        """Set the discovery engine."""
        self.discovery_engine = engine
        self.discovery_engine.add_collector(self.collectors[0]) if self.collectors else None

    def set_channel_matcher(self, matcher: ChannelMatcher) -> None:
        """Set the channel matcher."""
        self.channel_matcher = matcher

    def set_playlist_generator(self, generator: PlaylistGenerator) -> None:
        """Set the playlist generator."""
        self.playlist_generator = generator

    def set_database(self, db: 'DatabaseManager') -> None:
        """Set the database manager."""
        self.database = db

    async def run_full_pipeline(self) -> dict:
        """Run the complete pipeline: discover, validate, match, and generate playlists."""
        logger.info("Starting full pipeline execution")

        # Phase 1: Discovery
        if self.discovery_engine:
            sources = await self.discovery_engine.discover()
            logger.info(f"Discovered {len(sources)} sources")

            # Phase 2: Channel matching
            if self.channel_matcher:
                for source in sources:
                    channel_name = source.get('channel_name', 'Unknown')
                    stream = source.get('stream', {})
                    if channel_name and stream:
                        self.channel_matcher.add_stream(channel_name, stream)
                logger.info(f"Matched channels: {len(self.channel_matcher.channel_map)}")

        # Phase 3: Generate playlists
        validated_streams = []
        if self.channel_matcher:
            for channel_name, streams in self.channel_matcher.channel_map.items():
                best_stream = self.channel_matcher.get_best_stream(channel_name)
                if best_stream:
                    validated_streams.append(best_stream)

        if self.playlist_generator and validated_streams:
            master_path = await self.playlist_generator.generate_master_playlist(validated_streams)
            backup_path = await self.playlist_generator.generate_backup_playlist(validated_streams)
            logger.info(f"Generated playlists: {master_path}, {backup_path}")

        # Phase 4: Database storage
        if self.database:
            for stream in validated_streams:
                await self.database.save_stream(stream)

        return {
            "discovered_sources": len(self.discovery_engine.all_sources) if self.discovery_engine else 0,
            "matched_channels": len(self.channel_matcher.channel_map) if self.channel_matcher else 0,
            "validated_streams": len(validated_streams),
            "master_playlist": master_path if self.playlist_generator else None,
            "backup_playlist": backup_path if self.playlist_generator else None,
        }