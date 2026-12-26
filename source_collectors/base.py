"""Base Source Collector Module

This module defines the base SourceCollector class that all specific
collectors must inherit from. It provides common functionality
and the interface that all collectors must implement.

Key Features:
- Standard collector interface
- Collection result formatting
- Validation hooks
- Configuration management
"""

import asyncio
import logging
from abc import ABC, abstractmethod
from typing import List, Dict, Any, Optional
from pathlib import Path

# Configure logging
logger = logging.getLogger(__name__)


class SourceCollector(ABC):
    """Abstract base class for all source collectors.
    
    Each collector is responsible for discovering sources from a
    specific category (OTT platforms, CDN providers, IPTV repositories, etc.).
    """
    
    def __init__(self, name: str, config: Optional[Dict[str, Any]] = None):
        """Initialize the source collector.
        
        Args:
            name: Unique identifier for this collector
            config: Optional configuration dictionary
        """
        self.name = name
        self.config = config or {}
        self.discovered_sources: List[Dict[str, Any]] = []
        self.validated_sources: List[Dict[str, Any]] = []
        self.collection_stats: Dict[str, Any] = {
            'total_collected': 0,
            'valid_sources': 0,
            'invalid_sources': 0,
            'last_collection': None,
            'collection_errors': 0,
        }
    
    @abstractmethod
    async def collect_sources(self) -> List[Dict[str, Any]]:
        """Collect sources from the specific source category.
        
        This method must be implemented by all subclasses.
        It should return a list of source dictionaries, each containing
        at minimum: name, url, and type.
        
        Returns:
            List of source dictionaries discovered from this category
        """
        pass
    
    @abstractmethod
    async def validate_source(self, source: Dict[str, Any]) -> bool:
        """Validate a single source.
        
        Subclasses should implement source-specific validation logic.
        Common validation includes URL accessibility, protocol support,
        and basic stream health checks.
        
        Args:
            source: Source dictionary to validate
            
        Returns:
            True if the source is valid, False otherwise
        """
        pass
    
    async def run(self) -> List[Dict[str, Any]]:
        """Run the complete collection cycle: collect and validate.
        
        Returns:
            List of validated sources ready for processing
        """
        logger.info(f"Starting collection for {self.name}")
        try:
            # Phase 1: Collect raw sources
            self.discovered_sources = await self.collect_sources()
            self.collection_stats['total_collected'] = len(self.discovered_sources)
            self.collection_stats['last_collection'] = asyncio.get_event_loop().time()
            
            # Phase 2: Validate sources
            self.validated_sources = []
            for source in self.discovered_sources:
                try:
                    is_valid = await self.validate_source(source)
                    if is_valid:
                        self.validated_sources.append(source)
                    else:
                        self.collection_stats['invalid_sources'] += 1
                except Exception as e:
                    logger.error(f"Validation error for source in {self.name}: {e}")
                    self.collection_stats['collection_errors'] += 1
            
            self.collection_stats['valid_sources'] = len(self.validated_sources)
            logger.info(f"{self.name} collection complete: {self.collection_stats['valid_sources']} valid out of {self.collection_stats['total_collected']} total")
            
            return self.validated_sources
            
        except Exception as e:
            logger.error(f"Critical error in {self.name} collector: {e}")
            self.collection_stats['collection_errors'] += 1
            return []

    def get_stats(self) -> Dict[str, Any]:
        """Get collection statistics for this collector."""
        return {
            'collector_name': self.name,
            'total_collected': self.collection_stats['total_collected'],
            'valid_sources': self.collection_stats['valid_sources'],
            'invalid_sources': self.collection_stats['invalid_sources'],
            'collection_errors': self.collection_stats['collection_errors'],
            'last_collection': self.collection_stats['last_collection'],
        }


class DiscoveryInterface:
    """Interface for interacting with the discovery engine.
    
    Provides methods for registering collectors and managing
    the discovery pipeline.
    """
    
    def __init__(self):
        self.collectors: List[SourceCollector] = []
        self.registered_types: set = set()
    
    def register_collector(self, collector: SourceCollector) -> None:
        """Register a collector with the discovery interface."""
        self.collectors.append(collector)
        source_type = collector.__class__.__name__
        self.registered_types.add(source_type)
        logger.info(f"Registered collector: {source_type}")
    
    async def run_all_collectors(self) -> Dict[str, List[Dict[str, Any]]]:
        """Run all registered collectors and return results."""
        results = {}
        for collector in self.collectors:
            try:
                validated = await collector.run()
                results[collector.name] = validated
            except Exception as e:
                logger.error(f"Error running collector {collector.name}: {e}")
                results[collector.name] = []
        return results