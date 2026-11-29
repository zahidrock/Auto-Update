"""Dynamically load auto-generated scraper classes."""

import importlib
import inspect
import pkgutil
from typing import List, Optional, Type

from src.scrapers.base_scraper import BaseScraper
from src.utils.http_client import HttpClient
from src.utils.logger import logger


def load_generated_scrapers(http_client: Optional[HttpClient] = None) -> List[BaseScraper]:
    """Import every scraper class written under src.scrapers.generated."""
    instances: List[BaseScraper] = []
    try:
        import src.scrapers.generated as generated_pkg
    except ImportError:
        return instances

    for module_info in pkgutil.iter_modules(generated_pkg.__path__):
        if module_info.name.startswith("_"):
            continue
        module_name = f"src.scrapers.generated.{module_info.name}"
        try:
            module = importlib.import_module(module_name)
            importlib.reload(module)
        except Exception as exc:
            logger.warning(f"Failed to import generated scraper {module_name}: {exc}")
            continue

        for _, obj in inspect.getmembers(module, inspect.isclass):
            if obj is BaseScraper or not issubclass(obj, BaseScraper):
                continue
            if obj.__module__ != module.__name__:
                continue
            try:
                instances.append(obj(http_client=http_client))
            except Exception as exc:
                logger.warning(f"Failed to instantiate {obj.__name__}: {exc}")

    if instances:
        logger.info(f"Loaded {len(instances)} auto-generated scraper tool(s)")
    return instances
