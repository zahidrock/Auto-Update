from __future__ import annotations

from typing import Dict

from .m3u_scraper import M3USourceScraper
from ._common import normalize_m3u_url
from .aynaott_scraper import AynaOTTScraper
from .jagobd_scraper import JagoBDScraper
from .dhakaflix_scraper import DhakaFLIXScraper
from .bdix_scraper import BDIXScraper
from .mrgify_scraper import MrgifyBDIXScraper


def get_scrapers(config) -> Dict[str, object]:
    enabled = config.scrapers
    scrapers: Dict[str, object] = {}

    if enabled.get("aynaott", {}).get("enabled", True):
        scrapers["aynaott"] = AynaOTTScraper(enabled.get("aynaott") or {})

    if enabled.get("jagobd", {}).get("enabled", True):
        scrapers["jagobd"] = JagoBDScraper(enabled.get("jagobd") or {})

    if enabled.get("dhakaflix", {}).get("enabled", True):
        scrapers["dhakaflix"] = DhakaFLIXScraper(enabled.get("dhakaflix") or {})

    if enabled.get("bdix", {}).get("enabled", True):
        scrapers["bdix"] = BDIXScraper(enabled.get("bdix") or {})

    if enabled.get("mrgify", {}).get("enabled", True):
        scrapers["mrgify"] = MrgifyBDIXScraper(enabled.get("mrgify") or {})

    return scrapers
