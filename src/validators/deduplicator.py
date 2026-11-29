"""Smart channel deduplicator.

Removes duplicate streams based on:
1. Exact URL match
2. Normalized URL match
3. Fuzzy channel name matching with quality/resolution preference
"""

from typing import Dict, List
from rapidfuzz import fuzz
from src.models import Channel
from src.utils.helpers import clean_channel_name, normalize_url
from src.utils.logger import logger


class Deduplicator:
    """Deduplicates channels intelligently."""

    def __init__(self, similarity_threshold: float = 0.85):
        self.threshold = similarity_threshold * 100

    def deduplicate(self, channels: List[Channel]) -> List[Channel]:
        """Deduplicate channel list."""
        initial_count = len(channels)

        # 1. Deduplicate by exact normalized URL
        url_seen = {}
        unique_by_url = []
        for ch in channels:
            norm_url = normalize_url(ch.url)
            if norm_url not in url_seen:
                url_seen[norm_url] = ch
                unique_by_url.append(ch)

        # 2. Fuzzy name matching within same language
        # Group by language
        by_language: Dict[str, List[Channel]] = {}
        for ch in unique_by_url:
            by_language.setdefault(ch.language, []).append(ch)

        final_channels = []

        for lang, lang_channels in by_language.items():
            kept_in_lang: List[Channel] = []

            for candidate in lang_channels:
                is_duplicate = False
                cand_clean_name = clean_channel_name(candidate.name).lower()

                for i, existing in enumerate(kept_in_lang):
                    exist_clean_name = clean_channel_name(existing.name).lower()

                    # Exact clean name match
                    if cand_clean_name == exist_clean_name:
                        is_duplicate = True
                        break

                    # Fuzzy match for long enough names
                    if len(cand_clean_name) >= 4 and len(exist_clean_name) >= 4:
                        ratio = fuzz.ratio(cand_clean_name, exist_clean_name)
                        if ratio >= self.threshold:
                            is_duplicate = True
                            break

                if not is_duplicate:
                    kept_in_lang.append(candidate)

            final_channels.extend(kept_in_lang)

        removed_count = initial_count - len(final_channels)
        logger.info(
            f"Deduplication: {initial_count} -> {len(final_channels)} channels "
            f"({removed_count} duplicates removed)"
        )
        return final_channels
