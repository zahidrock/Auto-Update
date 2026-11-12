from __future__ import annotations

import os
from typing import Dict, List

from scrapers import get_scrapers
from utils.config_loader import get_app_config
from utils.logger import setup_logger
from validators.health_check import health_check_channels
from validators.duplicate_handler import dedupe_by_url


def _pick_fastest_alive(channels: List[Dict], health_results: Dict[str, object]) -> List[Dict]:
    # health_check_channels already removes dead links.
    return channels


def generate_m3u(channels: List[Dict], output_path: str, group_by_category: bool, sort_alphabetically: bool, default_group: str) -> None:
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    # Normalize/format display
    def channel_key(c: Dict) -> str:
        name = (c.get("name") or "").strip()
        return name.lower() if sort_alphabetically else ""

    if sort_alphabetically:
        channels_sorted = sorted(channels, key=channel_key)
    else:
        channels_sorted = channels

    group_map: Dict[str, List[Dict]] = {}
    if group_by_category:
        for c in channels_sorted:
            grp = c.get("category") or default_group
            group_map.setdefault(grp, []).append(c)
        groups = sorted(group_map.keys(), key=lambda s: str(s).lower())
    else:
        group_map[default_group] = channels_sorted
        groups = [default_group]

    lines: List[str] = ["#EXTM3U"]
    for grp in groups:
        for c in group_map[grp]:
            name = (c.get("name") or "Unknown").replace('"', "'")
            logo = c.get("logo")
            group_title = grp or default_group
            attrs = [f'tvg-name="{name}"', *( [f'tvg-logo="{logo}"'] if logo else [] ), f'group-title="{group_title}"']
            lines.append(f"#EXTINF:-1 {' '.join(attrs)},{name}")
            lines.append(c["url"])

    tmp_path = output_path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines).strip() + "\n")
    os.replace(tmp_path, output_path)


def main() -> None:
    cfg = get_app_config("config.yaml")
    log_cfg = cfg.logging
    logger = setup_logger(
        level=str(log_cfg.get("level") or "INFO"),
        log_file=log_cfg.get("log_file"),
        max_bytes=int(log_cfg.get("max_bytes") or 10_485_760),
        backup_count=int(log_cfg.get("backup_count") or 3),
    )

    logger.info("Starting IPTV autobot run")

    scraper_list = []
    scrapers = get_scrapers(cfg)
    for name, scraper in scrapers.items():
        logger.info(f"Scraping source: {name}")
        try:
            channels = scraper.scrape()
            logger.info(f"Source {name} produced {len(channels)} channels")
            scraper_list.extend(channels)
        except Exception as e:
            logger.exception(f"Scraper failed for {name}: {e}")

    channels = scraper_list
    logger.info(f"Total raw channels: {len(channels)}")

    # Dedupe URLs before validation
    channels = dedupe_by_url(channels)
    logger.info(f"After initial dedupe: {len(channels)}")

    hc = cfg.health_check
    channels_alive, results = health_check_channels(
        channels,
        enabled=bool(hc.get("enabled", True)),
        timeout_per_link=float(hc.get("timeout_per_link") or 5.0),
        concurrent_requests=int(hc.get("concurrent_requests") or 10),
        retry_attempts=int(hc.get("retry_attempts") or 1),
        user_agent=hc.get("user_agent"),
    )

    logger.info(f"Alive channels after health check: {len(channels_alive)}")

    # Optimization: keep fastest alive (health_check removes dead; fastest not needed unless you have multiple URLs per name)
    channels_alive = _pick_fastest_alive(channels_alive, results)

    opt = cfg.optimization
    if opt.get("remove_duplicates", True):
        channels_alive = dedupe_by_url(channels_alive)

    playlist_cfg = cfg.playlist
    out_path = playlist_cfg.get("output_path") or "output/playlist.m3u"
    generate_m3u(
        channels_alive,
        out_path,
        group_by_category=bool(playlist_cfg.get("group_by_category", True)),
        sort_alphabetically=bool(playlist_cfg.get("sort_alphabetically", True)),
        default_group=str(playlist_cfg.get("default_group") or "General"),
    )

    logger.info(f"Playlist generated: {out_path}")


if __name__ == "__main__":
    main()
