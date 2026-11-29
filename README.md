# 📺 IPTV AutoBot — Self-Learning Stream Collector

[![Auto-Update Playlist](https://github.com/zahidrock/Auto-Update/actions/workflows/update-playlist.yml/badge.svg)](https://github.com/zahidrock/Auto-Update/actions/workflows/update-playlist.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-blue.svg)](https://www.python.org/)

An autonomous, **self-learning IPTV collection bot** that scrapes, validates, and maintains **Bangla, Hindi, and English** TV channels directly from public streaming sources — completely automated via GitHub Actions.

> 💡 **Key Principle:** The bot **does not copy other people's playlists**. It uses a **Self-Learning Intelligence Engine** to discover scraping techniques and stream sources from open-source projects, then scrapes the sources directly to build original playlists.

---

## 📡 Live Playlist Links

You can use these direct raw URLs in any IPTV player (VLC, TiviMate, OTT Navigator, Kodi, etc.):

| Playlist | Raw Link | Description |
|---|---|---|
| **🌐 All Channels** | `https://raw.githubusercontent.com/zahidrock/Auto-Update/main/output/playlist.m3u` | Combined full playlist |
| **🇧🇩 Bangladeshi All** | `https://raw.githubusercontent.com/zahidrock/Auto-Update/main/output/bd_channels.m3u` | All BD National, Entertainment, News, Sports |
| **🎬 Hindi Movies** | `https://raw.githubusercontent.com/zahidrock/Auto-Update/main/output/hindi_movies.m3u` | Star Gold, Sony Max, Zee Cinema, &pictures, etc. |
| **🎵 Hindi Music** | `https://raw.githubusercontent.com/zahidrock/Auto-Update/main/output/hindi_music.m3u` | 9XM, MTV India, Zing, Mastiii, Zoom, etc. |
| **🎥 Kolkata Movies** | `https://raw.githubusercontent.com/zahidrock/Auto-Update/main/output/kolkata_movies.m3u` | Jalsha Movies, Zee Bangla Cinema, Colors Bangla |
| **🎶 Kolkata Music** | `https://raw.githubusercontent.com/zahidrock/Auto-Update/main/output/kolkata_music.m3u` | Sangeet Bangla, Dhoom Music, Bangla Talkies |
| **🍿 English Movies** | `https://raw.githubusercontent.com/zahidrock/Auto-Update/main/output/english_movies.m3u` | HBO, Star Movies, Sony PIX, Movies Now, etc. |
| **🎸 English Music** | `https://raw.githubusercontent.com/zahidrock/Auto-Update/main/output/english_music.m3u` | MTV Live, Club MTV, VH1, Trace Urban, etc. |
| **📋 EPG Guide** | `https://raw.githubusercontent.com/zahidrock/Auto-Update/main/output/epg.xml` | XMLTV electronic program guide |
| **📊 JSON API** | `https://raw.githubusercontent.com/zahidrock/Auto-Update/main/output/channels.json` | Full channel metadata |

---

## 🧠 How Self-Learning Intelligence Works

```mermaid
flowchart TD
    A[GitHub Search API] --> B[Find IPTV repos & scrapers]
    B --> C[Analyze code & configs]
    C --> D[Extract source URLs & CDN patterns]
    D --> E[Knowledge Store: data/]
    E --> F[Dynamic Scraper]
    F --> G[Direct Source Scraping]
    G --> H[Async Health Check]
    H --> I[Smart Deduplication]
    I --> J[Generate Playlists & Reports]
```

1. **Repo Discovery:** The bot searches GitHub for repositories containing IPTV scrapers and playlists
2. **Code Analysis:** Parses Python, JavaScript, and config files to discover stream URL patterns and endpoints
3. **Pattern Learning:** Identifies CDN base URLs, stream paths, and token structures
4. **Autonomous Scraping:** Directly requests streams from discovered sources — never copying playlists wholesale
5. **Continuous Adaptation:** Each cycle refines the knowledge base, learning new sources and retiring dead ones

---

## 🚀 Features

- 🔄 **Fully Automated:** Runs every 6 hours via GitHub Actions — zero maintenance required
- 🤖 **Autonomous Scraper Synthesis:** The intelligence engine analyzes newly learned stream hosts and autonomously writes new scraper Python modules under `src/scrapers/generated/` to continuously grow channel harvest tools
- 🔐 **Token & DRM Auto-Refresh Engine:** Automatically detects and renews expired stream tokens (Akamai EdgeAuth `hdnts`, Wowza `wmsAuthSign`, Flussonic, epoch timestamp tokens) and formats Kodi/IPTV `#KODIPROP` DRM metadata tags (Widevine DASH MPD & Clearkey)
- 🚫 **Strict Radio Exclusion:** Radio stations, FM frequencies, Betar broadcasts, and audio-only streams are strictly banned and excluded across all pipelines
- ⚡ **Multi-Level Health Checks:** Validates stream headers and HLS manifests with 50+ concurrent async checks
- 🧹 **Smart Deduplication:** Removes duplicates via URL normalization and fuzzy channel name matching
- 🎯 **Target Playlists:** Focused solely on Bangladeshi All, Hindi Movies & Music (premium-focused), Kolkata Movies & Music, and English Movies & Music (premium-focused)
- 📺 **Multi-Format Output:** Combined M3U, category-specific M3U, XMLTV EPG, and JSON metadata
- 📊 **Detailed Reporting:** Generates human-readable run reports with success rates and source statistics

---

## 🛠️ Local Development

### Prerequisites

- Python 3.11+
- Git

### Installation

```bash
# Clone the repository
git clone https://github.com/zahidrock/Auto-Update.git
cd Auto-Update

# Install dependencies
pip install -r requirements.txt

# Run the complete pipeline
python -m src.main
```

Output files will be generated in the `output/` directory.

---

## ⚙️ Configuration

Edit `config.yaml` to customize:

- **Check concurrency** and timeouts
- **Search queries** for GitHub self-learning
- **Enabled languages** and categories
- **Rate limiting** and request delays

---

## 📜 License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.
