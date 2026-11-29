# IPTV Auto-Collection Bot — Architecture Plan v3 (Self-Learning)

## Overview

An **intelligent, self-learning** IPTV bot that runs via **GitHub Actions**. It autonomously discovers new channel sources by mining GitHub repositories, learns scraping techniques from open-source IPTV projects, collects **Bangla, Hindi, and English** channels directly from streaming sources, validates them, and outputs clean playlists — all automatically.

> **Key Principle:** The bot does NOT copy playlists. It **learns HOW to scrape** from other projects, discovers **WHERE to scrape** from GitHub intelligence, then **scrapes the sources itself** to build its own original playlist.

---

## Self-Learning Intelligence — The Core Innovation

### How It Works

```mermaid
flowchart TD
    A[GitHub Search API] --> B[Find IPTV-related repos]
    B --> C[Analyze repo contents]

    C --> C1[Extract source URLs from scripts]
    C --> C2[Learn scraping patterns and techniques]
    C --> C3[Find CDN URL patterns]
    C --> C4[Discover API endpoints]
    C --> C5[Extract regex patterns for stream detection]

    C1 --> D[Source Knowledge Base]
    C2 --> D
    C3 --> D
    C4 --> D
    C5 --> D

    D --> E[Rank sources by freshness and reliability]
    E --> F[Feed into Channel Scrapers]
    F --> G[Scrape sources directly]
    G --> H[Validate and build playlist]

    D --> I[data/learned_sources.json]
    D --> J[data/learned_patterns.json]
    D --> K[data/github_repos_index.json]
```

### Self-Learning Pipeline Detail

#### Step 1: GitHub Repo Discovery

The bot searches GitHub for IPTV-related repositories using multiple search queries:

**Search Queries:**
- `iptv bangla m3u`
- `iptv bangladesh playlist`
- `bdix iptv stream`
- `bangla tv channel live`
- `hindi iptv m3u playlist`
- `indian iptv channels`
- `jiotv stream url`
- `dd free dish m3u`
- `free iptv english channels`
- `iptv scraper python`
- `m3u8 stream collector`
- `iptv auto update`
- `live tv stream url extractor`
- `hls stream finder`

**Search Targets:**
- Repository names and descriptions
- Code content (Python, JavaScript, Shell scripts)
- M3U/M3U8 files
- JSON/YAML config files
- README files with source documentation

#### Step 2: Repo Analysis Engine

For each discovered repo, the bot:

1. **Reads Python/JS scraper scripts** — extracts target URLs, parsing logic, regex patterns
2. **Reads M3U files** — extracts stream URL domains and CDN patterns (NOT the URLs themselves)
3. **Reads config files** — finds source website lists, API keys patterns, CDN base URLs
4. **Reads README** — finds documented sources and instructions
5. **Checks recency** — last commit date, is the repo actively maintained?
6. **Checks stars/forks** — popularity as quality signal

#### Step 3: Knowledge Extraction

From analyzed repos, the bot extracts:

| Knowledge Type | Example | Stored In |
|---|---|---|
| **Source URLs** | `https://bdixstreamer.com/api/channels` | `learned_sources.json` |
| **CDN Patterns** | `live{N}.cdn.example.com/ch{ID}/index.m3u8` | `learned_patterns.json` |
| **Regex Patterns** | `r"https?://[^\"]+\.m3u8"` | `learned_patterns.json` |
| **API Endpoints** | `/api/v1/channels`, `/live/stream/{id}` | `learned_sources.json` |
| **Scraping Techniques** | iframe chain following, JS eval extraction | `learned_techniques.json` |
| **Channel Metadata** | channel names, logo URLs, categories | `learned_channels.json` |
| **Domain Allowlist** | known streaming CDN domains | `learned_domains.json` |

#### Step 4: Source Ranking

Each discovered source gets scored:

```
Score = (freshness * 0.3) + (reliability * 0.3) + (channel_count * 0.2) + (repo_quality * 0.2)

freshness:    How recently the source was updated (0-1)
reliability:  Historical success rate of streams from this source (0-1)
channel_count: How many working channels came from this source (0-1)
repo_quality:  Stars, forks, last commit recency of the GitHub repo (0-1)
```

#### Step 5: Continuous Learning

Every run, the bot:
- Searches for **new GitHub repos** (only repos updated in last 30 days)
- Re-analyzes **previously found repos** for changes
- Updates source scores based on **which sources produced working streams**
- **Removes sources** that consistently produce dead streams
- Discovers **new CDN patterns** by analyzing URLs from successful scrapes

---

## Full System Architecture

```mermaid
flowchart TD
    CRON[GitHub Actions - Every 6 hours] --> MAIN[main.py Orchestrator]

    MAIN --> LEARN[Self-Learning Engine]
    MAIN --> SCRAPE[Channel Scrapers]
    MAIN --> VALIDATE[Multi-Level Validator]
    MAIN --> BUILD[Playlist Builder]
    MAIN --> REPORT[Analytics Engine]

    LEARN --> L1[GitHub Repo Discoverer]
    LEARN --> L2[Repo Analyzer]
    LEARN --> L3[Knowledge Extractor]
    LEARN --> L4[Source Ranker]
    LEARN --> L5[Pattern Learner]

    L1 --> KB[Knowledge Base - data/]

    SCRAPE --> S1[Bangla Scrapers]
    SCRAPE --> S2[Hindi Scrapers]
    SCRAPE --> S3[English Scrapers]
    SCRAPE --> S4[Dynamic Scrapers - from learned sources]
    SCRAPE --> S5[Generic Extraction Engine]

    KB --> S4

    VALIDATE --> V1[HTTP HEAD check]
    VALIDATE --> V2[HLS manifest validation]
    VALIDATE --> V3[Quality detection]
    VALIDATE --> V4[Smart deduplication]
    VALIDATE --> V5[Geo-availability check]

    BUILD --> B1[Combined M3U]
    BUILD --> B2[Language-split M3U files]
    BUILD --> B3[Category-split M3U files]
    BUILD --> B4[EPG XML]
    BUILD --> B5[JSON metadata]
    BUILD --> B6[Channel logos]

    REPORT --> R1[Run report]
    REPORT --> R2[Learning report - new sources found]
    REPORT --> R3[Source reliability scores]
    REPORT --> R4[Historical trends]

    B1 --> GIT[Git auto-commit and push]
    B2 --> GIT
    B3 --> GIT
    B4 --> GIT
    B5 --> GIT
    R1 --> GIT
```

---

## Enhanced Directory Structure

```
Auto-Update/
├── .github/
│   └── workflows/
│       └── update-playlist.yml          # Main scheduled workflow
├── src/
│   ├── __init__.py
│   ├── main.py                          # Entry point / orchestrator
│   ├── config.py                        # Configuration loader
│   ├── models.py                        # Data models
│   ├── intelligence/                    # Self-Learning Engine
│   │   ├── __init__.py
│   │   ├── github_discoverer.py         # Search GitHub for IPTV repos
│   │   ├── repo_analyzer.py             # Analyze repo contents
│   │   ├── knowledge_extractor.py       # Extract sources, patterns, techniques
│   │   ├── source_ranker.py             # Score and rank sources
│   │   ├── pattern_learner.py           # Learn CDN/URL patterns
│   │   ├── code_parser.py               # Parse Python/JS scraper code
│   │   └── m3u_analyzer.py              # Analyze M3U files for domain patterns
│   ├── scrapers/
│   │   ├── __init__.py
│   │   ├── base_scraper.py              # Abstract base scraper
│   │   ├── dynamic_scraper.py           # Scraper that uses learned sources
│   │   ├── bangla/
│   │   │   ├── __init__.py
│   │   │   ├── bdix_scraper.py          # BDIX streaming endpoints
│   │   │   ├── bangla_ott_scraper.py    # Bangla OTT platforms
│   │   │   ├── btv_scraper.py           # BTV and state TV
│   │   │   ├── bangla_news_scraper.py   # Bangla news channels
│   │   │   ├── radio_bangla_scraper.py  # Bangla radio streams
│   │   │   └── isp_stream_scraper.py    # ISP-hosted streams
│   │   ├── hindi/
│   │   │   ├── __init__.py
│   │   │   ├── dd_freedish_scraper.py   # DD Free Dish channels
│   │   │   ├── prasar_bharati_scraper.py
│   │   │   ├── jiotv_public_scraper.py
│   │   │   ├── hindi_news_scraper.py
│   │   │   ├── hindi_music_scraper.py
│   │   │   └── radio_hindi_scraper.py
│   │   ├── english/
│   │   │   ├── __init__.py
│   │   │   ├── news_live_scraper.py
│   │   │   ├── public_broadcast_scraper.py
│   │   │   ├── sports_free_scraper.py
│   │   │   ├── music_tv_scraper.py
│   │   │   ├── documentary_scraper.py
│   │   │   └── radio_english_scraper.py
│   │   ├── multi/
│   │   │   ├── __init__.py
│   │   │   ├── satellite_fta_scraper.py
│   │   │   ├── cdn_pattern_scraper.py
│   │   │   └── youtube_live_scraper.py
│   │   └── extractors/
│   │       ├── __init__.py
│   │       ├── hls_extractor.py
│   │       ├── dash_extractor.py
│   │       ├── js_parser.py
│   │       ├── iframe_resolver.py
│   │       └── api_prober.py
│   ├── validators/
│   │   ├── __init__.py
│   │   ├── health_check.py
│   │   ├── deduplicator.py
│   │   ├── geo_checker.py
│   │   └── quality_detector.py
│   ├── builders/
│   │   ├── __init__.py
│   │   ├── m3u_builder.py
│   │   ├── epg_builder.py
│   │   ├── json_builder.py
│   │   └── category_builder.py
│   ├── analytics/
│   │   ├── __init__.py
│   │   ├── reporter.py
│   │   ├── learning_reporter.py         # Report on self-learning results
│   │   ├── trend_tracker.py
│   │   └── source_reliability.py
│   └── utils/
│       ├── __init__.py
│       ├── logger.py
│       ├── http_client.py
│       ├── user_agents.py
│       ├── rate_limiter.py
│       ├── logo_fetcher.py
│       └── helpers.py
├── output/
│   ├── playlist.m3u                     # Combined playlist
│   ├── bangla.m3u
│   ├── hindi.m3u
│   ├── english.m3u
│   ├── sports.m3u
│   ├── news.m3u
│   ├── music.m3u
│   ├── radio.m3u
│   ├── epg.xml
│   ├── channels.json
│   ├── report.md
│   └── learning_report.md              # Self-learning run report
├── data/
│   ├── learned_sources.json             # Discovered source URLs
│   ├── learned_patterns.json            # Discovered CDN/URL patterns
│   ├── learned_techniques.json          # Discovered scraping techniques
│   ├── learned_channels.json            # Known channel metadata
│   ├── learned_domains.json             # Known streaming CDN domains
│   ├── github_repos_index.json          # Index of analyzed repos
│   ├── source_scores.json              # Source reliability scores
│   ├── logo_cache.json
│   └── stats/
│       └── history.json
├── config.yaml
├── requirements.txt
├── .gitignore
└── README.md
```

---

## Comprehensive Source Strategy

### Hardcoded Sources (Always Scraped)

#### Bangla (8+)
| # | Source | Type | Channels |
|---|---|---|---|
| 1 | BDIX Streaming Endpoints | CDN Pattern | BTV, ATN, NTV, Channel i, Somoy |
| 2 | Bangla OTT Web Players | Web Scrape | OTT platform embedded players |
| 3 | BTV Official | Web/API | Bangladesh Television |
| 4 | Bangla News Channels | Web Scrape | ATN News, NTV, Independent, Channel 24 |
| 5 | ISP-Hosted Streams | CDN Pattern | ISP CDN streams |
| 6 | Bangla Radio | Web/API | BBC Bangla, Radio Foorti, ABC Radio |
| 7 | Religious Channels | Web Scrape | Quran TV, Islamic TV, Peace TV |
| 8 | Entertainment | Web Scrape | Bangla entertainment channels |

#### Hindi (8+)
| # | Source | Type | Channels |
|---|---|---|---|
| 1 | DD Free Dish | Satellite/Web | DD National, DD News, DD Sports |
| 2 | Prasar Bharati | Official API | Government broadcasts |
| 3 | JioTV Public | API Probe | Public JioTV endpoints |
| 4 | Hindi News | Web Scrape | Aaj Tak, NDTV, Republic, ABP |
| 5 | Hindi Music | Web Scrape | MTV India, 9XM, Zing |
| 6 | Rajya Sabha TV | Official | Parliament TV |
| 7 | Hindi Radio | Web/API | Radio Mirchi, Red FM, AIR |
| 8 | Regional Indian | Web Scrape | Tamil, Telugu, Malayalam |

#### English (8+)
| # | Source | Type | Channels |
|---|---|---|---|
| 1 | International News | YouTube/Web | CNN, BBC, Al Jazeera, France 24, DW |
| 2 | US Public Broadcasting | Official | PBS, C-SPAN |
| 3 | UK Free Channels | Web | BBC free, Sky News |
| 4 | Sports Free Streams | Web Scrape | Free sports channels |
| 5 | Music TV | Web Scrape | MTV Live, VH1 |
| 6 | Documentary | Web | NatGeo free, Discovery free |
| 7 | Kids Channels | Web Scrape | Free kids TV |
| 8 | English Radio | Web/API | BBC Radio, NPR |

### Self-Learned Sources (Dynamically Updated)

These are discovered automatically by the Self-Learning Engine:

```mermaid
flowchart LR
    A[GitHub Search] --> B[Find repos with IPTV scripts]
    B --> C[Extract source URLs from code]
    C --> D[Validate sources]
    D -->|Working| E[Add to learned_sources.json]
    D -->|Dead| F[Skip]
    E --> G[Dynamic Scraper uses these]
```

**The bot automatically learns:**
- New streaming website URLs from other scraper scripts
- CDN URL patterns (e.g., `live{N}.cdn.example.com/ch{ID}`)
- API endpoint patterns
- New regex patterns for stream URL extraction
- Channel name to stream URL mappings

---

## Advanced Features

### 1. Smart Stream Extraction Engine

```mermaid
flowchart TD
    A[Target URL] --> B{URL Type?}
    B -->|Direct .m3u8| C[Validate directly]
    B -->|Web page| D[HTML Parser]
    B -->|API endpoint| E[JSON Parser]

    D --> D1[Find video and source tags]
    D --> D2[Find iframe sources]
    D --> D3[Parse inline JavaScript]
    D --> D4[Find meta og:video tags]

    D2 --> D5[Resolve iframe chain - 5 levels deep]
    D3 --> D6[Extract URLs from JS vars and fetch calls]

    D1 --> F[Collect all stream URLs]
    D5 --> F
    D6 --> F
    E --> F

    F --> G[Filter: .m3u8 .mpd .ts rtmp://]
    G --> H[Deduplicate]
    H --> I[Return stream candidates]
```

### 2. Multi-Level Health Check

| Level | Check | Timeout | Concurrent |
|---|---|---|---|
| 1 | HTTP HEAD response | 10s | 100 parallel |
| 2 | Content-Type validation | - | - |
| 3 | HLS manifest download and parse | 15s | 50 parallel |
| 4 | Resolution and bitrate detection | 20s | 25 parallel |
| 5 | Geo-availability test | 10s | Optional |

### 3. Smart Deduplication

- **URL exact match** — remove identical URLs
- **URL normalization** — strip query params, normalize paths
- **Fuzzy name match** — 85%+ name similarity using rapidfuzz
- **Same-origin detection** — same CDN, same channel
- **Quality preference** — keep HD over SD when duplicates found

### 4. Auto-Categorization

| Category | Detection Keywords |
|---|---|
| News | news, khabor, samachar, times, bulletin, protidin |
| Sports | sports, cricket, football, khela, IPL |
| Entertainment | entertainment, drama, movie, cinema, natok, serial |
| Music | music, song, gaan, sangeet, MTV, sur |
| Kids | kids, children, cartoon, shishu, animation |
| Religious | quran, islamic, hindu, prayer, dharma, waz |
| Education | education, learning, documentary, science, gyan |
| Radio | radio, FM, audio, podcast |

### 5. Multiple Output Formats

| Output | File | Description |
|---|---|---|
| Combined M3U | `output/playlist.m3u` | All channels |
| Bangla M3U | `output/bangla.m3u` | Bangla only |
| Hindi M3U | `output/hindi.m3u` | Hindi only |
| English M3U | `output/english.m3u` | English only |
| News M3U | `output/news.m3u` | News channels |
| Sports M3U | `output/sports.m3u` | Sports channels |
| Music M3U | `output/music.m3u` | Music channels |
| Radio M3U | `output/radio.m3u` | Radio streams |
| EPG XML | `output/epg.xml` | Program guide |
| JSON Data | `output/channels.json` | Full metadata |
| Run Report | `output/report.md` | Run statistics |
| Learning Report | `output/learning_report.md` | New sources discovered |

### 6. Channel Logo Fetcher

- Auto-search logos via DuckDuckGo image search
- Cache in `data/logo_cache.json`
- Fallback to channel initial as SVG

### 7. EPG Support

- Fetch from free EPG sources (epg.best, epgshare01)
- Generate XMLTV format
- Auto-map channels to EPG IDs

### 8. Analytics and Reporting

**Per-run report:**
- Total channels: found / active / new / removed
- Per-language breakdown
- Per-category breakdown
- Source reliability scores
- Self-learning results: new repos found, new sources learned

**Learning report:**
- New GitHub repos discovered
- New source URLs extracted
- New CDN patterns learned
- Source score changes

### 9. Rate Limiting and Anti-Detection

- Per-domain rate limiting (max 5 req/s)
- User-agent rotation (20+ browser UAs)
- Random delays (1-3s between requests)
- GitHub API rate limit management (5000 req/hour with token)
- Respect robots.txt

### 10. GitHub API Token Management

The bot uses GitHub Search API which has rate limits:
- **Without token:** 10 searches/minute, 60 API calls/hour
- **With token (free):** 30 searches/minute, 5000 API calls/hour

Store token as GitHub Actions secret: `GITHUB_TOKEN` (auto-provided by Actions)

---

## GitHub Actions Workflow

```yaml
# Schedule: Every 6 hours (0 */6 * * *)
# Also manual trigger supported
# Auto-commits playlist changes
# Caches pip dependencies
```

**Steps:**
1. Checkout repo with full history
2. Setup Python 3.11 + pip cache
3. Install dependencies
4. Execute self-learning (search GitHub, analyze repos, update knowledge base)
5. Execute scrapers (hardcoded + learned sources)
6. Validate all channels
7. Build playlists (M3U, EPG, JSON)
8. Generate reports
9. Commit and push changes (only if playlist changed)

---

## Configuration (`config.yaml`)

```yaml
settings:
  max_concurrent_checks: 100
  http_timeout: 10
  validation_level: "manifest"
  retry_attempts: 3
  delay_between_requests: 1.5

intelligence:
  enabled: true
  github_search_queries:
    - "iptv bangla m3u"
    - "iptv bangladesh playlist"
    - "bdix iptv stream"
    - "hindi iptv m3u"
    - "indian iptv channels"
    - "jiotv stream url"
    - "free iptv english"
    - "iptv scraper python"
    - "m3u8 stream collector"
    - "iptv auto update"
    - "hls stream finder"
    - "live tv stream url"
  max_repos_per_query: 30
  analyze_file_types:
    - "*.py"
    - "*.js"
    - "*.m3u"
    - "*.m3u8"
    - "*.json"
    - "*.yaml"
    - "*.yml"
  repo_freshness_days: 90
  min_repo_stars: 0
  source_score_threshold: 0.3

output:
  main_playlist: "output/playlist.m3u"
  split_by_language: true
  split_by_category: true
  generate_epg: true
  generate_json: true
  generate_report: true
  generate_learning_report: true

languages:
  - bangla
  - hindi
  - english

categories:
  - news
  - sports
  - entertainment
  - music
  - kids
  - religious
  - education
  - radio
```

---

## Dependencies (`requirements.txt`)

```
# HTTP and Async
aiohttp>=3.9.0
httpx>=0.27.0
aiofiles>=23.0

# Web Scraping
beautifulsoup4>=4.12.0
lxml>=5.0.0

# Data Processing
pyyaml>=6.0
orjson>=3.9.0

# Text Matching
rapidfuzz>=3.5.0

# URL Handling
yarl>=1.9.0
tldextract>=5.1.0

# Logging
loguru>=0.7.0

# YouTube extraction (optional)
yt-dlp>=2024.0.0
```

---

## Implementation Phases

### Phase 1: Core Foundation
1. Project skeleton — all directories and init files
2. Data models — Channel, Source, ScrapeResult, LearnedSource dataclasses
3. Configuration loader — YAML config parsing
4. HTTP client — async with retry, UA rotation, rate limiting
5. Base scraper abstract class
6. Logger setup

### Phase 2: Self-Learning Intelligence Engine
7. GitHub Discoverer — search GitHub API for IPTV repos
8. Repo Analyzer — read and analyze repo files
9. Code Parser — parse Python/JS scripts for source URLs and patterns
10. M3U Analyzer — extract CDN domain patterns from M3U files
11. Knowledge Extractor — consolidate all findings
12. Source Ranker — score and rank discovered sources
13. Pattern Learner — learn URL patterns for CDN discovery

### Phase 3: Extraction Engine
14. HLS extractor — find .m3u8 URLs
15. DASH extractor — find .mpd URLs
16. JS parser — extract stream URLs from JavaScript
17. Iframe resolver — follow iframe chains
18. API prober — discover streaming API endpoints

### Phase 4: Language Scrapers
19. Bangla scrapers — 8+ hardcoded sources
20. Hindi scrapers — 8+ hardcoded sources
21. English scrapers — 8+ hardcoded sources
22. Dynamic scraper — uses learned sources from Intelligence Engine
23. YouTube live scraper
24. Satellite FTA scraper

### Phase 5: Validation
25. Multi-level health checker (async, 100 concurrent)
26. Quality detector — resolution/bitrate
27. Smart deduplicator — URL + fuzzy name matching
28. Geo-availability checker

### Phase 6: Output Builders
29. M3U builder with full EXTINF metadata
30. Category builder — split by language and category
31. Logo fetcher — auto-discover channel logos
32. EPG builder — XMLTV format
33. JSON metadata builder

### Phase 7: Analytics
34. Run reporter — per-run statistics
35. Learning reporter — self-learning results
36. Trend tracker — historical data
37. Source reliability tracker

### Phase 8: Orchestration and Automation
38. Main orchestrator — run all phases in order
39. GitHub Actions workflow — cron schedule, auto-commit
40. README with badges, usage docs, architecture diagrams

### Phase 9: Test and Deploy
41. End-to-end local test
42. Push to GitHub
43. Verify GitHub Actions runs successfully
