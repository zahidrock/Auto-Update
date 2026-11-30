"""Config - Central configuration for Auto-Update IPTV Bot
"""
import os
from pathlib import Path

# === Paths ===
BASE_DIR = Path(__file__).parent.parent
CORE_DIR = BASE_DIR / "core"
GENERATED_DIR = BASE_DIR / "generated_scripts"
LOGS_DIR = BASE_DIR / "logs"
OUTPUT_DIR = BASE_DIR / "output"
DATA_DIR = BASE_DIR / "data"

# === Database ===
DB_PATH = DATA_DIR / "auto_update.db"

# === GitHub ===
GITHUB_REPO = "zahidrock/Auto-Update"
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "")
GIT_BRANCH = "main"
AUTO_COMMIT = True

# === AI / LLM ===
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "")
ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY", "")
FREE_LLM_ENDPOINT = os.getenv("FREE_LLM_ENDPOINT", "")
LLM_MODEL = "gpt-4o-mini"
LLM_MAX_TOKENS = 4000
LLM_TEMPERATURE = 0.7

# === Proxy ===
PROXY_ENABLED = os.getenv("PROXY_ENABLED", "False").lower() == "true"
PROXY_HOST = os.getenv("PROXY_HOST", "")
PROXY_PORT = int(os.getenv("PROXY_PORT", "8080"))
PROXY_TYPE = os.getenv("PROXY_TYPE", "http")
PROXY_POOL_SIZE = int(os.getenv("PROXY_POOL_SIZE", "10"))
PROXY_HEALTH_THRESHOLD = float(os.getenv("PROXY_HEALTH_THRESHOLD", "30.0"))

# === Harvester ===
HARVEST_INTERVAL_HOURS = 6
MAX_SOURCES_PER_RUN = 50
SEARCH_ENGINES = ["duckduckgo", "github", "pastebin", "gist"]
GITHUB_SEARCH_KEYWORDS = [
    "iptv m3u8 scraper",
    "hls stream extractor",
    "live tv link generator",
    "drm license resolver",
    "iptv playlist parser",
    "m3u8 validator",
    "dash stream extractor",
    "epg generator iptv",
]

# === Validator ===
VALIDATE_TIMEOUT = 10
MAX_CONCURRENT_VALIDATIONS = 20
MIN_BITRATE_KBPS = 300
PREFERRED_RESOLUTIONS = ["1080p", "720p", "4K", "FHD", "HD"]

# === Categories ===
CATEGORIES = {
    "bangladeshi": {
        "name": "Bangladeshi Channels",
        "keywords": ["gtv", "t-sports", "tsports", "nagorik", "independent", "somoy", "bangla tv", "channel 24", "atn bangla", "rtv", "ekattor", "jamuna", "mytv", "boishakhi", "dbc news"],
        "priority": "high",
    },
    "indian_bangla": {
        "name": "Indian Bangla",
        "keywords": ["star jalsha", "zee bangla", "colors bangla", "jalsha movies", "star jalsha hd", "zee bangla hd", "colors bangla hd", "jalsa movies"],
        "priority": "high",
    },
    "hindi_movies": {
        "name": "Hindi Movies",
        "keywords": ["zee cinema", "sony max", "star gold", "b4u movies", "colors cineplex", "zee cinema hd", "sony max hd", "star gold hd", "utv movies", "movies ok"],
        "priority": "high",
    },
    "hindi_music": {
        "name": "Hindi Music",
        "keywords": ["mtv india", "9xm", "b4u music", "mastiii", "mtv beats", "9x jalwa", "zoom tv", "bindass"],
        "priority": "medium",
    },
    "english_movies": {
        "name": "English Movies",
        "keywords": ["hbo", "wb", "star movies", "sony pix", "paramount", "hbo hd", "star movies hd", "movies now", "romedy now", "fx", "tcn"],
        "priority": "high",
    },
    "english_music": {
        "name": "English Music",
        "keywords": ["mtv hits", "club mtv", "trace urban", "vh1", "mtv live", "mtv base"],
        "priority": "medium",
    },
    "kids": {
        "name": "Kids",
        "keywords": ["cartoon network", "pogo", "disney channel", "nick india", "nickelodeon", "cartoon network hd", "disney junior", "hungama tv", "sony yay"],
        "priority": "medium",
    },
    "sports": {
        "name": "Sports",
        "keywords": ["star sports", "sony sports", "ten sports", "willow tv", "tnt sports", "espn", "bein sports", "sky sports", "star sports 1", "star sports 2", "star sports 3", "sony ten 1", "sony ten 2", "sony ten 3", "sony ten 4", "sony ten 5", "sports hd"],
        "priority": "premium",
    },
}

# === Premium Keywords ===
PREMIUM_KEYWORDS = ["HEVC", "FHD", "1080p", "720p", "4K", "HD", "Premium", "Pay-TV", "Sports HD", "Live Stream"]

# === Stealth ===
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.2 Mobile/15E148 Safari/604.1",
]
REQUEST_DELAY_MIN = 1.0
REQUEST_DELAY_MAX = 3.5

# === Circuit Breaker ===
CIRCUIT_BREAKER_THRESHOLD = 5
CIRCUIT_BREAKER_RESET_SECONDS = 300

# === Sandbox ===
SANDBOX_TIMEOUT = 30
SANDBOX_MEMORY_LIMIT_MB = 256

# === Rollback ===
MAX_ROLLBACK_COMMITS = 5

# === Logging ===
LOG_LEVEL = "INFO"
LOG_FORMAT = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
