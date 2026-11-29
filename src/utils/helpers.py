"""Common helper utilities."""

import re
import urllib.parse
from typing import Optional


def normalize_url(url: str) -> str:
    """Normalize URL by stripping trailing slashes and common tracking query params."""
    try:
        parsed = urllib.parse.urlparse(url)
        # Keep essential query params for streams (tokens, signatures)
        # Drop only standard analytics params
        query_pairs = urllib.parse.parse_qsl(parsed.query)
        filtered_pairs = [
            (k, v) for k, v in query_pairs
            if not k.startswith("utm_") and k not in ("fbclid", "gclid", "_ga")
        ]
        new_query = urllib.parse.urlencode(filtered_pairs)
        clean_url = urllib.parse.urlunparse((
            parsed.scheme,
            parsed.netloc,
            parsed.path.rstrip("/"),
            parsed.params,
            new_query,
            "",  # drop fragment
        ))
        return clean_url
    except Exception:
        return url.strip()


def extract_domain(url: str) -> str:
    """Extract domain from URL."""
    try:
        parsed = urllib.parse.urlparse(url)
        return parsed.netloc.lower()
    except Exception:
        return ""


def clean_channel_name(name: str) -> str:
    """Clean and normalize channel name."""
    # Remove common clutter
    name = re.sub(r"\[.*?\]|\(.*?\)", "", name)  # remove [HD], (720p) etc
    name = re.sub(r"\b(HD|FHD|SD|4K|1080p|720p|Live|TV|Channel)\b", "", name, flags=re.IGNORECASE)
    name = re.sub(r"\s+", " ", name).strip()
    return name


TARGET_CATEGORIES = {
    "bd_channels": "Bangladeshi TV",
    "hindi_movies": "Hindi Movies",
    "hindi_music": "Hindi Music",
    "kolkata_movies": "Kolkata Movies",
    "kolkata_music": "Kolkata Music",
    "english_movies": "English Movies",
    "english_music": "English Music",
}


def is_radio_channel(name: str, group_title: str = "", url: str = "") -> bool:
    """Strictly detect and exclude any radio, FM, betar, or audio-only streams."""
    text = f"{name} {group_title}".lower()
    url_lower = url.lower()

    # 1. URL pattern exclusions
    audio_extensions = (".mp3", ".aac", ".ogg", ".wav", ".m4a", ".flac", ".opus")
    if any(url_lower.split("?")[0].endswith(ext) for ext in audio_extensions):
        return True

    if any(sub in url_lower for sub in ("icecast", "shoutcast", ":8000/", ":8002/", "/radio", "/stream/audio")):
        return True

    # 2. Strict radio keyword patterns
    radio_patterns = [
        r"\bradio\b",
        r"\bfm\b",
        r"\bbetar\b",
        r"\baudio\b",
        r"\bakashvani\b",
        r"\bvividh bharati\b",
        r"\bair\s+(hindi|urdu|bangla|fm|news)\b",
        r"\bmirchi\b",
        r"\bred\s*fm\b",
        r"\bbig\s*fm\b",
        r"\bfever\s*fm\b",
        r"\bradio\s*city\b",
        r"\bishq\s*fm\b",
        r"\bshadhin\b",
        r"\bfoorti\b",
        r"\bdhaka\s*fm\b",
        r"\bjago\s*fm\b",
        r"\bpeoples\s*radio\b",
        r"\bradio\s*today\b",
        r"\bradio\s*dhaka\b",
        r"\bcolors\s*fm\b",
        r"\bcapital\s*fm\b",
        r"\bheart\s*fm\b",
        r"\bsmooth\s*radio\b",
        r"\bkiss\s*fm\b",
        r"\bclassic\s*fm\b",
        r"\bmagic\s*fm\b",
        r"\blbc\b",
        r"\btalksport\b",
        r"\bvirgin\s*radio\b",
        r"\btunein\b",
    ]

    for pat in radio_patterns:
        if re.search(pat, text):
            return True

    return False


def classify_target_channel(name: str, group_title: str = "", url: str = "") -> Optional[str]:
    """Classify a channel into one of the user's requested target categories:
    - bd_channels (All Bangladeshi channels)
    - hindi_movies (Hindi Movie channels)
    - hindi_music (Hindi Music channels)
    - kolkata_movies (Kolkata Bangla Movie channels)
    - kolkata_music (Kolkata Bangla Music channels)
    - english_movies (English Movie channels)
    - english_music (English Music channels)

    Strictly returns None for any radio channels or non-target categories.
    """
    # 0. STRICT RADIO FILTER - Exclude all radio stations completely
    if is_radio_channel(name, group_title, url):
        return None

    text = f"{name} {group_title}".lower()

    # 1. Kolkata Bangla Music
    kolkata_music_kw = [
        "sangeet bangla", "dhoom music", "bangla talkies", "tara muzik",
    ]
    if any(k in text for k in kolkata_music_kw):
        return "kolkata_music"

    # 2. Kolkata Bangla Movies
    kolkata_movie_kw = [
        "jalsha movies", "zee bangla cinema", "colors bangla cinema", "khushboo bangla",
        "sony aath",
    ]
    if any(k in text for k in kolkata_movie_kw):
        return "kolkata_movies"

    # 3. Bangladeshi All Channels
    bd_kw = [
        "btv", "somoy", "ekattor", "jamuna", "dbc news", "channel 24", "independent tv",
        "news24", "atn bangla", "atn news", "ntv", "channel i", "maasranga", "deepto",
        "banglavision", "boishakhi", "desh tv", "nagorik", "asian tv", "mohona", "bijoy tv",
        "ananda tv", "channel 9", "sa tv", "global tv", "t sports", "gazi tv", "gtv",
        "duronto", "gaan bangla", "rtv", "sangsad", "bangla tv",
    ]
    # Check BD keywords
    for kw in bd_kw:
        if kw in text:
            return "bd_channels"

    # 4. Hindi Movies (mostly premium / paid)
    hindi_movie_kw = [
        "star gold", "sony max", "sony wah", "zee cinema", "zee bollywood", "zee classic",
        "zee action", "&pictures", "&xplor", "colors cineplex", "rishtey cineplex",
        "utv movies", "utv action", "utv hd", "b4u movies", "star utsav movies",
        "cinema tv", "goldmines", "dhinchaak", "manoranjan tv", "manoranjan movies",
        "bhojpuri cinema", "bflix", "maha movie",
    ]
    if any(k in text for k in hindi_movie_kw):
        return "hindi_movies"

    # 5. Hindi Music
    hindi_music_kw = [
        "9xm", "9x jalwa", "mtv india", "mtv beats", "zing", "mastiii", "b4u music",
        "zoom", "music india", "sony mix", "balle balle", "showbox",
    ]
    if any(k in text for k in hindi_music_kw):
        return "hindi_music"

    # 6. English Movies (mostly premium / paid)
    english_movie_kw = [
        "hbo", "star movies", "sony pix", "movies now", "mnx", "romedy now", "mn+",
        "&flix", "&prive", "warner tv", "wb tv", "paramount network", "cinemax",
        "film4", "hollywood", "cinema world", "amc",
    ]
    if any(k in text for k in english_movie_kw):
        return "english_movies"

    # 7. English Music
    english_music_kw = [
        "mtv live", "club mtv", "mtv hits", "mtv 90s", "mtv 00s", "vh1", "trace urban",
        "trace latina", "trace hits", "deluxe music", "now 70s", "now 80s", "now 90s",
        "now rock", "cmusic", "clubland", "stingray", "kerrang", "scuzz",
    ]
    if any(k in text for k in english_music_kw):
        return "english_music"

    return None


def detect_language_from_name(name: str) -> str:
    """Detect channel language from its name."""
    name_lower = name.lower()

    # Bangla keywords
    bangla_keywords = [
        "bangla", "bd", "btv", "somoy", "ntv", "atn", "channel i", "ekattor",
        "jamuna", "boishakhi", "desh", "maasranga", "independent", "dbc",
        "mohona", "asian", "channel 24", "bijoy", "banglavision", "gazi",
        "saatv", "t sports", "duronto", "nagorik", "ananda", "channel9",
        "jalsha movies", "zee bangla cinema", "sangeet bangla", "dhoom music",
    ]
    for kw in bangla_keywords:
        if kw in name_lower:
            return "bangla"

    # Hindi keywords
    hindi_keywords = [
        "hindi", "star gold", "sony max", "zee cinema", "colors cineplex",
        "9xm", "zing", "mastiii", "b4u", "goldmines", "utv", "&pictures",
    ]
    for kw in hindi_keywords:
        if kw in name_lower:
            return "hindi"

    return "english"


def detect_category_from_name(name: str) -> str:
    """Detect channel category from its name."""
    cat = classify_target_channel(name)
    if cat:
        return cat
    return "general"
