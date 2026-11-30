"""
Database Module - SQLite History & State Management
Tracks scanned sources, generated scripts, validation results, and success metrics.
"""
import sqlite3
import json
import time
from datetime import datetime
from pathlib import Path
from typing import Optional, List, Dict, Any

from . import config


class Database:
    """SQLite database for tracking all bot activity and state."""

    def __init__(self, db_path: Optional[Path] = None):
        self.db_path = db_path or config.DB_PATH
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _get_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self):
        with self._get_conn() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS sources (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    url TEXT UNIQUE NOT NULL,
                    source_type TEXT,
                    script_content TEXT,
                    status TEXT DEFAULT 'discovered',
                    last_scanned REAL DEFAULT 0,
                    scan_count INTEGER DEFAULT 0,
                    success_count INTEGER DEFAULT 0,
                    fail_count INTEGER DEFAULT 0,
                    created_at TEXT,
                    updated_at TEXT
                );

                CREATE TABLE IF NOT EXISTS generated_scripts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    filename TEXT UNIQUE NOT NULL,
                    category TEXT,
                    source_origin TEXT,
                    code_content TEXT,
                    status TEXT DEFAULT 'generated',
                    validated INTEGER DEFAULT 0,
                    channels_found INTEGER DEFAULT 0,
                    quality_score REAL DEFAULT 0,
                    generation INTEGER DEFAULT 1,
                    parent_script TEXT,
                    created_at TEXT,
                    updated_at TEXT
                );

                CREATE TABLE IF NOT EXISTS streams (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    url TEXT UNIQUE NOT NULL,
                    channel_name TEXT,
                    category TEXT,
                    resolution TEXT,
                    bitrate INTEGER,
                    is_live INTEGER DEFAULT 0,
                    drm_protected INTEGER DEFAULT 0,
                    drm_token TEXT,
                    quality_score REAL DEFAULT 0,
                    last_validated REAL DEFAULT 0,
                    validation_count INTEGER DEFAULT 0,
                    created_at TEXT
                );

                CREATE TABLE IF NOT EXISTS evolution_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    action TEXT NOT NULL,
                    description TEXT,
                    commit_hash TEXT,
                    success INTEGER DEFAULT 0,
                    metadata TEXT,
                    timestamp TEXT
                );

                CREATE TABLE IF NOT EXISTS memory (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    key TEXT UNIQUE NOT NULL,
                    value TEXT,
                    weight REAL DEFAULT 1.0,
                    category TEXT,

    def add_source(self, url: str, source_type: str, script_content: str = "") -> bool:
        """Add a discovered source. Returns True if new."""
        with self._get_conn() as conn:
            try:
                conn.execute(
                    "INSERT INTO sources (url, source_type, script_content, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                    (url, source_type, script_content, datetime.utcnow().isoformat(), datetime.utcnow().isoformat())
                )
                conn.commit()
                return True
            except sqlite3.IntegrityError:
                return False

    def is_source_scanned(self, url: str, within_hours: float = 24) -> bool:
        """Check if a source was recently scanned."""
        cutoff = time.time() - (within_hours * 3600)
        with self._get_conn() as conn:
            row = conn.execute(
                "SELECT last_scanned FROM sources WHERE url = ?", (url,)
            ).fetchone()
            return row is not None and row["last_scanned"] > cutoff

    def mark_source_scanned(self, url: str, success: bool):
        """Update scan status for a source."""
        with self._get_conn() as conn:
            if success:
                conn.execute(
                    "UPDATE sources SET last_scanned = ?, scan_count = scan_count + 1, success_count = success_count + 1, updated_at = ? WHERE url = ?",
                    (time.time(), datetime.utcnow().isoformat(), url)
                )
            else:
                conn.execute(
                    "UPDATE sources SET last_scanned = ?, scan_count = scan_count + 1, fail_count = fail_count + 1, updated_at = ? WHERE url = ?",
                    (time.time(), datetime.utcnow().isoformat(), url)
                )
            conn.commit()

    def add_generated_script(self, filename: str, category: str, code: str, source_origin: str = "", parent: str = "") -> int:
        """Add a newly generated script."""
        with self._get_conn() as conn:
            cur = conn.execute(
                """INSERT INTO generated_scripts (filename, category, source_origin, code_content, parent_script, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (filename, category, source_origin, code, parent, datetime.utcnow().isoformat(), datetime.utcnow().isoformat())
            )
            conn.commit()
            return cur.lastrowid

    def update_script_result(self, filename: str, channels_found: int, quality_score: float, validated: bool = True):
        """Update a script's validation results."""
        with self._get_conn() as conn:
            conn.execute(
                "UPDATE generated_scripts SET channels_found = ?, quality_score = ?, validated = ?, updated_at = ? WHERE filename = ?",
                (channels_found, quality_score, int(validated), datetime.utcnow().isoformat(), filename)
            )
            conn.commit()

    def get_best_scripts(self, limit: int = 10) -> List[Dict]:
        """Get top performing scripts by quality score."""
        with self._get_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM generated_scripts WHERE validated = 1 ORDER BY quality_score DESC, channels_found DESC LIMIT ?",
                (limit,)
            ).fetchall()
            return [dict(r) for r in rows]

    def add_stream(self, url: str, channel_name: str, category: str, resolution: str = "", bitrate: int = 0, drm: bool = False, drm_token: str = "") -> bool:
        """Add a discovered stream link."""
        with self._get_conn() as conn:
            try:
                conn.execute(
                    """INSERT INTO streams (url, channel_name, category, resolution, bitrate, drm_protected, drm_token, created_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    (url, channel_name, category, resolution, bitrate, int(drm), drm_token, datetime.utcnow().isoformat())
                )
                conn.commit()
                return True
            except sqlite3.IntegrityError:
                return False


    def get_dead_streams(self, hours: float = 48) -> List[Dict]:
        """Get streams that haven't been validated as live recently."""
        cutoff = time.time() - (hours * 3600)
        with self._get_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM streams WHERE is_live = 0 OR last_validated < ?", (cutoff,)
            ).fetchall()
            return [dict(r) for r in rows]

    def remove_dead_streams(self, hours: float = 72) -> int:
        """Remove streams dead for extended period."""
        cutoff = time.time() - (hours * 3600)
        with self._get_conn() as conn:
            cur = conn.execute("DELETE FROM streams WHERE is_live = 0 AND last_validated < ?", (cutoff,))
            conn.commit()
            return cur.rowcount

    def log_evolution(self, action: str, description: str, commit_hash: str = "", success: bool = True, metadata: str = ""):
        """Log an evolution event."""
        with self._get_conn() as conn:
            conn.execute(
                "INSERT INTO evolution_log (action, description, commit_hash, success, metadata, timestamp) VALUES (?, ?, ?, ?, ?, ?)",
                (action, description, commit_hash, int(success), metadata, datetime.utcnow().isoformat())
            )
            conn.commit()

    def set_memory(self, key: str, value: str, weight: float = 1.0, category: str = ""):
        """Store a memory entry with success weight."""
        with self._get_conn() as conn:
            conn.execute(
                """INSERT INTO memory (key, value, weight, category, timestamp)
                   VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(key) DO UPDATE SET value = ?, weight = ?, category = ?, timestamp = ?""",
                (key, value, weight, category, datetime.utcnow().isoformat(),
                 value, weight, category, datetime.utcnow().isoformat())
            )
            conn.commit()

    def get_memory(self, key: str) -> Optional[str]:
        with self._get_conn() as conn:
            row = conn.execute("SELECT value FROM memory WHERE key = ?", (key,)).fetchone()
            return row["value"] if row else None

    def get_top_memories(self, category: str = "", limit: int = 10) -> List[Dict]:
        """Get highest-weighted memories for learning."""
        with self._get_conn() as conn:
            if category:
                rows = conn.execute(
                    "SELECT * FROM memory WHERE category = ? ORDER BY weight DESC LIMIT ?", (category, limit)
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM memory ORDER BY weight DESC LIMIT ?", (limit,)
                ).fetchall()
            return [dict(r) for r in rows]

    def save_state_snapshot(self, name: str, state_data: Dict):
        """Save current state for recovery."""
        with self._get_conn() as conn:
            conn.execute(
                "INSERT INTO state_snapshot (snapshot_name, state_data, created_at) VALUES (?, ?, ?)",
                (name, json.dumps(state_data), datetime.utcnow().isoformat())
            )
            conn.commit()

    def get_latest_snapshot(self) -> Optional[Dict]:
        with self._get_conn() as conn:
            row = conn.execute(
                "SELECT * FROM state_snapshot ORDER BY id DESC LIMIT 1"
            ).fetchone()
            if row:
                data = dict(row)
                data["state_data"] = json.loads(data["state_data"])
                return data
            return None

    def get_stats(self) -> Dict[str, Any]:
        """Get overall statistics."""
        with self._get_conn() as conn:
            stats = {}
            stats["total_sources"] = conn.execute("SELECT COUNT(*) as c FROM sources").fetchone()["c"]
            stats["total_scripts"] = conn.execute("SELECT COUNT(*) as c FROM generated_scripts").fetchone()["c"]
            stats["validated_scripts"] = conn.execute("SELECT COUNT(*) as c FROM generated_scripts WHERE validated = 1").fetchone()["c"]
            stats["total_streams"] = conn.execute("SELECT COUNT(*) as c FROM streams").fetchone()["c"]
            stats["live_streams"] = conn.execute("SELECT COUNT(*) as c FROM streams WHERE is_live = 1").fetchone()["c"]
            stats["evolution_count"] = conn.execute("SELECT COUNT(*) as c FROM evolution_log").fetchone()["c"]
            return stats

    def update_stream_validation(self, url: str, is_live: bool, quality_score: float):
        """Update stream validation status."""
        with self._get_conn() as conn:
            conn.execute(
                "UPDATE streams SET is_live = ?, quality_score = ?, last_validated = ?, validation_count = validation_count + 1 WHERE url = ?",
                (int(is_live), quality_score, time.time(), url)
            )
            conn.commit()


                    timestamp TEXT
                );

                CREATE TABLE IF NOT EXISTS state_snapshot (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    snapshot_name TEXT NOT NULL,
                    state_data TEXT,
                    created_at TEXT
                );
            """)
            conn.commit()
