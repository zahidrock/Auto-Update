"""Database Module - SQLite History & State Management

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

    def log_evolution(
        self,
        action: str,
        description: str = "",
        success: bool = False,
        metadata: str = "",
        commit_hash: str = "",
    ) -> None:
        """Record an operation in the evolution log."""
        with self._get_conn() as conn:
            conn.execute(
                """
                INSERT INTO evolution_log
                    (action, description, commit_hash, success, metadata, timestamp)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    action,
                    description,
                    commit_hash,
                    int(success),
                    metadata,
                    datetime.utcnow().isoformat(),
                ),
            )
            conn.commit()

    def add_source(self, url: str, source_type: str, content: str = "") -> bool:
        """Store a discovered public source; return True only for a new URL."""
        now = datetime.utcnow().isoformat()
        with self._get_conn() as conn:
            cursor = conn.execute(
                """
                INSERT OR IGNORE INTO sources
                    (url, source_type, script_content, status, created_at, updated_at)
                VALUES (?, ?, ?, 'discovered', ?, ?)
                """,
                (url, source_type, content, now, now),
            )
            conn.commit()
            return cursor.rowcount > 0

    def get_streams(self) -> List[Dict[str, Any]]:
        """Return stored stream records for validation."""
        with self._get_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM streams ORDER BY quality_score DESC, channel_name"
            ).fetchall()
            return [dict(row) for row in rows]

    def update_stream_validation(self, url: str, result: Dict[str, Any]) -> None:
        """Update validation metadata for an existing stream URL."""
        with self._get_conn() as conn:
            conn.execute(
                """
                UPDATE streams
                SET resolution = ?, bitrate = ?, is_live = ?, drm_protected = ?,
                    drm_token = ?, quality_score = ?, last_validated = ?,
                    validation_count = validation_count + 1
                WHERE url = ?
                """,
                (
                    result.get("resolution"),
                    result.get("bitrate", 0),
                    int(bool(result.get("is_live"))),
                    int(bool(result.get("drm_protected"))),
                    result.get("drm_token", ""),
                    result.get("quality_score", 0),
                    time.time(),
                    url,
                ),
            )
            conn.commit()

    def get_generated_scripts(self) -> List[Dict[str, Any]]:
        """Return generated script records."""
        with self._get_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM generated_scripts ORDER BY created_at DESC"
            ).fetchall()
            return [dict(row) for row in rows]
