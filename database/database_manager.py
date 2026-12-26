"""Database Manager for the IPTV Source Discovery System

Handles persistent storage of sources, channels, streams, EPG data,
and system events. Uses SQLite for lightweight persistence.
"""

import sqlite3
import json
import logging
from pathlib import Path
from typing import Optional, Dict, Any, List

# Configure logging
logger = logging.getLogger(__name__)


class DatabaseManager:
    """Manages the central database for the IPTV system."""

    def __init__(self, db_path: Optional[Path] = None):
        if db_path is None:
            # Default path: project_root/storage/system.db
            self.db_path = Path(__file__).resolve().parent.parent.parent / "storage" / "system.db"
        else:
            self.db_path = Path(db_path)
        
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn: Optional[sqlite3.Connection] = None
        self._initialize_database()

    def _initialize_database(self) -> None:
        """Initialize the database with required tables."""
        try:
            self.conn = sqlite3.connect(str(self.db_path))
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA foreign_keys=ON")
            
            self._create_tables()
            logger.info(f"Database initialized at {self.db_path}")
        except Exception as e:
            logger.error(f"Failed to initialize database: {e}")
            raise

    def _create_tables(self) -> None:
        """Create all required database tables."""
        cursor = self.conn.cursor()
        
        # Sources table - tracks all source collectors
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS sources (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL UNIQUE,
                type TEXT NOT NULL,
                url TEXT,
                config TEXT,
                status TEXT DEFAULT 'active',
                last_checked TIMESTAMP,
                success_rate REAL DEFAULT 0.0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Channels table - unique channels
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS channels (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                channel_name TEXT NOT NULL UNIQUE,
                source_provenance TEXT,
                epg_data TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Streams table - individual stream entries
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS streams (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                channel_id INTEGER,
                stream_url TEXT NOT NULL,
                protocol TEXT DEFAULT 'http',
                quality TEXT,
                cd_provider TEXT,
                inference_score REAL DEFAULT 0.0,
                last_validated TIMESTAMP,
                validation_status TEXT DEFAULT 'pending',
                source_provenance TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (channel_id) REFERENCES channels(id)
            )
        """)
        
        # Channel streams table - links channels to their streams
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS channel_streams (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                channel_id INTEGER,
                stream_id INTEGER,
                rank_score REAL DEFAULT 0.0,
                is_primary BOOLEAN DEFAULT FALSE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (channel_id) REFERENCES channels(id),
                FOREIGN KEY (stream_id) REFERENCES streams(id),
                UNIQUE(channel_id, stream_id)
            )
        """)
        
        # EPG data table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS epg_data (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                channel_id INTEGER,
                source TEXT,
                xml_data TEXT,
                last_fetched TIMESTAMP,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                FOREIGN KEY (channel_id) REFERENCES channels(id)
            )
        """)
        
        # CDN Providers table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS cdn_providers (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                provider_name TEXT NOT NULL UNIQUE,
                detection_method TEXT,
                last_detected TIMESTAMP,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Streaming infrastructure table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS streaming_infrastructure (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                provider_name TEXT NOT NULL,
                product_name TEXT,
                last_seen TIMESTAMP,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Source history table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS source_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source_name TEXT NOT NULL,
                event_type TEXT NOT NULL,
                event_details TEXT,
                occurred_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                resolved_at TIMESTAMP
            )
        """)
        
        # System events table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS system_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_type TEXT NOT NULL,
                event_data TEXT,
                occurred_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                processed BOOLEAN DEFAULT FALSE
            )
        """)
        
        # Failed sources table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS failed_sources (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source_name TEXT NOT NULL,
                failure_reason TEXT,
                failure_count INTEGER DEFAULT 1,
                last_failure TIMESTAMP,
                consecutive_failures INTEGER DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Playlist history table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS playlist_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                playlist_name TEXT NOT NULL,
                generated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                stream_count INTEGER DEFAULT 0,
                status TEXT DEFAULT 'generated',
                file_path TEXT
            )
        """)
        
        self.conn.commit()
        logger.debug("All database tables created successfully")

    def save_source(self, source_data: dict) -> int:
        """Save a source to the database."""
        cursor = self.conn.cursor()
        try:
            cursor.execute(
                """INSERT INTO sources (name, type, url, config, status, last_checked, success_rate)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (
                    source_data.get('name', 'unknown'),
                    source_data.get('type', 'unknown'),
                    source_data.get('url'),
                    json.dumps(source_data.get('config', {})),
                    source_data.get('status', 'active'),
                    source_data.get('last_checked'),
                    source_data.get('success_rate', 0.0)
                )
            )
            self.conn.commit()
            return cursor.lastrowid
        except sqlite3.IntegrityError as e:
            logger.warning(f"Source already exists: {e}")
            return -1

    def get_source(self, source_name: str) -> Optional[dict]:
        """Get a source by name."""
        cursor = self.conn.cursor()
        cursor.execute("SELECT * FROM sources WHERE name = ?", (source_name,))
        row = cursor.fetchone()
        if row:
            return {
                'id': row[0], 'name': row[1], 'type': row[2], 'url': row[3],
                'config': json.loads(row[4]) if row[4] else {},
                'status': row[5], 'last_checked': row[6], 'success_rate': row[7]
            }
        return None

    def save_channel(self, channel_data: dict) -> int:
        """Save a channel to the database."""
        cursor = self.conn.cursor()
        try:
            cursor.execute(
                """INSERT INTO channels (channel_name, source_provenance, epg_data)
                   VALUES (?, ?, ?)""",
                (
                    channel_data.get('channel_name', 'unknown'),
                    channel_data.get('source_provenance'),
                    json.dumps(channel_data.get('epg_data', {})) if channel_data.get('epg_data') else None
                )
            )
            self.conn.commit()
            return cursor.lastrowid
        except sqlite3.IntegrityError:
            # Channel already exists, update it
            cursor.execute(
                "UPDATE channels SET source_provenance = ?, epg_data = ? WHERE channel_name = ?",
                (channel_data.get('source_provenance'), 
                 json.dumps(channel_data.get('epg_data', {})) if channel_data.get('epg_data') else None,
                 channel_data.get('channel_name'))
            )
            self.conn.commit()
            return -1  # Indicates update, not new insert

    def get_channel(self, channel_name: str) -> Optional[dict]:
        """Get a channel by name."""
        cursor = self.conn.cursor()
        cursor.execute("SELECT * FROM channels WHERE channel_name = ?", (channel_name,))
        row = cursor.fetchone()
        if row:
            return {
                'id': row[0], 'channel_name': row[1], 'source_provenance': row[2],
                'epg_data': json.loads(row[3]) if row[3] else {},
                'created_at': row[4], 'updated_at': row[5]
            }
        return None

    def save_stream(self, stream_data: dict) -> int:
        """Save a stream to the database."""
        cursor = self.conn.cursor()
        try:
            cursor.execute(
                """INSERT INTO streams (channel_id, stream_url, protocol, quality, cd_provider, 
                   inference_score, last_validated, validation_status, source_provenance)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    stream_data.get('channel_id'),
                    stream_data.get('stream_url', ''),
                    stream_data.get('protocol', 'http'),
                    stream_data.get('quality'),
                    stream_data.get('cd_provider'),
                    stream_data.get('inference_score', 0.0),
                    stream_data.get('last_validated'),
                    stream_data.get('validation_status', 'pending'),
                    stream_data.get('source_provenance')
                )
            )
            self.conn.commit()
            return cursor.lastrowid
        except Exception as e:
            logger.error(f"Error saving stream: {e}")
            return -1

    def get_validated_streams(self, validation_status: str = 'valid') -> List[dict]:
        """Get all streams with a specific validation status."""
        cursor = self.conn.cursor()
        cursor.execute(
            """SELECT s.* FROM streams s 
               WHERE s.validation_status = ?
               ORDER BY s.inference_score DESC""",
            (validation_status,)
        )
        streams = []
        for row in cursor.fetchall():
            streams.append({
                'id': row[0], 'channel_id': row[1], 'stream_url': row[2],
                'protocol': row[3], 'quality': row[4], 'cd_provider': row[5],
                'inference_score': row[6], 'last_validated': row[7],
                'validation_status': row[8], 'source_provenance': row[9]
            })
        return streams

    def save_epg_data(self, channel_id: int, source: str, xml_data: str) -> int:
        """Save EPG data for a channel."""
        cursor = self.conn.cursor()
        try:
            cursor.execute(
                """INSERT INTO epg_data (channel_id, source, xml_data, last_fetched)
                   VALUES (?, ?, ?, CURRENT_TIMESTAMP)""",
                (channel_id, source, xml_data)
            )
            self.conn.commit()
            return cursor.lastrowid
        except Exception as e:
            logger.error(f"Error saving EPG data: {e}")
            return -1

    def save_cdn_provider(self, provider_name: str, detection_method: str) -> int:
        """Save or update a CDN provider."""
        cursor = self.conn.cursor()
        try:
            cursor.execute(
                """INSERT INTO cdn_providers (provider_name, detection_method, last_detected)
                   VALUES (?, ?, CURRENT_TIMESTAMP)""",
                (provider_name, detection_method)
            )
            self.conn.commit()
            return cursor.lastrowid
        except sqlite3.IntegrityError:
            cursor.execute(
                "UPDATE cdn_providers SET detection_method = ?, last_detected = CURRENT_TIMESTAMP WHERE provider_name = ?",
                (detection_method, provider_name)
            )
            self.conn.commit()
            return -1

    def save_streaming_infrastructure(self, provider_name: str, product_name: str = None) -> int:
        """Save streaming infrastructure provider."""
        cursor = self.conn.cursor()
        try:
            cursor.execute(
                """INSERT INTO streaming_infrastructure (provider_name, product_name, last_seen)
                   VALUES (?, ?, CURRENT_TIMESTAMP)""",
                (provider_name, product_name)
            )
            self.conn.commit()
            return cursor.lastrowid
        except sqlite3.IntegrityError:
            cursor.execute(
                "UPDATE streaming_infrastructure SET product_name = ?, last_seen = CURRENT_TIMESTAMP WHERE provider_name = ?",
                (product_name, provider_name)
            )
            self.conn.commit()
            return -1

    def save_system_event(self, event_type: str, event_data: dict = None) -> int:
        """Save a system event."""
        cursor = self.conn.cursor()
        try:
            cursor.execute(
                """INSERT INTO system_events (event_type, event_data, occurred_at)
                   VALUES (?, ?, CURRENT_TIMESTAMP)""",
                (event_type, json.dumps(event_data) if event_data else None)
            )
            self.conn.commit()
            return cursor.lastrowid
        except Exception as e:
            logger.error(f"Error saving system event: {e}")
            return -1

    def save_failed_source(self, source_name: str, failure_reason: str) -> int:
        """Track a failed source."""
        cursor = self.conn.cursor()
        try:
            # Check if source already in failed list
            cursor.execute("SELECT * FROM failed_sources WHERE source_name = ?", (source_name,))
            row = cursor.fetchone()
            if row:
                # Update existing failure count
                new_count = row[4] + 1 if len(row) > 4 else 1
                new_failures = row[5] + 1 if len(row) > 5 else 1
                new_last_failure = None  # Would need to get from row
                cursor.execute(
                    """UPDATE failed_sources 
                       SET failure_count = ?, consecutive_failures = ?, last_failure = CURRENT_TIMESTAMP,
                           updated_at = CURRENT_TIMESTAMP
                       WHERE source_name = ?""",
                    (new_count, new_failures, source_name)
                )
            else:
                cursor.execute(
                    """INSERT INTO failed_sources (source_name, failure_reason, failure_count, consecutive_failures)
                       VALUES (?, ?, 1, 1)""",
                    (source_name, failure_reason)
                )
            self.conn.commit()
            return cursor.lastrowid
        except Exception as e:
            logger.error(f"Error saving failed source: {e}")
            return -1

    def get_failed_sources(self, minimum_failures: int = 1) -> List[dict]:
        """Get sources with above minimum failures."""
        cursor = self.conn.cursor()
        cursor.execute(
            """SELECT * FROM failed_sources WHERE failure_count >= ? ORDER BY failure_count DESC""",
            (minimum_failures,)
        )
        sources = []
        for row in cursor.fetchall():
            sources.append({
                'id': row[0], 'source_name': row[1], 'failure_reason': row[2],
                'failure_count': row[3], 'consecutive_failures': row[4],
                'last_failure': row[5]
            })
        return sources

    def close(self) -> None:
        """Close the database connection."""
        if self.conn:
            self.conn.close()
            logger.info("Database connection closed")