import os
import sqlite3
from pathlib import Path

DB_PATH = Path(os.getenv("DEDUP_DB_PATH", "dedup.db"))


class DedupStore:
    def __init__(self):
        self.conn = sqlite3.connect(DB_PATH, check_same_thread=False)
        self._create_tables()

    def _create_tables(self):
        self.conn.executescript(
            """
        CREATE TABLE IF NOT EXISTS events (
            topic TEXT,
            event_id TEXT,
            PRIMARY KEY (topic, event_id)
        );
        CREATE TABLE IF NOT EXISTS stats (
            key TEXT PRIMARY KEY,
            value INTEGER NOT NULL DEFAULT 0
        );
        INSERT OR IGNORE INTO stats (key, value) VALUES ('received', 0);
        INSERT OR IGNORE INTO stats (key, value) VALUES ('unique_processed', 0);
        INSERT OR IGNORE INTO stats (key, value) VALUES ('duplicate_dropped', 0);
        """
        )
        self.conn.commit()

    def is_duplicate(self, topic, event_id):
        cursor = self.conn.execute(
            "SELECT 1 FROM events WHERE topic=? AND event_id=?",
            (topic, event_id),
        )
        return cursor.fetchone() is not None

    def save(self, topic, event_id):
        try:
            self.conn.execute(
                "INSERT INTO events (topic, event_id) VALUES (?, ?)",
                (topic, event_id),
            )
            self.conn.commit()
            return True
        except sqlite3.IntegrityError:
            return False

    # ── persistent stats ───────────────────────────────────────────────

    def increment_stat(self, key: str, amount: int = 1):
        self.conn.execute(
            "UPDATE stats SET value = value + ? WHERE key = ?",
            (amount, key),
        )
        self.conn.commit()

    def get_stat(self, key: str) -> int:
        row = self.conn.execute(
            "SELECT value FROM stats WHERE key = ?", (key,)
        ).fetchone()
        return row[0] if row else 0

    def get_all_topics(self) -> list[str]:
        rows = self.conn.execute(
            "SELECT DISTINCT topic FROM events"
        ).fetchall()
        return [r[0] for r in rows]