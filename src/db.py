from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any, Iterable


SCHEMA = """
CREATE TABLE IF NOT EXISTS publications (
    openalex_id      TEXT PRIMARY KEY,
    doi              TEXT,
    title            TEXT,
    publication_date TEXT,
    publication_year INTEGER,
    journal_name     TEXT,
    publisher        TEXT,
    citation_count   INTEGER,
    is_open_access   INTEGER,
    open_access_url  TEXT,
    landing_page_url TEXT,
    source_database  TEXT DEFAULT 'OpenAlex',
    raw_json         TEXT,
    first_seen_at    TEXT DEFAULT (datetime('now')),
    last_updated_at  TEXT DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_pub_doi  ON publications(doi);
CREATE INDEX IF NOT EXISTS idx_pub_year ON publications(publication_year);
CREATE INDEX IF NOT EXISTS idx_pub_date ON publications(publication_date);

CREATE TABLE IF NOT EXISTS authorships (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    openalex_id        TEXT NOT NULL REFERENCES publications(openalex_id) ON DELETE CASCADE,
    position           INTEGER,
    author_name        TEXT,
    author_openalex_id TEXT,
    is_uchicago        INTEGER,
    affiliations_json  TEXT
);

CREATE INDEX IF NOT EXISTS idx_authorships_pub ON authorships(openalex_id);
CREATE INDEX IF NOT EXISTS idx_authorships_uc  ON authorships(is_uchicago);

CREATE TABLE IF NOT EXISTS runs (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at         TEXT DEFAULT (datetime('now')),
    finished_at        TEXT,
    from_updated_date  TEXT,
    records_seen       INTEGER DEFAULT 0,
    records_inserted   INTEGER DEFAULT 0,
    records_updated    INTEGER DEFAULT 0,
    status             TEXT,
    error_message      TEXT
);

CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status, started_at);
"""


UPSERT_PUB = """
INSERT INTO publications (
    openalex_id, doi, title, publication_date, publication_year,
    journal_name, publisher, citation_count, is_open_access,
    open_access_url, landing_page_url, source_database, raw_json,
    first_seen_at, last_updated_at
) VALUES (
    :openalex_id, :doi, :title, :publication_date, :publication_year,
    :journal_name, :publisher, :citation_count, :is_open_access,
    :open_access_url, :landing_page_url, :source_database, :raw_json,
    datetime('now'), datetime('now')
)
ON CONFLICT(openalex_id) DO UPDATE SET
    doi              = excluded.doi,
    title            = excluded.title,
    publication_date = excluded.publication_date,
    publication_year = excluded.publication_year,
    journal_name     = excluded.journal_name,
    publisher        = excluded.publisher,
    citation_count   = excluded.citation_count,
    is_open_access   = excluded.is_open_access,
    open_access_url  = excluded.open_access_url,
    landing_page_url = excluded.landing_page_url,
    raw_json         = excluded.raw_json,
    last_updated_at  = datetime('now')
"""


class Database:
    def __init__(self, path: Path):
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(path))
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA foreign_keys = ON")
        self.conn.execute("PRAGMA journal_mode = WAL")

    def init_schema(self) -> None:
        self.conn.executescript(SCHEMA)
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    # ---- publications --------------------------------------------------

    def upsert_publication(self, pub: dict[str, Any]) -> str:
        """Returns 'inserted' or 'updated'."""
        existed = self.conn.execute(
            "SELECT 1 FROM publications WHERE openalex_id = ?",
            (pub["openalex_id"],),
        ).fetchone() is not None
        self.conn.execute(UPSERT_PUB, pub)
        return "updated" if existed else "inserted"

    def replace_authorships(
        self, openalex_id: str, authorships: Iterable[dict[str, Any]]
    ) -> None:
        self.conn.execute(
            "DELETE FROM authorships WHERE openalex_id = ?", (openalex_id,)
        )
        rows = [
            (
                openalex_id,
                a["position"],
                a["author_name"],
                a["author_openalex_id"],
                int(a["is_uchicago"]),
                json.dumps(a["affiliations"], ensure_ascii=False),
            )
            for a in authorships
        ]
        self.conn.executemany(
            """INSERT INTO authorships (
                openalex_id, position, author_name, author_openalex_id,
                is_uchicago, affiliations_json
            ) VALUES (?, ?, ?, ?, ?, ?)""",
            rows,
        )

    # ---- runs ----------------------------------------------------------

    def start_run(self, from_updated_date: str | None) -> int:
        cur = self.conn.execute(
            """INSERT INTO runs (from_updated_date, status)
               VALUES (?, 'running')""",
            (from_updated_date,),
        )
        self.conn.commit()
        return cur.lastrowid

    def finish_run(
        self,
        run_id: int,
        status: str,
        seen: int,
        inserted: int,
        updated: int,
        error: str | None = None,
    ) -> None:
        self.conn.execute(
            """UPDATE runs
               SET finished_at = datetime('now'),
                   records_seen = ?,
                   records_inserted = ?,
                   records_updated = ?,
                   status = ?,
                   error_message = ?
               WHERE id = ?""",
            (seen, inserted, updated, status, error, run_id),
        )
        self.conn.commit()

    def last_successful_run_started_at(self) -> str | None:
        row = self.conn.execute(
            """SELECT started_at FROM runs
               WHERE status = 'success'
               ORDER BY id DESC LIMIT 1"""
        ).fetchone()
        return row["started_at"] if row else None

    def recent_runs(self, limit: int = 10) -> list[sqlite3.Row]:
        return list(
            self.conn.execute(
                "SELECT * FROM runs ORDER BY id DESC LIMIT ?", (limit,)
            )
        )

    # ---- stats ---------------------------------------------------------

    def stats(self) -> dict[str, Any]:
        pub_count = self.conn.execute(
            "SELECT COUNT(*) AS n FROM publications"
        ).fetchone()["n"]
        oa_count = self.conn.execute(
            "SELECT COUNT(*) AS n FROM publications WHERE is_open_access = 1"
        ).fetchone()["n"]
        by_year = list(
            self.conn.execute(
                """SELECT publication_year AS year, COUNT(*) AS n
                   FROM publications
                   GROUP BY publication_year
                   ORDER BY publication_year"""
            )
        )
        last_run = self.conn.execute(
            "SELECT * FROM runs ORDER BY id DESC LIMIT 1"
        ).fetchone()
        return {
            "publications": pub_count,
            "open_access": oa_count,
            "by_year": [(r["year"], r["n"]) for r in by_year],
            "last_run": dict(last_run) if last_run else None,
        }
