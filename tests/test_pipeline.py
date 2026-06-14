"""Offline tests for the OpenAlex payload parser and the DB upsert path.

No network. Run with:  python -m pytest tests/
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src import pipeline
from src.db import Database


UCHICAGO_ID = "I40347166"


def _fake_work() -> dict:
    """A minimal fixture mimicking an OpenAlex /works payload."""
    return {
        "id": "https://openalex.org/W4400000001",
        "doi": "https://doi.org/10.1234/example.2025.001",
        "title": "A study of widgets",
        "display_name": "A study of widgets",
        "publication_date": "2025-03-14",
        "publication_year": 2025,
        "cited_by_count": 7,
        "primary_location": {
            "landing_page_url": "https://example.com/widgets",
            "source": {
                "display_name": "Journal of Widgets",
                "host_organization_name": "Widget Press",
            },
        },
        "open_access": {
            "is_oa": True,
            "oa_url": "https://example.com/widgets.pdf",
        },
        "authorships": [
            {
                "author": {
                    "id": "https://openalex.org/A5000000001",
                    "display_name": "Alice Chicago",
                },
                "institutions": [
                    {
                        "id": "https://openalex.org/I40347166",
                        "display_name": "University of Chicago",
                        "ror": "https://ror.org/024mw5h28",
                        "lineage": ["https://openalex.org/I40347166"],
                    }
                ],
            },
            {
                "author": {
                    "id": "https://openalex.org/A5000000002",
                    "display_name": "Bob Elsewhere",
                },
                "institutions": [
                    {
                        "id": "https://openalex.org/I99999999",
                        "display_name": "Some Other University",
                        "ror": "https://ror.org/zzzzzzzzz",
                        "lineage": ["https://openalex.org/I99999999"],
                    }
                ],
            },
        ],
    }


def test_parse_work_extracts_publication_fields():
    parsed = pipeline.parse_work(_fake_work(), UCHICAGO_ID)
    pub = parsed["publication"]
    assert pub["openalex_id"] == "W4400000001"
    assert pub["doi"] == "10.1234/example.2025.001"
    assert pub["title"] == "A study of widgets"
    assert pub["publication_year"] == 2025
    assert pub["journal_name"] == "Journal of Widgets"
    assert pub["publisher"] == "Widget Press"
    assert pub["citation_count"] == 7
    assert pub["is_open_access"] == 1
    assert pub["landing_page_url"] == "https://example.com/widgets"
    assert pub["source_database"] == "OpenAlex"
    # raw_json must round-trip cleanly
    assert json.loads(pub["raw_json"])["id"].endswith("W4400000001")


def test_parse_work_tags_uchicago_authors():
    parsed = pipeline.parse_work(_fake_work(), UCHICAGO_ID)
    auths = parsed["authorships"]
    assert len(auths) == 2
    assert auths[0]["author_name"] == "Alice Chicago"
    assert auths[0]["is_uchicago"] is True
    assert auths[1]["author_name"] == "Bob Elsewhere"
    assert auths[1]["is_uchicago"] is False
    # Position is preserved in input order
    assert auths[0]["position"] == 0
    assert auths[1]["position"] == 1


def test_upsert_is_idempotent(tmp_path):
    db = Database(tmp_path / "test.db")
    db.init_schema()
    parsed = pipeline.parse_work(_fake_work(), UCHICAGO_ID)

    s1 = db.upsert_publication(parsed["publication"])
    db.replace_authorships(parsed["publication"]["openalex_id"], parsed["authorships"])

    s2 = db.upsert_publication(parsed["publication"])
    db.replace_authorships(parsed["publication"]["openalex_id"], parsed["authorships"])

    assert s1 == "inserted"
    assert s2 == "updated"

    # exactly one publications row
    n = db.conn.execute("SELECT COUNT(*) AS n FROM publications").fetchone()["n"]
    assert n == 1
    # exactly two authorship rows (one per author), not duplicated
    n_auth = db.conn.execute("SELECT COUNT(*) AS n FROM authorships").fetchone()["n"]
    assert n_auth == 2
    db.close()


def test_run_log_lifecycle(tmp_path):
    db = Database(tmp_path / "test.db")
    db.init_schema()
    rid = db.start_run(from_updated_date="2025-06-01")
    db.finish_run(rid, "success", seen=10, inserted=8, updated=2)
    last = db.last_successful_run_started_at()
    assert last is not None
    rows = db.recent_runs(5)
    assert len(rows) == 1
    assert rows[0]["status"] == "success"
    assert rows[0]["records_inserted"] == 8
    db.close()
