from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta
from typing import Any

from .config import Config
from .db import Database
from .openalex import OpenAlexClient, PlanUpgradeRequired


log = logging.getLogger("uchicago_publications")


def _strip_doi(doi: str | None) -> str | None:
    """OpenAlex returns DOIs as 'https://doi.org/10.x/...'. Store the raw DOI."""
    if not doi:
        return None
    prefix = "https://doi.org/"
    return doi[len(prefix):] if doi.startswith(prefix) else doi


def _strip_openalex_id(value: str | None) -> str | None:
    """OpenAlex returns IDs as 'https://openalex.org/W123...'. Store the short ID."""
    if not value:
        return None
    prefix = "https://openalex.org/"
    return value[len(prefix):] if value.startswith(prefix) else value


def parse_work(work: dict[str, Any], target_institution_id: str) -> dict[str, Any]:
    """Flatten an OpenAlex /works payload into our row shape.

    Returns a dict with two keys: 'publication' (publications-table row) and
    'authorships' (list of authorship rows). Keeps the full payload in
    publication['raw_json'] for replay.
    """
    openalex_id = _strip_openalex_id(work.get("id"))
    if not openalex_id:
        raise ValueError(f"work has no id: {work!r}")

    host = work.get("primary_location") or {}
    source = host.get("source") or {}
    oa = work.get("open_access") or {}

    publication = {
        "openalex_id": openalex_id,
        "doi": _strip_doi(work.get("doi")),
        "title": work.get("title") or work.get("display_name"),
        "publication_date": work.get("publication_date"),
        "publication_year": work.get("publication_year"),
        "journal_name": source.get("display_name"),
        "publisher": source.get("host_organization_name"),
        "citation_count": work.get("cited_by_count"),
        "is_open_access": int(bool(oa.get("is_oa"))),
        "open_access_url": oa.get("oa_url"),
        "landing_page_url": host.get("landing_page_url")
            or (f"https://doi.org/{_strip_doi(work.get('doi'))}" if work.get("doi") else None),
        "source_database": "OpenAlex",
        "raw_json": json.dumps(work, ensure_ascii=False),
    }

    authorships = []
    for position, a in enumerate(work.get("authorships", [])):
        author = a.get("author") or {}
        affiliations = []
        for inst in a.get("institutions", []) or []:
            affiliations.append({
                "name": inst.get("display_name"),
                "ror": inst.get("ror"),
                "openalex_id": _strip_openalex_id(inst.get("id")),
                "lineage": [_strip_openalex_id(x) for x in (inst.get("lineage") or [])],
            })
        is_uchicago = any(
            target_institution_id in (aff.get("lineage") or [])
            or aff.get("openalex_id") == target_institution_id
            for aff in affiliations
        )
        authorships.append({
            "position": position,
            "author_name": author.get("display_name"),
            "author_openalex_id": _strip_openalex_id(author.get("id")),
            "is_uchicago": is_uchicago,
            "affiliations": affiliations,
        })

    return {"publication": publication, "authorships": authorships}


def _compute_from_updated_date(cfg: Config, db: Database) -> str | None:
    """Server-side incremental date — only valid on OpenAlex paid plans.

    Returned only when cfg.openalex.use_updated_date_filter is True. On the
    free plan, the pipeline does a full sweep each run and relies on
    idempotent upserts for correctness; `records_inserted` in the runs table
    is still the right "new since last run" signal.
    """
    if not cfg.openalex.use_updated_date_filter:
        return None
    last_started = db.last_successful_run_started_at()
    if not last_started:
        return None
    # last_started is 'YYYY-MM-DD HH:MM:SS' UTC from SQLite's datetime('now').
    last_date = datetime.strptime(last_started[:10], "%Y-%m-%d").date()
    cutoff = last_date - timedelta(days=cfg.incremental_overlap_days)
    floor = datetime.strptime(cfg.from_publication_date, "%Y-%m-%d").date()
    return max(cutoff, floor).isoformat()


def run(cfg: Config, full_refresh: bool = False) -> dict[str, int]:
    db = Database(cfg.db_path)
    db.init_schema()

    from_updated_date = None if full_refresh else _compute_from_updated_date(cfg, db)
    run_id = db.start_run(from_updated_date)

    log.info(
        "starting run id=%d institution=%s from_publication_date=%s from_updated_date=%s",
        run_id, cfg.institution.openalex_id, cfg.from_publication_date,
        from_updated_date or "(none, full sweep)",
    )

    fetch_kwargs = dict(
        institution_id=cfg.institution.openalex_id,
        from_publication_date=cfg.from_publication_date,
        from_updated_date=from_updated_date,
    )

    seen = inserted = updated = skipped = 0
    try:
        with OpenAlexClient(cfg.mailto, cfg.openalex) as client:
            try:
                works_iter = client.iter_works(**fetch_kwargs)
                # Pull the first work to surface PlanUpgradeRequired *before*
                # we start iterating mid-stream.
                _peek = next(works_iter, None)
            except PlanUpgradeRequired as e:
                log.warning(
                    "OpenAlex rejected from_updated_date (%s). "
                    "Falling back to full sweep — set "
                    "openalex.use_updated_date_filter: false in config to "
                    "silence this.", e,
                )
                fetch_kwargs["from_updated_date"] = None
                from_updated_date = None
                works_iter = client.iter_works(**fetch_kwargs)
                _peek = next(works_iter, None)

            def _stream():
                if _peek is not None:
                    yield _peek
                yield from works_iter

            for work in _stream():
                seen += 1
                try:
                    parsed = parse_work(work, cfg.institution.openalex_id)
                except Exception as e:  # noqa: BLE001
                    skipped += 1
                    log.warning("skipping malformed work: %s", e)
                    continue

                status = db.upsert_publication(parsed["publication"])
                db.replace_authorships(
                    parsed["publication"]["openalex_id"], parsed["authorships"]
                )
                if status == "inserted":
                    inserted += 1
                else:
                    updated += 1

                if seen % 200 == 0:
                    db.conn.commit()
                    log.info("progress: seen=%d inserted=%d updated=%d skipped=%d",
                             seen, inserted, updated, skipped)

        db.conn.commit()
        db.finish_run(run_id, "success", seen, inserted, updated)
        log.info(
            "run %d complete: seen=%d inserted=%d updated=%d skipped=%d",
            run_id, seen, inserted, updated, skipped,
        )
        return {"seen": seen, "inserted": inserted, "updated": updated, "skipped": skipped}

    except Exception as e:
        db.conn.commit()
        db.finish_run(run_id, "failed", seen, inserted, updated, error=str(e))
        log.exception("run %d failed after seen=%d", run_id, seen)
        raise
    finally:
        db.close()
