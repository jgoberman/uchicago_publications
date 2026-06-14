#!/usr/bin/env python3
"""UChicago publications tracker — CLI entrypoint."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from src import config as config_mod
from src import logger as logger_mod
from src import pipeline
from src.db import Database

PROJECT_ROOT = Path(__file__).resolve().parent


def _resolve_config_path(arg: str | None) -> Path:
    if arg:
        return Path(arg).resolve()
    candidate = PROJECT_ROOT / "config.yaml"
    if not candidate.exists():
        example = PROJECT_ROOT / "config.example.yaml"
        raise FileNotFoundError(
            f"config.yaml not found at {candidate}. "
            f"Copy {example.name} to config.yaml and edit it, "
            f"or pass --config <path>."
        )
    return candidate


def cmd_run(args: argparse.Namespace) -> int:
    cfg = config_mod.load(_resolve_config_path(args.config), project_root=PROJECT_ROOT)
    logger_mod.setup(cfg.log_dir, cfg.log_level)
    result = pipeline.run(cfg, full_refresh=args.full_refresh)
    print(
        f"seen={result['seen']} inserted={result['inserted']} "
        f"updated={result['updated']} skipped={result['skipped']}"
    )
    return 0


def cmd_stats(args: argparse.Namespace) -> int:
    cfg = config_mod.load(_resolve_config_path(args.config), project_root=PROJECT_ROOT)
    db = Database(cfg.db_path)
    db.init_schema()
    s = db.stats()
    print(f"publications: {s['publications']}")
    print(f"open access:  {s['open_access']}")
    print("by year:")
    for year, n in s["by_year"]:
        print(f"  {year}: {n}")
    if s["last_run"]:
        r = s["last_run"]
        print(
            f"\nlast run: id={r['id']} status={r['status']} "
            f"started={r['started_at']} finished={r['finished_at']} "
            f"seen={r['records_seen']} inserted={r['records_inserted']} "
            f"updated={r['records_updated']}"
        )
        if r.get("error_message"):
            print(f"error: {r['error_message']}")
    else:
        print("\nno runs yet.")
    db.close()
    return 0


def cmd_runs(args: argparse.Namespace) -> int:
    cfg = config_mod.load(_resolve_config_path(args.config), project_root=PROJECT_ROOT)
    db = Database(cfg.db_path)
    db.init_schema()
    rows = db.recent_runs(args.limit)
    if not rows:
        print("no runs yet.")
        return 0
    for r in rows:
        print(
            f"id={r['id']:>4} status={r['status']:<8} "
            f"started={r['started_at']} finished={r['finished_at'] or '-':<19} "
            f"seen={r['records_seen']:>5} ins={r['records_inserted']:>5} "
            f"upd={r['records_updated']:>5} from_updated_date={r['from_updated_date'] or '-'}"
        )
        if r["error_message"]:
            print(f"        error: {r['error_message']}")
    db.close()
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="uchicago-publications")
    p.add_argument("--config", help="path to config.yaml (default: ./config.yaml)")
    sub = p.add_subparsers(dest="cmd", required=True)

    p_run = sub.add_parser("run", help="fetch and upsert new/updated publications")
    p_run.add_argument(
        "--full-refresh",
        action="store_true",
        help="ignore last-run cursor; sweep everything since from_publication_date",
    )
    p_run.set_defaults(func=cmd_run)

    p_stats = sub.add_parser("stats", help="print database summary")
    p_stats.set_defaults(func=cmd_stats)

    p_runs = sub.add_parser("runs", help="print recent pipeline run history")
    p_runs.add_argument("--limit", type=int, default=10)
    p_runs.set_defaults(func=cmd_runs)

    args = p.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
