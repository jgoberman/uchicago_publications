from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml


@dataclass(frozen=True)
class OpenAlexConfig:
    per_page: int
    min_request_interval_seconds: float
    max_retries: int
    timeout_seconds: int
    # OpenAlex moved `from_updated_date` behind a paid plan
    # (Premium / Institutional / Partner). On the free tier the filter returns
    # 429 "Plan upgrade required", so this defaults to False and the pipeline
    # full-sweeps each run. Idempotent upserts make the result identical;
    # only API-call count differs. Flip to true if you have a paid key.
    use_updated_date_filter: bool


@dataclass(frozen=True)
class InstitutionConfig:
    name: str
    openalex_id: str
    ror_id: str


@dataclass(frozen=True)
class Config:
    mailto: str
    institution: InstitutionConfig
    from_publication_date: str
    db_path: Path
    incremental_overlap_days: int
    log_level: str
    log_dir: Path
    openalex: OpenAlexConfig
    project_root: Path


def load(config_path: str | Path, project_root: str | Path | None = None) -> Config:
    """Load a config YAML.

    Relative `db_path` / `log_dir` are resolved against `project_root` (if
    given) or against the config file's parent directory. Pass the project
    root explicitly to keep these paths stable regardless of where the config
    file lives.
    """
    config_path = Path(config_path).resolve()
    project_root = Path(project_root).resolve() if project_root else config_path.parent
    with config_path.open() as f:
        raw = yaml.safe_load(f)

    inst = raw["institution"]
    oa = raw.get("openalex", {})

    return Config(
        mailto=raw["mailto"],
        institution=InstitutionConfig(
            name=inst["name"],
            openalex_id=inst["openalex_id"],
            ror_id=inst["ror_id"],
        ),
        from_publication_date=raw["from_publication_date"],
        db_path=(project_root / raw["db_path"]).resolve(),
        incremental_overlap_days=int(raw.get("incremental_overlap_days", 2)),
        log_level=raw.get("log_level", "INFO"),
        log_dir=(project_root / raw.get("log_dir", "logs")).resolve(),
        openalex=OpenAlexConfig(
            per_page=int(oa.get("per_page", 200)),
            min_request_interval_seconds=float(oa.get("min_request_interval_seconds", 0.15)),
            max_retries=int(oa.get("max_retries", 5)),
            timeout_seconds=int(oa.get("timeout_seconds", 30)),
            use_updated_date_filter=bool(oa.get("use_updated_date_filter", False)),
        ),
        project_root=project_root,
    )
