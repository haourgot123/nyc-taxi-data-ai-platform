"""Runtime settings, read from environment variables.

On the host, the repo-root .env is loaded (without overriding variables that
are already set). Inside a container, values come from the compose environment.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import find_dotenv, load_dotenv

_DOTENV_PATH = find_dotenv(usecwd=True)
if _DOTENV_PATH:
    load_dotenv(_DOTENV_PATH, override=False)


def _default_data_dir() -> Path:
    # Keep downloaded data next to the repo-root .env, i.e. <repo>/data
    base = Path(_DOTENV_PATH).parent if _DOTENV_PATH else Path.cwd()
    return base / "data"


def _split_months(value: str) -> list[str]:
    return [m.strip() for m in value.split(",") if m.strip()]


@dataclass(frozen=True)
class Settings:
    pg_host: str
    pg_port: int
    pg_db: str
    pg_user: str
    pg_password: str
    months: list[str]
    data_dir: Path
    speed: float

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def conninfo(self) -> str:
        return (
            f"host={self.pg_host} port={self.pg_port} dbname={self.pg_db} "
            f"user={self.pg_user} password={self.pg_password}"
        )

    @classmethod
    def from_env(cls) -> Settings:
        env = os.environ.get
        return cls(
            pg_host=env("POSTGRES_HOST", "localhost"),
            pg_port=int(env("POSTGRES_PORT", "5432")),
            pg_db=env("POSTGRES_DB", "cdc"),
            pg_user=env("POSTGRES_USER", "cdc"),
            pg_password=env("POSTGRES_PASSWORD", "cdc"),
            months=_split_months(env("SIMULATOR_MONTHS", "2026-01")),
            data_dir=Path(env("SIMULATOR_DATA_DIR") or _default_data_dir()),
            speed=float(env("SIMULATOR_SPEED", "60")),
        )
