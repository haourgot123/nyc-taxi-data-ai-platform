"""Command line entry point: `simulator download | init-db | replay`."""

from __future__ import annotations

import argparse
import logging

from simulator import db
from simulator.config import Settings
from simulator.download import download_all, ensure_zones
from simulator.replayer import Replayer, ReplayOptions


def _months(value: str) -> list[str]:
    return [m.strip() for m in value.split(",") if m.strip()]


def build_parser(settings: Settings) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="simulator", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p_dl = sub.add_parser("download", help="download Yellow Taxi parquet files + zone lookup")
    p_dl.add_argument(
        "--months",
        type=_months,
        default=settings.months,
        help="comma-separated YYYY-MM list (default: SIMULATOR_MONTHS)",
    )

    sub.add_parser("init-db", help="create tables and load taxi zones")

    p_rp = sub.add_parser("replay", help="replay trips into PostgreSQL by pickup time")
    p_rp.add_argument("--months", type=_months, default=settings.months)
    p_rp.add_argument(
        "--speed",
        type=float,
        default=settings.speed,
        help="simulated seconds per real second (default: SIMULATOR_SPEED)",
    )
    p_rp.add_argument("--tick", type=float, default=1.0, help="seconds between inserts")
    p_rp.add_argument("--max-rows", type=int, default=None, help="stop after N inserts")
    return parser


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = Settings.from_env()
    args = build_parser(settings).parse_args(argv)

    if args.command == "download":
        download_all(settings.raw_dir, args.months)

    elif args.command == "init-db":
        # Must run before registering the CDC connector: the "filtered" publication
        # only includes tables that already exist
        zones_csv = ensure_zones(settings.raw_dir)
        with db.connect(settings.conninfo) as conn:
            db.init_schema(conn)
            db.load_zones(conn, zones_csv)

    elif args.command == "replay":
        opts = ReplayOptions(
            months=args.months,
            raw_dir=settings.raw_dir,
            speed=args.speed,
            tick=args.tick,
            max_rows=args.max_rows,
        )
        with db.connect(settings.conninfo) as conn:
            Replayer(conn, opts).run()


if __name__ == "__main__":
    main()
