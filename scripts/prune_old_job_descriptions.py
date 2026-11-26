#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["psycopg[binary]>=3.2,<4"]
# ///
"""Preview or clear descriptions for old, closed, untouched jobs.

Dry-run is the default. Use --apply only after reviewing the count and estimated
description bytes. Job rows and their non-description metadata are preserved.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime, time, timezone
import os

import psycopg

ELIGIBLE_WHERE = """
    j.description_text IS NOT NULL
    AND j.published_at < %s
    AND j.published_at_source = 'provider'
    AND j.closed_at IS NOT NULL
    AND NOT EXISTS (
        SELECT 1 FROM job_matches m WHERE m.job_id = j.job_id
    )
    AND NOT EXISTS (
        SELECT 1 FROM user_job_state s WHERE s.job_id = j.job_id
    )
    AND NOT EXISTS (
        SELECT 1 FROM user_job_status_history h WHERE h.job_id = j.job_id
    )
    AND NOT EXISTS (
        SELECT 1 FROM job_profile_reviews r WHERE r.job_id = j.job_id
    )
    AND NOT EXISTS (
        SELECT 1 FROM profile_recommendation_items i WHERE i.job_id = j.job_id
    )
"""


def _cutoff(value: str) -> date:
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("use YYYY-MM-DD for --before") from exc
    if parsed.isoformat() != value:
        raise argparse.ArgumentTypeError("use YYYY-MM-DD for --before")
    return parsed


def _cutoff_timestamp(value: date) -> datetime:
    return datetime.combine(value, time.min, tzinfo=timezone.utc)


def _summary(conn: psycopg.Connection, cutoff: datetime) -> tuple[int, int]:
    row = conn.execute(
        f"""
        SELECT count(*)::bigint,
               COALESCE(sum(pg_column_size(j.description_text)), 0)::bigint
        FROM jobs AS j
        WHERE {ELIGIBLE_WHERE}
        """,
        (cutoff,),
    ).fetchone()
    return int(row[0]), int(row[1])


def _clear(conn: psycopg.Connection, cutoff: datetime) -> tuple[int, int]:
    row = conn.execute(
        f"""
        WITH eligible AS MATERIALIZED (
            SELECT j.job_id,
                   pg_column_size(j.description_text)::bigint AS description_bytes
            FROM jobs AS j
            WHERE {ELIGIBLE_WHERE}
            FOR UPDATE OF j
        ),
        cleared AS (
            UPDATE jobs AS j
            SET description_text = NULL,
                updated_at = now()
            FROM eligible AS e
            WHERE j.job_id = e.job_id
            RETURNING e.description_bytes
        )
        SELECT count(*)::bigint,
               COALESCE(sum(description_bytes), 0)::bigint
        FROM cleared
        """,
        (cutoff,),
    ).fetchone()
    return int(row[0]), int(row[1])


def _human_bytes(value: int) -> str:
    return f"{value:,} bytes ({value / (1024 * 1024):.2f} MiB)"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Clear descriptions from old, closed jobs with no match, recommendation, "
            "or user-interaction history. Dry-run unless --apply is supplied."
        )
    )
    parser.add_argument(
        "--before",
        required=True,
        type=_cutoff,
        metavar="YYYY-MM-DD",
        help="consider provider-published jobs before this UTC date",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="clear eligible descriptions; without this flag, only preview",
    )
    args = parser.parse_args(argv)

    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        parser.error("DATABASE_URL is not set")
    cutoff = _cutoff_timestamp(args.before)

    with psycopg.connect(dsn) as conn:
        if args.apply:
            with conn.transaction():
                count, byte_count = _clear(conn, cutoff)
            print(
                f"Cleared descriptions from {count:,} jobs published before "
                f"{args.before}; estimated prior description size: "
                f"{_human_bytes(byte_count)}. Job rows and history were kept."
            )
        else:
            count, byte_count = _summary(conn, cutoff)
            print(
                f"Dry run only. {count:,} eligible jobs published before "
                f"{args.before}; estimated description size: {_human_bytes(byte_count)}. "
                "No data changed. Add --apply to clear these descriptions."
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
