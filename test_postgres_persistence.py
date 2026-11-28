#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["psycopg[binary]>=3.2,<4"]
# ///
"""Regression tests for the PostgreSQL persistence adapter.

Run with ``uv run test_postgres_persistence.py``. Adapter tests replace the
scraper's HTTP function with fixture payloads. The database test starts a
temporary local PostgreSQL cluster, so it never touches the configured Replit
database or requires network access.
"""

from __future__ import annotations

import getpass
import argparse
import csv
import json
import shutil
import socket
import subprocess
import sys
import tempfile
from unittest.mock import patch
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator
from urllib.error import HTTPError

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent / "scripts"))

import job_boards
import postgres_persistence as persistence
import prune_old_job_descriptions as description_cleanup
import export_match_reports as match_reports


def _with_fetch(payload, fn):
    """Run fn with the scraper's network function replaced by a fixture."""
    original = job_boards.fetch
    job_boards.fetch = lambda *args, **kwargs: json.dumps(payload).encode()
    try:
        return fn()
    finally:
        job_boards.fetch = original


def _row(
    external_id: str,
    *,
    ats: str = "ashby",
    title: str = "Backend Engineer",
    description: str | None = "Build reliable systems.",
    published_at: datetime | None = None,
) -> dict:
    return {
        "ats": ats,
        "slug": "acme",
        "external_id": external_id,
        "title": title,
        "department": "Engineering",
        "team": "Platform",
        "employment_type": "Full-time",
        "location_raw": "Remote",
        "address": None,
        "is_remote": True,
        "workplace_type": "remote",
        "published_at": published_at,
        "source_updated_at": None,
        "job_url": f"https://jobs.example.test/{external_id}",
        "description_text": description,
    }


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@contextmanager
def _temporary_postgres() -> Iterator[str]:
    """Yield a DSN for a throwaway local PostgreSQL database."""
    required = {name: shutil.which(name) for name in ("initdb", "pg_ctl")}
    missing = [name for name, path in required.items() if path is None]
    if missing:
        raise AssertionError(
            f"PostgreSQL test tools are unavailable: {', '.join(missing)}"
        )

    with tempfile.TemporaryDirectory(prefix="postgres-persistence-test-") as tmp:
        root = Path(tmp)
        data_dir = root / "data"
        socket_dir = root / "socket"
        socket_dir.mkdir()
        port = _free_port()
        database = "persistence_regression_test"
        user = getpass.getuser()
        started = False

        subprocess.run(
            [
                required["initdb"],
                "--pgdata",
                str(data_dir),
                "--no-locale",
                "--encoding=UTF8",
                "--auth=trust",
                f"--username={user}",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            subprocess.run(
                [
                    required["pg_ctl"],
                    "--pgdata",
                    str(data_dir),
                    "--log",
                    str(root / "postgres.log"),
                    "--options",
                    f"-h 127.0.0.1 -k {socket_dir} -p {port}",
                    "--wait",
                    "start",
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
            started = True
            maintenance_dsn = (
                f"host={socket_dir} port={port} dbname=postgres user={user}"
            )
            with psycopg.connect(maintenance_dsn, autocommit=True) as conn:
                conn.execute(f'CREATE DATABASE "{database}"')
            yield f"host={socket_dir} port={port} dbname={database} user={user}"
        finally:
            if started:
                subprocess.run(
                    [
                        required["pg_ctl"],
                        "--pgdata",
                        str(data_dir),
                        "--mode",
                        "immediate",
                        "stop",
                    ],
                    check=True,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                )


def test_completed_board_commits_before_later_import_is_interrupted():
    with _temporary_postgres() as dsn:
        args = argparse.Namespace(
            ats="workday",
            board=None,
            boards_from=None,
            daily=False,
            match=False,
            recommend=False,
            generate_profile=False,
            export_report=False,
            export_recommendations=False,
            published_after=None,
            greenhouse_content=False,
            workday_bruteforce=False,
            recommend_batch_size=10,
            user_email=None,
        )
        first_row = _row(
            "first.wd1/Careers:req-1",
            ats="workday",
            published_at=datetime(2026, 9, 1, tzinfo=timezone.utc),
        )
        fetch_results = iter([
            ([first_row], 0),
            KeyboardInterrupt("simulated interruption"),
        ])

        def fetch(*args, **kwargs):
            result = next(fetch_results)
            if isinstance(result, BaseException):
                raise result
            return result

        with patch.dict(persistence.os.environ, {"DATABASE_URL": dsn}), patch.object(
            persistence,
            "_board_specs",
            return_value=[
                ("workday", "first.wd1/Careers"),
                ("workday", "second.wd1/Careers"),
            ],
        ), patch.object(persistence, "_fetch_normalized", side_effect=fetch):
            try:
                persistence.run(args)
            except KeyboardInterrupt:
                pass
            else:
                raise AssertionError("the simulated second-board interruption must escape")

        with psycopg.connect(dsn) as observer:
            assert observer.execute(
                "SELECT external_id FROM jobs ORDER BY external_id"
            ).fetchall() == [("first.wd1/Careers:req-1",)]


def test_daily_run_automatically_resumes_same_scope_and_cutoff():
    with _temporary_postgres() as dsn:
        args = argparse.Namespace(
            ats="workday",
            board=None,
            boards_from=None,
            daily=True,
            daily_all_ats=False,
            resume=False,
            match=False,
            recommend=False,
            generate_profile=False,
            export_report=False,
            export_recommendations=False,
            published_after="2026-08-26",
            greenhouse_content=False,
            workday_bruteforce=False,
            recommend_batch_size=10,
            user_email=None,
        )
        specs = [
            ("workday", "first.wd1/Careers"),
            ("workday", "second.wd1/Careers"),
        ]
        phase = "first"
        calls: list[tuple[str, str]] = []

        def fetch(ats, slug, *args, **kwargs):
            calls.append((phase, slug))
            if phase == "first" and slug.startswith("second."):
                raise KeyboardInterrupt("simulated workspace restart")
            if phase == "second" and slug.startswith("first."):
                raise AssertionError("completed board must be skipped on resume")
            row = _row(
                f"{slug}:req-1",
                ats="workday",
                published_at=datetime(2026, 9, 1, tzinfo=timezone.utc),
            )
            return [row], 0

        with patch.dict(persistence.os.environ, {"DATABASE_URL": dsn}), patch.object(
            persistence, "_board_specs", return_value=specs
        ), patch.object(persistence, "_fetch_normalized", side_effect=fetch):
            try:
                persistence.run(args)
            except KeyboardInterrupt:
                pass
            else:
                raise AssertionError("the first invocation must be interrupted")

            phase = "second"
            assert persistence.run(args) == 0

        assert calls.count(("first", "first.wd1/Careers")) == 1
        assert calls.count(("first", "second.wd1/Careers")) == 1
        assert calls.count(("second", "second.wd1/Careers")) == 1
        assert ("second", "first.wd1/Careers") not in calls
        with psycopg.connect(dsn) as observer:
            run_rows = observer.execute(
                """
                SELECT status, ats_scope, published_after, board_count
                FROM daily_import_runs
                ORDER BY import_run_id
                """
            ).fetchall()
            assert run_rows == [
                (
                    "completed",
                    ["workday"],
                    datetime(2026, 8, 26, tzinfo=timezone.utc),
                    2,
                )
            ]
            board_rows = observer.execute(
                """
                SELECT rb.position, rb.status, rb.attempts
                FROM daily_import_run_boards AS rb
                ORDER BY rb.position
                """
            ).fetchall()
            assert board_rows == [(1, "completed", 1), (2, "completed", 1)]


def test_legacy_daily_run_with_matching_evidence_skips_board_phase():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            conn.commit()
            company_id = conn.execute(
                """
                INSERT INTO companies (display_name)
                VALUES ('Acme')
                RETURNING company_id
                """
            ).fetchone()[0]
            ashby_board = conn.execute(
                """
                INSERT INTO job_boards (company_id, ats, slug, source_url)
                VALUES (%s, 'ashby', 'acme', 'https://jobs.example.test/acme')
                RETURNING board_id
                """,
                (company_id,),
            ).fetchone()[0]
            workday_board = conn.execute(
                """
                INSERT INTO job_boards (company_id, ats, slug, source_url)
                VALUES (%s, 'workday', 'acme.wd1/Careers',
                        'https://acme.wd1.myworkdayjobs.com/Careers')
                RETURNING board_id
                """,
                (company_id,),
            ).fetchone()[0]
            run_id = conn.execute(
                """
                INSERT INTO daily_import_runs (
                    ats_scope, published_after, started_at, board_count
                ) VALUES (%s, %s, now() - interval '1 day', 2)
                RETURNING import_run_id
                """,
                (["ashby", "workday"], datetime(2026, 8, 26, tzinfo=timezone.utc)),
            ).fetchone()[0]
            conn.execute(
                """
                INSERT INTO daily_import_run_boards
                    (import_run_id, board_id, position, status)
                VALUES (%s, %s, 1, 'failed'), (%s, %s, 2, 'completed')
                """,
                (run_id, ashby_board, run_id, workday_board),
            )
            job_id = conn.execute(
                """
                INSERT INTO jobs (
                    board_id, ats, external_id, title, job_url
                ) VALUES (%s, 'ashby', 'acme:role-1', 'Project Manager',
                          'https://jobs.example.test/role-1')
                RETURNING job_id
                """,
                (ashby_board,),
            ).fetchone()[0]
            user_id = conn.execute(
                """
                INSERT INTO users (name, email)
                VALUES ('Test User', 'test@example.test')
                RETURNING user_id
                """
            ).fetchone()[0]
            conn.execute(
                """
                INSERT INTO job_matches
                    (user_id, job_id, score, match_status)
                VALUES (%s, %s, 80, 'matched')
                """,
                (user_id, job_id),
            )
            conn.commit()

            assert persistence._daily_run_phase(conn, run_id) == "workday_enrichment"
            assert conn.execute(
                "SELECT phase FROM daily_import_runs WHERE import_run_id = %s",
                (run_id,),
            ).fetchone()[0] == "workday_enrichment"


def test_daily_failed_board_does_not_block_job_level_downstream():
    with _temporary_postgres() as dsn:
        args = argparse.Namespace(
            ats="workday", board=None, boards_from=None, daily=True,
            daily_all_ats=False, resume=False, match=True, recommend=False,
            generate_profile=False, export_report=False,
            export_recommendations=False, published_after="2026-08-26",
            greenhouse_content=False, workday_bruteforce=False,
            recommend_batch_size=10, user_email=None,
        )
        specs = [
            ("workday", "first.wd1/Careers"),
            ("workday", "flaky.wd1/Careers"),
        ]
        flaky_attempts = 0
        calls: list[str] = []

        def fetch(ats, slug, *args, **kwargs):
            nonlocal flaky_attempts
            calls.append(slug)
            if slug.startswith("flaky.") and flaky_attempts == 0:
                flaky_attempts += 1
                raise TimeoutError("temporary failure")
            return [
                _row(
                    f"{slug}:req-1",
                    ats="workday",
                    published_at=datetime(2026, 9, 1, tzinfo=timezone.utc),
                )
            ], 0

        with patch.dict(persistence.os.environ, {"DATABASE_URL": dsn}), patch.object(
            persistence, "_board_specs", return_value=specs
        ), patch.object(persistence, "_fetch_normalized", side_effect=fetch):
            assert persistence.run(args) == 0
            assert persistence.run(args) == 0

        assert calls.count("first.wd1/Careers") == 2
        assert calls.count("flaky.wd1/Careers") == 2
        with psycopg.connect(dsn) as observer:
            assert observer.execute(
                "SELECT status FROM daily_import_runs ORDER BY import_run_id"
            ).fetchall() == [("completed_with_errors",), ("completed",)]
            assert observer.execute(
                """
                SELECT attempts, status
                FROM daily_import_run_boards AS rb
                JOIN job_boards AS b ON b.board_id = rb.board_id
                WHERE b.slug = 'flaky.wd1/Careers'
                ORDER BY rb.import_run_id DESC
                LIMIT 1
                """
            ).fetchone() == (1, "completed")


def test_daily_run_refuses_a_concurrent_daily_process():
    with _temporary_postgres() as dsn:
        args = argparse.Namespace(daily=True, ats="workday")
        with psycopg.connect(dsn, autocommit=True) as owner:
            assert owner.execute(
                "SELECT pg_try_advisory_lock(hashtext('daily-import:workday'))"
            ).fetchone()[0]
            with patch.dict(persistence.os.environ, {"DATABASE_URL": dsn}):
                try:
                    persistence.run(args)
                except SystemExit as exc:
                    assert "already running for workday" in str(exc)
                else:
                    raise AssertionError("a concurrent daily run must be rejected")


def test_ats_scope_can_select_every_provider_except_workday():
    selected = persistence._ats_list("all,-workday")
    assert "workday" not in selected
    assert set(selected) == set(persistence.ATS_NAMES) - {"workday"}


def test_daily_disjoint_ats_scopes_can_hold_locks_together():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn, autocommit=True) as owner:
            assert owner.execute(
                "SELECT pg_try_advisory_lock(hashtext('daily-import:workday'))"
            ).fetchone()[0]
            args = argparse.Namespace(daily=True, ats="ashby")
            with patch.dict(persistence.os.environ, {"DATABASE_URL": dsn}):
                with patch.object(persistence, "_run", return_value=0) as run_import:
                    assert persistence.run(args) == 0
                    run_import.assert_called_once_with(args)


def test_daily_failure_threshold_allows_at_least_98_percent_success():
    assert persistence._daily_failures_allow_downstream(0, 0)
    assert persistence._daily_failures_allow_downstream(9, 1889)
    assert persistence._daily_failures_allow_downstream(1, 101)
    assert persistence._daily_failures_allow_downstream(2, 100)
    assert persistence._daily_failures_allow_downstream(20, 1000)
    assert not persistence._daily_failures_allow_downstream(21, 1000)


def test_daily_enrichment_threshold_allows_at_least_90_percent_jobs():
    assert persistence._daily_enrichment_allows_downstream(0, 0)
    assert persistence._daily_enrichment_allows_downstream(90, 100)
    assert persistence._daily_enrichment_allows_downstream(180, 200)
    assert persistence._daily_enrichment_allows_downstream(195, 200)
    assert not persistence._daily_enrichment_allows_downstream(89, 100)


def test_daily_board_retry_backoff_is_default_for_permanent_and_transient_errors():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            conn.commit()
            now = datetime.now(timezone.utc)
            with conn.transaction():
                with conn.cursor() as cur:
                    permanent_board = persistence._ensure_board(
                        cur, "ashby", "permanent-failure", now
                    )
                    transient_board = persistence._ensure_board(
                        cur, "workday", "example.wd3/transient-failure", now
                    )
                    run_id = cur.execute(
                        """
                        INSERT INTO daily_import_runs (
                            ats_scope, published_after, board_count
                        ) VALUES (%s, %s, 2)
                        RETURNING import_run_id
                        """,
                        (["ashby", "workday"], now),
                    ).fetchone()[0]
                    cur.execute(
                        """
                        INSERT INTO daily_import_run_boards
                            (import_run_id, board_id, position)
                        VALUES (%s, %s, 1), (%s, %s, 2)
                        """,
                        (run_id, permanent_board, run_id, transient_board),
                    )

            persistence._record_daily_board_failure(
                conn,
                run_id,
                permanent_board,
                job_boards.NotFound("board gone"),
                automatic_retry=False,
            )
            persistence._record_daily_board_failure(
                conn,
                run_id,
                transient_board,
                HTTPError(
                    "https://jobs.example/board", 429,
                    "Too Many Requests", {}, None,
                ),
                automatic_retry=False,
            )
            retry_delays = conn.execute(
                """
                SELECT board_id, EXTRACT(EPOCH FROM retry_after - now())
                FROM daily_import_run_boards
                WHERE import_run_id = %s
                """,
                (run_id,),
            ).fetchall()
            delays = dict(retry_delays)
            assert delays[permanent_board] > 29 * 24 * 60 * 60
            assert 14 * 60 <= delays[transient_board] <= 16 * 60


def test_workday_detail_failure_reasons_are_specific():
    assert persistence._workday_detail_failure_reason(
        HTTPError("https://jobs.example/1", 429, "Too Many Requests", {}, None)
    ) == "http_429"
    assert persistence._workday_detail_failure_reason(
        job_boards.BoardDeadlineExceeded("detail deadline")
    ) == "board_deadline_exceeded"
    assert persistence._workday_detail_failure_reason() == "no_usable_description"

    with patch.object(
        job_boards,
        "workday_detail_fields",
        side_effect=TimeoutError("detail request timed out"),
    ):
        assert persistence._fetch_workday_detail_candidate(
            3, "https://jobs.example/3"
        ) == (3, None, "timeout")


def test_workday_detail_candidates_honor_retry_time_and_profile_filters():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            conn.commit()
            started_at = datetime.now(timezone.utc) - timedelta(hours=1)
            with conn.transaction():
                with conn.cursor() as cur:
                    board_id = persistence._ensure_board(
                        cur,
                        "workday",
                        "example.wd3/profile-filter-test",
                        started_at,
                    )
                    cur.execute(
                        """
                        INSERT INTO users (
                            name, email, target_roles, base_country,
                            remote_allowed, onsite_allowed, hybrid_allowed
                        ) VALUES (
                            'Test User', 'test@example.test',
                            ARRAY['Project Manager'], 'Spain', TRUE, TRUE, TRUE
                        )
                        """
                    )
                    run_id = cur.execute(
                        """
                        INSERT INTO daily_import_runs (
                            ats_scope, published_after, started_at, board_count
                        ) VALUES (%s, %s, %s, 1)
                        RETURNING import_run_id
                        """,
                        (["workday"], started_at, started_at),
                    ).fetchone()[0]
                    cur.execute(
                        """
                        INSERT INTO daily_import_run_boards
                            (import_run_id, board_id, position, status)
                        VALUES (%s, %s, 1, 'completed')
                        """,
                        (run_id, board_id),
                    )
                    cur.execute(
                        """
                        INSERT INTO jobs (
                            board_id, company, ats, external_id, title,
                            job_url, location_raw, is_remote, workplace_type,
                            workday_detail_attempts, workday_detail_retry_after
                        ) VALUES
                            (%s, 'Test', 'workday', 'due', 'Project Manager',
                             'https://jobs.example/due', 'Remote - Spain', TRUE, 'remote',
                             1, now() - interval '1 minute'),
                            (%s, 'Test', 'workday', 'waiting', 'Project Manager',
                             'https://jobs.example/waiting', 'Remote - Spain', TRUE, 'remote',
                             1, now() + interval '1 hour'),
                            (%s, 'Test', 'workday', 'wrong-role', 'Dentist',
                             'https://jobs.example/wrong-role', 'Remote - Spain', TRUE, 'remote',
                             0, NULL),
                            (%s, 'Test', 'workday', 'wrong-location', 'Project Manager',
                             'https://jobs.example/wrong-location', 'Bengaluru, India',
                             FALSE, 'onsite', 0, NULL)
                        """,
                        (board_id, board_id, board_id, board_id),
                    )

            candidates = persistence._workday_enrichment_candidates(conn, run_id)
            assert list(candidates) == [board_id]
            assert candidates[board_id]["slug"] == "example.wd3/profile-filter-test"
            assert len(candidates[board_id]["jobs"]) == 1
            assert candidates[board_id]["jobs"][0][1] is not None
            assert persistence._workday_enrichment_remaining(conn, run_id) == 2


def test_deferred_workday_enrichment_persists_classified_retry():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            conn.commit()
            started_at = datetime.now(timezone.utc) - timedelta(hours=1)
            slug = "example.wd3/retry-test"
            with conn.transaction():
                with conn.cursor() as cur:
                    board_id = persistence._ensure_board(
                        cur, "workday", slug, started_at
                    )
                    cur.execute(
                        """
                        INSERT INTO users (
                            name, email, target_roles, base_country,
                            remote_allowed, onsite_allowed, hybrid_allowed
                        ) VALUES (
                            'Test User', 'test@example.test',
                            ARRAY['Project Manager'], 'Spain', TRUE, TRUE, TRUE
                        )
                        """
                    )
                    run_id = cur.execute(
                        """
                        INSERT INTO daily_import_runs (
                            ats_scope, published_after, started_at, board_count
                        ) VALUES (%s, %s, %s, 1)
                        RETURNING import_run_id
                        """,
                        (["workday"], started_at, started_at),
                    ).fetchone()[0]
                    cur.execute(
                        """
                        INSERT INTO daily_import_run_boards
                            (import_run_id, board_id, position, status)
                        VALUES (%s, %s, 1, 'completed')
                        """,
                        (run_id, board_id),
                    )
                    job_id = cur.execute(
                        """
                        INSERT INTO jobs (
                            board_id, company, ats, external_id, title, job_url,
                            location_raw, is_remote, workplace_type
                        ) VALUES (
                            %s, 'Test', 'workday', 'retry-job',
                            'Project Manager', 'https://jobs.example/retry',
                            'Remote - Spain', TRUE, 'remote'
                        )
                        RETURNING job_id
                        """,
                        (board_id,),
                    ).fetchone()[0]

            real_candidates = persistence._workday_enrichment_candidates

            def candidates_for_test(conn, requested_run_id, *, due_only=True):
                if due_only:
                    return {
                        board_id: {
                            "slug": slug,
                            "jobs": [(job_id, "https://jobs.example/retry")],
                        }
                    }
                return real_candidates(
                    conn, requested_run_id, due_only=due_only
                )

            with (
                patch.object(
                    persistence,
                    "_workday_enrichment_candidates",
                    side_effect=candidates_for_test,
                ),
                patch.object(
                    persistence,
                    "_enrich_workday_board",
                    return_value=(slug, [], 1, [(job_id, "http_429")]),
                ),
            ):
                result = persistence._deferred_workday_enrichment(
                    dsn, run_id, "worker"
                )

            assert result == {
                "candidates": 1,
                "enriched": 0,
                "failed": 1,
                "remaining": 1,
            }
            assert conn.execute(
                """
                SELECT workday_detail_attempts, workday_detail_error,
                       workday_detail_retry_after > now()
                FROM jobs WHERE job_id = %s
                """,
                (job_id,),
            ).fetchone() == (1, "http_429", True)


def test_relevance_prefilter_keeps_listing_but_rejects_irrelevant_descriptions():
    user = {
        "target_roles": ["Project Manager"],
        "target_industries": [],
        "profile_json": {},
        "base_city": "Madrid",
        "base_country": "Spain",
        "remote_allowed": True,
        "onsite_allowed": True,
        "hybrid_allowed": True,
        "willing_to_relocate": False,
        "relocation_cities": [],
        "relocation_countries": [],
    }
    india_onsite = {
        "ats": "greenhouse",
        "title": "Project Manager",
        "location_raw": "Bengaluru, India",
        "is_remote": False,
        "workplace_type": "onsite",
    }
    spain_remote = india_onsite | {
        "location_raw": "Remote - Spain",
        "is_remote": True,
        "workplace_type": "remote",
    }
    dentist = spain_remote | {"title": "Dentist"}

    assert not persistence._job_is_enrichment_candidate(india_onsite, [user])
    assert persistence._job_is_enrichment_candidate(spain_remote, [user])
    assert not persistence._job_is_enrichment_candidate(dentist, [user])

    rows = [
        india_onsite | {"description_text": "Long description"},
        spain_remote | {"description_text": "Relevant description"},
    ]
    filtered = persistence._strip_irrelevant_job_descriptions(rows, [user])
    assert filtered[0]["description_text"] is None
    assert filtered[0]["title"] == "Project Manager"
    assert filtered[1]["description_text"] == "Relevant description"


def test_daily_auto_deactivation_requires_three_distinct_notfound_dates():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            conn.commit()
            boards = {}
            with conn.transaction():
                with conn.cursor() as cur:
                    for slug in (
                        "repeat-three-dates",
                        "same-date-retries",
                        "recovered",
                        "transient-errors",
                        "still-running",
                    ):
                        boards[slug] = persistence._ensure_board(
                            cur,
                            "ashby",
                            slug,
                            datetime(2026, 8, 1, tzinfo=timezone.utc),
                        )

            run_sequence = 0

            def record_outcome(
                slug: str,
                day: int,
                *,
                status: str = "failed",
                error_type: str | None = "NotFound",
                run_status: str | None = None,
            ) -> None:
                nonlocal run_sequence
                run_sequence += 1
                started_at = datetime(
                    2026, 8, day, tzinfo=timezone.utc
                ) + timedelta(hours=run_sequence % 20)
                final_run_status = run_status or (
                    "completed_with_errors"
                    if status == "failed"
                    else "completed"
                )
                run_id = conn.execute(
                    """
                    INSERT INTO daily_import_runs (
                        ats_scope, published_after, status, phase,
                        started_at, board_count
                    ) VALUES (
                        %s, %s, %s, %s, %s, 1
                    )
                    RETURNING import_run_id
                    """,
                    (
                        ["ashby"],
                        datetime(2026, 8, 1, tzinfo=timezone.utc),
                        final_run_status,
                        "board_import" if final_run_status == "running" else "completed",
                        started_at,
                    ),
                ).fetchone()[0]
                conn.execute(
                    """
                    INSERT INTO daily_import_run_boards (
                        import_run_id, board_id, position, status,
                        attempts, error_type, completed_at
                    ) VALUES (%s, %s, 1, %s, 1, %s, %s)
                    """,
                    (
                        run_id,
                        boards[slug],
                        status,
                        error_type,
                        started_at,
                    ),
                )
                conn.commit()

            for day in (1, 2, 3):
                record_outcome("repeat-three-dates", day)
            for _ in range(3):
                record_outcome("same-date-retries", 4)
            for day in (5, 6, 7):
                record_outcome("recovered", day)
            record_outcome("recovered", 8, status="completed", error_type=None)
            for day in (9, 10, 11):
                record_outcome(
                    "transient-errors", day, error_type="HTTPError"
                )
            for day in (12, 13):
                record_outcome("still-running", day)
            record_outcome(
                "still-running",
                14,
                run_status="running",
            )

            with conn.transaction():
                deactivated = persistence._deactivate_repeated_notfound_boards(
                    conn
                )

            assert deactivated == [("ashby", "repeat-three-dates")]
            active_statuses = dict(
                conn.execute(
                    """
                    SELECT slug, active
                    FROM job_boards
                    WHERE slug = ANY(%s)
                    """,
                    (list(boards),),
                ).fetchall()
            )
            assert active_statuses == {
                "repeat-three-dates": False,
                "same-date-retries": True,
                "recovered": True,
                "transient-errors": True,
                "still-running": True,
            }


def test_daily_workday_concurrency_stays_serial_to_reduce_rate_limits():
    queues = {
        "ashby": [("ashby", "board")],
        "workday": [("workday", "one"), ("workday", "two")],
    }
    active = {"ashby": 0, "workday": 1}

    assert persistence._daily_workday_limit(queues, active) == 1
    assert persistence._daily_workday_limit(
        {"ashby": [], "workday": queues["workday"]},
        {"ashby": 0, "workday": 0},
    ) == 1
    assert persistence._daily_workday_limit(
        {"workday": queues["workday"]},
        {"ashby": 1, "workday": 0},
    ) == 1
    assert persistence.DAILY_WORKDAY_DETAIL_CONCURRENCY == 2
    assert persistence._daily_board_limit("ashby") == 3
    assert persistence._daily_board_limit("bamboohr") == 3
    assert persistence._daily_board_limit("personio") == 3


def test_daily_resume_keeps_snapshot_and_separates_scope_and_cutoff():
    with _temporary_postgres() as dsn:
        cutoff = datetime(2026, 8, 26, tzinfo=timezone.utc)
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            with conn.transaction():
                with conn.cursor() as cur:
                    first_id = persistence._ensure_board(
                        cur, "workday", "first.wd1/Careers", cutoff
                    )
                    second_id = persistence._ensure_board(
                        cur, "workday", "second.wd1/Careers", cutoff
                    )
            run_id, items, resumed, count, effective_cutoff = (
                persistence._prepare_daily_import_run(
                conn, ["workday"], cutoff
                )
            )
            assert resumed is False and count == 2
            assert effective_cutoff == cutoff
            assert [item[1] for item in items] == [first_id, second_id]
            with conn.transaction():
                with conn.cursor() as cur:
                    persistence._record_daily_board_success(
                        cur, run_id, first_id, fetched=0, inserted=0, updated=0
                    )
                    persistence._ensure_board(
                        cur, "workday", "third.wd1/Careers", cutoff
                    )
                    cur.execute(
                        "UPDATE job_boards SET active=FALSE WHERE board_id=%s",
                        (second_id,),
                    )

            same_id, remaining, resumed, count, effective_cutoff = (
                persistence._prepare_daily_import_run(conn, ["workday"], cutoff)
            )
            assert resumed is True and same_id == run_id and count == 2
            assert effective_cutoff == cutoff
            assert [(item[1], item[3]) for item in remaining] == [
                (second_id, "second.wd1/Careers")
            ]

            newer_id, newer_items, resumed, count, effective_cutoff = (
                persistence._prepare_daily_import_run(
                    conn,
                    ["workday"],
                    datetime(2026, 8, 27, tzinfo=timezone.utc),
                )
            )
            assert resumed is False and newer_id != run_id and count == 2
            assert effective_cutoff == datetime(2026, 8, 27, tzinfo=timezone.utc)
            assert [item[3] for item in newer_items] == [
                "first.wd1/Careers",
                "third.wd1/Careers",
            ]

            ashby_id, ashby_items, resumed, count, effective_cutoff = (
                persistence._prepare_daily_import_run(conn, ["ashby"], cutoff)
            )
            assert resumed is False and ashby_id not in {run_id, newer_id}
            assert count == 0 and ashby_items == []
            assert effective_cutoff == cutoff


def test_auto_resume_reclaims_expired_run_and_keeps_original_cutoff():
    with _temporary_postgres() as dsn:
        original_cutoff = datetime(2026, 8, 26, tzinfo=timezone.utc)
        next_cutoff = datetime(2026, 8, 27, tzinfo=timezone.utc)
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            with conn.transaction():
                with conn.cursor() as cur:
                    board_id = persistence._ensure_board(
                        cur, "smartrecruiters", "acme", original_cutoff
                    )

            run_id, items, resumed, count, effective_cutoff = (
                persistence._prepare_daily_import_run(
                    conn,
                    ["smartrecruiters"],
                    original_cutoff,
                    auto_resume=True,
                    worker_id="old-worker",
                )
            )
            assert not resumed and count == 1
            assert items[0][1] == board_id
            assert effective_cutoff == original_cutoff

            with conn.transaction():
                conn.execute(
                    """
                    UPDATE daily_import_runs
                    SET lease_expires_at = now() - interval '1 minute'
                    WHERE import_run_id = %s
                    """,
                    (run_id,),
                )

            resumed_id, pending, resumed, count, effective_cutoff = (
                persistence._prepare_daily_import_run(
                    conn,
                    ["smartrecruiters"],
                    next_cutoff,
                    auto_resume=True,
                    worker_id="new-worker",
                )
            )
            assert resumed and resumed_id == run_id
            assert count == 1 and len(pending) == 1
            assert effective_cutoff == original_cutoff
            assert conn.execute(
                "SELECT worker_id FROM daily_import_runs WHERE import_run_id = %s",
                (run_id,),
            ).fetchone() == ("new-worker",)


def test_adapter_mappings_are_offline_and_keep_descriptions():
    ashby_rows, skipped = _with_fetch(
        {
            "jobs": [
                {
                    "id": "ashby-1",
                    "isListed": True,
                    "title": "Backend Engineer",
                    "location": "Remote",
                    "isRemote": True,
                    "publishedAt": "2026-08-01T10:00:00Z",
                    "updatedAt": "2026-08-02T10:00:00Z",
                    "jobUrl": "https://jobs.ashby.test/ashby-1",
                    "descriptionPlain": "<p>Build &amp; ship.</p>",
                }
            ]
        },
        lambda: persistence._fetch_normalized("ashby", "acme"),
    )
    assert skipped == 0 and len(ashby_rows) == 1
    ashby = ashby_rows[0]
    assert ashby["external_id"] == "ashby-1"
    assert ashby["description_text"] == "Build & ship."
    assert ashby["published_at"] == datetime(
        2026, 8, 1, 10, tzinfo=timezone.utc
    )
    assert ashby["source_updated_at"] == datetime(
        2026, 8, 2, 10, tzinfo=timezone.utc
    )

    lever_rows, skipped = _with_fetch(
        [
            {
                "id": "lever-1",
                "text": "Platform Engineer",
                "categories": {"location": "Remote", "team": "Platform"},
                "workplaceType": "remote",
                "createdAt": 1750119882479,
                "hostedUrl": "https://jobs.lever.test/lever-1",
                "descriptionPlain": "Operate <b>critical</b> services.",
            }
        ],
        lambda: persistence._fetch_normalized("lever", "acme"),
    )
    assert skipped == 0 and len(lever_rows) == 1
    assert lever_rows[0]["title"] == "Platform Engineer"
    assert lever_rows[0]["description_text"] == "Operate critical services."
    assert lever_rows[0]["published_at"] == datetime(
        2025, 6, 17, 0, 24, 42, tzinfo=timezone.utc
    )

    greenhouse_rows, skipped = _with_fetch(
        {
            "jobs": [
                {
                    "id": 42,
                    "title": "Recruiter",
                    "location": {"name": "New York"},
                    "first_published": "2026-08-03",
                    "content": "<p>Should remain deferred.</p>",
                }
            ]
        },
        lambda: persistence._fetch_normalized("greenhouse", "acme"),
    )
    assert skipped == 0 and greenhouse_rows[0]["external_id"] == "42"
    assert greenhouse_rows[0]["description_text"] is None

    hibob_rows, skipped = _with_fetch(
        {
            "jobAdDetails": [
                {
                    "id": "8b8fa627-e06a-4fe4-ab09-d080aa3144ec",
                    "title": "Senior Accounts Payable and Treasury",
                    "department": "Finance",
                    "publishedAt": "2026-11-19T09:57:05.043504Z",
                    "workspaceTypeId": "on_site",
                    "employmentType": "Permanent",
                    "site": "Gibraltar",
                    "postingLocations": [
                        {
                            "city": "Gibraltar",
                            "country": "Gibraltar",
                            "displayValue": "Gibraltar",
                        }
                    ],
                    "description": "<div>Finance &amp; treasury.</div>",
                }
            ]
        },
        lambda: persistence._fetch_normalized("hibob", "acme"),
    )
    assert skipped == 0 and len(hibob_rows) == 1
    assert hibob_rows[0]["external_id"] == (
        "acme:8b8fa627-e06a-4fe4-ab09-d080aa3144ec"
    )
    assert hibob_rows[0]["title"] == "Senior Accounts Payable and Treasury"
    assert hibob_rows[0]["location_raw"] == "Gibraltar"
    assert hibob_rows[0]["workplace_type"] == "onsite"
    assert hibob_rows[0]["published_at"] == datetime(
        2026, 11, 19, 9, 57, 5, tzinfo=timezone.utc
    )
    assert hibob_rows[0]["description_text"] == "Finance & treasury."
    assert hibob_rows[0]["job_url"].endswith(
        "/jobs/8b8fa627-e06a-4fe4-ab09-d080aa3144ec"
    )

    bamboohr_rows, skipped = _with_fetch(
        {
            "meta": {"totalCount": 1},
            "result": [
                {
                    "id": "bamboo-1",
                    "jobOpeningName": "Current BambooHR role",
                    "location": {"city": "Paris", "state": None},
                }
            ],
        },
        lambda: persistence._fetch_normalized(
            "bamboohr",
            "acme",
            published_after=datetime(2026, 8, 1, tzinfo=timezone.utc),
        ),
    )
    assert skipped == 0 and len(bamboohr_rows) == 1
    assert bamboohr_rows[0]["external_id"] == "acme:bamboo-1"
    assert bamboohr_rows[0]["published_at"] is None
    assert bamboohr_rows[0]["published_at_source"] is None

    workable_meta: dict[str, object] = {}
    original_workable_get = job_boards._workable_get_json
    job_boards._workable_get_json = lambda *args, **kwargs: {
        "jobs": [
            {
                "shortcode": "old-workable-1",
                "title": "Older Engineer",
                "state": "published",
                "publishedAt": "2026-07-01T10:00:00Z",
                "location": {"city": "Paris", "country": "France"},
            }
        ]
    }
    try:
        workable_rows, skipped = persistence._fetch_normalized(
            "workable",
            "acme",
            published_after=datetime(2026, 8, 1, tzinfo=timezone.utc),
            meta=workable_meta,
        )
    finally:
        job_boards._workable_get_json = original_workable_get
    assert skipped == 0 and not workable_rows
    assert workable_meta["workable_source_job_count"] == 1


def test_timestamp_conversion_handles_iso_epoch_and_invalid_values():
    assert persistence._timestamp("2026-08-01T12:30:00Z") == datetime(
        2026, 8, 1, 12, 30, tzinfo=timezone.utc
    )
    assert persistence._timestamp("2026-08-01") == datetime(
        2026, 8, 1, tzinfo=timezone.utc
    )
    assert persistence._timestamp(1750119882479) == datetime(
        2025, 6, 17, 0, 24, 42, 479000, tzinfo=timezone.utc
    )
    assert persistence._timestamp(None) is None
    assert persistence._timestamp("not a timestamp") is None


def test_etag_coverage_is_safe_for_recent_cutoff_scans():
    older = datetime(2026, 8, 26, tzinfo=timezone.utc)
    newer = datetime(2026, 9, 3, tzinfo=timezone.utc)
    assert persistence._etag_covers(None, None) is True
    assert persistence._etag_covers(None, newer) is True
    assert persistence._etag_covers(older, older) is True
    assert persistence._etag_covers(older, newer) is True
    assert persistence._etag_covers(older, None) is False
    assert persistence._etag_covers(newer, older) is False


def test_daily_mode_is_not_treated_as_matching_only():
    args = type(
        "Args",
        (),
        {
            "match": True,
            "daily": True,
            "board": None,
            "boards_from": None,
        },
    )()
    assert not (
        args.match
        and not args.board
        and not args.boards_from
        and not getattr(args, "daily", False)
    )


def test_daily_board_specs_use_all_active_postgres_boards():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            with conn.transaction():
                with conn.cursor() as cur:
                    seen_at = datetime(2026, 9, 3, tzinfo=timezone.utc)
                    persistence._ensure_board(cur, "greenhouse", "daily-a", seen_at)
                    persistence._ensure_board(cur, "greenhouse", "daily-b", seen_at)
                    persistence._ensure_board(cur, "lever", "daily-lever", seen_at)
                    inactive_id = persistence._ensure_board(
                        cur, "lever", "daily-disabled", seen_at
                    )
                    cur.execute(
                        "UPDATE job_boards SET active = FALSE WHERE board_id = %s",
                        (inactive_id,),
                    )
                    closed_id = persistence._ensure_board(
                        cur, "greenhouse", "daily-closed", seen_at
                    )
                    cur.execute(
                        "UPDATE job_boards SET closed_at = %s WHERE board_id = %s",
                        (seen_at, closed_id),
                    )

            specs = persistence._database_board_specs(
                conn, ["ashby", "greenhouse", "lever"]
            )
            assert ("greenhouse", "daily-a") in specs
            assert ("greenhouse", "daily-b") in specs
            assert ("lever", "daily-lever") in specs
            assert ("lever", "daily-disabled") not in specs
            assert ("greenhouse", "daily-closed") not in specs
            assert persistence._database_has_board_rows(conn, ["lever"]) is True


def test_matching_scope_only_evaluates_selected_ats():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            seen_at = datetime(2026, 8, 27, tzinfo=timezone.utc)
            with conn.transaction():
                with conn.cursor() as cur:
                    ashby_board = persistence._ensure_board(
                        cur, "ashby", "scope-ashby", seen_at
                    )
                    lever_board = persistence._ensure_board(
                        cur, "lever", "scope-lever", seen_at
                    )
                    valid = {
                        "location_raw": "Remote - Spain",
                        "address": {"country": "ES"},
                    }
                    persistence._upsert_board_jobs(
                        cur,
                        ashby_board,
                        "scope-ashby",
                        [_row("ashby-scope", title="Program Manager") | valid],
                        seen_at,
                    )
                    persistence._upsert_board_jobs(
                        cur,
                        lever_board,
                        "scope-lever",
                        [_row(
                            "lever-scope",
                            ats="lever",
                            title="Program Manager",
                        ) | valid],
                        seen_at,
                    )

            stats = persistence.run_matching(
                conn,
                user_email=persistence.KONSTANTIN_EMAIL,
                ats=("lever",),
                now=seen_at,
            )
            assert stats["matched"] == 1
            assert conn.execute(
                """
                SELECT j.ats, j.external_id
                FROM job_matches AS jm
                JOIN users AS u ON u.user_id = jm.user_id
                JOIN jobs AS j ON j.job_id = jm.job_id
                WHERE u.email = %s
                """,
                (persistence.KONSTANTIN_EMAIL,),
            ).fetchall() == [("lever", "lever-scope")]


def test_board_etag_state_round_trips_and_refreshes_on_304():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            fetched_at = datetime(2026, 8, 26, tzinfo=timezone.utc)
            with conn.transaction():
                with conn.cursor() as cur:
                    board_id = persistence._ensure_board(
                        cur, "greenhouse", "etag-fixture", fetched_at
                    )
                    persistence._save_board_etag(
                        cur,
                        board_id,
                        '"fixture-etag"',
                        fetched_at,
                        fetched_at,
                    )

            assert persistence._board_fetch_state(
                conn, "greenhouse", "etag-fixture"
            ) == (board_id, '"fixture-etag"', fetched_at)

            unchanged_at = datetime(2026, 8, 27, tzinfo=timezone.utc)
            with conn.transaction():
                with conn.cursor() as cur:
                    persistence._mark_board_unchanged(
                        cur, board_id, unchanged_at, fetched_at
                    )
            state = conn.execute(
                """
                SELECT last_seen, etag, etag_seen_at, etag_published_after
                FROM job_boards
                WHERE board_id = %s
                """,
                (board_id,),
            ).fetchone()
            assert state == (
                unchanged_at,
                '"fixture-etag"',
                unchanged_at,
                fetched_at,
            )


def test_bamboohr_unknown_date_uses_original_first_seen_timestamp():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            first_seen = datetime(2026, 9, 18, 12, 30, tzinfo=timezone.utc)
            later_seen = datetime(2026, 9, 19, 12, 30, tzinfo=timezone.utc)
            with conn.transaction():
                with conn.cursor() as cur:
                    board_id = persistence._ensure_board(
                        cur, "bamboohr", "acme", first_seen
                    )
                    rows = [_row("acme:bamboo-1", ats="bamboohr")]
                    assert persistence._upsert_board_jobs(
                        cur, board_id, "acme", rows, first_seen
                    ) == (1, 0)

            stored = conn.execute(
                """
                SELECT first_seen, last_seen, published_at, published_at_source
                FROM jobs
                WHERE ats = 'bamboohr' AND external_id = 'acme:bamboo-1'
                """
            ).fetchone()
            assert stored == (
                first_seen,
                first_seen,
                first_seen,
                "first_seen",
            )

            with conn.transaction():
                with conn.cursor() as cur:
                    assert persistence._upsert_board_jobs(
                        cur, board_id, "acme", rows, later_seen
                    ) == (1, 0)

            stored = conn.execute(
                """
                SELECT first_seen, last_seen, published_at, published_at_source
                FROM jobs
                WHERE ats = 'bamboohr' AND external_id = 'acme:bamboo-1'
                """
            ).fetchone()
            assert stored == (
                first_seen,
                later_seen,
                first_seen,
                "first_seen",
            )


def test_greenhouse_deferred_enrichment_uses_content_payload():
    payload_rows = [
        {
            "external_id": "greenhouse-1",
            "description_text": "A full Greenhouse description.",
        },
        {
            "external_id": "greenhouse-2",
            "description_text": None,
        },
    ]
    with patch.object(
        persistence,
        "_fetch_normalized",
        return_value=(payload_rows, 0),
    ) as fetch:
        result = persistence._enrich_greenhouse_board(
            {
                "slug": "acme",
                "jobs": [(101, "greenhouse-1"), (102, "greenhouse-2")],
            }
        )

    assert result == (
        "acme",
        [
            {
                "job_id": 101,
                "description_text": "A full Greenhouse description.",
            }
        ],
        1,
    )
    fetch.assert_called_once_with(
        "greenhouse",
        "acme",
        published_after=None,
        greenhouse_content=True,
    )


def test_deferred_daily_enrichment_runs_greenhouse_and_workday_in_parallel():
    greenhouse_result = {
        "candidates": 10,
        "enriched": 9,
        "failed": 1,
        "remaining": 1,
    }
    workday_result = {
        "candidates": 4,
        "enriched": 2,
        "failed": 2,
        "remaining": 2,
    }
    with (
        patch.object(
            persistence,
            "_deferred_greenhouse_enrichment",
            return_value=greenhouse_result,
        ) as greenhouse,
        patch.object(
            persistence,
            "_deferred_workday_enrichment",
            return_value=workday_result,
        ) as workday,
    ):
        results = persistence._deferred_daily_enrichment(
            "dsn",
            47,
            "worker",
            ("greenhouse", "workday", "bamboohr"),
        )

    assert results == {
        "greenhouse": greenhouse_result,
        "workday": workday_result,
    }
    greenhouse.assert_called_once_with("dsn", 47, "worker")
    workday.assert_called_once_with("dsn", 47, "worker")


def test_daily_enrichment_stats_excludes_bamboohr_jobs():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            cutoff = datetime(2026, 9, 17, tzinfo=timezone.utc)
            with conn.transaction():
                with conn.cursor() as cur:
                    greenhouse_board = persistence._ensure_board(
                        cur, "greenhouse", "greenhouse-acme", cutoff
                    )
                    bamboohr_board = persistence._ensure_board(
                        cur, "bamboohr", "bamboo-acme", cutoff
                    )
                    cur.execute(
                        """
                        INSERT INTO users (
                            name, email, target_roles, base_country,
                            remote_allowed, onsite_allowed, hybrid_allowed
                        ) VALUES (
                            'Test User', 'test@example.test',
                            ARRAY['Project Manager'], 'Spain', TRUE, TRUE, TRUE
                        )
                        """
                    )
                    run_id = cur.execute(
                        """
                        INSERT INTO daily_import_runs (
                            ats_scope, published_after, started_at, board_count
                        ) VALUES (%s, %s, %s, 2)
                        RETURNING import_run_id
                        """,
                        (["greenhouse", "bamboohr"], cutoff, cutoff),
                    ).fetchone()[0]
                    cur.execute(
                        """
                        INSERT INTO daily_import_run_boards
                            (import_run_id, board_id, position, status)
                        VALUES (%s, %s, 1, 'completed'),
                               (%s, %s, 2, 'completed')
                        """,
                        (run_id, greenhouse_board, run_id, bamboohr_board),
                    )
                    cur.execute(
                        """
                        INSERT INTO jobs (
                            board_id, company, ats, external_id, title,
                            published_at, description_text, location_raw,
                            is_remote, workplace_type
                        ) VALUES
                            (%s, 'Greenhouse Acme', 'greenhouse', 'gh-1',
                             'Project Manager', %s, 'Description',
                             'Remote - Spain', TRUE, 'remote'),
                            (%s, 'Greenhouse Acme', 'greenhouse', 'gh-2',
                             'Product Manager', %s, NULL,
                             'Remote - Spain', TRUE, 'remote'),
                            (%s, 'Bamboo Acme', 'bamboohr', 'bh-1',
                             'Project Manager', NULL, NULL, NULL, FALSE, 'onsite')
                        """,
                        (
                            greenhouse_board,
                            cutoff,
                            greenhouse_board,
                            cutoff,
                            bamboohr_board,
                        ),
                    )

            assert persistence._daily_enrichment_stats(conn, run_id) == {
                "total_jobs": 2,
                "enriched_jobs": 1,
                "missing_jobs": 1,
                "coverage_percent": 50.0,
            }


def test_hibob_schema_and_upgrade_migration_allow_board_and_job_rows():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            conn.execute(Path("migrations/005_hibob_ats.sql").read_text())
            with conn.transaction():
                with conn.cursor() as cur:
                    seen_at = datetime(2026, 11, 25, tzinfo=timezone.utc)
                    board_id = persistence._ensure_board(
                        cur, "hibob", "example", seen_at
                    )
                    inserted, closed = persistence._upsert_board_jobs(
                        cur,
                        board_id,
                        "Example",
                        [_row("example:hibob-1", ats="hibob")],
                        seen_at,
                    )
                    assert (inserted, closed) == (1, 0)
            assert conn.execute(
                "SELECT ats, external_id FROM jobs WHERE ats = 'hibob'"
            ).fetchone() == ("hibob", "example:hibob-1")


def test_postgres_schema_constraints_repeat_import_and_lifecycle():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            with conn.transaction():
                with conn.cursor() as cur:
                    first_seen = datetime(2026, 8, 1, tzinfo=timezone.utc)
                    board_id = persistence._ensure_board(
                        cur, "ashby", "acme", first_seen
                    )
                    rows = [
                        _row("job-1", published_at=first_seen),
                        _row("job-2", title="Data Engineer", published_at=first_seen),
                    ]
                    inserted, closed = persistence._upsert_board_jobs(
                        cur, board_id, "acme", rows, first_seen
                    )
                    assert (inserted, closed) == (2, 0)

            tables = {
                row[0]
                for row in conn.execute(
                    """
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = current_schema()
                    """
                )
            }
            assert tables == {
                "companies",
                "job_boards",
                "jobs",
                "users",
                "job_matches",
                "daily_import_runs",
                "daily_import_run_boards",
                "profile_recommendation_runs",
                "job_profile_reviews",
                "profile_recommendation_items",
                "user_job_state",
                "user_job_status_history",
                "feedback_signals",
            }
            board_columns = {
                row[0]
                for row in conn.execute(
                    """
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = current_schema()
                      AND table_name = 'job_boards'
                    """
                )
            }
            assert {
                "active",
                "etag",
                "etag_seen_at",
                "etag_published_after",
            } <= board_columns

            user = conn.execute(
                """
                SELECT name, email, active, is_default, profile_text, cv_text,
                       target_roles, target_industries, base_city, base_country,
                       base_latitude, base_longitude, remote_allowed,
                       onsite_allowed, onsite_max_distance_km, hybrid_allowed,
                       hybrid_max_distance_km, willing_to_relocate,
                       relocation_cities, relocation_countries, min_match_score
                FROM users
                WHERE email = %s
                """,
                (persistence.KONSTANTIN_EMAIL,),
            ).fetchone()
            assert user is not None
            assert user[:10] == (
                "Konstantin Kondev",
                persistence.KONSTANTIN_EMAIL,
                True,
                True,
                persistence.KONSTANTIN_PROFILE_TEXT,
                persistence.KONSTANTIN_CV_TEXT,
                list(persistence.KONSTANTIN_TARGET_ROLES),
                list(persistence.KONSTANTIN_TARGET_INDUSTRIES),
                "Estepona",
                "Spain",
            )
            assert user[10:] == (
                None,
                None,
                True,
                True,
                100,
                True,
                600,
                True,
                list(persistence.KONSTANTIN_RELOCATION_CITIES),
                list(persistence.KONSTANTIN_RELOCATION_COUNTRIES),
                55,
            )
            user_columns = {
                row[0]
                for row in conn.execute(
                    """
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = current_schema()
                      AND table_name = 'users'
                    """
                )
            }
            assert {"preferred_regions", "excluded_regions"}.isdisjoint(user_columns)

            # Schema initialization can run repeatedly without creating a
            # second seed profile, changing job import rows, or overwriting
            # preferences that the user changed after the initial seed.
            conn.execute(
                """
                UPDATE users
                SET relocation_cities = ARRAY['Barcelona']::TEXT[],
                    relocation_countries = ARRAY['Spain']::TEXT[],
                    remote_allowed = FALSE,
                    updated_at = now()
                WHERE email = %s
                """,
                (persistence.KONSTANTIN_EMAIL,),
            )
            conn.execute(persistence.SCHEMA_SQL)
            assert conn.execute(
                "SELECT COUNT(*) FROM users WHERE email = %s",
                (persistence.KONSTANTIN_EMAIL,),
            ).fetchone()[0] == 1
            assert conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 2
            assert conn.execute(
                """
                SELECT relocation_cities, relocation_countries, remote_allowed
                FROM users
                WHERE email = %s
                """,
                (persistence.KONSTANTIN_EMAIL,),
            ).fetchone() == (["Barcelona"], ["Spain"], False)

            indexes = {
                row[0]
                for row in conn.execute(
                    """
                    SELECT indexname
                    FROM pg_indexes
                    WHERE schemaname = current_schema()
                      AND tablename = 'job_matches'
                    """
                )
            }
            assert {
                "job_matches_user_id_idx",
                "job_matches_job_id_idx",
                "job_matches_score_idx",
                "job_matches_match_status_idx",
                "job_matches_notified_at_idx",
            } <= indexes
            foreign_keys = {
                row[0]: row[1]
                for row in conn.execute(
                    """
                    SELECT conname, pg_get_constraintdef(oid)
                    FROM pg_constraint
                    WHERE conrelid = 'job_matches'::regclass
                      AND contype = 'f'
                    """
                )
            }
            assert "ON DELETE CASCADE" in foreign_keys[
                "job_matches_user_id_fkey"
            ]
            assert "ON DELETE CASCADE" in foreign_keys[
                "job_matches_job_id_fkey"
            ]

            constraints = {
                row[0]
                for row in conn.execute(
                    """
                    SELECT constraint_name
                    FROM information_schema.table_constraints
                    WHERE table_schema = current_schema()
                      AND constraint_type = 'UNIQUE'
                    """
                )
            }
            assert any(
                "job_boards_ats_slug" in name or name.endswith("_ats_slug_key")
                for name in constraints
            )
            assert any(
                "jobs_ats_external_id" in name or name.endswith("_ats_external_id_key")
                for name in constraints
            )
            assert "job_matches_user_job_key" in constraints

            user_id = conn.execute(
                "SELECT user_id FROM users WHERE email = %s",
                (persistence.KONSTANTIN_EMAIL,),
            ).fetchone()[0]
            job_id = conn.execute(
                "SELECT job_id FROM jobs WHERE external_id = 'job-1'"
            ).fetchone()[0]
            match_values = (
                user_id,
                job_id,
                88,
                "Strong role and industry fit.",
                "matching-model",
                "v1",
            )
            with conn.transaction():
                conn.execute(
                    """
                    INSERT INTO job_matches (
                        user_id, job_id, score, feedback,
                        model_name, model_version
                    ) VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    match_values,
                )
            default_match = conn.execute(
                """
                SELECT score, match_status, feedback, model_name, model_version,
                       notified_at
                FROM job_matches
                WHERE user_id = %s AND job_id = %s
                """,
                (user_id, job_id),
            ).fetchone()
            assert default_match == (
                88,
                "pending",
                "Strong role and industry fit.",
                "matching-model",
                "v1",
                None,
            )

            try:
                with conn.transaction():
                    conn.execute(
                        """
                        INSERT INTO job_matches (user_id, job_id)
                        VALUES (%s, %s)
                        """,
                        (user_id, job_id),
                    )
            except psycopg.errors.UniqueViolation:
                pass
            else:
                raise AssertionError("duplicate user/job match was accepted")

            with conn.transaction():
                with conn.cursor() as cur:
                    second_seen = datetime(2026, 8, 2, tzinfo=timezone.utc)
                    board_id_again = persistence._ensure_board(
                        cur, "ashby", "acme", second_seen
                    )
                    assert board_id_again == board_id
                    existing = persistence._count_existing(
                        cur, [_row("job-1"), _row("job-2")]
                    )
                    inserted, closed = persistence._upsert_board_jobs(
                        cur,
                        board_id,
                        "acme",
                        [
                            _row(
                                "job-1",
                                title="Backend Engineer II",
                                description=None,
                            )
                        ],
                        second_seen,
                    )
                    assert existing == 2
                    assert (inserted, closed) == (1, 1)

            counts = conn.execute(
                """
                SELECT
                    (SELECT COUNT(*) FROM companies),
                    (SELECT COUNT(*) FROM job_boards),
                    (SELECT COUNT(*) FROM jobs)
                """
            ).fetchone()
            assert counts == (1, 1, 2)
            updated = conn.execute(
                """
                SELECT title, description_text, first_seen, last_seen, closed_at
                FROM jobs
                WHERE ats = 'ashby' AND external_id = 'job-1'
                """
            ).fetchone()
            assert updated[0] == "Backend Engineer II"
            assert updated[1] == "Build reliable systems."
            assert updated[2] == first_seen
            assert updated[3] == datetime(2026, 8, 2, tzinfo=timezone.utc)
            assert updated[4] is None

            closed_job = conn.execute(
                "SELECT closed_at FROM jobs WHERE external_id = 'job-2'"
            ).fetchone()[0]
            assert closed_job == datetime(2026, 8, 2, tzinfo=timezone.utc)

            with conn.transaction():
                with conn.cursor() as cur:
                    reopened = _row(
                        "job-2",
                        title="Data Engineer",
                        description="Reopened role.",
                    )
                    inserted, closed = persistence._upsert_board_jobs(
                        cur,
                        board_id,
                        "acme",
                        [reopened, _row("job-1", description=None)],
                        datetime(2026, 8, 3, tzinfo=timezone.utc),
                    )
                    assert (inserted, closed) == (2, 0)
            reopened_state = conn.execute(
                "SELECT closed_at, description_text FROM jobs WHERE external_id = 'job-2'"
            ).fetchone()
            assert reopened_state == (None, "Reopened role.")

            # Both foreign keys cascade independently. Keep this after the
            # import lifecycle assertions because deleting a job intentionally
            # removes it from the subsequent upsert fixture.
            with conn.transaction():
                conn.execute("DELETE FROM users WHERE user_id = %s", (user_id,))
            assert conn.execute("SELECT COUNT(*) FROM job_matches").fetchone()[0] == 0
            conn.execute(persistence.SCHEMA_SQL)
            user_id = conn.execute(
                "SELECT user_id FROM users WHERE email = %s",
                (persistence.KONSTANTIN_EMAIL,),
            ).fetchone()[0]
            job_id = conn.execute(
                "SELECT job_id FROM jobs WHERE external_id = 'job-1'"
            ).fetchone()[0]
            with conn.transaction():
                conn.execute(
                    "INSERT INTO job_matches (user_id, job_id) VALUES (%s, %s)",
                    (user_id, job_id),
                )
            assert conn.execute("SELECT COUNT(*) FROM job_matches").fetchone()[0] == 1

            # A database that already has the original three tables receives
            # the new tables and seed without recreating or disturbing jobs.
            with conn.transaction():
                conn.execute("DROP TABLE job_matches, users CASCADE")
            conn.execute(persistence.SCHEMA_SQL)
            assert conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 2
            assert conn.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 1

            user_id = conn.execute(
                "SELECT user_id FROM users WHERE email = %s",
                (persistence.KONSTANTIN_EMAIL,),
            ).fetchone()[0]
            job_id = conn.execute(
                "SELECT job_id FROM jobs WHERE external_id = 'job-1'"
            ).fetchone()[0]
            with conn.transaction():
                conn.execute(
                    "INSERT INTO job_matches (user_id, job_id) VALUES (%s, %s)",
                    (user_id, job_id),
                )
                conn.execute("DELETE FROM jobs WHERE job_id = %s", (job_id,))
            assert conn.execute("SELECT COUNT(*) FROM job_matches").fetchone()[0] == 0


def test_matching_is_repeatable_and_applies_open_location_rules_without_score_filter():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            with conn.transaction():
                with conn.cursor() as cur:
                    board_id = persistence._ensure_board(
                        cur,
                        "ashby",
                        "matching-fixtures",
                        datetime(2026, 8, 10, tzinfo=timezone.utc),
                    )
                    rows = [
                        _row(
                            "match",
                            title="Program Manager",
                            description="Technology delivery",
                        )
                        | {
                            "address": {
                                "primary": {
                                    "postalAddress": {
                                        "addressCountry": "Portugal"
                                    }
                                }
                            }
                        },
                        _row(
                            "below-threshold",
                            title="Backend Engineer",
                            description="Build reliable systems.",
                        )
                        | {
                            "address": {
                                "primary": {
                                    "postalAddress": {
                                        "addressCountry": "Portugal"
                                    }
                                }
                            }
                        },
                        _row(
                            "excluded-region",
                            title="Program Manager",
                            description="Technology delivery",
                        )
                        | {"location_raw": "Remote - US-only"},
                        _row(
                            "closed",
                            title="Program Manager",
                            description="Technology delivery",
                        ),
                    ]
                    persistence._upsert_board_jobs(
                        cur,
                        board_id,
                        "matching-fixtures",
                        rows,
                        datetime(2026, 8, 10, tzinfo=timezone.utc),
                    )
                    cur.execute(
                        "UPDATE companies SET industry = 'Technology' "
                        "WHERE display_name = 'matching-fixtures'"
                    )
                    cur.execute(
                        "UPDATE jobs SET closed_at = %s "
                        "WHERE ats = 'ashby' AND external_id = 'closed'",
                        (datetime(2026, 8, 11, tzinfo=timezone.utc),),
                    )

            first = persistence.run_matching(
                conn,
                user_email=persistence.KONSTANTIN_EMAIL,
                now=datetime(2026, 8, 12, tzinfo=timezone.utc),
            )
            assert first == {
                "evaluated": 2,
                "matched": 2,
                "rejected": 0,
                "skipped": 1,
            }
            match = conn.execute(
                """
                SELECT match_id, score, match_status, model_name, model_version
                FROM job_matches jm
                JOIN users u ON u.user_id = jm.user_id
                JOIN jobs j ON j.job_id = jm.job_id
                WHERE u.email = %s AND j.external_id = 'match'
                """,
                (persistence.KONSTANTIN_EMAIL,),
            ).fetchone()
            assert match is not None
            assert match[1:] == (
                100,
                "matched",
                persistence.MATCH_MODEL_NAME,
                persistence.MATCH_MODEL_VERSION,
            )
            match_id = match[0]

            # A second run updates the same row rather than creating a duplicate.
            second = persistence.run_matching(
                conn,
                user_email=persistence.KONSTANTIN_EMAIL,
                now=datetime(2026, 8, 13, tzinfo=timezone.utc),
            )
            assert second == first
            assert conn.execute(
                """
                SELECT COUNT(*), MIN(match_id), MAX(match_id)
                FROM job_matches jm
                JOIN users u ON u.user_id = jm.user_id
                WHERE u.email = %s
                """,
                (persistence.KONSTANTIN_EMAIL,),
            ).fetchone() == (2, match_id, match_id + 1)

            # A lower-scoring role remains visible and its score/provenance are
            # updated on subsequent runs.
            conn.execute(
                """
                UPDATE jobs SET title = 'Backend Engineer'
                WHERE ats = 'ashby' AND external_id = 'match'
                """
            )
            persistence.run_matching(
                conn,
                user_email=persistence.KONSTANTIN_EMAIL,
                now=datetime(2026, 8, 14, tzinfo=timezone.utc),
            )
            assert conn.execute(
                """
                SELECT score, match_status, model_name, model_version
                FROM job_matches
                WHERE match_id = %s
                """,
                (match_id,),
            ).fetchone() == (
                60,
                "matched",
                persistence.MATCH_MODEL_NAME,
                persistence.MATCH_MODEL_VERSION,
            )


def test_matching_normalizes_accents_for_relocation_locations():
    user = {
        "target_roles": ["Program Manager"],
        "target_industries": ["Technology"],
        "base_city": "Estepona",
        "base_country": "Spain",
        "remote_allowed": True,
        "onsite_allowed": True,
        "hybrid_allowed": True,
        "willing_to_relocate": True,
        "relocation_cities": ["Madrid", "Málaga"],
        "relocation_countries": ["Spain", "Portugal"],
        "min_match_score": 75,
    }
    job = {
        "title": "Program Manager",
        "department": None,
        "team": None,
        "company": "Technology",
        "description_text": None,
        "location_raw": "Malaga, Spain",
        "is_remote": False,
        "workplace_type": "onsite",
        "industry": None,
        "category": None,
    }
    result = persistence.evaluate_job_match(user, job)
    assert result is not None
    assert result["qualifies"] is True
    assert result["score"] == 100
    assert persistence.evaluate_job_match(
        user,
        job | {"location_raw": "Berlin, Germany"},
    ) is None


def test_matching_normalizes_british_programme_spelling():
    assert persistence._text_similarity(
        "Program Manager",
        "Programme Manager",
    ) == 1.0


def test_bamboohr_matching_uses_title_only_but_keeps_location_hard_filter():
    user = {
        "target_roles": ["Project Manager", "Product Manager"],
        "target_industries": ["Fintech"],
        "base_city": "Estepona",
        "base_country": "Spain",
        "remote_allowed": True,
        "onsite_allowed": True,
        "hybrid_allowed": True,
        "willing_to_relocate": True,
        "relocation_cities": ["Madrid"],
        "relocation_countries": ["Spain"],
        "min_match_score": 75,
    }
    matching_job = {
        "ats": "bamboohr",
        "title": "Product Manager",
        "department": "Unrelated Department",
        "team": "Unrelated Team",
        "company": "Unrelated Company",
        "description_text": None,
        "location_raw": "Madrid, Spain",
        "is_remote": False,
        "workplace_type": "onsite",
        "industry": "Unrelated Industry",
        "category": "Unrelated Category",
    }
    result = persistence.evaluate_job_match(user, matching_job)
    assert result is not None
    assert result["role_match"] is True
    assert result["score_parts"] == {
        "role": 40,
        "industry": 25,
        "capabilities": 20,
        "seniority": 15,
    }
    assert result["score"] == 100

    remote_spain_job = matching_job | {
        "location_raw": "Remote - Spain",
        "is_remote": True,
        "workplace_type": "remote",
    }
    assert persistence.evaluate_job_match(user, remote_spain_job) is not None
    assert persistence.evaluate_job_match(
        user,
        remote_spain_job | {"location_raw": "Remote - US"},
    ) is None

    # A title mismatch is not rescued by department or description text.
    nonmatching_job = matching_job | {
        "title": "Accountant",
        "department": "Product Management",
        "description_text": "Product Manager role in fintech.",
    }
    nonmatching_result = persistence.evaluate_job_match(user, nonmatching_job)
    assert nonmatching_result is not None
    assert nonmatching_result["role_match"] is False
    assert nonmatching_result["score_parts"]["role"] == 0

    # Title-only scoring must not weaken the existing location hard filter.
    assert persistence.evaluate_job_match(
        user,
        matching_job | {"location_raw": "Berlin, Germany"},
    ) is None


def test_remote_location_evidence_is_user_specific_and_conservative():
    europe_user = {
        "base_city": "Estepona",
        "base_country": "Spain",
        "remote_allowed": True,
        "onsite_allowed": True,
        "hybrid_allowed": True,
        "willing_to_relocate": True,
        "relocation_countries": ["Portugal"],
    }
    remote_job = {
        "location_raw": "Remote",
        "is_remote": True,
        "workplace_type": "remote",
        "address": None,
        "description_text": None,
    }

    # A generic remote role is not safe for a configured European user.
    assert persistence._location_matches(remote_job, europe_user) is False

    # Structured provider evidence makes a European remote role eligible.
    assert persistence._location_matches(
        remote_job
        | {
            "address": {
                "primary": {
                    "postalAddress": {"addressCountry": "Portugal"}
                }
            }
        },
        europe_user,
    ) is True

    # Any eligible secondary location is sufficient when the provider lists
    # multiple hiring locations.
    assert persistence._location_matches(
        remote_job
        | {
            "address": {
                "primary": {
                    "postalAddress": {"addressCountry": "United States"}
                },
                "secondaryLocations": [
                    {
                        "location": "Spain",
                        "address": {
                            "postalAddress": {"addressCountry": "Spain"}
                        },
                    }
                ],
            }
        },
        europe_user,
    ) is True

    # The same unknown remote role is useful for a user explicitly targeting
    # the United States, even though the posting carries no country evidence.
    us_user = europe_user | {
        "base_city": None,
        "base_country": "United States",
        "relocation_countries": [],
    }
    assert persistence._location_matches(remote_job, us_user) is True
    assert persistence._location_matches(
        remote_job
        | {
            "address": {
                "primary": {
                    "postalAddress": {"addressCountry": "Portugal"}
                }
            }
        },
        us_user,
    ) is False

    # Description evidence is used when Greenhouse content is available.
    assert persistence._location_matches(
        remote_job
        | {
            "description_text": (
                "This role is remote, but applicants must be located in "
                "the United States."
            )
        },
        europe_user,
    ) is False


def test_recommendation_role_key_collapses_location_variants():
    portugal_variant = {
        "company": "EverAI",
        "title": "Senior Affiliate Manager (Full Remote - Portugal)",
    }
    spain_variant = {
        "company": "EverAI",
        "title": "Senior Affiliate Manager (Full Remote - Spain)",
    }
    assert persistence._recommendation_role_key(portugal_variant) == (
        persistence._recommendation_role_key(spain_variant)
    )
    assert persistence._recommendation_role_key(
        {"company": "Bjakcareer", "title": "Product Lead - AI Stockbroking App"}
    ) == persistence._recommendation_role_key(
        {"company": "Bjakcareer", "title": "Product Lead - AI Stockbroking"}
    )


def _recommendation_fixture(conn, jobs):
    """Create one profiled user, active board, and deterministic matches."""
    fixture_time = datetime.now(timezone.utc) - timedelta(days=5)
    with conn.transaction():
        with conn.cursor() as cur:
            board_id = persistence._ensure_board(
                cur, "ashby", "recommendation-fixtures",
                fixture_time,
            )
            rows = [
                _row(
                    external_id,
                    title=title,
                    published_at=fixture_time,
                )
                for external_id, title, company, score in jobs
            ]
            # The fixture helper's company is intentionally replaced after
            # import so role/company diversity is exercised independently.
            persistence._upsert_board_jobs(
                cur, board_id, "fixture-company", rows,
                fixture_time,
            )
            user_id = cur.execute(
                "SELECT user_id FROM users WHERE email = %s",
                (persistence.KONSTANTIN_EMAIL,),
            ).fetchone()[0]
            cur.execute(
                """UPDATE users SET profile_json=%s::jsonb, profile_source_hash='fixture-profile',
                   min_match_score=0 WHERE user_id=%s""",
                (json.dumps({"professional_summary": "test"}), user_id),
            )
            for external_id, title, company, score in jobs:
                cur.execute(
                    """UPDATE jobs SET company=%s WHERE external_id=%s""",
                    (company, external_id),
                )
                job_id = cur.execute(
                    "SELECT job_id FROM jobs WHERE external_id=%s",
                    (external_id,),
                ).fetchone()[0]
                cur.execute(
                    """INSERT INTO job_matches
                       (user_id,job_id,score,match_status,model_name,model_version)
                       VALUES (%s,%s,%s,'matched','fixture','fixture')""",
                    (user_id, job_id, score),
                )
    return user_id


def _fake_review(job, score=80):
    return {
        "job_id": job["job_id"], "fit_score": score,
        "recommendation": "strong_match", "strengths": ["evidence"],
        "concerns": [], "rationale": "fixture", "rank": 1,
    }


def test_recommendations_never_send_below_effective_floor_and_keep_match():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            user_id = _recommendation_fixture(
                conn, [("low", "Low Role", "LowCo", 74), ("high", "High Role", "HighCo", 90)]
            )
            batch_ids = []
            final_ids = []

            def batch(profile, payloads):
                batch_ids.extend(p["job_id"] for p in payloads)
                return [_fake_review(p) for p in payloads]

            def final(profile, payloads):
                final_ids.extend(p["job_id"] for p in payloads)
                return [_fake_review(p, 80) for p in payloads]

            with patch.object(persistence, "_review_batch_with_split", batch), patch.object(
                persistence.gemini_service, "compare_job_shortlist", final
            ):
                persistence.run_recommendations(
                    conn, user_id=user_id, gemini_review_floor=75,
                    max_gemini_candidates=20, force=True,
                )
            low_id = conn.execute(
                "SELECT job_id FROM jobs WHERE external_id='low'"
            ).fetchone()[0]
            assert low_id not in batch_ids and low_id not in final_ids
            assert conn.execute(
                "SELECT score,match_status FROM job_matches WHERE user_id=%s AND job_id=%s",
                (user_id, low_id),
            ).fetchone() == (74, "matched")


def test_recommendations_cap_and_diversify_gemini_batch():
    jobs = [
        (f"job-{i}", f"Role {i}", "SameCo" if i < 3 else f"Co{i}", 90 - i)
        for i in range(5)
    ]
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            user_id = _recommendation_fixture(conn, jobs)
            seen = []

            def batch(profile, payloads):
                seen.extend(payloads)
                return [_fake_review(p) for p in payloads]

            with patch.object(persistence, "_review_batch_with_split", batch), patch.object(
                persistence.gemini_service, "compare_job_shortlist",
                lambda profile, payloads: [_fake_review(p, 80) for p in payloads],
            ):
                persistence.run_recommendations(
                    conn, user_id=user_id, gemini_review_floor=70,
                    max_gemini_candidates=3, force=True,
                )
            assert len(seen) <= 3
            assert len({p["company"] for p in seen}) >= 2
            assert len({p["title"] for p in seen}) == len(seen)


def test_weak_final_review_is_evidence_but_not_pinned():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            user_id = _recommendation_fixture(
                conn, [("weak", "Weak Role", "WeakCo", 90), ("good", "Good Role", "GoodCo", 89)]
            )

            def batch(profile, payloads):
                return [_fake_review(p, 80) for p in payloads]

            def final(profile, payloads):
                first = _fake_review(payloads[0], 40)
                first["rank"] = 2
                second = _fake_review(payloads[1], 85)
                second["rank"] = 1
                return [first, second]

            with patch.object(persistence, "_review_batch_with_split", batch), patch.object(
                persistence.gemini_service, "compare_job_shortlist", final
            ):
                result = persistence.run_recommendations(
                    conn, user_id=user_id, pinned_final_floor=70,
                    top_n=2, shortlist_size=2, force=True,
                )
            rows = conn.execute(
                """SELECT j.external_id,r.final_fit_score,r.recommendation_run_id,r.final_rank
                   FROM job_profile_reviews r JOIN jobs j USING(job_id)
                   WHERE r.user_id=%s ORDER BY j.external_id""",
                (user_id,),
            ).fetchall()
            assert rows[0][0] == "good" and rows[0][1] == 85 and rows[0][2] == result["run_id"] and rows[0][3] == 1
            assert rows[1][0] == "weak" and rows[1][1] == 40
            assert rows[1][2:] == (None, None)
            assert conn.execute(
                """SELECT count(*) FROM job_profile_reviews
                   WHERE user_id=%s AND recommendation_run_id=%s""",
                (user_id, result["run_id"]),
            ).fetchone()[0] == 1
            item_rows = conn.execute(
                """
                SELECT j.external_id, i.final_fit_score, i.is_recommended
                FROM profile_recommendation_items AS i
                JOIN jobs AS j USING (job_id)
                WHERE i.run_id=%s
                ORDER BY j.external_id
                """,
                (result["run_id"],),
            ).fetchall()
            assert item_rows == [("good", 85, True), ("weak", 40, False)]


def test_empty_recommendation_run_clears_stale_pins_and_is_cached():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            user_id = _recommendation_fixture(
                conn, [("only", "Only Role", "OnlyCo", 90)]
            )
            with patch.object(
                persistence, "_review_batch_with_split",
                lambda profile, payloads: [_fake_review(p) for p in payloads],
            ), patch.object(
                persistence.gemini_service, "compare_job_shortlist",
                lambda profile, payloads: [_fake_review(p) for p in payloads],
            ):
                first = persistence.run_recommendations(
                    conn, user_id=user_id, top_n=1, shortlist_size=1, force=True
                )
            conn.execute("DELETE FROM job_matches WHERE user_id=%s", (user_id,))
            with patch.object(
                persistence.gemini_service, "review_job_batch",
                side_effect=AssertionError("Gemini must not run for empty set"),
            ), patch.object(
                persistence.gemini_service, "compare_job_shortlist",
                side_effect=AssertionError("Gemini must not run for empty set"),
            ):
                empty = persistence.run_recommendations(
                    conn, user_id=user_id, top_n=1, shortlist_size=1
                )
            assert empty["run_id"] != first["run_id"]
            assert empty["candidates"] == empty["recommendations"] == 0
            assert conn.execute(
                "SELECT count(*) FROM job_profile_reviews WHERE user_id=%s AND recommendation_run_id IS NOT NULL",
                (user_id,),
            ).fetchone()[0] == 0
            cached = persistence.run_recommendations(
                conn, user_id=user_id, top_n=1, shortlist_size=1
            )
            assert cached["run_id"] == empty["run_id"]


def test_recommendation_history_preserves_each_run_and_30_day_window():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            user_id = _recommendation_fixture(
                conn,
                [
                    ("recent", "Recent Role", "RecentCo", 90),
                    ("old", "Old Role", "OldCo", 90),
                ],
            )
            run_now = datetime.now(timezone.utc)
            conn.execute(
                "UPDATE jobs SET published_at=%s WHERE external_id='old'",
                (run_now - timedelta(days=31),),
            )

            def batch(profile, payloads):
                return [_fake_review(payload, 80) for payload in payloads]

            def final(profile, payloads):
                return [_fake_review(payload, 85) for payload in payloads]

            with patch.object(
                persistence, "_review_batch_with_split", batch
            ), patch.object(
                persistence.gemini_service, "compare_job_shortlist", final
            ):
                first = persistence.run_recommendations(
                    conn,
                    user_id=user_id,
                    now=run_now,
                    force=True,
                    top_n=1,
                    shortlist_size=1,
                )
                second = persistence.run_recommendations(
                    conn,
                    user_id=user_id,
                    now=run_now + timedelta(days=1),
                    force=True,
                    top_n=1,
                    shortlist_size=1,
                )

            assert first["run_id"] != second["run_id"]
            assert conn.execute(
                """
                SELECT count(*)
                FROM profile_recommendation_items
                WHERE user_id=%s
                """,
                (user_id,),
            ).fetchone()[0] == 2
            history = conn.execute(
                """
                SELECT r.run_id, j.external_id, i.is_recommended,
                       r.window_start, r.window_end
                FROM profile_recommendation_items AS i
                JOIN profile_recommendation_runs AS r ON r.run_id = i.run_id
                JOIN jobs AS j ON j.job_id = i.job_id
                WHERE i.user_id=%s
                ORDER BY r.run_id
                """,
                (user_id,),
            ).fetchall()
            assert [row[1] for row in history] == ["recent", "recent"]
            assert all(row[2] is True for row in history)
            assert history[0][3] == run_now - timedelta(days=30)
            assert history[0][4] == run_now
            assert history[1][3] == run_now + timedelta(days=1) - timedelta(days=30)
            assert history[1][4] == run_now + timedelta(days=1)


def test_daily_recommendation_run_is_idempotent_on_resume():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            user_id = _recommendation_fixture(
                conn, [("daily", "Daily Role", "DailyCo", 90)]
            )
            daily_run_id = conn.execute(
                """
                INSERT INTO daily_import_runs (
                    ats_scope, published_after, board_count
                ) VALUES (%s, %s, 0)
                RETURNING import_run_id
                """,
                (["ashby"], datetime.now(timezone.utc) - timedelta(days=2)),
            ).fetchone()[0]

            with patch.object(
                persistence,
                "_review_batch_with_split",
                lambda profile, payloads: [_fake_review(p) for p in payloads],
            ), patch.object(
                persistence.gemini_service,
                "compare_job_shortlist",
                lambda profile, payloads: [_fake_review(p, 85) for p in payloads],
            ):
                first = persistence.run_recommendations(
                    conn,
                    user_id=user_id,
                    daily_import_run_id=daily_run_id,
                    top_n=1,
                    shortlist_size=1,
                )
                resumed = persistence.run_recommendations(
                    conn,
                    user_id=user_id,
                    daily_import_run_id=daily_run_id,
                    top_n=1,
                    shortlist_size=1,
                )

            assert resumed["run_id"] == first["run_id"]
            assert conn.execute(
                """
                SELECT count(*)
                FROM profile_recommendation_runs
                WHERE daily_import_run_id=%s
                """,
                (daily_run_id,),
            ).fetchone()[0] == 1
            assert conn.execute(
                """
                SELECT count(*)
                FROM profile_recommendation_items
                WHERE run_id=%s
                """,
                (first["run_id"],),
            ).fetchone()[0] == 1


def test_global_shortlist_merges_only_completed_scope_runs_and_preserves_sources():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            user_id = _recommendation_fixture(
                conn,
                [
                    ("scope-a", "Program Manager", "AlphaCo", 92),
                    ("scope-b", "Product Manager", "BetaCo", 88),
                ],
            )

            def make_source_run(scope, status="completed"):
                daily_run_id = conn.execute(
                    """INSERT INTO daily_import_runs
                       (ats_scope,published_after,board_count,status,completed_at)
                       VALUES (%s,%s,0,%s,CASE WHEN %s='running' THEN NULL ELSE now() END)
                       RETURNING import_run_id""",
                    (scope, datetime.now(timezone.utc) - timedelta(days=2), status, status),
                ).fetchone()[0]
                return daily_run_id

            with patch.object(
                persistence,
                "_review_batch_with_split",
                lambda profile, payloads: [_fake_review(payload, 82) for payload in payloads],
            ), patch.object(
                persistence.gemini_service,
                "compare_job_shortlist",
                lambda profile, payloads: [
                    _fake_review(payload, 90 if payload["title"] == "Program Manager" else 80)
                    for payload in payloads
                ],
            ):
                non_workday_run = make_source_run(["ashby"])
                non_workday = persistence.run_recommendations(
                    conn,
                    user_id=user_id,
                    daily_import_run_id=non_workday_run,
                    top_n=2,
                    shortlist_size=2,
                )
                conn.execute(
                    """UPDATE daily_import_runs SET status='completed',
                       completed_at=now() WHERE import_run_id=%s""",
                    (non_workday_run,),
                )
                workday_run = make_source_run(["workday"], status="running")
                workday = persistence.run_recommendations(
                    conn,
                    user_id=user_id,
                    daily_import_run_id=workday_run,
                    top_n=2,
                    shortlist_size=2,
                )
                partial = persistence.combine_latest_scope_recommendations(
                    conn, user_id=user_id, top_n=2
                )
                assert partial["shortlists"][0]["missing_sources"] == ["Workday"]
                conn.execute(
                    """UPDATE daily_import_runs SET status='completed_with_errors',
                       completed_at=now() WHERE import_run_id=%s""",
                    (workday_run,),
                )
                merged = persistence.combine_latest_scope_recommendations(
                    conn, user_id=user_id, top_n=2
                )
                repeated = persistence.combine_latest_scope_recommendations(
                    conn, user_id=user_id, top_n=2
                )

            global_result = merged["shortlists"][0]
            assert global_result["missing_sources"] == []
            assert global_result["source_run_ids"] == sorted(
                [non_workday["run_id"], workday["run_id"]]
            )
            assert global_result["recommendations"] == 2
            assert repeated["shortlists"][0]["run_id"] == global_result["run_id"]
            assert repeated["shortlists"][0]["created"] is False
            assert conn.execute(
                """SELECT run_kind, count(*) FROM profile_recommendation_runs
                   WHERE user_id=%s GROUP BY run_kind ORDER BY run_kind""",
                (user_id,),
            ).fetchall() == [("global", 2), ("source", 2)]
            assert conn.execute(
                """SELECT j.external_id, i.final_rank
                   FROM profile_recommendation_items i JOIN jobs j USING(job_id)
                   WHERE i.run_id=%s ORDER BY i.final_rank""",
                (global_result["run_id"],),
            ).fetchall() == [("scope-a", 1), ("scope-b", 2)]
            assert conn.execute(
                """SELECT count(*) FROM profile_recommendation_items
                   WHERE run_id IN (%s,%s) AND is_recommended IS TRUE""",
                (non_workday["run_id"], workday["run_id"]),
            ).fetchone()[0] == 4


def test_recommendation_exports_keep_global_and_source_runs_separate():
    tmp_path = Path(tempfile.mkdtemp(prefix="recommendation-export-test-"))
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            user_id = _recommendation_fixture(
                conn,
                [
                    ("old-source", "Older Source Role", "OldCo", 80),
                    ("source-first", "Latest Source First", "FirstCo", 95),
                    ("source-second", "Latest Source Second", "SecondCo", 90),
                    ("incomplete-source", "Incomplete Source Role", "PartialCo", 99),
                    ("global-first", "Global First", "GlobalOne", 96),
                    ("global-second", "Global Second", "GlobalTwo", 91),
                    ("stale-global", "Stale Profile Role", "StaleCo", 100),
                ],
            )
            current_profile_hash = conn.execute(
                "SELECT profile_source_hash FROM users WHERE user_id=%s",
                (user_id,),
            ).fetchone()[0]
            now = datetime.now(timezone.utc)

            def add_daily_run(status, days_ago):
                return conn.execute(
                    """INSERT INTO daily_import_runs
                       (ats_scope,published_after,status,completed_at,board_count)
                       VALUES (ARRAY['ashby'],%s,%s,
                               CASE WHEN %s='running' THEN NULL ELSE now() END,1)
                       RETURNING import_run_id""",
                    (
                        now - timedelta(days=days_ago),
                        status,
                        status,
                    ),
                ).fetchone()[0]

            def add_recommendation_run(
                *,
                run_kind,
                run_hash,
                created_at,
                external_ids,
                daily_run_id=None,
                profile_hash=None,
            ):
                run_id = conn.execute(
                    """INSERT INTO profile_recommendation_runs (
                           user_id,run_kind,daily_import_run_id,profile_source_hash,
                           candidate_floor,top_n,candidate_count,shortlist_hash,
                           model_name,model_version,created_at
                       ) VALUES (%s,%s,%s,%s,70,10,%s,%s,'fixture','v1',%s)
                       RETURNING run_id""",
                    (
                        user_id,
                        run_kind,
                        daily_run_id,
                        profile_hash or current_profile_hash,
                        len(external_ids),
                        run_hash,
                        created_at,
                    ),
                ).fetchone()[0]
                for rank, external_id in enumerate(external_ids, start=1):
                    job_id = conn.execute(
                        "SELECT job_id FROM jobs WHERE external_id=%s",
                        (external_id,),
                    ).fetchone()[0]
                    conn.execute(
                        """INSERT INTO profile_recommendation_items (
                               run_id,user_id,job_id,job_source_hash,prompt_version,
                               gemini_model,final_fit_score,final_rank,
                               final_recommendation,is_recommended,reviewed_at
                           ) VALUES (%s,%s,%s,'fixture-job','v1','fixture',
                                     %s,%s,'strong_match',TRUE,%s)""",
                        (run_id, user_id, job_id, 100 - rank, rank, now),
                    )
                return run_id

            completed_old = add_daily_run("completed", 4)
            completed_latest = add_daily_run("completed_with_errors", 2)
            still_running = add_daily_run("running", 1)
            add_recommendation_run(
                run_kind="source",
                run_hash="source-old",
                created_at=now - timedelta(days=4),
                daily_run_id=completed_old,
                external_ids=["old-source"],
            )
            latest_source_id = add_recommendation_run(
                run_kind="source",
                run_hash="source-latest",
                created_at=now - timedelta(days=2),
                daily_run_id=completed_latest,
                external_ids=["source-first", "source-second"],
            )
            add_recommendation_run(
                run_kind="source",
                run_hash="source-incomplete",
                created_at=now - timedelta(days=1),
                daily_run_id=still_running,
                external_ids=["incomplete-source"],
            )
            add_recommendation_run(
                run_kind="global",
                run_hash="global-old-current-profile",
                created_at=now - timedelta(days=2),
                external_ids=["global-second"],
            )
            latest_global_id = add_recommendation_run(
                run_kind="global",
                run_hash="global-latest-current-profile",
                created_at=now - timedelta(days=1),
                external_ids=["global-first", "global-second"],
            )
            add_recommendation_run(
                run_kind="global",
                run_hash="global-newer-stale-profile",
                created_at=now,
                external_ids=["stale-global"],
                profile_hash="stale-profile",
            )

        with patch.dict(match_reports.os.environ, {"DATABASE_URL": dsn}), patch.object(
            match_reports, "ROOT", tmp_path
        ), patch.object(match_reports, "REPORTS_DIR", tmp_path):
            assert match_reports._export_recommendations(ats="ashby") == 2
            source_csv_path, source_json_path = match_reports._recommendation_report_paths(
                "ashby"
            )
            source_csv_before = source_csv_path.read_bytes()
            source_json_before = source_json_path.read_bytes()

            assert match_reports._export_recommendations() == 2
            all_source_csv_path, all_source_json_path = (
                match_reports._recommendation_report_paths()
            )
            all_source_csv_before = all_source_csv_path.read_bytes()
            all_source_json_before = all_source_json_path.read_bytes()

            assert match_reports._export_recommendations(global_shortlist=True) == 2
            global_csv_path, global_json_path = match_reports._recommendation_report_paths(
                global_shortlist=True
            )

        source_json = json.loads(source_json_path.read_text(encoding="utf-8"))
        all_source_json = json.loads(
            all_source_json_path.read_text(encoding="utf-8")
        )
        global_json = json.loads(global_json_path.read_text(encoding="utf-8"))
        assert [row["title"] for row in source_json] == [
            "Latest Source First",
            "Latest Source Second",
        ]
        assert {row["run_id"] for row in source_json} == {latest_source_id}
        assert [row["title"] for row in all_source_json] == [
            "Latest Source First",
            "Latest Source Second",
        ]
        assert {row["run_id"] for row in all_source_json} == {latest_source_id}
        assert [row["title"] for row in global_json] == [
            "Global First",
            "Global Second",
        ]
        assert {row["run_id"] for row in global_json} == {latest_global_id}

        def csv_roles(path):
            with path.open(encoding="utf-8-sig", newline="") as handle:
                return [
                    (row["rank"], row["run_id"], row["title"])
                    for row in csv.DictReader(handle)
                ]

        assert csv_roles(source_csv_path) == [
            ("1", str(latest_source_id), "Latest Source First"),
            ("2", str(latest_source_id), "Latest Source Second"),
        ]
        assert csv_roles(all_source_csv_path) == [
            ("1", str(latest_source_id), "Latest Source First"),
            ("2", str(latest_source_id), "Latest Source Second"),
        ]
        assert csv_roles(global_csv_path) == [
            ("1", str(latest_global_id), "Global First"),
            ("2", str(latest_global_id), "Global Second"),
        ]
        assert source_csv_path.read_bytes() == source_csv_before
        assert source_json_path.read_bytes() == source_json_before
        assert all_source_csv_path.read_bytes() == all_source_csv_before
        assert all_source_json_path.read_bytes() == all_source_json_before
        shutil.rmtree(tmp_path)


def test_workplace_change_rejects_existing_match():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            with conn.transaction():
                with conn.cursor() as cur:
                    board_id = persistence._ensure_board(
                        cur, "ashby", "workplace-fixture",
                        datetime(2026, 8, 10, tzinfo=timezone.utc),
                    )
                    persistence._upsert_board_jobs(
                        cur, board_id, "workplace-co",
                        [_row("office", published_at=datetime(2026, 8, 10, tzinfo=timezone.utc))],
                        datetime(2026, 8, 10, tzinfo=timezone.utc),
                    )
                    user_id = cur.execute(
                        "SELECT user_id FROM users WHERE email=%s",
                        (persistence.KONSTANTIN_EMAIL,),
                    ).fetchone()[0]
                    job_id = cur.execute(
                        "SELECT job_id FROM jobs WHERE external_id='office'"
                    ).fetchone()[0]
                    cur.execute(
                        """UPDATE users SET remote_allowed=FALSE, onsite_allowed=TRUE,
                           hybrid_allowed=FALSE, profile_json=%s::jsonb
                           WHERE user_id=%s""",
                        (json.dumps({"professional_summary": "test"}), user_id),
                    )
                    cur.execute(
                        """INSERT INTO job_matches(user_id,job_id,score,match_status)
                           VALUES(%s,%s,80,'matched')""",
                        (user_id, job_id),
                    )
                    cur.execute(
                        "UPDATE jobs SET workplace_type='onsite',is_remote=FALSE WHERE job_id=%s",
                        (job_id,),
                    )
            # Make the same role ineligible after the existing match exists.
            conn.execute("UPDATE users SET onsite_allowed=FALSE WHERE user_id=%s", (user_id,))
            persistence.run_matching(conn, user_id=user_id)
            assert conn.execute(
                "SELECT score,match_status FROM job_matches WHERE user_id=%s AND job_id=%s",
                (user_id, job_id),
            ).fetchone() == (None, "rejected")


def test_concrete_location_scope_rejects_other_european_countries():
    user = {
        "base_city": "Estepona",
        "base_country": "Spain",
        "remote_allowed": True,
        "onsite_allowed": True,
        "hybrid_allowed": True,
        "willing_to_relocate": True,
        "relocation_cities": ["Madrid", "Málaga"],
        "relocation_countries": ["Spain", "Portugal"],
    }

    def job(location, workplace_type="remote", is_remote=True):
        return {
            "location_raw": location,
            "is_remote": is_remote,
            "workplace_type": workplace_type,
            "address": None,
            "description_text": None,
        }

    assert persistence._location_matches(job("Spain"), user) is True
    assert persistence._location_matches(job("Portugal"), user) is True
    assert persistence._location_matches(
        job("Madrid", workplace_type="hybrid", is_remote=False),
        user,
    ) is True
    assert persistence._location_matches(job("Remote Europe"), user) is True
    assert persistence._location_matches(job("Germany"), user) is False
    assert persistence._location_matches(job("Hungary"), user) is False
    assert persistence._location_matches(
        job("İstanbul Office", workplace_type="hybrid", is_remote=True),
        user,
    ) is False
    paris_hybrid = job("Paris", workplace_type="hybrid", is_remote=True) | {
        "address": {
            "secondaryLocations": [
                {"location": "Madrid", "address": {"country": "Spain"}}
            ]
        }
    }
    assert persistence._workplace_kind(paris_hybrid) == "hybrid"
    assert persistence._location_matches(paris_hybrid, user) is False
    assert persistence._location_matches(job("Remote, US"), user) is False
    assert persistence._location_matches(job("Remote"), user) is False

    # A broad preference must not override an explicit US restriction in the
    # job's primary location.
    assert persistence._location_matches(
        job("United States") | {
            "description_text": "This role can be performed remotely in Europe."
        },
        user,
    ) is False


def test_country_preference_allows_remote_spain_but_not_other_office_cities():
    user = {
        "base_city": "Estepona",
        "base_country": "Spain",
        "remote_allowed": True,
        "onsite_allowed": True,
        "hybrid_allowed": True,
        "willing_to_relocate": True,
        "relocation_cities": ["Marbella", "Málaga", "Gibraltar"],
        "relocation_countries": ["Gibraltar"],
    }

    def job(location, workplace_type, is_remote=False, address=None):
        return {
            "location_raw": location,
            "is_remote": is_remote,
            "workplace_type": workplace_type,
            "address": address,
            "description_text": None,
        }

    # Spain is a country-level preference for remote work.
    assert persistence._location_matches(
        job("Remote - Spain", "remote", is_remote=True), user
    ) is True
    assert persistence._location_matches(
        job("Madrid, Spain", "remote", is_remote=True), user
    ) is True

    # Office-based work requires the explicitly allowed city, not merely Spain.
    assert persistence._location_matches(
        job("Estepona, Spain", "onsite"), user
    ) is True
    assert persistence._location_matches(
        job("Marbella, Spain", "hybrid"), user
    ) is True
    assert persistence._location_matches(
        job("Málaga, Spain", "onsite"), user
    ) is True
    assert persistence._location_matches(
        job("Madrid, Spain", "onsite"), user
    ) is False
    assert persistence._location_matches(
        job("Barcelona, Spain", "hybrid"), user
    ) is False
    assert persistence._location_matches(
        job("Sevilla, Spain", "onsite"), user
    ) is False

    # Explicit Portugal is not permitted by this user's current preferences.
    assert persistence._location_matches(
        job("Lisbon, Portugal", "hybrid"), user
    ) is False
    assert persistence._location_matches(
        job("Remote - Portugal", "remote", is_remote=True), user
    ) is False

    # A secondary allowed office must not override an ineligible primary city.
    assert persistence._location_matches(
        job(
            "Barcelona, Spain",
            "hybrid",
            address={
                "primary": {"city": "Barcelona", "country": "Spain"},
                "secondaryLocations": [{"location": "Marbella, Spain"}],
            },
        ),
        user,
    ) is False


def test_location_filter_rejects_stale_match_rows():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            with conn.transaction():
                with conn.cursor() as cur:
                    board_id = persistence._ensure_board(
                        cur,
                        "ashby",
                        "stale-location-fixtures",
                        datetime(2026, 8, 10, tzinfo=timezone.utc),
                    )
                    row = _row(
                        "stale-location",
                        title="Program Manager",
                        description="Technology delivery",
                    ) | {
                        "location_raw": "Berlin, Germany",
                        "is_remote": False,
                        "workplace_type": "onsite",
                    }
                    persistence._upsert_board_jobs(
                        cur,
                        board_id,
                        "stale-location-fixtures",
                        [row],
                        datetime(2026, 8, 10, tzinfo=timezone.utc),
                    )
                    cur.execute(
                        "UPDATE companies SET industry = 'Technology' "
                        "WHERE display_name = 'stale-location-fixtures'"
                    )
                    user_id = cur.execute(
                        "SELECT user_id FROM users WHERE email = %s",
                        (persistence.KONSTANTIN_EMAIL,),
                    ).fetchone()[0]
                    job_id = cur.execute(
                        "SELECT job_id FROM jobs WHERE external_id = %s",
                        ("stale-location",),
                    ).fetchone()[0]
                    cur.execute(
                        """
                        INSERT INTO job_matches (
                            user_id, job_id, score, match_status,
                            model_name, model_version
                        ) VALUES (%s, %s, 85, 'matched', 'old-model', 'v1')
                        """,
                        (user_id, job_id),
                    )

            stats = persistence.run_matching(
                conn,
                user_email=persistence.KONSTANTIN_EMAIL,
                now=datetime(2026, 8, 12, tzinfo=timezone.utc),
            )
            assert stats["evaluated"] == 0
            assert stats["skipped"] == 1
            assert conn.execute(
                """
                SELECT score, match_status, model_name, model_version
                FROM job_matches
                WHERE user_id = %s AND job_id = %s
                """,
                (user_id, job_id),
            ).fetchone() == (
                None,
                "rejected",
                persistence.MATCH_MODEL_NAME,
                persistence.MATCH_MODEL_VERSION,
            )


def test_profile_json_produces_granular_score_components():
    user = {
        "target_roles": [],
        "target_industries": [],
        "base_city": "Estepona",
        "base_country": "Spain",
        "remote_allowed": True,
        "onsite_allowed": True,
        "hybrid_allowed": True,
        "willing_to_relocate": True,
        "relocation_cities": ["Madrid"],
        "relocation_countries": ["Spain"],
        "min_match_score": 75,
        "profile_json": {
            "schema_version": "v1",
            "professional_summary": "Senior data professional.",
            "seniority": {"level": "senior", "evidence": "Led analytics work."},
            "experience_areas": [
                {
                    "area": "Data Engineering",
                    "strength": "strong",
                    "years": 6,
                    "recency": "current",
                    "seniority": "senior",
                    "evidence": "Built data systems.",
                }
            ],
            "industries": [
                {
                    "industry": "Healthcare",
                    "strength": "strong",
                    "years": 6,
                    "recency": "current",
                    "depth": "deep",
                    "evidence": "Worked in healthcare analytics.",
                }
            ],
            "skills": [
                {
                    "skill": "SQL",
                    "category": "technical",
                    "strength": "strong",
                    "evidence": "Used SQL daily.",
                }
            ],
            "technologies_tools_methodologies": [],
            "leadership_and_responsibility": [],
            "strengths": [],
            "gaps_or_limited_evidence": [],
            "transferable_capabilities": [],
        },
    }
    job = {
        "title": "Data Analyst",
        "department": None,
        "team": None,
        "company": "healthcare-co",
        "description_text": "Healthcare reporting and SQL analysis.",
        "location_raw": "Madrid, Spain",
        "is_remote": False,
        "workplace_type": "onsite",
        "industry": "Healthcare",
        "category": None,
    }
    result = persistence.evaluate_job_match(user, job)
    assert result is not None
    assert result["score"] == 71
    assert result["score_parts"] == {
        "role": 15,
        "industry": 25,
        "capabilities": 20,
        "seniority": 11,
    }
    assert result["qualifies"] is True


def test_profile_generation_failure_preserves_existing_profile():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            original = conn.execute(
                """
                SELECT profile_text, cv_text, profile_json,
                       profile_generated_at, profile_model,
                       profile_version, profile_source_hash
                FROM users
                WHERE email = %s
                """,
                (persistence.KONSTANTIN_EMAIL,),
            ).fetchone()

            original_generator = persistence.gemini_service.generate_user_profile

            def fail_generation(*args, **kwargs):
                raise persistence.gemini_service.GeminiAPIError("test failure")

            persistence.gemini_service.generate_user_profile = fail_generation
            try:
                try:
                    persistence.generate_profile_for_user(
                        conn,
                        user_email=persistence.KONSTANTIN_EMAIL,
                    )
                except persistence.gemini_service.GeminiAPIError:
                    pass
                else:
                    raise AssertionError("profile generation should have failed")
            finally:
                persistence.gemini_service.generate_user_profile = original_generator

            current = conn.execute(
                """
                SELECT profile_text, cv_text, profile_json,
                       profile_generated_at, profile_model,
                       profile_version, profile_source_hash
                FROM users
                WHERE email = %s
                """,
                (persistence.KONSTANTIN_EMAIL,),
            ).fetchone()
            assert current == original


def test_old_description_cleanup_is_dry_run_first_and_preserves_history():
    with _temporary_postgres() as dsn:
        with psycopg.connect(dsn) as conn:
            conn.execute(persistence.SCHEMA_SQL)
            with conn.cursor() as cur:
                board_id = persistence._ensure_board(
                    cur,
                    "ashby",
                    "acme",
                    datetime(2026, 10, 1, tzinfo=timezone.utc),
                )
            user_id = conn.execute(
                """
                INSERT INTO users (name, email)
                VALUES ('Cleanup Test', 'cleanup@example.test')
                RETURNING user_id
                """
            ).fetchone()[0]

            def add_job(external_id: str, *, published_at, source="provider", closed=True):
                return conn.execute(
                    """
                    INSERT INTO jobs (
                        board_id, ats, external_id, title, published_at,
                        published_at_source, description_text, closed_at
                    )
                    VALUES (%s, 'ashby', %s, 'Old role', %s, %s,
                            'large description payload',
                            CASE WHEN %s THEN %s ELSE NULL END)
                    RETURNING job_id
                    """,
                    (
                        board_id,
                        external_id,
                        published_at,
                        source,
                        closed,
                        datetime(2026, 10, 1, tzinfo=timezone.utc),
                    ),
                ).fetchone()[0]

            old = datetime(2026, 8, 20, tzinfo=timezone.utc)
            eligible_id = add_job("eligible", published_at=old)
            viewed_id = add_job("viewed", published_at=old)
            history_id = add_job("history", published_at=old)
            matched_id = add_job("matched", published_at=old)
            reviewed_id = add_job("reviewed", published_at=old)
            recommended_id = add_job("recommended", published_at=old)
            open_id = add_job("open", published_at=old, closed=False)
            undated_id = add_job("undated", published_at=old, source="first_seen")
            cutoff_id = add_job(
                "at-cutoff",
                published_at=datetime(2026, 9, 1, tzinfo=timezone.utc),
            )

            conn.execute(
                """
                INSERT INTO user_job_state (user_id, job_id, status, viewed_at)
                VALUES (%s, %s, 'viewed', now())
                """,
                (user_id, viewed_id),
            )
            conn.execute(
                """
                INSERT INTO user_job_status_history (user_id, job_id, status)
                VALUES (%s, %s, 'saved')
                """,
                (user_id, history_id),
            )
            conn.execute(
                """
                INSERT INTO job_matches (user_id, job_id, match_status)
                VALUES (%s, %s, 'rejected')
                """,
                (user_id, matched_id),
            )
            conn.execute(
                """
                INSERT INTO job_profile_reviews (
                    user_id, job_id, profile_source_hash, job_source_hash,
                    prompt_version, gemini_model
                )
                VALUES (%s, %s, 'profile', 'job', 'v1', 'test')
                """,
                (user_id, reviewed_id),
            )
            recommendation_run_id = conn.execute(
                """
                INSERT INTO profile_recommendation_runs (
                    user_id, profile_source_hash, candidate_floor, top_n,
                    candidate_count, shortlist_hash, model_name, model_version
                )
                VALUES (%s, 'profile', 70, 5, 1, 'shortlist', 'test', 'v1')
                RETURNING run_id
                """,
                (user_id,),
            ).fetchone()[0]
            conn.execute(
                """
                INSERT INTO profile_recommendation_items (
                    run_id, user_id, job_id, job_source_hash,
                    prompt_version, gemini_model, reviewed_at
                )
                VALUES (%s, %s, %s, 'job', 'v1', 'test', now())
                """,
                (recommendation_run_id, user_id, recommended_id),
            )

            cutoff = datetime(2026, 9, 1, tzinfo=timezone.utc)
            count, byte_count = description_cleanup._summary(conn, cutoff)
            assert count == 2
            assert byte_count > 0
            assert conn.execute(
                "SELECT description_text FROM jobs WHERE job_id = %s",
                (eligible_id,),
            ).fetchone()[0] == "large description payload"
            assert conn.execute(
                "SELECT description_text FROM jobs WHERE job_id = %s",
                (open_id,),
            ).fetchone()[0] == "large description payload"

            with conn.transaction():
                cleared_count, cleared_bytes = description_cleanup._clear(
                    conn, cutoff
                )
            assert (cleared_count, cleared_bytes) == (count, byte_count)
            assert conn.execute(
                """
                SELECT count(*) FROM jobs
                WHERE job_id = ANY(%s) AND description_text IS NULL
                """,
                ([eligible_id, open_id],),
            ).fetchone()[0] == 2

            protected_ids = (
                viewed_id,
                history_id,
                matched_id,
                reviewed_id,
                recommended_id,
                undated_id,
                cutoff_id,
            )
            assert conn.execute(
                """
                SELECT count(*) FROM jobs
                WHERE job_id = ANY(%s) AND description_text IS NOT NULL
                """,
                (list(protected_ids),),
            ).fetchone()[0] == len(protected_ids)


if __name__ == "__main__":
    tests = [value for name, value in sorted(globals().items()) if name.startswith("test_")]
    for test in tests:
        test()
    print(f"ok ({len(tests)} tests)")
