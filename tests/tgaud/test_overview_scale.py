"""Scale of the overview's subscribers chart, movers ladder and daily change (tgaud.web.subscribers) on the test server (production
limits: shared_buffers 64 MB, work_mem 2 MB, no parallel workers): 100 tracked chats with a year of drift samples at
the sampler's real interval (one every 10 minutes per chat, staggered: 365 x 144 = 52 560 a chat, 5 256 000 rows),
written in time order across the chats the way the sampler writes them; sizes from about 200 to about 50 000.

Target (brief): every query of the chart and the ladder well under a second, never a sequential scan of
tg.count_sample: the ladder (7 d and 30 d) through the primary key (chat_id, sampled_at), the chart at span 90d and
all (also with a far-future as_of) and the daily change over 365 days through the day-end index count_sample_day_end
(migration 013). The plans and
times are printed (pytest -s) and recorded as properties, beside the whole page and the table's own queries.

The year takes about 90 s to build, so the suite runs 90 days (TGAUD_SCALE_OVERVIEW_DAYS, default 90); the brief's
numbers are the full year: TGAUD_SCALE_OVERVIEW_DAYS=365 uv run pytest -s tests/tgaud/test_overview_scale.py
"""

from __future__ import annotations

import os
import re
import time
from datetime import datetime, timedelta, timezone

import psycopg
import pytest
from test_web import make_client, ok

from tgaud.web import subscribers

NOW = datetime(2026, 10, 1, 12, 0, tzinfo=timezone.utc)
AS_OF = NOW.isoformat()
CHATS = 100
DAYS = int(os.environ.get("TGAUD_SCALE_OVERVIEW_DAYS", "90"))
PER_DAY = 144  # sampler.INTERVAL = 600 s
FIRST = -1009000000000


@pytest.fixture(scope="module")
def scale_dsn(pg):
    dsn = pg.make_db(migrated=True)
    t = time.perf_counter()
    with psycopg.connect(dsn) as c:
        c.execute("""INSERT INTO tg.chat (chat_id, chat_type, title, tracked, bot_status)
                     SELECT %s - k, 'channel', 'scale ' || k, true, 'administrator' FROM generate_series(1, %s) k""",
                  (FIRST, CHATS))
        # chat k: about 200 x 250^(k/100) members (200 .. 50 000), a slow trend up or down and a daily wobble;
        # the last two samples of each chat are still pending
        c.execute("""INSERT INTO tg.count_sample (chat_id, sampled_at, reported, known_open, net_events)
                     SELECT %(first)s - k,
                            %(now)s - (%(n)s - i) * interval '10 minutes' - k * interval '5 seconds',
                            greatest(0, round(200 * power(250, k / 100.0)
                                              * (1 + ((k %% 7) - 3) * 0.0004 * i / 144.0
                                                   + 0.01 * sin(i / 23.0 + k))))::int,
                            0,
                            CASE WHEN i >= %(n)s - 2 THEN NULL ELSE 0 END
                     FROM generate_series(0, %(n)s - 1) i CROSS JOIN generate_series(1, %(chats)s) k""",
                  {"first": FIRST, "now": NOW, "n": DAYS * PER_DAY, "chats": CHATS})
        c.commit()
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("VACUUM ANALYZE tg.count_sample")
        rows = c.execute("SELECT count(*) FROM tg.count_sample").fetchone()[0]
    print(f"\noverview scale fixture: {rows} count samples ({CHATS} chats x {DAYS} days x {PER_DAY}), built in "
          f"{time.perf_counter() - t:.0f} s")
    return dsn


def _explain(c: psycopg.Connection, query: str, params: dict) -> tuple[float, str]:
    plan = "\n".join(r[0] for r in c.execute("EXPLAIN (ANALYZE, BUFFERS) " + query, params, prepare=False))
    ms = float(re.search(r"Execution Time: ([0-9.]+) ms", plan).group(1))
    return ms, plan


def test_the_overview_queries_use_the_primary_key_and_stay_under_a_second(scale_dsn, record_property):
    scope = list(range(FIRST - CHATS, FIRST))
    with psycopg.connect(scale_dsn) as c:
        counts = subscribers.read_counts(c, AS_OF, scope, "7d")
        banded = subscribers.colored(counts)
        colored = [b.chat_id for b in banded]
        runs = {
            "ladder 7d": (subscribers._COUNTS, {"as_of": AS_OF, "scope": scope, "hours": 168}),  # noqa: SLF001
            "ladder 30d": (subscribers._COUNTS, {"as_of": AS_OF, "scope": scope, "hours": 720}),  # noqa: SLF001
            "chart 90d": (subscribers._CHART, {"as_of": AS_OF, "scope": scope, "days": 90,  # noqa: SLF001
                                               "colored": colored}),
            "chart all": (subscribers._CHART, {"as_of": AS_OF, "scope": scope, "days": None,  # noqa: SLF001
                                               "colored": colored}),
            "chart all, as_of 9999-01-01": (subscribers._CHART, {"as_of": "9999-01-01T00:00:00+00:00",  # noqa: SLF001
                                                                 "scope": scope, "days": None, "colored": colored}),
            "daily 365d": (subscribers._DAILY, {"as_of": AS_OF, "scope": scope,  # noqa: SLF001
                                                "start": NOW.date() - timedelta(days=364), "end": NOW.date()}),
        }
        times: dict[str, list[float]] = {}
        for name, (query, params) in runs.items():
            first, plan = _explain(c, query, params)
            second, _ = _explain(c, query, params)
            times[name] = [first, second]
            print(f"\n== {name}: {first:.1f} ms, again {second:.1f} ms\n{plan}")
            record_property(f"{name} ms", [first, second])
            assert "Seq Scan on count_sample" not in plan, name
            assert ("count_sample_pkey" if name.startswith("ladder") else "count_sample_day_end") in plan, name
        c.rollback()
    assert len(banded) == 7 and banded[0].cur == max(x.cur for x in counts)  # the largest chat
    for name, (first, second) in times.items():
        assert first < 1000 and second < 1000, (name, first, second)


def test_the_page_spends_little_on_the_chart_and_the_ladder(pg, scale_dsn, record_property):
    """The chart and the ladder (their queries and their model) well under a second; the whole GET / and the table's
    own queries (the coverage table and block 9b, which this task leaves as they are) are printed beside them."""
    from tgaud import sql
    from tgaud.commands import reports

    scope = list(range(FIRST - CHATS, FIRST))

    def table_queries(as_of: str) -> float:
        with psycopg.connect(scale_dsn) as c:
            vals = sql.values(c, as_of=as_of)
            at, since = c.execute("SELECT %s::timestamptz, %s::timestamptz",
                                  (vals["as_of_ts"], vals["since_ts"])).fetchone()
            t = time.perf_counter()
            reports.coverage_table(c, at, since, scope)
            sql.run(c, "9b", as_of=vals["as_of_ts"], scope=scope)
            return time.perf_counter() - t

    def new_blocks(as_of: str, span: str, window: str, start: str | None, end: str | None) -> float:
        with psycopg.connect(scale_dsn) as c:
            t = time.perf_counter()
            counts = subscribers.read_counts(c, as_of, scope, window)
            banded = subscribers.colored(counts)
            chart = subscribers.chart(subscribers.read_chart(c, as_of, scope, span, banded), banded,
                                      sum(1 for x in counts if x.cur is not None) - len(banded), span)
            subscribers.ladder(counts, window)
            rng = subscribers.day_range(start and datetime.fromisoformat(start).date(),
                                        end and datetime.fromisoformat(end).date(),
                                        *subscribers.read_bounds(c, as_of, scope))
            daily = subscribers.read_daily(c, as_of, scope, rng)
            assert chart is not None and daily.days
            return time.perf_counter() - t

    client, database, _ = make_client(pg, scale_dsn)
    try:
        took, pages = {}, {}
        for name, params in (("span=90d", {"as_of": AS_OF}), ("span=all", {"as_of": AS_OF, "span": "all"}),
                             ("span=all, as_of=9999-01-01", {"as_of": "9999-01-01T00:00:00+00:00", "span": "all"}),
                             ("window=30d", {"as_of": AS_OF, "window": "30d"}),
                             ("daily 365 days", {"as_of": AS_OF, "from": (NOW - timedelta(days=364)).date().isoformat(),
                                                 "to": NOW.date().isoformat()})):
            t = time.perf_counter()
            pages[name] = ok(client.get("/", **params))
            page = time.perf_counter() - t
            table = table_queries(params["as_of"])
            blocks = new_blocks(params["as_of"], params.get("span", "90d"), params.get("window", "7d"),
                                params.get("from"), params.get("to"))
            took[name] = (page, table, blocks)
            print(f"GET / {name}: {page * 1000:.0f} ms ({len(pages[name].body) // 1024} KiB); the table's own "
                  f"queries (coverage, 9b) {table * 1000:.0f} ms; the chart, ladder and daily change (queries and model) "
                  f"{blocks * 1000:.0f} ms")
            record_property(f"page {name} seconds", took[name])
    finally:
        database.close()
    assert pages["span=all, as_of=9999-01-01"].text.count('class="hit"') > DAYS  # the chart runs to today
    assert pages["daily 365 days"].text.count('<td class="nw">') >= min(DAYS, 365) + 90  # the table's days and the chart's
    for name, (_, _, blocks) in took.items():
        assert blocks < 1.0, (name, blocks)
