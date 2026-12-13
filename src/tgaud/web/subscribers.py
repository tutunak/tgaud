"""The overview's subscribers chart, its movers ladder (the "стакан") and its daily change: Telegram's member count over
time, stacked over the tracked chats, the chats that grew or lost the most over a window, and the net change of all
of them per day.

Subscribers = tg.count_sample.reported (getChatMemberCount), the overview table's "Reported". Both blocks read
tg.count_sample directly, finalized samples (net_events set) or not, as the table does; never the daily rollup,
whose reported_eod reads finalized samples only and lags the sampler. No sample taken after as_of counts anywhere.

    read_counts(conn, as_of, scope, window)  one row per tracked chat: its count at as_of and at as_of - window
    ladder(counts, window)                   the 10 biggest losers and gainers, and the spread (the net of every
                                             chat with a base)
    colored(counts)                          the chats with their own band: the 7 largest at as_of
    read_chart(conn, as_of, scope, span, colored)  the chart's daily sums per band (one query: a probe per chat and
                                             day, in the day's last half hour first, index count_sample_day_end)
    chart(rows, colored, others, span)       the SVG geometry, the legend and the hover titles
    read_bounds(conn, as_of, scope)          the daily change's last day (of min(as_of, now)) and first (of the first
                                             sample at or before as_of)
    day_range(from, to, bounds)              the requested range (defaults, the from > to check) and its clamp
    read_daily(conn, as_of, scope, range)    the daily change: per day the net of each chat's day-end changes and the
                                             total (one query, the chart's day-end probe per chat and day)

Every time cutoff is explicit UTC or a number of elapsed hours, so the session's TimeZone never moves one.
The scale (100 chats x 365 days of 10-minute samples) is tests/tgaud/test_overview_scale.py.
"""

from __future__ import annotations

import datetime as dt
import math
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

import psycopg

WINDOWS = {"24h": 24, "7d": 168, "30d": 720}  # the ladder's window, in elapsed hours
SPANS: dict[str, int | None] = {"30d": 30, "90d": 90, "all": None}  # the chart's days; None: from the first sample
DEFAULT_WINDOW = "7d"
DEFAULT_SPAN = "90d"
SIDE = 10  # chats on each side of the ladder
SLOTS = 7  # chats with their own color; the rest fold into "Other"

NNBSP = "\u202f"  # thousands separator (narrow no-break space)
NBSP = "\u00a0"  # before %
MINUS = "\u2212"

# The latest sample at or before as_of, and at or before as_of minus the window: two backward probes on the
# primary key (chat_id, sampled_at) per chat.
_COUNTS = """
SELECT c.chat_id, c.title, c.username, cur.reported AS cur, base.reported AS base
FROM tg.chat c
LEFT JOIN LATERAL (SELECT x.reported FROM tg.count_sample x
                   WHERE x.chat_id = c.chat_id AND x.sampled_at <= %(as_of)s::timestamptz
                   ORDER BY x.sampled_at DESC LIMIT 1) cur ON true
LEFT JOIN LATERAL (SELECT x.reported FROM tg.count_sample x
                   WHERE x.chat_id = c.chat_id
                     AND x.sampled_at <= %(as_of)s::timestamptz - make_interval(hours => %(hours)s::int)
                   ORDER BY x.sampled_at DESC LIMIT 1) base ON true
WHERE c.chat_id = ANY (%(scope)s::bigint[])
ORDER BY c.chat_id
"""

# The value of chat t.chat_id at the end of day d.day (v.reported): its latest sample before the next UTC midnight and
# at or before as_of, carried forward (the probe has no lower bound). It looks in the day's last half hour first (the
# partial index count_sample_day_end, migration 013: the sampler's 10-minute samples put the day's latest there), and
# through the primary key only when that half hour has no sample at or before as_of; either way it is the latest
# sample before the next midnight. The chart and the daily change share it.
_DAY_END = """CROSS JOIN LATERAL (SELECT ((d.day + 1)::timestamp AT TIME ZONE 'UTC') AS day_end) m
CROSS JOIN LATERAL (SELECT coalesce(
    (SELECT x.reported FROM tg.count_sample x
     WHERE x.chat_id = t.chat_id AND (x.sampled_at AT TIME ZONE 'UTC')::time >= '23:30'::time
       AND x.sampled_at >= m.day_end - interval '30 minutes' AND x.sampled_at < m.day_end
       AND x.sampled_at <= %(as_of)s::timestamptz
     ORDER BY x.sampled_at DESC LIMIT 1),
    (SELECT x.reported FROM tg.count_sample x
     WHERE x.chat_id = t.chat_id AND x.sampled_at < m.day_end AND x.sampled_at <= %(as_of)s::timestamptz
     ORDER BY x.sampled_at DESC LIMIT 1)) AS reported) v
"""

# The chart: each day returns one row per band, NULL where no chat of the band has a sample yet. The days end at the
# UTC day of as_of, never after today's. No row at all: no sample at or before as_of.
_CHART = """
WITH e AS (
  SELECT least((%(as_of)s::timestamptz AT TIME ZONE 'UTC')::date, (now() AT TIME ZONE 'UTC')::date) AS last_day
), t AS (
  SELECT unnest(%(scope)s::bigint[]) AS chat_id
), f AS (
  SELECT min(s.sampled_at) AS first_at FROM t CROSS JOIN LATERAL (
    SELECT x.sampled_at FROM tg.count_sample x WHERE x.chat_id = t.chat_id ORDER BY x.sampled_at LIMIT 1) s
), days AS (
  SELECT e.last_day - k AS day
  FROM e, f, generate_series(0, coalesce(%(days)s::int, e.last_day - (f.first_at AT TIME ZONE 'UTC')::date + 1) - 1) k
  WHERE f.first_at <= %(as_of)s::timestamptz
)
SELECT d.day, CASE WHEN t.chat_id = ANY (%(colored)s::bigint[]) THEN t.chat_id END AS band, sum(v.reported) AS members
FROM days d CROSS JOIN t
""" + _DAY_END + """GROUP BY d.day, band
ORDER BY d.day, band
"""

# The daily change's bounds: the UTC day of min(as_of, now) and the day of the first sample of any tracked chat at
# or before as_of (NULL: none). One forward probe on the primary key per chat.
_BOUNDS = """
SELECT (least(%(as_of)s::timestamptz, now()) AT TIME ZONE 'UTC')::date AS last_day,
       (min(s.sampled_at) AT TIME ZONE 'UTC')::date AS first_day
FROM unnest(%(scope)s::bigint[]) t(chat_id)
LEFT JOIN LATERAL (SELECT x.sampled_at FROM tg.count_sample x
                   WHERE x.chat_id = t.chat_id AND x.sampled_at <= %(as_of)s::timestamptz
                   ORDER BY x.sampled_at LIMIT 1) s ON true
"""

# The daily change from start to end, newest first: per chat, its value at the end of each day minus its value at
# the end of the day before (the day before start is read as the first day's baseline), summed over the chats that
# have both; NULL changes (no value the day before: the chat's first sample) add nothing. members: the day's total,
# as the chart's.
_DAILY = """
WITH t AS (
  SELECT unnest(%(scope)s::bigint[]) AS chat_id
), days AS (
  SELECT %(start)s::date - 1 + k AS day FROM generate_series(0, %(end)s::date - %(start)s::date + 1) k
), p AS MATERIALIZED (  -- one probe per chat and day: inlined, each use of v.reported below would probe again
  SELECT d.day, t.chat_id, v.reported
  FROM days d CROSS JOIN t
""" + _DAY_END + """), c AS (
  SELECT day, reported, reported - lag(reported) OVER (PARTITION BY chat_id ORDER BY day) AS change FROM p
)
SELECT day, coalesce(sum(change), 0) AS net, coalesce(sum(reported), 0) AS members
FROM c
WHERE day >= %(start)s::date
GROUP BY day
ORDER BY day DESC
"""


# ------------------------------------------------------------------------------------------------------
# Numbers
# ------------------------------------------------------------------------------------------------------


def grouped(n: int) -> str:
    """1204 -> '1 204' (narrow no-break space)."""
    return f"{n:,}".replace(",", NNBSP).replace("-", MINUS)


def signed(n: int) -> str:
    return ("+" if n > 0 else "") + grouped(n)


def percent(change: int, base: int) -> Decimal | None:
    """change / base x 100, one decimal, half away from zero (as SQL's round(numeric, 1)); None for a base of 0."""
    if base == 0:
        return None
    return (Decimal(change) * 100 / Decimal(base)).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)


def signed_percent(change: int, pct: Decimal) -> str:
    """The % with the sign of the change: '+0.2 %', '−4.1 %', '+0.0 %' for a tiny gain."""
    sign = "+" if change > 0 else MINUS if change < 0 else ""
    return f"{sign}{abs(pct)}{NBSP}%"


def compact(n: int) -> str:
    """An axis tick for a phone: 1200 -> '1.2K', 2500000 -> '2.5M'."""
    for size, unit in ((1_000_000, "M"), (1_000, "K")):
        if n >= size:
            return f"{n / size:.1f}".removesuffix(".0") + unit
    return str(n)


# ------------------------------------------------------------------------------------------------------
# The ladder
# ------------------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Count:
    """A tracked chat's count at as_of (cur) and at as_of minus the window (base); None: no sample by then."""

    chat_id: int
    title: str
    username: str | None
    cur: int | None
    base: int | None

    @property
    def handle(self) -> str:
        return f"@{self.username}" if self.username else ""

    @property
    def name(self) -> str:
        return f"{self.title} {self.handle}" if self.username else self.title


@dataclass(frozen=True)
class Mover:
    chat: Count
    change: int
    pct: Decimal | None
    bar: float  # |change| as a share of the longest bar shown, 0-100

    @property
    def change_text(self) -> str:
        return signed(self.change)

    @property
    def bar_width(self) -> str:
        """The bar's width in its 0-100 viewBox, fine enough for a small move beside a big one (-1 beside +10 000:
        0.01)."""
        return f"{self.bar:.6f}".rstrip("0").rstrip(".")

    @property
    def pct_text(self) -> str:
        return "" if self.pct is None else signed_percent(self.change, self.pct)


@dataclass(frozen=True)
class Ladder:
    window: str
    losers: list[Mover]  # biggest loss first (the top of the ladder)
    gainers: list[Mover]  # biggest gain last (the bottom of the ladder)
    compared: int  # chats with a base: the spread's chats
    total: int  # the net change of those chats
    total_pct: Decimal | None  # of the sum of their bases; None when that sum is 0
    left_out: int  # tracked chats without a base

    @property
    def total_text(self) -> str:
        return signed(self.total)

    @property
    def total_pct_text(self) -> str:
        return "" if self.total_pct is None else signed_percent(self.total, self.total_pct)


def read_counts(conn: psycopg.Connection, as_of: str, scope: Sequence[int], window: str) -> list[Count]:
    rows = conn.execute(_COUNTS, {"as_of": as_of, "scope": list(scope), "hours": WINDOWS[window]}).fetchall()
    return [Count(*r) for r in rows]


def _rank(m: Mover) -> tuple[int, str, int]:
    return -abs(m.change), m.chat.title, m.chat.chat_id


def ladder(counts: Sequence[Count], window: str) -> Ladder:
    """Rank by |change|, ties by title then chat id; rank 1 sits farthest from the spread on both sides."""
    based = [c for c in counts if c.base is not None and c.cur is not None]
    movers = [Mover(c, c.cur - c.base, percent(c.cur - c.base, c.base), 0.0) for c in based]
    losers = sorted((m for m in movers if m.change < 0), key=_rank)[:SIDE]
    gainers = sorted((m for m in movers if m.change > 0), key=_rank)[:SIDE]
    longest = max((abs(m.change) for m in losers + gainers), default=0)

    def scaled(ms: list[Mover]) -> list[Mover]:
        # proportional on both sides, no floor: a bar's length is its number of subscribers on the one scale
        return [Mover(m.chat, m.change, m.pct, 100.0 * abs(m.change) / longest) for m in ms]

    total = sum(m.change for m in movers)
    bases = sum(c.base for c in based)
    return Ladder(window, scaled(losers), scaled(gainers)[::-1], len(based), total,
                  percent(total, bases) if based else None, len(counts) - len(based))


def colored(counts: Sequence[Count]) -> list[Count]:
    """The chats that get their own band, in slot order: the largest at as_of (ties by title, chat id). The size is
    taken at as_of, not on a chart day, so a chat keeps its color whatever the span."""
    sized = sorted((c for c in counts if c.cur is not None), key=lambda c: (-c.cur, c.title, c.chat_id))
    return sized[:SLOTS]


# ------------------------------------------------------------------------------------------------------
# The chart
# ------------------------------------------------------------------------------------------------------

WIDTH, HEIGHT = 640, 360  # the viewBox; the SVG scales with the page
LEFT, RIGHT, TOP, BOTTOM = 54, 10, 12, 30  # room for the y labels (left) and the hanging x labels (bottom)


@dataclass(frozen=True)
class Band:
    css: str  # b1..b7, bo (Other): the color
    chat: Count | None  # None: Other
    chats: int  # how many chats the band holds
    values: list[int]  # one per day
    area: str  # path data
    edge: str  # path data of its top edge

    @property
    def label(self) -> str:
        if self.chat is not None:
            return self.chat.name
        return f"Other ({self.chats} chat{'' if self.chats == 1 else 's'})"


@dataclass(frozen=True)
class Tick:
    at: float  # x or y in the viewBox
    label: str
    short: str = ""  # the y label on a phone
    anchor: str = "middle"  # an x label near an edge stays inside
    alt: bool = False  # an x label a phone hides (every other one when there are many)


@dataclass(frozen=True)
class Hit:
    x: float
    width: float
    title: str


@dataclass(frozen=True)
class Chart:
    span: str
    days: list[dt.date]
    totals: list[int]
    bands: list[Band]  # bottom to top: slot 1 (the largest chat) on the baseline, Other on top
    y_ticks: list[Tick]
    x_ticks: list[Tick]
    hits: list[Hit]
    width: int = WIDTH
    height: int = HEIGHT
    left: int = LEFT
    right: int = WIDTH - RIGHT
    top: int = TOP
    bottom: int = HEIGHT - BOTTOM

    @property
    def table(self) -> list[tuple[dt.date, int, list[int]]]:
        """The daily values, newest first: the chart as a table."""
        return [(d, self.totals[i], [b.values[i] for b in self.bands]) for i, d in reversed(list(enumerate(self.days)))]


def read_chart(conn: psycopg.Connection, as_of: str, scope: Sequence[int], span: str,
               bands: Sequence[Count]) -> list[tuple[Any, ...]]:
    return conn.execute(_CHART, {"as_of": as_of, "scope": list(scope), "days": SPANS[span],
                                 "colored": [c.chat_id for c in bands]}).fetchall()


def _nice_step(top: int, target: int = 4) -> int:
    """A whole step of 1, 2, 2.5 or 5 x 10^k that splits 0..top into about `target` parts."""
    raw = max(top / target, 1)
    mag = 10 ** math.floor(math.log10(raw))
    for f in (1, 2, 2.5, 5, 10):
        step = f * mag
        if step >= raw and step == int(step):
            return int(step)
    return int(10 * mag)


def coord(v: float) -> str:
    return f"{v:.1f}".removesuffix(".0")


def _x_ticks(days: list[dt.date], xs: list[float]) -> list[Tick]:
    """Mondays ('16 Nov') for a short chart, month starts ('Oct', the year on the first and on January) for a
    long one; the first and last day when neither falls inside."""
    if len(days) <= 45:
        at = [i for i, d in enumerate(days) if d.weekday() == 0]
        label = [f"{days[i].day} {days[i]:%b}" for i in at]
    else:
        starts = [i for i, d in enumerate(days) if d.day == 1]
        every = max(1, math.ceil(len(starts) / 12))
        at = starts[::every]
        label = [f"{days[i]:%b}" + (f" {days[i].year}" if n == 0 or days[i].month == 1 else "")
                 for n, i in enumerate(at)]
    if not at:
        at = sorted({0, len(days) - 1})
        label = [days[i].isoformat() for i in at]
    many = len(at) > 6
    out = []
    for n, (i, text) in enumerate(zip(at, label)):
        x = xs[i]
        anchor = "start" if x - LEFT < 24 else "end" if WIDTH - RIGHT - x < 24 else "middle"
        out.append(Tick(x, text, anchor=anchor, alt=many and n % 2 == 1))
    return out


def chart(rows: Sequence[tuple[Any, ...]], bands: Sequence[Count], others: int, span: str) -> Chart | None:
    """The chart of read_chart's rows; None when nothing is charted (no sample at or before as_of)."""
    if not rows:
        return None
    days = sorted({r[0] for r in rows})
    value = {(r[0], r[1]): int(r[2] or 0) for r in rows}
    keys: list[int | None] = [c.chat_id for c in bands] + ([None] if others else [])
    series = [[value.get((d, k), 0) for d in days] for k in keys]
    totals = [sum(s[i] for s in series) for i in range(len(days))]

    step = _nice_step(max(totals))
    y_max = max(step, math.ceil(max(totals) / step) * step)
    plot_w, plot_h = WIDTH - RIGHT - LEFT, HEIGHT - BOTTOM - TOP
    base_y = HEIGHT - BOTTOM

    def y(v: float) -> float:
        return base_y - plot_h * v / y_max

    n = len(days)
    xs = [LEFT + plot_w / 2] if n == 1 else [LEFT + plot_w * i / (n - 1) for i in range(n)]
    # one day: a flat band across the plot
    px = [LEFT, WIDTH - RIGHT] if n == 1 else xs

    def spread(vals: list[float]) -> list[float]:
        return vals * 2 if n == 1 else vals

    out: list[Band] = []
    lower = [0] * n
    for k, (key, vals) in enumerate(zip(keys, series)):
        upper = [a + b for a, b in zip(lower, vals)]
        top_pts = [f"{coord(x)},{coord(y(v))}" for x, v in zip(px, spread(upper))]
        bottom_pts = [f"{coord(x)},{coord(y(v))}" for x, v in zip(px, spread(lower))]
        area = "M" + " L".join(top_pts + bottom_pts[::-1]) + " Z"
        # its top edge only where the band holds subscribers (a chat that starts mid-span has no edge before)
        present = spread(vals)
        edge: list[str] = []
        pen = -1
        for i in range(len(top_pts) - 1):
            if present[i] > 0 or present[i + 1] > 0:
                if pen != i:
                    edge.append("M" + top_pts[i])
                edge.append("L" + top_pts[i + 1])
                pen = i + 1
        chat = None if key is None else bands[k]
        out.append(Band(f"b{k + 1}" if key is not None else "bo", chat, 1 if chat else others, vals, area,
                        " ".join(edge)))
        lower = upper

    y_ticks = [Tick(y(v), grouped(v) if v < 1_000_000 else compact(v), compact(v)) for v in range(0, y_max + 1, step)]
    half = plot_w / (2 * (n - 1)) if n > 1 else plot_w / 2
    hits = []
    for i, d in enumerate(days):
        x0, x1 = max(LEFT, xs[i] - half), min(WIDTH - RIGHT, xs[i] + half)
        lines = [f"{d.isoformat()} · total {grouped(totals[i])}"]
        lines += [f"{b.label}: {grouped(b.values[i])}" for b in out]
        hits.append(Hit(x0, x1 - x0, "\n".join(lines)))
    return Chart(span, days, totals, out, y_ticks, _x_ticks(days, xs), hits)


# ------------------------------------------------------------------------------------------------------
# The daily change
# ------------------------------------------------------------------------------------------------------

RANGE_DAYS = 30  # the default range: the last day and the 29 before it


@dataclass(frozen=True)
class DayRange:
    """The requested range (from_day, to_day: as given or defaulted) and the effective one: clamped to the days that
    have data, from first_day (None: no sample at or before as_of) to last_day. Empty when start > end."""

    from_day: dt.date
    to_day: dt.date
    first_day: dt.date | None
    last_day: dt.date

    @property
    def start(self) -> dt.date | None:
        return None if self.first_day is None else max(self.from_day, self.first_day)

    @property
    def end(self) -> dt.date:
        return min(self.to_day, self.last_day)

    @property
    def empty(self) -> bool:
        return self.start is None or self.start > self.end

    @property
    def days(self) -> int:
        return 0 if self.start is None or self.empty else (self.end - self.start).days + 1


class RangeError(ValueError):
    pass


def read_bounds(conn: psycopg.Connection, as_of: str, scope: Sequence[int]) -> tuple[dt.date, dt.date | None]:
    """(last_day, first_day)."""
    last_day, first_day = conn.execute(_BOUNDS, {"as_of": as_of, "scope": list(scope)}).fetchone()
    return last_day, first_day


def day_range(from_day: dt.date | None, to_day: dt.date | None, last_day: dt.date,
              first_day: dt.date | None) -> DayRange:
    """None: the default (to: last_day; from: to - 29 days, not before date.min). from after to (as given or
    defaulted, before the clamp) is a RangeError; a range outside the data is merely empty."""
    to_day = to_day or last_day
    if from_day is None:
        back = RANGE_DAYS - 1
        from_day = dt.date.min if to_day.toordinal() - back < 1 else to_day - dt.timedelta(days=back)
    if from_day > to_day:
        raise RangeError(f"from {from_day.isoformat()} is after to {to_day.isoformat()}")
    return DayRange(from_day, to_day, first_day, last_day)


@dataclass(frozen=True)
class DayChange:
    day: dt.date
    net: int
    members: int  # at the end of the day: the chart's total

    @property
    def net_text(self) -> str:
        return signed(self.net)

    @property
    def tone(self) -> str:
        return tone(self.net)


@dataclass(frozen=True)
class Daily:
    range: DayRange
    days: list[DayChange]  # newest first; empty when the range is

    @property
    def total(self) -> int:
        return sum(d.net for d in self.days)

    @property
    def total_text(self) -> str:
        return signed(self.total)

    @property
    def total_tone(self) -> str:
        return tone(self.total)


def tone(n: int) -> str:
    """The class of a signed number: up (green), down (red), none for 0. The sign is printed too."""
    return "up" if n > 0 else "down" if n < 0 else ""


def read_daily(conn: psycopg.Connection, as_of: str, scope: Sequence[int], rng: DayRange) -> Daily:
    if rng.empty:
        return Daily(rng, [])
    rows = conn.execute(_DAILY, {"as_of": as_of, "scope": list(scope), "start": rng.start, "end": rng.end}).fetchall()
    return Daily(rng, [DayChange(r[0], int(r[1]), int(r[2])) for r in rows])
