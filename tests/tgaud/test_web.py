"""The web UI (tgaud.web) on the history fixture (docs/design/verify.md 4), called as a WSGI app.

"Now" is 2026-11-23 12:00 UTC: every page gets it as `as_of`, R1 and R2 ran at it (clidb.report_db). Each page is
checked by the numbers verify.md expects for its block, read back from the HTML tables. Then the guards: the proxy
token (403 before any query), the same-origin check of POST forms, escaping of Telegram's text, the bot link
stored only as its digest, the audience generation of a drill-down, and serve with the web UI on.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import html.parser
import io
import logging
import re
from urllib.parse import parse_qsl, urlencode
from wsgiref.util import setup_testing_defaults

import psycopg
import pytest
from botapi_fake import FakeBotApi
from clidb import A, AD, B, C, D, LINK_KEY, NOW, NOW_ARG, TOKEN, Builder, copy_db, ts  # noqa: F401
from clidb import fresh_db, report_db  # noqa: F401 (fixtures)
from test_serve import fake, serves  # noqa: F401 (fixtures)

from tgaud import config, sql
from tgaud.jobs import audience
from tgaud.web import WebApp, WebDb, pages

PROXY_TOKEN = "proxy-Token-0123456789-abcdef"
HOST = "tgaud.tail1234.ts.net"
SECRET_LINK = "https://t.me/+Zq9SecretWebLinkAbCd"


def make_config(pg, dsn: str) -> config.Config:
    name = psycopg.conninfo.conninfo_to_dict(dsn)["dbname"]
    return config.load({"TGAUD_DATABASE_URL": pg.tenant_url(name), "TGAUD_DATABASE_PASSWORD": pg.tenant_password,
                        "TGAUD_BOT_TOKEN": TOKEN, "TGAUD_LINK_HMAC_KEY": LINK_KEY,
                        "TGAUD_WEB_LISTEN": "127.0.0.1:8097", "TGAUD_WEB_PROXY_TOKEN": PROXY_TOKEN,
                        "TGAUD_ACTIVATION_ID": "act-web"})


class Page:
    def __init__(self, status: int, headers: dict[str, str], body: bytes) -> None:
        self.status, self.headers, self.body = status, headers, body
        self.text = body.decode("utf-8", "replace")

    def tables(self) -> list[list[list[str]]]:
        p = _Tables()
        p.feed(self.text)
        return p.tables

    def table_with(self, heading: str) -> list[dict[str, str]]:
        """The first table whose header row has this column, as dicts by the header's cells."""
        for t in self.tables():
            if t and heading in t[0]:
                return [dict(zip(t[0], r)) for r in t[1:]]
        raise AssertionError(f"no table with column {heading!r}:\n{self.text}")


class _Tables(html.parser.HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.tables: list[list[list[str]]] = []
        self._stack: list[list[list[str]]] = []
        self._cell: list[str] | None = None

    def handle_starttag(self, tag, attrs):
        if tag == "table":
            self._stack.append([])
        elif tag == "tr" and self._stack:
            self._stack[-1].append([])
        elif tag in ("td", "th") and self._stack:
            self._cell = []
            col = dict(attrs).get("data-col")  # a result column: its name as the block returns it
            if col is not None:
                self._stack[-1][-1].append(col)
                self._cell = None

    def handle_endtag(self, tag):
        if tag in ("td", "th") and self._cell is not None and self._stack and self._stack[-1]:
            self._stack[-1][-1].append(" ".join("".join(self._cell).split()))
            self._cell = None
        elif tag == "table" and self._stack:
            self.tables.append(self._stack.pop())

    def handle_data(self, data):
        if self._cell is not None:
            self._cell.append(data)


class Client:
    def __init__(self, app: WebApp) -> None:
        self.app = app

    def request(self, method: str, path: str, *, params=None, data=None, token: str | None = PROXY_TOKEN,
                headers: dict[str, str] | None = None) -> Page:
        environ: dict = {}
        setup_testing_defaults(environ)
        body = urlencode(data or {}, doseq=True).encode()
        environ.update({"REQUEST_METHOD": method, "PATH_INFO": path, "QUERY_STRING": urlencode(params or {}, doseq=True),
                        "HTTP_HOST": HOST, "wsgi.input": io.BytesIO(body), "CONTENT_LENGTH": str(len(body)),
                        "CONTENT_TYPE": "application/x-www-form-urlencoded"})
        if token is not None:
            environ["HTTP_X_TGAUD_PROXY_TOKEN"] = token
        environ["HTTP_X_FORWARDED_PROTO"] = "https"  # Caddy terminates TLS and says so
        for k, v in (headers or {}).items():
            environ["HTTP_" + k.upper().replace("-", "_")] = v
        got: dict = {}

        def start_response(status, hdrs):
            got["status"] = int(status.split(" ", 1)[0])
            got["headers"] = dict(hdrs)

        out = b"".join(self.app(environ, start_response))
        return Page(got["status"], got["headers"], out)

    def get(self, path: str, **params) -> Page:
        return self.request("GET", path, params=params)

    def post(self, path: str, data, *, origin: str | None = f"https://{HOST}", **kw) -> Page:
        headers = dict(kw.pop("headers", {}) or {})
        if origin is not None:
            headers["Origin"] = origin
        return self.request("POST", path, data=data, headers=headers, **kw)


class Opened:
    """Connections the web app opened (tgaud.web.WebDb's connect), so a test can count them."""

    def __init__(self, cfg: config.Config) -> None:
        self.cfg = cfg
        self.count = 0

    def __call__(self) -> psycopg.Connection:
        self.count += 1
        return psycopg.connect(self.cfg.dsn("web"), autocommit=False)


def make_client(pg, dsn: str, **kw) -> tuple[Client, WebDb, Opened]:
    cfg = make_config(pg, dsn)
    opened = Opened(cfg)
    database = WebDb(opened)
    app = WebApp(cfg, database, PROXY_TOKEN.encode(), **kw)
    return Client(app), database, opened


@pytest.fixture
def web(pg, report_db):
    client, database, _ = make_client(pg, report_db)
    yield client
    database.close()


@pytest.fixture
def fresh_web(pg, fresh_db):
    fake = FakeBotApi(token=TOKEN, bot_id=5000)
    client, database, opened = make_client(pg, fresh_db, api_factory=lambda cfg: fake.api())
    client.fake, client.db, client.opened, client.dsn = fake, database, opened, fresh_db
    yield client
    database.close()


def ok(page: Page) -> Page:
    assert page.status == 200, page.text
    return page


def column(page: Page, heading: str) -> dict[str, str]:
    """A transposed table (one row per measure): the column with this heading, by measure."""
    for t in page.tables():
        if t and heading in t[0]:
            i = t[0].index(heading)
            return {r[0]: r[i] for r in t[1:]}
    raise AssertionError(f"no column {heading!r}:\n{page.text}")


def row(rows: list[dict[str, str]], **want) -> dict[str, str]:
    found = [r for r in rows if all(str(v) in r[k] if k == "Chat" else r[k] == str(v) for k, v in want.items())]
    assert len(found) == 1, (want, rows)
    return found[0]


def q(dsn: str, query: str, *args):
    with psycopg.connect(dsn) as c:
        return c.execute(query, args).fetchall()


# ------------------------------------------------------------------------------------------------------
# Pages and the numbers of verify.md 4
# ------------------------------------------------------------------------------------------------------


def test_overview_shows_every_tracked_chat_with_counts_coverage_and_rollup_times(web):
    page = ok(web.get("/", as_of=NOW_ARG))
    rows = page.table_with("Coverage")
    tracked = q_tracked(web)
    assert len(rows) == tracked
    a = row(rows, Chat="Alpha news")
    assert (a["Reported"], a["Known"], a["Coverage"]) == ("15", "12", "80.0 %")
    assert "2026-11-23 12:00:00 UTC" in page.text  # the as-of time and both rollups' as_of
    assert "Daily rollup" in page.text and "Audience rollup" in page.text
    assert page.headers["Cache-Control"] == "no-store"
    assert "script-src" not in page.headers["Content-Security-Policy"] and "default-src 'none'" in page.headers["Content-Security-Policy"]


def q_tracked(web) -> int:
    with web.app.db.read() as conn:
        return conn.execute("SELECT count(*) FROM tg.chat WHERE tracked").fetchone()[0]


def matrix(page: Page) -> dict[tuple[str, str], str]:
    t = next(t for t in page.tables() if t and t[0] and t[0][0] == "row \\ column")
    cols = [re.sub(r"^\d+ ", "", c) for c in t[0][1:]]
    out = {}
    for r in t[1:]:
        name = re.sub(r"^\d+ ", "", r[0])
        for col, cell in zip(cols, r[1:]):
            out[(name, col)] = cell
    return out


def test_overlap_matrix_has_shared_counts_shares_and_jaccard_shades(web):
    page = ok(web.get("/overlap", chat=[str(c) for c in AD]))
    m = matrix(page)
    titles = dict(q_titles(web))
    ta, tb, tc, td = (titles[c] for c in AD)
    shared = {k: v.split(" ", 1)[0] for k, v in m.items()}
    assert [shared[(ta, tb)], shared[(ta, tc)], shared[(ta, td)], shared[(tb, tc)], shared[(tb, td)], shared[(tc, td)]] \
        == ["4", "2", "1", "3", "1", "1"]
    assert [shared[(t, t)] for t in (ta, tb, tc, td)] == ["10", "6", "5", "2"]
    assert m[(ta, tb)] == "4 40.00 % · 66.67 %"  # % of the row (A), % of the column (B)
    assert m[(tb, ta)] == "4 66.67 % · 40.00 %"
    assert 'title="Alpha news and ' in page.text and "Jaccard 0.3333" in page.text
    assert 'class="j3"' in page.text  # Jaccard 0.3333 -> shade 3 of 10
    assert "Audience rollup" in page.text and "2026-11-23 12:00:00 UTC" in page.text
    assert "coverage" in page.text.lower()


def q_titles(web):
    with web.app.db.read() as conn:
        return conn.execute("SELECT chat_id, title FROM tg.chat").fetchall()


def pair_link(page: Page, a: int, b: int) -> dict[str, str]:
    m = re.search(r'href="/overlap/pair\?a=' + re.escape(str(a)) + r"&amp;b=" + re.escape(str(b)) + r'&amp;gen=(\d+)"',
                  page.text)
    assert m, page.text
    return {"a": str(a), "b": str(b), "gen": m.group(1)}


def people(page: Page) -> list[str]:
    return [r["User id"] for r in page.table_with("User id")] if "User id" in page.text else []


def test_pair_drill_down_lists_exactly_the_people_of_its_cell(web):
    link = pair_link(ok(web.get("/overlap", chat=[str(A), str(B)])), A, B)
    page = ok(web.get("/overlap/pair", **link))
    assert re.search(r"in both <b>4</b>", page.text) and re.search(r"only in A <b>6</b>", page.text) \
        and re.search(r"only in B <b>2</b>", page.text)
    assert len(people(page)) == 4
    assert len(people(ok(web.get("/overlap/pair", **link, side="only_a")))) == 6
    assert len(people(ok(web.get("/overlap/pair", **link, side="only_b")))) == 2
    diag = ok(web.get("/overlap/pair", a=str(A), b=str(A), gen=link["gen"]))
    assert len(people(diag)) == 10
    # the list is block 1b over tg.user_chats: the same people as a direct read of the snapshot
    with web.app.db.read() as conn:
        want = sorted(str(r[0]) for r in conn.execute(
            "SELECT user_id FROM tg.user_chats WHERE chat_ids @> %s::bigint[]", ([A, B],)))
    assert sorted(people(page)) == want
    assert web.get("/overlap/pair", **link, side="nobody").status == 400
    assert web.get("/overlap/pair", a=str(A), b=str(B)).status == 400  # no gen: not from a matrix page


def follow(web, href: str) -> Page:
    path, _, query = href.partition("?")
    return web.request("GET", path, params=parse_qsl(query))


def test_a_join_after_the_refresh_changes_neither_cell_nor_list_until_the_next_one(fresh_web, monkeypatch):
    web = fresh_web
    monkeypatch.setattr(pages, "PAGE_SIZE", 3)
    link = pair_link(ok(web.get("/overlap", chat=[str(A), str(B)])), A, B)
    first = ok(web.get("/overlap/pair", **link))
    assert len(people(first)) == 3 and "Next 3" in first.text
    with psycopg.connect(web.dsn) as c:  # a new person joins A and B after the rollup
        b = Builder(c)
        b.stay(A, 8801, ts("2026-11-23T12:30:00"), update_id=880100)
        b.stay(B, 8801, ts("2026-11-23T12:31:00"), update_id=880200)
        c.commit()
    m = matrix(ok(web.get("/overlap", chat=[str(A), str(B)])))
    assert m[("Alpha news", next(k[1] for k in m if k[1] != "Alpha news"))].startswith("4 ")
    again = ok(web.get("/overlap/pair", **link))
    assert people(again) == people(first) and "in both <b>4</b>" in again.text
    nxt = re.search(r'href="(/overlap/pair\?[^"]+page=1)"', first.text).group(1).replace("&amp;", "&")
    second = ok(follow(web, nxt))
    assert len(people(second)) == 1 and "8801" not in second.text
    # an R2 publish between the matrix and the click, and between two pages: no answer from the new population
    with psycopg.connect(web.dsn) as c:
        audience.refresh(c, NOW + dt.timedelta(hours=1))
    stale = web.get("/overlap/pair", **link)
    assert stale.status == 409 and "Reload the overlap matrix" in stale.text and "8801" not in stale.text
    stale_next = follow(web, nxt)
    assert stale_next.status == 409
    fresh_link = pair_link(ok(web.get("/overlap", chat=[str(A), str(B)])), A, B)
    assert fresh_link["gen"] != link["gen"]
    now = ok(web.get("/overlap/pair", **fresh_link))
    assert "in both <b>5</b>" in now.text


def test_a_new_publication_at_the_same_as_of_is_a_new_generation(fresh_web, monkeypatch):
    """Two stays dated before the cutoff, then R2 again at the same as_of: the old links are not answered from it."""
    web = fresh_web
    monkeypatch.setattr(pages, "PAGE_SIZE", 3)
    link = pair_link(ok(web.get("/overlap", chat=[str(A), str(B)])), A, B)
    first = ok(web.get("/overlap/pair", **link))
    nxt = re.search(r'href="(/overlap/pair\?[^"]+page=1)"', first.text).group(1).replace("&amp;", "&")
    with psycopg.connect(web.dsn) as c:
        b = Builder(c)
        b.stay(A, 8802, ts("2026-11-20T10:00:00"), update_id=880300)
        b.stay(B, 8802, ts("2026-11-20T10:05:00"), update_id=880400)
        c.commit()
        audience.refresh(c, NOW)  # the same cutoff as the published run
    for href in ("/overlap/pair?" + urlencode(link), nxt):
        stale = follow(web, href)
        assert stale.status == 409 and "8802" not in stale.text, stale.text
    fresh = pair_link(ok(web.get("/overlap", chat=[str(A), str(B)])), A, B)
    assert int(fresh["gen"]) > int(link["gen"])
    assert "in both <b>5</b>" in ok(web.get("/overlap/pair", **fresh)).text


def test_user_lookup_shows_chats_stays_campaigns_and_activity(web):
    page = ok(web.post("/user", {"q": "1001"}))
    assert "In now: 4 chats" in page.text
    assert len(page.table_with("start_source")) == 4
    page = ok(web.post("/user", {"q": "1006"}))
    stays = page.table_with("start_source")
    assert len([r for r in stays if r["chat_id"] == str(A)]) == 2
    with web.app.db.read() as conn:
        entrant = sql.run(conn, "4c", as_of=NOW_ARG, campaign=1).dicts()[0]
        writer = conn.execute("SELECT user_id, sum(messages) FROM tg.activity_daily GROUP BY user_id "
                              "ORDER BY user_id LIMIT 1").fetchone()
    page = ok(web.post("/user", {"q": str(entrant["user_id"])}))
    entered = page.table_with("campaign")
    assert any(r["campaign_id"] == "1" and r["joined_at"] == entrant["joined_at"].strftime("%Y-%m-%d %H:%M:%S")
               for r in entered)
    page = ok(web.post("/user", {"q": str(writer[0])}))
    assert sum(int(r["messages"]) for r in page.table_with("days_active")) == writer[1]
    missing = web.post("/user", {"q": "@nobody_here"})
    assert missing.status == 404 and "no user with username" in missing.text


def test_campaign_page_has_item_4_per_chat_and_per_person_and_the_entrant_csv(web):
    page = ok(web.get("/campaigns/1", as_of=NOW_ARG))
    a = column(page, f"Alpha news ({A})")  # item 4a is shown with one column per chat
    assert [a[k] for k in ("entrants", "first_time", "returners", "eligible", "quick_exit", "in_at_draw",
                           "exit_after_draw", "still_in")] == ["6", "5", "1", "5", "3", "4", "2", "2"]
    assert column(page, f"Alpha chat ({B})")["entrants"] == "3"
    p = column(page, "campaign 1")  # item 4b: one column per campaign
    assert [p[k] for k in ("persons", "multi_chat", "first_time", "eligible", "quick_exit", "in_at_draw",
                           "exit_after_draw", "still_in")] == ["8", "1", "7", "7", "4", "5", "2", "3"]
    assert "Gap flags" in page.text and "2026-11-01" in page.text  # the header: coverage, flags, the window
    listed = ok(web.get("/campaigns"))
    assert len(listed.table_with("campaign_id")) == 2  # G1 (owner), G2 (Telegram)
    csv_page = ok(web.post("/campaigns/1/entrants.csv", {"as_of": NOW_ARG}))
    assert csv_page.headers["Content-Type"].startswith("text/csv")
    assert "attachment" in csv_page.headers["Content-Disposition"]
    lines = csv_page.text.strip().splitlines()
    assert lines[0].startswith("campaign_id,chat_id,user_id,username,joined_at")
    assert len(lines) - 1 == 9  # 6 entrants in A, 3 in B
    assert web.get("/campaigns/999").status == 404


SPEC_CHECKS = {
    "unique": lambda p: [row(p.table_with("exclusive"), title=t)["exclusive"] for t in ("Alpha news",)] == ["6"],
    "chats-per-user": lambda p: [r["users"] for r in p.table_with("chat_count")] == ["10", "3", "1", "1"],
}


@pytest.mark.parametrize("name", [s.name for s in pages.reports.PLAIN])
def test_every_cli_report_renders_with_its_header(web, name):
    spec = next(s for s in pages.reports.PLAIN if s.name == name)
    params = {"as_of": NOW_ARG, "chat": [str(c) for c in AD]}
    if "since" in spec.params:
        params["since"] = "2026-08-01"
    page = ok(web.get(f"/reports/{name}", **params))
    assert "As of" in page.text and "2026-11-23 12:00:00 UTC" in page.text
    assert "Chats in scope" in page.text and "Coverage and gap flags" in page.text
    if spec.rollup:
        assert "Audience rollup" in page.text
    if name in SPEC_CHECKS:
        assert SPEC_CHECKS[name](page), page.text


def test_report_numbers_match_verify(web):
    scope = {"chat": [str(c) for c in AD], "as_of": NOW_ARG}
    unique = ok(web.get("/reports/unique", **scope)).table_with("exclusive")
    assert [row(unique, title=t)["exclusive"] for t in ("Alpha news",)] == ["6"]
    assert row(unique, title="distinct total")["members"] == "15"
    flow = ok(web.get("/reports/flow", since="2026-08-01", as_of=NOW_ARG)).table_with("from_chat")
    ab = [r for r in flow if r["from_chat"].endswith(str(A)) and r["to_chat"].endswith(str(B))]
    assert [r["users"] for r in ab] == ["5"]
    counts = ok(web.get("/reports/asof", chat=str(A), date="2026-11-07", as_of=NOW_ARG)).table_with("known_in")
    assert counts[0]["known_in"] == "11"
    eod = ok(web.get("/reports/asof", chat=str(A), date="2026-11-07", mode="eod", as_of=NOW_ARG)).table_with("members_eod")
    assert eod[0]["members_eod"] == "12"
    members = ok(web.get("/reports/asof", chat=str(B), date="2026-11-07", mode="list", as_of=NOW_ARG)).table_with("state")
    assert sorted(r["state"] for r in members).count("in") == 6
    assert ok(web.get("/reports/coverage", as_of=NOW_ARG)).table_with("open_gaps")
    assert ok(web.get("/reports/coverage", as_of=NOW_ARG, since="2026-08-01", gaps="1")).table_with("reason")
    assert web.get("/reports/tenure", hours="-1").status == 400
    assert web.get("/reports/nope").status == 404
    assert ok(web.get("/reports"))


# ------------------------------------------------------------------------------------------------------
# Writes: campaigns and bot links
# ------------------------------------------------------------------------------------------------------


def campaign_form(**more):
    return {"name": "Winter giveaway", "kind": "giveaway", "starts": "2026-12-01T10:00", "draw": "2026-12-08T18:00",
            "chat": [str(A), str(B)], "note": "web", **more}


def test_campaign_create_from_the_form(fresh_web):
    web = fresh_web
    before = q(web.dsn, "SELECT count(*) FROM tg.campaign")[0][0]
    resp = web.post("/campaigns", campaign_form(only_new_members="1", winners="3"))
    assert resp.status == 303, resp.text
    cid = int(resp.headers["Location"].rsplit("/", 1)[1])
    got = q(web.dsn, "SELECT name, kind, origin, starts_at, draw_at, only_new_members, winner_count, note "
                     "FROM tg.campaign WHERE campaign_id = %s", cid)[0]
    assert got == ("Winter giveaway", "giveaway", "annotation", ts("2026-12-01T10:00:00"), ts("2026-12-08T18:00:00"),
                   True, 3, "web")
    assert sorted(q(web.dsn, "SELECT chat_id FROM tg.campaign_chat WHERE campaign_id = %s", cid)) == sorted([(A,), (B,)])
    assert ok(web.get(f"/campaigns/{cid}")).text.count("Winter giveaway") >= 1
    for bad in (campaign_form(draw="2026-11-30"), campaign_form(name=""), campaign_form(chat=[]),
                campaign_form(kind="tg_giveaway"), campaign_form(chat=["-1"]), campaign_form(starts="soon")):
        page = web.post("/campaigns", bad)
        assert page.status == 400, bad
    assert q(web.dsn, "SELECT count(*) FROM tg.campaign")[0][0] == before + 1


def test_post_from_another_origin_is_refused(fresh_web):
    web = fresh_web
    before = q(web.dsn, "SELECT count(*) FROM tg.campaign")[0][0]
    for origin, referer in (("https://evil.example", None), ("null", None), (None, None),
                            (None, "https://evil.example/campaigns"), (f"https://{HOST}.evil.example", None),
                            ("http://evil.example", f"https://{HOST}/campaigns"),
                            # the same host, another origin: the scheme or the effective port differs
                            (f"http://{HOST}", None), (f"http://{HOST}:443", None), (f"https://{HOST}:80", None),
                            (f"https://{HOST}:8443", None), (None, f"http://{HOST}/campaigns"),
                            (f"https://user@{HOST}", None), (f"ftp://{HOST}", None)):
        headers = {"Referer": referer} if referer else {}
        resp = web.post("/campaigns", campaign_form(), origin=origin, headers=headers)
        assert resp.status == 403 and "cross-site" in resp.text, (origin, referer)
    assert web.post("/campaigns/1/link", {"chat": str(A), "name": "x"}, origin="https://evil.example").status == 403
    assert q(web.dsn, "SELECT count(*) FROM tg.campaign")[0][0] == before
    assert not web.fake.calls_of("createChatInviteLink")
    # the own host: by Origin (any port spelling of the default), or by Referer when there is no Origin
    assert web.post("/campaigns", campaign_form(), origin=f"https://{HOST}:443").status == 303
    assert web.post("/campaigns", campaign_form(), origin=None,
                    headers={"Referer": f"https://{HOST}/campaigns"}).status == 303
    # a site the proxy serves over plain http (X-Forwarded-Proto: http): only http origins match
    plain = {"X-Forwarded-Proto": "http"}
    assert web.post("/campaigns", campaign_form(), origin=f"http://{HOST}", headers=plain).status == 303
    assert web.post("/campaigns", campaign_form(), origin=f"https://{HOST}", headers=plain).status == 403
    assert q(web.dsn, "SELECT count(*) FROM tg.campaign")[0][0] == before + 3


def test_link_page_shows_the_link_once_and_stores_only_its_digest(fresh_web, caplog):
    web = fresh_web
    web.fake.ok("createChatInviteLink", {"invite_link": SECRET_LINK, "name": "web-dec",
                                         "creator": {"id": 5000, "is_bot": True, "first_name": "bot"},
                                         "creates_join_request": False, "is_primary": False, "is_revoked": False})
    with caplog.at_level(logging.DEBUG):
        page = web.post("/campaigns/1/link", {"chat": str(A), "name": "web-dec"})
    assert page.status == 200, page.text
    assert page.text.count(SECRET_LINK) == 1 and "only time it is shown" in page.text
    assert page.headers["Cache-Control"] == "no-store"
    assert SECRET_LINK not in caplog.text and "Zq9Secret" not in caplog.text
    assert web.fake.calls_of("createChatInviteLink")[-1].params == {"chat_id": A, "name": "web-dec"}
    rows = q(web.dsn, "SELECT link_digest, campaign_id, made_by_bot, masked_link FROM tg.invite_link WHERE name = 'web-dec'")
    digest = hmac.new(bytes.fromhex(LINK_KEY), SECRET_LINK.encode(), hashlib.sha256).digest()
    assert rows == [(digest, 1, True, None)]
    with psycopg.connect(web.dsn) as c:  # no row of any table in tg or stats holds the link or a piece of it
        tables = c.execute("SELECT format('%I.%I', schemaname, relname) FROM pg_stat_user_tables "
                           "WHERE schemaname IN ('tg', 'stats')").fetchall()
        for (t,) in tables:
            hit = c.execute(f"SELECT count(*) FROM {t} x WHERE x::text LIKE '%%Zq9Secret%%'").fetchone()[0]
            assert hit == 0, t
    # the campaign page afterwards lists the link by name, never the link
    after = ok(web.get("/campaigns/1"))
    assert "web-dec" in after.text and SECRET_LINK not in after.text
    assert web.post("/campaigns/1/link", {"chat": str(A), "name": "x" * 33}).status == 400
    assert web.post("/campaigns/999/link", {"chat": str(A), "name": "n"}).status == 404


# ------------------------------------------------------------------------------------------------------
# Guards
# ------------------------------------------------------------------------------------------------------


def test_every_request_needs_the_proxy_token_before_any_query(pg, report_db):
    client, database, opened = make_client(pg, report_db)
    try:
        for path in ("/", "/overlap", "/user", "/healthz", "/static/style.css", "/nope", "/campaigns/1/entrants.csv"):
            for token in (None, "", "wrong", PROXY_TOKEN + "x", PROXY_TOKEN[:-1]):
                page = client.request("GET", path, params={"q": "1001"}, token=token)
                assert page.status == 403 and page.text == "forbidden\n", (path, token)
        assert client.request("POST", "/campaigns", data=campaign_form(), token=None,
                              headers={"Origin": f"https://{HOST}"}).status == 403
        assert opened.count == 0 and database.conn is None  # no connection, so no query
        assert ok(client.get("/static/style.css")).headers["Content-Type"].startswith("text/css")
        assert opened.count == 0
        health = client.get("/healthz")
        assert (health.status, health.text) == (200, "ok activation=act-web\n")
        assert opened.count == 1
        ok(client.get("/"))
        assert opened.count == 1  # one connection for every request
    finally:
        database.close()


def test_healthz_is_503_with_the_reason_when_the_database_fails(pg, report_db):
    cfg = make_config(pg, report_db)

    def refuse():
        raise psycopg.OperationalError("connection refused")

    app = WebApp(cfg, WebDb(refuse), PROXY_TOKEN.encode())
    page = Client(app).get("/healthz")
    assert page.status == 503 and page.text == "unhealthy: database: connection refused activation=act-web\n"
    assert Client(app).get("/").status == 503


def test_telegram_text_is_escaped_everywhere(fresh_web):
    web = fresh_web
    evil = '<script>alert("x")</script>&<b>'
    with psycopg.connect(web.dsn) as c:
        c.execute("UPDATE tg.chat SET title = %s WHERE chat_id = %s", (evil, A))
        c.execute("UPDATE tg.tg_user SET first_name = %s, username = 'u1001' WHERE user_id = 1001", (evil,))
        c.commit()
    escaped = "&lt;script&gt;alert(&#34;x&#34;)&lt;/script&gt;&amp;&lt;b&gt;"
    for page in (web.get("/", as_of=NOW_ARG), web.get("/overlap"), web.post("/user", {"q": "1001"}),
                 web.post("/user", {"q": "@u1001"}), web.get("/campaigns"), web.get("/campaigns/1", as_of=NOW_ARG),
                 web.get("/reports/unique", as_of=NOW_ARG), web.get("/reports/asof", chat=str(A), date="2026-11-07")):
        ok(page)
        assert "<script" not in page.text and escaped in page.text, page.text
    # the overview's chart (legend, hover titles, daily values) and ladder: A gained 1 over 24 h
    with psycopg.connect(web.dsn) as c:
        c.execute("UPDATE tg.chat SET username = %s WHERE chat_id = %s", ('u"<i>', A))
        c.commit()
    page = ok(web.get("/", as_of=NOW_ARG, window="24h"))
    svg = page.text.split('<svg class="plot"', 1)[1].split("</svg>", 1)[0]
    ladder = page.text.split('<table class="ladder">', 1)[1].split("</table>", 1)[0]
    legend = page.text.split('<ul class="legend">', 1)[1].split("</ul>", 1)[0]
    daily_values = page.text.split('<details class="daily">', 1)[1].split("</details>", 1)[0]
    for part in (svg, ladder, legend, daily_values):
        assert escaped in part and "&#34;&lt;i&gt;" in part and "<script" not in part and "<i>" not in part, part
    link = pair_link(ok(web.get("/overlap")), A, B)
    page = ok(web.get("/overlap/pair", **link))
    assert "<script" not in page.text and escaped in page.text
    bad = web.post("/user", {"q": "<script>"})
    assert "<script>" not in bad.text and "&lt;script&gt;" in bad.text


def test_methods_and_unknown_pages(web):
    assert web.request("POST", "/", headers={"Origin": f"https://{HOST}"}).status == 405
    assert web.get("/nope").status == 404
    assert web.get("/static/../app.py").status == 404
    assert web.request("HEAD", "/reports").body == b""


# ------------------------------------------------------------------------------------------------------
# Inside `tgaud serve`
# ------------------------------------------------------------------------------------------------------


def http(port: int, path: str, token: str | None = PROXY_TOKEN) -> tuple[int | None, str]:
    import urllib.error
    import urllib.request

    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", headers={"Host": HOST})
    if token is not None:
        req.add_header("X-Tgaud-Proxy-Token", token)
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except OSError:
        return None, ""


def test_serve_starts_the_web_ui_on_its_own_listener_with_one_more_connection(pg, migrated_dsn, fake, serves, tmp_path):
    from test_serve import free_port, start

    port = free_port()
    s = start(serves, pg, migrated_dsn, fake, mode="poll", tmp_path=tmp_path,
              TGAUD_WEB_LISTEN=f"127.0.0.1:{port}", TGAUD_WEB_PROXY_TOKEN=PROXY_TOKEN)
    s.wait_for(lambda: s.health()[0] == 200, what="/health 200")
    s.wait_for(lambda: http(port, "/healthz")[0] == 200, what="/healthz 200")
    assert http(port, "/healthz") == (200, "ok activation=act-test\n")
    assert http(port, "/healthz", token=None) == (403, "forbidden\n")
    assert http(port, "/", token="wrong") == (403, "forbidden\n")
    status, body = http(port, "/")
    assert status == 200 and "Overview" in body
    assert s.health()[0] == 200 and "tgaud_poll_last_success" in s.metrics()  # the metrics port needs no token
    name = psycopg.conninfo.conninfo_to_dict(migrated_dsn)["dbname"]
    with psycopg.connect(migrated_dsn, autocommit=True) as c:
        apps = sorted(r[0] for r in c.execute(
            "SELECT application_name FROM pg_stat_activity WHERE datname = %s AND backend_type = 'client backend' "
            "AND pid <> pg_backend_pid()", (name,)))
    assert apps == ["tgaud-batch", "tgaud-ingest", "tgaud-web", "tgaud-worker"]  # the contract's 4
    code, took = s.sigterm_and_time()
    assert code == 0 and took < 10, s.text()
    assert http(port, "/healthz")[0] is None


def test_serve_without_the_proxy_token_refuses_to_start_the_web_ui(pg, migrated_dsn, fake, serves, tmp_path):
    from test_serve import free_port, start

    s = start(serves, pg, migrated_dsn, fake, mode="poll", tmp_path=tmp_path, TGAUD_WEB_LISTEN=f"127.0.0.1:{free_port()}")
    assert s.proc.wait(20) == 2
    assert "TGAUD_WEB_PROXY_TOKEN is required" in s.text()


def test_every_page_renders_on_an_empty_database(pg, migrated_dsn):
    client, database, _ = make_client(pg, migrated_dsn)
    try:
        for path, params in (("/", {}), ("/", {"span": "all", "window": "30d"}),
                             ("/", {"from": "2026-01-01", "to": "2026-12-31"}), ("/overlap", {}), ("/user", {}),
                             ("/campaigns", {}),
                             ("/reports", {}), ("/reports/coverage", {}), ("/reports/asof", {}),
                             *((f"/reports/{s.name}", {}) for s in pages.reports.PLAIN)):
            page = client.get(path, **params)
            assert page.status == 200, (path, page.text)
        assert client.get("/overlap/pair", a="1", b="2", gen="1").status == 400
        assert client.get("/campaigns/1").status == 404
        # no tracked chat: the Daily change block still shows its form and its note, without a table
        page = ok(client.get("/", **{"from": "2026-01-01", "to": "2026-12-31"}))
        assert "No tracked chat yet" in page.text and '<h2 id="daily-h">Daily change</h2>' in page.text
        assert 'action="/#daily"' in page.text and 'name="from"' in page.text and 'name="to"' in page.text
        assert "no daily change to show" in page.text and "Net change" not in page.text
    finally:
        database.close()


# ------------------------------------------------------------------------------------------------------
# Review round 1
# ------------------------------------------------------------------------------------------------------


def urls(page: Page) -> list[str]:
    return [html.unescape(u) for u in re.findall(r'(?:href|action)="([^"]*)"', page.text)]


def test_no_user_id_ever_goes_into_a_url(web, monkeypatch):
    """Proxy logs and Referers keep URLs: a person is looked up by POST, a link to a person is a POST form, the pair
    list pages by position, the entrant CSV is a POST."""
    monkeypatch.setattr(pages, "PAGE_SIZE", 2)
    with web.app.db.read() as conn:
        users = {str(r[0]) for r in conn.execute("SELECT user_id FROM tg.tg_user")}
    assert users and min(int(u) for u in users) > 100  # no clash with campaign ids, page numbers, generations
    overlap = ok(web.get("/overlap", chat=[str(c) for c in AD]))
    link = pair_link(overlap, A, B)
    shown = [ok(web.get("/", as_of=NOW_ARG)), overlap, ok(web.get("/campaigns")), ok(web.get("/campaigns/1", as_of=NOW_ARG)),
             ok(web.post("/user", {"q": "1001"})), ok(web.post("/user", {"q": "1019", "as_of": NOW_ARG})),
             ok(web.get("/reports/asof", chat=str(B), date="2026-11-07", mode="list", as_of=NOW_ARG)),
             ok(web.get("/reports/coverage", as_of=NOW_ARG))]
    for side in pages.SIDES:
        first = ok(web.get("/overlap/pair", **link, side=side))
        shown.append(first)
        for href in urls(first):
            if href.startswith("/overlap/pair?") and "page=" in href:
                shown.append(ok(follow(web, href)))
    for spec in pages.reports.PLAIN:
        shown.append(ok(web.get(f"/reports/{spec.name}", as_of=NOW_ARG, since="2026-08-01", burst_users="2")))
    found = [(u, n) for page in shown for u in urls(page) for n in re.findall(r"\d+", u) if n in users]
    assert not found, found
    assert any('action="/user"' in p.text for p in shown)  # people are still one click away
    assert 'action="/campaigns/1/entrants.csv"' in shown[3].text
    for path, params in (("/user", {"q": "1001"}), ("/user", {"q": "@user1001"}), ("/user", {"as_of": NOW_ARG})):
        refused = web.get(path, **params)
        assert refused.status == 400 and "1001" not in refused.text, refused.text
    assert ok(web.get("/user")).text.count('method="post" action="/user"') == 1
    assert web.get("/campaigns/1/entrants.csv").status == 405


def test_report_pages_reach_every_row_and_keep_scope_and_as_of(web, monkeypatch):
    monkeypatch.setattr(pages, "REPORT_PAGE", 3)
    with web.app.db.read() as conn:
        want = [str(r["user_id"]) for r in sql.run(conn, "16b", as_of=NOW_ARG, chat=B, day="2026-11-07").dicts()]
    assert len(want) == 7
    page = ok(web.get("/reports/asof", chat=str(B), date="2026-11-07", mode="list"))  # as_of: now, then frozen
    got, seen = [], 0
    while True:
        rows = page.table_with("user_id")
        got += [r["user_id"] for r in rows]
        seen += 1
        nxt = [u for u in urls(page) if "offset=" in u and "Next page" in page.text]
        nxt = [u for u in nxt if f"offset={len(got)}" in u]
        if not nxt:
            break
        query = dict(parse_qsl(nxt[0].partition("?")[2]))
        assert query["chat"] == str(B) and query["mode"] == "list" and query["date"] == "2026-11-07"
        assert dt.datetime.fromisoformat(query["as_of"]) > NOW  # the first page's now, frozen for the next ones
        page = ok(follow(web, nxt[0]))
    assert seen == 3 and got == want
    assert "rows 7–7" in page.text and "Previous page" in page.text
    # a plain report the same way, with its scope
    page = ok(web.get("/reports/sources", chat=str(A), since="2026-08-01", as_of=NOW_ARG))
    nxt = [u for u in urls(page) if "offset=3" in u]
    assert nxt and f"chat={A}" in nxt[0].replace("%2D", "-") and "since=2026-08-01" in nxt[0]
    assert len(ok(follow(web, nxt[0])).table_with("join_route")) == 3
    assert web.get("/reports/sources", offset="-1").status == 400


def test_the_past_date_matrix_is_an_asof_mode(web):
    page = ok(web.get("/reports/asof", mode="matrix", date="2026-11-07", among=[str(c) for c in AD], as_of=NOW_ARG))
    rows = page.table_with("shared")
    cell = {frozenset((r["chat_a"].split()[-1], r["chat_b"].split()[-1])): r["shared"] for r in rows}  # one row per pair
    assert len(rows) == 10
    a, b, c, d = (str(x) for x in AD)

    def at(x, y):
        return cell[frozenset((x, y))]

    assert [at(a, a), at(b, b), at(c, c), at(d, d)] == ["11", "6", "5", "4"]
    assert [at(a, b), at(a, c), at(b, c), at(a, d), at(b, d), at(c, d)] == ["4", "2", "3", "1", "1", "1"]
    assert "Chats in scope" in page.text and "2026-11-07 00:00:00 UTC" in page.text


def test_a_link_form_for_an_untracked_chat_answers_without_waiting(fresh_web):
    web = fresh_web
    web.db._lock_wait = 2.0  # a second lock on the same thread would wait this long, then 503
    with psycopg.connect(web.dsn) as c:
        c.execute("UPDATE tg.chat SET tracked = false WHERE chat_id = %s", (C,))
        c.commit()
    import time

    started = time.monotonic()
    page = web.post("/campaigns/1/link", {"chat": str(C), "name": "late"})
    assert page.status == 400 and "pick a tracked chat" in page.text, page.text
    assert time.monotonic() - started < 1.5
    assert not web.fake.calls_of("createChatInviteLink")


def made_link(web, link: str) -> None:
    web.fake.ok("createChatInviteLink", {"invite_link": link, "name": "web-x",
                                         "creator": {"id": 5000, "is_bot": True, "first_name": "bot"},
                                         "creates_join_request": False, "is_primary": False, "is_revoked": False})


def test_the_made_link_is_shown_whatever_fails_after_telegram_made_it(fresh_web, monkeypatch):
    web = fresh_web

    def broken(*args, **kwargs):
        raise psycopg.errors.QueryCanceled("canceling statement due to statement timeout")

    # a report after the link is not needed: the page is built from the POST
    monkeypatch.setattr(pages.campaigns_cmd, "campaign_report", broken)
    made_link(web, SECRET_LINK + "1")
    page = web.post("/campaigns/1/link", {"chat": str(A), "name": "web-x"})
    assert page.status == 200 and page.text.count(SECRET_LINK + "1") == 1 and "only time it is shown" in page.text
    monkeypatch.undo()
    # storing fails: the link is still shown, with the failure
    monkeypatch.setattr(pages.campaigns_cmd, "insert_link", broken)
    made_link(web, SECRET_LINK + "2")
    page = web.post("/campaigns/1/link", {"chat": str(A), "name": "web-x"})
    assert page.status == 500 and page.text.count(SECRET_LINK + "2") == 1 and "could not be stored" in page.text
    # the connection is busy: the same
    monkeypatch.undo()
    made_link(web, SECRET_LINK + "3")
    real_write = web.db.write

    def busy():
        raise pages.HttpError(503, "the database connection is busy with another request; try again")

    monkeypatch.setattr(web.db, "write", busy)
    page = web.post("/campaigns/1/link", {"chat": str(A), "name": "web-x"})
    assert page.status == 500 and page.text.count(SECRET_LINK + "3") == 1 and "busy" in page.text
    monkeypatch.setattr(web.db, "write", real_write)
    assert q(web.dsn, "SELECT count(*) FROM tg.invite_link WHERE name = 'web-x'") == [(1,)]


# ------------------------------------------------------------------------------------------------------
# The listener
# ------------------------------------------------------------------------------------------------------


@pytest.fixture
def listener(pg, report_db):
    import dataclasses

    from tgaud import web as web_pkg

    cfg = make_config(pg, report_db)
    cfg = dataclasses.replace(cfg, web_listen=config.Listen("127.0.0.1", 0))

    def start(patch=None):
        for (obj, name), value in (patch or {}).items():
            setattr(obj, name, value)
        server = web_pkg.WebServer(cfg, cfg.web_proxy_token, lambda: psycopg.connect(cfg.dsn("web"), autocommit=False))
        servers.append(server.start())
        return server

    servers: list = []
    yield start
    for s in servers:
        s.close()


def raw(port: int, method: str, path: str, body: bytes = b"", headers: dict[str, str] | None = None) -> tuple[int, bytes]:
    import http.client

    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    hdrs = {"X-Tgaud-Proxy-Token": PROXY_TOKEN, "Host": f"127.0.0.1:{port}", **(headers or {})}
    if body:
        hdrs["Content-Type"] = "application/x-www-form-urlencoded"
    conn.request(method, path, body=body, headers=hdrs)
    r = conn.getresponse()
    out = (r.status, r.read())
    conn.close()
    return out


def test_access_logs_carry_no_query_and_no_user_value(listener, caplog):
    server = listener()
    port = server.port
    with caplog.at_level(logging.DEBUG, logger="tgaud.web"):
        status, body = raw(port, "POST", "/user", b"q=1001", {"Origin": f"http://127.0.0.1:{port}"})
        assert status == 200 and b"In now: 4 chats" in body
        assert raw(port, "GET", "/user?q=1001")[0] == 400
        assert raw(port, "GET", "/reports/asof?chat=-1001000000002&date=2026-11-07&mode=list&as_of=x1001")[0] == 400
        import socket

        with socket.create_connection(("127.0.0.1", port)) as s:  # a malformed request line with a user value
            s.sendall(b"GET /user?q=1001 BOGUS/9\r\n\r\n")
            s.recv(1000)
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "web http: POST /user 200" in text and "web http: GET /user 400" in text
    assert "1001" not in text and "q=" not in text, text


def test_connections_are_bounded_and_an_idle_one_is_dropped_at_the_deadline(listener):
    import socket
    import time

    from tgaud import web as web_pkg

    server = listener({(web_pkg._Server, "max_handlers"): 2, (web_pkg._Handler, "read_deadline"): 1.0})
    port = server.port
    try:
        idle = [socket.create_connection(("127.0.0.1", port)) for _ in range(2)]  # hold both handler slots
        time.sleep(0.2)
        started = time.monotonic()
        status, body = raw(port, "GET", "/healthz")
        assert (status, body) == (503, b"busy\n") and time.monotonic() - started < 1.0
        for s in idle:  # nothing sent: the handler gives up at the deadline and closes the connection
            s.settimeout(5)
            assert s.recv(100) == b""
        time.sleep(0.2)
        assert raw(port, "GET", "/healthz")[0] == 200
        slow = socket.create_connection(("127.0.0.1", port))  # a request trickled slower than the deadline
        slow.settimeout(5)
        slow.sendall(b"GET /healthz HTTP/1.0\r\n")
        time.sleep(0.6)
        slow.sendall(b"X-A: 1\r\n")
        time.sleep(0.6)
        try:
            slow.sendall(b"\r\n")
            assert slow.recv(100) == b""
        except OSError:
            pass  # reset by the server: also a refusal
        for s in (*idle, slow):
            s.close()
    finally:
        web_pkg._Server.max_handlers = web_pkg.MAX_HANDLERS
        web_pkg._Handler.read_deadline = web_pkg.READ_DEADLINE


# ------------------------------------------------------------------------------------------------------
# Review round 2
# ------------------------------------------------------------------------------------------------------


def test_pager_links_keep_only_the_reports_inputs(web, monkeypatch):
    monkeypatch.setattr(pages, "REPORT_PAGE", 3)
    page = ok(web.get("/reports/asof", chat=str(B), date="2026-11-07", mode="list", as_of=NOW_ARG, q="1001",
                      user="@user1001", among=str(A)))
    links = [u for u in urls(page) if "offset=" in u]
    assert links
    for u in links:
        query = dict(parse_qsl(u.partition("?")[2]))
        assert set(query) <= {"chat", "date", "mode", "among", "as_of", "offset"}, u
        assert "1001" not in u.replace(str(B), "").replace(str(A), "")
    page = ok(web.get("/reports/sources", chat=str(A), since="2026-08-01", as_of=NOW_ARG, q="1001"))
    links = [u for u in urls(page) if "offset=" in u]
    assert links and all(set(dict(parse_qsl(u.partition("?")[2]))) <= {"chat", "since", "as_of", "offset"} for u in links)


def test_pager_links_carry_only_the_values_the_report_read(web, monkeypatch):
    """The review's case: a second value of a scalar input (here a date holding a user id) is ignored by the
    report and must not travel into the Next/Previous links; every value of a chat list stays."""
    monkeypatch.setattr(pages, "REPORT_PAGE", 3)
    page = ok(web.request("GET", "/reports/asof", params=[
        ("chat", str(B)), ("chat", "1001"), ("date", "2026-11-07"), ("date", "1001"), ("mode", "list"),
        ("as_of", NOW_ARG), ("among", str(A)), ("among", str(B))]))
    links = [u for u in urls(page) if "offset=" in u]
    assert links
    for u in links:
        pairs = parse_qsl(u.partition("?")[2])
        assert [v for k, v in pairs if k == "chat"] == [str(B)], u  # the as-of page reads one chat
        assert [v for k, v in pairs if k == "date"] == ["2026-11-07"], u
        assert [v for k, v in pairs if k == "among"] == [str(A), str(B)], u
        assert "1001" not in u.replace(str(B), "").replace(str(A), "")


PAGED = [(s.block, {"scope": AD, "since": "2026-08-01", "burst_users": 2} | ({"raid_min_joins": 5} if s.block == "13" else {}))
         for s in pages.reports.PLAIN if s.block not in ("13",)] + [
    ("13", {"raid_min_joins": 5}), ("16a", {"chat": A, "day": "2026-11-07"}), ("16b", {"chat": B, "day": "2026-11-07"}),
    ("16b", {"chat": A, "day": "2026-11-07"}), ("16c", {"scope": AD, "day": "2026-11-07"}),
    ("16d", {"scope": AD, "day": "2026-11-07"})]


@pytest.mark.parametrize("block,params", PAGED, ids=[f"{b}-{i}" for i, (b, _) in enumerate(PAGED)])
def test_pages_of_every_paged_block_are_its_unpaged_rows(web, block, params):
    params = {k: v for k, v in params.items() if k in sql.load().defaults}
    with web.app.db.read() as conn:
        whole = sql.run(conn, block, as_of=NOW_ARG, **params).rows
        pieces, offset = [], 0
        while True:
            page = sql.run_page(conn, block, offset=offset, limit=2, as_of=NOW_ARG, **params).rows
            pieces += page
            if len(page) < 2:
                break
            offset += 2
    assert pieces == whole


def test_posts_in_the_same_second_page_without_loss(fresh_web, monkeypatch):
    web = fresh_web
    monkeypatch.setattr(pages, "REPORT_PAGE", 2)
    with psycopg.connect(web.dsn) as c:  # 9 posts of channel D, 3 in each second: ties at the page boundaries
        for n in range(9):
            c.execute("INSERT INTO tg.post (chat_id, message_id, posted_at, kind) VALUES (%s, %s, %s, 'text')",
                      (D, 9000 - n, ts(f"2026-11-1{n // 3}T10:00:00")))
        c.commit()
    with web.db.read() as conn:
        whole = sql.run(conn, "15", as_of=NOW_ARG, scope=[D], since="2026-08-01")
    ids = [str(r[whole.columns.index("message_id")]) for r in whole.rows]
    assert len(ids) == len(set(ids)) >= 9
    page = ok(web.get("/reports/post-leaves", chat=str(D), since="2026-08-01", as_of=NOW_ARG))
    got = []
    while True:
        got += [r["message_id"] for r in page.table_with("message_id")]
        nxt = [u for u in urls(page) if f"offset={len(got)}" in u]
        if not nxt:
            break
        page = ok(follow(web, nxt[0]))
    assert got == ids


def test_the_latest_publication_is_the_highest_run_even_when_the_clock_stepped_back(fresh_web):
    web = fresh_web
    link = pair_link(ok(web.get("/overlap", chat=[str(A), str(B)])), A, B)
    with psycopg.connect(web.dsn) as c:
        c.execute("UPDATE stats.rollup_run SET finished_at = now() + interval '1 day' WHERE rollup_run_id = %s",
                  (int(link["gen"]),))  # the old run "finished" later than the next one will
        b = Builder(c)
        b.stay(A, 8803, ts("2026-11-20T10:00:00"), update_id=880500)
        b.stay(B, 8803, ts("2026-11-20T10:05:00"), update_id=880600)
        c.commit()
        audience.refresh(c, NOW)
    stale = web.get("/overlap/pair", **link)
    assert stale.status == 409 and "8803" not in stale.text
    fresh = pair_link(ok(web.get("/overlap", chat=[str(A), str(B)])), A, B)
    assert int(fresh["gen"]) > int(link["gen"])
    assert "in both <b>5</b>" in ok(web.get("/overlap/pair", **fresh)).text


def trickle(port: int, head: bytes, chunks: list[bytes], every: float, limit: float) -> tuple[float | None, bytes]:
    """Send `head`, then a chunk every `every` seconds; returns when the server closed the connection (seconds
    after the start, None if it stayed open for `limit` s) and what it sent back."""
    import socket
    import time

    s = socket.create_connection(("127.0.0.1", port))
    started = time.monotonic()
    got = b""
    try:
        s.sendall(head)
        pending = list(chunks)
        while time.monotonic() - started < limit:
            s.settimeout(every)
            try:
                data = s.recv(4096)
                if not data:
                    return time.monotonic() - started, got
                got += data
            except TimeoutError:
                pass
            except OSError:
                return time.monotonic() - started, got
            if pending:
                try:
                    s.sendall(pending.pop(0))
                except OSError:
                    return time.monotonic() - started, got
        return None, got
    finally:
        s.close()


def test_a_request_trickled_in_chunks_ends_at_its_deadline(listener):
    from tgaud import web as web_pkg

    server = listener({(web_pkg._Handler, "read_deadline"): 1.0})
    port = server.port
    try:
        # a body that is still incomplete at the deadline, sent in many small chunks: never reaches the app
        head = (f"POST /user HTTP/1.0\r\nHost: 127.0.0.1:{port}\r\nX-Tgaud-Proxy-Token: {PROXY_TOKEN}\r\n"
                f"Origin: http://127.0.0.1:{port}\r\nContent-Type: application/x-www-form-urlencoded\r\n"
                "Content-Length: 200\r\n\r\n").encode()
        closed, got = trickle(port, head, [b"q=1001&x=" + b"a" * 5] * 20, 0.15, 4.0)
        assert closed is not None and closed < 1.6 and got == b"", (closed, got)
        # one request line trickled without its end
        closed, got = trickle(port, b"GET /hea", [b"l", b"t", b"h", b"z", b" ", b"H"] * 4, 0.15, 4.0)
        assert closed is not None and closed < 1.6 and got == b"", (closed, got)
        # the slots are free again and a whole request is answered
        assert raw(port, "GET", "/healthz")[0] == 200
    finally:
        web_pkg._Handler.read_deadline = web_pkg.READ_DEADLINE


# ------------------------------------------------------------------------------------------------------
# The overview's subscribers chart and movers ladder (tgaud.web.subscribers)
# ------------------------------------------------------------------------------------------------------

MV = -1008000000000  # the chats of the movers dataset
MV_AS_OF = "2026-11-23T12:00:00+00:00"
GAINS = [("Gain 13", 130), ("Gain 12", 120), ("Gain 11", 110), ("Gain 10", 100), ("Gain 09", 90), ("Tie b", 80),
         ("Tie a", 80), ("Same", 70), ("Same", 70), ("Gain 05", 60), ("Gain 04", 50), ("Gain 03", 40), ("Gain 02", 30)]
LOSSES = [(f"Loss {k:02d}", -10 * k) for k in range(12, 0, -1)]


def add_chat(c, chat_id: int, title: str, username: str | None = None, tracked: bool = True) -> int:
    c.execute("INSERT INTO tg.chat (chat_id, chat_type, title, username, tracked, bot_status) "
              "VALUES (%s, 'channel', %s, %s, %s, 'administrator')", (chat_id, title, username, tracked))
    return chat_id


def add_samples(c, chat_id: int, *points) -> None:
    """(time, reported) or (time, reported, net_events); net_events None = a pending sample."""
    for p in points:
        c.execute("INSERT INTO tg.count_sample (chat_id, sampled_at, reported, known_open, net_events) "
                  "VALUES (%s, %s, %s, 0, %s)", (chat_id, p[0], p[1], p[2] if len(p) > 2 else 0))


def mover_chats() -> list[dict]:
    """The ranked chats: base (7 d before) 1000 + 37 i, a sample 30 d before (base - 5 i), one a day before
    (cur - i: every chat gains i over 24 h) and the current one (base + change)."""
    out = []
    for i, (title, change) in enumerate(GAINS + LOSSES, start=1):
        base = 1000 + 37 * i
        cur = base + change
        out.append({"id": MV - i, "title": title, "base": base, "cur": cur, "change": change, "d24": i,
                    "d30": change + 5 * i})
    return out


@pytest.fixture(scope="module")
def movers_dsn(pg) -> str:
    dsn = pg.make_db(migrated=True)
    with psycopg.connect(dsn) as c:
        for m in mover_chats():
            add_chat(c, m["id"], m["title"], "g13" if m["title"] == "Gain 13" else None)
            add_samples(c, m["id"], ("2026-10-20 12:00+00", m["base"] - 5 * (MV - m["id"])),
                        ("2026-11-16 12:00+00", m["base"]), ("2026-11-22 12:00+00", m["cur"] - m["d24"]),
                        ("2026-11-23 12:00+00", m["cur"]))
        add_chat(c, MV - 100, "Flat", "flat_chat")
        add_samples(c, MV - 100, ("2026-10-20 12:00+00", 5000), ("2026-11-16 12:00+00", 5000),
                    ("2026-11-23 11:00+00", 5000))
        add_chat(c, MV - 101, "Old")  # its one sample predates every span: carried forward
        add_samples(c, MV - 101, ("2026-09-01 12:00+00", 3000))
        add_chat(c, MV - 102, "Young", "young")  # starts mid-span, after the 7 d base: not ranked over 7 d
        add_samples(c, MV - 102, ("2026-11-20 12:00+00", 2500), ("2026-11-23 11:00+00", 2600),
                    ("2026-11-23 13:00+00", 1))  # after as_of
        add_chat(c, MV - 103, "Silent")  # no sample at all
        add_chat(c, MV - 104, "Outsider", tracked=False)
        add_samples(c, MV - 104, ("2026-11-16 12:00+00", 10), ("2026-11-23 11:00+00", 90000))
        # after as_of: would make Loss 12 the biggest chat and the biggest gainer
        add_samples(c, MV - 14, ("2026-11-23 12:05+00", 999999))
        c.execute("ANALYZE")
    return dsn


@pytest.fixture(scope="module")
def movers(pg, movers_dsn):
    client, database, _ = make_client(pg, movers_dsn)
    yield client
    database.close()


def plain(text: str) -> str:
    """A cell as the page shows it, with ASCII spaces and minus: '−1 204' -> '-1 204'."""
    return " ".join(text.replace("−", "-").split())


def ladder_of(page: Page) -> list[list[str]]:
    return [[plain(c) for c in r] for r in next(t for t in page.tables() if t and t[0][0].startswith("LOST"))]


def ladder_sides(page: Page) -> tuple[list[list[str]], list[str], list[list[str]]]:
    """(losers top to bottom, the spread row, gainers top to bottom), each row [change, %, '', chat]."""
    rows = ladder_of(page)
    assert rows[0][0].startswith("LOST") and rows[-1][0].startswith("GROWN"), rows
    mid = next(i for i, r in enumerate(rows) if r[0].startswith(("total", "no chat to compare")))
    return rows[1:mid], rows[mid], rows[mid + 1:-1]


def legend_of(page: Page) -> dict[str, tuple[str, int | None]]:
    """The legend: band class and value by label ('Gain 13 @u13', 'Other (21 chats)')."""
    block = page.text.split('<ul class="legend">', 1)[1].split("</ul>", 1)[0]
    out = {}
    for css, body in re.findall(r'<li class="(b\d|bo)">(.*?)</li>', block, re.S):
        who = re.search(r'<span class="who">(.*?)</span>\s*<span class="val">', body, re.S).group(1)
        val = re.search(r'<span class="val">(.*?)</span>', body).group(1)
        out[plain(html.unescape(re.sub(r"<[^>]+>", "", who)))] = (css, int(plain(val).replace(" ", "")))
    return out


def daily(page: Page) -> list[dict[str, str]]:
    return [{k: plain(v) for k, v in r.items()} for r in page.table_with("Total")]


def number(text: str) -> int:
    return int(plain(text).replace(" ", ""))


def pct(change: int, base: int) -> str:
    from decimal import ROUND_HALF_UP, Decimal

    p = (Decimal(change) * 100 / Decimal(base)).quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)
    return f"{'+' if change > 0 else '-'}{abs(p)} %"


def test_the_ladder_shows_the_top_ten_each_way_with_the_spread(movers):
    page = ok(movers.get("/", as_of=MV_AS_OF))
    losers, spread, gainers = ladder_sides(page)
    by = {m["title"]: m for m in mover_chats()}
    # biggest loss on the very top, Loss 03 the 10th; Loss 02 and Loss 01 cut
    assert [r[3] for r in losers] == [f"Loss {k:02d}" for k in range(12, 2, -1)]
    assert [r[0] for r in losers] == [f"-{10 * k}" for k in range(12, 2, -1)]
    assert losers[0][1] == pct(-120, by["Loss 12"]["base"])
    # biggest gain on the very bottom; ties by title (Tie a before Tie b), then chat id (the two "Same")
    assert [r[3] for r in gainers] == ["Gain 05", "Same", "Same", "Tie b", "Tie a", "Gain 09", "Gain 10", "Gain 11",
                                       "Gain 12", "Gain 13 @g13"]
    assert [r[0] for r in gainers] == ["+60", "+70", "+70", "+80", "+80", "+90", "+100", "+110", "+120", "+130"]
    assert gainers[-1][1] == pct(130, by["Gain 13"]["base"])
    same = re.findall(r'<a href="/reports/growth\?chat=(-?\d+)" title="Same">', page.text.split('class="ladder"')[1])
    assert same == [str(MV - 8), str(MV - 9)]  # the higher-ranked "Same" (lower chat id) sits farther from the spread
    # the spread: every chat with a base (Flat and Old unchanged), not only the 20 shown
    ranked = mover_chats()
    total = sum(m["change"] for m in ranked)
    bases = sum(m["base"] for m in ranked) + 5000 + 3000
    assert spread == [f"total +{total} ({pct(total, bases)})"]
    # Young (no sample 7 d before) and Silent (none at all) are left out, and said so; the untracked chat is nowhere
    assert "2 tracked chats have no count sample from 7d before the as-of time and are not ranked" in plain(page.text)
    assert "Young" not in [r[3] for r in losers + gainers] and "Outsider" not in page.text
    # one bar scale for both sides: the biggest change (130) is the full bar, Loss 12 (-120) 120/130 of it
    widths = [float(w) for w in re.findall(r'<td class="bar"><svg[^>]*><rect width="([0-9.]+)"', page.text)]
    assert widths[0] == pytest.approx(100 * 120 / 130, abs=0.1) and widths[-1] == 100.0


def test_the_ladder_window_switches_and_its_links(movers):
    by = {m["title"]: m for m in mover_chats()}
    day = ok(movers.get("/", as_of=MV_AS_OF, window="24h", span="all"))
    losers, spread, gainers = ladder_sides(day)
    assert losers == [["No chat lost subscribers over 24h."]]
    # every chat gained i over 24 h; Young is ranked now (2500 -> 2600) and is the biggest
    assert gainers[-1][:1] + gainers[-1][3:] == ["+100", "Young @young"]
    assert gainers[-2][0] == f"+{by['Loss 01']['d24']}"
    month = ok(movers.get("/", as_of=MV_AS_OF, window="30d"))
    losers, _, gainers = ladder_sides(month)
    assert gainers[-1][0] == "+135" and gainers[-1][3] == "Gain 13 @g13"  # 130 + 5 x 1 over 30 d
    assert ladder_of(month)[0] == ["LOST (30d)"]
    # the window links keep span and as_of; the span links keep window and as_of; the current one is marked
    links = {u: parse_qsl(u.split("?", 1)[1].split("#")[0]) for u in urls(day) if u.startswith("/?")}
    window_links = sorted(dict(q)["window"] for u, q in links.items() if u.endswith("#movers"))
    span_links = sorted(dict(q)["span"] for u, q in links.items() if u.endswith("#subscribers"))
    assert window_links == ["24h", "30d", "7d"] and span_links == ["30d", "90d", "all"]
    for u, q in links.items():
        if u.endswith("#movers"):
            assert dict(q)["span"] == "all" and dict(q)["as_of"] == MV_AS_OF, u
        if u.endswith("#subscribers"):
            assert dict(q)["window"] == "24h" and dict(q)["as_of"] == MV_AS_OF, u
    assert re.search(r'#movers" aria-current="true">24h<', day.text)
    assert re.search(r'#subscribers" aria-current="true">all<', day.text)
    # no as_of in the request: none in the links either
    live = ok(movers.get("/"))
    assert not any("as_of" in u for u in urls(live) if u.startswith("/?"))
    # an unknown choice is a 400, like the page's other bad parameters
    for bad in ({"window": "1w"}, {"span": "365d"}, {"window": "7D"}):
        page = movers.get("/", **bad)
        assert page.status == 400 and "must be one of" in page.text, bad


def test_the_chart_stacks_every_tracked_chat_with_stable_colors(movers):
    page = ok(movers.get("/", as_of=MV_AS_OF, span="30d"))
    days = daily(page)
    assert len(days) == 30 and days[0]["Day"] == "2026-11-23" and days[-1]["Day"] == "2026-10-25"
    assert page.text.count('class="hit"') == 30
    # the 7 largest at as_of have their own color, in that order; Loss 12's 999 999 after as_of doesn't count
    sizes = [(m["cur"], m["title"], m["id"]) for m in mover_chats()] + [(5000, "Flat", MV - 100),
                                                                       (3000, "Old", MV - 101),
                                                                       (2600, "Young", MV - 102)]
    top = sorted(sizes, key=lambda s: (-s[0], s[1], s[2]))[:7]
    legend = legend_of(page)
    assert [css for css, _ in legend.values()] == ["b1", "b2", "b3", "b4", "b5", "b6", "b7", "bo"]
    names = list(legend)
    assert names[:3] == ["Flat @flat_chat", "Old", "Young @young"]
    assert [n.split(" @")[0] for n in names[:7]] == [t[1] for t in top]
    others = len(sizes) - 7
    assert names[7] == f"Other ({others} chats)"
    # the legend's values are the last day, and equal to the table's Reported
    table = {r["Chat"].split(" -100")[0]: r for r in page.table_with("Coverage")}
    for name, (_, value) in legend.items():
        if not name.startswith("Other"):
            assert value == int(table[name.split(" @")[0]]["Reported"]), name
    assert number(days[0]["Total"]) == sum(s[0] for s in sizes)
    # carried forward: Old's one sample (2026-09-01) on every day; Young from its first day
    assert {r["Old"] for r in days} == {"3 000"}
    young = {r["Day"]: number(r["Young @young"]) for r in days}
    assert young["2026-11-19"] == 0 and young["2026-11-20"] == 2500 and young["2026-11-23"] == 2600
    # a hover title per day: the date, the total, every band
    last = re.findall(r"<title>(.*?)</title>", page.text, re.S)[-1]
    assert plain(last).startswith(f"2026-11-23 · total {grouped_plain(sum(s[0] for s in sizes))}")
    assert f"Other ({others} chats): " in last and "Flat @flat_chat: 5" in plain(last)
    # color follows the chat, not the span shown
    for span in ("90d", "all"):
        again = legend_of(ok(movers.get("/", as_of=MV_AS_OF, span=span)))
        assert {n: css for n, (css, _) in again.items()} == {n: css for n, (css, _) in legend.items()}, span
    # all: from the first sample of any tracked chat (Old's, 2026-09-01)
    assert daily(ok(movers.get("/", as_of=MV_AS_OF, span="all")))[-1]["Day"] == "2026-09-01"
    # server-side SVG and CSS classes only: the CSP allows no inline style
    assert ' style="' not in page.text and "<style" not in page.text and "<script" not in page.text


def grouped_plain(n: int) -> str:
    return f"{n:,}".replace(",", " ")


def test_a_far_future_as_of_ends_the_chart_today_and_answers_quickly(movers, movers_dsn):
    import time

    started = time.monotonic()
    page = ok(movers.get("/", as_of="9999-01-01", span="all"))
    took = time.monotonic() - started
    today = q(movers_dsn, "SELECT (now() AT TIME ZONE 'UTC')::date")[0][0]
    days = daily(page)
    assert days[0]["Day"] == today.isoformat() and days[-1]["Day"] == "2026-09-01"
    assert took < 2, took
    # the ladder reads as_of as given: 7 d before 9999-01-01 every chat is flat
    losers, spread, gainers = ladder_sides(page)
    assert losers == [["No chat lost subscribers over 7d."]] and spread[0].startswith("total 0")


def one_db(pg, build) -> tuple[Client, WebDb]:
    dsn = pg.make_db(migrated=True)
    with psycopg.connect(dsn) as c:
        build(c)
    client, database, _ = make_client(pg, dsn)
    client.dsn = dsn
    return client, database


def test_the_spread_counts_flat_chats_and_guards_a_zero_base(pg):
    def flat_and_small(c):
        add_samples(c, add_chat(c, MV - 1, "Big flat"), ("2026-11-16 00:00+00", 50000), ("2026-11-23 00:00+00", 50000))
        add_samples(c, add_chat(c, MV - 2, "Small"), ("2026-11-16 00:00+00", 200), ("2026-11-23 00:00+00", 300))

    client, database = one_db(pg, flat_and_small)
    try:
        losers, spread, gainers = ladder_sides(ok(client.get("/", as_of=MV_AS_OF)))
        assert spread == ["total +100 (+0.2 %)"]  # 100 of 50 200, not of the shown chats' 200
        assert losers == [["No chat lost subscribers over 7d."]] and gainers == [["+100", "+50.0 %", "", "Small"]]
    finally:
        database.close()

    def from_zero(c):
        add_samples(c, add_chat(c, MV - 1, "Born"), ("2026-11-16 00:00+00", 0), ("2026-11-23 00:00+00", 10))
        add_samples(c, add_chat(c, MV - 2, "Empty"), ("2026-11-16 00:00+00", 0), ("2026-11-23 00:00+00", 0))

    client, database = one_db(pg, from_zero)
    try:
        losers, spread, gainers = ladder_sides(ok(client.get("/", as_of=MV_AS_OF)))
        assert spread == ["total +10"] and gainers == [["+10", "", "", "Born"]]  # no % of a zero base
    finally:
        database.close()


def test_the_bars_share_one_scale_with_no_floor(pg):
    """-1, +50 and +10 000: the bars are 0.01, 0.5 and 100 of the longest, so a red and a green bar of the same length
    are the same number of subscribers, however small."""
    def moves(c):
        for k, (title, change) in enumerate((("Down one", -1), ("Up fifty", 50), ("Up ten thousand", 10000)), start=1):
            add_samples(c, add_chat(c, MV - k, title), ("2026-11-16 00:00+00", 1000),
                        ("2026-11-23 00:00+00", 1000 + change))

    client, database = one_db(pg, moves)
    try:
        page = ok(client.get("/", as_of=MV_AS_OF))
        losers, _, gainers = ladder_sides(page)
        assert [r[0] for r in losers + gainers] == ["-1", "+50", "+10 000"]
        widths = re.findall(r'<td class="bar"><svg[^>]*><rect width="([^"]+)"', page.text)
        assert widths == ["0.01", "0.5", "100"]
    finally:
        database.close()


def test_tracked_chats_without_samples_render_both_blocks_empty(pg):
    client, database = one_db(pg, lambda c: add_chat(c, MV - 1, "Nothing yet"))
    try:
        page = ok(client.get("/", span="all", window="30d"))
        assert "nothing to chart" in page.text and "no chat to compare yet" in page.text
        assert "No chat gained subscribers over 30d." in page.text
        assert "1 tracked chat has no count sample from 30d before the as-of time and is not ranked" in plain(page.text)
        assert 'action="/#daily"' in page.text and "no daily change to show" in page.text
        assert "Net change" not in page.text
    finally:
        database.close()


def test_the_chart_reads_a_pending_sample_the_rollup_does_not_have_yet(pg):
    import clidb

    def pending(c):
        chat = add_chat(c, MV - 1, "Pending")
        c.execute("INSERT INTO tg.coverage (chat_id, period) VALUES (%s, tstzrange('2026-11-01+00', NULL))", (chat,))
        add_samples(c, chat, ("2026-11-20 10:00+00", 100, 0), ("2026-11-20 23:50+00", 120, None))

    client, database = one_db(pg, pending)
    try:
        clidb.run_rollups(client.dsn, ts("2026-11-22 12:00"))
        eod = q(client.dsn, "SELECT reported_eod FROM stats.chat_day WHERE chat_id = %s AND day = '2026-11-20'", MV - 1)
        assert eod == [(100,)]  # the rollup: finalized samples only
        days = {r["Day"]: number(r["Pending"]) for r in daily(ok(client.get("/", as_of="2026-11-22T12:00:00+00:00")))}
        assert days["2026-11-20"] == 120 and days["2026-11-22"] == 120 and days["2026-11-19"] == 0
    finally:
        database.close()


def test_a_future_as_of_takes_todays_later_sample_and_makes_no_column_for_tomorrow(pg):
    holder = {}

    def build(c):
        now, midnight = c.execute("SELECT now(), date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' "
                                  "+ interval '1 day'").fetchone()
        if midnight - now < dt.timedelta(minutes=2):
            pytest.skip("too close to UTC midnight: today could end between the setup and the request")
        add_samples(c, add_chat(c, MV - 1, "Today"), (midnight - dt.timedelta(days=1, hours=12), 100),
                    (now + (midnight - now) / 2, 150))  # later today than the request's now()
        add_samples(c, add_chat(c, MV - 2, "Tomorrow"), (midnight + dt.timedelta(hours=1), 70))
        holder.update(today=(midnight - dt.timedelta(days=1)).date(), as_of=midnight + dt.timedelta(hours=6))

    client, database = one_db(pg, build)
    try:
        page = ok(client.get("/", as_of=holder["as_of"].isoformat(), window="24h"))
        days = daily(page)
        assert days[0]["Day"] == holder["today"].isoformat()  # no column for tomorrow
        assert number(days[0]["Today"]) == 150 and number(days[0]["Total"]) == 150
        assert legend_of(page)["Today"] == ("b1", 150)
        # the ladder and the table read as_of as given: Tomorrow's count is there, but has no base 24 h before
        losers, spread, gainers = ladder_sides(page)
        assert gainers == [["+50", "+50.0 %", "", "Today"]]
        assert row(page.table_with("Coverage"), Chat="Tomorrow")["Reported"] == "70"
    finally:
        database.close()


def test_the_window_and_the_days_ignore_the_sessions_time_zone(pg):
    """Across the 2026-03-29 DST change in Europe/Belgrade: 7 d before 2026-03-30 12:00 UTC is 03-23 12:00 UTC (the
    session calendar would say 13:00 and take the 12:30 sample), and a day is a UTC day."""
    chat = MV - 1

    def dst(c):
        add_samples(c, add_chat(c, chat, "Belgrade"), ("2026-03-23 12:00+00", 100), ("2026-03-23 12:30+00", 200),
                    ("2026-03-29 23:30+00", 220), ("2026-03-30 12:00+00", 250))

    dsn = pg.make_db(migrated=True)
    with psycopg.connect(dsn) as c:
        dst(c)
    cfg = make_config(pg, dsn)
    database = WebDb(lambda: psycopg.connect(cfg.dsn("web"), autocommit=False, options="-c TimeZone=Europe/Belgrade"))
    client = Client(WebApp(cfg, database, PROXY_TOKEN.encode()))
    try:
        with database.read() as conn:
            assert conn.execute("SHOW TimeZone").fetchone()[0] == "Europe/Belgrade"
        page = ok(client.get("/", as_of="2026-03-30T12:00:00+00:00", window="7d", span="30d"))
        assert ladder_sides(page)[2] == [["+150", "+150.0 %", "", "Belgrade"]]
        days = {r["Day"]: number(r["Belgrade"]) for r in daily(page)}
        assert min(days) == "2026-03-01" and max(days) == "2026-03-30" and len(days) == 30
        assert days["2026-03-22"] == 0 and days["2026-03-23"] == 200 and days["2026-03-29"] == 220
        assert days["2026-03-30"] == 250
    finally:
        database.close()


def test_a_day_is_its_latest_sample_before_midnight_in_its_last_half_hour_or_earlier(pg):
    """The chart's probe reads the day's last half hour first (index count_sample_day_end), then the primary key:
    the value is the latest sample before the next UTC midnight and at or before as_of either way."""
    def samples(c):
        add_samples(c, add_chat(c, MV - 1, "Edges"),
                    ("2026-11-18 22:00+00", 90),  # the sampler stopped early that day: no half-hour sample
                    ("2026-11-19 23:35+00", 100), ("2026-11-19 23:45+00", 110, None),  # pending: counts
                    ("2026-11-20 00:00+00", 120),  # midnight belongs to the next day
                    ("2026-11-20 23:29:59+00", 130), ("2026-11-20 23:30+00", 140))

    client, database = one_db(pg, samples)
    try:
        def days(as_of: str) -> dict[str, int]:
            return {r["Day"]: number(r["Edges"]) for r in daily(ok(client.get("/", as_of=as_of, span="30d")))}

        full = days("2026-11-21T12:00:00+00:00")
        assert (full["2026-11-17"], full["2026-11-18"], full["2026-11-19"]) == (0, 90, 110)
        assert (full["2026-11-20"], full["2026-11-21"]) == (140, 140)
        assert days("2026-11-19T23:40:00+00:00")["2026-11-19"] == 100  # as_of cuts the half hour
        assert days("2026-11-19T23:00:00+00:00")["2026-11-19"] == 90  # before the half hour: the earlier day's
        cut = days("2026-11-20T00:00:00+00:00")
        assert cut["2026-11-19"] == 110 and cut["2026-11-20"] == 120
        assert days("2026-11-20T23:30:00+00:00")["2026-11-20"] == 140
    finally:
        database.close()


# ------------------------------------------------------------------------------------------------------
# The daily change
# ------------------------------------------------------------------------------------------------------

DC = -1010000000000  # the chats of the daily change dataset
DC_AS_OF = "2026-09-08T12:00:00+00:00"
# Every chat starts on Sep 1. Day-end totals: Sep 1 and 2: 116 200; Sep 3: Carry 100 -> 120 (nothing on Sep 2);
# Sep 4: Big 1 +300, Big 2 -100; Sep 5: Fading 100 -> 90 and Newcomer's first count of 50, both "Other"; Sep 6:
# Big 1 -500 (pending); Sep 7: nothing; Sep 8: Big 3 +7 before as_of, 999 999 after it.
DC_DAYS = [("2026-09-08", 7, 115967), ("2026-09-07", 0, 115960), ("2026-09-06", -500, 115960),
           ("2026-09-05", -10, 116460), ("2026-09-04", 200, 116420), ("2026-09-03", 20, 116220),
           ("2026-09-02", 0, 116200), ("2026-09-01", 0, 116200)]


@pytest.fixture(scope="module")
def daily_dsn(pg) -> str:
    dsn = pg.make_db(migrated=True)
    with psycopg.connect(dsn) as c:
        for k in range(1, 9):
            add_samples(c, add_chat(c, DC - k, f"Big {k}"), ("2026-09-01 00:30+00", 10000 + 1000 * k))
        add_samples(c, DC - 1, ("2026-09-04 12:00+00", 11300), ("2026-09-06 23:50+00", 10800, None))
        add_samples(c, DC - 2, ("2026-09-04 13:00+00", 11900))
        add_samples(c, DC - 3, ("2026-09-08 11:00+00", 13007), ("2026-09-08 13:00+00", 999999))
        add_samples(c, add_chat(c, DC - 9, "Carry"), ("2026-09-01 12:00+00", 100), ("2026-09-03 09:00+00", 120))
        add_samples(c, add_chat(c, DC - 10, "Fading"), ("2026-09-01 01:00+00", 100), ("2026-09-05 10:00+00", 90))
        add_samples(c, add_chat(c, DC - 11, "Newcomer"), ("2026-09-05 11:00+00", 50))
        c.execute("ANALYZE")
    return dsn


@pytest.fixture(scope="module")
def daily_web(pg, daily_dsn):
    client, database, _ = make_client(pg, daily_dsn)
    yield client
    database.close()


def changes(page: Page) -> list[tuple[str, int | None, int | None]]:
    """The daily change table as (day, net, subscribers), the total row last as ('Total', net, None)."""
    return [(r["Day"], number(r["Net change"]), number(r["Subscribers"]) if r["Subscribers"] else None)
            for r in page.table_with("Net change")]


def caption(page: Page) -> str:
    return plain(re.search(r'<p class="range-caption">(.*?)</p>', page.text).group(1))


def date_inputs(page: Page) -> tuple[str, str]:
    return (re.search(r'<input type="date" name="from" value="([^"]*)"', page.text).group(1),
            re.search(r'<input type="date" name="to" value="([^"]*)"', page.text).group(1))


def test_the_daily_change_nets_each_chats_day_end_change_newest_first_with_a_total(daily_web):
    page = ok(daily_web.get("/", as_of=DC_AS_OF))
    # the defaults: to = the as_of day, from = 29 days before; clamped to the first sample's day
    assert date_inputs(page) == ("2026-08-10", "2026-09-08")
    assert caption(page) == "2026-09-01 – 2026-09-08 UTC, 8 days"
    rows = changes(page)
    assert rows[:-1] == DC_DAYS
    assert rows[-1] == ("Total", -283, None) and sum(n for _, n, _ in DC_DAYS) == -283
    # Sep 2 has no sample: 0, with Carry's 100 carried in the total; Sep 3 is Carry's +20 against that carried 100
    by = {d: (n, m) for d, n, m in rows}
    assert by["2026-09-02"] == (0, 116200) and by["2026-09-03"] == (20, 116220)
    # Sep 5: Fading -10, Newcomer's first count adds nothing to the net but is in the day's total, as on the chart
    chart = {r["Day"]: number(r["Total"]) for r in daily(page)}
    legend = legend_of(page)
    assert "Other (4 chats)" in legend  # Big 1 (10 800 at as_of), Carry, Fading and Newcomer
    assert by["2026-09-05"] == (-10, 116460) and chart["2026-09-05"] == 116460
    assert all(chart[d] == m for d, _, m in DC_DAYS)
    # the chart's Other band changes by +40 on Sep 5; the net does not read it
    other = {r["Day"]: number(r["Other (4 chats)"]) for r in daily(page)}
    assert other["2026-09-05"] - other["2026-09-04"] == 40
    # the sign and the color: +, U+2212 and 0; up, down and none; the total row too
    block = page.text.split('<section class="block" id="daily"', 1)[1].split("</section>", 1)[0]
    cells = dict(re.findall(r'<td class="nw">([0-9-]+)</td><td class="([^"]*)">', block))
    assert cells["2026-09-04"] == "num up" and cells["2026-09-06"] == "num down" and cells["2026-09-07"] == "num"
    assert '<td class="num up">+200</td>' in block and '<td class="num down">−500</td>' in block
    assert '<th scope="row">Total</th><td class="num down">−283</td>' in block


def test_the_first_day_of_a_range_takes_the_day_before_as_its_baseline(daily_web):
    page = ok(daily_web.get("/", as_of=DC_AS_OF, **{"from": "2026-09-03", "to": "2026-09-04"}))
    assert caption(page) == "2026-09-03 – 2026-09-04 UTC, 2 days"
    assert changes(page) == [("2026-09-04", 200, 116420), ("2026-09-03", 20, 116220), ("Total", 220, None)]
    one = ok(daily_web.get("/", as_of=DC_AS_OF, **{"from": "2026-09-06", "to": "2026-09-06"}))
    assert caption(one) == "2026-09-06 – 2026-09-06 UTC, 1 day"
    assert changes(one) == [("2026-09-06", -500, 115960), ("Total", -500, None)]  # the pending sample counts


def test_the_daily_change_ignores_a_sample_after_as_of(daily_web):
    before = changes(ok(daily_web.get("/", as_of="2026-09-08T10:00:00+00:00", **{"from": "2026-09-08"})))
    assert before == [("2026-09-08", 0, 115960), ("Total", 0, None)]
    after = changes(ok(daily_web.get("/", as_of="2026-09-08T14:00:00+00:00", **{"from": "2026-09-08"})))
    assert after == [("2026-09-08", 999999 - 13000, 115960 + 999999 - 13000), ("Total", 999999 - 13000, None)]


def test_the_daily_range_is_clamped_to_the_days_with_counts(daily_web, daily_dsn):
    import time

    started = time.monotonic()
    page = ok(daily_web.get("/", as_of=DC_AS_OF, **{"from": "0001-01-01", "to": "9999-12-31"}))
    assert time.monotonic() - started < 2
    assert date_inputs(page) == ("0001-01-01", "9999-12-31")
    assert caption(page) == "2026-09-01 – 2026-09-08 UTC, 8 days" and changes(page)[:-1] == DC_DAYS
    # a far-future as_of: to is today (UTC), not as_of's day
    today = q(daily_dsn, "SELECT (now() AT TIME ZONE 'UTC')::date")[0][0]
    future = ok(daily_web.get("/", as_of="9999-01-01"))
    assert date_inputs(future) == ((today - dt.timedelta(days=29)).isoformat(), today.isoformat())
    # the default from of a to near year 1 stops at 0001-01-01
    early = ok(daily_web.get("/", as_of=DC_AS_OF, to="0001-01-10"))
    assert date_inputs(early) == ("0001-01-01", "0001-01-10")
    assert ("No count data for 0001-01-01 – 0001-01-10: the counts run from 2026-09-01 to 2026-09-08 UTC."
            in plain(early.text))
    assert "Net change" not in early.text


def test_the_day_range_defaults_check_and_clamp():
    from tgaud.web import subscribers as s

    d = dt.date
    r = s.day_range(None, None, d(2026, 9, 8), d(2026, 9, 1))
    assert (r.from_day, r.to_day, r.start, r.end, r.days) == (d(2026, 8, 10), d(2026, 9, 8), d(2026, 9, 1),
                                                              d(2026, 9, 8), 8)
    assert s.day_range(None, d(1, 1, 29), d(2026, 9, 8), None).from_day == d.min
    assert s.day_range(None, d(1, 1, 30), d(2026, 9, 8), None).from_day == d(1, 1, 1)
    assert s.day_range(None, d.min, d(2026, 9, 8), None).from_day == d.min
    assert s.day_range(None, None, d(2026, 9, 8), None).empty  # no sample at or before as_of
    assert s.day_range(d(2026, 8, 1), d(2026, 8, 31), d(2026, 9, 8), d(2026, 9, 1)).empty
    r = s.day_range(d.min, d.max, d(2026, 9, 8), d(2026, 9, 1))
    assert (r.start, r.end, r.days) == (d(2026, 9, 1), d(2026, 9, 8), 8)
    with pytest.raises(s.RangeError, match="from 2026-09-09 is after to 2026-09-08"):
        s.day_range(d(2026, 9, 9), None, d(2026, 9, 8), d(2026, 9, 1))  # to defaulted, before the clamp


def test_a_bad_daily_range_is_a_400_and_a_range_without_counts_a_note(daily_web):
    page = daily_web.get("/", as_of=DC_AS_OF, **{"from": "2026-09-05", "to": "2026-09-04"})
    assert page.status == 400 and "from 2026-09-05 is after to 2026-09-04" in page.text
    page = daily_web.get("/", as_of=DC_AS_OF, **{"from": "2026-09-09"})  # after the defaulted to
    assert page.status == 400 and "from 2026-09-09 is after to 2026-09-08" in page.text
    for bad in ({"from": "2026-13-01"}, {"from": "20260901"}, {"to": "abc"}, {"from": "2026-02-30"},
                {"to": "2026-W36-1"}, {"from": "0000-01-01"}, {"to": "2026-9-1"}):
        page = daily_web.get("/", as_of=DC_AS_OF, **bad)
        assert page.status == 400 and "must be a date (YYYY-MM-DD)" in page.text, bad
    # an ordered range before the first sample: a note, no table
    before = ok(daily_web.get("/", as_of=DC_AS_OF, **{"from": "2026-08-01", "to": "2026-08-31"}))
    assert ("No count data for 2026-08-01 – 2026-08-31: the counts run from 2026-09-01 to 2026-09-08 UTC."
            in plain(before.text)) and "Net change" not in before.text
    # the first sample's day, with as_of earlier that day than every sample: nothing at or before as_of
    early = ok(daily_web.get("/", as_of="2026-09-01T00:10:00+00:00", **{"from": "2026-09-01", "to": "2026-09-01"}))
    assert "no daily change to show" in early.text and "Net change" not in early.text


def test_the_links_and_the_form_carry_each_others_choices(daily_web):
    rng = {"from": "2026-09-03", "to": "2026-09-06"}
    page = ok(daily_web.get("/", as_of=DC_AS_OF, window="24h", span="30d", **rng))
    links = [dict(parse_qsl(u.split("?", 1)[1].split("#")[0])) for u in urls(page)
             if u.startswith("/?") and u.endswith(("#movers", "#subscribers"))]
    assert len(links) == 6
    for q_ in links:
        assert q_["from"] == "2026-09-03" and q_["to"] == "2026-09-06" and q_["as_of"] == DC_AS_OF, q_
    form = re.search(r'<form class="range" method="get" action="/#daily">(.*?)</form>', page.text, re.S).group(1)
    hidden = dict(re.findall(r'<input type="hidden" name="([^"]+)" value="([^"]*)">', form))
    assert hidden == {"window": "24h", "span": "30d", "as_of": DC_AS_OF}
    # nothing given: no hidden input, and the links carry no range
    live = ok(daily_web.get("/"))
    form = re.search(r'<form class="range" method="get" action="/#daily">(.*?)</form>', live.text, re.S).group(1)
    assert 'type="hidden"' not in form
    assert not any("from=" in u or "to=" in u for u in urls(live) if u.startswith("/?"))
