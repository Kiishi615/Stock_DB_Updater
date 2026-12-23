"""NGX daily closing prices and date-exact gap recovery (Kobo Terminal).

No network, database, registry writes or notifications on import. The CLI's
--dry-run permits read-only API calls and, for backfill planning, DB reads.
"""
import argparse
from datetime import date, datetime, time as daytime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import re
import sys
import time
import unicodedata
from urllib.parse import quote, urlencode
from urllib.request import Request, build_opener, HTTPRedirectHandler
from urllib.error import HTTPError, URLError

ROOT = Path(__file__).resolve().parent
WAT = timezone(timedelta(hours=1))
API = "https://koboterminal.com/api/"
INDEX_ASI = "ASI"
REPORT = ROOT / "ticker_recovery_report.json"
STATE = ROOT / "universe_state.json"
HISTORY_TIERS = {"hobby", "starter", "professional", "institutional"}
SOURCE_NAME = "Kobo Terminal"
# The provider documents final equity closes after 16:00 WAT.
FINAL_REFRESH = daytime(16, 0)
MARKET_CLOSE = daytime(14, 30)


class DataError(RuntimeError):
    pass


class QuotaError(DataError):
    pass


class EntitlementError(DataError):
    pass


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Kobo:
    def __init__(self, key, max_requests=25, sleep=time.sleep, clock=time.monotonic):
        if not key:
            raise DataError("KOBO_API_KEY is missing")
        self.key = key
        self.opener = build_opener(NoRedirect)
        self.sleep, self.clock = sleep, clock
        self.remaining = max_requests
        self.last_request = None
        self.spacing = 6.5  # <= 10/minute, including retries
        self.tier = "unknown"

    def get(self, path, params=None):
        if not path.startswith(("ngxdata/", "keys/")):
            raise DataError("Invalid API endpoint")
        url = API + path + ("?" + urlencode(params) if params else "")
        for attempt in range(2):
            if self.remaining <= 0:
                raise QuotaError("Per-run request budget exhausted")
            if self.last_request is not None:
                self.sleep(max(0, self.spacing - (self.clock() - self.last_request)))
            self.last_request = self.clock()
            self.remaining -= 1
            req = Request(url, headers={"X-API-Key": self.key, "Accept": "application/json",
                                       "User-Agent": "Stock_DB_Updater/2"})
            try:
                with self.opener.open(req, timeout=25) as response:
                    payload = json.load(response)
                if not isinstance(payload, dict) or payload.get("success") is False:
                    raise DataError("Provider returned an unsuccessful or invalid response: " + path)
                return payload
            except HTTPError as exc:
                if exc.code == 429:
                    raise QuotaError("Provider rate limit reached; no further requests") from None
                if exc.code in (401, 403):
                    raise EntitlementError("Provider denied access: " + path) from None
                if exc.code < 500 or attempt:
                    raise DataError(f"Provider HTTP {exc.code}: {path}") from None
            except (URLError, TimeoutError, OSError, ValueError):
                if attempt:
                    raise DataError("Provider request failed: " + path) from None
            self.sleep(2)
        raise DataError("Provider request failed: " + path)

    def usage(self):
        info = self.get("keys/info")
        try:
            self.tier = str(info["tier"]).lower()
            used, limit = int(info["requests_today"]), int(info["requests_limit"])
            maximum = int(info["rate_limit"])
            if used < 0 or limit < used or maximum <= 0:
                raise ValueError()
            self.spacing = max(6.5, 60 / maximum + .5)
            # Reserve a small margin for other consumers and provider accounting.
            self.remaining = min(self.remaining, max(0, limit - used - 5))
        except (TypeError, ValueError, KeyError):
            raise DataError("Provider quota information was incomplete") from None


def normalized_name(value):
    value = str(value or "").lower().replace("&", " and ")
    words = re.findall(r"[a-z0-9]+", unicodedata.normalize("NFKD", value))
    return " ".join(w for w in words if w not in {"plc", "limited", "ltd", "inc", "incorporated"})


def iso_day(value):
    """Accept explicitly dated session records; never derive a date from now()."""
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}(?:T.*)?", value):
        raise DataError("Missing or invalid source session date")
    try:
        if "T" in value:
            datetime.fromisoformat(value.replace("Z", "+00:00"))
        return date.fromisoformat(value[:10])
    except ValueError:
        raise DataError("Invalid source session date") from None


def timestamp(value):
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError()
        return parsed.astimezone(WAT)
    except (TypeError, AttributeError, ValueError):
        raise DataError("Missing or invalid timezone-aware provider timestamp") from None


def number(value, *, positive=False, integral=False, nullable=False):
    if value is None and nullable:
        return None
    if isinstance(value, bool):
        raise DataError("Invalid numeric field")
    try:
        result = Decimal(str(value))
        if not result.is_finite() or result < 0 or (positive and result == 0):
            raise ValueError()
        if integral:
            if result != result.to_integral_value():
                raise ValueError()
            return int(result)
        return result
    except (InvalidOperation, TypeError, ValueError):
        raise DataError("Invalid price or volume") from None


def indexed(payload, field, identifier, count_field):
    rows = payload.get(field)
    if not isinstance(rows, list) or payload.get(count_field) != len(rows) or not rows:
        raise DataError(f"Incomplete {field} snapshot")
    result = {}
    for row in rows:
        if not isinstance(row, dict):
            raise DataError("Invalid quote row")
        symbol = row.get(identifier)
        if not isinstance(symbol, str) or not re.fullmatch(r"[A-Z0-9._-]+", symbol):
            raise DataError("Invalid ticker")
        if symbol in result:
            raise DataError("Duplicate ticker in snapshot: " + symbol)
        result[symbol] = row
    return result


def load_json(path, default=None):
    if not path.exists() and default is not None:
        return default
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def write_json(path, value):
    import tempfile
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as handle:
        json.dump(value, handle, indent=2, ensure_ascii=False, sort_keys=True)
        handle.write("\n")
        name = handle.name
    os.replace(name, path)


def load_registry():
    mapping = load_json(ROOT / "stock_mapping.json")
    identities = load_json(ROOT / "stock_identities.json")
    evidence = load_json(ROOT / "universe_events.json")
    registry = {}
    for name, ticker in mapping.items():
        if not ticker:
            continue
        identity = identities.get(name)
        if not identity or identity.get("ticker") != ticker:
            raise DataError("Mapping/identity disagreement: " + name)
        registry[name] = {"symbol": ticker.split(":")[-1], "kind": identity["type"],
                          "isin": identity.get("isin"), "names": [name, identity.get("tradingview_name")],
                          "events": [], "listed_from": None, "identity_verified_from": date(2026, 11, 18)}
    for name, aliases in evidence["reviewed_names"].items():
        if name not in registry:
            raise DataError("Unknown instrument in reviewed name aliases")
        registry[name]["names"].extend(aliases)
    for event in sorted(evidence["events"], key=lambda v: v["effective_date"]):
        name, kind = event["db_name"], event["action"]
        effective = iso_day(event["effective_date"])
        if not event.get("source_url", "").startswith(("https://ngxgroup.com/", "https://doclib.ngxgroup.com/", "https://www.ngxgroup.com/")):
            raise DataError("Lifecycle event requires official evidence URL")
        if kind == "listed":
            if name in registry or not event.get("isin"):
                raise DataError("New listing requires distinct DB name and verified ISIN")
            registry[name] = {"symbol": event["symbol"], "kind": event["kind"],
                              "isin": event["isin"], "names": event["names"],
                              "events": [], "listed_from": effective, "identity_verified_from": effective}
        else:
            item = registry.get(name)
            if not item or event.get("isin") != item["isin"]:
                raise DataError("Event identity does not match registry: " + name)
            if kind not in {"suspended", "delisted", "resumed", "renamed"}:
                raise DataError("Unknown lifecycle event")
            if kind == "renamed" and not event.get("new_symbol"):
                raise DataError("Rename needs new symbol")
        registry[name]["events"].append(event)
    return registry


def state_on(item, target):
    symbol, status = item["symbol"], "active"
    if item["listed_from"] and target < item["listed_from"]:
        return symbol, "not-listed"
    for event in item["events"]:
        if iso_day(event["effective_date"]) > target:
            break
        action = event["action"]
        if action == "renamed":
            symbol = event["new_symbol"]
        elif action == "resumed":
            status = "active"
        elif action != "listed":
            status = action
    return symbol, status


def verify_symbol_uniqueness(registry, dates):
    for target in dates:
        active = [state_on(item, target)[0] for item in registry.values()
                  if state_on(item, target)[1] == "active"]
        if len(active) != len(set(active)):
            raise DataError("Duplicate active ticker in instrument registry: " + target.isoformat())


def allowed_names(item):
    return {normalized_name(x) for x in item["names"] if x}


def daily_quotes(client, target, now):
    if now.date() != target:
        raise DataError("Latest snapshot is never used for a different date")
    status = client.get("ngxdata/market-status").get("data")
    if not isinstance(status, dict) or status.get("is_open") not in (True, False):
        raise DataError("Unknown market status")
    if status.get("holiday") or target.weekday() >= 5:
        return None
    if status["is_open"] or status.get("raw_status") != "AFTER_HOURS" or now.time() < FINAL_REFRESH:
        raise DataError("No verified final close yet; retry after 16:00 WAT")
    stocks_payload = client.get("ngxdata/stocks")
    stock_time = timestamp(stocks_payload.get("as_of"))
    # A cache may be freshly served but contain older market data: both are checked.
    if stock_time.date() != target or stock_time.time() < FINAL_REFRESH or stock_time > now + timedelta(minutes=5):
        raise DataError("Equity snapshot predates final close or belongs to another session")
    if timestamp(stocks_payload.get("stale_after")) < now:
        raise DataError("Provider marks equity snapshot stale")
    stocks = indexed(stocks_payload, "stocks", "symbol", "total")
    if stocks_payload.get("total_stocks") != len(stocks):
        raise DataError("Equity snapshot is incomplete")
    indices_payload = client.get("ngxdata/indices")
    indices = indexed(indices_payload, "data", "code", "count")
    # Detect sudden provider-wide omissions. No state advancement on partial data.
    if len(stocks) < 100 or len(indices) < 7:
        raise DataError("Unusually small market snapshot; refusing to infer lifecycle changes")
    for row in stocks.values():
        if iso_day(row.get("trade_date")) != target:
            raise DataError("Mixed/stale equity session dates; refusing snapshot")
    return stocks, indices


def collect_daily(registry, quotes, target, now, live_ids=None):
    stocks, indices = quotes
    verify_symbol_uniqueness(registry, [target])
    rows, missing = [], []
    active_symbols, known_symbols = set(), set()
    for name, item in registry.items():
        symbol, status = state_on(item, target)
        known_symbols.add(symbol)
        if status != "active":
            continue
        active_symbols.add(symbol)
        try:
            index = item["kind"] == "index"
            row = (indices if index else stocks).get(symbol)
            if not row:
                raise DataError("not returned in complete snapshot")
            if not index:
                if normalized_name(row.get("name")) not in allowed_names(item):
                    raise DataError("equity name changed; identity review needed")
                if live_ids is not None:
                    actual = live_ids.get(symbol)
                    if not actual or actual.get("isin") != item["isin"]:
                        raise DataError("ISIN missing or mismatched")
                if iso_day(row["trade_date"]) != target:
                    raise DataError("source date mismatched")
                price = number(row.get("current_price"), positive=True)
                volume = number(row.get("volume"), integral=True, nullable=True)
            else:
                updated = timestamp(row.get("currentDateTime"))
                if (updated.date() != target or updated.time() < MARKET_CLOSE
                        or updated > now + timedelta(minutes=5)):
                    raise DataError("index date/close timestamp not verified")
                price, volume = number(row.get("currentPrice"), positive=True), None
            rows.append((name, target, volume, price))
        except (DataError, KeyError) as exc:
            missing.append({"name": name, "symbol": symbol, "date": target.isoformat(), "reason": str(exc)})
    candidates = [{"symbol": symbol, "name": row.get("name"), "status": "pending-verification"}
                  for symbol, row in sorted(stocks.items()) if symbol not in known_symbols]
    return rows, missing, candidates


def identifier_master(client):
    if client.tier not in {"starter", "professional", "institutional"}:
        return None
    data = client.get("ngxdata/identifiers", {"limit": 500})
    rows = data.get("identifiers")
    if (not isinstance(rows, list) or data.get("has_more") or data.get("count") != len(rows)
            or data.get("total") != len(rows)):
        raise DataError("Incomplete security master")
    result = {}
    for row in rows:
        symbol = row.get("symbol")
        if not symbol or symbol in result:
            raise DataError("Ambiguous security master ticker")
        result[symbol] = row
    return result


def history(client, symbol, index, start, end):
    if client.tier not in HISTORY_TIERS:
        raise EntitlementError("Historical access unavailable on current plan")
    escaped = quote(symbol, safe="")
    path = f"ngxdata/indices/{escaped}/history" if index else f"ngxdata/prices/{escaped}"
    payload = client.get(path, {"from": start.isoformat(), "to": end.isoformat()})
    if payload.get("code" if index else "symbol") != symbol:
        raise DataError("History response symbol/code mismatch")
    entries = payload.get("history" if index else "prices")
    if not isinstance(entries, list) or payload.get("count") != len(entries):
        raise DataError("Incomplete history response")
    result = {}
    for row in entries:
        if not isinstance(row, dict):
            raise DataError("Invalid historical bar")
        if not index and row.get("symbol") != symbol:
            raise DataError("Historical bar belongs to another ticker")
        session = iso_day(row.get("date" if index else "trade_date"))
        if not start <= session <= end:
            # A provider may silently clamp a date request to its latest session.
            raise DataError("Historical provider returned a date outside the requested window")
        if session in result:
            raise DataError("Duplicate historical session")
        price = number(row.get("value" if index else "close_price"), positive=True)
        volume = None if index else number(row.get("volume"), integral=True, nullable=True)
        result[session] = (volume, price)
    return result


def plan_gaps(registry, calendar, existing):
    """Group missing trading sessions by stable DB name and effective ticker."""
    verify_symbol_uniqueness(registry, calendar)
    pending = {}
    for name, item in registry.items():
        for session in sorted(calendar):
            symbol, status = state_on(item, session)
            if status == "active" and session >= item["identity_verified_from"] and (name, session) not in existing:
                pending.setdefault((name, symbol), set()).add(session)
    return pending


def recover_history(client, registry, start, end, existing, max_symbols=15, live_ids=None, rotation_day=None):
    # ASI's actual dated observations form the market calendar; never use wall-clock
    # weekdays, never infer absent dates, and never ask for today's unfinished bar.
    calendar = history(client, INDEX_ASI, True, start, end)
    if not calendar:
        raise DataError("No independently dated ASI sessions in the requested window")
    pending = plan_gaps(registry, calendar, existing)
    recovered, gaps = [], []
    # Rotate fairly using oldest missing dates and stable name, avoiding a fixed
    # alphabetical first page if a symbol has permanently unavailable historical data.
    groups = sorted(pending, key=lambda key: (min(pending[key]), key))
    if groups:
        offset = ((rotation_day or date.today()).toordinal() * max_symbols) % len(groups)
        groups = groups[offset:] + groups[:offset]
    for idx, (name, symbol) in enumerate(groups):
        days = pending[(name, symbol)]
        item = registry[name]
        reason = None
        try:
            if idx >= max_symbols or client.remaining <= 0:
                raise QuotaError("Deferred to subsequent bounded backfill run")
            # The identity of a historical ticker must be verified independently.
            # A known historical rename is explicit; never substitute the current ticker.
            if live_ids is not None and item["kind"] != "index":
                current = live_ids.get(symbol)
                if not current or current.get("isin") != item["isin"]:
                    raise DataError("Historical ticker ISIN not verified by security master")
            data = calendar if symbol == INDEX_ASI else history(
                client, symbol, item["kind"] == "index", min(days), max(days))
            for session in sorted(days):
                if session in data:
                    volume, price = data[session]
                    recovered.append((name, session, volume, price))
                else:
                    gaps.append({"name": name, "symbol": symbol, "date": session.isoformat(),
                                 "reason": "No exact dated historical bar returned"})
        except (QuotaError, EntitlementError) as exc:
            reason = str(exc)
            if not reason.startswith("Deferred"):
                # No further requests after explicit quota/authorization rejection.
                client.remaining = 0
        except DataError as exc:
            reason = str(exc)
        if reason:
            gaps.extend({"name": name, "symbol": symbol, "date": session.isoformat(), "reason": reason}
                        for session in sorted(days))
    return recovered, gaps, len(calendar)


def connect_db(readonly=False):
    # Lazy import keeps pure validation tests independent of PostgreSQL.
    import psycopg2
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise DataError("DATABASE_URL is missing")
    conn = psycopg2.connect(url, connect_timeout=10)
    conn.set_session(readonly=readonly, autocommit=False)
    return conn


def existing_rows(start, end):
    conn = connect_db(readonly=True)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT stock_name, date FROM stock_prices WHERE date BETWEEN %s AND %s", (start, end))
            return {(name, day if isinstance(day, date) else iso_day(day)) for name, day in cur.fetchall()}
    finally:
        conn.close()


def insert_rows(daily, historical):
    """Historical inserts cannot overwrite records, including concurrent writes."""
    from psycopg2.extras import execute_values
    keys = [(row[0], row[1]) for row in daily + historical]
    if len(set(keys)) != len(keys):
        raise DataError("Duplicate instrument/date rows before transaction")
    if not keys:
        return 0, 0
    conn = connect_db()
    prefix = "INSERT INTO stock_prices (stock_name, date, volume, price) VALUES %s "
    try:
        with conn.cursor() as cur:
            inserted = updated = 0
            if historical:
                inserted = len(execute_values(cur, prefix +
                    "ON CONFLICT (stock_name, date) DO NOTHING RETURNING stock_name",
                    historical, page_size=500, fetch=True))
            if daily:
                updated = len(execute_values(cur, prefix +
                    "ON CONFLICT (stock_name, date) DO UPDATE SET volume=EXCLUDED.volume, price=EXCLUDED.price RETURNING stock_name",
                    daily, page_size=500, fetch=True))
        conn.commit()
        return updated, inserted
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def discovery_state(old, missing, candidates, target):
    previous = old.get("last_session")
    if previous and iso_day(previous) >= target:
        return old  # Never double-count someone rerunning the same session.
    misses = {}
    for row in missing:
        symbol = row["symbol"]
        count = old.get("missing", {}).get(symbol, {}).get("sessions", 0) + 1
        misses[symbol] = {"sessions": count, "last_seen_missing": target.isoformat(),
                           "status": "review-required" if count >= 3 else "temporarily-missing"}
    found = {}
    for item in candidates:
        sym = item["symbol"]
        prior = old.get("candidates", {}).get(sym, {})
        found[sym] = dict(item, first_seen=prior.get("first_seen", target.isoformat()))
    return {"last_session": target.isoformat(), "missing": misses, "candidates": found}


def telegram(message):
    token = os.environ.get("TELEGRAM_API_KEY")
    chat = os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat:
        print("Telegram not configured")
        return False
    try:
        data = json.dumps({"chat_id": chat, "text": message}).encode()
        req = Request("https://api.telegram.org/bot" + token + "/sendMessage", data=data,
                      headers={"Content-Type": "application/json"})
        with build_opener(NoRedirect).open(req, timeout=10) as rsp:
            success = rsp.status == 200 and json.load(rsp).get("ok") is True
        if success and os.environ.get("GITHUB_OUTPUT"):
            with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as out:
                out.write("alert_sent=true\n")
        return bool(success)
    except Exception:
        print("Telegram notification failed")
        return False


def main(argv=None, *, now=None, client_factory=Kobo):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="No writes or notifications; historical planning may read DB")
    parser.add_argument("--backfill-from", type=date.fromisoformat,
                        default=os.environ.get("KOBO_BACKFILL_FROM") or None)
    parser.add_argument("--backfill-to", type=date.fromisoformat)
    parser.add_argument("--target-date", type=date.fromisoformat, default=os.environ.get("INGEST_TARGET_DATE") or None)
    parser.add_argument("--backfill-only", action="store_true")
    parser.add_argument("--auto-backfill", action="store_true", help="For entitled keys, check up to 90 recent days for gaps")
    parser.add_argument("--max-backfill-symbols", type=int, default=15)
    parser.add_argument("--max-requests", type=int, default=25)
    args = parser.parse_args(argv)
    now = now or datetime.now(WAT)
    target = args.target_date or now.date()
    if not 1 <= args.max_requests <= 100 or not 1 <= args.max_backfill_symbols <= 50:
        parser.error("Request/symbol limits out of range")
    if args.backfill_only and not args.backfill_from:
        parser.error("--backfill-only requires --backfill-from")
    end = args.backfill_to or target - timedelta(days=1)
    if args.backfill_to and (args.backfill_to >= target or (not args.backfill_from and not args.auto_backfill)):
        parser.error("--backfill-to requires a historical window ending before the target")
    if args.backfill_from and (args.backfill_from < date(2026, 11, 18) or args.backfill_from > end or end >= target or
                              (end - args.backfill_from).days > 366):
        parser.error("Backfill window must be Nov 18, 2026 or later, contain only past dates, and span at most 367 days")
    report = {"target_date": target.isoformat(), "history_from": str(args.backfill_from or ""),
              "history_to": str(end) if args.backfill_from else "", "missing": [], "candidates": [],
              "history_gaps": [], "errors": [], "warnings": [], "dry_run": args.dry_run}
    daily, historical = [], []
    old_state = new_state = None
    try:
        registry = load_registry()
        client = client_factory(os.environ.get("KOBO_API_KEY"), args.max_requests)
        client.usage()
        if args.auto_backfill and not args.backfill_from:
            if client.tier in HISTORY_TIERS:
                args.backfill_from = max(date(2026, 12, 2), target - timedelta(days=90))
                if args.backfill_from > end:
                    raise DataError("Automatic backfill start is after its requested end")
                report["history_from"], report["history_to"] = str(args.backfill_from), str(end)
            else:
                report["warnings"].append("Automatic historical gap checks require historical entitlement; Free cannot verify old gaps")
        live_ids = identifier_master(client)
        if live_ids is None:
            report["warnings"].append("No live equity ISIN feed on this plan; strict reviewed ticker/name mapping only")
        if not args.backfill_only:
            quotes = daily_quotes(client, target, now)
            if quotes is not None:
                daily, report["missing"], report["candidates"] = collect_daily(
                    registry, quotes, target, now, live_ids)
                old_state = load_json(STATE, {})
                new_state = discovery_state(old_state, report["missing"], report["candidates"], target)
                if report["missing"]:
                    report["errors"].append("Daily gaps remain")
            else:
                report["warnings"].append("Holiday/weekend: no daily session expected")
        if args.backfill_from:
            if client.tier not in HISTORY_TIERS:
                report["errors"].append(f"Historical access unavailable; requested dates {args.backfill_from} to {end} remain unverified")
            else:
                try:
                    present = existing_rows(args.backfill_from, end)
                    historical, report["history_gaps"], report["calendar_sessions"] = recover_history(
                        client, registry, args.backfill_from, end, present, args.max_backfill_symbols, live_ids, target)
                    if report["history_gaps"]:
                        report["errors"].append("Historical gaps remain; see exact dates in report")
                except DataError as exc:
                    report["errors"].append(f"Historical window {args.backfill_from} to {end}: {exc}")
                except Exception as exc:
                    report["errors"].append("Historical planning failed: " + type(exc).__name__)
        if not args.dry_run:
            report["daily_written"], report["historical_inserted"] = insert_rows(daily, historical)
            if new_state is not None and new_state != old_state:
                if load_json(STATE, {}) != old_state:
                    raise DataError("Discovery state changed during run; refusing to overwrite")
                write_json(STATE, new_state)
        else:
            report["daily_planned"], report["historical_planned"] = len(daily), len(historical)
    except DataError as exc:
        report["errors"].append(str(exc))
    except Exception as exc:
        # Do not print database DSNs, response payloads or API tokens.
        report["errors"].append("Unexpected failure: " + type(exc).__name__)
    print(json.dumps(report, indent=2, default=str))
    if not args.dry_run:
        try:
            write_json(REPORT, report)
        except Exception:
            report["errors"].append("Failed to save recovery report")
        status = "ISSUES" if report["errors"] else "OK"
        details = [f"[{status}] Stock ingestion target {target}",
                   f"Daily rows: {report.get('daily_written', 0)}",
                   f"Historical rows added: {report.get('historical_inserted', 0)}",
                   f"Missing daily: {len(report['missing'])}; historical: {len(report['history_gaps'])}",
                   f"New candidates for review: {len(report['candidates'])}"]
        if report["history_from"]:
            details.append("Backfill dates: " + report["history_from"] + " to " + report["history_to"])
        details.extend(report["errors"][:4])
        details.extend(report["warnings"][:3])
        url = os.environ.get("GITHUB_SERVER_URL", "") + "/" + os.environ.get("GITHUB_REPOSITORY", "") + "/actions/runs/" + os.environ.get("GITHUB_RUN_ID", "")
        if os.environ.get("GITHUB_RUN_ID"):
            details.append(url)
        telegram("\n".join(details))
    return 1 if report["errors"] else 0


if __name__ == "__main__":
    try:
        from dotenv import load_dotenv
        load_dotenv(ROOT / ".env")
    except ImportError:
        pass
    sys.exit(main())
