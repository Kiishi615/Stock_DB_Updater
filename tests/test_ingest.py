import unittest
from datetime import date, datetime
from decimal import Decimal
from unittest.mock import patch

import daily_stock_ingest as ingest

D1, D2 = date(2026, 12, 21), date(2026, 12, 22)
TODAY = date(2026, 12, 23)
NOW = datetime(2026, 12, 23, 17, 5, tzinfo=ingest.WAT)


class Fake:
    tier = "hobby"
    remaining = 20

    def __init__(self, payloads=None):
        self.payloads = payloads or {}
        self.calls = []

    def usage(self):
        pass

    def get(self, path, params=None):
        self.calls.append((path, params))
        value = self.payloads[path]
        if isinstance(value, Exception):
            raise value
        return value


def instrument(symbol="AAA", kind="stock", events=None, name="Alpha Plc"):
    return {"symbol": symbol, "kind": kind, "isin": "NGALPHA00001",
            "names": [name], "events": events or [], "listed_from": None,
            "identity_verified_from": date(2026, 11, 18)}


def history_payload(symbol="AAA", days=(D1, D2)):
    rows = [{"symbol": symbol, "trade_date": d.isoformat(), "close_price": 10,
             "volume": 20} for d in days]
    return {"success": True, "symbol": symbol, "count": len(rows), "prices": rows}


def index_payload(days=(D1, D2)):
    return {"success": True, "code": "ASI", "count": len(days),
            "history": [{"date": d.isoformat(), "value": 100} for d in days]}


class IngestionTests(unittest.TestCase):
    def test_history_exact_date_and_no_latest_substitute(self):
        client = Fake({"ngxdata/prices/AAA": history_payload(days=(TODAY,))})
        with self.assertRaisesRegex(ingest.DataError, "outside"):
            ingest.history(client, "AAA", False, D1, D2)
        self.assertEqual(client.calls[0][1], {"from": str(D1), "to": str(D2)})

    def test_history_wrong_ticker(self):
        client = Fake({"ngxdata/prices/AAA": history_payload(symbol="BBB")})
        with self.assertRaisesRegex(ingest.DataError, "symbol"):
            ingest.history(client, "AAA", False, D1, D2)

    def test_history_duplicate_date(self):
        with self.assertRaisesRegex(ingest.DataError, "Duplicate"):
            ingest.history(Fake({"ngxdata/prices/AAA": history_payload(days=(D1, D1))}),
                           "AAA", False, D1, D2)

    def test_free_key_never_queries_past_data(self):
        client = Fake()
        client.tier = "free"
        with self.assertRaises(ingest.EntitlementError):
            ingest.history(client, "AAA", False, D1, D2)
        self.assertEqual(client.calls, [])

    def test_exact_gaps_only_existing_never_overwritten(self):
        registry = {"Alpha": instrument()}
        client = Fake({"ngxdata/indices/ASI/history": index_payload(),
                       "ngxdata/prices/AAA": history_payload(days=(D2,))})
        rows, gaps, count = ingest.recover_history(client, registry, D1, D2,
                                                     {("Alpha", D1)})
        self.assertEqual(rows, [("Alpha", D2, 20, Decimal(10))])
        self.assertEqual(gaps, [])
        self.assertEqual(count, 2)
        self.assertEqual(client.calls[1][1], {"from": str(D2), "to": str(D2)})

    def test_gaps_retained_on_denied_or_empty_history(self):
        registry = {"Alpha": instrument()}
        client = Fake({"ngxdata/indices/ASI/history": index_payload(),
                       "ngxdata/prices/AAA": history_payload(days=())})
        rows, gaps, _ = ingest.recover_history(client, registry, D1, D2, set())
        self.assertEqual(rows, [])
        self.assertEqual({g["date"] for g in gaps}, {str(D1), str(D2)})
        client.payloads["ngxdata/prices/AAA"] = ingest.QuotaError("429")
        rows, gaps, _ = ingest.recover_history(client, registry, D1, D2, set())
        self.assertEqual(rows, [])
        self.assertEqual(len(gaps), 2)
        self.assertEqual(client.remaining, 0)

    def test_calendar_excludes_holiday_or_absent_dates(self):
        registry = {"Alpha": instrument()}
        self.assertEqual(ingest.plan_gaps(registry, [D1], set()), {("Alpha", "AAA"): {D1}})

    def test_lifecycle_suspension_and_rename(self):
        events = [{"action": "renamed", "effective_date": str(D1), "new_symbol": "AAB"},
                  {"action": "suspended", "effective_date": str(D2)}]
        registry = {"Alpha": instrument(events=events)}
        self.assertEqual(ingest.plan_gaps(registry, [D1, D2], set()),
                         {("Alpha", "AAB"): {D1}})
        self.assertEqual(ingest.state_on(registry["Alpha"], D2), ("AAB", "suspended"))

    def test_daily_name_mismatch_and_null_index_volume(self):
        registry = {"Alpha": instrument(), "Index": instrument("ASI", "index")}
        quotes = ({"AAA": {"name": "Not Alpha", "trade_date": str(TODAY),
                           "current_price": 10, "volume": 20}},
                  {"ASI": {"currentDateTime": "2026-12-23T15:01:00+01:00", "currentPrice": 200}})
        rows, gaps, _ = ingest.collect_daily(registry, quotes, TODAY, NOW)
        self.assertEqual(rows, [("Index", TODAY, None, Decimal(200))])
        self.assertEqual(gaps[0]["symbol"], "AAA")
        quotes[0]["AAA"]["name"] = "Alpha Plc"
        rows, gaps, _ = ingest.collect_daily(registry, quotes, TODAY, NOW,
                                             {"AAA": {"isin": "DIFFERENT"}})
        self.assertEqual(len(rows), 1)
        self.assertIn("ISIN", gaps[0]["reason"])

    def test_reject_stale_snapshot_and_holiday(self):
        market = {"data": {"is_open": False, "raw_status": "AFTER_HOURS", "holiday": None}}
        client = Fake({"ngxdata/market-status": market,
                       "ngxdata/stocks": {"as_of": "2026-12-22T16:30:00+01:00"}})
        with self.assertRaisesRegex(ingest.DataError, "predates"):
            ingest.daily_quotes(client, TODAY, NOW)
        market["data"]["holiday"] = "Holiday"
        self.assertIsNone(ingest.daily_quotes(client, TODAY, NOW))
        with self.assertRaisesRegex(ingest.DataError, "different date"):
            ingest.daily_quotes(client, D2, NOW)

    def test_registry_candidate_does_not_become_active(self):
        registry = {"Alpha": instrument()}
        quotes = ({"AAA": {"name": "Alpha Plc", "trade_date": str(TODAY),
                           "current_price": 10, "volume": 20},
                   "DANGREF": {"name": "Dangote Petroleum Refinery"}}, {})
        rows, gaps, candidates = ingest.collect_daily(registry, quotes, TODAY, NOW)
        self.assertEqual(len(rows), 1)
        self.assertEqual(gaps, [])
        self.assertEqual(candidates[0]["status"], "pending-verification")

    def test_missing_counter_counts_distinct_sessions_only(self):
        missing = [{"symbol": "AAA"}]
        first = ingest.discovery_state({}, missing, [], D1)
        self.assertEqual(ingest.discovery_state(first, missing, [], D1), first)
        second = ingest.discovery_state(first, missing, [], D2)
        third = ingest.discovery_state(second, missing, [], TODAY)
        self.assertEqual(third["missing"]["AAA"]["status"], "review-required")

    def test_entrypoint_free_backfill_dry_run_no_writes(self):
        client = Fake()
        client.tier = "free"
        with patch.object(ingest, "load_registry", return_value={"Alpha": instrument()}), \
             patch.object(ingest, "daily_quotes", return_value=None), \
             patch.object(ingest, "insert_rows") as writes, \
             patch.object(ingest, "existing_rows") as reads, \
             patch.object(ingest, "write_json") as files, \
             patch.object(ingest, "telegram") as telegram:
            result = ingest.main(["--dry-run", "--backfill-from", str(D1)], now=NOW,
                                 client_factory=lambda *a: client)
            self.assertEqual(result, 1)
            for action in (writes, reads, files, telegram):
                action.assert_not_called()

    def test_numeric_invalid_fails_closed(self):
        for bad in (None, "NaN", -1, 0, True):
            with self.assertRaises(ingest.DataError):
                ingest.number(bad, positive=True)
        self.assertEqual(ingest.number(0, integral=True), 0)

    def test_historical_sql_does_not_overwrite(self):
        import sys, types
        from unittest.mock import MagicMock
        extras = types.ModuleType("psycopg2.extras")
        extras.execute_values = MagicMock(return_value=[("Alpha",)])
        pg = types.ModuleType("psycopg2")
        pg.extras = extras
        conn = MagicMock()
        with patch.dict(sys.modules, {"psycopg2": pg, "psycopg2.extras": extras}), \
             patch.object(ingest, "connect_db", return_value=conn):
            result = ingest.insert_rows([("Alpha", TODAY, 1, Decimal(1))],
                                         [("Alpha", D1, 2, Decimal(2))])
            self.assertEqual(result, (1, 1))
            sql = [call.args[1] for call in extras.execute_values.call_args_list]
            self.assertIn("DO NOTHING", sql[0])
            self.assertIn("DO UPDATE", sql[1])
            conn.commit.assert_called_once()

    def test_current_date_valid_when_historical_entitlement_denied(self):
        client = Fake()
        client.tier = "free"
        registry = {"Alpha": instrument()}
        quotes = ({"AAA":{"name":"Alpha Plc","trade_date":str(TODAY),
                           "current_price":10,"volume":20}}, {})
        with patch.object(ingest, "load_registry", return_value=registry), \
             patch.object(ingest, "daily_quotes", return_value=quotes), \
             patch.object(ingest, "load_json", return_value={}), \
             patch.object(ingest, "insert_rows", return_value=(1, 0)) as inserts, \
             patch.object(ingest, "write_json"), patch.object(ingest, "telegram"):
            result = ingest.main(["--backfill-from", str(D1)], now=NOW,
                                 client_factory=lambda *a: client)
            self.assertEqual(result, 1)
            inserts.assert_called_once_with([("Alpha", TODAY, 20, Decimal(10))], [])

    def test_invalid_timestamp_rejected(self):
        with self.assertRaises(ingest.DataError):
            ingest.iso_day("2026-12-23Tgarbage")


if __name__ == "__main__":
    unittest.main()
