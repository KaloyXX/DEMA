"""Tests avec une fausse API : aucun compte ni internet requis. Lancer : pytest"""
import base64
import re
import threading
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer

import pytest
import requests

import engine

import bot as B

NOW = datetime(2026, 12, 28, 12, 2, tzinfo=timezone.utc)
RULES = {"minDealSize": {"value": 0.01}, "minSizeIncrement": {"value": 0.01},
         "minStopOrProfitDistance": {"unit": "PERCENTAGE", "value": 0.01}}


def raw_candles(closes):
    start = NOW.replace(minute=0) - timedelta(hours=len(closes))
    return [{"snapshotTimeUTC": (start + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M:%S"),
             **{k: {"bid": c + d, "ask": c + d} for k, d in
                (("openPrice", 0), ("highPrice", 5), ("lowPrice", -5), ("closePrice", 0))}}
            for i, c in enumerate(closes)]


class FakeClient:
    def __init__(self, closes):
        self.closes, self.orders, self.deleted, self.open = closes, [], [], []
        self.balance = 10000
        self.working, self.updates, self.brackets = [], [], []

    def call(self, method, path, **kw):
        if path == "/accounts":
            return {"accounts": [{"accountId": "1", "currency": "USD",
                                  "balance": {"balance": self.balance}}]}
        if path == "/session":
            return {"accountId": "1"}
        if path == "/positions" and method == "GET":
            return {"positions": self.open}
        if path == "/workingorders" and method == "GET":
            return {"workingOrders": self.working}
        if method == "PUT":
            self.updates.append((path, kw["json"]))
            return {"dealReference": "o_2"}
        if path == "/history/transactions":
            return {"transactions": [
                {"dateUtc": "2026-12-28T10:00:00", "instrumentName": "GOLD", "size": "-5.5", "currency": "USD"},
                {"dateUtc": "2026-12-27T10:00:00", "instrumentName": "BTCUSD", "size": "9", "currency": "USD"}]}
        if path.startswith("/prices/"):
            return {"prices": raw_candles(self.closes)}
        if path.startswith("/markets/"):
            return {"instrument": {"currency": "USD", "lotSize": 1}, "dealingRules": RULES,
                    "snapshot": {"marketStatus": "TRADEABLE", "offer": 2000, "bid": 1999,
                                 "last": 2000, "mark": 2000}}
        if method == "POST":
            if path.endswith("/brackets"):
                self.brackets.append(kw["json"])
            else:
                self.orders.append(kw["json"])
            return {"dealReference": "o_1"}
        if method == "DELETE":
            self.deleted.append(path)
            return {"dealReference": "o_3"}
        return {"dealStatus": "ACCEPTED"}


# 99 bougies en baisse puis un bond : la DEMA 6 repasse au-dessus de la DEMA 25 sur la derniere.
CROSS_UP = [2000 - i for i in range(99)] + [2600]


def test_wall_cell():
    rows = B.chart_data(raw_candles(CROSS_UP))
    cell = B.analyze(rows, 60, NOW)
    assert cell["direction"] == "hausse" and cell["side"] == "ACHAT"
    assert cell["bars"] == 1 and cell["status"] == "tient" and cell["new"]
    risk = cell["entry"] - cell["sl"]
    assert risk > 0 and [round((t - cell["entry"]) / risk, 2) for t in cell["tp"]] == [1, 2, 3.5]
    assert B.analyze(rows[:30], 60, NOW) is None


def test_local_env_load_does_not_override_shell_values(tmp_path, monkeypatch):
    local_env = tmp_path / ".env"
    local_env.write_text("BYBIT_ENV=demo\nDASHBOARD_PASSWORD=local-secret\n", encoding="utf-8")
    monkeypatch.setenv("BYBIT_ENV", "testnet")
    monkeypatch.delenv("DASHBOARD_PASSWORD", raising=False)
    B.load_local_env(local_env)
    assert B.os.environ["BYBIT_ENV"] == "testnet"
    assert B.os.environ["DASHBOARD_PASSWORD"] == "local-secret"


@pytest.mark.parametrize("mode", ["demo", "testnet"])
def test_demo_and_testnet_auto_start_by_default(mode):
    assert B.auto_start_enabled(mode) is True
    assert B.auto_start_enabled(mode, "false") is False


def test_mainnet_stays_paused_without_explicit_opt_in():
    assert B.auto_start_enabled("mainnet") is False
    assert B.auto_start_enabled("mainnet", "true") is True


def test_dashboard_password_optional_only_on_loopback():
    B.validate_dashboard_access("127.0.0.1", "")
    B.validate_dashboard_access("localhost", "")
    with pytest.raises(ValueError):
        B.validate_dashboard_access("0.0.0.0", "")
    with pytest.raises(ValueError):
        B.validate_dashboard_access("0.0.0.0", "too-short")
    B.validate_dashboard_access("0.0.0.0", "long-enough-dashboard-password")


def test_missing_bot_credentials_report_env_variable_names_only():
    with pytest.raises(SystemExit) as exc:
        B.require_bot_api_credentials({"BYBIT_BOT_API_KEY": "", "BYBIT_BOT_API_SECRET": " "})
    assert str(exc.value) == (
        "Configuration incomplète dans .env : renseignez BYBIT_BOT_API_KEY et BYBIT_BOT_API_SECRET."
    )


def test_local_dashboard_does_not_prompt_for_password():
    robot = B.Bot(FakeClient([2000] * 100), ["GOLD"])
    server = ThreadingHTTPServer(("127.0.0.1", 0), B.make_handler(robot, ""))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    http = requests.Session()
    http.trust_env = False
    try:
        response = http.get(f"http://127.0.0.1:{server.server_port}/")
        assert response.status_code == 200
        assert "WWW-Authenticate" not in response.headers
    finally:
        server.shutdown()


def test_size_respects_risk_and_minimum():
    assert B.position_size(10000, 0.5, 20, RULES) == 2.5
    assert B.position_size(10, 0.5, 2000, RULES) == 0


@pytest.mark.parametrize(("value", "expected"), [(None, 1.5), ("2", 2.0), ("0", 0.0)])
def test_trail_atr_setting(value, expected):
    assert B.trail_atr_setting(value) == expected


@pytest.mark.parametrize("value", ["-1", "nan", "inf", "nope"])
def test_trail_atr_setting_rejects_invalid_values(value):
    with pytest.raises(ValueError):
        B.trail_atr_setting(value)


def make_rows(closes, minutes, end=NOW):
    closes = list(closes)
    rows = B.chart_data(raw_candles(closes))
    for i, row in enumerate(rows):
        row["t"] = (end - timedelta(minutes=minutes * (len(rows) - i))).strftime("%Y-%m-%dT%H:%M:%SZ")
    return rows


def engine_bot(h1, daily=(2000,) * 250):
    robot = B.Bot(FakeClient([2000] * 100), ["GOLD"])
    series = {"HOUR": make_rows(h1, 60), "HOUR_4": make_rows([2000] * 250, 240),
              "DAY": make_rows(daily, 1440)}
    robot.chart = lambda epic, res: series[res]
    return robot


# NOW tombe a une heure permise (voir test_entry_hours).
UP = [2000] * 249 + [2100]


def test_entry_hours():
    assert engine.entry_allowed("GOLD", NOW)
    friday = datetime(2027, 1, 1, 15, 0, tzinfo=timezone.utc)
    saturday = datetime(2027, 1, 2, 10, 0, tzinfo=timezone.utc)
    assert not engine.entry_allowed("GOLD", friday) and not engine.entry_allowed("GOLD", saturday)
    assert engine.entry_allowed("BTCUSD", saturday)


def test_paused_by_default_then_one_labelled_order_with_stop_and_three_targets():
    robot = engine_bot(UP)
    robot.tick(NOW)
    assert robot.client.orders == []
    robot.enabled = True
    robot.tick(NOW)
    robot.tick(NOW)
    [order] = robot.client.orders
    assert order["label"] == "DEMA_H1" and order["direction"] == "BUY"
    assert order["size"] == pytest.approx(RULES["minDealSize"]["value"] * 3)
    assert order["stopDistance"] > 0 and "profitDistance" not in order
    [bracket] = robot.client.brackets
    assert len(bracket["takeProfits"]) == 3
    risk = order["stopDistance"]
    assert [round((target - 2000) / risk, 1) for target in bracket["takeProfits"]] == [1, 2, 3.5]


def test_art_trailing_raises_only_long_stop_once_per_closed_h1_and_keeps_tp():
    robot = engine_bot([2000] * 100)
    position = held(robot, "MANUEL", "BUY", 5)
    position["position"].update(positionIdx=0, stopLevel=1970, profitLevel=2050, level=2000)
    robot.client.open = [position]

    assert robot.trail_positions(1.5, NOW) == 1
    assert robot.client.updates == [("/positions/d1", {"stopLevel": 1985.0})]
    assert robot.trail_positions(1.5, NOW) == 0
    assert len(robot.client.updates) == 1


def test_art_trailing_does_not_move_stop_back_or_touch_unstopped_or_other_markets():
    robot = engine_bot([2000] * 100)
    long = held(robot, "MANUEL", "BUY", 5)
    long["position"].update(positionIdx=0, stopLevel=1990, level=2000)
    unstopped = held(robot, "MANUEL", "SELL", 5)
    unstopped["position"].update(dealId="no-sl", positionIdx=0, level=2000)
    outside = held(robot, "MANUEL", "BUY", 5)
    outside["market"]["epic"] = "OTHER"
    outside["position"].update(dealId="other", positionIdx=0, stopLevel=1900, level=2000)
    robot.client.open = [long, unstopped, outside]

    assert robot.trail_positions(1.5, NOW) == 0
    assert robot.client.updates == []


def test_art_trailing_runs_while_dema_is_paused_and_moves_short_stop_down():
    robot = engine_bot([2000] * 100)
    position = held(robot, "MANUEL", "SELL", 5)
    position["position"].update(positionIdx=0, stopLevel=2030, profitLevel=1950, level=2000)
    robot.client.open = [position]
    assert not robot.enabled

    assert robot.trail_positions(1.5, NOW) == 1
    assert robot.client.updates == [("/positions/d1", {"stopLevel": 2015.0})]


def manual(deal="m", upl=0):
    return {"market": {"epic": "GOLD"}, "position": {
        "dealId": deal, "direction": "SELL", "size": 1, "level": 2000, "label": "MANUEL", "upl": upl}}


def test_no_entry_against_d1():
    robot = engine_bot(UP, daily=range(3000, 2750, -1))
    robot.enabled = True
    robot.tick(NOW)
    assert robot.client.orders == []


def test_manual_and_bot_trades_never_cross():
    robot = engine_bot(UP)
    manual_client = FakeClient([2000] * 100)
    manual_client.open = [manual()]
    robot.enabled = True
    robot.tick(NOW)
    assert [o["label"] for o in robot.client.orders] == ["DEMA_H1"]
    assert manual_client.open[0]["position"]["label"] == "MANUEL"
    robot.client.open = [held(robot, "DEMA_H1", "BUY", 1)]
    robot.close_all()
    assert robot.client.deleted == ["/positions/d1"]
    assert manual_client.deleted == []  # le client manuel est indépendant


def test_bot_position_is_read_only_in_trader():
    robot = engine_bot(UP)
    robot.client.open = [dict(held(robot, "DEMA_H1", "BUY", 1))]
    robot.client.open[0]["position"].update(size=1, level=2000)
    with pytest.raises(ValueError):
        robot.close_one({"id": "d1"})


def test_netting_account_pauses_engine():
    robot = engine_bot(UP)
    account = robot.account()
    robot.account = lambda: {**account, "hedging": False}
    robot.enabled = True
    robot.tick(NOW)
    assert not robot.enabled and robot.client.orders == []


def test_engine_does_not_close_positions_on_reversal():
    robot = engine_bot([2000] * 240 + [1990 - 10 * i for i in range(10)])
    opened = (NOW - timedelta(hours=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    robot.client.open = [{"market": {"epic": "GOLD"}, "position": {
        "dealId": "d1", "direction": "BUY", "label": "DEMA_H1", "createdDateUTC": opened}}]
    robot.tick(NOW)
    assert robot.client.deleted == []


def test_daily_loss_of_bot_pauses():
    robot = engine_bot([2000] * 250)
    robot.enabled = True
    robot.client.open = [held(robot, "DEMA_D1", "BUY", 1)]
    robot.tick(NOW)
    robot.client.open[0]["position"]["upl"] = -400
    robot.tick(NOW)
    assert not robot.enabled


def test_dashboard_auth_csrf_and_close():
    fake = FakeClient([2000] * 100)
    fake.open = [{"market": {"epic": "GOLD"},
                  "position": {"dealId": "d1", "direction": "BUY", "size": 1, "level": 2000, "upl": 3,
                               "stopLevel": 1985, "label": "DEMA_H1"}}]
    fake.working = [{"marketData": {"epic": "GOLD"}, "orderLinkId": "dema-tp1-123",
                     "workingOrderData": {"orderLevel": 2015}}]
    robot = B.Bot(fake, ["GOLD"])
    robot.tick(NOW)
    server = ThreadingHTTPServer(("127.0.0.1", 0), B.make_handler(robot, "mot-de-passe-long"))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_port}"
    http = requests.Session()
    http.trust_env = False
    try:
        assert http.get(url + "/healthz").status_code == 200
        assert http.get(url).status_code == 401
        http.headers["Authorization"] = "Basic " + base64.b64encode(b"admin:mot-de-passe-long").decode()
        page = http.get(url)
        assert "DEMA 6/25" in page.text
        assert http.get(url + "/api/state").json()["enabled"] is False
        rows = http.get(url + "/api/chart?epic=GOLD&res=HOUR").json()
        assert len(rows) == 100 and "slow" in rows[-1]
        wall = http.get(url + "/api/dema").json()
        assert len(wall["cells"]["GOLD"]) == 5
        assert wall["real"]["GOLD"] == {"side": "ACHAT", "entry": 2000, "sl": 1985, "tp": None,
                                          "tps": [2015, None, None], "size": 1}
        assert http.get(url + "/api/markers").json()["open"][0]["side"] == "BUY"
        assert http.get(url + "/api/chart?epic=XXX&res=HOUR").status_code == 400
        assert http.post(url + "/start", data={"csrf": "faux"}).status_code == 403
        token = re.search(r'CSRF="([\w-]+)"', page.text).group(1)
        http.post(url + "/close", data={"csrf": token}, allow_redirects=False)
        robot.tick(NOW)
        assert fake.deleted == ["/positions/d1"]
    finally:
        server.shutdown()


def test_manual_dashboard_routes_disabled_without_separate_account():
    robot = B.Bot(FakeClient([2000] * 100), ["GOLD"])
    server = ThreadingHTTPServer(("127.0.0.1", 0), B.make_handler(robot, "mot-de-passe-long"))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    http = requests.Session()
    http.trust_env = False
    http.headers["Authorization"] = "Basic " + base64.b64encode(b"admin:mot-de-passe-long").decode()
    try:
        book = http.get(f"http://127.0.0.1:{server.server_port}/api/book")
        assert book.status_code == 503
        assert book.json()["message"] == "Compte manuel non configuré"
    finally:
        server.shutdown()


def test_dashboard_lists_open_dema_trades():
    fake = FakeClient([2000] * 100)
    fake.working = [
        {"marketData": {"epic": "GOLD"}, "orderLinkId": "dema-tp2-123",
         "workingOrderData": {"orderLevel": 2030}},
        {"marketData": {"epic": "GOLD"}, "orderLinkId": "dema-tp1-122",
         "workingOrderData": {"orderLevel": 2015}},
        {"marketData": {"epic": "GOLD"}, "orderLinkId": "dema-tp3-124",
         "workingOrderData": {"orderLevel": 2052.5}},
    ]
    fake.open = [{"market": {"epic": "GOLD"}, "position": {
        "dealId": "d1", "direction": "BUY", "label": "DEMA_H1", "size": 0.3,
        "level": 2000, "stopLevel": 1985, "upl": 2.5}}]
    robot = B.Bot(fake, ["GOLD"])
    server = ThreadingHTTPServer(("127.0.0.1", 0), B.make_handler(robot, ""))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    http = requests.Session()
    http.trust_env = False
    try:
        rows = http.get(f"http://127.0.0.1:{server.server_port}/api/open-trades").json()
        assert rows == [{"market": "GOLD", "side": "BUY", "size": 0.3, "entry": 2000,
                         "sl": 1985, "tp": None, "tps": [2015, 2030, 2052.5],
                         "tpPlaced": [True, True, True], "current": None,
                 "upl": 2.5, "engine": "DEMA_H1"}]
    finally:
        server.shutdown()


def test_open_dema_trade_gets_indicative_targets_from_h1_atr_at_entry():
    fake = FakeClient([2000] * 100)
    fake.open = [{"market": {"epic": "GOLD"}, "position": {
        "dealId": "d1", "direction": "BUY", "label": "DEMA_H1", "size": 0.3,
        "level": 2000, "stopLevel": 1990, "upl": 2.5,
        "createdDateUTC": NOW.replace(tzinfo=None).isoformat(), "markPrice": 2020}}]
    robot = B.Bot(fake, ["GOLD"])
    server = ThreadingHTTPServer(("127.0.0.1", 0), B.make_handler(robot, ""))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    http = requests.Session()
    http.trust_env = False
    try:
        rows = http.get(f"http://127.0.0.1:{server.server_port}/api/open-trades").json()
        assert rows[0]["tps"] == [2015, 2030, 2052.5]
        assert rows[0]["tpPlaced"] == [False, False, False]
        assert rows[0]["current"] == 2020
    finally:
        server.shutdown()


def test_trades_and_ribbon():
    robot = B.Bot(FakeClient([2000 + i for i in range(200)]), ["GOLD"])
    assert [r["pl"] for r in robot.trades(NOW)] == [9.0, -5.5]
    cell = robot.ribbons(NOW)["GOLD"]["HOUR"]
    assert cell["state"] == 1 and cell["up"] == 5 and cell["width"] > 0
    assert B.ribbon(B.chart_data(raw_candles([2000] * 100)), 60, NOW) is None


def test_setups_and_journal():
    robot = B.Bot(FakeClient([2000 + i for i in range(300)]), ["GOLD"])
    out = robot.setups(NOW)
    assert out["rebounds"]["GOLD"]["HOUR"]["side"] == 1
    assert out["ranges"]["GOLD"]["HOUR"]["status"] in ("aucun", "casse_hausse")
    robot.record(NOW)
    robot.record(NOW)
    assert len(robot.analyses) == 5 and robot.analyses[0]["direction"] in ("hausse", "neutre")


def order(**kw):
    return {"epic": "GOLD", "size": "1", **kw}


def test_every_manual_order_type():
    fake = FakeClient([2000] * 100)
    robot = B.Bot(fake, ["GOLD"])
    for form in (order(kind="buy", sl="1990", tp="2020"), order(kind="sell", sl="2010"),
                 order(kind="buy_limit", level="1980"), order(kind="sell_limit", level="2020"),
                 order(kind="buy_stop", level="2020", expiry="2026-12-30T10:00"),
                 order(kind="sell_stop", level="1980", sl="15", trailing="1")):
        assert robot.place(form, NOW).endswith("accepté")
    assert [(o["direction"], o.get("type")) for o in fake.orders] == [
        ("BUY", None), ("SELL", None), ("BUY", "LIMIT"), ("SELL", "LIMIT"),
        ("BUY", "STOP"), ("SELL", "STOP")]
    assert fake.orders[4]["goodTillDate"] == "2026-12-30T10:00:00"
    assert fake.orders[5]["stopDistance"] == 15 and fake.orders[5]["trailingStop"]


@pytest.mark.parametrize("form", [
    order(kind="buy_limit", level="2010"), order(kind="sell_stop", level="2010"),
    order(kind="buy", sl="2010"), order(kind="sell", tp="2010"), order(kind="buy", size="0.001"),
    order(kind="buy", size="nan"), order(kind="buy_limit"), order(kind="x"),
    order(kind="buy", epic="AUTRE"), order(kind="buy_stop", level="2020", expiry="2020-01-01T00:00")])
def test_bad_manual_order_is_not_sent(form):
    fake = FakeClient([2000] * 100)
    with pytest.raises(ValueError):
        B.Bot(fake, ["GOLD"]).place(form, NOW)
    assert fake.orders == []


def test_duplicate_modify_cancel_and_close():
    fake = FakeClient([2000] * 100)
    fake.open = [{"market": {"epic": "GOLD"}, "position": {
        "dealId": "p1", "direction": "BUY", "size": 1, "level": 1990, "upl": 9}}]
    fake.working = [{"marketData": {"epic": "GOLD"}, "workingOrderData": {
        "dealId": "w1", "direction": "BUY", "orderSize": 1, "orderLevel": 1980,
        "orderType": "LIMIT", "stopDistance": -10}}]
    robot = B.Bot(fake, ["GOLD"])
    robot.place(order(kind="buy"), NOW)
    with pytest.raises(ValueError):
        robot.place(order(kind="buy"), NOW)
    assert robot.book()["orders"][0]["sl"] == 1970
    robot.modify_position({"id": "p1", "sl": "1995", "tp": "2030"})
    robot.modify_order({"id": "w1", "level": "1975", "sl": "1960"}, NOW)
    assert fake.updates == [("/positions/p1", {"stopLevel": 1995, "profitLevel": 2030}),
                            ("/workingorders/w1", {"level": 1975, "stopLevel": 1960})]
    robot.cancel({"id": "w1"})
    robot.close_one({"id": "p1"})
    with pytest.raises(ValueError):
        robot.close_one({"id": "inconnu"})
    assert fake.deleted == ["/workingorders/w1", "/positions/p1"]
    fake.deleted.clear()
    robot.close_all()
    assert fake.deleted == []  # positions et ordres manuels intacts


def test_botdema_rules():
    # hysteresis : etabli a 0,15 ATR, garde jusqu'a 30 % du seuil, retourne a 0,10 ATR
    assert B.dema_states([0.14, 0.16, 0.05, 0.04, 0.2, -0.11], [1] * 6) == [0, 1, 1, 0, 1, -1]
    rows = B.chart_data(raw_candles([2000 + i for i in range(300)]))
    cell = B.ribbon(rows, 60, NOW, B.DEMA_RIBBON, B.dema)
    assert cell["pairs"] == 7 and cell["state"] in (0, 1)
    found = B.price_range(rows, 60, NOW)
    assert found["status"] == "aucun" and 0 <= found["score"] <= 6


def held(robot, label, side, hours):
    opened = (NOW - timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {"market": {"epic": "GOLD"},
            "position": {"dealId": "d1", "direction": side, "label": label, "createdDateUTC": opened}}


def test_simple_rebound_is_held_then_friday_closes():
    # longue hausse, puis petit repli : la DEMA se retourne mais la cloture reste au-dessus de l'EMA 89
    closes = [1500 + 2 * i for i in range(244)] + [1986 - 6 * i for i in range(1, 7)]
    robot = engine_bot(closes, daily=range(1500, 1750))
    position = held(robot, "DEMA_H1", "BUY", 30)
    assert engine.states_of(robot.chart("GOLD", "HOUR"))[1][-1] == -1
    assert engine.exit_reason(robot, position, "DEMA_H1", NOW) is None
    friday = datetime(2027, 1, 1, 20, 5, tzinfo=timezone.utc)
    assert engine.exit_reason(robot, position, "DEMA_H1", friday) == "cloture du vendredi"
    assert engine.exit_reason(robot, held(robot, "DEMA_D1", "BUY", 30), "DEMA_D1", friday) is None


def test_d1_cross_is_taken_only_if_after_start():
    daily = [3000 - i for i in range(249)] + [3200]
    robot = engine_bot([2000] * 250, daily=daily)
    robot.started = NOW - timedelta(days=5)
    assert engine.signal(robot, "GOLD", "DEMA_D1", NOW)[0] == 1
    assert engine.exit_reason(robot, held(robot, "DEMA_D1", "SELL", 30), "DEMA_D1", NOW) == "croisement inverse"
    robot.started = NOW + timedelta(days=1)
    assert engine.signal(robot, "GOLD", "DEMA_D1", NOW) is None


def test_levels_do_not_move_with_new_candles(monkeypatch):
    robot = B.Bot(FakeClient([2000] * 100), ["GOLD"])
    closes = [2000 + i for i in range(260)]

    def level(states, cut=0):
        rows = make_rows(closes[:len(states)], 60)[cut:]
        monkeypatch.setattr(B, "dema_states", lambda gaps, atrs: states[cut:])
        robot.chart = lambda epic, res: rows
        cell = robot.wall(NOW)["cells"]["GOLD"]["HOUR"]
        return cell["side"], cell["entry"], cell["sl"], tuple(cell["tp"])

    trend = [0] * 80 + [1] * 60
    first = level(trend)
    assert level(trend + [1]) == first  # nouvelle bougie
    assert level(trend + [0] * 20) == first  # passage en fusion
    assert level(trend + [0] * 20 + [1] * 20) == first  # reprise
    assert level(trend + [0] * 20 + [1] * 20, cut=100) == first  # debut sorti de l'historique
    assert level(trend + [-1] * 5)[0] == "VENTE"  # seul un retournement change les niveaux
