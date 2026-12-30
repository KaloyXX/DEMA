"""Tests de l'adaptateur Bybit avec une session HTTP simulée."""
import json
import time
from urllib.parse import parse_qs, urlsplit

import bybit


class FakeResponse:
    def __init__(self, result=None, ret_code=0, ret_msg="OK", server_time=None):
        self.data = {"retCode": ret_code, "retMsg": ret_msg, "result": result or {}}
        if server_time is not None:
            self.data["time"] = server_time

    def raise_for_status(self):
        pass

    def json(self):
        return self.data


class FakeSession:
    def __init__(self):
        self.requests = []
        self.reject_next_auth_for_time = False
        self.stop_loss = "1985"

    def request(self, method, url, **kwargs):
        self.requests.append((method, url, kwargs))
        path = urlsplit(url).path
        if path.endswith("/market/time"):
            return FakeResponse({"timeSecond": str(int(time.time()) + 8)},
                                server_time=int(time.time() * 1000) + 8000)
        if path.endswith("/account/wallet-balance") and self.reject_next_auth_for_time:
            self.reject_next_auth_for_time = False
            return FakeResponse(ret_code=10002, ret_msg="invalid request timestamp")
        if path.endswith("/market/instruments-info"):
            return FakeResponse({"list": [{
                "status": "Trading", "quoteCoin": "USDT", "contractType": "LinearPerpetual",
                "lotSizeFilter": {"minOrderQty": "0.001", "qtyStep": "0.001", "maxOrderQty": "100",
                                  "maxMktOrderQty": "20", "minNotionalValue": "5"},
                "priceFilter": {"tickSize": "0.01"}}]})
        if path.endswith("/market/tickers"):
            return FakeResponse({"list": [{"bid1Price": "1999.9", "ask1Price": "2000.1",
                                             "lastPrice": "2000.05", "ts": "1798635600000"}]})
        if path.endswith("/market/kline"):
            return FakeResponse({"list": [
                ["1798639200000", "2001", "2002", "2000", "2001.5", "3"],
                ["1798635600000", "1999", "2000", "1998", "1999.5", "2"]]})
        if path.endswith("/position/list"):
            return FakeResponse({"list": [{"size": "0.300", "side": "Buy", "positionIdx": 0,
                                              "avgPrice": "2000", "stopLoss": self.stop_loss, "unrealisedPnl": "3",
                                              "createdTime": "1798635600000"}]})
        if path.endswith("/order/create"):
            return FakeResponse({"orderId": f"order-{len(self.requests)}"})
        if path.endswith("/position/trading-stop"):
            return FakeResponse({"category": "linear"})
        if path.endswith("/account/wallet-balance"):
            return FakeResponse({"list": [{"totalEquity": "2500", "coin": []}]})
        return FakeResponse({"list": []})


def client():
    session = FakeSession()
    return bybit.BybitClient("test-key", "test-secret", ["GOLD"], session=session), session


def test_bybit_environment_domains():
    demo = bybit.BybitClient("key", "secret", ["GOLD"], mode="demo")
    testnet = bybit.BybitClient("key", "secret", ["GOLD"], mode="testnet")
    assert demo.base_url == "https://api-demo.bybit.com"
    assert demo._stream_url == "wss://stream.bybit.com/v5/public/linear"
    assert testnet.base_url == "https://api-testnet.bybit.com"
    try:
        bybit.BybitClient("key", "secret", ["GOLD"], mode="unknown")
    except ValueError as exc:
        assert "BYBIT_ENV" in str(exc)
    else:
        raise AssertionError("Unknown Bybit environment should be rejected")


def test_market_and_candles_map_gold_to_bybit_linear_symbol():
    api, session = client()
    market = api.call("GET", "/markets/GOLD")
    assert market["instrument"]["currency"] == "USDT"
    assert market["dealingRules"]["minDealSize"]["value"] == 0.003
    assert market["dealingRules"]["maxDealSize"]["value"] == 20
    assert all("symbol=XAUUSDT" in url for _, url, _ in session.requests)

    candles = api.call("GET", "/prices/GOLD", params={"resolution": "HOUR", "max": 2})["prices"]
    assert [row["closePrice"]["bid"] for row in candles] == [1999.5, 2001.5]


def test_ticker_returns_current_bybit_last_trade():
    api, session = client()
    ticker = api.call("GET", "/tickers/GOLD")
    assert {k: ticker[k] for k in ("symbol", "last", "bid", "mark", "ask", "time", "source")} == {
        "symbol": "GOLD", "last": 2000.05, "bid": 1999.9, "mark": 2000.05,
        "ask": 2000.1, "time": 1798635600000, "source": "rest"}
    assert ticker["ageMs"] >= 0
    assert "symbol=XAUUSDT" in session.requests[-1][1]


def test_fresh_websocket_ticker_is_used_and_exposes_feed_age():
    api, session = client()
    with api._ticker_lock:
        api._live_tickers["GOLD"] = {"symbol": "GOLD", "last": 2010.0, "bid": 2009.9,
            "ask": 2010.1, "time": int(time.time() * 1000), "received": time.time(),
            "source": "websocket"}

    ticker = api.call("GET", "/tickers/GOLD")
    assert ticker["last"] == 2010.0 and ticker["source"] == "websocket"
    assert ticker["ageMs"] < 1000
    market = api.call("GET", "/markets/GOLD")
    assert market["snapshot"]["bid"] == 2009.9
    assert market["snapshot"]["quoteSource"] == "websocket"
    assert not any(urlsplit(url).path.endswith("/market/tickers") for _, url, _ in session.requests)

def test_order_reference_market_snapshot_uses_same_fresh_websocket_quote():
    api, session = client()
    with api._ticker_lock:
        api._live_tickers["GOLD"] = {"symbol": "GOLD", "last": 2010.0, "bid": 2009.9,
            "ask": 2010.1, "time": int(time.time() * 1000), "received": time.time(),
            "source": "websocket", "version": 1}

    snapshot = api.call("GET", "/markets/GOLD")["snapshot"]
    assert (snapshot["bid"], snapshot["offer"], snapshot["last"]) == (2009.9, 2010.1, 2010.0)
    assert snapshot["quoteSource"] == "websocket" and snapshot["quoteAgeMs"] < 1000
    assert not any(urlsplit(url).path.endswith("/market/tickers") for _, url, _ in session.requests)


def test_wallet_reports_one_way_mode_and_auth_headers():
    api, session = client()
    account = api.call("GET", "/accounts")["accounts"][0]
    assert account["balance"]["balance"] == 2500
    assert account["hedging"] is False
    headers = session.requests[-1][2]["headers"]
    assert headers["X-BAPI-API-KEY"] == "test-key"
    assert len(headers["X-BAPI-SIGN"]) == 64


def test_timestamp_error_syncs_server_clock_and_retries_once():
    api, session = client()
    session.reject_next_auth_for_time = True

    account = api.call("GET", "/accounts")["accounts"][0]
    assert account["balance"]["balance"] == 2500
    wallet_requests = [(url, kwargs) for _, url, kwargs in session.requests
                       if urlsplit(url).path.endswith("/account/wallet-balance")]
    assert len(wallet_requests) == 2
    assert any(urlsplit(url).path.endswith("/market/time") for _, url, _ in session.requests)
    signed_timestamp = int(wallet_requests[-1][1]["headers"]["X-BAPI-TIMESTAMP"])
    assert abs(signed_timestamp - int(time.time() * 1000)) >= 7000


def test_entry_order_and_three_reduce_only_tp_tranches():
    api, session = client()
    api.call("GET", "/markets/GOLD")
    created = api.call("POST", "/positions", json={
        "epic": "GOLD", "direction": "BUY", "size": 0.3, "stopDistance": 15, "label": "DEMA_H1"})
    assert created["dealReference"]
    entry = next(json.loads(kwargs["data"]) for method, url, kwargs in session.requests
                 if urlsplit(url).path.endswith("/order/create"))
    assert entry["symbol"] == "XAUUSDT" and entry["side"] == "Buy"
    assert entry["positionIdx"] == 0 and entry["stopLoss"] == "1985.1"

    api.call("POST", "/positions/GOLD:0/brackets", json={
        "stopLevel": 1985, "takeProfits": [2015, 2030, 2052.5], "size": 0.3})
    payloads = [json.loads(kwargs["data"]) for method, url, kwargs in session.requests
                if urlsplit(url).path.endswith("/order/create")]
    take_profits = payloads[1:]
    assert [item["qty"] for item in take_profits] == ["0.1", "0.1", "0.1"]
    assert [item["price"] for item in take_profits] == ["2015", "2030", "2052.5"]
    assert all(item["reduceOnly"] and item["symbol"] == "XAUUSDT" for item in take_profits)


def test_position_stop_update_rounds_to_tick_and_does_not_send_take_profit():
    api, session = client()
    api.call("PUT", "/positions/GOLD:0", json={"stopLevel": 1985.129})
    payload = next(json.loads(kwargs["data"]) for method, url, kwargs in session.requests
                   if urlsplit(url).path.endswith("/position/trading-stop"))
    assert payload["stopLoss"] == "1985.12"
    assert "takeProfit" not in payload


def test_zero_stop_from_bybit_is_treated_as_no_existing_stop():
    api, session = client()
    session.stop_loss = "0"
    rows = api.call("GET", "/positions")["positions"]
    assert rows and rows[0]["position"]["stopLevel"] is None
