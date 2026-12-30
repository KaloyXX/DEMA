"""Faux serveur cTrader : verifie les messages envoyes et la lecture des reponses."""
import json
import queue
import time
from datetime import datetime, timezone

import pytest

import bot as B
import ctrader as C

NOW_MS = lambda: int(time.time() * 1000)


class Server:
    """Imite la connexion WebSocket : send() prepare la reponse, recv() la rend."""

    def __init__(self):
        self.inbox, self.sent, self.reject, self.silent = queue.Queue(), [], None, False
        self.positions, self.orders, self.deals = [], [], []

    def push(self, kind, payload, ident=None):
        self.inbox.put(json.dumps({"clientMsgId": ident, "payloadType": kind, "payload": payload}))

    def recv(self):
        return self.inbox.get()

    def close(self):
        self.inbox.put("")

    def send(self, text):
        m = json.loads(text)
        kind, p, ident = m["payloadType"], m["payload"], m["clientMsgId"]
        self.sent.append((kind, p))
        reply = lambda data, answer=kind + 1: self.push(answer, data, ident)
        event = lambda what: self.push(C.EXECUTION, {"executionType": what}, ident)
        if kind in (C.APP_AUTH, C.ACCOUNT_AUTH):
            reply({})
        elif kind == C.ACCOUNTS:
            reply({"ctidTraderAccount": [{"ctidTraderAccountId": "9", "isLive": True},
                                         {"ctidTraderAccountId": "7", "isLive": False}]})
        elif kind == C.ASSETS:
            reply({"asset": [{"assetId": "1", "name": "USD"}, {"assetId": "2", "name": "XAU"}]})
        elif kind == C.SYMBOLS:
            reply({"symbol": [{"symbolId": "41", "symbolName": "XAUUSD", "baseAssetId": "2", "quoteAssetId": "1"}]})
        elif kind == C.SYMBOL_BY_ID:
            reply({"symbol": [{"symbolId": "41", "digits": 2, "minVolume": "100", "stepVolume": "100",
                               "maxVolume": "1000000", "lotSize": "10000"}]})
        elif kind == C.SUBSCRIBE_SPOTS:
            reply({})
            self.push(C.SPOT, {"symbolId": "41", "bid": "200000000", "ask": "200050000", "timestamp": str(NOW_MS())})
        elif kind == C.TRADER:
            reply({"trader": {"balance": "1000000", "moneyDigits": 2, "depositAssetId": "1"}}, 2122)
        elif kind == C.PNL:
            reply({"moneyDigits": 2, "positionUnrealizedPnL": [{"positionId": "5", "netUnrealizedPnL": "1234"}]})
        elif kind == C.RECONCILE:
            reply({"position": self.positions, "order": self.orders})
        elif kind == C.TRENDBARS:
            reply({"trendbar": [{"low": "199900000", "deltaOpen": "100000", "deltaHigh": "300000",
                                 "deltaClose": "200000", "utcTimestampInMinutes": 29000000, "volume": "12"}]}, 2138)
        elif kind == C.DEALS:
            reply({"deal": self.deals, "hasMore": False}, 2134)
        elif kind in (C.NEW_ORDER, C.CLOSE_POSITION, C.CANCEL_ORDER, C.AMEND_SLTP, C.AMEND_ORDER):
            if self.silent:
                return
            if self.reject:
                return self.push(C.ORDER_ERROR, {"errorCode": self.reject}, ident)
            if kind == C.NEW_ORDER:
                event(C.ACCEPTED)
                if p["orderType"] == 1:
                    event(C.FILLED)
            else:
                event({C.CLOSE_POSITION: C.FILLED, C.CANCEL_ORDER: C.CANCELLED}.get(kind, C.REPLACED))

    def of(self, kind):
        return [p for k, p in self.sent if k == kind]


@pytest.fixture
def server():
    return Server()


@pytest.fixture
def client(server):
    return C.CTraderClient("id", "secret", "token", epics=["GOLD"], connect=lambda: server,
                           timeout=1, history_pause=0)


POSITION = {"positionId": "5", "price": 1990.0, "stopLoss": 1980.0, "takeProfit": 2030.0,
            "tradeData": {"symbolId": "41", "volume": "200", "tradeSide": "BUY" and 1,
                          "openTimestamp": "1700000000000"}}


def test_demo_address_and_demo_account(client, server):
    assert C.URL.startswith("wss://demo.ctraderapi.com")
    assert client.call("GET", "/session") == {"accountId": "7"}


def test_account_market_and_prices(client, server):
    account = client.call("GET", "/accounts")["accounts"][0]
    assert account["currency"] == "USD" and account["balance"]["balance"] == 10012.34
    market = client.call("GET", "/markets/GOLD")
    assert market["snapshot"] == {"bid": 2000.0, "offer": 2000.5, "marketStatus": "TRADEABLE"}
    assert market["instrument"]["lotSize"] == 1 and market["dealingRules"]["minDealSize"]["value"] == 1
    bar = client.call("GET", "/prices/GOLD", params={"resolution": "HOUR", "max": 200})["prices"][0]
    assert (bar["openPrice"]["bid"], bar["highPrice"]["bid"], bar["lowPrice"]["bid"],
            bar["closePrice"]["ask"]) == (2000.0, 2002.0, 1999.0, 2001.0)


def test_market_order_sends_distances_and_volume_in_cents(client, server):
    robot = B.Bot(client, ["GOLD"])
    robot.place({"epic": "GOLD", "kind": "buy", "size": "2", "sl": "1990", "tp": "2020"})
    order = server.of(C.NEW_ORDER)[0]
    assert order["volume"] == 200 and order["orderType"] == 1 and order["tradeSide"] == 1
    assert order["relativeStopLoss"] == 1050000 and order["relativeTakeProfit"] == 1950000
    assert "stopLoss" not in order


def test_pending_order_sends_levels(client, server):
    B.Bot(client, ["GOLD"]).place({"epic": "GOLD", "kind": "sell_limit", "size": "1", "level": "2010", "sl": "2020"})
    order = server.of(C.NEW_ORDER)[0]
    assert order["limitPrice"] == 2010 and order["stopLoss"] == 2020 and order["tradeSide"] == 2


def test_book_modify_close_cancel(client, server):
    server.positions = [POSITION]
    server.orders = [{"orderId": "8", "orderType": 3, "stopPrice": 2020.0, "stopLoss": 2000.0,
                      "tradeData": {"symbolId": "41", "volume": "100", "tradeSide": 1}},
                     {"orderId": "9", "orderType": 4, "closingOrder": True, "tradeData": {"symbolId": "41"}}]
    book = B.Bot(client, ["GOLD"]).book()
    assert book["positions"][0]["size"] == 2 and book["positions"][0]["upl"] == 12.34
    assert [(o["id"], o["kind"], o["sl"]) for o in book["orders"]] == [("8", "STOP", 2000.0)]
    client.call("PUT", "/positions/5", json={"stopLevel": 1985})
    assert server.of(C.AMEND_SLTP)[0] == {"ctidTraderAccountId": 7, "positionId": 5,
                                          "stopLoss": 1985, "takeProfit": 2030.0}
    client.call("PUT", "/workingorders/8", json={"level": 2025.0})
    assert server.of(C.AMEND_ORDER)[0]["stopPrice"] == 2025 and server.of(C.AMEND_ORDER)[0]["stopLoss"] == 2005
    client.call("DELETE", "/positions/5")
    assert server.of(C.CLOSE_POSITION)[0]["volume"] == 200
    client.call("DELETE", "/workingorders/8")
    assert server.of(C.CANCEL_ORDER)[0]["orderId"] == 8


def test_rejected_or_silent_order_is_sent_once(client, server):
    body = {"epic": "GOLD", "direction": "BUY", "size": 1, "stopDistance": 10}
    server.reject = "NOT_ENOUGH_MONEY"
    with pytest.raises(C.BrokerError, match="NOT_ENOUGH_MONEY"):
        client.call("POST", "/positions", json=body)
    server.reject, server.silent = None, True
    with pytest.raises(TimeoutError):
        client.call("POST", "/positions", json=body)
    assert len(server.of(C.NEW_ORDER)) == 2


def test_history_is_net_of_costs(client, server):
    server.deals = [{"dealId": "1", "symbolId": "41", "executionTimestamp": str(NOW_MS() - 60000),
                     "closePositionDetail": {"grossProfit": "5000", "swap": "-100", "commission": "-200",
                                             "moneyDigits": 2}}]
    rows = client.call("GET", "/history/transactions", params={
        "from": "2026-09-30T00:00:00", "to": "2026-12-29T00:00:00"})["transactions"]
    assert len(rows) == 1 and float(rows[0]["size"]) == 47.0 and rows[0]["instrumentName"] == "GOLD"
    assert len(server.of(C.DEALS)) == 13


def test_reconnects_after_a_cut(server):
    servers = [server, Server()]
    client = C.CTraderClient("id", "secret", "token", epics=["GOLD"],
                             connect=lambda: servers.pop(0), timeout=1)
    client.call("GET", "/session")
    server.close()
    for _ in range(100):
        if client.socket is None:
            break
        time.sleep(0.01)
    assert client.call("GET", "/session") == {"accountId": "7"} and not servers
