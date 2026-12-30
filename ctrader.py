"""Connexion cTrader Open API (JSON sur WebSocket), comptes DEMO uniquement.

CTraderClient.call(methode, chemin) repond avec les memes formes de donnees que celles
attendues par bot.py : la strategie et le tableau de bord ne connaissent pas cTrader.
Les tailles sont en unites (onces d'or, BTC, ETH), pas en lots.
"""
import itertools
import json
import logging
import queue
import threading
import time
from datetime import datetime, timedelta, timezone

log = logging.getLogger("ctrader")

# Adresse de la demo, volontairement fixe : ce code ne peut pas toucher un compte reel.
URL = "wss://demo.ctraderapi.com:5036"

HEARTBEAT, APP_AUTH, ACCOUNT_AUTH, NEW_ORDER, CANCEL_ORDER, AMEND_ORDER = 51, 2100, 2102, 2106, 2108, 2109
AMEND_SLTP, CLOSE_POSITION, ASSETS, SYMBOLS, SYMBOL_BY_ID, TRADER = 2110, 2111, 2112, 2114, 2116, 2121
RECONCILE, EXECUTION, SUBSCRIBE_SPOTS, SPOT, ORDER_ERROR, DEALS = 2124, 2126, 2127, 2131, 2132, 2133
TRENDBARS, ERROR, COMMON_ERROR, ACCOUNTS, PNL = 2137, 2142, 50, 2149, 2187

ACCEPTED, FILLED, REPLACED, CANCELLED, REJECTED, CANCEL_REJECTED = 2, 3, 4, 5, 7, 8
PARTIAL_FILL = 11
BUY, SELL = 1, 2
LIMIT, STOP, STOP_LIMIT = 2, 3, 6
PERIODS = {"MINUTE_5": (5, 5), "MINUTE_15": (7, 15), "MINUTE_30": (8, 30), "HOUR": (9, 60),
           "HOUR_4": (10, 240), "DAY": (12, 1440)}
NAMES = {"GOLD": ("XAUUSD", "GOLD"), "BTCUSD": ("BTCUSD",), "ETHUSD": ("ETHUSD",)}


class BrokerError(Exception):
    """Refus renvoye par cTrader, avec son code d'erreur."""


def open_socket():
    import websocket  # paquet websocket-client
    return websocket.create_connection(URL, timeout=60)


def iso(milliseconds):
    return datetime.fromtimestamp(milliseconds / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def millis(text):
    return int(datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp() * 1000)


def plain(name):
    return name.upper().replace("/", "").replace(" ", "")


class CTraderClient:
    def __init__(self, client_id, secret, token, account_id=None, epics=tuple(NAMES),
                 names=None, connect=open_socket, timeout=20, history_pause=0.25):
        self.client_id, self.secret, self.token = client_id, secret, token
        self.account_id = int(account_id) if account_id else None
        self.epics, self.names = list(epics), names or {}
        self.connect_socket, self.timeout, self.history_pause = connect, timeout, history_pause
        self.lock = threading.RLock()  # partage entre le robot et la page web
        self.socket, self.waiting, self.ids = None, {}, itertools.count(1)
        self.quotes, self.symbols, self.assets, self.results = {}, {}, {}, {}
        self.last_history = 0

    # ---- transport -----------------------------------------------------------------
    def _send(self, kind, payload, ident=None):
        self.socket.send(json.dumps({"clientMsgId": ident or f"d{next(self.ids)}",
                                     "payloadType": kind, "payload": payload}))

    def _read(self, sock):
        try:
            while True:
                text = sock.recv()
                if not text:
                    break
                message = json.loads(text)
                if message["payloadType"] == SPOT:
                    self._spot(message["payload"])
                    continue
                box = self.waiting.get(message.get("clientMsgId"))
                if box:
                    box.put(message)
        except Exception:
            log.warning("Connexion cTrader coupee", exc_info=True)
        if self.socket is sock:
            self._drop()

    def _beat(self, sock):
        while self.socket is sock:
            time.sleep(10)
            try:
                if self.socket is sock:
                    self._send(HEARTBEAT, {})
            except Exception:
                self._drop()

    def _drop(self):
        sock, self.socket = self.socket, None
        self.quotes = {}
        for box in list(self.waiting.values()):
            box.put(None)
        if sock:
            try:
                sock.close()
            except Exception:
                pass

    def _request(self, kind, payload, done=lambda m: True):
        """Envoie une fois et attend la reponse. N'envoie jamais deux fois le meme ordre."""
        ident = f"d{next(self.ids)}"
        box = self.waiting[ident] = queue.Queue()
        try:
            self._send(kind, payload, ident)
            end = time.monotonic() + self.timeout
            while True:
                try:
                    message = box.get(timeout=max(0.01, end - time.monotonic()))
                except queue.Empty:
                    raise TimeoutError("cTrader ne repond pas")
                if message is None:
                    raise ConnectionError("Connexion cTrader coupee")
                data = message.get("payload", {})
                if message["payloadType"] in (ERROR, ORDER_ERROR, COMMON_ERROR) or (
                        message["payloadType"] == EXECUTION
                        and int(data["executionType"]) in (REJECTED, CANCEL_REJECTED)):
                    raise BrokerError(data.get("errorCode", "ORDRE_REJETE"))
                if done(message):
                    return data
        finally:
            self.waiting.pop(ident, None)

    def _account(self, kind, payload=None, done=lambda m: True):
        return self._request(kind, {"ctidTraderAccountId": self.account_id, **(payload or {})}, done)

    def _connect(self):
        if self.socket:
            return
        sock = self.socket = self.connect_socket()
        try:
            threading.Thread(target=self._read, args=(sock,), daemon=True).start()
            self._request(APP_AUTH, {"clientId": self.client_id, "clientSecret": self.secret})
            if not self.account_id:
                found = self._request(ACCOUNTS, {"accessToken": self.token}).get("ctidTraderAccount", [])
                demo = [a for a in found if not a.get("isLive")]
                if not demo:
                    raise BrokerError("AUCUN_COMPTE_DEMO")
                self.account_id = int(demo[0]["ctidTraderAccountId"])
            self._account(ACCOUNT_AUTH, {"accessToken": self.token})
            self._load_symbols()
            threading.Thread(target=self._beat, args=(sock,), daemon=True).start()
        except Exception:
            self._drop()
            raise

    def _load_symbols(self):
        self.assets = {int(a["assetId"]): a["name"] for a in self._account(ASSETS)["asset"]}
        listed = self._account(SYMBOLS)["symbol"]
        by_name = {plain(s.get("symbolName", "")): s for s in listed}
        found = {}
        for epic in self.epics:
            wanted = [self.names[epic]] if self.names.get(epic) else NAMES.get(epic, (epic,))
            light = next((by_name[plain(n)] for n in wanted if plain(n) in by_name), None)
            if light:
                found[int(light["symbolId"])] = (epic, light)
            else:
                log.error("Symbole introuvable chez le courtier pour %s", epic)
        if not found:
            raise BrokerError("SYMBOLES_INTROUVABLES")
        full = self._account(SYMBOL_BY_ID, {"symbolId": list(found)})["symbol"]
        self.symbols = {}
        for s in full:
            epic, light = found[int(s["symbolId"])]
            self.symbols[epic] = {**s, "id": int(s["symbolId"]), "quote": self.assets[int(light["quoteAssetId"])]}
        self._account(SUBSCRIBE_SPOTS, {"symbolId": list(found), "subscribeToSpotTimestamp": True})

    def _spot(self, data):
        quote = self.quotes.setdefault(int(data["symbolId"]), {})
        for key in ("bid", "ask"):
            if data.get(key):  # seul le cote qui a change est envoye
                quote[key] = int(data[key]) / 100000
        quote["time"] = int(data.get("timestamp") or time.time() * 1000)

    # ---- outils --------------------------------------------------------------------
    def _symbol(self, epic):
        if epic not in self.symbols:
            raise BrokerError("SYMBOLE_INTROUVABLE")
        return self.symbols[epic]

    def _epic(self, symbol_id):
        return next((e for e, s in self.symbols.items() if s["id"] == int(symbol_id)), str(symbol_id))

    def _price(self, symbol):
        end = time.monotonic() + 3
        while True:
            quote = self.quotes.get(symbol["id"], {})
            if "bid" in quote and "ask" in quote:
                return quote
            if time.monotonic() > end:
                raise BrokerError("COURS_INDISPONIBLE")
            time.sleep(0.05)

    def _history(self):
        """cTrader limite les demandes d'historique a quelques-unes par seconde."""
        time.sleep(max(0, self.history_pause - (time.monotonic() - self.last_history)))
        self.last_history = time.monotonic()

    def _round(self, symbol, price):
        return round(price, int(symbol["digits"]))

    def _relative(self, symbol, distance):
        unit = 10 ** max(0, 5 - int(symbol["digits"]))
        return int(round(abs(distance) * 100000 / unit)) * unit

    # ---- interface utilisee par bot.py ----------------------------------------------
    def call(self, method, path, **kwargs):
        with self.lock:
            self._connect()
            parts = path.strip("/").split("/")
            head, ident = parts[0], parts[1] if len(parts) > 1 else None
            body, params = kwargs.get("json") or {}, kwargs.get("params") or {}
            if head == "session":
                return {"accountId": str(self.account_id)}
            if head == "accounts":
                return self._accounts()
            if head == "confirms":
                return self.results.pop(ident, {"dealStatus": "UNKNOWN"})
            if head == "markets":
                return self._market(ident)
            if head == "prices":
                return self._prices(ident, params)
            if head == "history":
                return self._transactions(params)
            if head == "positions":
                if method == "GET":
                    return self._positions()
                if method == "POST":
                    return self._new_order(body, None)
                if method == "PUT":
                    return self._amend_position(ident, body)
                return self._close(ident)
            if head == "workingorders":
                if method == "GET":
                    return self._orders()
                if method == "POST":
                    return self._new_order(body, {"LIMIT": LIMIT, "STOP": STOP}[body["type"]])
                if method == "PUT":
                    return self._amend_order(ident, body)
                self._account(CANCEL_ORDER, {"orderId": int(ident)},
                              lambda m: int(m["payload"].get("executionType", 0)) == CANCELLED)
                return self._done()
            raise ValueError("chemin inconnu : " + path)

    def _done(self):
        ref = f"r{next(self.ids)}"
        self.results[ref] = {"dealStatus": "ACCEPTED"}
        return {"dealReference": ref}

    def _reconcile(self):
        return self._account(RECONCILE)

    def _pnl(self):
        data = self._account(PNL)
        scale = 10 ** int(data.get("moneyDigits", 2))
        return {int(p["positionId"]): int(p["netUnrealizedPnL"]) / scale
                for p in data.get("positionUnrealizedPnL", [])}

    def _accounts(self):
        trader = self._account(TRADER)["trader"]
        balance = int(trader["balance"]) / 10 ** int(trader.get("moneyDigits", 2))
        equity = balance + sum(self._pnl().values())
        return {"accounts": [{"accountId": str(self.account_id),
                              "currency": self.assets[int(trader["depositAssetId"])],
                              "hedging": trader.get("accountType", 0) in (0, "HEDGED"),
                              "balance": {"balance": round(equity, 2)}}]}

    def _market(self, epic):
        symbol = self._symbol(epic)
        price = self._price(symbol)
        fresh = time.time() * 1000 - price["time"] < 300000
        rules = {"minDealSize": {"value": int(symbol["minVolume"]) / 100},
                 "minSizeIncrement": {"value": int(symbol["stepVolume"]) / 100},
                 "maxDealSize": {"value": int(symbol["maxVolume"]) / 100}}
        distance = int(symbol.get("slDistance", 0))
        if distance:
            percent = int(symbol.get("distanceSetIn", 1)) == 2
            rules["minStopOrProfitDistance"] = {
                "unit": "PERCENTAGE" if percent else "POINTS",
                "value": distance if percent else distance / 10 ** int(symbol["digits"])}
        return {"instrument": {"currency": symbol["quote"], "lotSize": 1,
                               "unitsPerLot": int(symbol.get("lotSize", 100)) / 100,
                               "guaranteedStopAllowed": False},
                "dealingRules": rules,
                "snapshot": {"bid": price["bid"], "offer": price["ask"],
                             "marketStatus": "TRADEABLE" if fresh and not int(symbol.get("tradingMode", 0))
                             else "CLOSED"}}

    def _prices(self, epic, params):
        symbol = self._symbol(epic)
        period, minutes = PERIODS[params["resolution"]]
        count, now = int(params.get("max", 200)), int(time.time() * 1000)
        longest = 35 if minutes <= 5 else 240 if minutes <= 60 else 360  # jours par demande
        span = min(timedelta(minutes=minutes * count * 2) + timedelta(days=5), timedelta(days=longest))
        self._history()
        data = self._account(TRENDBARS, {"symbolId": symbol["id"], "period": period, "count": count,
                                         "fromTimestamp": now - int(span.total_seconds() * 1000),
                                         "toTimestamp": now})
        rows = []
        for b in sorted(data.get("trendbar", []), key=lambda b: int(b["utcTimestampInMinutes"]))[-count:]:
            low = int(b["low"])
            value = lambda extra: {k: (low + int(extra)) / 100000 for k in ("bid", "ask")}
            rows.append({"snapshotTimeUTC": iso(int(b["utcTimestampInMinutes"]) * 60000),
                         "openPrice": value(b.get("deltaOpen", 0)), "highPrice": value(b.get("deltaHigh", 0)),
                         "lowPrice": value(0), "closePrice": value(b.get("deltaClose", 0)),
                         "lastTradedVolume": int(b.get("volume", 0))})
        return {"prices": rows}

    def _positions(self):
        found, pnl = self._reconcile().get("position", []), self._pnl()
        out = []
        for p in found:
            trade, level, stop = p["tradeData"], p.get("price"), p.get("stopLoss")
            out.append({"market": {"epic": self._epic(trade["symbolId"])}, "position": {
                "dealId": str(p["positionId"]), "direction": "BUY" if int(trade["tradeSide"]) == BUY else "SELL",
                "size": int(trade["volume"]) / 100, "level": level, "stopLevel": stop,
                "profitLevel": p.get("takeProfit"), "upl": pnl.get(int(p["positionId"])),
                "trailingStop": bool(p.get("trailingStopLoss")),
                "stopDistance": round(abs(level - stop), 5) if level and stop else None,
                "guaranteedStop": bool(p.get("guaranteedStopLoss")),
                "label": trade.get("label", ""),
                "createdDateUTC": iso(int(trade["openTimestamp"])) if trade.get("openTimestamp") else ""}})
        return {"positions": out}

    def _pending(self):
        """Ordres d'entree seulement (les SL/TP des positions sont aussi des ordres chez cTrader)."""
        return [o for o in self._reconcile().get("order", [])
                if int(o["orderType"]) in (LIMIT, STOP, STOP_LIMIT) and not o.get("closingOrder")]

    def _orders(self):
        out = []
        for o in self._pending():
            trade, kind = o["tradeData"], int(o["orderType"])
            level = o.get("limitPrice") if kind == LIMIT else o.get("stopPrice")

            def distance(absolute, relative):
                if o.get(absolute):
                    return round(abs(level - o[absolute]), 5)
                return int(o[relative]) / 100000 if o.get(relative) else None

            expiry = o.get("expirationTimestamp")
            epic = self._epic(trade["symbolId"])
            out.append({"marketData": {"epic": epic}, "workingOrderData": {
                "dealId": str(o["orderId"]), "epic": epic,
                "direction": "BUY" if int(trade["tradeSide"]) == BUY else "SELL",
                "orderType": "LIMIT" if kind == LIMIT else "STOP",
                "orderSize": int(trade["volume"]) / 100, "orderLevel": level,
                "stopDistance": distance("stopLoss", "relativeStopLoss"),
                "profitDistance": distance("takeProfit", "relativeTakeProfit"),
                "trailingStop": bool(o.get("trailingStopLoss")), "guaranteedStop": False,
                "goodTillDateUTC": iso(int(expiry)) if expiry else None}})
        return {"workingOrders": out}

    def _new_order(self, body, kind):
        if body.get("guaranteedStop"):
            raise BrokerError("STOP_GARANTI_NON_PRIS_EN_CHARGE")
        symbol = self._symbol(body["epic"])
        side = BUY if body["direction"] == "BUY" else SELL
        sign = 1 if side == BUY else -1
        order = {"symbolId": symbol["id"], "orderType": kind or 1, "tradeSide": side,
                 "volume": int(round(body["size"] * 100)), "label": body.get("label", "DEMA")}
        if kind:
            level = self._round(symbol, body["level"])
            order["limitPrice" if kind == LIMIT else "stopPrice"] = level
            order["timeInForce"] = 2  # valable jusqu'a annulation
            if body.get("goodTillDate"):
                order.update(timeInForce=1, expirationTimestamp=millis(body["goodTillDate"]))
        # Un ordre au marche n'accepte que des SL/TP en distance.
        price = None if kind else self._price(symbol)["ask" if side == BUY else "bid"]
        for level_key, distance_key, absolute, relative, direction in (
                ("stopLevel", "stopDistance", "stopLoss", "relativeStopLoss", -sign),
                ("profitLevel", "profitDistance", "takeProfit", "relativeTakeProfit", sign)):
            if body.get(distance_key) is not None:
                order[relative] = self._relative(symbol, body[distance_key])
            elif body.get(level_key) is not None:
                if kind:
                    order[absolute] = self._round(symbol, body[level_key])
                else:
                    if (body[level_key] - price) * direction <= 0:
                        raise BrokerError("SL_OU_TP_DU_MAUVAIS_COTE")
                    order[relative] = self._relative(symbol, body[level_key] - price)
        if body.get("trailingStop"):
            order["trailingStopLoss"] = True
        wanted = (ACCEPTED,) if kind else (FILLED, PARTIAL_FILL)
        self._account(NEW_ORDER, order, lambda m: int(m["payload"].get("executionType", 0)) in wanted)
        return self._done()

    def _find(self, rows, key, ident):
        for row in rows:
            if str(row[key]) == str(ident):
                return row
        raise BrokerError("INTROUVABLE")

    def _amend_position(self, ident, body):
        p = self._find(self._reconcile().get("position", []), "positionId", ident)
        symbol = self._symbol(self._epic(p["tradeData"]["symbolId"]))
        # cTrader efface ce qui n'est pas renvoye : on reprend les valeurs actuelles.
        change = {"positionId": int(ident)}
        for key in ("stopLoss", "takeProfit", "trailingStopLoss", "guaranteedStopLoss"):
            if p.get(key):
                change[key] = p[key]
        if body.get("stopDistance") is not None:
            side = int(p["tradeData"]["tradeSide"])
            price = self._price(symbol)["bid" if side == BUY else "ask"]
            unchanged = p.get("stopLoss") and p.get("trailingStopLoss") and \
                abs(abs(p["price"] - p["stopLoss"]) - body["stopDistance"]) < 1e-5
            if not unchanged:
                change["stopLoss"] = self._round(symbol, price - body["stopDistance"] * (1 if side == BUY else -1))
            change["trailingStopLoss"] = True
        elif body.get("stopLevel") is not None:
            change["stopLoss"] = self._round(symbol, body["stopLevel"])
        if body.get("profitLevel") is not None:
            change["takeProfit"] = self._round(symbol, body["profitLevel"])
        self._account(AMEND_SLTP, change,
                      lambda m: int(m["payload"].get("executionType", 0)) in (ACCEPTED, REPLACED))
        return self._done()

    def _amend_order(self, ident, body):
        o = self._find(self._pending(), "orderId", ident)
        kind = int(o["orderType"])
        if kind == STOP_LIMIT:
            raise BrokerError("STOP_LIMIT_A_MODIFIER_DANS_CTRADER")
        symbol = self._symbol(self._epic(o["tradeData"]["symbolId"]))
        sign = 1 if int(o["tradeData"]["tradeSide"]) == BUY else -1
        level = self._round(symbol, body["level"])
        change = {"orderId": int(ident), "volume": int(o["tradeData"]["volume"]),
                  "limitPrice" if kind == LIMIT else "stopPrice": level}
        old = o.get("limitPrice") if kind == LIMIT else o.get("stopPrice")
        for level_key, distance_key, absolute, relative, direction in (
                ("stopLevel", "stopDistance", "stopLoss", "relativeStopLoss", -sign),
                ("profitLevel", "profitDistance", "takeProfit", "relativeTakeProfit", sign)):
            if body.get(level_key) is not None:
                change[absolute] = self._round(symbol, body[level_key])
            elif body.get(distance_key) is not None:
                change[relative] = self._relative(symbol, body[distance_key])
            elif o.get(relative):
                change[relative] = int(o[relative])
            elif o.get(absolute):  # la distance au prix d'entree est conservee
                change[absolute] = self._round(symbol, level + direction * abs(old - o[absolute]))
        if o.get("trailingStopLoss") or body.get("trailingStop"):
            change["trailingStopLoss"] = True
        if body.get("goodTillDate"):
            change["expirationTimestamp"] = millis(body["goodTillDate"])
        elif o.get("expirationTimestamp"):
            change["expirationTimestamp"] = int(o["expirationTimestamp"])
        self._account(AMEND_ORDER, change,
                      lambda m: int(m["payload"].get("executionType", 0)) in (ACCEPTED, REPLACED))
        return self._done()

    def _close(self, ident):
        p = self._find(self._reconcile().get("position", []), "positionId", ident)
        self._account(CLOSE_POSITION, {"positionId": int(ident), "volume": int(p["tradeData"]["volume"])},
                      lambda m: int(m["payload"].get("executionType", 0)) == FILLED)
        return self._done()

    def _transactions(self, params):
        """Gains et pertes nets des positions fermees. cTrader donne 7 jours par demande au plus."""
        start, end = millis(params["from"]), millis(params["to"])
        currency = self._accounts()["accounts"][0]["currency"]
        week, seen = 7 * 86400000, {}
        while start < end:
            stop = min(start + week, end)
            self._history()
            data = self._account(DEALS, {"fromTimestamp": start, "toTimestamp": stop, "maxRows": 1000})
            deals = data.get("deal", [])
            for d in deals:
                detail = d.get("closePositionDetail")
                if not detail:
                    continue
                scale = 10 ** int(detail.get("moneyDigits", d.get("moneyDigits", 2)))
                net = sum(int(detail.get(k, 0)) for k in ("grossProfit", "swap", "commission")) / scale
                seen[d["dealId"]] = {"dateUtc": iso(int(d["executionTimestamp"])), "size": str(net),
                                     "instrumentName": self._epic(d["symbolId"]), "currency": currency,
                                     "positionId": str(d.get("positionId", ""))}
            newest = max((int(d["executionTimestamp"]) for d in deals), default=stop)
            start = newest + 1 if data.get("hasMore") and newest > start else stop
        return {"transactions": list(seen.values())}
