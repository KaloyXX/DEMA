"""Bybit V5 REST adapter for the bot's normalized broker interface.

Uses linear USDT perpetuals only. API calls that create orders are never retried;
Bybit acknowledgements are reconciled by order ID instead.
"""
import hashlib
import hmac
import json
import logging
import threading
import time
from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from urllib.parse import urlencode

import requests
import websocket

log = logging.getLogger("bybit")

INTERVALS = {"MINUTE_5": "5", "MINUTE_15": "15", "MINUTE_30": "30",
             "HOUR": "60", "HOUR_4": "240", "DAY": "D"}
RESOLUTION_MINUTES = {"5": 5, "15": 15, "30": 30, "60": 60, "240": 240, "D": 1440}


class BrokerError(Exception):
    """Bybit API rejection or transport error."""


class BybitClient:
    def __init__(self, api_key, api_secret, epics, testnet=True, timeout=15, session=None, symbols=None,
                 account_label="DEMA_H1", mode=None):
        if not api_key or not api_secret:
            raise ValueError("Clés API Bybit manquantes")
        self.api_key, self.api_secret = api_key, api_secret
        self.epics = list(epics)
        configured_symbols = {key: value for key, value in (symbols or {}).items() if value}
        self.symbols = {**{"GOLD": "XAUUSDT", "BTCUSD": "BTCUSDT", "ETHUSD": "ETHUSDT"},
                **configured_symbols}
        self.account_label = account_label
        self.dedicated = account_label.startswith("DEMA")
        self.mode = (mode or ("testnet" if testnet else "mainnet")).strip().lower()
        endpoints = {"testnet": "https://api-testnet.bybit.com",
                     "demo": "https://api-demo.bybit.com",
                     "mainnet": "https://api.bybit.com"}
        if self.mode not in endpoints:
            raise ValueError("BYBIT_ENV doit être testnet, demo ou mainnet")
        self.testnet = self.mode == "testnet"
        self.base_url = endpoints[self.mode]
        self.timeout = timeout
        self.http = session or requests.Session()
        self.recv_window = "5000"
        self._instruments = {}
        self._time_offset_ms = 0
        self._ticker_lock = threading.Lock()
        self._live_tickers = {}
        self._stream_thread = None
        self._stream_stop = threading.Event()
        # Bybit demo supports private WebSockets only; public ticker data uses
        # the live public market stream (execution remains on the Demo REST API).
        self._stream_url = {"testnet": "wss://stream-testnet.bybit.com/v5/public/linear",
                    "demo": "wss://stream.bybit.com/v5/public/linear",
                            "mainnet": "wss://stream.bybit.com/v5/public/linear"}[self.mode]

    def start_market_stream(self):
        """Start a reconnecting public Bybit ticker stream for configured markets."""
        if self._stream_thread and self._stream_thread.is_alive():
            return
        self._stream_stop.clear()

        def run():
            topics = [f"tickers.{self.symbols.get(epic, epic)}" for epic in self.epics]
            def on_open(ws):
                ws.send(json.dumps({"op": "subscribe", "args": topics}))
                log.info("Flux temps réel Bybit connecté (%s)", self.mode)
            def on_message(_ws, message):
                try:
                    packet = json.loads(message)
                    topic = packet.get("topic", "")
                    if not topic.startswith("tickers."):
                        return
                    instrument_symbol = topic.split(".", 1)[1]
                    epic = next((name for name in self.epics
                                 if self.symbols.get(name, name) == instrument_symbol), None)
                    item = packet.get("data") or {}
                    if epic:
                        stamp = int(packet.get("ts") or time.time() * 1000)
                        with self._ticker_lock:
                            previous = self._live_tickers.get(epic, {})
                            last = _float(item.get("lastPrice")) or previous.get("last")
                            bid = _float(item.get("bid1Price")) or previous.get("bid")
                            ask = _float(item.get("ask1Price")) or previous.get("ask")
                            mark = _float(item.get("markPrice")) or previous.get("mark") or last
                            if last is not None and bid is not None and ask is not None and mark is not None:
                                self._live_tickers[epic] = {"symbol": epic, "last": last, "bid": bid,
                                    "ask": ask, "mark": mark, "time": stamp, "received": time.time(),
                                    "source": "websocket", "version": previous.get("version", 0) + 1}
                except (TypeError, ValueError, KeyError):
                    log.debug("Message ticker Bybit ignoré", exc_info=True)
            while not self._stream_stop.is_set():
                ws = websocket.WebSocketApp(self._stream_url, on_open=on_open, on_message=on_message)
                try:
                    ws.run_forever(ping_interval=20, ping_timeout=10)
                except Exception:
                    log.exception("Flux temps réel Bybit interrompu")
                if not self._stream_stop.is_set():
                    self._stream_stop.wait(2)

        self._stream_thread = threading.Thread(target=run, daemon=True, name="bybit-public-tickers")
        self._stream_thread.start()

    def live_ticker(self, epic, max_age=5):
        """Return the latest stream quote, only while it is fresh."""
        with self._ticker_lock:
            quote = self._live_tickers.get(epic)
            if not quote:
                return None
            quote = dict(quote)
        age_ms = max(0, int((time.time() - quote["received"]) * 1000))
        if age_ms > max_age * 1000:
            return None
        quote.pop("received", None)
        quote["ageMs"] = age_ms
        return quote

    @staticmethod
    def _canonical(params):
        return urlencode(sorted((k, str(v)) for k, v in params.items() if v is not None))

    def _request(self, method, path, params=None, body=None, auth=False):
        params = dict(params or {})
        if method == "GET":
            query = self._canonical(params)
            signed_payload = query
            url = self.base_url + path + ("?" + query if query else "")
            payload = None
        else:
            payload = json.dumps(body or {}, separators=(",", ":"), ensure_ascii=False)
            signed_payload = payload
            url = self.base_url + path

        for attempt in range(2):
            headers = {"Content-Type": "application/json"}
            if auth:
                timestamp = str(int(time.time() * 1000) + self._time_offset_ms)
                preimage = timestamp + self.api_key + self.recv_window + signed_payload
                headers.update({"X-BAPI-API-KEY": self.api_key,
                                "X-BAPI-TIMESTAMP": timestamp,
                                "X-BAPI-RECV-WINDOW": self.recv_window,
                                "X-BAPI-SIGN": hmac.new(self.api_secret.encode(), preimage.encode(), hashlib.sha256).hexdigest()})
            try:
                response = self.http.request(method, url, data=payload, headers=headers, timeout=self.timeout)
                response.raise_for_status()
                data = response.json()
            except (requests.RequestException, ValueError) as exc:
                raise BrokerError(f"Bybit indisponible : {exc}") from exc

            if data.get("retCode") == 0:
                return data.get("result", {})
            if auth and attempt == 0 and data.get("retCode") == 10002:
                self._sync_server_time()
                continue
            raise BrokerError(f"Bybit {data.get('retCode')}: {data.get('retMsg', 'erreur API')}")
        raise BrokerError("Bybit : horodatage invalide après synchronisation de l'heure serveur")

    def _sync_server_time(self):
        before = time.time() * 1000
        try:
            response = self.http.request("GET", self.base_url + "/v5/market/time",
                                         headers={"Content-Type": "application/json"}, timeout=self.timeout)
            response.raise_for_status()
            data = response.json()
        except (requests.RequestException, ValueError) as exc:
            raise BrokerError(f"Impossible de synchroniser l'heure Bybit : {exc}") from exc
        if data.get("retCode") != 0:
            raise BrokerError(f"Bybit heure serveur {data.get('retCode')}: {data.get('retMsg', 'erreur API')}")

        result = data.get("result", {})
        server_time = data.get("time") or result.get("timeNano")
        if server_time is not None and "timeNano" in result and server_time == result.get("timeNano"):
            server_time = int(server_time) // 1_000_000
        if server_time is None and result.get("timeSecond") is not None:
            server_time = int(result["timeSecond"]) * 1000
        if server_time is None:
            raise BrokerError("Réponse Bybit sans heure serveur exploitable")
        after = time.time() * 1000
        self._time_offset_ms = int(float(server_time) - (before + after) / 2)

    def _instrument(self, symbol):
        instrument_symbol = self.symbols.get(symbol, symbol)
        if instrument_symbol not in self._instruments:
            result = self._request("GET", "/v5/market/instruments-info",
                                   {"category": "linear", "symbol": instrument_symbol})
            items = result.get("list", [])
            if not items or items[0].get("status") != "Trading":
                raise ValueError(f"Contrat Bybit indisponible : {symbol}")
            item = items[0]
            if item.get("quoteCoin") != "USDT" or item.get("contractType") != "LinearPerpetual":
                raise ValueError(f"{symbol} n'est pas un perpétuel linéaire USDT")
            self._instruments[instrument_symbol] = item
        return self._instruments[instrument_symbol]

    @staticmethod
    def _time(ms):
        return datetime.fromtimestamp(int(ms) / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")

    def _market(self, symbol):
        instrument_symbol = self.symbols.get(symbol, symbol)
        ticker = self.live_ticker(symbol)
        if ticker is None:
            raw = self._request("GET", "/v5/market/tickers", {"category": "linear", "symbol": instrument_symbol})["list"][0]
            stamp = int(raw.get("ts") or time.time() * 1000)
            ticker = {"bid": float(raw["bid1Price"]), "ask": float(raw["ask1Price"]),
                      "last": float(raw["lastPrice"]), "mark": float(raw.get("markPrice") or raw["lastPrice"]), "source": "rest",
                      "time": stamp, "ageMs": max(0, int(time.time() * 1000) - stamp)}
        instrument = self._instrument(symbol)
        lot, price = instrument["lotSizeFilter"], instrument["priceFilter"]
        qty_step = Decimal(str(lot["qtyStep"]))
        reference_price = min(Decimal(str(ticker["bid"])), Decimal(str(ticker["ask"])))
        min_qty = max(Decimal(str(lot["minOrderQty"])),
                  Decimal(str(lot.get("minNotionalValue", 0))) / reference_price)
        min_qty = (min_qty / qty_step).to_integral_value(rounding=ROUND_UP) * qty_step
        return {"instrument": {"epic": symbol, "currency": "USDT", "lotSize": 1,
                               "guaranteedStopAllowed": False},
            "dealingRules": {"minDealSize": {"value": float(min_qty)},
                                 "minSizeIncrement": {"value": float(lot["qtyStep"])},
                     "maxDealSize": {"value": float(lot.get("maxMktOrderQty", lot["maxOrderQty"]))},
                                 "minNotionalValue": {"value": float(lot.get("minNotionalValue", 0))},
                                 "priceIncrement": {"value": float(price["tickSize"])},
                                 "trailingStopsPreference": "NOT_AVAILABLE"},
                "snapshot": {"bid": float(ticker["bid"]), "offer": float(ticker["ask"]),
                             "last": float(ticker["last"]), "mark": float(ticker.get("mark", ticker["last"])),
                             "quoteTime": ticker["time"],
                             "quoteSource": ticker["source"], "quoteAgeMs": ticker["ageMs"],
                             "marketStatus": "TRADEABLE"}}

    def _positions(self):
        rows = []
        for symbol in self.epics:
            instrument_symbol = self.symbols.get(symbol, symbol)
            result = self._request("GET", "/v5/position/list", {"category": "linear", "symbol": instrument_symbol}, auth=True)
            for p in result.get("list", []):
                qty = float(p.get("size") or 0)
                if qty == 0:
                    continue
                side = "BUY" if p["side"] == "Buy" else "SELL"
                position_id = f"{symbol}:{p.get('positionIdx', 0)}"
                stop_loss = _float(p.get("stopLoss"))
                rows.append({"position": {"dealId": position_id, "positionId": position_id,
                                           "direction": side, "size": qty,
                                           "level": float(p.get("avgPrice") or 0),
                                           "markPrice": _float(p.get("markPrice")),
                                           "stopLevel": stop_loss if stop_loss else None,
                                           "profitLevel": _float(p.get("takeProfit")),
                                           "upl": _float(p.get("unrealisedPnl")) or 0,
                                           "createdDateUTC": self._time(p.get("createdTime") or p.get("updatedTime") or 0),
                                           "label": self.account_label, "positionIdx": int(p.get("positionIdx") or 0)},
                              "market": {"epic": symbol}})
        return rows

    def _working_orders(self):
        rows = []
        for symbol in self.epics:
            result = self._request("GET", "/v5/order/realtime", {"category": "linear", "symbol": self.symbols.get(symbol, symbol),
                                   "openOnly": 0, "limit": 50}, auth=True)
            for o in result.get("list", []):
                if o.get("orderStatus") not in ("New", "PartiallyFilled", "Untriggered"):
                    continue
                kind = "STOP" if o.get("triggerPrice") else "LIMIT"
                rows.append({"workingOrderData": {"dealId": o["orderId"], "orderId": o["orderId"],
                             "direction": "BUY" if o.get("side") == "Buy" else "SELL",
                             "orderType": kind, "orderSize": float(o.get("qty") or 0),
                             "orderLevel": _float(o.get("price")) or _float(o.get("triggerPrice")) or 0,
                             "stopLevel": _float(o.get("stopLoss")), "profitLevel": _float(o.get("takeProfit")),
                             "positionIdx": int(o.get("positionIdx") or 0),
                             "goodTillDateUTC": "", "trailingStop": False, "guaranteedStop": False},
                             "marketData": {"epic": symbol},
                             "orderId": o["orderId"], "orderLinkId": o.get("orderLinkId", ""),
                             "orderType": o.get("orderType", "Limit"), "orderFilter": o.get("orderFilter", "Order"),
                             "side": o.get("side"), "qty": o.get("qty"), "price": o.get("price"),
                             "triggerPrice": o.get("triggerPrice"), "stopLoss": o.get("stopLoss"),
                             "takeProfit": o.get("takeProfit"), "positionIdx": o.get("positionIdx", 0),
                             "symbol": symbol, "timeInForce": o.get("timeInForce", "GTC")})
        return rows

    def call(self, method, path, **kwargs):
        method = method.upper()
        params = kwargs.get("params") or {}
        body = kwargs.get("json") or {}
        if path == "/session":
            return {"accountId": "bybit-unified"}
        if path == "/accounts":
            result = self._request("GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED", "coin": "USDT"}, auth=True)
            account = (result.get("list") or [{}])[0]
            coin = next((x for x in account.get("coin", []) if x.get("coin") == "USDT"), {})
            equity = _float(account.get("totalEquity"))
            if equity is None:
                equity = _float(coin.get("equity")) or 0
            return {"accounts": [{"accountId": "bybit-unified", "currency": "USDT",
                                  "balance": {"balance": equity}, "hedging": False}]}
        if path == "/positions" and method == "GET":
            return {"positions": self._positions()}
        if path == "/workingorders" and method == "GET":
            return {"workingOrders": self._working_orders()}
        if path.startswith("/markets/") and method == "GET":
            return self._market(path.rsplit("/", 1)[1])
        if path.startswith("/tickers/") and method == "GET":
            symbol = path.rsplit("/", 1)[1]
            instrument_symbol = self.symbols.get(symbol, symbol)
            ticker = self.live_ticker(symbol)
            if ticker is None:
                result = self._request("GET", "/v5/market/tickers",
                                       {"category": "linear", "symbol": instrument_symbol})
                tickers = result.get("list", [])
                if not tickers:
                    raise ValueError(f"Cours Bybit indisponible : {symbol}")
                raw = tickers[0]
                stamp = int(raw.get("ts") or time.time() * 1000)
                ticker = {"last": float(raw["lastPrice"]), "bid": float(raw["bid1Price"]),
                          "ask": float(raw["ask1Price"]), "mark": float(raw.get("markPrice") or raw["lastPrice"]), "time": stamp,
                          "source": "rest", "ageMs": max(0, int(time.time() * 1000) - stamp)}
            return {**ticker, "symbol": symbol}
        if path.startswith("/prices/") and method == "GET":
            symbol = path.rsplit("/", 1)[1]
            instrument_symbol = self.symbols.get(symbol, symbol)
            interval = INTERVALS.get(params.get("resolution"))
            if not interval:
                raise ValueError("Période Bybit non prise en charge")
            result = self._request("GET", "/v5/market/kline", {"category": "linear", "symbol": instrument_symbol,
                                   "interval": interval, "limit": min(int(params.get("max", 200)), 1000)})
            candles = []
            minutes = RESOLUTION_MINUTES[interval]
            for item in reversed(result.get("list", [])):
                stamp, op, hi, lo, close, volume = item[:6]
                time_text = self._time(stamp)
                def prices(value):
                    value = float(value)
                    return {"bid": value, "ask": value}
                candles.append({"snapshotTimeUTC": time_text, "lastTradedVolume": float(volume),
                                "openPrice": prices(op), "highPrice": prices(hi),
                                "lowPrice": prices(lo), "closePrice": prices(close),
                                "_close_at": int(stamp) + minutes * 60_000})
            return {"prices": candles}
        if path == "/history/transactions" and method == "GET":
            return {"transactions": self._closed_pnl(params)}
        if path.startswith("/confirms/") and method == "GET":
            order_id = path.rsplit("/", 1)[1]
            result = self._request("GET", "/v5/order/history", {"category": "linear", "orderId": order_id}, auth=True)
            items = result.get("list", [])
            if not items:
                result = self._request("GET", "/v5/order/realtime", {"category": "linear", "orderId": order_id}, auth=True)
                items = result.get("list", [])
            status = items[0].get("orderStatus") if items else "UNKNOWN"
            return {"dealStatus": "ACCEPTED" if status in ("Filled", "PartiallyFilled") else
                    "REJECTED" if status in ("Rejected", "Cancelled", "Deactivated") else "UNKNOWN",
                    "reason": status, "avgPrice": _float(items[0].get("avgPrice")) if items else None}
        if path.startswith("/positions/") and path.endswith("/brackets") and method == "POST":
            symbol, position_idx = path.rsplit("/", 2)[1].split(":", 1)
            instrument = self._instrument(symbol)
            instrument_symbol = self.symbols.get(symbol, symbol)
            self._request("POST", "/v5/position/trading-stop", body={
                "category": "linear", "symbol": instrument_symbol, "positionIdx": int(position_idx),
                "tpslMode": "Full", "stopLoss": _step(body["stopLevel"], instrument["priceFilter"]["tickSize"]),
                "slOrderType": "Market", "slTriggerBy": "MarkPrice"}, auth=True)
            position = self._find_position(f"{symbol}:{position_idx}")
            total = Decimal(str(position["position"]["size"]))
            step = Decimal(str(instrument["lotSizeFilter"]["qtyStep"]))
            lot = instrument["lotSizeFilter"]
            min_qty = Decimal(str(lot["minOrderQty"]))
            unit = (total / 3 / step).to_integral_value(rounding=ROUND_DOWN) * step
            quantities = [unit, unit, total - unit * 2]
            min_notional = Decimal(str(lot.get("minNotionalValue", 0)))
            target_min_qty = [max(min_qty, min_notional / Decimal(str(target))) for target in body["takeProfits"]]
            target_min_qty = [(qty / step).to_integral_value(rounding=ROUND_UP) * step for qty in target_min_qty]
            if any(quantity < required for quantity, required in zip(quantities, target_min_qty)):
                raise ValueError("Taille insuffisante pour trois ordres TP Bybit")
            close_side = "Sell" if position["position"]["direction"] == "BUY" else "Buy"
            for index, (quantity, target) in enumerate(zip(quantities, body["takeProfits"]), 1):
                self._request("POST", "/v5/order/create", body={
                    "category": "linear", "symbol": instrument_symbol, "side": close_side,
                    "orderType": "Limit", "qty": format(quantity, "f"),
                    "price": _step(target, instrument["priceFilter"]["tickSize"]),
                    "timeInForce": "GTC", "positionIdx": int(position_idx), "reduceOnly": True,
                    "orderLinkId": f"dema-tp{index}-{int(time.time() * 1000)}"[:36]}, auth=True)
            return {"dealReference": position["position"]["dealId"]}
        if path == "/positions" and method == "POST":
            return self._create_order(body, reduce_only=False)
        if path == "/workingorders" and method == "POST":
            return self._create_order(body, reduce_only=False)
        if path.startswith("/positions/") and method == "DELETE":
            position = self._find_position(path.rsplit("/", 1)[1])
            return self._create_order({"epic": position["market"]["epic"],
                                       "direction": "SELL" if position["position"]["direction"] == "BUY" else "BUY",
                                       "size": position["position"]["size"],
                                       "positionIdx": position["position"].get("positionIdx", 0)}, reduce_only=True)
        if path.startswith("/positions/") and method == "PUT":
            if body.get("trailingStop") or body.get("guaranteedStop"):
                raise ValueError("Stops suiveurs et stops garantis non pris en charge par cet adaptateur Bybit")
            position = self._find_position(path.rsplit("/", 1)[1])
            symbol = position["market"]["epic"]
            payload = {"category": "linear", "symbol": self.symbols.get(symbol, symbol),
                       "positionIdx": position["position"].get("positionIdx", 0),
                       "tpslMode": "Full"}
            if "stopLevel" in body:
                payload["stopLoss"] = (_step(body["stopLevel"], self._instrument(symbol)["priceFilter"]["tickSize"])
                                        if body["stopLevel"] else "0")
            if "profitLevel" in body:
                payload["takeProfit"] = str(body["profitLevel"] or 0)
            self._request("POST", "/v5/position/trading-stop", body=payload, auth=True)
            return {"dealReference": position["position"]["dealId"]}
        if path.startswith("/workingorders/") and method == "DELETE":
            order = self._find_order(path.rsplit("/", 1)[1])
            result = self._request("POST", "/v5/order/cancel", body={"category": "linear",
                                    "symbol": self.symbols.get(order["symbol"], order["symbol"]),
                                    "orderId": order["orderId"]}, auth=True)
            return {"dealReference": result.get("orderId", order["orderId"])}
        if path.startswith("/workingorders/") and method == "PUT":
            if body.get("trailingStop") or body.get("guaranteedStop") or body.get("goodTillDate"):
                raise ValueError("Option d'ordre non prise en charge par Bybit (expiration, stop suiveur ou garanti)")
            order = self._find_order(path.rsplit("/", 1)[1])
            payload = {"category": "linear", "symbol": self.symbols.get(order["symbol"], order["symbol"]),
                       "orderId": order["orderId"]}
            if "level" in body:
                payload["price"] = str(body["level"])
            if "size" in body:
                payload["qty"] = str(body["size"])
            if "stopLevel" in body:
                payload["stopLoss"] = str(body["stopLevel"] or 0)
                payload["tpslMode"] = "Full"
            if "profitLevel" in body:
                payload["takeProfit"] = str(body["profitLevel"] or 0)
                payload["tpslMode"] = "Full"
            self._request("POST", "/v5/order/amend", body=payload, auth=True)
            return {"dealReference": order["orderId"]}
        raise ValueError(f"Opération Bybit non prise en charge : {method} {path}")

    def _create_order(self, data, reduce_only=False):
        if data.get("goodTillDate"):
            raise ValueError("Bybit ne prend pas en charge cette date d'expiration; l'ordre serait GTC")
        if data.get("trailingStop") or data.get("guaranteedStop"):
            raise ValueError("Stops suiveurs et stops garantis non pris en charge par cet adaptateur Bybit")
        symbol = data["epic"]
        instrument_symbol = self.symbols.get(symbol, symbol)
        instrument = self._instrument(symbol)
        side = "Buy" if data["direction"] == "BUY" else "Sell"
        order_type = "Market" if not data.get("type") else "Limit"
        quantity = _step(data.get("size"), instrument["lotSizeFilter"]["qtyStep"])
        payload = {"category": "linear", "symbol": instrument_symbol, "side": side, "orderType": order_type,
                   "qty": quantity, "positionIdx": int(data.get("positionIdx", 0)),
                   "orderLinkId": f"dema-{int(time.time() * 1000)}"[:36], "reduceOnly": bool(reduce_only)}
        if order_type == "Limit":
            payload.update(price=_step(data.get("level"), instrument["priceFilter"]["tickSize"]),
                           timeInForce="GTC")
        if data.get("type") == "STOP":
            trigger_price = _step(data.get("level"), instrument["priceFilter"]["tickSize"])
            market = self._market(symbol)["snapshot"]
            trigger_up = ((side == "Buy" and float(trigger_price) > market["offer"]) or
                          (side == "Sell" and float(trigger_price) < market["bid"]))
            payload.update(triggerPrice=trigger_price, triggerDirection=1 if trigger_up else 2, orderType="Market")
        if data.get("stopDistance"):
            market = self._market(symbol)
            entry = market["snapshot"]["offer"] if side == "Buy" else market["snapshot"]["bid"]
            side_sign = 1 if side == "Buy" else -1
            stop = entry - side_sign * float(data["stopDistance"])
            take_profit = data.get("takeProfit")
            if take_profit is not None:
                payload.update(takeProfit=_step(take_profit, instrument["priceFilter"]["tickSize"]), tpslMode="Full")
            payload.update(stopLoss=_step(stop, instrument["priceFilter"]["tickSize"]), tpslMode="Full",
                           slOrderType="Market", tpOrderType="Market")
        elif data.get("stopLevel") or data.get("profitLevel"):
            if data.get("stopLevel"):
                payload["stopLoss"] = _step(data["stopLevel"], instrument["priceFilter"]["tickSize"])
            if data.get("profitLevel"):
                payload["takeProfit"] = _step(data["profitLevel"], instrument["priceFilter"]["tickSize"])
            payload["tpslMode"] = "Full"
        if reduce_only:
            payload.pop("reduceOnly", None)
            payload["reduceOnly"] = True
        result = self._request("POST", "/v5/order/create", body=payload, auth=True)
        return {"dealReference": result["orderId"]}

    def _find_position(self, identifier):
        for row in self._positions():
            if row["position"]["dealId"] == identifier:
                return row
        raise ValueError("Position Bybit introuvable")

    def _find_order(self, identifier):
        for row in self._working_orders():
            if row["orderId"] == identifier:
                return row
        raise ValueError("Ordre Bybit introuvable")

    def _closed_pnl(self, params):
        start = int(datetime.fromisoformat(params["from"]).replace(tzinfo=timezone.utc).timestamp() * 1000)
        end = int(datetime.fromisoformat(params["to"]).replace(tzinfo=timezone.utc).timestamp() * 1000)
        rows, cursor = [], None
        # Bybit limits a closed-PnL query to seven days; split the range and follow cursors.
        window = 7 * 24 * 60 * 60 * 1000 - 1
        while start <= end:
            stop = min(end, start + window)
            cursor = None
            while True:
                query = {"category": "linear", "startTime": start, "endTime": stop, "limit": 100}
                if cursor:
                    query["cursor"] = cursor
                result = self._request("GET", "/v5/position/closed-pnl", query, auth=True)
                for item in result.get("list", []):
                    rows.append({"dateUtc": self._time(item["updatedTime"]), "instrumentName": item["symbol"],
                                 "size": item["closedPnl"], "currency": "USDT",
                                 "positionId": item.get("orderId"), "dealId": item.get("orderId")})
                cursor = result.get("nextPageCursor")
                if not cursor:
                    break
            start = stop + 1
        return sorted(rows, key=lambda x: x["dateUtc"])


def _float(value):
    try:
        return None if value in (None, "") else float(value)
    except (TypeError, ValueError):
        return None


def _step(value, step):
    value, step = Decimal(str(value)), Decimal(str(step))
    rounded = (value / step).to_integral_value(rounding=ROUND_DOWN) * step
    return format(rounded, "f")
