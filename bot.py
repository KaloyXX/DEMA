"""DEMA Bybit : or, BTC, ETH + tableau de bord web.

Strategie d'exemple : croisement DEMA 6 / DEMA 25 sur bougies 1 h,
stop-loss a 1,5 x ATR et objectif a 3 x ATR. Elle sert a tester la mecanique,
sa rentabilite n'a pas ete verifiee.
"""
import base64
import hmac
import json
import logging
import math
import os
import re
import secrets
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from bybit import BrokerError, BybitClient

log = logging.getLogger("bot")


def load_local_env(path=None):
    """Load simple KEY=VALUE settings from local .env without overriding shell vars."""
    env_path = Path(path) if path else Path(__file__).with_name(".env")
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        if key and key.replace("_", "").isalnum():
            os.environ.setdefault(key, value)


def auto_start_enabled(mode, setting=None):
    """Auto-start demo/test bots by default; live trading needs explicit opt-in."""
    if setting is None or not setting.strip():
        return mode in ("demo", "testnet")
    return setting.strip().lower() in ("1", "true", "yes", "on")


def validate_dashboard_access(host, password):
    local_hosts = {"127.0.0.1", "localhost", "::1"}
    if host not in local_hosts and len(password) < 12:
        raise ValueError("Un mot de passe DASHBOARD_PASSWORD de 12 caractères est requis hors accès local")


def require_bot_api_credentials(env):
    missing = [key for key in ("BYBIT_BOT_API_KEY", "BYBIT_BOT_API_SECRET")
               if not env.get(key, "").strip()]
    if missing:
        raise SystemExit("Configuration incomplète dans .env : renseignez " + " et ".join(missing) + ".")


def trail_atr_setting(value=None):
    """ATR distance for H1 stop trailing; default is 1.5, zero disables it."""
    try:
        distance = 1.5 if value is None or not str(value).strip() else float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("TRAIL_ATR doit être un nombre positif ou zéro") from exc
    if not math.isfinite(distance) or distance < 0:
        raise ValueError("TRAIL_ATR doit être un nombre positif ou zéro")
    return distance


def ema(values, period):
    k = 2 / (period + 1)
    out = [values[0]]
    for v in values[1:]:
        out.append(v * k + out[-1] * (1 - k))
    return out


def dema(values, period):
    first = ema(values, period)
    return [2 * a - b for a, b in zip(first, ema(first, period))]


def chart_data(raw):
    """Bougies (prix milieu) avec DEMA 6 et 25, bougie en cours comprise."""
    mid = lambda p, key: (p[key]["bid"] + p[key]["ask"]) / 2
    rows = [{"t": p["snapshotTimeUTC"] + "Z", "o": mid(p, "openPrice"), "h": mid(p, "highPrice"),
             "l": mid(p, "lowPrice"), "c": mid(p, "closePrice"),
             "v": p.get("lastTradedVolume", 0)} for p in raw]
    if rows:
        closes = [r["c"] for r in rows]
        for row, fast, slow in zip(rows, dema(closes, 6), dema(closes, 25)):
            row["fast"], row["slow"] = fast, slow
    return rows


FRAMES = {"MINUTE_5": 5, "MINUTE_15": 15, "HOUR": 60, "HOUR_4": 240, "DAY": 1440}


WEEKLY_LOSS_PCT = 6.0  # plus d'entree jusqu'a lundi
TRAIL_SYMBOLS = {"GOLD", "BTCUSD", "ETHUSD"}
# Reglages repris de BotDEMA 5.26.0 (DEMA_config.txt).
COEF_SEUIL, COEF_RETOUR, HYSTERESIS = 0.15, 0.10, 0.30


def atr_series(rows, period=14):
    """ATR de MetaTrader (moyenne simple du True Range), bougie par bougie."""
    ranges = [rows[0]["h"] - rows[0]["l"]]
    ranges += [max(c["h"], p["c"]) - min(c["l"], p["c"]) for p, c in zip(rows, rows[1:])]
    return [sum(ranges[max(0, i - period + 1):i + 1]) / min(period, i + 1) for i in range(len(ranges))]


def dema_states(gaps, atrs):
    """+1, -1 ou 0 (neutre) par bougie, avec l'hysteresis de l'Analyste."""
    state, out = 0, []
    for gap, size in zip(gaps, atrs):
        threshold, back = COEF_SEUIL * size, COEF_RETOUR * size
        if state and state * gap < threshold * HYSTERESIS:
            state = -state if -state * gap >= back else 0
        elif not state and threshold and abs(gap) >= threshold:
            state = 1 if gap > 0 else -1
        out.append(state)
    return out


def analyze(rows, minutes, now):
    """Etat DEMA 6/25 d'une case, sur les bougies terminees uniquement."""
    length = timedelta(minutes=minutes)
    ends = [datetime.fromisoformat(r["t"].replace("Z", "+00:00")) + length for r in rows]
    n = sum(end <= now for end in ends)
    if n < 60:
        return None
    rows, ends = rows[:n], ends[:n]
    gaps = [r["fast"] - r["slow"] for r in rows]
    atrs = atr_series(rows)
    states = dema_states(gaps, atrs)
    state = states[-1]
    start = n - 1
    while start > 0 and states[start - 1] == state:
        start -= 1
    stop_at = lambda i: 1.5 * atrs[i]
    threshold = COEF_SEUIL * atrs[-1]
    ratio = abs(gaps[-1]) / threshold if threshold else 0
    size, before = abs(gaps[-1]), abs(gaps[-2])
    peak = max(abs(g) for g in gaps[start:])
    bars = n - start
    up = state > 0 if state else gaps[-1] > 0
    if not state:
        status = "fusion"
    elif bars <= 1 and start > 0 and states[start - 1] == -state:
        status = "retournement"
    elif size < before < abs(gaps[-3]):  # AFFAIBLISSEMENT = 3 bougies
        status = "affaiblissement"
    else:
        status = "tient"
    # Les niveaux restent ceux du debut de la tendance : un passage neutre ne les deplace
    # pas, seule une tendance opposee les remplace.
    side = next((s for s in reversed(states) if s), 1 if up else -1)
    i, anchor = n - 1, None
    while i >= 0 and states[i] != -side:
        if states[i] == side:
            anchor = i
        i -= 1
    clipped = i < 0  # le debut de la tendance peut etre sorti de l'historique recu
    anchor = n - 1 if anchor is None else anchor
    entry, risk = rows[anchor]["c"], stop_at(anchor)
    up = side > 0
    return {"direction": "neutre" if status == "fusion" else "hausse" if up else "baisse",
            "side": "ACHAT" if up else "VENTE", "gap": gaps[-1], "ratio": ratio,
            "change": (size / before - 1) * 100 if before else None,
            "retreat": (1 - size / peak) * 100 if peak else 0, "bars": bars, "status": status,
            "flip": ends[start].isoformat(), "at": now.isoformat(), "new": now - ends[start] < timedelta(minutes=30),
            "curve": gaps[-8:], "anchor": ends[anchor].isoformat(), "clipped": clipped, "entry": entry, "sl": entry - side * risk,
            "tp": [entry + side * k * risk for k in (1, 2, 3.5)]}


# Rubans de BotDEMA : EMA 8-89 (6 lignes) et DEMA 6-60 (8 lignes).
RIBBON = (8, 13, 21, 34, 55, 89)
DEMA_RIBBON = (6, 10, 15, 20, 25, 35, 50, 60)
RIBBON_FRAMES = tuple(FRAMES)


def ribbon_lines(rows, periods, average):
    return list(zip(*[average([r["c"] for r in rows], p) for p in periods]))


def order_state(values):
    """(etat, paires dans le sens de la hausse, paires dans le sens de la baisse)."""
    up = sum(a > b for a, b in zip(values, values[1:]))
    down = sum(a < b for a, b in zip(values, values[1:]))
    pairs = len(values) - 1
    return (1 if up == pairs else -1 if down == pairs else 0), up, down


def ribbon(rows, minutes, now, periods=RIBBON, average=ema):
    """Ruban range ou derange, sur les bougies terminees uniquement."""
    rows = closed_rows(rows, minutes, now)
    if len(rows) < 150:
        return None
    lines = ribbon_lines(rows, periods, average)
    states = [order_state(v)[0] for v in lines]
    state, up, down = order_state(lines[-1])
    bars = 1
    while bars < len(states) and states[-bars - 1] == state:
        bars += 1
    since = datetime.fromisoformat(rows[-bars]["t"].replace("Z", "+00:00")) + timedelta(minutes=minutes)
    atrs = atr_series(rows)
    widths = [(max(v) - min(v)) / a if a else 0 for v, a in zip(lines[-bars - 1:], atrs[-bars - 1:])]
    shrink = 0  # bougies de suite ou la largeur recule
    while shrink + 1 < len(widths) and widths[-shrink - 1] < widths[-shrink - 2]:
        shrink += 1
    return {"state": state, "up": up, "down": down, "pairs": len(periods) - 1, "bars": bars,
            "since": since.isoformat(), "width": widths[-1], "shrink": shrink}


EMOJI = {"tient": "✅", "affaiblissement": "⚠️", "retournement": "🔄", "fusion": "🔗"}


def closed_rows(rows, minutes, now):
    length = timedelta(minutes=minutes)
    return [r for r in rows
            if datetime.fromisoformat(r["t"].replace("Z", "+00:00")) + length <= now]


def rebound(rows, minutes, now):
    """Rebond sur l'EMA 34 dans un ruban range (regle de BotDEMA, information seulement)."""
    rows = closed_rows(rows, minutes, now)
    cell = ribbon(rows, minutes, now)
    if cell is None:
        return None
    side = cell["state"]
    if not side:
        return {"status": "sommeil", "side": 0}
    line = ema([r["c"] for r in rows], 34)
    size = atr(rows)
    touch = lambda i: side * ((rows[i]["l"] if side > 0 else rows[i]["h"]) - line[i]) <= 0
    bounce = lambda i: touch(i) and side * (rows[i]["c"] - line[i]) > 0
    last = len(rows) - 1
    if touch(last):
        status = "rebond" if bounce(last) else "rate"
    elif any(bounce(i) for i in range(last - 3, last)):
        status = "termine"
    else:
        status = "affut"
    gaps = [side * (rows[i]["c"] - line[i]) for i in range(len(rows) - cell["bars"], len(rows))]
    peak = max(gaps + [0])
    return {"status": status, "side": side, "ema": line[-1], "distance": abs(gaps[-1]),
            "atr": abs(gaps[-1]) / size if size else 0,
            "retreat": min(100, max(0, (1 - gaps[-1] / peak) * 100)) if peak else 0}


def adx_series(rows, period=14):
    """ADX de Wilder, comme RangeInfo (None tant qu'il n'est pas etabli)."""
    out, tr_sum, plus, minus, adx, dxs = [None], 0.0, 0.0, 0.0, None, []
    for i in range(1, len(rows)):
        c, prev = rows[i], rows[i - 1]
        up, down = c["h"] - prev["h"], prev["l"] - c["l"]
        keep = (period - 1) / period if i > period else 1
        tr_sum = tr_sum * keep + max(c["h"] - c["l"], abs(c["h"] - prev["c"]), abs(c["l"] - prev["c"]))
        plus = plus * keep + (up if up > down and up > 0 else 0)
        minus = minus * keep + (down if down > up and down > 0 else 0)
        if i >= period:
            total = plus + minus
            dx = 100 * abs(plus - minus) / total if tr_sum and total else 0
            if adx is None:
                dxs.append(dx)
                adx = sum(dxs) / period if len(dxs) == period else None
            else:
                adx = (adx * (period - 1) + dx) / period
        out.append(adx)
    return out


def band_widths(closes, period=20):
    """Largeur des Bollinger 20 (4 ecarts types / moyenne)."""
    out = [None] * (period - 1)
    for i in range(period - 1, len(closes)):
        window = closes[i - period + 1:i + 1]
        mean = sum(window) / period
        deviation = (sum((x - mean) ** 2 for x in window) / (period - 1)) ** 0.5
        out.append(4 * deviation / mean if mean else 0)
    return out


def reactions(values, border, zone, sign):
    """Sommets (sign=1) ou creux (-1) pres de la borne, separes d'au moins 3 bougies."""
    count, previous = 0, -99
    for k in range(2, len(values) - 2):
        around = values[k - 2:k + 3]
        peak = values[k] == (max(around) if sign > 0 else min(around))
        if peak and sign * (values[k] - border) >= -zone and k - previous >= 3:
            count, previous = count + 1, k
    return count


def price_range(rows, minutes, now):
    """Detecteur de range de BotDEMA : 48 bougies, score sur 6, cassure a 0,5 ATR."""
    rows = closed_rows(rows, minutes, now)
    if len(rows) < 220:
        return None
    closes = [r["c"] for r in rows]
    atrs = atr_series(rows)
    states = dema_states([a - b for a, b in zip(dema(closes, 6), dema(closes, 25))], atrs)
    ribbons = [order_state(v)[0] for v in ribbon_lines(rows, RIBBON, ema)]
    adx, widths = adx_series(rows), band_widths(closes)
    active, broken = None, None  # range suivi ; (sens, bougie, range) de la derniere cassure
    for j in range(219, len(rows)):
        window, size = rows[j - 47:j + 1], atrs[j]
        highs, lows = [r["h"] for r in window], [r["l"] for r in window]
        top, bottom = max(highs), min(lows)
        high = reactions(highs, top, 0.5 * size, 1)
        low = reactions(lows, bottom, 0.5 * size, -1)
        both = high >= 2 and low >= 2
        median = sorted(widths[j - 199:j + 1])
        score = ((states[j] == 0) + (adx[j] is not None and adx[j] < 20) + (ribbons[j] == 0)
                 + (widths[j] < (median[99] + median[100]) / 2) + 2 * both)
        found = {"top": top, "bottom": bottom, "high": high, "low": low, "score": score, "seen": j}
        if active:
            side = (1 if closes[j] > active["top"] + 0.5 * size
                    else -1 if closes[j] < active["bottom"] - 0.5 * size else 0)
            if side:
                broken, active = (side, j, active), None
            elif both and score >= 4:
                active = found
            elif j - active["seen"] >= 24:
                active = None
        elif both and score >= 4:
            active, broken = found, None
    if active:
        status, shown = "range", active
    elif broken and len(rows) - 1 - broken[1] <= 2:
        status, shown = ("casse_hausse" if broken[0] > 0 else "casse_baisse"), broken[2]
    else:
        status, shown = "aucun", found
    top, bottom = shown["top"], shown["bottom"]
    return {"status": status, "top": top, "bottom": bottom, "height": (top - bottom) / atrs[-1],
            "high": shown["high"], "low": shown["low"], "score": shown["score"], "price": closes[-1],
            "position": (closes[-1] - bottom) / (top - bottom) * 100 if top > bottom else 0}


def atr(candles, period=14):
    ranges = [
        max(c["h"] - c["l"], abs(c["h"] - p["c"]), abs(c["l"] - p["c"]))
        for p, c in zip(candles, candles[1:])
    ]
    last = ranges[-period:]
    return sum(last) / len(last)


def position_size(equity, risk_pct, stop_distance, rules):
    """Taille telle que la perte au stop soit d'environ risk_pct % du capital. 0 = trop petit."""
    minimum = rules["minDealSize"]["value"]
    step = rules.get("minSizeIncrement", {}).get("value") or minimum
    raw = equity * risk_pct / 100 / stop_distance
    size = round(math.floor(raw / step + 1e-9) * step, 8)
    size = min(size, rules.get("maxDealSize", {}).get("value", size))
    return size if size >= minimum else 0


def min_distance(rules, price):
    rule = rules.get("minStopOrProfitDistance")
    if not rule:
        return 0
    return price * rule["value"] / 100 if rule["unit"] == "PERCENTAGE" else rule["value"]


# Ordres manuels : (direction, type). le robot utilise MARKET, LIMIT et STOP.
ORDER_KINDS = {"buy": ("BUY", None), "sell": ("SELL", None),
               "buy_limit": ("BUY", "LIMIT"), "sell_limit": ("SELL", "LIMIT"),
               "buy_stop": ("BUY", "STOP"), "sell_stop": ("SELL", "STOP")}


def number(form, key):
    """Nombre positif saisi (virgule acceptee), ou None si le champ est vide."""
    text = str(form.get(key, "")).strip().replace(",", ".").replace(" ", "")
    if not text:
        return None
    try:
        value = float(text)
    except ValueError:
        raise ValueError(f"Nombre invalide : {key}")
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"Nombre invalide : {key}")
    return value


def expiry(form, now):
    """Date d'expiration saisie en GMT, au format attendu par le courtier."""
    text = str(form.get("expiry", "")).strip()
    if not text:
        return None
    when = datetime.fromisoformat(text).replace(tzinfo=timezone.utc)
    if when <= now:
        raise ValueError("La date d'expiration est deja passee")
    return when.strftime("%Y-%m-%dT%H:%M:%S")


def exits(form, direction, price):
    """SL, TP et options, verifies par rapport au prix d'entree."""
    side = 1 if direction == "BUY" else -1
    sl, tp = number(form, "sl"), number(form, "tp")
    trailing, guaranteed = form.get("trailing") == "1", form.get("guaranteed") == "1"
    out = {}
    if trailing and guaranteed:
        raise ValueError("Stop suiveur et stop garanti ne se combinent pas")
    if trailing:
        if sl is None:
            raise ValueError("Indiquez la distance du stop suiveur")
        out.update(trailingStop=True, stopDistance=sl)
    elif sl is not None:
        if side * (price - sl) <= 0:
            raise ValueError("SL du mauvais cote : " + ("sous" if side > 0 else "au-dessus de") + " l'entree")
        out["stopLevel"] = sl
    if guaranteed:
        if sl is None:
            raise ValueError("Le stop garanti exige un SL")
        out["guaranteedStop"] = True
    if tp is not None:
        if side * (tp - price) <= 0:
            raise ValueError("TP du mauvais cote : " + ("au-dessus de" if side > 0 else "sous") + " l'entree")
        out["profitLevel"] = tp
    return out


def pending_side(direction, kind, level, bid, offer):
    """Un Limit attend un meilleur prix, un Stop attend une cassure."""
    now = offer if direction == "BUY" else bid
    below = (direction == "BUY") == (kind == "LIMIT")
    if (level >= now) if below else (level <= now):
        raise ValueError(f"Ce {direction.title()} {kind.title()} doit etre "
                         f"{'sous' if below else 'au-dessus de'} {now}")


class Bot:
    def __init__(self, client, epics, risk_pct=0.1, daily_loss_pct=3.0):
        self.client, self.epics = client, epics
        self.risk_pct, self.daily_loss_pct = risk_pct, daily_loss_pct
        self.enabled = False          # toujours en pause au demarrage
        self.close_requested = False
        self.wake = threading.Event()
        self.seen = {}                # dernier signal traite par (marche, moteur)
        self.started = datetime.now(timezone.utc)
        self.hedging = True
        self.levels = {}  # niveaux figes par (marche, unite)
        self.own_ids, self.baselines = set(), [(None, {}), (None, {})]
        self.status = {"balance": None, "currency": "", "positions": [], "updated": None, "error": ""}
        self.journal = deque(maxlen=50)
        self.cache = {}
        self.trail_seen = {}
        self.trades_cache = (0, None)
        self.analyses = deque(maxlen=600)
        self.analysed = {}
        self.manual = threading.Lock()
        self.last_order = (None, 0)

    def working_orders(self):
        return self.client.call("GET", "/workingorders")["workingOrders"]

    def market(self, epic):
        if epic not in self.epics:
            raise ValueError("Marche inconnu")
        return self.client.call("GET", f"/markets/{epic}")

    def quote(self, epic):
        m = self.market(epic)
        snap, rules, instrument = m["snapshot"], m["dealingRules"], m["instrument"]
        return {"bid": snap["bid"], "offer": snap["offer"], "status": snap["marketStatus"],
            "last": snap.get("last"), "quoteTime": snap.get("quoteTime"),
            "quoteSource": snap.get("quoteSource", "rest"), "quoteAgeMs": snap.get("quoteAgeMs", 0),
                "min": rules["minDealSize"]["value"],
                "step": rules.get("minSizeIncrement", {}).get("value"),
                "currency": instrument["currency"], "lot": instrument.get("lotSize", 1),
                "trailing": rules.get("trailingStopsPreference") != "NOT_AVAILABLE",
                "guaranteed": instrument.get("guaranteedStopAllowed", False)}

    def book(self):
        """Positions ouvertes et ordres en attente des marches suivis."""
        positions = [{"id": p["position"]["dealId"], "epic": p["market"]["epic"],
                      "direction": p["position"]["direction"], "size": p["position"]["size"],
                      "level": p["position"]["level"], "sl": p["position"].get("stopLevel"),
                      "tp": p["position"].get("profitLevel"), "upl": p["position"].get("upl"),
                      "trailing": p["position"].get("trailingStop", False),
                      "distance": p["position"].get("stopDistance"),
                      "guaranteed": p["position"].get("guaranteedStop", False),
                      "bot": p["position"].get("label") if p["position"].get("label", "").startswith("DEMA_") else None}
                     for p in self.positions() if p["market"]["epic"] in self.epics]
        orders = []
        for item in self.working_orders():
            o, epic = item["workingOrderData"], item["marketData"]["epic"]
            if epic not in self.epics:
                continue
            side = 1 if o["direction"] == "BUY" else -1
            # Le courtier renvoie des distances : on les convertit en niveaux de prix.
            sl, tp = o.get("stopDistance"), o.get("profitDistance")
            orders.append({
                "id": o["dealId"], "epic": epic, "direction": o["direction"],
                "kind": o["orderType"], "size": o["orderSize"], "level": o["orderLevel"],
                "sl": None if sl is None else round(o["orderLevel"] - side * abs(sl), 5),
                "tp": None if tp is None else round(o["orderLevel"] + side * abs(tp), 5),
                "trailing": o.get("trailingStop", False),
                "distance": None if sl is None else abs(sl),
                "guaranteed": o.get("guaranteedStop", False),
                "expiry": (o.get("goodTillDateUTC") or "")[:16]})
        return {"positions": positions, "orders": orders}

    def confirm(self, ref):
        """Lit le resultat d'un ordre. Ne renvoie jamais l'ordre une seconde fois."""
        for attempt in range(3):
            try:
                return self.client.call("GET", f"/confirms/{ref}")
            except Exception:
                log.exception("Confirmation indisponible")
                time.sleep(attempt)
        return {"dealStatus": "UNKNOWN"}

    def send(self, label, method, path, body=None):
        kwargs = {} if body is None else {"json": body}
        ref = self.client.call(method, path, **kwargs)["dealReference"]
        result = self.confirm(ref) if method.upper() == "POST" else {"dealStatus": "ACCEPTED"}
        status = result.get("dealStatus")
        if status == "ACCEPTED":
            message = f"{label} : accepté"
        elif status == "REJECTED":
            raise ValueError(f"{label} : refusé par Bybit ({result.get('rejectReason') or result.get('reason') or 'sans motif'})")
        else:
            message = f"{label} : envoyé, statut inconnu. Verifiez la liste avant de recommencer."
        self.note("Manuel - " + message)
        self.wake.set()
        return message

    def place(self, form, now=None):
        now = now or datetime.now(timezone.utc)
        epic, kind = form.get("epic"), form.get("kind")
        if kind not in ORDER_KINDS:
            raise ValueError("Type d'ordre inconnu")
        direction, order_type = ORDER_KINDS[kind]
        quote = self.quote(epic)
        size = number(form, "size")
        if size is None or size < quote["min"]:
            raise ValueError(f"Taille minimale : {quote['min']}")
        body = {"epic": epic, "direction": direction, "size": size, "label": "MANUEL"}
        if order_type:
            level = number(form, "level")
            if level is None:
                raise ValueError("Indiquez le prix de l'ordre")
            pending_side(direction, order_type, level, quote["bid"], quote["offer"])
            body.update(level=level, type=order_type, **exits(form, direction, level))
            until = expiry(form, now)
            if until:
                body["goodTillDate"] = until
        else:
            if quote["status"] != "TRADEABLE":
                raise ValueError("Marche ferme")
            price = quote["offer"] if direction == "BUY" else quote["bid"]
            body.update(exits(form, direction, price))
        with self.manual:
            key = json.dumps(body, sort_keys=True)
            if key == self.last_order[0] and time.monotonic() - self.last_order[1] < 5:
                raise ValueError("Ordre identique deja envoye il y a moins de 5 secondes")
            self.last_order = (key, time.monotonic())
            return self.send(f"{epic} {kind.replace('_', ' ')} {size}", "POST",
                             "/workingorders" if order_type else "/positions", body)

    def find(self, group, deal_id):
        for row in self.book()[group]:
            if row["id"] == deal_id:
                return row
        raise ValueError("Introuvable : deja ferme, declenche ou annule")

    def close_one(self, form):
        row = self.find("positions", form.get("id"))
        if row["bot"]:
            raise ValueError("Position geree par DEMA : elle n'est pas modifiable ici")
        return self.send(f"{row['epic']} fermeture", "DELETE", "/positions/" + row["id"])

    def cancel(self, form):
        row = self.find("orders", form.get("id"))
        return self.send(f"{row['epic']} annulation", "DELETE", "/workingorders/" + row["id"])

    def modify_position(self, form):
        row = self.find("positions", form.get("id"))
        if row["bot"]:
            raise ValueError("Position geree par DEMA : elle n'est pas modifiable ici")
        quote = self.quote(row["epic"])
        price = quote["bid"] if row["direction"] == "BUY" else quote["offer"]  # prix de sortie actuel
        options = dict(form, trailing="1" if row["trailing"] else "",
                       guaranteed="1" if row["guaranteed"] else "")
        body = exits(options, row["direction"], price)
        if not body:
            raise ValueError("Indiquez un SL ou un TP")
        return self.send(f"{row['epic']} modification", "PUT", "/positions/" + row["id"], body)

    def modify_order(self, form, now=None):
        now = now or datetime.now(timezone.utc)
        row = self.find("orders", form.get("id"))
        quote = self.quote(row["epic"])
        level = number(form, "level")
        if level is None:
            raise ValueError("Indiquez le prix de l'ordre")
        pending_side(row["direction"], row["kind"], level, quote["bid"], quote["offer"])
        options = dict(form, trailing="1" if row["trailing"] else "",
                       guaranteed="1" if row["guaranteed"] else "")
        body = {"level": level, **exits(options, row["direction"], level)}
        until = expiry(form, now)
        if until:
            body["goodTillDate"] = until
        return self.send(f"{row['epic']} ordre modifie", "PUT", "/workingorders/" + row["id"], body)

    def trades(self, now=None):
        """Trades fermes des 90 derniers jours, du plus ancien au plus recent."""
        stamp, rows = self.trades_cache
        if rows is None or time.monotonic() - stamp > 60:
            now = now or datetime.now(timezone.utc)
            fmt = "%Y-%m-%dT%H:%M:%S"
            raw = self.client.call("GET", "/history/transactions", params={
                "from": (now - timedelta(days=90)).strftime(fmt),
                "to": now.strftime(fmt), "type": "TRADE"})["transactions"]
            # Pour un TRADE, le champ "size" est le gain ou la perte.
            rows = sorted(({"t": x["dateUtc"] + "Z", "market": x["instrumentName"],
                            "pl": float(x["size"]), "currency": x["currency"]} for x in raw),
                          key=lambda r: r["t"])
            self.trades_cache = (time.monotonic(), rows)
        return rows

    def setups(self, now=None):
        now = now or datetime.now(timezone.utc)
        out = {"rebounds": {}, "ranges": {}}
        for epic in self.epics:
            for name, func in (("rebounds", rebound), ("ranges", price_range)):
                out[name][epic] = {}
                for res in FRAMES:
                    try:
                        out[name][epic][res] = func(self.chart(epic, res), FRAMES[res], now)
                    except Exception:
                        log.exception("Case indisponible : %s %s %s", name, epic, res)
                        out[name][epic][res] = None
        return out

    def record(self, now=None):
        """Ajoute au journal une analyse par nouvelle bougie terminee (M5, M15, H1, H4, D1)."""
        now = now or datetime.now(timezone.utc)
        for epic in self.epics:
            for res in FRAMES:
                try:
                    rows = closed_rows(self.chart(epic, res), FRAMES[res], now)
                    cell = analyze(rows, FRAMES[res], now)
                    if cell is None or self.analysed.get((epic, res)) == rows[-1]["t"]:
                        continue
                    self.analysed[(epic, res)] = rows[-1]["t"]
                    self.analyses.appendleft({
                        "t": now.isoformat(), "market": epic, "res": res,
                        "direction": cell["direction"],
                        "text": f"DEMA 6/25 {cell['direction']}, {EMOJI[cell['status']]} {cell['status']}, depuis "
                                f"{cell['bars']} bougie(s), ecart {cell['ratio']:.1f} x le seuil"})
                except Exception:
                    log.exception("Analyse indisponible : %s %s", epic, res)

    def markers(self):
        """Entrees des positions ouvertes et sorties des trades fermes, pour le graphique."""
        opened = [{"market": p["market"]["epic"], "side": p["position"]["direction"],
                   "level": p["position"]["level"],
                   "t": p["position"].get("createdDateUTC", "") + "Z"}
                  for p in self.status["positions"]]
        try:
            closed = self.trades()
        except Exception:
            log.exception("Historique indisponible")
            closed = []
        return {"open": opened, "closed": closed}

    def ribbons(self, now=None):
        now = now or datetime.now(timezone.utc)
        out = {}
        for epic in self.epics:
            out[epic] = {}
            for res in RIBBON_FRAMES:
                try:
                    rows = self.chart(epic, res)
                    cell = ribbon(rows, FRAMES[res], now)
                    if cell:
                        cell["dema"] = ribbon(rows, FRAMES[res], now, DEMA_RIBBON, dema)
                    out[epic][res] = cell
                except Exception:
                    log.exception("Ruban indisponible : %s %s", epic, res)
                    out[epic][res] = None
        return out

    def chart(self, epic, resolution):
        if epic not in self.epics or resolution not in FRAMES:
            raise ValueError("marche ou periode inconnus")
        stamp, rows = self.cache.get((epic, resolution), (0, None))
        if rows is None or time.monotonic() - stamp > 15:
            raw = self.client.call("GET", f"/prices/{epic}",
                                   params={"resolution": resolution, "max": 500})
            rows = chart_data(raw["prices"])
            self.cache[(epic, resolution)] = (time.monotonic(), rows)
        return rows

    def trail_positions(self, atr_multiple, now=None):
        """Trail every stopped position using the last completed H1 candle, even while DEMA is paused."""
        if atr_multiple <= 0:
            return 0
        now = now or datetime.now(timezone.utc)
        changed = 0
        positions = [p for p in self.positions()
                     if p["market"]["epic"] in TRAIL_SYMBOLS and
                     p["position"].get("stopLevel") is not None]
        for epic in {p["market"]["epic"] for p in positions}:
            rows = closed_rows(self.chart(epic, "HOUR"), FRAMES["HOUR"], now)
            if len(rows) < 14:
                continue
            candle = rows[-1]
            candle_end = datetime.fromisoformat(candle["t"].replace("Z", "+00:00")) + timedelta(hours=1)
            atr = atr_series(rows, 14)[-1]
            if atr <= 0:
                continue
            market = self.client.call("GET", f"/markets/{epic}")
            rules = market["dealingRules"]
            tick = Decimal(str(rules.get("priceIncrement", {}).get("value", 0.01)))
            snap = market["snapshot"]
            mark = float(snap.get("mark", snap.get("last", 0)) or 0)
            for item in positions:
                if item["market"]["epic"] != epic:
                    continue
                pos = item["position"]
                opened_text = pos.get("createdDateUTC")
                if opened_text:
                    opened = datetime.fromisoformat(opened_text.replace("Z", "+00:00"))
                    if opened.tzinfo is None:
                        opened = opened.replace(tzinfo=timezone.utc)
                    if opened >= candle_end:
                        continue
                key = (epic, pos.get("positionIdx", 0), pos.get("dealId"), opened_text)
                if self.trail_seen.get(key) == candle["t"]:
                    continue
                direction = pos["direction"]
                sign = 1 if direction == "BUY" else -1
                candidate = candle["c"] - sign * atr_multiple * atr
                rounding = ROUND_UP if sign > 0 else ROUND_DOWN
                candidate = float((Decimal(str(candidate)) / tick).to_integral_value(rounding=rounding) * tick)
                current = float(pos["stopLevel"])
                improves = candidate > current if sign > 0 else candidate < current
                if not improves:
                    self.trail_seen[key] = candle["t"]
                    continue
                # Do not submit a stop already through the current mark; let the existing exchange stop govern.
                if not mark or (candidate >= mark if sign > 0 else candidate <= mark):
                    self.trail_seen[key] = candle["t"]
                    continue
                self.client.call("PUT", f"/positions/{pos['dealId']}",
                                 json={"stopLevel": candidate})
                self.trail_seen[key] = candle["t"]
                changed += 1
                log.info("ART trailing %s %s : SL %s -> %s (cloture H1 %s, ATR14 x %s)",
                         epic, direction, current, candidate, candle["t"], atr_multiple)
        active = {(p["market"]["epic"], p["position"].get("positionIdx", 0),
                   p["position"].get("dealId"), p["position"].get("createdDateUTC")) for p in positions}
        self.trail_seen = {key: value for key, value in self.trail_seen.items() if key in active}
        return changed

    def freeze(self, epic, res, cell):
        """Garde les memes SL et TP tant que la tendance ne s'est pas retournee."""
        kept = self.levels.get((epic, res))
        if kept and kept["side"] == cell["side"] and (cell["clipped"] or kept["anchor"] == cell["anchor"]):
            cell.update(kept)
        else:
            self.levels[(epic, res)] = {k: cell[k] for k in ("side", "anchor", "entry", "sl", "tp")}
        return cell

    def wall(self, now=None):
        now = now or datetime.now(timezone.utc)
        real = {}
        take_profits = {}
        try:
            for order in self.working_orders():
                link_id = order.get("orderLinkId", "")
                match = re.match(r"^dema-tp([1-3])-", link_id)
                if match:
                    epic = order.get("marketData", {}).get("epic")
                    level = order.get("workingOrderData", {}).get("orderLevel")
                    if epic and level is not None:
                        levels = take_profits.setdefault(epic, [None, None, None])
                        levels[int(match.group(1)) - 1] = level
        except Exception:
            log.exception("Ordres TP indisponibles pour le mur DEMA")
        try:
            positions = self.positions()
        except Exception:
            log.exception("Positions réelles indisponibles pour le mur DEMA")
            positions = self.status["positions"]
        for p in positions:
            pos = p["position"]
            epic = p["market"]["epic"]
            real[p["market"]["epic"]] = {
                "side": "ACHAT" if pos["direction"] == "BUY" else "VENTE", "entry": pos["level"],
                "sl": pos.get("stopLevel"), "tp": pos.get("profitLevel"),
                "tps": take_profits.get(epic, [None, None, None]),
                "size": pos["size"]}
        cells = {}
        for epic in self.epics:
            cells[epic] = {}
            for res, minutes in FRAMES.items():
                try:
                    cell = analyze(self.chart(epic, res), minutes, now)
                    cells[epic][res] = self.freeze(epic, res, cell) if cell else None
                except Exception:  # une case en echec ne bloque pas le mur
                    log.exception("Case indisponible : %s %s", epic, res)
                    cells[epic][res] = None
        return {"cells": cells, "real": real}

    def state(self):
        s = self.status
        return {"enabled": self.enabled, "balance": s["balance"], "currency": s["currency"],
                "error": s["error"], "journal": list(self.journal)}

    def note(self, message):
        log.info(message)
        self.journal.appendleft(f"{datetime.now(timezone.utc):%d/%m %H:%M} UTC - {message}")

    def account(self):
        accounts = self.client.call("GET", "/accounts")["accounts"]
        current = self.client.call("GET", "/session")["accountId"]
        return next(a for a in accounts if a["accountId"] == current)

    def positions(self):
        return self.client.call("GET", "/positions")["positions"]

    def own_positions(self):
        """Positions ouvertes par les moteurs DEMA, et elles seules."""
        import engine
        return [p for p in self.positions()
                if p["position"].get("label") in engine.UNITS and p["market"]["epic"] in self.epics]

    def close_all(self):
        for p in self.own_positions():  # vos positions et vos ordres ne sont jamais touches
            self.client.call("DELETE", "/positions/" + p["position"]["dealId"])
            self.note(f"Fermeture demandee : {p['market']['epic']} {p['position']['label']}")

    def own_losses(self, now):
        """(perte du jour, perte de la semaine) des seuls trades de DEMA."""
        import engine
        open_now = {p["position"]["dealId"]: p["position"].get("upl") or 0
                    for p in self.status["positions"] if p["position"].get("label") in engine.UNITS}
        self.own_ids |= set(open_now)
        day = now.replace(hour=0, minute=0, second=0, microsecond=0)
        week = day - timedelta(days=now.weekday())
        closed = []
        if self.own_ids or getattr(self.client, "dedicated", False):
            fmt = "%Y-%m-%dT%H:%M:%S"
            transactions = self.client.call("GET", "/history/transactions", params={
                "from": week.strftime(fmt), "to": now.strftime(fmt), "type": "TRADE"})["transactions"]
            closed = (transactions if getattr(self.client, "dedicated", False) else
                      [x for x in transactions if str(x.get("positionId")) in self.own_ids])
        losses = []
        for k, start in enumerate((day, week)):
            if self.baselines[k][0] != start:  # nouveau jour ou semaine : point de depart du latent
                self.baselines[k] = (start, dict(open_now))
            since = start.strftime("%Y-%m-%dT%H:%M:%S")
            realized = sum(float(x["size"]) for x in closed if x["dateUtc"] >= since)
            losses.append(-(realized + sum(open_now.values()) - sum(self.baselines[k][1].values())))
        return losses

    def tick(self, now=None):
        import engine
        now = now or datetime.now(timezone.utc)
        if self.close_requested:
            self.close_all()
            self.close_requested = False  # reste vrai en cas d'erreur : nouvel essai au tour suivant

        account = self.account()
        equity = account["balance"]["balance"]
        self.hedging = account.get("hedging", True)
        positions = self.positions()
        self.status.update(balance=equity, currency=account["currency"], positions=positions,
                           updated=now, error="")

        day_loss, week_loss = self.own_losses(now)
        if self.enabled and day_loss >= equity * self.daily_loss_pct / 100:
            self.enabled = False
            self.note("Limite de perte du jour de DEMA atteinte : DEMA mis en pause")
        engine.manage(self, positions, now)
        if not self.enabled or week_loss >= equity * WEEKLY_LOSS_PCT / 100:
            return
        if not self.hedging and not getattr(self.client, "dedicated", False):
            self.enabled = False
            self.note("Compte en netting non dédié : DEMA mis en pause pour éviter les positions mélangées.")
            return

        for epic in self.epics:
            for name in engine.UNITS:
                try:
                    before = self.journal[0] if self.journal else None
                    engine.enter(self, epic, name, positions, equity, account["currency"], now)
                    if (self.journal[0] if self.journal else None) != before:
                        positions = self.positions()
                except Exception as exc:  # un marche en echec ne bloque pas les autres
                    self.note(f"{epic} {name} : erreur {exc}")

    def run(self, interval=30):
        while True:
            try:
                self.tick()
                self.record()
            except Exception as exc:
                self.status["error"] = str(exc)
                log.exception("Erreur dans la boucle")
            self.wake.wait(interval)
            self.wake.clear()


def make_handler(bot, password, manual_bot=None):
    csrf = secrets.token_urlsafe(24)

    page = (Path(__file__).parent / "page.html").read_text(encoding="utf-8").replace("__CSRF__", csrf)

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def reply(self, code, body="", headers=(), kind="text/html"):
            data = body.encode()
            self.send_response(code)
            for name, value in headers:
                self.send_header(name, value)
            self.send_header("Content-Type", kind + "; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def authorized(self):
            if not password:
                return True
            expected = "Basic " + base64.b64encode(f"admin:{password}".encode()).decode()
            if hmac.compare_digest(self.headers.get("Authorization", "").encode(), expected.encode()):
                return True
            self.reply(401, "Accès refusé", [("WWW-Authenticate", 'Basic realm="DEMA"')])
            return False

        def do_GET(self):
            if self.path == "/healthz":
                return self.reply(200, "ok")
            if not self.authorized():
                return
            url = urlsplit(self.path)
            if url.path == "/":
                return self.reply(200, page)
            if url.path == "/api/stream":
                try:
                    epic = parse_qs(url.query).get("epic", [""])[0]
                    if epic not in bot.epics:
                        return self.reply(400, "Marche inconnu")
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                    self.send_header("Cache-Control", "no-cache, no-transform")
                    self.send_header("X-Accel-Buffering", "no")
                    self.send_header("Connection", "keep-alive")
                    self.end_headers()
                    last_version = None
                    heartbeat = time.monotonic()
                    while True:
                        quote = bot.client.live_ticker(epic)
                        if quote and quote.get("version") != last_version:
                            payload = json.dumps(quote, separators=(",", ":"))
                            self.wfile.write(f"data: {payload}\n\n".encode())
                            self.wfile.flush()
                            last_version = quote.get("version")
                            heartbeat = time.monotonic()
                        elif time.monotonic() - heartbeat >= 10:
                            self.wfile.write(b": keep-alive\n\n")
                            self.wfile.flush()
                            heartbeat = time.monotonic()
                        time.sleep(0.1)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    return
            if url.path == "/api/book":
                if manual_bot is None:
                    return self.reply(503, json.dumps({"message": "Compte manuel non configuré"}),
                                      kind="application/json")
                try:
                    data = manual_bot.book()
                except (KeyError, ValueError):
                    return self.reply(400, "Demande invalide")
                except Exception:
                    log.exception("Bybit indisponible")
                    return self.reply(502, "Bybit indisponible")
                return self.reply(200, json.dumps(data), kind="application/json")
            if url.path == "/api/quote":
                try:
                    data = bot.quote(parse_qs(url.query)["epic"][0])
                except (KeyError, ValueError):
                    return self.reply(400, "Demande invalide")
                except Exception:
                    log.exception("Cotation Bybit indisponible")
                    return self.reply(502, "Cotation indisponible")
                return self.reply(200, json.dumps(data), kind="application/json")
            if url.path == "/api/state":
                return self.reply(200, json.dumps(bot.state()), kind="application/json")
            if url.path == "/api/ticker":
                try:
                    epic = parse_qs(url.query)["epic"][0]
                    if epic not in bot.epics:
                        raise ValueError("Marché inconnu")
                    quote = bot.client.call("GET", f"/tickers/{epic}")
                except (KeyError, ValueError):
                    return self.reply(400, "Demande invalide")
                except Exception:
                    log.exception("Ticker Bybit indisponible")
                    return self.reply(502, "Cours indisponible")
                return self.reply(200, json.dumps(quote), kind="application/json")
            if url.path == "/api/open-trades":
                try:
                    import engine
                    take_profits = {}
                    for order in bot.working_orders():
                        link_id = order.get("orderLinkId", "")
                        match = re.match(r"^dema-tp([1-3])-", link_id)
                        if not match:
                            continue
                        epic = order.get("marketData", {}).get("epic")
                        level = order.get("workingOrderData", {}).get("orderLevel")
                        if epic and level is not None:
                            take_profits.setdefault(epic, []).append((int(match.group(1)), level))
                    positions = bot.positions()
                    targets_by_symbol = {}
                    for position in positions:
                        pos = position["position"]
                        epic = position["market"]["epic"]
                        if pos.get("label") not in engine.UNITS:
                            continue
                        placed = [None, None, None]
                        for index, level in take_profits.get(epic, []):
                            placed[index - 1] = level
                        estimated = [None, None, None]
                        created = pos.get("createdDateUTC")
                        if created and any(level is None for level in placed):
                            try:
                                opened_at = datetime.fromisoformat(created.replace("Z", "+00:00"))
                                if opened_at.tzinfo is None:
                                    opened_at = opened_at.replace(tzinfo=timezone.utc)
                                hourly = bot.chart(epic, "HOUR")
                                candles = closed_rows(hourly, FRAMES["HOUR"], opened_at)
                                if candles:
                                    index = len(candles) - 1
                                    atr_at_entry = atr_series(hourly)[index]
                                    risk = 1.5 * atr_at_entry
                                    sign = 1 if pos["direction"] == "BUY" else -1
                                    estimated = [pos["level"] + sign * risk * ratio
                                                 for ratio in (1, 2, 3.5)]
                            except Exception:
                                log.exception("Impossible d'estimer les objectifs DEMA pour %s", epic)
                        targets_by_symbol[epic] = {
                            "tps": [placed[i] if placed[i] is not None else estimated[i]
                                    for i in range(3)],
                            "tpPlaced": [price is not None for price in placed],
                        }
                    open_trades = [{
                        "market": p["market"]["epic"],
                        "side": p["position"]["direction"],
                        "size": p["position"].get("size", 0),
                        "entry": p["position"].get("level", 0),
                        "sl": p["position"].get("stopLevel"),
                        "tp": p["position"].get("profitLevel"),
                        "tps": targets_by_symbol.get(p["market"]["epic"], {}).get("tps", [None, None, None]),
                        "tpPlaced": targets_by_symbol.get(p["market"]["epic"], {}).get("tpPlaced", [False] * 3),
                        "current": p["position"].get("markPrice"),
                        "upl": p["position"].get("upl", 0),
                        "engine": p["position"].get("label", "DEMA"),
                    } for p in positions if p["position"].get("label") in engine.UNITS]
                except Exception:
                    log.exception("Positions DEMA indisponibles")
                    return self.reply(502, json.dumps({"message": "Positions indisponibles"}),
                                      kind="application/json")
                return self.reply(200, json.dumps(open_trades), kind="application/json")
            if url.path == "/api/dema":
                return self.reply(200, json.dumps(bot.wall()), kind="application/json")
            if url.path == "/api/markers":
                return self.reply(200, json.dumps(bot.markers()), kind="application/json")
            if url.path == "/api/setups":
                return self.reply(200, json.dumps(bot.setups()), kind="application/json")
            if url.path == "/api/journal":
                return self.reply(200, json.dumps(list(bot.analyses)), kind="application/json")
            if url.path == "/api/rubans":
                return self.reply(200, json.dumps(bot.ribbons()), kind="application/json")
            if url.path == "/api/trades":
                try:
                    rows = bot.trades()
                except Exception:
                    log.exception("Historique indisponible")
                    return self.reply(502, "Historique indisponible")
                return self.reply(200, json.dumps(rows), kind="application/json")
            if url.path == "/api/chart":
                query = parse_qs(url.query)
                try:
                    rows = bot.chart(query["epic"][0], query["res"][0])
                except (KeyError, ValueError):
                    return self.reply(400, "Demande invalide")
                except Exception:
                    log.exception("Graphique indisponible")
                    return self.reply(502, "Graphique indisponible")
                return self.reply(200, json.dumps(rows), kind="application/json")
            self.reply(404, "Introuvable")

        def do_POST(self):
            if not self.authorized():
                return
            length = min(int(self.headers.get("Content-Length", 0)), 4096)
            form = parse_qs(self.rfile.read(length).decode())
            if not hmac.compare_digest(form.get("csrf", [""])[0].encode(), csrf.encode()):
                return self.reply(403, "Rechargez la page puis réessayez.")
            actions = {"/order": manual_bot.place, "/order/modify": manual_bot.modify_order,
                       "/order/cancel": manual_bot.cancel, "/position/modify": manual_bot.modify_position,
                       "/position/close": manual_bot.close_one} if manual_bot else {}
            if self.path in ("/order", "/order/modify", "/order/cancel", "/position/modify", "/position/close") and not manual_bot:
                return self.reply(503, json.dumps({"message": "Compte manuel non configuré"}),
                                  kind="application/json")
            if self.path in actions:
                try:
                    message, code = actions[self.path]({k: v[0] for k, v in form.items()}), 200
                except ValueError as exc:
                    message, code = str(exc), 400
                except BrokerError as exc:
                    message, code = f"Refusé par Bybit : {exc}", 400
                except Exception:
                    log.exception("Ordre manuel")
                    message, code = "Pas de reponse : verifiez la liste avant de recommencer.", 502
                return self.reply(code, json.dumps({"message": message}), kind="application/json")
            if self.path == "/start":
                bot.enabled = True
                bot.note("DEMA démarré")
            elif self.path == "/stop":
                bot.enabled = False
                bot.note("DEMA mis en pause")
            elif self.path == "/close":
                bot.enabled = False
                bot.close_requested = True
                bot.note("Fermeture de toutes les positions demandée")
            else:
                return self.reply(404, "Introuvable")
            bot.wake.set()
            self.reply(204)

        def log_message(self, *args):
            pass

    return Handler


def trailing_loop(bots, atr_multiple, interval=15):
    """Run separately from strategy enable/disable, for bot and configured manual accounts."""
    if atr_multiple <= 0:
        log.info("ART trailing désactivé (TRAIL_ATR=0)")
        return
    log.info("ART trailing actif : ATR H1 x %s sur GOLD, BTCUSD, ETHUSD", atr_multiple)
    while True:
        for account_bot in bots:
            try:
                changed = account_bot.trail_positions(atr_multiple)
                if changed:
                    log.info("ART trailing : %s stop(s) mis à jour sur %s",
                             changed, account_bot.client.account_label)
            except Exception:
                log.exception("ART trailing : contrôle impossible pour %s",
                              getattr(account_bot.client, "account_label", "compte"))
        time.sleep(interval)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    load_local_env()
    env = os.environ
    epics = [epic.strip() for epic in env.get("EPICS", "GOLD,BTCUSD,ETHUSD").split(",") if epic.strip()]
    symbols = {"GOLD": env.get("SYMBOL_GOLD"), "BTCUSD": env.get("SYMBOL_BTC"),
               "ETHUSD": env.get("SYMBOL_ETH")}
    bybit_mode = env.get("BYBIT_ENV", "demo").strip().lower()
    if bybit_mode not in ("demo", "testnet", "mainnet"):
        raise SystemExit("BYBIT_ENV doit être testnet, demo ou mainnet")
    require_bot_api_credentials(env)
    password = env.get("DASHBOARD_PASSWORD", "").strip()
    host = env.get("HOST", "127.0.0.1").strip()
    try:
        validate_dashboard_access(host, password)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    client = BybitClient(env["BYBIT_BOT_API_KEY"], env["BYBIT_BOT_API_SECRET"], epics,
                    symbols=symbols, account_label="DEMA_H1", mode=bybit_mode)
    client.start_market_stream()
    manual_key, manual_secret = env.get("BYBIT_MANUAL_API_KEY"), env.get("BYBIT_MANUAL_API_SECRET")
    if bool(manual_key) != bool(manual_secret):
        raise SystemExit("BYBIT_MANUAL_API_KEY et BYBIT_MANUAL_API_SECRET doivent être configurées ensemble")
    manual_bot = None
    if manual_key and manual_secret:
        manual_client = BybitClient(manual_key, manual_secret, epics,
                                    symbols=symbols, account_label="MANUEL", mode=bybit_mode)
        manual_client.start_market_stream()
        manual_bot = Bot(manual_client, epics)
    bot = Bot(client, epics,
              float(env.get("DEMA_RISK_PCT", "0.1")), float(env.get("DAILY_LOSS_PCT", "3")))
    try:
        trail_atr = trail_atr_setting(env.get("TRAIL_ATR"))
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    bot.enabled = auto_start_enabled(bybit_mode, env.get("BOT_AUTO_START"))
    if bot.enabled:
        bot.note(f"DEMA démarré automatiquement sur Bybit {bybit_mode}")
    threading.Thread(target=bot.run, daemon=True).start()
    trail_bots = [bot] + ([manual_bot] if manual_bot else [])
    threading.Thread(target=trailing_loop, args=(trail_bots, trail_atr),
                     daemon=True, name="art-trailing").start()
    port = int(env.get("PORT", "10000"))
    ThreadingHTTPServer((host, port), make_handler(bot, password, manual_bot)).serve_forever()


if __name__ == "__main__":
    main()
