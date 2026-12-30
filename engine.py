"""Moteurs d'ordres DEMA_H1, DEMA_H4 et DEMA_D1, repris de BotDEMA 5.26.0 (DemaOrdres.mqh)."""
from datetime import datetime, timedelta, timezone

import bot as B

UNITS = {"DEMA_H1": ("HOUR", 60, 24), "DEMA_H4": ("HOUR_4", 240, 12), "DEMA_D1": ("DAY", 1440, None)}
MAX_SPREAD_R = 0.20  # garde sur le cout : le spread ne depasse pas 20 % du risque
CRYPTO = ("BTCUSD", "ETHUSD")


def when(row):
    return datetime.fromisoformat(row["t"].replace("Z", "+00:00"))


def states_of(rows):
    closes = [r["c"] for r in rows]
    gaps = [a - b for a, b in zip(B.dema(closes, 6), B.dema(closes, 25))]
    return gaps, B.dema_states(gaps, B.atr_series(rows))


def d1_direction(bot, epic, now):
    """Sens de l'EMA 8-89 D1 : range, ou penchant net (4 paires sur 5). 0 = le filtre laisse passer."""
    cell = B.ribbon(bot.chart(epic, "DAY"), 1440, now)
    if not cell:
        return 0
    if cell["state"]:
        return cell["state"]
    return 1 if cell["up"] >= 4 else -1 if cell["down"] >= 4 else 0


def entry_allowed(epic, now):
    """01:00 a 20:59 GMT, pas d'entree le vendredi des 15:00, or ferme le week-end."""
    day = now.weekday()
    return 1 <= now.hour < 21 and not (day == 4 and now.hour >= 15) and (day < 5 or epic in CRYPTO)


def signal(bot, epic, name, now):
    """(sens, bougies, cle) a prendre maintenant, ou None."""
    res, minutes, _ = UNITS[name]
    rows = B.closed_rows(bot.chart(epic, res), minutes, now)
    if len(rows) < (200 if res == "DAY" else 60):
        return None
    length = timedelta(minutes=minutes)
    if res == "DAY":
        gaps, _ = states_of(rows)
        side = 1 if gaps[-1] > 0 else -1
        run = 1
        while run < 4 and (gaps[-run - 1] > 0) == (side > 0):
            run += 1
        crossed = when(rows[-run]) + length
        # Pas de croisement anterieur au demarrage : sa prise eventuelle serait oubliee.
        if run > 3 or crossed < bot.started:
            return None
        return side, rows, crossed
    _, states = states_of(rows)
    end = when(rows[-1]) + length
    if not states[-1] or states[-1] == states[-2] or now - end > timedelta(minutes=10):
        return None
    return states[-1], rows, end


def exit_reason(bot, position, name, now):
    """Motif de fermeture d'une position d'un moteur, ou None."""
    epic, data = position["market"]["epic"], position["position"]
    res, minutes, longest = UNITS[name]
    side = 1 if data["direction"] == "BUY" else -1
    if res != "DAY" and now.weekday() == 4 and now.hour >= 20:
        return "cloture du vendredi"
    rows = B.closed_rows(bot.chart(epic, res), minutes, now)
    if len(rows) < 60 or not data.get("createdDateUTC"):
        return None
    gaps, states = states_of(rows)
    if res == "DAY":
        return "croisement inverse" if side * gaps[-1] < 0 else None
    opened = datetime.fromisoformat(data["createdDateUTC"].rstrip("Z")).replace(tzinfo=timezone.utc)
    start = None  # premiere bougie "retournee" depuis que l'etat a quitte le sens de la position
    for i, row in enumerate(rows):
        if when(row) + timedelta(minutes=minutes) <= opened or states[i] == side:
            start = None
        elif start is None and states[i] == -side:
            start = i
    if start is None:
        return None
    # "Simple rebond" : tendance D1 dans le sens et cloture du bon cote de l'EMA 89.
    if d1_direction(bot, epic, now) != side:
        return "DEMA retournee et tendance D1 non confirmee"
    if side * (rows[-1]["c"] - B.ema([r["c"] for r in rows], 89)[-1]) <= 0:
        return "DEMA retournee et support EMA 89 casse"
    return "rebond trop long" if len(rows) - 1 - start >= longest else None


def manage(bot, positions, now):
    """Les positions sont clôturées uniquement par les SL/TP natifs Bybit."""
    return


def enter(bot, epic, name, positions, equity, currency, now):
    found = signal(bot, epic, name, now)
    if not found or not entry_allowed(epic, now):
        return
    side, rows, key = found
    mine = [p for p in positions if p["market"]["epic"] == epic]
    labels = [p["position"].get("label") for p in mine]
    # Bybit has one net position per symbol in one-way mode. The bot account is
    # isolated from manual trades, so use one active DEMA position per symbol.
    if mine or bot.seen.get((epic, name)) == key:
        return
    if d1_direction(bot, epic, now) == -side:
        bot.seen[(epic, name)] = key
        bot.note(f"{epic} {name} : signal refuse, contre la tendance D1")
        return
    market = bot.client.call("GET", f"/markets/{epic}")
    instrument, rules, snap = market["instrument"], market["dealingRules"], market["snapshot"]
    if snap["marketStatus"] != "TRADEABLE":
        return
    bot.seen[(epic, name)] = key  # avant l'ordre : un echec ne doit pas provoquer de doublon
    if instrument["currency"] != currency or instrument.get("lotSize", 1) != 1:
        bot.note(f"{epic} : ignore, le calcul du risque exige un compte en {instrument['currency']}")
        return
    stop = max(1.5 * B.atr_series(rows)[-1], B.min_distance(rules, snap["offer"]))
    if (snap["offer"] - snap["bid"]) / stop >= MAX_SPREAD_R:
        bot.note(f"{epic} {name} : signal refuse, spread trop grand")
        return
    risk_size = B.position_size(equity, bot.risk_pct, stop, rules)
    if not risk_size:
        bot.note(f"{epic} {name} : taille minimale trop risquee pour ce capital")
        return
    minimum = rules["minDealSize"]["value"]
    size = minimum * 3  # taille minimale pour trois ordres TP respectant chacun le lot minimum
    if risk_size < size:
        bot.note(f"{epic} {name} : lot minimum trop risqué pour répartir trois TP")
        return
    direction = "BUY" if side > 0 else "SELL"
    ref = bot.client.call("POST", "/positions", json={
        "epic": epic, "direction": direction, "size": size,
        "stopDistance": round(stop, 2), "label": name})["dealReference"]
    result = bot.client.call("GET", f"/confirms/{ref}")
    if result.get("dealStatus") == "ACCEPTED":
        entry = float(result.get("avgPrice") or snap["offer"] if direction == "BUY" else
                      result.get("avgPrice") or snap["bid"])
        sign = 1 if side > 0 else -1
        targets = [entry + sign * stop * ratio for ratio in (1, 2, 3.5)]
        bot.client.call("POST", f"/positions/{epic}:0/brackets", json={
            "stopLevel": entry - sign * stop, "takeProfits": targets, "size": size})
        bot.note(f"{epic} {name} : {direction} {size}, SL + 3 TP configurés")
    else:
        bot.note(f"{epic} {name} : {direction} {size} -> {result.get('dealStatus')}")
