import asyncio
import json
import logging
import math
import time
from uuid import uuid4
from collections import deque
from contextlib import asynccontextmanager

import websockets
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse

# V75 INTELLIGENCE V4.3.1
# Independent alerts-only scalp and swing engines.
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("V75_Intelligence")

WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"
EXPECTED_SYMBOL = "1HZ75V"
ENGINE_VERSION = "4.3.1"

TIMEFRAMES = {
    "M1": 60,
    "M5": 300,
    "M15": 900,
    "H1": 3600,
    "H4": 14400,
}

MAX_CANDLES = 700
HISTORY_COUNT = 500
ATR_PERIOD = 14
TICK_STALE_SECONDS = 15
MIN_SETUP_RR = 2.0
SETUP_MAX_WAIT_CANDLES = 30
LIQUIDITY_NEAR_ATR = 1.5
LIQUIDITY_MID_ATR = 4.0

state = {
    "connected": False,
    "symbol": None,
    "symbol_name": None,
    "price": None,
    "last_tick": None,
    "last_tick_epoch": None,
    "last_tick_received_at": None,
    "last_update": None,
    "message": "Starting...",
    "last_error": None,
    "available_symbols": [],
    "late_ticks_ignored": 0,
    "candles": {
        tf: deque(maxlen=MAX_CANDLES)
        for tf in TIMEFRAMES
    },
    "candle_history_loaded": {
        tf: 0 for tf in TIMEFRAMES
    },
    "candle_history_errors": {
        tf: None for tf in TIMEFRAMES
    },
    "candle_gaps": {
        tf: [] for tf in TIMEFRAMES
    },
}

# Independent setup engines.
# Runtime state remains in memory in this release.
# SQLite persistence is deliberately outside V4.3.1 scope.
setup_engines = {
    "scalp": {
        "strategy": "SCALP",
        "status": "IDLE",
        "phase": "IDLE",
    },
    "swing": {
        "strategy": "SWING",
        "status": "IDLE",
        "phase": "IDLE",
    },
}

alert_events = deque(maxlen=1000)
setup_outcomes = deque(maxlen=500)


def emit_alert(strategy, alert_type, setup, price=None, details=None):
    numeric_price = None

    if price is not None:
        try:
            candidate = float(price)
            if math.isfinite(candidate):
                numeric_price = round(candidate, 5)
        except (TypeError, ValueError):
            numeric_price = None

    event = {
        "id": str(uuid4()),
        "strategy": strategy.upper(),
        "type": alert_type,
        "setup_id": setup.get("setup_id"),
        "direction": setup.get("direction"),
        "time": int(time.time()),
        "price": numeric_price,
        "details": details or {},
    }

    alert_events.appendleft(event)

    logger.info(
        "V75 %s alert: %s %s",
        strategy,
        alert_type,
        setup.get("direction"),
    )

    return event



def clean_candle(candle):
    item = {
        "epoch": int(candle["epoch"]),
        "open": float(candle["open"]),
        "high": float(candle["high"]),
        "low": float(candle["low"]),
        "close": float(candle["close"]),
    }

    values = [
        item[k]
        for k in ("open", "high", "low", "close")
    ]

    if not all(math.isfinite(v) for v in values):
        raise ValueError("Non-finite OHLC value")

    if item["high"] < max(
        item["open"], item["close"], item["low"]
    ):
        raise ValueError("Invalid candle high")

    if item["low"] > min(
        item["open"], item["close"], item["high"]
    ):
        raise ValueError("Invalid candle low")

    return item


def record_gaps(timeframe, candles):
    seconds = TIMEFRAMES[timeframe]
    gaps = []

    for previous, current in zip(candles, candles[1:]):
        delta = current["epoch"] - previous["epoch"]

        if delta > seconds:
            gaps.append({
                "after": previous["epoch"],
                "before": current["epoch"],
                "missing_buckets": max(
                    0, delta // seconds - 1
                ),
            })

    state["candle_gaps"][timeframe] = gaps[-50:]
    return gaps


def load_historical_candles(timeframe, candles):
    target = state["candles"][timeframe]
    unique = {}

    for candle in candles:
        item = clean_candle(candle)
        unique[item["epoch"]] = item

    ordered = [
        unique[e]
        for e in sorted(unique)[-MAX_CANDLES:]
    ]

    target.clear()
    target.extend(ordered)

    state["candle_history_loaded"][timeframe] = len(target)
    state["candle_history_errors"][timeframe] = None

    record_gaps(timeframe, ordered)

    logger.info(
        "%s: loaded %s candles",
        timeframe,
        len(target),
    )


def update_candles(epoch, price):
    epoch = int(epoch)
    price = float(price)

    if not math.isfinite(price) or price <= 0:
        return

    for timeframe, seconds in TIMEFRAMES.items():
        bucket = (epoch // seconds) * seconds
        candles = state["candles"][timeframe]

        if candles and bucket == candles[-1]["epoch"]:
            candle = candles[-1]
            candle["high"] = max(candle["high"], price)
            candle["low"] = min(candle["low"], price)
            candle["close"] = price

        elif not candles or bucket > candles[-1]["epoch"]:
            if (
                candles
                and bucket - candles[-1]["epoch"] > seconds
            ):
                missing = max(
                    0,
                    (bucket - candles[-1]["epoch"]) // seconds - 1,
                )

                state["candle_gaps"][timeframe].append({
                    "after": candles[-1]["epoch"],
                    "before": bucket,
                    "missing_buckets": missing,
                })

                state["candle_gaps"][timeframe] = (
                    state["candle_gaps"][timeframe][-50:]
                )

            candles.append({
                "epoch": bucket,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
            })

        else:
            # Ignore out-of-order ticks.
            state["late_ticks_ignored"] += 1


def candle_sets(timeframe):
    seconds = TIMEFRAMES[timeframe]
    now = int(time.time())

    candles = list(state["candles"][timeframe])

    completed = [
        c for c in candles
        if c["epoch"] + seconds <= now
    ]

    forming = [
        c for c in candles
        if c["epoch"] + seconds > now
    ]

    return completed, forming


def find_swing_points(candles, left=2, right=2):
    highs = []
    lows = []

    for i in range(left, len(candles) - right):
        current = candles[i]

        surrounding = (
            candles[i-left:i]
            + candles[i+1:i+right+1]
        )

        if all(
            current["high"] > x["high"]
            for x in surrounding
        ):
            highs.append({
                "index": i,
                **current,
            })

        if all(
            current["low"] < x["low"]
            for x in surrounding
        ):
            lows.append({
                "index": i,
                **current,
            })

    return highs, lows


def calculate_atr(candles, period=ATR_PERIOD):
    if len(candles) < period + 1:
        return None

    ranges = []

    for previous, current in zip(
        candles, candles[1:]
    ):
        ranges.append(max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"]),
        ))

    recent = ranges[-period:]

    return (
        sum(recent) / len(recent)
        if recent else None
    )


def detect_fvgs(candles, lookback=100):
    found = []
    start = max(2, len(candles) - lookback)

    for i in range(start, len(candles)):
        first = candles[i-2]
        third = candles[i]

        if third["low"] > first["high"]:
            found.append({
                "direction": "Bullish",
                "lower": first["high"],
                "upper": third["low"],
                "epoch": third["epoch"],
            })

        elif third["high"] < first["low"]:
            found.append({
                "direction": "Bearish",
                "lower": third["high"],
                "upper": first["low"],
                "epoch": third["epoch"],
            })

    return found


def track_fvg_lifecycle(fvgs, candles):
    results = []

    for fvg in fvgs:
        lower = fvg["lower"]
        upper = fvg["upper"]
        formed = fvg["epoch"]

        later = [
            c for c in candles
            if c["epoch"] > formed
        ]

        touched = any(
            c["high"] >= lower and c["low"] <= upper
            for c in later
        )

        if fvg["direction"] == "Bullish":
            filled = any(
                c["low"] <= lower
                for c in later
            )
        else:
            filled = any(
                c["high"] >= upper
                for c in later
            )

        status = (
            "FILLED" if filled
            else "MITIGATED" if touched
            else "UNTOUCHED"
        )

        results.append({
            **fvg,
            "status": status,
        })

    return results


def detect_equal_levels(
    swings,
    key,
    tolerance,
    candles=None,
    current_price=None,
    atr=None,
    timeframe=None,
):
    """Cluster swing points and enrich pools with proximity, age and sweep state."""

    clusters = []

    for swing in swings:
        price = float(swing[key])

        match = next(
            (
                cluster
                for cluster in clusters
                if abs(
                    price
                    - sum(x[key] for x in cluster) / len(cluster)
                ) <= tolerance
            ),
            None,
        )

        if match is None:
            clusters.append([swing])
        else:
            match.append(swing)

    candles = candles or []
    results = []

    for cluster in clusters:
        if len(cluster) < 2:
            continue

        level = sum(
            float(x[key]) for x in cluster
        ) / len(cluster)

        last_touch = max(
            int(x["epoch"]) for x in cluster
        )

        last_index = max(
            int(x.get("index", 0)) for x in cluster
        )

        is_high = key == "high"

        later = (
            candles[last_index + 1:]
            if last_index + 1 < len(candles)
            else []
        )

        # A pool is swept only after a later candle trades
        # through it and closes back inside.
        swept = any(
            (
                c["high"] > level + tolerance
                and c["close"] < level
            ) if is_high else (
                c["low"] < level - tolerance
                and c["close"] > level
            )
            for c in later
        )

        distance = (
            abs(float(current_price) - level)
            if current_price is not None
            else None
        )

        distance_atr = (
            distance / atr
            if distance is not None and atr
            else None
        )

        proximity = (
            "NEAR"
            if distance_atr <= LIQUIDITY_NEAR_ATR
            else "MID"
            if distance_atr <= LIQUIDITY_MID_ATR
            else "FAR"
        ) if distance_atr is not None else "UNKNOWN"

        age_candles = max(
            0,
            len(candles) - 1 - last_index,
        )

        distance_component = max(
            0.0,
            35.0 - (distance_atr or 35.0) * 8.0,
        )

        recency_component = max(
            0.0,
            20.0 - age_candles * 0.20,
        )

        touch_component = min(
            20.0,
            len(cluster) * 5.0,
        )

        relevance = max(
            0.0,
            min(
                100.0,
                distance_component
                + recency_component
                + touch_component
                - (25.0 if swept else 0.0),
            ),
        )

        results.append({
            "level": round(level, 5),
            "touches": len(cluster),
            "last_touch_epoch": last_touch,
            "age_candles": age_candles,
            "swept": bool(swept),
            "relevance_score": round(relevance, 1),
            "pool_type": (
                "BUY_SIDE" if is_high else "SELL_SIDE"
            ),
            "distance_points": (
                round(distance, 5)
                if distance is not None else None
            ),
            "distance_atr": (
                round(distance_atr, 3)
                if distance_atr is not None else None
            ),
            "proximity": proximity,
            "side": (
                "ABOVE" if level > current_price else "BELOW"
            ) if current_price is not None else None,
            "timeframe": timeframe,
        })

    results.sort(
        key=lambda x: (
            -x["relevance_score"],
            x["swept"],
            (
                x["distance_atr"]
                if x["distance_atr"] is not None
                else float("inf")
            ),
        )
    )

    return results


def enrich_zones(
    zones,
    current_price,
    atr,
    latest_epoch,
    timeframe,
):
    """Attach comparable distance, age and a deterministic relevance score."""

    enriched = []
    seconds = TIMEFRAMES[timeframe]

    for zone in zones:
        lower = float(zone["lower"])
        upper = float(zone["upper"])

        distance = (
            0.0
            if lower <= current_price <= upper
            else min(
                abs(current_price - lower),
                abs(current_price - upper),
            )
        )

        distance_atr = (
            distance / atr if atr else None
        )

        age_candles = max(
            0,
            int(
                (latest_epoch - zone["epoch"]) / seconds
            ),
        )

        fresh_bonus = (
            20
            if zone.get("status") == "UNTOUCHED"
            else 8
            if zone.get("status") == "MITIGATED"
            else 0
        )

        proximity_bonus = max(
            0,
            30 - (distance_atr or 30) * 8,
        )

        age_penalty = min(
            20,
            age_candles * 0.25,
        )

        score = round(
            max(
                0,
                min(
                    100,
                    fresh_bonus
                    + proximity_bonus
                    + 20
                    - age_penalty,
                ),
            ),
            1,
        )

        enriched.append({
            **zone,
            "distance_points": round(distance, 5),
            "distance_atr": (
                round(distance_atr, 3)
                if distance_atr is not None else None
            ),
            "age_candles": age_candles,
            "relevance_score": score,
            "proximity": (
                "IN_ZONE"
                if distance == 0
                else "NEAR"
                if distance_atr is not None and distance_atr <= 1.5
                else "MID"
                if distance_atr is not None and distance_atr <= 4
                else "FAR"
            ),
        })

    enriched.sort(
        key=lambda x: (
            -x["relevance_score"],
            x["distance_points"],
            x["age_candles"],
        )
    )

    return enriched


def detect_order_block(candles, direction):
    # Candidate only: last opposing candle before displacement.
    if len(candles) < 3:
        return None

    for candle in reversed(candles[-7:-1]):
        bearish = candle["close"] < candle["open"]

        if direction == "Bullish" and bearish:
            return {
                "direction": direction,
                "lower": candle["low"],
                "upper": candle["high"],
                "epoch": candle["epoch"],
                "type": "Candidate bullish order block",
            }

        if direction == "Bearish" and not bearish:
            return {
                "direction": direction,
                "lower": candle["low"],
                "upper": candle["high"],
                "epoch": candle["epoch"],
                "type": "Candidate bearish order block",
            }

    return None


def analyze_structure(timeframe):
    completed, forming = candle_sets(timeframe)

    base = {
        "timeframe": timeframe,
        "completed_candles": len(completed),
        "forming_candle": forming[-1] if forming else None,
        "latest_completed_epoch": (
            completed[-1]["epoch"] if completed else None
        ),
        "latest_completed_close": (
            completed[-1]["close"] if completed else None
        ),
    }

    empty = {
        "bias": "Insufficient data",
        "event": "Waiting for more candles",
        "event_direction": None,
        "event_level": None,
        "event_epoch": None,
        "swing_high": None,
        "swing_low": None,
        "swing_high_epoch": None,
        "swing_low_epoch": None,
        "swing_high_count": 0,
        "swing_low_count": 0,
        "swing_highs": [],
        "swing_lows": [],
        "liquidity_sweep": None,
        "fvg": None,
        "fvgs": [],
        "atr": None,
        "displacement": None,
        "order_block_candidates": [],
        "equal_highs": [],
        "equal_lows": [],
        "nearby_liquidity": [],
        "ranked_fvgs": [],
        "latest_completed_candle": (
            completed[-1] if completed else None
        ),
    }

    if len(completed) < 30:
        return {**base, **empty}

    highs, lows = find_swing_points(completed)

    bias = "Range / Mixed"

    if len(highs) >= 2 and len(lows) >= 2:
        hh = highs[-1]["high"] > highs[-2]["high"]
        hl = lows[-1]["low"] > lows[-2]["low"]
        lh = highs[-1]["high"] < highs[-2]["high"]
        ll = lows[-1]["low"] < lows[-2]["low"]

        if hh and hl:
            bias = "Bullish"
        elif lh and ll:
            bias = "Bearish"

    latest = completed[-1]
    previous = completed[-2]

    last_high = highs[-1] if highs else None
    last_low = lows[-1] if lows else None

    event = "No confirmed structure break"
    direction = None
    event_level = None

    if (
        last_high
        and last_high["index"] < len(completed) - 1
        and latest["close"] > last_high["high"]
        and previous["close"] <= last_high["high"]
    ):
        direction = "Bullish"
        event_level = last_high["high"]
        event = (
            "Bullish CHoCH"
            if bias == "Bearish"
            else "Bullish BOS"
        )

    elif (
        last_low
        and last_low["index"] < len(completed) - 1
        and latest["close"] < last_low["low"]
        and previous["close"] >= last_low["low"]
    ):
        direction = "Bearish"
        event_level = last_low["low"]
        event = (
            "Bearish CHoCH"
            if bias == "Bullish"
            else "Bearish BOS"
        )

    sweep = None

    if (
        last_high
        and latest["high"] > last_high["high"]
        and latest["close"] < last_high["high"]
    ):
        sweep = {
            "direction": "Bearish",
            "level": last_high["high"],
            "description": (
                "Price swept above swing high and closed below it"
            ),
        }

    elif (
        last_low
        and latest["low"] < last_low["low"]
        and latest["close"] > last_low["low"]
    ):
        sweep = {
            "direction": "Bullish",
            "level": last_low["low"],
            "description": (
                "Price swept below swing low and closed above it"
            ),
        }

    atr = calculate_atr(completed)

    candle_range = latest["high"] - latest["low"]
    body = abs(latest["close"] - latest["open"])

    body_ratio = (
        body / candle_range
        if candle_range > 0
        else 0
    )

    displacement = None

    if atr and body >= 1.2 * atr and body_ratio >= 0.65:
        displacement = {
            "direction": (
                "Bullish"
                if latest["close"] > latest["open"]
                else "Bearish"
            ),
            "body": round(body, 5),
            "atr": round(atr, 5),
            "body_to_range": round(body_ratio, 3),
        }

    fvgs = track_fvg_lifecycle(
        detect_fvgs(completed),
        completed,
    )

    active_fvgs = [
        f for f in fvgs
        if f["status"] != "FILLED"
    ]

    fvg = active_fvgs[-1] if active_fvgs else None

    tolerance = max(
        (atr or 0) * 0.10,
        0.00001,
    )

    current_price = (
        state.get("price") or latest["close"]
    )

    equal_highs = detect_equal_levels(
        highs,
        "high",
        tolerance,
        completed,
        current_price,
        atr,
        timeframe,
    )

    equal_lows = detect_equal_levels(
        lows,
        "low",
        tolerance,
        completed,
        current_price,
        atr,
        timeframe,
    )

    nearby_liquidity = [
        x for x in equal_highs + equal_lows
        if x.get("proximity") in ("NEAR", "MID")
        and not x.get("swept")
    ]

    nearby_liquidity.sort(
        key=lambda x: (
            -x.get("relevance_score", 0),
            x.get("distance_atr", 999),
        )
    )

    order_blocks = []

    if displacement:
        candidate_ob = detect_order_block(
            completed,
            displacement["direction"],
        )

        if candidate_ob:
            candidate_ob["status"] = "UNTOUCHED"
            order_blocks.append(candidate_ob)

    ranked_fvgs = enrich_zones(
        fvgs,
        current_price,
        atr,
        latest["epoch"],
        timeframe,
    )

    ranked_order_blocks = enrich_zones(
        order_blocks,
        current_price,
        atr,
        latest["epoch"],
        timeframe,
    )

    best_active_fvg = next(
        (
            z for z in ranked_fvgs
            if z.get("status") != "FILLED"
        ),
        None,
    )

    if best_active_fvg is not None:
        fvg = best_active_fvg

    return {
        **base,
        "bias": bias,
        "event": event,
        "event_direction": direction,
        "event_level": (
            round(event_level, 5)
            if event_level is not None else None
        ),
        "event_epoch": (
            latest["epoch"] if direction else None
        ),
        "swing_high": (
            last_high["high"] if last_high else None
        ),
        "swing_high_epoch": (
            last_high["epoch"] if last_high else None
        ),
        "swing_low": (
            last_low["low"] if last_low else None
        ),
        "swing_low_epoch": (
            last_low["epoch"] if last_low else None
        ),
        "swing_high_count": len(highs),
        "swing_low_count": len(lows),
        "swing_highs": [
            {
                "price": x["high"],
                "epoch": x["epoch"],
            }
            for x in highs[-10:]
        ],
        "swing_lows": [
            {
                "price": x["low"],
                "epoch": x["epoch"],
            }
            for x in lows[-10:]
        ],
        "liquidity_sweep": sweep,
        "fvg": fvg,
        "fvgs": fvgs[-20:],
        "equal_highs": equal_highs,
        "equal_lows": equal_lows,
        "nearby_liquidity": nearby_liquidity[:10],
        "ranked_fvgs": ranked_fvgs[:10],
        "order_block_candidates": ranked_order_blocks,
        "atr": (
            round(atr, 5)
            if atr is not None else None
        ),
        "displacement": displacement,
        "latest_completed_candle": latest,
    }
    



def select_structural_trigger(analyses, timeframes):
    """Use the highest-priority current completed structural event."""

    for tf in timeframes:
        a = analyses[tf]

        if (
            a.get("event_direction") in ("Bullish", "Bearish")
            and a.get("event_level") is not None
        ):
            return {
                "timeframe": tf,
                "direction": a["event_direction"],
                "event": a.get("event"),
                "level": float(a["event_level"]),
                "epoch": int(
                    a.get("event_epoch")
                    or a.get("latest_completed_epoch")
                    or 0
                ),
                "bias": a.get("bias"),
            }

    return None


def directional_evidence(analyses, timeframes, direction, field):
    for tf in timeframes:
        value = analyses[tf].get(field)

        if (
            isinstance(value, dict)
            and value.get("direction") == direction
        ):
            return tf, value

    return None, None


def build_engine_assessment(name, analyses):
    if name == "scalp":
        trigger_tfs = ("M5", "M1")
        context_tfs = ("M5", "M1")
        label = "SCALP"
    else:
        # H4 event remains valid structural evidence
        # even when H4 directional bias is mixed.
        trigger_tfs = ("H4", "H1", "M15")
        context_tfs = ("H4", "H1", "M15")
        label = "SWING"

    trigger = select_structural_trigger(
        analyses,
        trigger_tfs,
    )

    if not trigger:
        return {
            "strategy": label,
            "status": "WAIT",
            "direction": None,
            "score": 0,
            "trigger": None,
            "checks": [],
            "reason": (
                "Waiting for a new confirmed BOS/CHoCH "
                "on the strategy timeframes."
            ),
        }

    direction = trigger["direction"]
    score = 0
    checks = []

    def add(name_, passed, points, detail):
        nonlocal score

        earned = points if passed else 0
        score += earned

        checks.append({
            "name": name_,
            "passed": bool(passed),
            "points": earned,
            "maximum": points,
            "detail": detail,
        })

    add(
        "Confirmed structure break",
        True,
        35,
        (
            f'{trigger["timeframe"]} '
            f'{trigger["event"]} at {trigger["level"]}'
        ),
    )

    bias_weights = (
        (("M5", 15), ("M1", 10))
        if name == "scalp"
        else (("H4", 15), ("H1", 10), ("M15", 5))
    )

    for tf, points in bias_weights:
        bias = analyses[tf].get("bias")
        passed = bias == direction

        detail = f"{tf} bias: {bias}"

        if (
            tf == "H4"
            and name == "swing"
            and bias == "Range / Mixed"
            and trigger["timeframe"] == "H4"
        ):
            detail += (
                "; H4 BOS counted as structural evidence, "
                "not directional bias"
            )

        add(
            f"{tf} directional bias",
            passed,
            points,
            detail,
        )

    sweep_tf, sweep = directional_evidence(
        analyses,
        context_tfs,
        direction,
        "liquidity_sweep",
    )

    add(
        "Direction-matched liquidity sweep",
        bool(sweep),
        10,
        (
            f"{sweep_tf} sweep: {sweep.get('description')}"
            if sweep
            else "No qualifying sweep"
        ),
    )

    disp_tf, displacement = directional_evidence(
        analyses,
        context_tfs,
        direction,
        "displacement",
    )

    add(
        "Direction-matched displacement",
        bool(displacement),
        15,
        (
            f"{disp_tf} displacement"
            if displacement
            else "No qualifying displacement"
        ),
    )

    fresh_fvg = next(
        (
            (tf, f)
            for tf in context_tfs
            for f in analyses[tf].get("ranked_fvgs", [])
            if (
                f.get("direction") == direction
                and f.get("status") == "UNTOUCHED"
            )
        ),
        None,
    )

    add(
        "Fresh direction-matched FVG",
        bool(fresh_fvg),
        10,
        (
            f"{fresh_fvg[0]} FVG relevance "
            f"{fresh_fvg[1].get('relevance_score')}"
            if fresh_fvg
            else "No fresh matching FVG"
        ),
    )

    nearby = next(
        (
            (tf, x)
            for tf in context_tfs
            for x in analyses[tf].get("nearby_liquidity", [])
            if not x.get("swept")
        ),
        None,
    )

    add(
        "Nearby unswept liquidity",
        bool(nearby),
        5,
        (
            f"{nearby[0]} pool at {nearby[1]['level']}"
            if nearby
            else "No nearby unswept pool"
        ),
    )

    # A structure break is mandatory.
    # Score represents confluence, not win probability.
    threshold = 45 if name == "scalp" else 40

    status = (
        "WATCH"
        if score >= threshold
        else "WAIT"
    )

    reason = (
        f"{trigger['timeframe']} {trigger['event']} detected; "
        "monitor the retest."
        if status == "WATCH"
        else (
            "Structure break found, but supporting "
            "confluence is insufficient."
        )
    )

    return {
        "strategy": label,
        "status": status,
        "direction": direction,
        "score": score,
        "score_meaning": (
            "Confluence points, not a win probability"
        ),
        "trigger": trigger,
        "checks": checks,
        "reason": reason,
        "entry_rule": (
            "Wait for retest, then a subsequent completed "
            "rejection candle. Retest alone is not entry."
        ),
    }


def _setup_public(setup):
    return {
        k: v
        for k, v in setup.items()
        if not k.startswith("_")
    }


def _new_setup(name, trigger, confirm_tf, analyses):
    confirm_completed = analyses[confirm_tf].get(
        "latest_completed_epoch"
    )

    return {
        "strategy": name.upper(),
        "setup_id": str(uuid4()),
        "status": "WATCH",
        "phase": "WAITING_FOR_RETEST",
        "direction": trigger["direction"],
        "trigger_timeframe": trigger["timeframe"],
        "confirmation_timeframe": confirm_tf,
        "structure_event": trigger["event"],
        "break_level": trigger["level"],
        "break_epoch": trigger["epoch"],
        "watch_time": int(time.time()),
        "retest": None,
        "entry": None,
        "stop_loss": None,
        "targets": [],
        "risk_points": None,
        "target_hits": [],
        "last_processed_epoch": confirm_completed,
        "expiry_candles": SETUP_MAX_WAIT_CANDLES,
        "processed_candles": 0,
        "exit_reason": None,
        "minimum_reward_risk": MIN_SETUP_RR,
    }


def _finish_setup(name, setup, status, reason, price=None):
    """
    Finish a setup without confusing rejected/expired watches
    with actual entered trades.

    EXIT is reserved for a setup that reached ENTRY.
    REJECTED and EXPIRED never enter performance statistics.
    """

    if status not in ("EXIT", "REJECTED", "EXPIRED"):
        raise ValueError("Unsupported terminal setup status")

    # Safety guard: a setup without an entry cannot be a trade exit.
    if status == "EXIT" and setup.get("entry") is None:
        status = "REJECTED"

    setup["status"] = status

    setup["phase"] = (
        "CLOSED"
        if status == "EXIT"
        else status
    )

    setup["exit_reason"] = reason
    setup["exit_time"] = int(time.time())

    numeric_price = None

    if price is not None:
        try:
            candidate = float(price)

            if math.isfinite(candidate):
                numeric_price = round(candidate, 5)

        except (TypeError, ValueError):
            numeric_price = None

    setup["exit_price"] = numeric_price

    if (
        status == "EXIT"
        and setup.get("entry") is not None
        and setup.get("risk_points")
    ):
        direction_sign = (
            1 if setup["direction"] == "Bullish"
            else -1
        )

        realized_r = None

        if numeric_price is not None:
            realized_r = round(
                (
                    numeric_price - float(setup["entry"])
                )
                * direction_sign
                / float(setup["risk_points"]),
                3,
            )

        setup["realized_r"] = realized_r

        if realized_r is not None:
            setup_outcomes.append({
                "strategy": name.upper(),
                "setup_id": setup["setup_id"],
                "realized_r": realized_r,
                "reason": reason,
                "time": setup["exit_time"],
            })

    emit_alert(
        name,
        status,
        setup,
        numeric_price,
        {
            "reason": reason,
            "realized_r": setup.get("realized_r"),
        },
    )

    return setup


def _close_setup(name, setup, reason, price):
    """Close an actual entered setup."""

    return _finish_setup(
        name,
        setup,
        "EXIT",
        reason,
        price,
    )


def _reject_setup(name, setup, reason, price=None):
    """Reject a setup that failed its entry conditions."""

    return _finish_setup(
        name,
        setup,
        "REJECTED",
        reason,
        price,
    )


def _expire_setup(name, setup, reason, price=None):
    """Expire a setup whose retest window elapsed."""

    return _finish_setup(
        name,
        setup,
        "EXPIRED",
        reason,
        price,
    )


def find_structural_target(
    analyses,
    direction,
    entry,
    trigger_tf,
    confirm_tf,
):
    candidates = []

    for tf in dict.fromkeys((confirm_tf, trigger_tf)):
        a = analyses[tf]

        if direction == "Bullish":
            candidates.extend(
                float(x["level"])
                for x in a.get("equal_highs", [])
                if (
                    not x.get("swept")
                    and float(x["level"]) > entry
                )
            )

            candidates.extend(
                float(x["price"])
                for x in a.get("swing_highs", [])
                if float(x["price"]) > entry
            )

        else:
            candidates.extend(
                float(x["level"])
                for x in a.get("equal_lows", [])
                if (
                    not x.get("swept")
                    and float(x["level"]) < entry
                )
            )

            candidates.extend(
                float(x["price"])
                for x in a.get("swing_lows", [])
                if float(x["price"]) < entry
            )

    if not candidates:
        return None

    return (
        min(candidates)
        if direction == "Bullish"
        else max(candidates)
    )


def advance_setup_engine(name, analyses):
    config = {
        "scalp": {
            "trigger_tfs": ("M5", "M1"),
            "confirm_tf": "M1",
        },
        "swing": {
            "trigger_tfs": ("H4", "H1", "M15"),
            "confirm_tf": "M15",
        },
    }[name]

    setup = setup_engines[name]

    trigger = select_structural_trigger(
        analyses,
        config["trigger_tfs"],
    )

    trigger_key = (
        (
            trigger["timeframe"],
            trigger["epoch"],
            trigger["direction"],
        )
        if trigger else None
    )

    active = setup.get("status") in ("WATCH", "ENTRY")

    # A new opposite structural event invalidates an existing setup.
    opposite_trigger = next(
        (
            {
                "timeframe": tf,
                "direction": analyses[tf].get("event_direction"),
                "epoch": (
                    analyses[tf].get("event_epoch")
                    or analyses[tf].get("latest_completed_epoch")
                ),
            }
            for tf in config["trigger_tfs"]
            if (
                analyses[tf].get("event_direction")
                in ("Bullish", "Bearish")
                and analyses[tf].get("event_direction")
                != setup.get("direction")
                and (
                    analyses[tf].get("event_epoch") or 0
                ) > setup.get("break_epoch", 0)
            )
        ),
        None,
    ) if active else None

    if active and opposite_trigger:
        if setup.get("status") == "ENTRY":
            _close_setup(
                name,
                setup,
                "Opposite structural break",
                state.get("price"),
            )
        else:
            _reject_setup(
                name,
                setup,
                "Opposite structural break before entry",
                state.get("price"),
            )

        active = False

    # Arm only on a new confirmed structural event.
    # A mixed H4 bias does not suppress its BOS.
    if (
        not active
        and trigger
        and trigger_key != setup.get("last_trigger_key")
    ):
        qualifying = build_engine_assessment(
            name,
            analyses,
        )

        if qualifying["status"] == "WATCH":
            setup = _new_setup(
                name,
                trigger,
                config["confirm_tf"],
                analyses,
            )

            setup["last_trigger_key"] = trigger_key
            setup_engines[name] = setup

            emit_alert(
                name,
                "WATCH",
                setup,
                state.get("price"),
                {
                    "trigger_timeframe": trigger["timeframe"],
                    "event": trigger["event"],
                    "break_level": trigger["level"],
                    "confluence_score": qualifying["score"],
                },
            )

            active = True

    if not active:
        return

    # Monitor an entered setup against live ticks.
    # If stop and target are crossed between polls,
    # stop-first handling is the conservative assumption.
    if (
        setup.get("status") == "ENTRY"
        and state.get("price") is not None
    ):
        price = float(state["price"])
        stop = setup.get("stop_loss")

        if stop is not None and (
            (
                setup["direction"] == "Bullish"
                and price <= stop
            )
            or (
                setup["direction"] == "Bearish"
                and price >= stop
            )
        ):
            _close_setup(
                name,
                setup,
                "Stop loss reached",
                price,
            )
            return

        for target in setup.get("targets", []):
            if (
                target["r_multiple"]
                not in setup.get("target_hits", [])
            ):
                hit = (
                    price >= target["price"]
                    if setup["direction"] == "Bullish"
                    else price <= target["price"]
                )

                if hit:
                    setup.setdefault(
                        "target_hits", []
                    ).append(target["r_multiple"])

                    emit_alert(
                        name,
                        "TARGET",
                        setup,
                        price,
                        {"target": target},
                    )

        final_target = next(
            (
                x for x in setup.get("targets", [])
                if x.get("is_final")
            ),
            None,
        )

        if (
            final_target
            and final_target["r_multiple"]
            in setup.get("target_hits", [])
        ):
            _close_setup(
                name,
                setup,
                "Final structural target reached",
                price,
            )
            return

    confirm_tf = config["confirm_tf"]

    completed, _ = candle_sets(confirm_tf)

    last_processed = setup.get("last_processed_epoch")

    new_candles = [
        c for c in completed
        if (
            last_processed is None
            or c["epoch"] > last_processed
        )
    ]

    if not new_candles:
        return

    atr = analyses[confirm_tf].get("atr") or 0
    tolerance = max(atr * 0.15, 0.00001)

    direction = setup["direction"]
    level = setup["break_level"]

    for candle in new_candles:
        setup["last_processed_epoch"] = candle["epoch"]
        setup["processed_candles"] += 1

        if setup["status"] != "WATCH":
            continue

        if (
            setup["processed_candles"]
            > setup["expiry_candles"]
        ):
            _expire_setup(
                name,
                setup,
                "Retest window expired",
                candle["close"],
            )
            break

        if setup["phase"] == "WAITING_FOR_RETEST":
            intersects = (
                candle["high"] >= level - tolerance
                and candle["low"] <= level + tolerance
            )

            directionally_holds = (
                candle["close"] >= level - tolerance
                if direction == "Bullish"
                else candle["close"] <= level + tolerance
            )

            if intersects and directionally_holds:
                setup["phase"] = "RETEST_DETECTED"

                setup["retest"] = {
                    "epoch": candle["epoch"],
                    "high": candle["high"],
                    "low": candle["low"],
                    "close": candle["close"],
                }

                emit_alert(
                    name,
                    "RETEST",
                    setup,
                    candle["close"],
                    {
                        "break_level": level,
                        "retest_candle_epoch": candle["epoch"],
                    },
                )

            continue

        if setup["phase"] == "RETEST_DETECTED":
            retest = setup["retest"]

            # A separate subsequent completed candle must
            # reject in the direction of the structure break.
            bullish_rejection = (
                direction == "Bullish"
                and candle["close"] > candle["open"]
                and candle["close"] > level
            )

            bearish_rejection = (
                direction == "Bearish"
                and candle["close"] < candle["open"]
                and candle["close"] < level
            )

            if bullish_rejection or bearish_rejection:
                buffer = max(
                    atr * 0.20,
                    tolerance,
                )

                stop = (
                    retest["low"] - buffer
                    if direction == "Bullish"
                    else retest["high"] + buffer
                )

                entry = float(candle["close"])

                risk = (
                    entry - stop
                    if direction == "Bullish"
                    else stop - entry
                )

                if risk <= 0 or not math.isfinite(risk):
                    _reject_setup(
                        name,
                        setup,
                        "Invalid risk geometry",
                        entry,
                    )
                    break

                structural_target = find_structural_target(
                    analyses,
                    direction,
                    entry,
                    setup["trigger_timeframe"],
                    confirm_tf,
                )

                structural_rr = (
                    abs(structural_target - entry) / risk
                    if structural_target is not None
                    else 0
                )

                if (
                    structural_target is None
                    or structural_rr < MIN_SETUP_RR
                ):
                    _reject_setup(
                        name,
                        setup,
                        (
                            "No structural target with minimum "
                            "1:2 reward/risk"
                        ),
                        entry,
                    )
                    break

                # V4.3.1:
                # Preserve the exact structural target.
                # Do not cap structural reward/risk at 3R.
                target_specs = [(1.0, False)]

                if structural_rr > 2.05:
                    target_specs.append((2.0, False))

                target_specs.append(
                    (structural_rr, True)
                )

                targets = []

                for r_multiple, is_final in target_specs:
                    if is_final:
                        target_price = structural_target
                    else:
                        target_price = (
                            entry + risk * r_multiple
                            if direction == "Bullish"
                            else entry - risk * r_multiple
                        )

                    targets.append({
                        "r_multiple": round(r_multiple, 3),
                        "price": round(target_price, 5),
                        "is_final": is_final,
                    })

                setup.update({
                    "status": "ENTRY",
                    "phase": "ACTIVE",
                    "entry": round(entry, 5),
                    "entry_epoch": candle["epoch"],
                    "stop_loss": round(stop, 5),
                    "risk_points": round(risk, 5),
                    "targets": targets,
                    "structural_target": round(
                        structural_target, 5
                    ),
                    "structural_reward_risk": round(
                        structural_rr, 3
                    ),
                    "entry_time": int(time.time()),
                    "entry_confirmation": (
                        "Completed rejection candle"
                    ),
                    "minimum_reward_risk_met": (
                        structural_rr >= MIN_SETUP_RR
                    ),
                })

                emit_alert(
                    name,
                    "ENTRY",
                    setup,
                    entry,
                    {
                        "entry": setup["entry"],
                        "stop_loss": setup["stop_loss"],
                        "targets": targets,
                        "risk_points": setup["risk_points"],
                        "confirmation_timeframe": confirm_tf,
                    },
                )

            elif (
                (
                    direction == "Bullish"
                    and candle["close"]
                    < retest["low"] - tolerance
                )
                or (
                    direction == "Bearish"
                    and candle["close"]
                    > retest["high"] + tolerance
                )
            ):
                _reject_setup(
                    name,
                    setup,
                    "Retest invalidated before confirmation",
                    candle["close"],
                )
                break


def build_market_assessment(analyses):
    scalp = build_engine_assessment(
        "scalp",
        analyses,
    )

    swing = build_engine_assessment(
        "swing",
        analyses,
    )

    # Compatibility aggregate:
    # WATCH if either independent strategy has a valid watch.
    active = [
        x for x in (scalp, swing)
        if x["status"] == "WATCH"
    ]

    if active:
        best = max(
            active,
            key=lambda x: x["score"],
        )

        status = "WATCH"
        direction = best["direction"]
        score = best["score"]
        reason = (
            f"{best['strategy']} engine: {best['reason']}"
        )

    else:
        status = "WAIT"
        direction = None
        score = max(
            scalp["score"],
            swing["score"],
        )
        reason = (
            "No qualifying independent strategy watch; "
            "wait for confirmed structure."
        )

    return {
        "status": status,
        "direction": direction,
        "score": score,
        "score_meaning": (
            "Confluence points, not a win probability"
        ),
        "reason": reason,
        "message": reason,
        "checks": (
            active[0]["checks"]
            if active else []
        ),
        "scalp": scalp,
        "swing": swing,
        "risk_note": (
            "WATCH is not an entry. ENTRY requires a retest, "
            "a separate completed rejection candle, and at "
            "least 1:2 reward/risk to a structural target."
        ),
    }


def get_all_analysis():
    analyses = {
        tf: analyze_structure(tf)
        for tf in TIMEFRAMES
    }

    # Independent engines:
    # a bearish swing watch never blocks a bullish scalp.
    advance_setup_engine(
        "scalp",
        analyses,
    )

    advance_setup_engine(
        "swing",
        analyses,
    )

    assessment = build_market_assessment(
        analyses
    )

    for key in ("scalp", "swing"):
        current = setup_engines[key]

        terminal_states = (
            "EXIT",
            "REJECTED",
            "EXPIRED",
        )

        if current.get("status") in (
            "WATCH",
            "ENTRY",
            *terminal_states,
        ):
            assessment[key]["status"] = current["status"]

            if current["status"] == "ENTRY":
                assessment[key]["reason"] = (
                    "Confirmed retest and completed rejection "
                    "candle; setup is active."
                )

            elif current["status"] in terminal_states:
                assessment[key]["reason"] = (
                    current.get("exit_reason")
                    or "Setup finished."
                )

            else:
                assessment[key]["reason"] = (
                    f"Watching {current['direction']} retest "
                    f"of {current['break_level']}."
                )

    # Only WATCH and ENTRY count as active assessments.
    active_assessments = [
        assessment[k]
        for k in ("scalp", "swing")
        if assessment[k]["status"] in ("WATCH", "ENTRY")
    ]

    if active_assessments:
        best = max(
            active_assessments,
            key=lambda x: x.get("score", 0),
        )

        assessment.update({
            "status": best["status"],
            "direction": best.get("direction"),
            "score": best.get("score", 0),
            "reason": (
                f"{best['strategy']}: {best['reason']}"
            ),
        })

    else:
        assessment.update({
            "status": "WAIT",
            "direction": None,
            "reason": (
                "No active qualifying setup. "
                "Wait for the next structural event."
            ),
        })

    assessment["message"] = assessment["reason"]

    assessment["scalp_setup"] = _setup_public(
        setup_engines["scalp"]
    )

    assessment["swing_setup"] = _setup_public(
        setup_engines["swing"]
    )

    return {
        "analysis": analyses,
        "assessment": assessment,
        "setups": {
            k: _setup_public(v)
            for k, v in setup_engines.items()
        },
    }
    

def get_data_quality():
    now = int(time.time())
    received = state.get("last_tick_received_at")

    tick_age = (
        round(time.time() - received, 2)
        if received is not None
        else None
    )

    result = {}

    for tf, seconds in TIMEFRAMES.items():
        candles = list(state["candles"][tf])
        completed, forming = candle_sets(tf)
        latest = candles[-1] if candles else None

        gaps = record_gaps(tf, candles)

        result[tf] = {
            "stored": len(candles),
            "completed": len(completed),
            "forming": len(forming),
            "latest_epoch": (
                latest["epoch"] if latest else None
            ),
            "latest_age_seconds": (
                now - latest["epoch"] if latest else None
            ),
            "candle_age_seconds": (
                now - latest["epoch"] if latest else None
            ),
            "seconds_into_bucket": now % seconds,
            "seconds_until_close": (
                seconds - (now % seconds)
            ),
            "forming_candle": bool(forming),
            "gap_count": len(gaps),
            "recent_gaps": gaps[-10:],
            "history_loaded": (
                state["candle_history_loaded"][tf]
            ),
            "history_error": (
                state["candle_history_errors"][tf]
            ),
        }

    return {
        "tick_age_seconds": tick_age,
        "tick_fresh": (
            tick_age is not None
            and tick_age <= TICK_STALE_SECONDS
        ),
        "connected": state["connected"],
        "timeframes": result,
    }



async def receive_response(ws, expected=None, timeout=20):
    # Requests are sequential before subscription.
    # Skip unrelated messages safely.
    deadline = time.monotonic() + timeout

    while True:
        remaining = deadline - time.monotonic()

        if remaining <= 0:
            raise TimeoutError(
                "Timed out waiting for Deriv response: "
                f"{expected or 'message'}"
            )

        message = json.loads(
            await asyncio.wait_for(
                ws.recv(),
                timeout=remaining,
            )
        )

        if message.get("error"):
            return message

        if (
            expected is None
            or message.get("msg_type") == expected
        ):
            return message


def find_v75_symbol(symbols):
    state["available_symbols"] = [
        {
            "name": (
                item.get("underlying_symbol_name")
                or item.get("display_name")
                or ""
            ),
            "symbol": (
                item.get("underlying_symbol")
                or item.get("symbol")
            ),
        }
        for item in symbols
        if "volatility" in str(
            item.get("underlying_symbol_name")
            or item.get("display_name")
            or ""
        ).lower()
    ]

    for item in symbols:
        if (
            item.get("underlying_symbol")
            or item.get("symbol")
        ) == EXPECTED_SYMBOL:
            return item

    for item in symbols:
        name = str(
            item.get("underlying_symbol_name")
            or item.get("display_name")
            or ""
        ).lower()

        if "volatility 75" in name and "1s" in name:
            return item

    return None


async def download_candle_history(ws, symbol):
    for timeframe, granularity in TIMEFRAMES.items():
        try:
            request = {
                "ticks_history": symbol,
                "adjust_start_time": 1,
                "count": HISTORY_COUNT,
                "end": "latest",
                "granularity": granularity,
                "style": "candles",
            }

            await ws.send(json.dumps(request))

            response = await receive_response(
                ws,
                expected="candles",
            )

            if response.get("error"):
                raise RuntimeError(
                    str(response["error"])
                )

            candles = response.get("candles", [])

            if candles:
                load_historical_candles(
                    timeframe,
                    candles,
                )
            else:
                state["candle_history_errors"][timeframe] = (
                    "Empty history response"
                )

        except Exception as exc:
            state["candle_history_errors"][timeframe] = (
                str(exc)
            )

            logger.exception(
                "Could not load %s history",
                timeframe,
            )


async def market_stream():
    while True:
        try:
            logger.info("Connecting to Deriv...")

            async with websockets.connect(
                WS_URL,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=10,
                max_queue=1000,
            ) as ws:

                await ws.send(json.dumps({
                    "active_symbols": "brief",
                }))

                symbols_response = await receive_response(
                    ws,
                    expected="active_symbols",
                )

                if symbols_response.get("error"):
                    raise RuntimeError(
                        str(symbols_response["error"])
                    )

                symbol_info = find_v75_symbol(
                    symbols_response.get("active_symbols", [])
                )

                symbol = (
                    symbol_info.get("underlying_symbol")
                    or symbol_info.get("symbol")
                ) if isinstance(symbol_info, dict) else None

                if not symbol:
                    raise RuntimeError(
                        "Volatility 75 (1s) symbol was not found"
                    )

                state.update({
                    "symbol": symbol,
                    "symbol_name": "Volatility 75 (1s)",
                    "connected": True,
                    "last_error": None,
                    "message": "Connected",
                })

                logger.info(
                    "Selected symbol: %s",
                    symbol,
                )

                await download_candle_history(
                    ws,
                    symbol,
                )

                await ws.send(json.dumps({
                    "ticks": symbol,
                    "subscribe": 1,
                }))

                while True:
                    message = json.loads(
                        await ws.recv()
                    )

                    if message.get("error"):
                        logger.error(
                            "Deriv stream error: %s",
                            message["error"],
                        )
                        continue

                    tick = message.get("tick")

                    if not tick:
                        continue

                    price = float(tick["quote"])
                    epoch = int(tick["epoch"])

                    if (
                        not math.isfinite(price)
                        or price <= 0
                    ):
                        continue

                    previous_epoch = state.get(
                        "last_tick_epoch"
                    )

                    if (
                        previous_epoch is not None
                        and epoch < previous_epoch
                    ):
                        state["late_ticks_ignored"] += 1
                        continue

                    state.update({
                        "price": price,
                        "last_tick_epoch": epoch,
                        "last_tick": epoch,
                        "last_tick_received_at": time.time(),
                        "last_update": time.time(),
                    })

                    update_candles(
                        epoch,
                        price,
                    )

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            state["connected"] = False
            state["last_error"] = str(exc)
            state["message"] = (
                "Disconnected; reconnecting"
            )

            logger.exception(
                "Market stream disconnected"
            )

            await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(app):
    task = asyncio.create_task(market_stream())

    try:
        yield

    finally:
        task.cancel()

        try:
            await task

        except asyncio.CancelledError:
            pass


app = FastAPI(
    title="V75 Intelligence V4.3.1",
    version=ENGINE_VERSION,
    lifespan=lifespan,
)


@app.get("/api/status")
async def api_status():
    quality = get_data_quality()

    return {
        "connected": state["connected"],
        "symbol": state["symbol"],
        "price": state["price"],
        "last_tick_epoch": state.get("last_tick_epoch"),
        "last_tick_received_at": (
            state.get("last_tick_received_at")
        ),
        "tick_age_seconds": quality["tick_age_seconds"],
        "tick_fresh": quality["tick_fresh"],
        "last_error": state["last_error"],
        "server_time": int(time.time()),
        "engine_version": ENGINE_VERSION,
        "late_ticks_ignored": state["late_ticks_ignored"],
        "data_quality": quality,
        "timeframes": quality["timeframes"],
    }


@app.get("/api/health")
async def api_health():
    quality = get_data_quality()

    return {
        "ok": bool(
            state["connected"]
            and quality["tick_fresh"]
        ),
        "connected": state["connected"],
        "tick_fresh": quality["tick_fresh"],
        "tick_age_seconds": quality["tick_age_seconds"],
        "engine_version": ENGINE_VERSION,
        "last_error": state["last_error"],
    }


@app.get("/api/candles/{timeframe}")
async def api_candles(timeframe: str):
    if timeframe not in TIMEFRAMES:
        raise HTTPException(
            status_code=404,
            detail="Unsupported timeframe",
        )

    completed, forming = candle_sets(timeframe)

    return {
        "timeframe": timeframe,
        "completed_candles": completed,
        "forming_candles": forming,
        "stored": len(state["candles"][timeframe]),
        "gaps": record_gaps(
            timeframe,
            list(state["candles"][timeframe]),
        ),
    }


@app.get("/api/analysis")
async def api_analysis():
    return get_all_analysis()


@app.get("/api/signals")
async def api_signals():
    result = get_all_analysis()

    return {
        "symbol": state["symbol"],
        "price": state["price"],
        "assessment": result["assessment"],
        "setups": result.get("setups", {}),
        "time": int(time.time()),
        "execution_enabled": False,
        "message": (
            "Analysis and alerts only. "
            "No automatic trades are placed."
        ),
    }


@app.get("/api/dashboard")
async def api_dashboard():
    result = get_all_analysis()

    candle_data = {}

    for tf in TIMEFRAMES:
        completed, forming = candle_sets(tf)

        candle_data[tf] = {
            "completed": completed[-100:],
            "forming": forming,
        }

    quality = get_data_quality()

    return {
        "status": {
            "connected": state["connected"],
            "symbol": state["symbol"],
            "price": state["price"],
            "last_tick_epoch": state.get("last_tick_epoch"),
            "tick_age_seconds": quality["tick_age_seconds"],
            "tick_fresh": quality["tick_fresh"],
            "last_error": state["last_error"],
        },
        "assessment": result["assessment"],
        "analysis": result["analysis"],
        "candles": candle_data,
        "data_quality": quality,
        "setups": result.get("setups", {}),
        "server_time": int(time.time()),
        "engine_version": ENGINE_VERSION,
    }


@app.get("/api/setups")
async def api_setups():
    result = get_all_analysis()

    return {
        "setups": result["setups"],
        "assessment": {
            "scalp": result["assessment"]["scalp"],
            "swing": result["assessment"]["swing"],
        },
        "execution_enabled": False,
    }


@app.get("/api/alerts")
async def api_alerts(limit: int = 100):
    limit = max(
        1,
        min(int(limit), 500),
    )

    return {
        "alerts": list(alert_events)[:limit],
        "count": len(alert_events),
    }


@app.get("/api/performance")
async def api_performance():
    outcomes = list(setup_outcomes)

    values = [
        x["realized_r"]
        for x in outcomes
        if x.get("realized_r") is not None
    ]

    wins = [
        x for x in values
        if x > 0
    ]

    losses = [
        x for x in values
        if x < 0
    ]

    gross_win = sum(wins)
    gross_loss = abs(sum(losses))

    return {
        "closed_setups": len(values),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate_percent": (
            round(100 * len(wins) / len(values), 2)
            if values else None
        ),
        "average_r": (
            round(sum(values) / len(values), 3)
            if values else None
        ),
        "profit_factor": (
            round(gross_win / gross_loss, 3)
            if gross_loss else None
        ),
        "net_r": round(sum(values), 3),
        "persistence": "IN_MEMORY_ONLY",
        "note": (
            "Preliminary runtime statistics; restart clears "
            "history. Not a verified backtest."
        ),
    }


DASHBOARD_HTML = r'''<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>V75 Intelligence V4.3.1</title>
<style>
*{box-sizing:border-box}
body{margin:0;padding:14px;background:#10151f;color:#edf2f7;font-family:Arial,sans-serif}
.wrap{max-width:1100px;margin:auto}
h1{font-size:22px;margin:4px 0}
.muted,.small{color:#aebbd0;font-size:12px;line-height:1.7}
.card{background:#1b2533;border:1px solid #2d3b4d;border-radius:12px;padding:14px;margin:12px 0}
.price{font-size:29px;font-weight:bold;margin:7px 0}
.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}
.tf{background:#253246;border-radius:9px;padding:12px;min-width:0}
.tf h3{margin:0 0 8px}
.value{font-weight:bold;font-size:14px;overflow-wrap:anywhere}
.good{color:#39d98a}
.bad{color:#ff6464}
.warn{color:#ffc857}
.score{font-size:27px;font-weight:bold}
.row{display:flex;justify-content:space-between;gap:8px;border-bottom:1px solid #344357;padding:6px 0;font-size:12px}
.footer{text-align:center;color:#8594a8;font-size:11px;padding:14px}
@media(max-width:420px){
body{padding:9px}
.price{font-size:24px}
}
</style>
</head>

<body>
<main class="wrap">

<h1>V75 Trading Intelligence V4.3.1</h1>

<div class="muted">
Deriv Volatility 75 (1s) · V4.3.1 ·
Independent scalp and swing engines · Alerts only
</div>

<section class="card">
<div id="connection" class="small">Connecting…</div>
<div class="small">Current price</div>
<div id="price" class="price">--</div>
<div class="small">
Symbol: <span id="symbol">--</span>
</div>
</section>

<section class="card">
<h3>Independent strategy engines</h3>
<div id="setups" class="small">
Waiting for setup data
</div>
</section>

<section class="card">
<h3>Market assessment</h3>
<div id="assessment" class="score">WAIT</div>
<div>
Confluence: <span id="score">0</span>/100
</div>
<p id="reason" class="small">Waiting for data</p>
</section>

<section class="card">
<h3>Multi-timeframe analysis</h3>
<div id="timeframes" class="grid">Loading…</div>
</section>

<section class="card">
<h3>Data quality</h3>
<div id="quality"></div>
</section>

<section class="card">
<h3>Confluence checks</h3>
<div id="checks" class="small"></div>
</section>

<div class="footer">
Analysis and alerts only. No automatic trade execution.
Refreshes every 5 seconds.
</div>

</main>

<script>
const safe=(v,d='--')=>
    v===null||v===undefined?d:v;

function tfCard(name,d){
    const bias=safe(d.bias);
    const cls=bias==='Bullish'?'good':
              bias==='Bearish'?'bad':'warn';

    const sw=d.liquidity_sweep;
    const f=d.fvg;
    const disp=d.displacement;
    const eh=(d.equal_highs||[]).length;
    const el=(d.equal_lows||[]).length;

    return `
    <article class="tf">
        <h3>${name}</h3>

        <div class="small">Bias</div>
        <div class="value ${cls}">${bias}</div>

        <div class="small">Structure</div>
        <div class="value">${safe(d.event)}</div>

        <div class="small">Swing high / low</div>
        <div class="value">
            ${safe(d.swing_high)} / ${safe(d.swing_low)}
        </div>

        <div class="small">Liquidity sweep</div>
        <div class="value">
            ${sw?`${sw.direction} @ ${sw.level}`:'None'}
        </div>

        <div class="small">Displacement</div>
        <div class="value">
            ${disp?disp.direction:'None'}
        </div>

        <div class="small">Active FVG</div>
        <div class="value">
            ${f?`${f.direction} ${f.lower}–${f.upper} (${f.status})`:'None'}
        </div>

        <div class="small">Equal highs / lows</div>
        <div class="value">${eh} / ${el}</div>

        <div class="small">ATR</div>
        <div class="value">${safe(d.atr)}</div>
    </article>`;
}


async function refresh(){
    try{
        const r=await fetch(
            '/api/dashboard',
            {cache:'no-store'}
        );

        if(!r.ok){
            throw Error('Dashboard API '+r.status);
        }

        const d=await r.json();
        const s=d.status||{};

        document.getElementById('connection').innerHTML=
            s.connected&&s.tick_fresh
            ?'<span class="good">● CONNECTED · LIVE TICKS</span>'
            :`<span class="bad">● ${s.connected?'CONNECTED · STALE TICK':'DISCONNECTED'}</span>`;

        document.getElementById('price').textContent=
            safe(s.price);

        document.getElementById('symbol').textContent=
            safe(s.symbol);

        const a=d.assessment||{};

        document.getElementById('assessment').textContent=
            safe(a.status,'WAIT');

        document.getElementById('score').textContent=
            safe(a.score,0);

        document.getElementById('reason').textContent=
            safe(a.reason);

        const order=['H4','H1','M15','M5','M1'];

        document.getElementById('timeframes').innerHTML=
            order.map(k=>tfCard(k,d.analysis[k]||{})).join('');

        const setups=d.setups||{};

        document.getElementById('setups').innerHTML=
            ['scalp','swing'].map(k=>{
                const x=setups[k]||{};

                const dir=safe(x.direction,'--');
                const phase=safe(x.phase,'IDLE');
                const status=safe(x.status,'IDLE');

                const levels=
                    x.entry!==undefined&&x.entry!==null
                    ?`Entry ${x.entry} · SL ${x.stop_loss} · TP ${JSON.stringify(x.targets||[])}`
                    :(x.break_level!==undefined
                        ?`Break level ${x.break_level}`
                        :'No active setup');

                return `
                <div class="row">
                    <span>
                        <b>${k.toUpperCase()}</b><br>
                        ${dir} · ${phase}<br>
                        ${levels}
                    </span>
                    <b>${status}</b>
                </div>`;
            }).join('');

        const q=d.data_quality||{};

        let rows=`
            <div class="row">
                <span>Tick age</span>
                <b>
                    ${safe(q.tick_age_seconds)} sec ·
                    ${q.tick_fresh?'FRESH':'STALE'}
                </b>
            </div>`;

        for(const k of order){
            const x=(q.timeframes||{})[k]||{};

            rows+=`
            <div class="row">
                <span>
                    ${k}: stored ${safe(x.stored,0)},
                    complete ${safe(x.completed,0)},
                    forming ${safe(x.forming,0)}
                </span>
                <b>${safe(x.gap_count,0)} gaps</b>
            </div>`;
        }

        document.getElementById('quality').innerHTML=
            rows;

        document.getElementById('checks').innerHTML=
            (a.checks||[]).map(x=>`
                <div class="row">
                    <span>
                        ${x.passed?'✓':'○'} ${x.name}<br>
                        ${x.detail}
                    </span>
                    <b>${x.points}/${x.maximum}</b>
                </div>
            `).join('')
            ||'No directional confluence checks yet.';

    }catch(e){
        document.getElementById('connection').innerHTML=
            '<span class="bad">● DATA ERROR</span>';

        console.error(e);
    }
}

refresh();
setInterval(refresh,5000);
</script>

</body>
</html>'''


@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return DASHBOARD_HTML


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000,
    )
