import asyncio
import json
import logging
import math
import time
from collections import deque
from contextlib import asynccontextmanager

import websockets
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse

# V75 INTELLIGENCE V4.2 — alerts-only market intelligence
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("V75_Intelligence")

WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"
EXPECTED_SYMBOL = "1HZ75V"
TIMEFRAMES = {"M1": 60, "M5": 300, "M15": 900, "H1": 3600, "H4": 14400}
MAX_CANDLES = 700
HISTORY_COUNT = 500
ATR_PERIOD = 14
TICK_STALE_SECONDS = 15

state = {
    "connected": False, "symbol": None, "symbol_name": None,
    "price": None, "last_tick": None, "last_tick_epoch": None,
    "last_tick_received_at": None, "last_update": None,
    "message": "Starting...", "last_error": None,
    "available_symbols": [], "late_ticks_ignored": 0,
    "candles": {tf: deque(maxlen=MAX_CANDLES) for tf in TIMEFRAMES},
    "candle_history_loaded": {tf: 0 for tf in TIMEFRAMES},
    "candle_history_errors": {tf: None for tf in TIMEFRAMES},
    "candle_gaps": {tf: [] for tf in TIMEFRAMES},
}


def clean_candle(candle):
    item = {
        "epoch": int(candle["epoch"]),
        "open": float(candle["open"]), "high": float(candle["high"]),
        "low": float(candle["low"]), "close": float(candle["close"]),
    }
    values = [item[k] for k in ("open", "high", "low", "close")]
    if not all(math.isfinite(v) for v in values):
        raise ValueError("Non-finite OHLC value")
    if item["high"] < max(item["open"], item["close"], item["low"]):
        raise ValueError("Invalid candle high")
    if item["low"] > min(item["open"], item["close"], item["high"]):
        raise ValueError("Invalid candle low")
    return item


def record_gaps(timeframe, candles):
    seconds = TIMEFRAMES[timeframe]
    gaps = []
    for previous, current in zip(candles, candles[1:]):
        delta = current["epoch"] - previous["epoch"]
        if delta > seconds:
            gaps.append({
                "after": previous["epoch"], "before": current["epoch"],
                "missing_buckets": max(0, delta // seconds - 1),
            })
    state["candle_gaps"][timeframe] = gaps[-50:]
    return gaps


def load_historical_candles(timeframe, candles):
    target = state["candles"][timeframe]
    unique = {}
    for candle in candles:
        item = clean_candle(candle)
        unique[item["epoch"]] = item
    ordered = [unique[e] for e in sorted(unique)[-MAX_CANDLES:]]
    target.clear()
    target.extend(ordered)
    state["candle_history_loaded"][timeframe] = len(target)
    state["candle_history_errors"][timeframe] = None
    record_gaps(timeframe, ordered)
    logger.info("%s: loaded %s candles", timeframe, len(target))


def update_candles(epoch, price):
    epoch, price = int(epoch), float(price)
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
            if candles and bucket - candles[-1]["epoch"] > seconds:
                missing = max(0, (bucket - candles[-1]["epoch"]) // seconds - 1)
                state["candle_gaps"][timeframe].append({
                    "after": candles[-1]["epoch"], "before": bucket,
                    "missing_buckets": missing,
                })
                state["candle_gaps"][timeframe] = state["candle_gaps"][timeframe][-50:]
            candles.append({"epoch": bucket, "open": price, "high": price,
                            "low": price, "close": price})
        else:
            # Ignore out-of-order ticks; never rewrite an older candle.
            state["late_ticks_ignored"] += 1


def candle_sets(timeframe):
    seconds = TIMEFRAMES[timeframe]
    now = int(time.time())
    candles = list(state["candles"][timeframe])
    completed = [c for c in candles if c["epoch"] + seconds <= now]
    forming = [c for c in candles if c["epoch"] + seconds > now]
    return completed, forming


def find_swing_points(candles, left=2, right=2):
    highs, lows = [], []
    for i in range(left, len(candles) - right):
        current = candles[i]
        surrounding = candles[i-left:i] + candles[i+1:i+right+1]
        if all(current["high"] > x["high"] for x in surrounding):
            highs.append({"index": i, **current})
        if all(current["low"] < x["low"] for x in surrounding):
            lows.append({"index": i, **current})
    return highs, lows


def calculate_atr(candles, period=ATR_PERIOD):
    if len(candles) < period + 1:
        return None
    ranges = []
    for previous, current in zip(candles, candles[1:]):
        ranges.append(max(current["high"] - current["low"],
                          abs(current["high"] - previous["close"]),
                          abs(current["low"] - previous["close"])))
    recent = ranges[-period:]
    return sum(recent) / len(recent) if recent else None


def detect_fvgs(candles, lookback=100):
    found = []
    start = max(2, len(candles) - lookback)
    for i in range(start, len(candles)):
        first, third = candles[i-2], candles[i]
        if third["low"] > first["high"]:
            found.append({"direction": "Bullish", "lower": first["high"],
                          "upper": third["low"], "epoch": third["epoch"]})
        elif third["high"] < first["low"]:
            found.append({"direction": "Bearish", "lower": third["high"],
                          "upper": first["low"], "epoch": third["epoch"]})
    return found


def track_fvg_lifecycle(fvgs, candles):
    results = []
    for fvg in fvgs:
        lower, upper, formed = fvg["lower"], fvg["upper"], fvg["epoch"]
        later = [c for c in candles if c["epoch"] > formed]
        touched = any(c["high"] >= lower and c["low"] <= upper for c in later)
        if fvg["direction"] == "Bullish":
            filled = any(c["low"] <= lower for c in later)
        else:
            filled = any(c["high"] >= upper for c in later)
        status = "FILLED" if filled else "MITIGATED" if touched else "UNTOUCHED"
        results.append({**fvg, "status": status})
    return results


def detect_equal_levels(swings, key, tolerance):
    clusters = []
    for swing in swings:
        price = float(swing[key])
        match = next((cluster for cluster in clusters
                      if abs(price - sum(cluster) / len(cluster)) <= tolerance), None)
        if match is None:
            clusters.append([price])
        else:
            match.append(price)
    return [{"level": round(sum(c) / len(c), 5), "touches": len(c)}
            for c in clusters if len(c) >= 2]


def detect_order_block(candles, direction):
    # Candidate only: last opposing candle before a qualifying displacement.
    if len(candles) < 3:
        return None
    for candle in reversed(candles[-7:-1]):
        bearish = candle["close"] < candle["open"]
        if direction == "Bullish" and bearish:
            return {"direction": direction, "lower": candle["low"],
                    "upper": candle["high"], "epoch": candle["epoch"],
                    "type": "Candidate bullish order block"}
        if direction == "Bearish" and not bearish:
            return {"direction": direction, "lower": candle["low"],
                    "upper": candle["high"], "epoch": candle["epoch"],
                    "type": "Candidate bearish order block"}
    return None


def analyze_structure(timeframe):
    completed, forming = candle_sets(timeframe)
    base = {
        "timeframe": timeframe, "completed_candles": len(completed),
        "forming_candle": forming[-1] if forming else None,
        "latest_completed_epoch": completed[-1]["epoch"] if completed else None,
        "latest_completed_close": completed[-1]["close"] if completed else None,
    }
    empty = {"bias": "Insufficient data", "event": "Waiting for more candles",
             "event_direction": None, "swing_high": None, "swing_low": None,
             "swing_high_epoch": None, "swing_low_epoch": None,
             "swing_high_count": 0, "swing_low_count": 0,
             "swing_highs": [], "swing_lows": [], "liquidity_sweep": None,
             "fvg": None, "fvgs": [], "atr": None, "displacement": None,
             "order_block_candidates": [], "equal_highs": [], "equal_lows": [],
             "latest_completed_candle": completed[-1] if completed else None}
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

    latest, previous = completed[-1], completed[-2]
    last_high = highs[-1] if highs else None
    last_low = lows[-1] if lows else None
    event, direction = "No confirmed structure break", None
    if last_high and last_high["index"] < len(completed)-1 and latest["close"] > last_high["high"] and previous["close"] <= last_high["high"]:
        direction = "Bullish"
        event = "Bullish CHoCH" if bias == "Bearish" else "Bullish BOS"
    elif last_low and last_low["index"] < len(completed)-1 and latest["close"] < last_low["low"] and previous["close"] >= last_low["low"]:
        direction = "Bearish"
        event = "Bearish CHoCH" if bias == "Bullish" else "Bearish BOS"

    sweep = None
    if last_high and latest["high"] > last_high["high"] and latest["close"] < last_high["high"]:
        sweep = {"direction": "Bearish", "level": last_high["high"],
                 "description": "Price swept above swing high and closed below it"}
    elif last_low and latest["low"] < last_low["low"] and latest["close"] > last_low["low"]:
        sweep = {"direction": "Bullish", "level": last_low["low"],
                 "description": "Price swept below swing low and closed above it"}

    atr = calculate_atr(completed)
    candle_range = latest["high"] - latest["low"]
    body = abs(latest["close"] - latest["open"])
    body_ratio = body / candle_range if candle_range > 0 else 0
    displacement = None
    if atr and body >= 1.2 * atr and body_ratio >= 0.65:
        displacement = {"direction": "Bullish" if latest["close"] > latest["open"] else "Bearish",
                        "body": round(body, 5), "atr": round(atr, 5),
                        "body_to_range": round(body_ratio, 3)}

    fvgs = track_fvg_lifecycle(detect_fvgs(completed), completed)
    active_fvgs = [f for f in fvgs if f["status"] != "FILLED"]
    fvg = active_fvgs[-1] if active_fvgs else None
    tolerance = max((atr or 0) * 0.10, 0.00001)
    equal_highs = detect_equal_levels(highs, "high", tolerance)
    equal_lows = detect_equal_levels(lows, "low", tolerance)
    order_blocks = []
    if displacement:
        candidate_ob = detect_order_block(completed, displacement["direction"])
        if candidate_ob:
            order_blocks.append(candidate_ob)

    return {
        **base, "bias": bias, "event": event, "event_direction": direction,
        "swing_high": last_high["high"] if last_high else None,
        "swing_high_epoch": last_high["epoch"] if last_high else None,
        "swing_low": last_low["low"] if last_low else None,
        "swing_low_epoch": last_low["epoch"] if last_low else None,
        "swing_high_count": len(highs), "swing_low_count": len(lows),
        "swing_highs": [{"price": x["high"], "epoch": x["epoch"]} for x in highs[-10:]],
        "swing_lows": [{"price": x["low"], "epoch": x["epoch"]} for x in lows[-10:]],
        "liquidity_sweep": sweep, "fvg": fvg, "fvgs": fvgs[-20:],
        "equal_highs": equal_highs, "equal_lows": equal_lows,
        "order_block_candidates": order_blocks,
        "atr": round(atr, 5) if atr is not None else None,
        "displacement": displacement, "latest_completed_candle": latest,
    }


def build_market_assessment(analyses):
    h4, h1 = analyses["H4"], analyses["H1"]
    m15, m5, m1 = analyses["M15"], analyses["M5"], analyses["M1"]
    candidate = h4["bias"] if h4["bias"] in ("Bullish", "Bearish") and h4["bias"] == h1["bias"] else None
    if candidate is None:
        return {"status": "WAIT", "direction": None, "score": 0,
                "score_meaning": "Confluence points, not a win probability",
                "reason": "H4 and H1 are not aligned", "message": "H4 and H1 are not aligned", "checks": []}
    score, checks = 0, []
    def add_check(name, passed, points, detail):
        nonlocal score
        if passed:
            score += points
        checks.append({"name": name, "passed": bool(passed),
                       "points": points if passed else 0, "maximum": points, "detail": detail})
    add_check("H4 and H1 alignment", True, 30, f"Both timeframes are {candidate}")
    add_check("M15 alignment", m15["bias"] == candidate, 20, f"M15 bias: {m15['bias']}")
    add_check("M5 alignment", m5["bias"] == candidate, 15, f"M5 bias: {m5['bias']}")
    add_check("M1 alignment", m1["bias"] == candidate, 5, f"M1 bias: {m1['bias']}")
    sweep = next((analyses[tf]["liquidity_sweep"] for tf in ("M5", "M15")
                  if analyses[tf]["liquidity_sweep"] and analyses[tf]["liquidity_sweep"]["direction"] == candidate), None)
    add_check("Liquidity sweep", bool(sweep), 10, sweep["description"] if sweep else "No direction-matched qualifying sweep")
    displacement = next((analyses[tf]["displacement"] for tf in ("M5", "M15")
                         if analyses[tf]["displacement"] and analyses[tf]["displacement"]["direction"] == candidate), None)
    add_check("Displacement", bool(displacement), 10,
              f"{candidate} displacement" if displacement else "No direction-matched qualifying displacement")
    fvg = next((f for tf in ("M5", "M15") for f in analyses[tf]["fvgs"]
                if f["direction"] == candidate and f["status"] == "UNTOUCHED"), None)
    add_check("Fresh Fair Value Gap", bool(fvg), 10,
              f"Fresh {candidate} FVG" if fvg else "No fresh direction-matched FVG")
    status = "WATCH" if score >= 70 and m15["bias"] == candidate else "WAIT"
    reason = "Conditions meet preliminary watch threshold" if status == "WATCH" else "Confluence is insufficient"
    return {"status": status, "direction": candidate, "score": score,
            "score_meaning": "Confluence points, not a win probability",
            "reason": reason, "message": reason, "checks": checks,
            "risk_note": "WATCH is not an entry. Wait for a confirmed BOS/CHoCH retest and rejection candle."}


def get_all_analysis():
    analyses = {tf: analyze_structure(tf) for tf in TIMEFRAMES}
    return {"analysis": analyses, "assessment": build_market_assessment(analyses)}


def get_data_quality():
    now = int(time.time())
    received = state.get("last_tick_received_at")
    tick_age = round(time.time() - received, 2) if received else None
    result = {}
    for tf, seconds in TIMEFRAMES.items():
        candles = list(state["candles"][tf])
        completed, forming = candle_sets(tf)
        latest = candles[-1] if candles else None
        gaps = record_gaps(tf, candles)
        result[tf] = {
            "stored": len(candles), "completed": len(completed), "forming": len(forming),
            "latest_epoch": latest["epoch"] if latest else None,
            "latest_age_seconds": now - latest["epoch"] if latest else None,
            "candle_age_seconds": now - latest["epoch"] if latest else None,
            "seconds_into_bucket": now % seconds,
            "seconds_until_close": seconds - (now % seconds),
            "forming_candle": bool(forming), "gap_count": len(gaps),
            "recent_gaps": gaps[-10:],
            "history_loaded": state["candle_history_loaded"][tf],
            "history_error": state["candle_history_errors"][tf],
        }
    return {"tick_age_seconds": tick_age,
            "tick_fresh": tick_age is not None and tick_age <= TICK_STALE_SECONDS,
            "connected": state["connected"], "timeframes": result}


async def receive_response(ws, expected=None, timeout=20):
    # Requests are sequential before subscription; skip unrelated messages safely.
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"Timed out waiting for Deriv response: {expected or 'message'}")
        message = json.loads(await asyncio.wait_for(ws.recv(), timeout=remaining))
        if message.get("error"):
            return message
        if expected is None or message.get("msg_type") == expected:
            return message


def find_v75_symbol(symbols):
    state["available_symbols"] = [
        {"name": item.get("underlying_symbol_name") or item.get("display_name") or "",
         "symbol": item.get("underlying_symbol") or item.get("symbol")}
        for item in symbols
        if "volatility" in str(item.get("underlying_symbol_name") or item.get("display_name") or "").lower()
    ]
    for item in symbols:
        if (item.get("underlying_symbol") or item.get("symbol")) == EXPECTED_SYMBOL:
            return item
    for item in symbols:
        name = str(item.get("underlying_symbol_name") or item.get("display_name") or "").lower()
        if "volatility 75" in name and "1s" in name:
            return item
    return None


async def download_candle_history(ws, symbol):
    for timeframe, granularity in TIMEFRAMES.items():
        try:
            request = {"ticks_history": symbol, "adjust_start_time": 1,
                       "count": HISTORY_COUNT, "end": "latest",
                       "granularity": granularity, "style": "candles"}
            await ws.send(json.dumps(request))
            response = await receive_response(ws, expected="candles")
            if response.get("error"):
                raise RuntimeError(str(response["error"]))
            candles = response.get("candles", [])
            if candles:
                load_historical_candles(timeframe, candles)
            else:
                state["candle_history_errors"][timeframe] = "Empty history response"
        except Exception as exc:
            state["candle_history_errors"][timeframe] = str(exc)
            logger.exception("Could not load %s history", timeframe)


async def market_stream():
    while True:
        try:
            logger.info("Connecting to Deriv...")
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20,
                                           close_timeout=10, max_queue=1000) as ws:
                await ws.send(json.dumps({"active_symbols": "brief"}))
                symbols_response = await receive_response(ws, expected="active_symbols")
                if symbols_response.get("error"):
                    raise RuntimeError(str(symbols_response["error"]))
                symbol_info = find_v75_symbol(symbols_response.get("active_symbols", []))
                symbol = (symbol_info.get("underlying_symbol") or symbol_info.get("symbol")) if isinstance(symbol_info, dict) else None
                if not symbol:
                    raise RuntimeError("Volatility 75 (1s) symbol was not found")
                state.update({"symbol": symbol, "symbol_name": "Volatility 75 (1s)",
                              "connected": True, "last_error": None, "message": "Connected"})
                logger.info("Selected symbol: %s", symbol)
                await download_candle_history(ws, symbol)
                await ws.send(json.dumps({"ticks": symbol, "subscribe": 1}))
                while True:
                    message = json.loads(await ws.recv())
                    if message.get("error"):
                        logger.error("Deriv stream error: %s", message["error"])
                        continue
                    tick = message.get("tick")
                    if not tick:
                        continue
                    price, epoch = float(tick["quote"]), int(tick["epoch"])
                    if not math.isfinite(price) or price <= 0:
                        continue
                    previous_epoch = state.get("last_tick_epoch")
                    if previous_epoch is not None and epoch < previous_epoch:
                        state["late_ticks_ignored"] += 1
                        continue
                    state.update({"price": price, "last_tick_epoch": epoch,
                                  "last_tick": epoch, "last_tick_received_at": time.time(),
                                  "last_update": time.time()})
                    update_candles(epoch, price)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            state["connected"] = False
            state["last_error"] = str(exc)
            state["message"] = "Disconnected; reconnecting"
            logger.exception("Market stream disconnected")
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

app = FastAPI(title="V75 Intelligence V4.2", version="4.2.0", lifespan=lifespan)


@app.get("/api/status")
async def api_status():
    quality = get_data_quality()
    return {"connected": state["connected"], "symbol": state["symbol"],
            "price": state["price"], "last_tick_epoch": state.get("last_tick_epoch"),
            "last_tick_received_at": state.get("last_tick_received_at"),
            "tick_age_seconds": quality["tick_age_seconds"],
            "tick_fresh": quality["tick_fresh"], "last_error": state["last_error"],
            "server_time": int(time.time()), "engine_version": "4.2.0",
            "late_ticks_ignored": state["late_ticks_ignored"],
            "data_quality": quality, "timeframes": quality["timeframes"]}


@app.get("/api/health")
async def api_health():
    quality = get_data_quality()
    return {"ok": bool(state["connected"] and quality["tick_fresh"]),
            "connected": state["connected"], "tick_fresh": quality["tick_fresh"],
            "tick_age_seconds": quality["tick_age_seconds"],
            "engine_version": "4.2.0", "last_error": state["last_error"]}


@app.get("/api/candles/{timeframe}")
async def api_candles(timeframe: str):
    if timeframe not in TIMEFRAMES:
        raise HTTPException(status_code=404, detail="Unsupported timeframe")
    completed, forming = candle_sets(timeframe)
    return {"timeframe": timeframe, "completed_candles": completed,
            "forming_candles": forming, "stored": len(state["candles"][timeframe]),
            "gaps": record_gaps(timeframe, list(state["candles"][timeframe]))}


@app.get("/api/analysis")
async def api_analysis():
    return get_all_analysis()


@app.get("/api/signals")
async def api_signals():
    result = get_all_analysis()
    return {"symbol": state["symbol"], "price": state["price"],
            "assessment": result["assessment"], "time": int(time.time()),
            "execution_enabled": False,
            "message": "Analysis and alerts only. No automatic trades are placed."}


@app.get("/api/dashboard")
async def api_dashboard():
    result = get_all_analysis()
    candle_data = {}
    for tf in TIMEFRAMES:
        completed, forming = candle_sets(tf)
        candle_data[tf] = {"completed": completed[-100:], "forming": forming}
    quality = get_data_quality()
    return {"status": {"connected": state["connected"], "symbol": state["symbol"],
                        "price": state["price"], "last_tick_epoch": state.get("last_tick_epoch"),
                        "tick_age_seconds": quality["tick_age_seconds"],
                        "tick_fresh": quality["tick_fresh"], "last_error": state["last_error"]},
            "assessment": result["assessment"], "analysis": result["analysis"],
            "candles": candle_data, "data_quality": quality,
            "server_time": int(time.time()), "engine_version": "4.2.0"}


DASHBOARD_HTML = r'''<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>V75 Intelligence V4.2</title><style>
*{box-sizing:border-box}body{margin:0;padding:14px;background:#10151f;color:#edf2f7;font-family:Arial,sans-serif}.wrap{max-width:1100px;margin:auto}h1{font-size:22px;margin:4px 0}.muted,.small{color:#aebbd0;font-size:12px;line-height:1.7}.card{background:#1b2533;border:1px solid #2d3b4d;border-radius:12px;padding:14px;margin:12px 0}.price{font-size:29px;font-weight:bold;margin:7px 0}.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}.tf{background:#253246;border-radius:9px;padding:12px;min-width:0}.tf h3{margin:0 0 8px}.value{font-weight:bold;font-size:14px;overflow-wrap:anywhere}.good{color:#39d98a}.bad{color:#ff6464}.warn{color:#ffc857}.score{font-size:27px;font-weight:bold}.row{display:flex;justify-content:space-between;gap:8px;border-bottom:1px solid #344357;padding:6px 0;font-size:12px}.footer{text-align:center;color:#8594a8;font-size:11px;padding:14px}@media(max-width:420px){body{padding:9px}.price{font-size:24px}}
</style></head><body><main class="wrap"><h1>V75 Trading Intelligence</h1><div class="muted">Deriv Volatility 75 (1s) · V4.2 · Alerts only</div>
<section class="card"><div id="connection" class="small">Connecting…</div><div class="small">Current price</div><div id="price" class="price">--</div><div class="small">Symbol: <span id="symbol">--</span></div></section>
<section class="card"><h3>Market assessment</h3><div id="assessment" class="score">WAIT</div><div>Confluence: <span id="score">0</span>/100</div><p id="reason" class="small">Waiting for data</p></section>
<section class="card"><h3>Multi-timeframe analysis</h3><div id="timeframes" class="grid">Loading…</div></section>
<section class="card"><h3>Data quality</h3><div id="quality"></div></section><section class="card"><h3>Confluence checks</h3><div id="checks" class="small"></div></section>
<div class="footer">Analysis and alerts only. No automatic trade execution. Refreshes every 5 seconds.</div></main>
<script>
const safe=(v,d='--')=>v===null||v===undefined?d:v;
function tfCard(name,d){const bias=safe(d.bias);const cls=bias==='Bullish'?'good':bias==='Bearish'?'bad':'warn';const sw=d.liquidity_sweep;const f=d.fvg;const disp=d.displacement;const eh=(d.equal_highs||[]).length;const el=(d.equal_lows||[]).length;return `<article class="tf"><h3>${name}</h3><div class="small">Bias</div><div class="value ${cls}">${bias}</div><div class="small">Structure</div><div class="value">${safe(d.event)}</div><div class="small">Swing high / low</div><div class="value">${safe(d.swing_high)} / ${safe(d.swing_low)}</div><div class="small">Liquidity sweep</div><div class="value">${sw?`${sw.direction} @ ${sw.level}`:'None'}</div><div class="small">Displacement</div><div class="value">${disp?disp.direction:'None'}</div><div class="small">Active FVG</div><div class="value">${f?`${f.direction} ${f.lower}–${f.upper} (${f.status})`:'None'}</div><div class="small">Equal highs / lows</div><div class="value">${eh} / ${el}</div><div class="small">ATR</div><div class="value">${safe(d.atr)}</div></article>`}
async function refresh(){try{const r=await fetch('/api/dashboard',{cache:'no-store'});if(!r.ok)throw Error('Dashboard API '+r.status);const d=await r.json();const s=d.status||{};document.getElementById('connection').innerHTML=s.connected&&s.tick_fresh?'<span class="good">● CONNECTED · LIVE TICKS</span>':`<span class="bad">● ${s.connected?'CONNECTED · STALE TICK':'DISCONNECTED'}</span>`;document.getElementById('price').textContent=safe(s.price);document.getElementById('symbol').textContent=safe(s.symbol);const a=d.assessment||{};document.getElementById('assessment').textContent=safe(a.status,'WAIT');document.getElementById('score').textContent=safe(a.score,0);document.getElementById('reason').textContent=safe(a.reason);const order=['H4','H1','M15','M5','M1'];document.getElementById('timeframes').innerHTML=order.map(k=>tfCard(k,d.analysis[k]||{})).join('');const q=d.data_quality||{};let rows=`<div class="row"><span>Tick age</span><b>${safe(q.tick_age_seconds)} sec · ${q.tick_fresh?'FRESH':'STALE'}</b></div>`;for(const k of order){const x=(q.timeframes||{})[k]||{};rows+=`<div class="row"><span>${k}: stored ${safe(x.stored,0)}, complete ${safe(x.completed,0)}, forming ${safe(x.forming,0)}</span><b>${safe(x.gap_count,0)} gaps</b></div>`}document.getElementById('quality').innerHTML=rows;document.getElementById('checks').innerHTML=(a.checks||[]).map(x=>`<div class="row"><span>${x.passed?'✓':'○'} ${x.name}<br>${x.detail}</span><b>${x.points}/${x.maximum}</b></div>`).join('')||'No directional confluence checks yet.';}catch(e){document.getElementById('connection').innerHTML='<span class="bad">● DATA ERROR</span>';console.error(e)}}refresh();setInterval(refresh,5000);
</script></body></html>'''


@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return DASHBOARD_HTML


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)