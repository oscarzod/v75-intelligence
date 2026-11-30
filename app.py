import asyncio
import json
import logging
import time
from collections import deque

import websockets
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse

# ==================================================
# V75 INTELLIGENCE V3
# Alerts-only market intelligence
# ==================================================

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("V75_Intelligence")

app = FastAPI(title="V75 Intelligence V3")

WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"
EXPECTED_SYMBOL = "1HZ75V"

TIMEFRAMES = {
    "M1": 60,
    "M5": 300,
    "M15": 900,
    "H1": 3600,
    "H4": 14400
}

MAX_CANDLES = 700
HISTORY_COUNT = 500
ATR_PERIOD = 14

state = {
    "connected": False,
    "symbol": None,
    "symbol_name": None,
    "price": None,
    "last_tick": None,
    "last_update": None,
    "message": "Starting...",
    "last_error": None,
    "available_symbols": [],
    "candles": {
        tf: deque(maxlen=MAX_CANDLES)
        for tf in TIMEFRAMES
    },
    "candle_history_loaded": {
        tf: 0 for tf in TIMEFRAMES
    },
    "candle_history_errors": {
        tf: None for tf in TIMEFRAMES
    }
}


# ==================================================
# DERIV RESPONSE HANDLING
# ==================================================

async def receive_response(ws, expected=None):
    """
    Receive a Deriv WebSocket response.
    If expected is supplied, wait for the matching response.
    """

    while True:
        raw = await ws.recv()
        message = json.loads(raw)

        if message.get("error"):
            return message

        if expected is None:
            return message

        if message.get("msg_type") == expected:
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
            )
        }
        for item in symbols
        if "volatility" in str(
            item.get("underlying_symbol_name")
            or item.get("display_name")
            or ""
        ).lower()
    ]

    for item in symbols:
        code = (
            item.get("underlying_symbol")
            or item.get("symbol")
        )

        if code == EXPECTED_SYMBOL:
            return item

    for item in symbols:
        name = (
            item.get("underlying_symbol_name")
            or item.get("display_name")
            or ""
        ).lower()

        if "volatility 75" in name and "1s" in name:
            return item

    return None


# ==================================================
# CANDLE DATA MANAGEMENT
# ==================================================

def clean_candle(candle):

    result = {
        "epoch": int(candle["epoch"]),
        "open": float(candle["open"]),
        "high": float(candle["high"]),
        "low": float(candle["low"]),
        "close": float(candle["close"])
    }

    if not (
        result["high"] >= max(
            result["open"], result["close"], result["low"]
        )
        and result["low"] <= min(
            result["open"], result["close"], result["high"]
        )
    ):
        raise ValueError("Invalid OHLC candle")

    return result


def load_historical_candles(timeframe, candles):

    target = state["candles"][timeframe]
    target.clear()

    unique = {}

    for candle in candles:
        item = clean_candle(candle)
        unique[item["epoch"]] = item

    for epoch in sorted(unique)[-MAX_CANDLES:]:
        target.append(unique[epoch])

    state["candle_history_loaded"][timeframe] = len(target)
    state["candle_history_errors"][timeframe] = None

    logger.info(
        "%s: loaded %s candles",
        timeframe,
        len(target)
    )


def update_candles(epoch, price):

    epoch = int(epoch)
    price = float(price)

    for timeframe, seconds in TIMEFRAMES.items():

        bucket = (epoch // seconds) * seconds
        candles = state["candles"][timeframe]

        if candles and bucket == candles[-1]["epoch"]:

            candle = candles[-1]

            candle["high"] = max(
                candle["high"], price
            )

            candle["low"] = min(
                candle["low"], price
            )

            candle["close"] = price

        elif not candles or bucket > candles[-1]["epoch"]:

            candles.append({
                "epoch": bucket,
                "open": price,
                "high": price,
                "low": price,
                "close": price
            })


def candle_sets(timeframe):

    seconds = TIMEFRAMES[timeframe]
    now = int(time.time())

    all_candles = list(
        state["candles"][timeframe]
    )

    completed = [
        c for c in all_candles
        if c["epoch"] + seconds <= now
    ]

    forming = [
        c for c in all_candles
        if c["epoch"] + seconds > now
    ]

    return completed, forming
    # ==================================================
# MARKET STRUCTURE ENGINE
# ==================================================

def find_swing_points(candles, left=2, right=2):

    highs = []
    lows = []

    for i in range(left, len(candles) - right):

        current = candles[i]

        surrounding = (
            candles[i-left:i] +
            candles[i+1:i+right+1]
        )

        if all(
            current["high"] > x["high"]
            for x in surrounding
        ):
            highs.append({
                "index": i,
                **current
            })

        if all(
            current["low"] < x["low"]
            for x in surrounding
        ):
            lows.append({
                "index": i,
                **current
            })

    return highs, lows


# ==================================================
# ATR CALCULATION
# ==================================================

def calculate_atr(candles, period=ATR_PERIOD):

    if len(candles) < period + 1:
        return None

    ranges = []

    for i in range(1, len(candles)):

        current = candles[i]
        previous = candles[i-1]

        true_range = max(
            current["high"] - current["low"],
            abs(current["high"] - previous["close"]),
            abs(current["low"] - previous["close"])
        )

        ranges.append(true_range)

    recent = ranges[-period:]

    return sum(recent) / len(recent)


# ==================================================
# FAIR VALUE GAP DETECTION
# ==================================================

def detect_fvg(candles):

    found = []

    start = max(2, len(candles) - 30)

    for i in range(start, len(candles)):

        first = candles[i-2]
        third = candles[i]

        # Bullish FVG
        if third["low"] > first["high"]:

            found.append({
                "direction": "Bullish",
                "lower": first["high"],
                "upper": third["low"],
                "epoch": third["epoch"]
            })

        # Bearish FVG
        elif third["high"] < first["low"]:

            found.append({
                "direction": "Bearish",
                "lower": third["high"],
                "upper": first["low"],
                "epoch": third["epoch"]
            })

    return found[-1] if found else None


# ==================================================
# STRUCTURE ANALYSIS
# ==================================================

def analyze_structure(timeframe):

    seconds = TIMEFRAMES[timeframe]

    completed, forming = candle_sets(timeframe)

    base = {
        "timeframe": timeframe,
        "completed_candles": len(completed),
        "forming_candle": (
            forming[-1] if forming else None
        ),
        "latest_completed_epoch": (
            completed[-1]["epoch"] if completed else None
        ),
        "latest_completed_close": (
            completed[-1]["close"] if completed else None
        )
    }

    if len(completed) < 30:

        return {
            **base,
            "bias": "Insufficient data",
            "event": "Waiting for more candles",
            "swing_high": None,
            "swing_low": None,
            "liquidity_sweep": None,
            "fvg": None,
            "atr": None,
            "displacement": None
        }

    highs, lows = find_swing_points(completed)

    bias = "Range / Mixed"

    if len(highs) >= 2 and len(lows) >= 2:

        higher_high = (
            highs[-1]["high"] > highs[-2]["high"]
        )

        higher_low = (
            lows[-1]["low"] > lows[-2]["low"]
        )

        lower_high = (
            highs[-1]["high"] < highs[-2]["high"]
        )

        lower_low = (
            lows[-1]["low"] < lows[-2]["low"]
        )

        if higher_high and higher_low:
            bias = "Bullish"

        elif lower_high and lower_low:
            bias = "Bearish"

    latest = completed[-1]
    previous = completed[-2]

    last_high = highs[-1] if highs else None
    last_low = lows[-1] if lows else None

    event = "No confirmed structure break"
    direction = None

    # Confirmed bullish structure break
    if (
        last_high
        and last_high["index"] < len(completed) - 1
        and latest["close"] > last_high["high"]
        and previous["close"] <= last_high["high"]
    ):

        direction = "Bullish"

        if bias == "Bearish":
            event = "Bullish CHoCH"
        else:
            event = "Bullish BOS"

    # Confirmed bearish structure break
    elif (
        last_low
        and last_low["index"] < len(completed) - 1
        and latest["close"] < last_low["low"]
        and previous["close"] >= last_low["low"]
    ):

        direction = "Bearish"

        if bias == "Bullish":
            event = "Bearish CHoCH"
        else:
            event = "Bearish BOS"

    # ==================================================
    # LIQUIDITY SWEEPS
    # ==================================================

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
                "Price swept above swing high "
                "and closed below it"
            )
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
                "Price swept below swing low "
                "and closed above it"
            )
        }

    # ==================================================
    # DISPLACEMENT DETECTION
    # ==================================================

    atr = calculate_atr(completed)

    candle_range = latest["high"] - latest["low"]

    body = abs(
        latest["close"] - latest["open"]
    )

    body_ratio = (
        body / candle_range
        if candle_range > 0 else 0
    )

    displacement = None

    if (
        atr
        and body >= 1.2 * atr
        and body_ratio >= 0.65
    ):

        displacement = {
            "direction": (
                "Bullish"
                if latest["close"] > latest["open"]
                else "Bearish"
            ),
            "body": round(body, 5),
            "atr": round(atr, 5),
            "body_to_range": round(body_ratio, 3)
        }

    # ==================================================
    # FAIR VALUE GAP
    # ==================================================

    fvg = detect_fvg(completed)

    return {
        **base,

        "bias": bias,
        "event": event,
        "event_direction": direction,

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

        "liquidity_sweep": sweep,
        "fvg": fvg,

        "atr": (
            round(atr, 5) if atr is not None else None
        ),

        "displacement": displacement,

        "latest_completed_candle": latest
    }


# ==================================================
# MULTI-TIMEFRAME SIGNAL SCORING
# ==================================================

def build_market_assessment(analyses):

    h4 = analyses["H4"]
    h1 = analyses["H1"]
    m15 = analyses["M15"]
    m5 = analyses["M5"]
    m1 = analyses["M1"]

    # H4 and H1 must agree before a directional candidate exists.
    candidate = None

    if (
        h4["bias"] in ("Bullish", "Bearish")
        and h4["bias"] == h1["bias"]
    ):
        candidate = h4["bias"]

    if candidate is None:

        return {
            "status": "WAIT",
            "direction": None,
            "score": 0,
            "score_meaning": (
                "Confluence points, not a win probability"
            ),
            "reason": (
                "H4 and H1 are not aligned"
            ),
            "checks": []
        }

    score = 0
    checks = []

    def add_check(name, passed, points, detail):

        nonlocal score

        if passed:
            score += points

        checks.append({
            "name": name,
            "passed": bool(passed),
            "points": points if passed else 0,
            "maximum": points,
            "detail": detail
        })

    add_check(
        "H4 and H1 alignment",
        True,
        30,
        f"Both timeframes are {candidate}"
    )

    add_check(
        "M15 alignment",
        m15["bias"] == candidate,
        20,
        f"M15 bias: {m15['bias']}"
    )

    add_check(
        "M5 alignment",
        m5["bias"] == candidate,
        15,
        f"M5 bias: {m5['bias']}"
    )

    add_check(
        "M1 alignment",
        m1["bias"] == candidate,
        5,
        f"M1 bias: {m1['bias']}"
    )

    sweep = next(
        (
            analyses[tf]["liquidity_sweep"]
            for tf in ("M5", "M15")
            if analyses[tf]["liquidity_sweep"]
        ),
        None
    )

    add_check(
        "Liquidity sweep",
        bool(
            sweep and sweep["direction"] == candidate
        ),
        10,
        (
            sweep["description"]
            if sweep else "No qualifying sweep"
        )
    )

    displacement = next(
        (
            analyses[tf]["displacement"]
            for tf in ("M5", "M15")
            if analyses[tf]["displacement"]
        ),
        None
    )

    add_check(
        "Displacement",
        bool(
            displacement
            and displacement["direction"] == candidate
        ),
        10,
        (
            f"{displacement['direction']} displacement"
            if displacement else "No qualifying displacement"
        )
    )

    fvg = next(
        (
            analyses[tf]["fvg"]
            for tf in ("M5", "M15")
            if analyses[tf]["fvg"]
        ),
        None
    )

    add_check(
        "Fair Value Gap",
        bool(
            fvg and fvg["direction"] == candidate
        ),
        10,
        (
            f"{fvg['direction']} FVG"
            if fvg else "No qualifying FVG"
        )
    )

    status = (
        "WATCH"
        if score >= 70 and m15["bias"] == candidate
        else "WAIT"
    )

    return {
        "status": status,
        "direction": candidate,
        "score": score,
        "score_meaning": (
            "Confluence points, not a win probability"
        ),
        "reason": (
            "Conditions meet preliminary watch threshold"
            if status == "WATCH"
            else "Confluence is insufficient"
        ),
        "checks": checks,
        "risk_note": (
            "A WATCH is not an entry instruction. "
            "Wait for a separate entry confirmation."
        )
    }


def get_all_analysis():

    analyses = {
        tf: analyze_structure(tf)
        for tf in TIMEFRAMES
    }

    assessment = build_market_assessment(analyses)

    return analyses, assessment
    # ============================================================
# PART 3: DERIV CONNECTION, API ENDPOINTS AND MOBILE DASHBOARD
# ============================================================

async def download_candle_history(ws, symbol):
    """Download historical candles for all configured timeframes."""

    for timeframe, granularity in TIMEFRAMES.items():
        try:
            request = {
                "ticks_history": symbol,
                "adjust_start_time": 1,
                "count": HISTORY_COUNT,
                "end": "latest",
                "granularity": granularity,
                "style": "candles"
            }

            await ws.send(json.dumps(request))
            response = await receive_response(ws)

            if response.get("error"):
                logging.error(
                    "%s history error: %s",
                    timeframe,
                    response["error"]
                )
                continue

            candles = response.get("candles", [])

            if candles:
                load_historical_candles(timeframe, candles)
                logging.info(
                    "%s: loaded %s historical candles",
                    timeframe,
                    len(candles)
                )

        except Exception as exc:
            logging.exception(
                "Could not load %s history: %s",
                timeframe,
                exc
            )


async def market_stream():
    """Maintain the Deriv public market-data connection."""

    while True:
        try:
            logging.info("Connecting to Deriv...")

            async with websockets.connect(
                WS_URL,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=10
            ) as ws:

                active_symbols_request = {
                    "active_symbols": "brief",
                    "product_type": "basic"
                }

                await ws.send(json.dumps(active_symbols_request))
                symbols_response = await receive_response(ws)

                if symbols_response.get("error"):
                    raise RuntimeError(
                        str(symbols_response["error"])
                    )

                symbol = find_v75_symbol(
                    symbols_response.get("active_symbols", [])
                )

                if not symbol:
                    raise RuntimeError(
                        "Volatility 75 (1s) symbol was not found."
                    )

                state["symbol"] = symbol
                state["connected"] = True
                state["last_error"] = None

                logging.info("Selected Deriv symbol: %s", symbol)

                # Load historical candles before live updates.
                await download_candle_history(ws, symbol)

                # Subscribe to live ticks.
                await ws.send(json.dumps({
                    "ticks": symbol,
                    "subscribe": 1
                }))

                logging.info("Live tick subscription started.")

                while True:
                    raw = await ws.recv()
                    message = json.loads(raw)

                    if message.get("error"):
                        logging.error(
                            "Deriv stream error: %s",
                            message["error"]
                        )
                        continue

                    tick = message.get("tick")

                    if not tick:
                        continue

                    price = float(tick["quote"])
                    epoch = int(tick["epoch"])

                    state["price"] = price
                    state["last_tick_epoch"] = epoch

                    update_candles(price, epoch)

        except Exception as exc:
            state["connected"] = False
            state["last_error"] = str(exc)

            logging.exception("Market stream disconnected.")

            await asyncio.sleep(5)


@app.on_event("startup")
async def startup_event():
    asyncio.create_task(market_stream())


# ============================================================
# API ENDPOINTS
# ============================================================

@app.get("/api/status")
async def api_status():

    now = int(time.time())
    timeframe_status = {}

    for timeframe, seconds in TIMEFRAMES.items():

        candles = state["candles"].get(timeframe, [])

        completed, forming = candle_sets(timeframe)

        latest_epoch = (
            candles[-1]["epoch"] if candles else None
        )

        timeframe_status[timeframe] = {
            "stored": len(candles),
            "completed": len(completed),
            "forming": len(forming),
            "latest_epoch": latest_epoch,
            "latest_age_seconds": (
                now - latest_epoch if latest_epoch else None
            ),
            "forming_candle": bool(forming)
        }

    return {
        "connected": state["connected"],
        "symbol": state["symbol"],
        "price": state["price"],
        "last_tick_epoch": state.get("last_tick_epoch"),
        "last_error": state.get("last_error"),
        "server_time": now,
        "timeframes": timeframe_status
    }


@app.get("/api/candles/{timeframe}")
async def api_candles(timeframe: str):

    if timeframe not in TIMEFRAMES:
        raise HTTPException(
            status_code=404,
            detail="Unsupported timeframe"
        )

    completed, forming = candle_sets(timeframe)

    return {
        "timeframe": timeframe,
        "completed_candles": completed,
        "forming_candles": forming,
        "stored": len(state["candles"].get(timeframe, []))
    }


@app.get("/api/analysis")
async def api_analysis():

    return await get_all_analysis()


@app.get("/api/signals")
async def api_signals():

    result = await get_all_analysis()

    return {
        "symbol": state["symbol"],
        "price": state["price"],
        "assessment": result["assessment"],
        "time": int(time.time()),
        "execution_enabled": False,
        "message": (
            "Analysis only. No automatic trades are being placed."
        )
    }


@app.get("/api/dashboard")
async def api_dashboard():

    result = await get_all_analysis()

    candle_data = {}

    for timeframe in TIMEFRAMES:

        completed, forming = candle_sets(timeframe)

        candle_data[timeframe] = {
            "completed": completed[-100:],
            "forming": forming
        }

    return {
        "status": {
            "connected": state["connected"],
            "symbol": state["symbol"],
            "price": state["price"],
            "last_tick_epoch": state.get("last_tick_epoch"),
            "last_error": state.get("last_error")
        },
        "assessment": result["assessment"],
        "analysis": result["analysis"],
        "candles": candle_data,
        "server_time": int(time.time())
    }


# ============================================================
# MOBILE DASHBOARD
# ============================================================

DASHBOARD_HTML = r"""
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport"
content="width=device-width, initial-scale=1.0">

<title>V75 Trading Intelligence</title>

<style>
* {
    box-sizing: border-box;
}

body {
    margin: 0;
    padding: 15px;
    background: #10151f;
    color: #edf2f7;
    font-family: Arial, sans-serif;
}

.container {
    max-width: 1100px;
    margin: auto;
}

h1 {
    font-size: 22px;
    margin-bottom: 5px;
}

.subtitle {
    color: #9ba9bc;
    font-size: 13px;
    margin-bottom: 18px;
}

.card {
    background: #1b2533;
    border: 1px solid #2d3b4d;
    border-radius: 12px;
    padding: 15px;
    margin-bottom: 13px;
}

.price {
    font-size: 30px;
    font-weight: bold;
    margin: 8px 0;
}

.status {
    font-size: 13px;
    margin-bottom: 10px;
}

.connected {
    color: #39d98a;
}

.disconnected {
    color: #ff6464;
}

.assessment {
    font-size: 22px;
    font-weight: bold;
    margin: 8px 0;
}

.score {
    font-size: 28px;
    font-weight: bold;
}

.grid {
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    gap: 10px;
}

.tf {
    background: #253246;
    border-radius: 9px;
    padding: 12px;
    min-width: 0;
}

.tf h3 {
    margin: 0 0 10px;
    font-size: 16px;
}

.small {
    font-size: 12px;
    color: #aebbd0;
    line-height: 1.7;
}

.value {
    font-size: 14px;
    font-weight: bold;
}

.good {
    color: #39d98a;
}

.bad {
    color: #ff6464;
}

.warning {
    color: #ffc857;
}

.section-title {
    font-size: 16px;
    margin: 0 0 12px;
}

table {
    width: 100%;
    border-collapse: collapse;
    font-size: 12px;
}

td, th {
    padding: 8px 5px;
    text-align: left;
    border-bottom: 1px solid #344357;
}

.footer {
    color: #8594a8;
    font-size: 11px;
    text-align: center;
    padding: 15px;
}

@media (max-width: 420px) {
    body {
        padding: 10px;
    }

    .grid {
        grid-template-columns: repeat(2, 1fr);
    }

    .price {
        font-size: 25px;
    }
}
</style>
</head>

<body>

<div class="container">

<h1>V75 Trading Intelligence</h1>

<div class="subtitle">
Deriv Volatility 75 (1s) | Price Action Analysis
</div>

<div class="card">

<div id="connection" class="status">
Connecting to market...
</div>

<div class="small">Current market price</div>
<div id="price" class="price">Loading...</div>

<div class="small">
Symbol: <span id="symbol">--</span>
</div>

</div>


<div class="card">

<h2 class="section-title">Market Assessment</h2>

<div id="assessment" class="assessment">
WAIT
</div>

<div>
Confluence score:
<span id="score" class="score">--</span>/100
</div>

<p class="small" id="direction">
Waiting for market analysis...
</p>

<p class="small" id="assessment-message"></p>

</div>


<div class="card">

<h2 class="section-title">Multi-Timeframe Analysis</h2>

<div class="grid" id="timeframes"></div>

</div>


<div class="card">

<h2 class="section-title">Data Quality</h2>

<div style="overflow-x:auto">

<table>
<thead>
<tr>
<th>TF</th>
<th>Stored</th>
<th>Completed</th>
<th>Forming</th>
<th>Age (sec)</th>
</tr>
</thead>

<tbody id="data-quality"></tbody>
</table>

</div>

</div>


<div class="card">

<h2 class="section-title">Trading Conditions</h2>

<div id="conditions" class="small">
Loading...
</div>

</div>


<div class="footer">
Analysis and alerts only. No automatic trade execution.
<br>
Refreshes automatically every 5 seconds.
</div>

</div>


<script>

function safe(value, fallback="--") {
    return value === null || value === undefined
        ? fallback
        : value;
}

function colour(value) {

    if (value === "BULLISH") return "good";
    if (value === "BEARISH") return "bad";

    return "warning";
}

function renderTimeframe(name, data) {

    const bias = safe(data.bias);
    const event = safe(data.event, "NONE");

    const highs = data.swing_highs || [];
    const lows = data.swing_lows || [];

    const lastHigh = highs.length
        ? highs[highs.length - 1].price
        : "--";

    const lastLow = lows.length
        ? lows[lows.length - 1].price
        : "--";

    const sweep = data.liquidity_sweep || "NONE";
    const displacement = data.displacement || false;

    const fvg = data.fvg || [];

    return `
    <div class="tf">

        <h3>${name}</h3>

        <div class="small">Bias</div>
        <div class="value ${colour(bias)}">${bias}</div>

        <div class="small">Structure event</div>
        <div class="value">${event}</div>

        <div class="small">Last swing high</div>
        <div class="value">${lastHigh}</div>

        <div class="small">Last swing low</div>
        <div class="value">${lastLow}</div>

        <div class="small">Liquidity sweep</div>
        <div class="value">${sweep}</div>

        <div class="small">Displacement</div>
        <div class="value">${displacement ? "YES" : "NO"}</div>

        <div class="small">FVG detected</div>
        <div class="value">${fvg.length ? "YES" : "NO"}</div>

        <div class="small">ATR</div>
        <div class="value">${safe(data.atr)}</div>

    </div>
    `;
}

async function refreshDashboard() {

    try {

        const response = await fetch("/api/dashboard");
        const data = await response.json();

        const status = data.status;

        document.getElementById("connection").innerHTML =
            status.connected
            ? '<span class="connected">● CONNECTED</span>'
            : '<span class="disconnected">● DISCONNECTED</span>';

        document.getElementById("price").textContent =
            safe(status.price);

        document.getElementById("symbol").textContent =
            safe(status.symbol);

        const assessment = data.assessment || {};

        document.getElementById("assessment").textContent =
            safe(assessment.status, "WAIT");

        document.getElementById("score").textContent =
            safe(assessment.score, 0);

        document.getElementById("direction").textContent =
            "Direction: " + safe(assessment.direction, "NEUTRAL");

        document.getElementById("assessment-message").textContent =
            safe(assessment.message, "Waiting for confirmation.");

        const analysis = data.analysis || {};

        let timeframeHTML = "";

        for (const tf of ["H4", "H1", "M15", "M5", "M1"]) {

            if (analysis[tf]) {
                timeframeHTML += renderTimeframe(tf, analysis[tf]);
            }
        }

        document.getElementById("timeframes").innerHTML =
            timeframeHTML || "Waiting for candles...";

        const quality = await fetch("/api/status");
        const qualityData = await quality.json();

        let rows = "";

        for (const tf of ["M1", "M5", "M15", "H1", "H4"]) {

            const item = qualityData.timeframes[tf];

            rows += `
            <tr>
                <td>${tf}</td>
                <td>${safe(item.stored, 0)}</td>
                <td>${safe(item.completed, 0)}</td>
                <td>${safe(item.forming, 0)}</td>
                <td>${safe(item.latest_age_seconds)}</td>
            </tr>
            `;
        }

        document.getElementById("data-quality").innerHTML = rows;

        const checks = assessment.checks || {};

        let conditionHTML = "";

        for (const [key, value] of Object.entries(checks)) {

            conditionHTML += `
            <div>
                ${key}: <strong>${safe(value)}</strong>
            </div>
            `;
        }

        document.getElementById("conditions").innerHTML =
            conditionHTML || "No conditions available.";

    } catch (error) {

        document.getElementById("connection").innerHTML =
            '<span class="disconnected">● DATA ERROR</span>';

        console.error(error);
    }
}

refreshDashboard();
setInterval(refreshDashboard, 5000);

</script>

</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def dashboard():

    return DASHBOARD_HTML


# ============================================================
# LOCAL DEVELOPMENT ENTRY POINT
# ============================================================

if __name__ == "__main__":

    import uvicorn

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000
    )