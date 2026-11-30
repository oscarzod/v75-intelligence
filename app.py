
import asyncio
import json
import logging
import time
from collections import deque

import websockets
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse

# ==================================================
# V75 INTELLIGENCE V2
# Multi-timeframe candle and market structure engine
# ==================================================

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("V75_Intelligence")

app = FastAPI(title="V75 Intelligence V2")

WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"
EXPECTED_SYMBOL = "1HZ75V"

TIMEFRAMES = {
    "M1": 60,
    "M5": 300,
    "M15": 900,
    "H1": 3600,
    "H4": 14400
}

MAX_CANDLES = 600
HISTORY_COUNT = 500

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

async def receive_response(ws, expected, timeout=40):
    while True:
        raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
        msg = json.loads(raw)

        if msg.get("error"):
            error = msg["error"]
            raise RuntimeError(
                error.get("message", "Unknown Deriv API error")
            )

        if expected in msg:
            return msg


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
    return {
        "epoch": int(candle["epoch"]),
        "open": float(candle["open"]),
        "high": float(candle["high"]),
        "low": float(candle["low"]),
        "close": float(candle["close"])
    }


def load_historical_candles(timeframe, candles):
    target = state["candles"][timeframe]
    target.clear()

    for candle in candles:
        target.append(clean_candle(candle))

    state["candle_history_loaded"][timeframe] = len(target)
    state["candle_history_errors"][timeframe] = None

    logger.info(
        "%s: loaded %s historical candles",
        timeframe,
        len(target)
    )


def update_candles(epoch, price):
    """
    Add each live tick to the appropriate candle
    for all five timeframes.
    """

    epoch = int(epoch)
    price = float(price)

    for timeframe, seconds in TIMEFRAMES.items():

        bucket = (epoch // seconds) * seconds
        candles = state["candles"][timeframe]

        if candles and candles[-1]["epoch"] == bucket:

            candle = candles[-1]

            candle["high"] = max(candle["high"], price)
            candle["low"] = min(candle["low"], price)
            candle["close"] = price

        elif not candles or bucket > candles[-1]["epoch"]:

            candles.append({
                "epoch": bucket,
                "open": price,
                "high": price,
                "low": price,
                "close": price
            })


# ==================================================
# MARKET STRUCTURE ANALYSIS
# ==================================================

def find_swing_points(candles, left=2, right=2):
    highs = []
    lows = []

    if len(candles) < left + right + 5:
        return highs, lows

    for i in range(left, len(candles) - right):

        current = candles[i]

        surrounding = (
            candles[i-left:i] +
            candles[i+1:i+right+1]
        )

        if all(
            current["high"] > item["high"]
            for item in surrounding
        ):
            highs.append(current)

        if all(
            current["low"] < item["low"]
            for item in surrounding
        ):
            lows.append(current)

    return highs, lows


def analyze_structure(timeframe):
    seconds = TIMEFRAMES[timeframe]
    all_candles = list(state["candles"][timeframe])

    # Only completed candles are used for structure analysis.
    now = int(time.time())

    completed = [
        candle for candle in all_candles
        if candle["epoch"] + seconds <= now
    ]

    if len(completed) < 10:
        return {
            "timeframe": timeframe,
            "bias": "Insufficient data",
            "event": "Waiting for more completed candles",
            "swing_high": None,
            "swing_low": None,
            "completed_candles": len(completed)
        }

    highs, lows = find_swing_points(completed)

    bias = "Range / Mixed"

    if len(highs) >= 2 and len(lows) >= 2:

        higher_high = highs[-1]["high"] > highs[-2]["high"]
        higher_low = lows[-1]["low"] > lows[-2]["low"]

        lower_high = highs[-1]["high"] < highs[-2]["high"]
        lower_low = lows[-1]["low"] < lows[-2]["low"]

        if higher_high and higher_low:
            bias = "Bullish"

        elif lower_high and lower_low:
            bias = "Bearish"

    latest_close = completed[-1]["close"]

    last_swing_high = (
        highs[-1]["high"] if highs else None
    )

    last_swing_low = (
        lows[-1]["low"] if lows else None
    )

    event = "No confirmed structure break"

    if (
        last_swing_high is not None
        and latest_close > last_swing_high
    ):

        if bias == "Bearish":
            event = "Potential bullish CHoCH"
        elif bias == "Bullish":
            event = "Potential bullish BOS"
        else:
            event = "Bullish break of swing high"

    elif (
        last_swing_low is not None
        and latest_close < last_swing_low
    ):

        if bias == "Bullish":
            event = "Potential bearish CHoCH"
        elif bias == "Bearish":
            event = "Potential bearish BOS"
        else:
            event = "Bearish break of swing low"

    return {
        "timeframe": timeframe,
        "bias": bias,
        "event": event,
        "swing_high": last_swing_high,
        "swing_low": last_swing_low,
        "latest_close": latest_close,
        "completed_candles": len(completed),
        "swing_high_count": len(highs),
        "swing_low_count": len(lows)
    }


# ==================================================
# HISTORICAL CANDLE DOWNLOAD
# ==================================================

async def download_candle_history(ws, symbol):

    for timeframe, seconds in TIMEFRAMES.items():

        state["message"] = f"Loading {timeframe} history..."

        try:

            request = {
                "ticks_history": symbol,
                "count": HISTORY_COUNT,
                "end": "latest",
                "style": "candles",
                "granularity": seconds
            }

            await ws.send(json.dumps(request))

            response = await receive_response(
                ws, "candles"
            )

            candles = response.get("candles", [])

            if not candles:
                raise RuntimeError(
                    f"No historical candles returned for {timeframe}"
                )

            load_historical_candles(timeframe, candles)

        except Exception as error:

            state["candle_history_errors"][timeframe] = str(error)

            logger.exception(
                "Could not load %s history",
                timeframe
            )


# ==================================================
# LIVE DERIV CONNECTION
# ==================================================

async def market_stream():

    delay = 3

    while True:

        try:

            state["connected"] = False
            state["message"] = "Connecting to Deriv..."

            logger.info("Connecting to Deriv")

            async with websockets.connect(
                WS_URL,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=10,
                open_timeout=30
            ) as ws:

                # Discover active symbols
                await ws.send(json.dumps({
                    "active_symbols": "full"
                }))

                response = await receive_response(
                    ws, "active_symbols"
                )

                selected = find_v75_symbol(
                    response["active_symbols"]
                )

                if not selected:
                    raise RuntimeError(
                        "Volatility 75 (1s) was not found. "
                        + json.dumps(state["available_symbols"])
                    )

                symbol = (
                    selected.get("underlying_symbol")
                    or selected.get("symbol")
                )

                symbol_name = (
                    selected.get("underlying_symbol_name")
                    or selected.get("display_name")
                    or symbol
                )

                state["symbol"] = symbol
                state["symbol_name"] = symbol_name

                logger.info(
                    "Selected %s (%s)",
                    symbol_name,
                    symbol
                )

                # Download M1, M5, M15, H1 and H4 candles
                await download_candle_history(ws, symbol)

                # Subscribe to live ticks
                state["message"] = "Subscribing to live ticks..."

                await ws.send(json.dumps({
                    "ticks": symbol,
                    "subscribe": 1
                }))

                state["connected"] = True
                state["message"] = "Live market streaming"
                state["last_error"] = None

                delay = 3

                logger.info(
                    "Live market stream established"
                )

                async for raw in ws:

                    msg = json.loads(raw)

                    if msg.get("error"):
                        raise RuntimeError(
                            msg["error"].get("message")
                        )

                    tick = msg.get("tick")

                    if tick:

                        epoch = int(tick["epoch"])
                        price = float(tick["quote"])

                        state["price"] = price
                        state["last_tick"] = epoch
                        state["last_update"] = int(time.time())

                        update_candles(epoch, price)

        except Exception as error:

            state["connected"] = False
            state["last_error"] = str(error)
            state["message"] = str(error)

            logger.exception(
                "Market connection error: %s",
                error
            )

            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)


# ==================================================
# APPLICATION STARTUP
# ==================================================

@app.on_event("startup")
async def start_collector():
    asyncio.create_task(market_stream())


# ==================================================
# API ENDPOINTS
# ==================================================

@app.get("/api/status")
async def status():

    return JSONResponse({
        "connected": state["connected"],
        "symbol": state["symbol"],
        "symbol_name": state["symbol_name"],
        "price": state["price"],
        "last_tick": state["last_tick"],
        "last_update": state["last_update"],
        "message": state["message"],
        "last_error": state["last_error"],
        "candle_history_loaded": state["candle_history_loaded"],
        "candle_history_errors": state["candle_history_errors"]
    })


@app.get("/api/candles/{timeframe}")
async def get_candles(timeframe: str):

    timeframe = timeframe.upper()

    if timeframe not in TIMEFRAMES:
        raise HTTPException(
            status_code=404,
            detail="Unsupported timeframe"
        )

    return JSONResponse({
        "timeframe": timeframe,
        "symbol": state["symbol"],
        "candles": list(state["candles"][timeframe])[-100:]
    })


@app.get("/api/analysis")
async def get_analysis():

    analysis = {}

    for timeframe in TIMEFRAMES:
        analysis[timeframe] = analyze_structure(timeframe)

    return JSONResponse({
        "symbol": state["symbol"],
        "price": state["price"],
        "analysis": analysis
    })


@app.get("/api/dashboard")
async def get_dashboard():

    result = {}

    for timeframe in TIMEFRAMES:

        result[timeframe] = {
            "candles": list(
                state["candles"][timeframe]
            )[-20:],
            "analysis": analyze_structure(timeframe)
        }

    return JSONResponse({
        "connected": state["connected"],
        "symbol": state["symbol"],
        "symbol_name": state["symbol_name"],
        "price": state["price"],
        "last_tick": state["last_tick"],
        "last_update": state["last_update"],
        "message": state["message"],
        "timeframes": result
    })


# ==================================================
# WEB DASHBOARD
# ==================================================

@app.get("/", response_class=HTMLResponse)
async def dashboard():

    return """
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>V75 Intelligence V2</title>

<style>
body {
    font-family: Arial, sans-serif;
    background: #101827;
    color: white;
    padding: 16px;
    margin: 0;
}
h2 { margin-bottom: 5px; }
.subtitle {
    color: #94a3b8;
    margin-bottom: 20px;
}
.card {
    background: #1e293b;
    padding: 16px;
    border-radius: 12px;
    margin-bottom: 14px;
    overflow: hidden;
}
.price {
    font-size: 34px;
    font-weight: bold;
}
.green { color: #4ade80; }
.red { color: #f87171; }
.yellow { color: #facc15; }
.muted { color: #94a3b8; }
.grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(230px, 1fr));
    gap: 12px;
}
.tf-title {
    font-size: 20px;
    font-weight: bold;
}
.metric {
    margin-top: 12px;
    line-height: 1.7;
    overflow-wrap: anywhere;
}
table {
    width: 100%;
    border-collapse: collapse;
    font-size: 12px;
    margin-top: 12px;
}
td, th {
    padding: 7px 4px;
    text-align: right;
    border-bottom: 1px solid #334155;
}
td:first-child, th:first-child {
    text-align: left;
}
</style>
</head>

<body>

<h2>V75 Intelligence</h2>
<div class="subtitle">Multi-Timeframe Market Analysis</div>

<div class="card">
    <div class="muted">Market</div>
    <h3 id="symbol">Connecting...</h3>
    <div class="muted">Live price</div>
    <div class="price" id="price">--</div>
    <h3 id="connection">Connecting...</h3>
    <div id="message" class="muted"></div>
    <div id="updated" class="muted"></div>
</div>

<h3>Market Structure</h3>
<div class="grid" id="timeframes"></div>

<div class="card">
    <h3>Connection and Data Status</h3>
    <div id="dataStatus" class="muted">Loading...</div>
</div>

<script>

const frames = ["M1", "M5", "M15", "H1", "H4"];

function classForBias(bias) {
    if (bias === "Bullish") return "green";
    if (bias === "Bearish") return "red";
    return "yellow";
}

async function refresh() {

    try {

        const response = await fetch("/api/dashboard");
        const data = await response.json();

        document.getElementById("symbol").textContent =
            data.symbol_name || "Discovering market...";

        document.getElementById("price").textContent =
            data.price ?? "--";

        const connection = document.getElementById("connection");

        connection.textContent =
            data.connected ? "CONNECTED" : "DISCONNECTED";

        connection.className =
            data.connected ? "green" : "red";

        document.getElementById("message").textContent =
            data.message || "";

        document.getElementById("updated").textContent =
            data.last_update
            ? "Server update: " +
              new Date(data.last_update * 1000).toLocaleTimeString()
            : "";

        let html = "";

        for (const tf of frames) {

            const item = data.timeframes[tf];
            const a = item.analysis;
            const candles = item.candles || [];
            const latest = candles.length
                ? candles[candles.length - 1]
                : null;

            html += `
            <div class="card">
                <div class="tf-title">${tf}</div>

                <div class="${classForBias(a.bias)}">
                    <strong>${a.bias}</strong>
                </div>

                <div class="metric">
                    <div><strong>Structure event:</strong></div>
                    ${a.event}

                    <div><strong>Swing high:</strong>
                    ${a.swing_high ?? "--"}</div>

                    <div><strong>Swing low:</strong>
                    ${a.swing_low ?? "--"}</div>

                    <div><strong>Completed candles:</strong>
                    ${a.completed_candles}</div>
                </div>

                <div class="muted">Latest candle</div>

                ${latest ? `
                <table>
                    <tr><th>Open</th><th>High</th><th>Low</th><th>Close</th></tr>
                    <tr>
                        <td>${latest.open}</td>
                        <td>${latest.high}</td>
                        <td>${latest.low}</td>
                        <td>${latest.close}</td>
                    </tr>
                </table>
                ` : "Waiting for candles"}
            </div>
            `;
        }

        document.getElementById("timeframes").innerHTML = html;

        document.getElementById("dataStatus").textContent =
            "Live tick: " + (data.last_tick ?? "--") +
            " | All five timeframe feeds are being monitored.";

    } catch (error) {

        document.getElementById("connection").textContent =
            "Dashboard waiting for server";

    }
}

refresh();
setInterval(refresh, 5000);

</script>

</body>
</html>
"""
