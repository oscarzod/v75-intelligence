
import asyncio
import json
import logging
import os
import time
from collections import deque

import websockets
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("V75_Intelligence")

app = FastAPI(title="V75 Intelligence")

# Deriv public market-data WebSocket
WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"

EXPECTED_SYMBOL = "1HZ75V"

state = {
    "connected": False,
    "symbol": None,
    "symbol_name": None,
    "price": None,
    "last_tick": None,
    "message": "Starting market connection...",
    "history_loaded": 0,
    "ticks": deque(maxlen=1000),
    "available_symbols": [],
    "last_error": None,
    "last_update": None
}


# --------------------------------------------------
# RECEIVE DERIV RESPONSE
# --------------------------------------------------

async def receive_response(ws, expected):
    while True:
        raw = await asyncio.wait_for(ws.recv(), timeout=30)
        msg = json.loads(raw)

        if msg.get("error"):
            error = msg["error"]
            raise RuntimeError(
                error.get("message", "Unknown Deriv API error")
            )

        if expected in msg:
            return msg


# --------------------------------------------------
# DISCOVER VOLATILITY 75 (1S)
# --------------------------------------------------

def find_v75_symbol(symbols):

    state["available_symbols"] = [
        {
            "name": (
                item.get("underlying_symbol_name")
                or item.get("display_name")
                or item.get("symbol")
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

    # First try the exact expected symbol code.
    for item in symbols:
        code = (
            item.get("underlying_symbol")
            or item.get("symbol")
        )

        if code == EXPECTED_SYMBOL:
            return item

    # Then try the display name.
    for item in symbols:
        name = (
            item.get("underlying_symbol_name")
            or item.get("display_name")
            or ""
        ).lower()

        if (
            "volatility 75" in name
            and "1s" in name
        ):
            return item

    return None


# --------------------------------------------------
# LIVE MARKET DATA CONNECTION
# --------------------------------------------------

async def market_stream():

    delay = 3

    while True:

        try:

            state["message"] = "Connecting to Deriv..."
            state["connected"] = False

            logger.info("Connecting to Deriv API")

            async with websockets.connect(
                WS_URL,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=10,
                open_timeout=30
            ) as ws:

                # ----------------------------------
                # REQUEST ACTIVE SYMBOLS
                # ----------------------------------

                state["message"] = "Discovering market symbols..."

                await ws.send(json.dumps({
                    "active_symbols": "full"
                }))

                response = await receive_response(
                    ws, "active_symbols"
                )

                symbols = response["active_symbols"]

                logger.info(
                    "Received %s active symbols",
                    len(symbols)
                )

                selected = find_v75_symbol(symbols)

                if not selected:

                    raise RuntimeError(
                        "V75 (1s) symbol not found. "
                        "Available volatility symbols: "
                        + json.dumps(
                            state["available_symbols"]
                        )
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
                    "Selected market: %s (%s)",
                    symbol_name,
                    symbol
                )

                # ----------------------------------
                # LOAD HISTORICAL TICKS
                # ----------------------------------

                state["message"] = "Loading historical ticks..."

                await ws.send(json.dumps({
                    "ticks_history": symbol,
                    "count": 500,
                    "end": "latest",
                    "style": "ticks"
                }))

                history = await receive_response(
                    ws, "history"
                )

                prices = history["history"]["prices"]
                times = history["history"]["times"]

                state["ticks"].clear()

                for epoch, price in zip(times, prices):

                    state["ticks"].append({
                        "time": int(epoch),
                        "price": float(price)
                    })

                state["history_loaded"] = len(prices)

                # ----------------------------------
                # SUBSCRIBE TO LIVE TICKS
                # ----------------------------------

                await ws.send(json.dumps({
                    "ticks": symbol,
                    "subscribe": 1
                }))

                state["connected"] = True
                state["message"] = "Live market streaming"
                state["last_error"] = None

                logger.info(
                    "Live subscription established for %s",
                    symbol
                )

                delay = 3

                # ----------------------------------
                # PROCESS LIVE PRICE UPDATES
                # ----------------------------------

                async for raw in ws:

                    msg = json.loads(raw)

                    if msg.get("error"):
                        raise RuntimeError(
                            msg["error"].get("message")
                        )

                    tick = msg.get("tick")

                    if tick:

                        item = {
                            "time": int(tick["epoch"]),
                            "price": float(tick["quote"])
                        }

                        state["price"] = item["price"]
                        state["last_tick"] = item["time"]
                        state["last_update"] = int(time.time())

                        state["ticks"].append(item)

        except Exception as error:

            error_message = str(error)

            logger.exception(
                "Market connection failed: %s",
                error_message
            )

            state["connected"] = False
            state["last_error"] = error_message
            state["message"] = error_message

            await asyncio.sleep(delay)

            delay = min(delay * 2, 60)


# --------------------------------------------------
# START BACKGROUND CONNECTION
# --------------------------------------------------

@app.on_event("startup")
async def start_collector():

    asyncio.create_task(market_stream())


# --------------------------------------------------
# STATUS API
# --------------------------------------------------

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

        "history_loaded": state["history_loaded"],

        "available_symbols": state["available_symbols"],

        "last_error": state["last_error"],

        "ticks": list(state["ticks"])[-100:]

    })


# --------------------------------------------------
# DASHBOARD
# --------------------------------------------------

@app.get("/", response_class=HTMLResponse)
async def dashboard():

    return """

<!DOCTYPE html>
<html>

<head>

<meta name="viewport"
content="width=device-width, initial-scale=1">

<title>V75 Intelligence</title>

<style>

body {
    font-family: Arial, sans-serif;
    background: #101827;
    color: white;
    padding: 20px;
}

.card {
    background: #1e293b;
    padding: 18px;
    border-radius: 12px;
    margin-bottom: 14px;
}

.price {
    font-size: 34px;
    font-weight: bold;
}

.green {
    color: #4ade80;
}

.red {
    color: #f87171;
}

.small {
    color: #94a3b8;
    font-size: 13px;
}

</style>

</head>

<body>

<h2>V75 Intelligence</h2>

<div class="card">

    <div>Market</div>

    <h3 id="symbol">Connecting...</h3>

    <div>Latest price</div>

    <div class="price" id="price">--</div>

</div>


<div class="card">

    <div>Connection</div>

    <h3 id="status">Connecting...</h3>

    <div id="detail">Loading data...</div>

    <p class="small" id="updated"></p>

</div>


<div class="card">

    <div>Historical ticks loaded</div>

    <h2 id="history">0</h2>

</div>


<div class="card">

    <h3>Recent prices</h3>

    <div id="ticks">Waiting for data...</div>

</div>


<div class="card">

    <h3>Diagnostic information</h3>

    <div id="error" class="small">
        No errors reported.
    </div>

</div>


<script>

async function refresh() {

    try {

        const response = await fetch('/api/status');

        const data = await response.json();

        document.getElementById('symbol').textContent =
            data.symbol_name
            ? data.symbol_name + ' (' + data.symbol + ')'
            : 'Discovering...';

        document.getElementById('price').textContent =
            data.price ?? '--';

        document.getElementById('status').textContent =
            data.connected ? 'CONNECTED' : 'DISCONNECTED';

        document.getElementById('status').className =
            data.connected ? 'green' : 'red';

        document.getElementById('detail').textContent =
            data.message;

        document.getElementById('history').textContent =
            data.history_loaded;

        document.getElementById('updated').textContent =
            data.last_update
            ? 'Last update: ' +
              new Date(data.last_update * 1000).toLocaleTimeString()
            : '';

        document.getElementById('error').textContent =
            data.last_error || 'No errors reported.';

        document.getElementById('ticks').textContent =
            data.ticks.slice(-15).reverse().map(
                t => new Date(t.time * 1000).toLocaleTimeString()
                + ' — ' + t.price
            ).join('\\n');

    }

    catch (e) {

        document.getElementById('status').textContent =
            'Waiting for server...';

    }

}

refresh();

setInterval(refresh, 5000);

</script>

</body>
</html>

"""
