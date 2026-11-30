
import asyncio
import json
import os
import time
from collections import deque

import websockets
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

app = FastAPI(title="V75 Intelligence")

WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"

state = {
    "connected": False,
    "symbol": None,
    "price": None,
    "last_tick": None,
    "message": "Starting market connection...",
    "ticks": deque(maxlen=1000),
    "history_loaded": 0
}

async def receive_response(ws, expected):
    while True:
        msg = json.loads(await ws.recv())
        if msg.get("error"):
            raise RuntimeError(msg["error"].get("message"))
        if expected in msg:
            return msg

async def market_stream():
    delay = 3

    while True:
        try:
            async with websockets.connect(
                WS_URL,
                ping_interval=20,
                ping_timeout=20
            ) as ws:

                state["message"] = "Discovering V75 symbol..."

                await ws.send(json.dumps({
                    "active_symbols": "full"
                }))

                response = await receive_response(
                    ws, "active_symbols"
                )

                symbols = response["active_symbols"]

  matches = [
    item for item in symbols
    if "volatility 75" in
    item.get("underlying_symbol_name", "").lower()
    and "(1s)" in
    item.get("underlying_symbol_name", "").lower()
]

if not matches:
    available = [
        {
            "name": item.get("underlying_symbol_name"),
            "symbol": item.get("underlying_symbol")
        }
        for item in symbols
        if "volatility" in
        item.get("underlying_symbol_name", "").lower()
    ]

    raise RuntimeError(
        f"V75 (1s) not found. Available volatility symbols: {available}"
    )

symbol = matches[0]["underlying_symbol"]
                state["symbol"] = symbol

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

                await ws.send(json.dumps({
                    "ticks": symbol,
                    "subscribe": 1
                }))

                state["connected"] = True
                state["message"] = "Live market streaming"
                delay = 3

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
                        state["ticks"].append(item)

        except Exception as error:
            state["connected"] = False
            state["message"] = str(error)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)


@app.on_event("startup")
async def start_collector():
    asyncio.create_task(market_stream())


@app.get("/api/status")
async def status():
    return JSONResponse({
        "connected": state["connected"],
        "symbol": state["symbol"],
        "price": state["price"],
        "last_tick": state["last_tick"],
        "message": state["message"],
        "history_loaded": state["history_loaded"],
        "ticks": list(state["ticks"])[-100:]
    })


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
          font-family: Arial;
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
        .green { color: #4ade80; }
        .red { color: #f87171; }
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
      </div>
      <div class="card">
        <div>Historical ticks loaded</div>
        <h2 id="history">0</h2>
      </div>
      <div class="card">
        <h3>Recent prices</h3>
        <div id="ticks">Waiting for data...</div>
      </div>
      <script>
        async function refresh() {
          try {
            const response = await fetch('/api/status');
            const data = await response.json();

            document.getElementById('symbol').textContent =
              data.symbol || 'Discovering...';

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

            document.getElementById('ticks').innerHTML =
              data.ticks.slice(-15).reverse().map(
                t => new Date(t.time * 1000).toLocaleTimeString()
                  + ' — ' + t.price
              ).join('<br>');
          } catch (e) {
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
