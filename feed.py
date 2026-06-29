import asyncio
import json
import ssl
import time
import base64
import certifi
import websockets
import httpx
from dotenv import load_dotenv
from cryptography.hazmat.primitives import serialization, hashes
from cryptography.hazmat.primitives.asymmetric import padding
import os

# Load credentials
load_dotenv()
API_KEY_ID = os.getenv("KALSHI_API_KEY_ID")
PRIVATE_KEY_PATH = "kalshi_private_key.pem"
REST_URL = "https://api.elections.kalshi.com/trade-api/v2"
WS_URL = "wss://api.elections.kalshi.com/trade-api/ws/v2"

# Load private key
with open(PRIVATE_KEY_PATH, "rb") as f:
    private_key = serialization.load_pem_private_key(f.read(), password=None)

# SSL context
ssl_context = ssl.create_default_context(cafile=certifi.where())


def sign_ws() -> dict:
    """Generate authenticated headers for WebSocket connection."""
    ws_path = "/trade-api/ws/v2"
    timestamp = str(int(time.time() * 1000))
    message = f"{timestamp}GET{ws_path}".encode("utf-8")
    signature = private_key.sign(
        message,
        padding.PSS(
            mgf=padding.MGF1(hashes.SHA256()),
            salt_length=padding.PSS.DIGEST_LENGTH
        ),
        hashes.SHA256()
    )
    return {
        "KALSHI-ACCESS-KEY": API_KEY_ID,
        "KALSHI-ACCESS-TIMESTAMP": timestamp,
        "KALSHI-ACCESS-SIGNATURE": base64.b64encode(signature).decode("utf-8"),
    }


def get_active_btc15m_ticker() -> str | None:
    """Find the currently active BTC 15-minute contract ticker via REST."""
    timestamp = str(int(time.time() * 1000))
    path = "/trade-api/v2/markets"
    message = f"{timestamp}GET{path}".encode("utf-8")
    signature = private_key.sign(
        message,
        padding.PSS(
            mgf=padding.MGF1(hashes.SHA256()),
            salt_length=padding.PSS.DIGEST_LENGTH
        ),
        hashes.SHA256()
    )
    headers = {
        "KALSHI-ACCESS-KEY": API_KEY_ID,
        "KALSHI-ACCESS-TIMESTAMP": timestamp,
        "KALSHI-ACCESS-SIGNATURE": base64.b64encode(signature).decode("utf-8"),
        "Content-Type": "application/json"
    }
    params = {"series_ticker": "KXBTC15M", "status": "open", "limit": 10}
    response = httpx.get(REST_URL + "/markets", headers=headers, params=params)
    markets = response.json().get("markets", [])
    if not markets:
        print("No active market found.")
        return None
    return markets[0]["ticker"]


def to_cents(val):
    if val is None:
        return "?"
    return int(round(float(val) * 100, 1))


async def run_feed():
    ticker = get_active_btc15m_ticker()
    if not ticker:
        return

    print(f"Live feed — {ticker}")
    print("Press Ctrl+C to stop.\n")

    auth_headers = sign_ws()

    async with websockets.connect(WS_URL, additional_headers=auth_headers, ssl=ssl_context) as ws:
        await ws.send(json.dumps({
            "id": 1,
            "cmd": "subscribe",
            "params": {
                "channels": ["ticker"],
                "market_tickers": [ticker]
            }
        }))

        async for raw in ws:
            msg = json.loads(raw)

            if msg.get("type") != "ticker":
                continue

            d = msg["msg"]
            yes_bid    = d.get("yes_bid_dollars")
            yes_ask    = d.get("yes_ask_dollars")
            last_price = d.get("price_dollars")
            no_bid     = round(1 - float(yes_ask), 2) if yes_ask else None
            no_ask     = round(1 - float(yes_bid), 2) if yes_bid else None
            last_yes   = float(last_price) if last_price else None
            last_no    = round(1 - last_yes, 2) if last_yes else None

            print(
                f"Yes Bid: {to_cents(yes_bid)}  "
                f"Yes Ask: {to_cents(yes_ask)}  "
                f"Last Yes: {to_cents(last_yes)}  |  "
                f"No Bid: {to_cents(no_bid)}  "
                f"No Ask: {to_cents(no_ask)}  "
                f"Last No: {to_cents(last_no)}"
                f"          \n\n\n\n\n\n\n\n\n\n\n\n\n\n\n",
                end="\033[15A\r"
            )


if __name__ == "__main__":
    try:
        asyncio.run(run_feed())
    except KeyboardInterrupt:
        print("\nFeed stopped.")