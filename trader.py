import os
import sys
import time
import base64
import asyncio
import json
import ssl
import certifi
import httpx
import websockets
from dotenv import load_dotenv
from cryptography.hazmat.primitives import serialization, hashes
from cryptography.hazmat.primitives.asymmetric import padding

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

MAX_SHARES = 100

# Shared latest prices
latest_prices = {
    "yes_bid": None,
    "yes_ask": None,
    "no_bid":  None,
    "no_ask":  None,
}


def sign_request(method: str, path: str) -> dict:
    timestamp = str(int(time.time() * 1000))
    message = f"{timestamp}{method}{path}".encode("utf-8")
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
        "Content-Type": "application/json"
    }


def get_active_btc15m_market() -> dict | None:
    params = {"series_ticker": "KXBTC15M", "status": "open", "limit": 10}
    headers = sign_request("GET", "/trade-api/v2/markets")
    response = httpx.get(REST_URL + "/markets", headers=headers, params=params)
    markets = response.json().get("markets", [])
    if not markets:
        print("No active BTC 15-minute markets found.")
        return None
    return markets[0]


async def price_feed(ticker: str):
    """Keep WebSocket open and update latest_prices continuously."""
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
    auth_headers = {
        "KALSHI-ACCESS-KEY": API_KEY_ID,
        "KALSHI-ACCESS-TIMESTAMP": timestamp,
        "KALSHI-ACCESS-SIGNATURE": base64.b64encode(signature).decode("utf-8"),
    }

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
            if msg.get("type") == "ticker" and "msg" in msg:
                d = msg["msg"]
                yes_bid = d.get("yes_bid_dollars")
                yes_ask = d.get("yes_ask_dollars")
                if yes_bid and yes_ask:
                    latest_prices["yes_bid"] = float(yes_bid)
                    latest_prices["yes_ask"] = float(yes_ask)
                    latest_prices["no_bid"]  = round(1 - float(yes_ask), 2)
                    latest_prices["no_ask"]  = round(1 - float(yes_bid), 2)


def parse_input(raw: str):
    """Parse input like b5, n20, s1, x3."""
    raw = raw.strip().lower()
    if len(raw) < 2:
        return None

    cmd = raw[0]
    count_str = raw[1:]

    cmd_map = {
        "b": ("buy",  "yes"),
        "n": ("buy",  "no"),
        "s": ("sell", "yes"),
        "x": ("sell", "no"),
    }

    if cmd not in cmd_map:
        return None

    try:
        count = int(count_str)
    except ValueError:
        return None

    if count < 1:
        print("Share count must be at least 1.")
        return None

    if count > MAX_SHARES:
        print(f"❌ Share count exceeds limit of {MAX_SHARES}. Order rejected.")
        return None

    action, side = cmd_map[cmd]
    return action, side, count


def place_order_rest(ticker: str, v2_side: str, price: float, count: int):
    path = "/trade-api/v2/portfolio/events/orders"
    order = {
        "ticker": ticker,
        "side": v2_side,
        "count": str(count),
        "price": f"{price:.2f}",
        "time_in_force": "good_till_canceled",
        "self_trade_prevention_type": "taker_at_cross",
        "post_only": False,
    }
    headers = sign_request("POST", path)
    response = httpx.post(REST_URL + "/portfolio/events/orders", headers=headers, json=order)
    return response.json()


async def read_line(reader: asyncio.StreamReader) -> str:
    """Read a line from stdin asynchronously."""
    line = await reader.readline()
    return line.decode().strip()


async def trading_loop(ticker: str, floor_strike: str, reader: asyncio.StreamReader):
    """Handle user input and place orders."""
    print(f"\nMarket: {ticker}  |  Strike: {floor_strike}")
    print("\n  b<n>  Buy Yes      e.g. b5  = buy 5 yes")
    print("  n<n>  Buy No       e.g. n10 = buy 10 no")
    print("  s<n>  Sell Yes     e.g. s3  = sell 3 yes")
    print("  x<n>  Sell No      e.g. x1  = sell 1 no")
    print("  q     Quit")
    print(f"\n  Max {MAX_SHARES} shares per order.")
    print("\nWaiting for live prices...")

    # Wait until we have prices
    while latest_prices["yes_ask"] is None:
        await asyncio.sleep(0.1)

    print("Ready.\n")

    while True:
        sys.stdout.write("> ")
        sys.stdout.flush()

        raw = await read_line(reader)

        if raw == "q" or raw == "":
            print("Bye!")
            break

        parsed = parse_input(raw)
        if not parsed:
            print("Invalid input. Example: b5, n10, s3, x1")
            continue

        action, side, count = parsed

        yes_bid = latest_prices["yes_bid"]
        yes_ask = latest_prices["yes_ask"]
        no_bid  = latest_prices["no_bid"]
        no_ask  = latest_prices["no_ask"]

        if yes_ask is None:
            print("No price available yet. Try again.")
            continue

        # Kalshi V2 API:
        # bid = buy yes / sell no
        # ask = sell yes / buy no
        if action == "buy" and side == "yes":
            v2_side    = "bid"
            price      = yes_ask
            fill_price = round(yes_ask * 100, 1)
        elif action == "buy" and side == "no":
            v2_side    = "ask"
            price      = round(1 - no_ask, 2)
            fill_price = round(no_ask * 100, 1)
        elif action == "sell" and side == "yes":
            v2_side    = "ask"
            price      = yes_bid
            fill_price = round(yes_bid * 100, 1)
        else:  # sell no
            v2_side    = "bid"
            price      = round(1 - no_bid, 2)
            fill_price = round(no_bid * 100, 1)

        print(f"Parsed: action={action} side={side} v2_side={v2_side} price={price}")
        print(f"Placing: {action.upper()} {side.upper()} x{count} at ~{fill_price}c ...")
        result = place_order_rest(ticker, v2_side, price, count)

        if "order_id" in result:
            print(f"✅ Done! ID: {result.get('order_id')}  Filled: {result.get('fill_count', 0)}  Remaining: {result.get('remaining_count')}\n")
        else:
            print(f"❌ Error: {result}\n")


async def main():
    market = get_active_btc15m_market()
    if not market:
        return

    ticker       = market["ticker"]
    floor_strike = market.get("floor_strike", "?")
    strike_str   = f"${floor_strike:,.2f}" if floor_strike != "?" else "?"

    # Set up async stdin reader
    loop = asyncio.get_event_loop()
    reader = asyncio.StreamReader()
    protocol = asyncio.StreamReaderProtocol(reader)
    await loop.connect_read_pipe(lambda: protocol, sys.stdin)

    # Run price feed and trading loop concurrently
    await asyncio.gather(
        price_feed(ticker),
        trading_loop(ticker, strike_str, reader)
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nTrader stopped.")