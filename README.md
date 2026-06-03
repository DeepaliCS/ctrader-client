# ctrader-client

A clean, async Python client library for the [cTrader Open API](https://help.ctrader.com/open-api/).

Built with Twisted and Protobuf over TCP/TLS. Pip installable. Used as the foundation of the [trading-platform](https://github.com/DeepaliCS/trading-platform) ecosystem.

---

## Features

- Application + account authentication (OAuth2 + Protobuf auth flow)
- Real-time spot price streaming (`ProtoOASubscribeSpotsReq`)
- Historical trade (deal) fetching with automatic pagination
- OHLCV trendbar fetching across all timeframes
- Symbol list resolution
- Heartbeat handling to keep connections alive
- Rate limiting: 5 req/s historical, 50 req/s live
- Clean dataclass models: `Trade`, `SpotPrice`, `Trendbar`, `AccountInfo`
- 16 tests, 100% passing

---

## Stack

| Layer | Technology |
|---|---|
| Protocol | Protobuf over TCP/TLS |
| Async | Twisted (deferreds) |
| Auth | OAuth2 (Spotware Connect) |
| Models | Python dataclasses |
| Tests | pytest + pytest-twisted |
| Lint | ruff |
| CI | GitHub Actions |

---

## Installation

```bash
pip install ctrader-client
```

Or install from source:

```bash
git clone https://github.com/DeepaliCS/ctrader-client
cd ctrader-client
pip install -e .
```

---

## Quick Start

Create a `.env` file:

```env
CTRADER_CLIENT_ID=your_client_id
CTRADER_CLIENT_SECRET=your_client_secret
CTRADER_ACCESS_TOKEN=your_access_token
CTRADER_ACCOUNT_ID=your_account_id
```

Connect and stream live prices:

```python
from ctrader import CTraderClient
from twisted.internet import reactor

def on_ready(client):
    streamer = client.get_streamer()
    streamer.set_symbol_map({1: "XAUUSD"})
    streamer.subscribe([1], on_price=lambda spot: print(f"{spot.symbol_name} bid={spot.bid} ask={spot.ask}"))

client = CTraderClient.from_env(live=False)
client.connect(on_ready=on_ready)
reactor.run()
```

Fetch historical trades:

```python
from datetime import datetime, timezone
from ctrader import CTraderClient
from twisted.internet import reactor

def on_ready(client):
    client.fetch_trades(
        from_dt=datetime(2024, 1, 1, tzinfo=timezone.utc),
        to_dt=datetime(2024, 12, 31, tzinfo=timezone.utc),
        on_trades=lambda trades: print(f"Fetched {len(trades)} trades"),
    )

client = CTraderClient.from_env(live=False)
client.connect(on_ready=on_ready)
reactor.run()
```

---

## OAuth2 Flow

```python
from ctrader import CTraderAuth

auth = CTraderAuth(
    client_id="your_client_id",
    client_secret="your_client_secret",
    redirect_uri="http://localhost",
)

# Step 1 — visit this URL in your browser
print(auth.get_auth_url())

# Step 2 — paste the code from the redirect URL
tokens = auth.exchange_code("code_from_redirect")
print(tokens["access_token"])
```

---

## Running Tests

```bash
pytest tests/ -v
```

---

## Project Structure

```
ctrader-client/
├── ctrader/
│   ├── __init__.py      ← public API
│   ├── client.py        ← main async client
│   ├── auth.py          ← OAuth2 flow
│   ├── streaming.py     ← real-time spot streaming
│   └── models.py        ← dataclasses: Trade, SpotPrice, Trendbar, AccountInfo
├── tests/
│   └── test_client.py   ← 16 tests
├── .github/workflows/
│   └── test.yml         ← GitHub Actions CI
├── pyproject.toml
├── requirements.txt
└── README.md
```

---

## Part of the Trading Platform Ecosystem

| Repo | Role |
|---|---|
| **ctrader-client** | This library — cTrader API foundation |
| [trading-analytics](https://github.com/DeepaliCS/trading-analytics) | pandas ETL pipeline + FastAPI |
| [trading-dashboard](https://github.com/DeepaliCS/trading-dashboard) | Django SaaS dashboard |
| [ai-journal](https://github.com/DeepaliCS/ai-journal) | AI trade journaling (RAG + Claude API) |

---

## Author

Senior Python developer specialising in Django, FastAPI, AWS and trading systems.
[GitHub](https://github.com/DeepaliCS)
