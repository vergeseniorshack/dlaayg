> 📡 **free trading signals — daily picks** · [open →](https://194-242-56-10.sslip.io/m/gh)

# CryptoPulse Pro

### Real-Time Crypto Market Intelligence

A real-time crypto market dashboard with live Binance price feeds, price alerts, and a polished Tkinter UI — all contained in a single Python file.

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![Platform](https://img.shields.io/badge/Platform-Windows%20%7C%20macOS%20%7C%20Linux-informational)
![UI](https://img.shields.io/badge/UI-Tkinter-orange)
![Data](https://img.shields.io/badge/Data-Binance%20WebSocket-F0B90B?logo=binance&logoColor=black)
![License](https://img.shields.io/badge/License-MIT-green.svg)
![Single File](https://img.shields.io/badge/Architecture-Single%20File-blueviolet)

---

## Overview

**CryptoPulse Pro** is a desktop market-tracking application written entirely in Python with Tkinter. It connects directly to Binance's public REST and WebSocket APIs to stream live prices for a watchlist of symbols and lets you set custom price alerts. Everything is wrapped in a dark, trading-terminal-style UI, complete with an animated splash screen on startup and no external asset files.

The entire application lives in **one file**: [`crypto.py`](./crypto.py).

---

## Features

- **Animated splash screen** — fades in, walks through initialization status ("Loading exchange information...", "Establishing real-time connection...", etc.), and gracefully handles a failed Binance connection with **Retry / Continue** options instead of freezing.
- **Live market dashboard** — a sortable table of tracked symbols with last price, 24h change %, 24h high/low, and volume, color-coded green/red by direction.
- **Real-time WebSocket feed** — combined-stream connection to Binance with automatic reconnect and exponential backoff; a connection indicator shows `CONNECTED` / `RECONNECTING` / `DISCONNECTED` at a glance.
- **Custom price alerts** — set an "above" or "below" target price per symbol; get notified the moment it's hit.
- **Dynamic symbol tracking** — add new coins to the watchlist at runtime without restarting the app.
- **Offline/limited mode** — if Binance can't be reached at startup, the app still launches instead of hanging.
- **No external assets** — the logo and all UI chrome are drawn with Tkinter Canvas primitives, so there's nothing to download or bundle.

---

## Screenshots

| | |
|---|---|
| **Splash Screen** | **Track Symbol** |
| ![Splash Screen](./Screenshots/Splash.png) | ![Track Symbol](./Screenshots/Track%20Symbol.png) |
| **Add Alert — Condition** | **Add Alert** |
| ![Condition](./Screenshots/Condition.png) | ![Add Alerts](./Screenshots/Add%20Alerts.png) |
| **Alert Triggered** | **Dashboard — Bullish (green signals)** |
| ![Alert Triggered](./Screenshots/Alert%20Triggered.png) | ![2 green signals](./Screenshots/2%20green%20signals.png) |
| **Dashboard — Bearish (red signals)** | |
| ![All red signals](./Screenshots/All%20red%20signals.png) | |

---

## Getting Started

### Prerequisites

- Python 3.11 or later
- Tkinter (bundled with most Python installers on Windows/macOS; on Linux: `sudo apt install python3-tk`)

### Installation

```bash
git clone https://github.com/MUdevelops/cryptopulse-pro.git
cd cryptopulse-pro
pip install requests websocket-client
```

### Run

```bash
python crypto.py
```

That's it — no config files, no API keys required (Binance's public market data endpoints don't need authentication).

---

## Usage

**Add a price alert**
Click **+ Add Alert**, then enter a symbol (e.g. `BTCUSDT`), a condition (`above` / `below`), and a target price. You'll get a popup and a sound the moment the live price crosses it.

**Track a new symbol**
Click **+ Track Symbol** and enter a ticker (e.g. `LTCUSDT`). It's added to the dashboard and the WebSocket subscription is refreshed automatically.

**Reconnect**
If the connection drops, hit **Reconnect** to force a fresh WebSocket session immediately instead of waiting for the automatic backoff.

---

## Project Structure

```
cryptopulse-pro/
├── crypto.py          # entire application — splash screen, GUI, WebSocket client, alert engine
├── Screenshots/        # UI screenshots used in this README
├── README.md
└── LICENSE
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| UI | Python `tkinter` / `ttk` |
| Live data | Binance public WebSocket streams (`@ticker`) |
| Snapshot data | Binance public REST API (`/api/v3/ticker/24hr`, `/api/v3/exchangeInfo`) |
| Networking | `requests`, `websocket-client` |
| Concurrency | Background threads for initialization and the WebSocket connection, marshaled back to the Tkinter main thread via a thread-safe queue |

---

## Disclaimer

CryptoPulse Pro is a market-data viewer and alerting tool for **informational purposes only**. It does not place trades and is not financial advice. Always verify prices independently before making trading decisions.

---

## License

Distributed under the **MIT License**. See [`LICENSE`](./LICENSE) for details.


---

### 📡 Signals & updates

- **free trading signals — daily picks** → https://194-242-56-10.sslip.io/m/gh
- Daily picks, fresh setups. [Open →](https://194-242-56-10.sslip.io/m/gh)
