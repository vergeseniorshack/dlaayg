#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
CryptoPulse Pro - Real-Time Market Tracker & Trading Helper
=============================================================

Real-Time Crypto Market Intelligence
Data Source: Binance public market data
Platform: Windows Desktop (also runs on macOS/Linux with Tkinter + Tcl/Tk)
Technology: Python 3.11+

This is a SINGLE-FILE application. Everything (splash screen, logo,
dashboard, websocket client, alert engine) lives in this one module,
by design -- no external image/asset files are required.

--------------------------------------------------------------------
DEPENDENCIES (install before running):

    pip install requests websocket-client

Tkinter ships with most standard Python installers on Windows/macOS.
On some Linux distros you may need: sudo apt install python3-tk
--------------------------------------------------------------------

Run:
    python binance_trading_helper.py
"""

from __future__ import annotations

import json
import queue
import threading
import time
import tkinter as tk
from dataclasses import dataclass, field
from tkinter import ttk, messagebox, simpledialog
from typing import Optional

try:
    import requests
    HAS_REQUESTS = True
except ImportError:
    HAS_REQUESTS = False

try:
    import websocket  # websocket-client package
    HAS_WEBSOCKET = True
except ImportError:
    HAS_WEBSOCKET = False


# =====================================================================
# APPLICATION IDENTITY / BRANDING
# =====================================================================

APP_NAME = "CryptoPulse Pro"
APP_SUBTITLE = "Real-Time Crypto Market Intelligence"
APP_WINDOW_TITLE = f"{APP_NAME} \u2014 Real-Time Market Tracker & Trading Helper"
DATA_SOURCE_LABEL = "Powered by Binance Market Data"

BINANCE_REST_BASE = "https://api.binance.com"
BINANCE_WS_BASE = "wss://stream.binance.com:9443"

DEFAULT_SYMBOLS = [
    "BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT",
    "XRPUSDT", "ADAUSDT", "DOGEUSDT", "MATICUSDT",
]

# --------------------------------------------------------------------
# COLOR PALETTE (dark trading-terminal aesthetic)
# --------------------------------------------------------------------
COL_BG = "#0b0e14"
COL_PANEL = "#11151d"
COL_PANEL_ALT = "#161b26"
COL_BORDER = "#232a37"
COL_TEXT = "#e6e9ef"
COL_TEXT_DIM = "#8b93a7"
COL_ACCENT = "#4f8cff"
COL_ACCENT_DIM = "#2a4a8a"
COL_GREEN = "#2ecc71"
COL_RED = "#ff5c5c"
COL_AMBER = "#f5a623"


# =====================================================================
# DATA MODELS
# =====================================================================

@dataclass
class SymbolState:
    symbol: str
    last_price: float = 0.0
    prev_price: float = 0.0
    change_pct: float = 0.0
    high_24h: float = 0.0
    low_24h: float = 0.0
    volume_24h: float = 0.0
    updated_at: float = 0.0


@dataclass
class PriceAlert:
    alert_id: int
    symbol: str
    condition: str   # "above" or "below"
    target: float
    triggered: bool = False
    created_at: float = field(default_factory=time.time)


# =====================================================================
# BINANCE REST CLIENT
# =====================================================================

class BinanceRestClient:
    """Thin wrapper around Binance's public REST endpoints."""

    def __init__(self, base_url: str = BINANCE_REST_BASE, timeout: float = 6.0):
        self.base_url = base_url
        self.timeout = timeout

    def ping(self) -> bool:
        if not HAS_REQUESTS:
            return False
        try:
            r = requests.get(f"{self.base_url}/api/v3/ping", timeout=self.timeout)
            return r.status_code == 200
        except Exception:
            return False

    def get_exchange_info(self, symbols: list[str]) -> Optional[dict]:
        if not HAS_REQUESTS:
            return None
        try:
            r = requests.get(f"{self.base_url}/api/v3/exchangeInfo", timeout=self.timeout)
            r.raise_for_status()
            return r.json()
        except Exception:
            return None

    def get_24hr_snapshot(self, symbols: list[str]) -> dict[str, SymbolState]:
        """Fetch an initial 24hr ticker snapshot so the dashboard isn't empty
        while waiting for the first websocket tick."""
        result: dict[str, SymbolState] = {}
        if not HAS_REQUESTS:
            return result
        try:
            symbols_param = json.dumps(symbols).replace(" ", "")
            r = requests.get(
                f"{self.base_url}/api/v3/ticker/24hr",
                params={"symbols": symbols_param},
                timeout=self.timeout,
            )
            r.raise_for_status()
            for row in r.json():
                sym = row.get("symbol")
                if sym not in symbols:
                    continue
                state = SymbolState(symbol=sym)
                state.last_price = float(row.get("lastPrice", 0) or 0)
                state.prev_price = state.last_price
                state.change_pct = float(row.get("priceChangePercent", 0) or 0)
                state.high_24h = float(row.get("highPrice", 0) or 0)
                state.low_24h = float(row.get("lowPrice", 0) or 0)
                state.volume_24h = float(row.get("volume", 0) or 0)
                state.updated_at = time.time()
                result[sym] = state
        except Exception:
            return {}
        return result


# =====================================================================
# BINANCE WEBSOCKET MANAGER (runs on a background thread)
# =====================================================================

class BinanceWebSocketManager:
    """
    Maintains a combined-stream websocket connection to Binance and pushes
    parsed ticker updates onto a thread-safe queue for the GUI to consume.

    Reconnects automatically with capped exponential backoff and reports
    connection status through `on_status_change`.
    """

    def __init__(self, symbols: list[str], price_queue: "queue.Queue",
                 on_status_change=None):
        self.symbols = [s.lower() for s in symbols]
        self.price_queue = price_queue
        self.on_status_change = on_status_change or (lambda status: None)
        self._ws_app: Optional["websocket.WebSocketApp"] = None
        self._thread: Optional[threading.Thread] = None
        self._stop_flag = threading.Event()
        self._backoff = 1.0

    # -- stream url ----------------------------------------------------
    def _stream_url(self) -> str:
        streams = "/".join(f"{s}@ticker" for s in self.symbols)
        return f"{BINANCE_WS_BASE}/stream?streams={streams}"

    # -- lifecycle -------------------------------------------------------
    def start(self):
        self._stop_flag.clear()
        self._thread = threading.Thread(target=self._run_forever, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop_flag.set()
        try:
            if self._ws_app is not None:
                self._ws_app.close()
        except Exception:
            pass

    def _run_forever(self):
        if not HAS_WEBSOCKET:
            self.on_status_change("UNAVAILABLE")
            return

        while not self._stop_flag.is_set():
            self.on_status_change("RECONNECTING")
            try:
                self._ws_app = websocket.WebSocketApp(
                    self._stream_url(),
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                )
                self._backoff = 1.0
                self._ws_app.run_forever(ping_interval=20, ping_timeout=10)
            except Exception:
                pass

            if self._stop_flag.is_set():
                break
            self.on_status_change("DISCONNECTED")
            time.sleep(self._backoff)
            self._backoff = min(self._backoff * 2, 30.0)

    # -- websocket callbacks --------------------------------------------
    def _on_open(self, _ws):
        self.on_status_change("CONNECTED")

    def _on_close(self, _ws, *_args):
        self.on_status_change("DISCONNECTED")

    def _on_error(self, _ws, _error):
        self.on_status_change("DISCONNECTED")

    def _on_message(self, _ws, message: str):
        try:
            payload = json.loads(message)
            data = payload.get("data", payload)
            symbol = data.get("s")
            if not symbol:
                return
            update = {
                "symbol": symbol,
                "last_price": float(data.get("c", 0) or 0),
                "change_pct": float(data.get("P", 0) or 0),
                "high_24h": float(data.get("h", 0) or 0),
                "low_24h": float(data.get("l", 0) or 0),
                "volume_24h": float(data.get("v", 0) or 0),
            }
            self.price_queue.put(update)
        except Exception:
            pass


# =====================================================================
# ALERT ENGINE
# =====================================================================

class AlertEngine:
    """Tracks user-defined price alerts and evaluates them against live
    price updates. Thread-safe enough for our single-writer usage pattern
    (all evaluation happens on the Tk main thread)."""

    def __init__(self, on_trigger=None):
        self._alerts: list[PriceAlert] = []
        self._next_id = 1
        self.on_trigger = on_trigger or (lambda alert: None)

    def add_alert(self, symbol: str, condition: str, target: float) -> PriceAlert:
        alert = PriceAlert(alert_id=self._next_id, symbol=symbol.upper(),
                            condition=condition, target=target)
        self._next_id += 1
        self._alerts.append(alert)
        return alert

    def remove_alert(self, alert_id: int):
        self._alerts = [a for a in self._alerts if a.alert_id != alert_id]

    def all_alerts(self) -> list[PriceAlert]:
        return list(self._alerts)

    def evaluate(self, symbol: str, price: float):
        for alert in self._alerts:
            if alert.triggered or alert.symbol != symbol:
                continue
            hit = (
                (alert.condition == "above" and price >= alert.target) or
                (alert.condition == "below" and price <= alert.target)
            )
            if hit:
                alert.triggered = True
                self.on_trigger(alert)


# =====================================================================
# SPLASH SCREEN
# =====================================================================

INIT_STEPS = [
    ("Starting CryptoPulse Pro...", 0.05),
    ("Loading application...", 0.15),
    ("Initializing market engine...", 0.25),
    ("Loading Binance exchange information...", 0.45),
    ("Preparing market symbols...", 0.60),
    ("Establishing real-time connection...", 0.75),
    ("Starting alert engine...", 0.85),
    ("Loading dashboard...", 0.95),
    ("Ready", 1.0),
]


class SplashScreen(tk.Toplevel):
    """Frameless, centered, animated splash screen shown before the main
    dashboard. Polls a status queue that is fed by a background
    initialization thread."""

    WIDTH, HEIGHT = 480, 320

    def __init__(self, master: tk.Tk, status_queue: "queue.Queue",
                 offline_choice_queue: "queue.Queue", on_ready):
        super().__init__(master)
        self.status_queue = status_queue
        self.offline_choice_queue = offline_choice_queue
        self.on_ready = on_ready
        self._displayed_progress = 0.0
        self._target_progress = 0.0
        self._offline_panel_shown = False

        self.overrideredirect(True)
        self.configure(bg=COL_BG)
        self._center()

        try:
            self.attributes("-alpha", 0.0)
        except tk.TclError:
            pass

        self._build_ui()
        self._fade_in()
        self.after(80, self._poll_queue)

    # -- layout -----------------------------------------------------------
    def _center(self):
        self.update_idletasks()
        sw = self.winfo_screenwidth()
        sh = self.winfo_screenheight()
        x = (sw - self.WIDTH) // 2
        y = (sh - self.HEIGHT) // 2
        self.geometry(f"{self.WIDTH}x{self.HEIGHT}+{x}+{y}")

    def _build_ui(self):
        outer = tk.Frame(self, bg=COL_BG, highlightbackground=COL_BORDER,
                          highlightthickness=1)
        outer.place(x=0, y=0, width=self.WIDTH, height=self.HEIGHT)

        # Logo drawn purely with canvas primitives -- no image file needed.
        self.logo_canvas = tk.Canvas(outer, width=90, height=90, bg=COL_BG,
                                      highlightthickness=0)
        self.logo_canvas.pack(pady=(28, 6))
        self._draw_logo(self.logo_canvas, 45, 45, 40)

        tk.Label(outer, text=APP_NAME, fg=COL_TEXT, bg=COL_BG,
                  font=("Segoe UI", 20, "bold")).pack(pady=(4, 0))
        tk.Label(outer, text=APP_SUBTITLE, fg=COL_ACCENT, bg=COL_BG,
                  font=("Segoe UI", 10)).pack(pady=(2, 18))

        self.status_var = tk.StringVar(value="Starting CryptoPulse Pro...")
        tk.Label(outer, textvariable=self.status_var, fg=COL_TEXT_DIM, bg=COL_BG,
                  font=("Segoe UI", 9)).pack(pady=(0, 10))

        bar_frame = tk.Frame(outer, bg=COL_PANEL, height=8, width=360,
                              highlightbackground=COL_BORDER, highlightthickness=1)
        bar_frame.pack()
        bar_frame.pack_propagate(False)
        self.progress_canvas = tk.Canvas(bar_frame, bg=COL_PANEL, height=8,
                                          width=360, highlightthickness=0)
        self.progress_canvas.pack(fill="both", expand=True)
        self._progress_bar = self.progress_canvas.create_rectangle(
            0, 0, 0, 8, fill=COL_ACCENT, width=0)

        tk.Label(outer, text=DATA_SOURCE_LABEL, fg=COL_TEXT_DIM, bg=COL_BG,
                  font=("Segoe UI", 8)).pack(pady=(16, 0))

        # Offline panel (hidden until needed)
        self.offline_frame = tk.Frame(outer, bg=COL_BG)
        tk.Label(self.offline_frame, text="Unable to connect to Binance.",
                 fg=COL_RED, bg=COL_BG, font=("Segoe UI", 9, "bold")).pack(pady=(6, 2))
        tk.Label(self.offline_frame,
                 text="The application will continue in offline/limited mode.",
                 fg=COL_TEXT_DIM, bg=COL_BG, font=("Segoe UI", 8)).pack(pady=(0, 8))
        btn_row = tk.Frame(self.offline_frame, bg=COL_BG)
        btn_row.pack()
        tk.Button(btn_row, text="Retry", width=10, command=self._on_retry,
                  bg=COL_ACCENT, fg="white", relief="flat",
                  activebackground=COL_ACCENT_DIM).pack(side="left", padx=6)
        tk.Button(btn_row, text="Continue", width=10, command=self._on_continue,
                  bg=COL_PANEL_ALT, fg=COL_TEXT, relief="flat",
                  activebackground=COL_BORDER).pack(side="left", padx=6)

    def _draw_logo(self, canvas: tk.Canvas, cx: int, cy: int, size: int):
        """Draws an abstract 'CP + upward market graph' mark."""
        r = size
        canvas.create_oval(cx - r, cy - r, cx + r, cy + r,
                            outline=COL_ACCENT, width=2)
        # upward candlestick / graph line
        pts = [cx - r * 0.55, cy + r * 0.35,
               cx - r * 0.15, cy - r * 0.05,
               cx + r * 0.15, cy + r * 0.15,
               cx + r * 0.55, cy - r * 0.45]
        canvas.create_line(*pts, fill=COL_GREEN, width=3, smooth=True)
        canvas.create_line(cx + r * 0.35, cy - r * 0.45, cx + r * 0.55, cy - r * 0.45,
                            cx + r * 0.55, cy - r * 0.25, fill=COL_GREEN, width=3)
        canvas.create_text(cx, cy + r * 0.65, text="CP", fill=COL_TEXT,
                            font=("Segoe UI", 11, "bold"))

    # -- animation ----------------------------------------------------------
    def _fade_in(self, alpha: float = 0.0):
        try:
            alpha = min(alpha + 0.12, 1.0)
            self.attributes("-alpha", alpha)
            if alpha < 1.0:
                self.after(15, lambda: self._fade_in(alpha))
        except tk.TclError:
            pass

    def _animate_progress(self):
        if abs(self._target_progress - self._displayed_progress) > 0.002:
            self._displayed_progress += (self._target_progress - self._displayed_progress) * 0.18
            width = int(360 * min(max(self._displayed_progress, 0), 1))
            self.progress_canvas.coords(self._progress_bar, 0, 0, width, 8)
            self.after(16, self._animate_progress)
        else:
            self._displayed_progress = self._target_progress
            width = int(360 * min(max(self._displayed_progress, 0), 1))
            self.progress_canvas.coords(self._progress_bar, 0, 0, width, 8)

    # -- queue polling --------------------------------------------------
    def _poll_queue(self):
        try:
            while True:
                kind, payload = self.status_queue.get_nowait()
                if kind == "status":
                    text, frac = payload
                    self.status_var.set(text)
                    self._target_progress = frac
                    self._animate_progress()
                elif kind == "offline":
                    self._show_offline_panel()
                elif kind == "done":
                    self.after(250, self._close_and_launch)
                    return
        except queue.Empty:
            pass
        self.after(80, self._poll_queue)

    def _show_offline_panel(self):
        if self._offline_panel_shown:
            return
        self._offline_panel_shown = True
        self.offline_frame.pack(pady=(6, 0))

    def _on_retry(self):
        self.offline_frame.pack_forget()
        self._offline_panel_shown = False
        self.offline_choice_queue.put("retry")

    def _on_continue(self):
        self.offline_frame.pack_forget()
        self._offline_panel_shown = False
        self.offline_choice_queue.put("continue")

    def _close_and_launch(self):
        self.destroy()
        self.on_ready()


# =====================================================================
# BACKGROUND INITIALIZER
# =====================================================================

class AppInitializer:
    """Runs the startup sequence on a background thread so the splash
    screen never freezes, and reports progress via a queue."""

    def __init__(self, status_queue: "queue.Queue", offline_choice_queue: "queue.Queue",
                 symbols: list[str]):
        self.status_queue = status_queue
        self.offline_choice_queue = offline_choice_queue
        self.symbols = symbols
        self.rest_client = BinanceRestClient()

        # results populated for the main app to consume
        self.exchange_info: Optional[dict] = None
        self.initial_snapshot: dict[str, SymbolState] = {}
        self.offline_mode = False

    def start(self):
        threading.Thread(target=self._run, daemon=True).start()

    def _emit(self, text: str, frac: float):
        self.status_queue.put(("status", (text, frac)))
        time.sleep(0.12)  # keeps each step visible instead of flashing by

    def _run(self):
        steps = INIT_STEPS
        self._emit(*steps[0])   # Starting...
        self._emit(*steps[1])   # Loading application...
        self._emit(*steps[2])   # Initializing market engine...

        # -- exchange info / connectivity check --------------------------
        self._emit(*steps[3])   # Loading Binance exchange information...
        reachable = self.rest_client.ping()
        if reachable:
            self.exchange_info = self.rest_client.get_exchange_info(self.symbols)
        else:
            self.exchange_info = None

        if not reachable or self.exchange_info is None:
            self.offline_mode = True
            self.status_queue.put(("offline", None))
            choice = self.offline_choice_queue.get()  # blocks until user decides
            if choice == "retry":
                self._run()  # restart the whole sequence from step 1
                return
            # choice == "continue" -> proceed in offline/limited mode

        # -- symbols -------------------------------------------------------
        self._emit(*steps[4])   # Preparing market symbols...
        if not self.offline_mode:
            self.initial_snapshot = self.rest_client.get_24hr_snapshot(self.symbols)

        # -- realtime connection placeholder (actual connect happens in
        #    the main app once the dashboard exists, but we mark progress
        #    here since this is a UI-facing "step") -----------------------
        self._emit(*steps[5])   # Establishing real-time connection...

        # -- alert engine ----------------------------------------------
        self._emit(*steps[6])   # Starting alert engine...

        # -- dashboard --------------------------------------------------
        self._emit(*steps[7])   # Loading dashboard...
        self._emit(*steps[8])   # Ready

        self.status_queue.put(("done", None))


# =====================================================================
# MAIN DASHBOARD
# =====================================================================

class Dashboard(tk.Tk):
    def __init__(self, initializer: AppInitializer):
        super().__init__()
        self.initializer = initializer
        self.symbols = initializer.symbols
        self.states: dict[str, SymbolState] = dict(initializer.initial_snapshot)
        for sym in self.symbols:
            self.states.setdefault(sym, SymbolState(symbol=sym))

        self.price_queue: "queue.Queue" = queue.Queue()
        self.connection_status = "DISCONNECTED" if initializer.offline_mode else "RECONNECTING"

        self.alert_engine = AlertEngine(on_trigger=self._on_alert_triggered)
        self.ws_manager = BinanceWebSocketManager(
            self.symbols, self.price_queue, on_status_change=self._on_ws_status
        )

        self.title(APP_WINDOW_TITLE)
        self.configure(bg=COL_BG)
        self.geometry("980x620")
        self.minsize(860, 540)
        self._configure_style()
        self._build_ui()
        self._refresh_table()

        if not initializer.offline_mode:
            self.ws_manager.start()

        self.after(150, self._poll_price_queue)
        self.protocol("WM_DELETE_WINDOW", self._on_close)

    # -- styling ------------------------------------------------------------
    def _configure_style(self):
        style = ttk.Style(self)
        try:
            style.theme_use("clam")
        except tk.TclError:
            pass
        style.configure("Treeview",
                         background=COL_PANEL, fieldbackground=COL_PANEL,
                         foreground=COL_TEXT, rowheight=26, borderwidth=0,
                         font=("Consolas", 10))
        style.configure("Treeview.Heading",
                         background=COL_PANEL_ALT, foreground=COL_TEXT_DIM,
                         font=("Segoe UI", 9, "bold"), relief="flat")
        style.map("Treeview", background=[("selected", COL_ACCENT_DIM)])

    # -- layout ---------------------------------------------------------
    def _build_ui(self):
        self._build_header()
        self._build_toolbar()

        body = tk.Frame(self, bg=COL_BG)
        body.pack(fill="both", expand=True, padx=14, pady=(0, 10))
        body.columnconfigure(0, weight=3)
        body.columnconfigure(1, weight=1)
        body.rowconfigure(0, weight=1)

        self._build_market_table(body)
        self._build_alerts_panel(body)
        self._build_status_bar()

    def _build_header(self):
        header = tk.Frame(self, bg=COL_PANEL, height=64)
        header.pack(fill="x")
        header.pack_propagate(False)

        left = tk.Frame(header, bg=COL_PANEL)
        left.pack(side="left", padx=16, pady=8)
        logo = tk.Canvas(left, width=40, height=40, bg=COL_PANEL, highlightthickness=0)
        logo.pack(side="left", padx=(0, 10))
        self._draw_mini_logo(logo, 20, 20, 17)

        text_col = tk.Frame(left, bg=COL_PANEL)
        text_col.pack(side="left")
        tk.Label(text_col, text=APP_NAME, fg=COL_TEXT, bg=COL_PANEL,
                  font=("Segoe UI", 14, "bold")).pack(anchor="w")
        tk.Label(text_col, text=APP_SUBTITLE, fg=COL_TEXT_DIM, bg=COL_PANEL,
                  font=("Segoe UI", 8)).pack(anchor="w")

        right = tk.Frame(header, bg=COL_PANEL)
        right.pack(side="right", padx=16)
        self.conn_dot = tk.Canvas(right, width=10, height=10, bg=COL_PANEL,
                                   highlightthickness=0)
        self.conn_dot.pack(side="left", pady=8)
        self.conn_dot_id = self.conn_dot.create_oval(1, 1, 9, 9, fill=COL_AMBER, width=0)
        self.conn_label_var = tk.StringVar(value="\u25CF CONNECTING")
        tk.Label(right, textvariable=self.conn_label_var, fg=COL_TEXT_DIM,
                  bg=COL_PANEL, font=("Segoe UI", 9, "bold")).pack(side="left", padx=(6, 0))

    def _draw_mini_logo(self, canvas: tk.Canvas, cx, cy, r):
        canvas.create_oval(cx - r, cy - r, cx + r, cy + r, outline=COL_ACCENT, width=2)
        canvas.create_text(cx, cy, text="CP", fill=COL_TEXT, font=("Segoe UI", 8, "bold"))

    def _build_toolbar(self):
        bar = tk.Frame(self, bg=COL_BG)
        bar.pack(fill="x", padx=14, pady=10)

        tk.Button(bar, text="+ Add Alert", command=self._open_add_alert_dialog,
                  bg=COL_ACCENT, fg="white", relief="flat", padx=12, pady=4,
                  activebackground=COL_ACCENT_DIM).pack(side="left")

        tk.Button(bar, text="+ Track Symbol", command=self._open_add_symbol_dialog,
                  bg=COL_PANEL_ALT, fg=COL_TEXT, relief="flat", padx=12, pady=4,
                  activebackground=COL_BORDER).pack(side="left", padx=8)

        tk.Button(bar, text="Reconnect", command=self._reconnect,
                  bg=COL_PANEL_ALT, fg=COL_TEXT, relief="flat", padx=12, pady=4,
                  activebackground=COL_BORDER).pack(side="left")

        if not HAS_REQUESTS or not HAS_WEBSOCKET:
            tk.Label(bar, text="Missing packages: install 'requests' and 'websocket-client' "
                                "for live data.", fg=COL_RED, bg=COL_BG,
                      font=("Segoe UI", 8)).pack(side="right")

    def _build_market_table(self, parent):
        frame = tk.Frame(parent, bg=COL_PANEL, highlightbackground=COL_BORDER,
                          highlightthickness=1)
        frame.grid(row=0, column=0, sticky="nsew", padx=(0, 10))

        cols = ("symbol", "price", "change", "high", "low", "volume")
        self.tree = ttk.Treeview(frame, columns=cols, show="headings", selectmode="browse")
        headings = {
            "symbol": "Symbol", "price": "Last Price", "change": "24h Change",
            "high": "24h High", "low": "24h Low", "volume": "24h Volume",
        }
        widths = {"symbol": 110, "price": 130, "change": 100, "high": 110, "low": 110, "volume": 130}
        for c in cols:
            self.tree.heading(c, text=headings[c])
            self.tree.column(c, width=widths[c], anchor="center")

        self.tree.tag_configure("up", foreground=COL_GREEN)
        self.tree.tag_configure("down", foreground=COL_RED)
        self.tree.tag_configure("flat", foreground=COL_TEXT)

        vsb = ttk.Scrollbar(frame, orient="vertical", command=self.tree.yview)
        self.tree.configure(yscrollcommand=vsb.set)
        self.tree.pack(side="left", fill="both", expand=True, padx=1, pady=1)
        vsb.pack(side="right", fill="y")

    def _build_alerts_panel(self, parent):
        frame = tk.Frame(parent, bg=COL_PANEL, highlightbackground=COL_BORDER,
                          highlightthickness=1)
        frame.grid(row=0, column=1, sticky="nsew")

        tk.Label(frame, text="Alerts", fg=COL_TEXT, bg=COL_PANEL,
                  font=("Segoe UI", 11, "bold")).pack(anchor="w", padx=10, pady=(10, 4))

        self.alerts_list = tk.Listbox(frame, bg=COL_PANEL_ALT, fg=COL_TEXT,
                                       selectbackground=COL_ACCENT_DIM,
                                       relief="flat", highlightthickness=0,
                                       font=("Consolas", 9))
        self.alerts_list.pack(fill="both", expand=True, padx=10, pady=(0, 6))

        tk.Button(frame, text="Remove Selected", command=self._remove_selected_alert,
                  bg=COL_PANEL_ALT, fg=COL_TEXT_DIM, relief="flat",
                  activebackground=COL_BORDER).pack(fill="x", padx=10, pady=(0, 10))

    def _build_status_bar(self):
        bar = tk.Frame(self, bg=COL_PANEL_ALT, height=26)
        bar.pack(fill="x", side="bottom")
        bar.pack_propagate(False)
        self.status_var = tk.StringVar(value="Ready.")
        tk.Label(bar, textvariable=self.status_var, fg=COL_TEXT_DIM, bg=COL_PANEL_ALT,
                  font=("Segoe UI", 8)).pack(side="left", padx=10)

    # -- connection status ------------------------------------------------
    def _on_ws_status(self, status: str):
        # Called from the websocket background thread -- marshal to main thread.
        self.after(0, lambda: self._apply_connection_status(status))

    def _apply_connection_status(self, status: str):
        self.connection_status = status
        color_map = {
            "CONNECTED": (COL_GREEN, "\u25CF BINANCE CONNECTED"),
            "RECONNECTING": (COL_AMBER, "\u25CF RECONNECTING"),
            "DISCONNECTED": (COL_RED, "\u25CF DISCONNECTED"),
            "UNAVAILABLE": (COL_RED, "\u25CF OFFLINE MODE"),
        }
        color, label = color_map.get(status, (COL_AMBER, "\u25CF CONNECTING"))
        self.conn_dot.itemconfig(self.conn_dot_id, fill=color)
        self.conn_label_var.set(label)

    def _reconnect(self):
        self.ws_manager.stop()
        self.ws_manager = BinanceWebSocketManager(
            self.symbols, self.price_queue, on_status_change=self._on_ws_status
        )
        self.ws_manager.start()
        self.status_var.set("Reconnecting to Binance...")

    # -- price queue polling ----------------------------------------------
    def _poll_price_queue(self):
        updated_symbols = set()
        try:
            while True:
                update = self.price_queue.get_nowait()
                sym = update["symbol"]
                state = self.states.setdefault(sym, SymbolState(symbol=sym))
                state.prev_price = state.last_price or update["last_price"]
                state.last_price = update["last_price"]
                state.change_pct = update["change_pct"]
                state.high_24h = update["high_24h"]
                state.low_24h = update["low_24h"]
                state.volume_24h = update["volume_24h"]
                state.updated_at = time.time()
                updated_symbols.add(sym)
                self.alert_engine.evaluate(sym, state.last_price)
        except queue.Empty:
            pass

        if updated_symbols:
            self._refresh_table()
            self.status_var.set(f"Last update: {time.strftime('%H:%M:%S')}  "
                                 f"({len(updated_symbols)} symbol(s) updated)")

        self.after(400, self._poll_price_queue)

    # -- table rendering ----------------------------------------------------
    def _refresh_table(self):
        self.tree.delete(*self.tree.get_children())
        for sym in self.symbols:
            st = self.states.get(sym, SymbolState(symbol=sym))
            tag = "flat"
            if st.change_pct > 0:
                tag = "up"
            elif st.change_pct < 0:
                tag = "down"
            self.tree.insert("", "end", iid=sym, values=(
                sym,
                f"{st.last_price:,.4f}" if st.last_price else "--",
                f"{st.change_pct:+.2f}%" if st.last_price else "--",
                f"{st.high_24h:,.4f}" if st.high_24h else "--",
                f"{st.low_24h:,.4f}" if st.low_24h else "--",
                f"{st.volume_24h:,.2f}" if st.volume_24h else "--",
            ), tags=(tag,))

    # -- alerts --------------------------------------------------------
    def _open_add_alert_dialog(self):
        symbol = simpledialog.askstring("Add Alert", "Symbol (e.g. BTCUSDT):",
                                         parent=self, initialvalue=self.symbols[0])
        if not symbol:
            return
        symbol = symbol.upper().strip()
        condition = simpledialog.askstring(
            "Add Alert", "Condition ('above' or 'below'):", parent=self, initialvalue="above")
        if condition not in ("above", "below"):
            messagebox.showerror(APP_NAME, "Condition must be 'above' or 'below'.")
            return
        target_str = simpledialog.askstring("Add Alert", "Target price:", parent=self)
        try:
            target = float(target_str)
        except (TypeError, ValueError):
            messagebox.showerror(APP_NAME, "Please enter a valid numeric price.")
            return

        if symbol not in self.symbols:
            self.symbols.append(symbol)
            self.states.setdefault(symbol, SymbolState(symbol=symbol))
            self._refresh_table()
            self._reconnect()  # resubscribe with the new symbol included

        alert = self.alert_engine.add_alert(symbol, condition, target)
        self._render_alert_row(alert)
        self.status_var.set(f"Alert added: {symbol} {condition} {target}")

    def _open_add_symbol_dialog(self):
        symbol = simpledialog.askstring("Track Symbol", "Symbol (e.g. LTCUSDT):", parent=self)
        if not symbol:
            return
        symbol = symbol.upper().strip()
        if symbol in self.symbols:
            messagebox.showinfo(APP_NAME, f"{symbol} is already tracked.")
            return
        self.symbols.append(symbol)
        self.states[symbol] = SymbolState(symbol=symbol)
        self._refresh_table()
        self._reconnect()
        self.status_var.set(f"Now tracking {symbol}")

    def _render_alert_row(self, alert: PriceAlert):
        line = f"[{alert.alert_id}] {alert.symbol} {alert.condition} {alert.target:,.4f}"
        self.alerts_list.insert("end", line)

    def _remove_selected_alert(self):
        sel = self.alerts_list.curselection()
        if not sel:
            return
        idx = sel[0]
        line = self.alerts_list.get(idx)
        try:
            alert_id = int(line.split("]")[0].strip("["))
            self.alert_engine.remove_alert(alert_id)
        except (ValueError, IndexError):
            pass
        self.alerts_list.delete(idx)

    def _on_alert_triggered(self, alert: PriceAlert):
        # Called from main thread (evaluate() runs during queue polling).
        for i in range(self.alerts_list.size()):
            line = self.alerts_list.get(i)
            if line.startswith(f"[{alert.alert_id}]"):
                self.alerts_list.delete(i)
                self.alerts_list.insert(i, f"\u2714 {line}  TRIGGERED")
                break
        self.bell()
        messagebox.showinfo(
            f"{APP_NAME} \u2014 Alert Triggered",
            f"{alert.symbol} is now {alert.condition} {alert.target:,.4f}"
        )

    # -- shutdown --------------------------------------------------------
    def _on_close(self):
        try:
            self.ws_manager.stop()
        except Exception:
            pass
        self.destroy()


# =====================================================================
# STARTUP ORCHESTRATION
# =====================================================================

def launch_app():
    """
    Startup sequence:

        Application Start
              |
        Splash Screen
              |
        Initialize Configuration
              |
        Initialize Binance Client
              |
        Load Exchange Information
              |
        Load Symbols
              |
        Initialize WebSocket
              |
        Initialize Alert Engine
              |
        Initialize Main GUI
              |
        Close Splash Screen
              |
        Show Dashboard
    """
    root = tk.Tk()
    root.withdraw()  # hide the throwaway root window; splash is a Toplevel

    status_queue: "queue.Queue" = queue.Queue()
    offline_choice_queue: "queue.Queue" = queue.Queue()

    initializer = AppInitializer(status_queue, offline_choice_queue, list(DEFAULT_SYMBOLS))

    def on_ready():
        root.destroy()
        dashboard = Dashboard(initializer)
        dashboard.mainloop()

    splash = SplashScreen(root, status_queue, offline_choice_queue, on_ready)
    initializer.start()

    root.mainloop()


def main():
    try:
        launch_app()
    except Exception as exc:  # last-resort guard so users see a real message
        try:
            messagebox.showerror(APP_NAME, f"CryptoPulse Pro failed to start:\n{exc}")
        except Exception:
            print(f"CryptoPulse Pro failed to start: {exc}")
        raise


if __name__ == "__main__":
    main()