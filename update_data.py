import io
import json
import os
import time
from datetime import datetime, timedelta, timezone
import pandas as pd
import requests

IST = timezone(timedelta(hours=5, minutes=30))
DATA_DIR = "data"
HISTORY_FILE = os.path.join(DATA_DIR, "history.json")
SYMBOLS_CACHE_FILE = os.path.join(DATA_DIR, "symbols_cache.json")
OUTPUT_FILE = os.path.join(DATA_DIR, "market_data.json")
THEMES_FILE = "themes.csv"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "*/*",
}


def load_history():
    if os.path.exists(HISTORY_FILE):
        with open(HISTORY_FILE, "r") as f:
            return json.load(f)
    return {}


def save_history(history):
    os.makedirs(DATA_DIR, exist_ok=True)
    # Keep last 140 trading days (~6.5 months)
    sorted_dates = sorted(history.keys())[-140:]
    trimmed = {d: history[d] for d in sorted_dates}
    with open(HISTORY_FILE, "w") as f:
        json.dump(trimmed, f)
    return trimmed


def load_cached_symbols():
    if os.path.exists(SYMBOLS_CACHE_FILE):
        with open(SYMBOLS_CACHE_FILE, "r") as f:
            return set(json.load(f))
    return set()


def save_cached_symbols(symbols: set):
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(SYMBOLS_CACHE_FILE, "w") as f:
        json.dump(sorted(list(symbols)), f)


def fetch_nse_bhavcopy_for_date(dt: datetime, valid_symbols: set):
    """Fetches official NSE Full Bhavcopy CSV from nsearchives."""
    date_str = dt.strftime("%d%m%Y")
    url = f"https://nsearchives.nseindia.com/products/content/sec_bhavdata_full_{date_str}.csv"
    try:
        resp = requests.get(url, headers=HEADERS, timeout=15)
        if resp.status_code != 200:
            return None
        df = pd.read_csv(io.StringIO(resp.text))
        df.columns = [c.strip() for c in df.columns]
        if "SYMBOL" not in df.columns or "SERIES" not in df.columns:
            return None

        df["SYMBOL"] = df["SYMBOL"].astype(str).str.strip()
        df["SERIES"] = df["SERIES"].astype(str).str.strip()
        df = df[df["SERIES"].isin(["EQ", "BE", "SM", "ST"])]
        df = df[df["SYMBOL"].isin(valid_symbols)]

        if "DATE1" in df.columns and not df.empty:
            actual_date = pd.to_datetime(df["DATE1"].iloc[0].strip()).strftime("%Y-%m-%d")
        else:
            actual_date = dt.strftime("%Y-%m-%d")

        records = {}
        for _, row in df.iterrows():
            sym = row["SYMBOL"]
            close_px = float(row["CLOSE_PRICE"])
            prev_px = float(row["PREV_CLOSE"])
            vol = int(float(row["TTL_TRD_QNTY"])) if "TTL_TRD_QNTY" in df.columns else 0
            records[sym] = {
                "close": close_px,
                "prev_close": prev_px,
                "volume": vol,
            }
        return actual_date, records
    except Exception as e:
        print(f"Bhavcopy skip {date_str}: {e}")
        return None


def backfill_history(history: dict, symbols: set, days_back: int = 195):
    """Seeds historical EOD closes & volumes, including any newly added symbols in themes.csv."""
    now_ist = datetime.now(IST)
    previously_cached = load_cached_symbols()
    newly_added_symbols = symbols - previously_cached

    if newly_added_symbols:
        print(f"Detected {len(newly_added_symbols)} new symbols in themes.csv. Backfilling...")

    for i in range(days_back, -1, -1):
        dt = now_ist - timedelta(days=i)
        if dt.weekday() >= 5:
            continue
        iso_guess = dt.strftime("%Y-%m-%d")
        if i == 0 and now_ist.hour < 18:
            continue

        # Skip date if already in history and no new symbols were added to themes.csv
        if iso_guess in history and not newly_added_symbols:
            continue

        target_syms = newly_added_symbols if (iso_guess in history and newly_added_symbols) else symbols
        res = fetch_nse_bhavcopy_for_date(dt, target_syms)
        if res:
            actual_date, records = res
            if actual_date not in history:
                history[actual_date] = {}
            for s, r in records.items():
                history[actual_date][s] = {"c": r["close"], "v": r["volume"]}
            print(f"Cached EOD Bhavcopy for {actual_date} ({len(records)} symbols)")
            time.sleep(0.4)

    save_cached_symbols(symbols)
    return save_history(history)


def fetch_zerodha_intraday(symbols: list):
    """Fetches live 10-min quotes from Zerodha Kite Connect."""
    api_key = os.getenv("KITE_API_KEY", "").strip()
    access_token = os.getenv("KITE_ACCESS_TOKEN", "").strip()
    if not api_key or not access_token:
        return None

    try:
        from kiteconnect import KiteConnect

        kite = KiteConnect(api_key=api_key)
        kite.set_access_token(access_token)

        live_data = {}
        for i in range(0, len(symbols), 500):
            batch = [f"NSE:{s}" for s in symbols[i : i + 500]]
            quotes = kite.quote(batch)
            for key, q in quotes.items():
                sym = key.replace("NSE:", "")
                ltp = float(q.get("last_price", 0))
                prev_close = float(q.get("ohlc", {}).get("close", ltp))
                if ltp > 0:
                    live_data[sym] = {
                        "price": ltp,
                        "prev_close": prev_close,
                        "volume": int(q.get("volume", 0)),
                    }
        return live_data if live_data else None
    except Exception as e:
        print(f"Zerodha intraday fallback triggered: {e}")
        return None


def fetch_yfinance_fallback(symbols: list):
    """Free intraday fallback during market hours if Zerodha token isn't active."""
    try:
        import yfinance as yf

        tickers = [f"{s}.NS" for s in symbols]
        df = yf.download(tickers, period="5d", interval="1d", group_by="ticker", progress=False)
        live_data = {}
        for s in symbols:
            t = f"{s}.NS"
            try:
                sub = df[t].dropna() if len(symbols) > 1 else df.dropna()
                if len(sub) >= 2:
                    ltp = float(sub["Close"].iloc[-1])
                    prev = float(sub["Close"].iloc[-2])
                    vol = int(sub["Volume"].iloc[-1])
                    live_data[s] = {
                        "price": ltp,
                        "prev_close": prev,
                        "volume": vol,
                    }
            except Exception:
                continue
        return live_data if live_data else None
    except Exception as e:
        print(f"yfinance fallback error: {e}")
        return None


def extract_close(entry):
    if isinstance(entry, dict):
        return entry.get("c")
    return entry


def extract_vol(entry):
    if isinstance(entry, dict):
        return entry.get("v", 0)
    return 0


def pct_change(curr, past):
    if curr and past and past > 0:
        return round(((curr - past) / past) * 100, 2)
    return 0.0


def build_dashboard_json():
    themes_df = pd.read_csv(THEMES_FILE)
    themes_df["Theme"] = themes_df["Theme"].str.strip()
    themes_df["SubTheme"] = themes_df["SubTheme"].str.strip()
    themes_df["Symbol"] = themes_df["Symbol"].str.strip().str.upper()

    unique_symbols = sorted(themes_df["Symbol"].unique().tolist())
    symbol_set = set(unique_symbols)

    now_ist = datetime.now(IST)
    history = load_history()
    history = backfill_history(history, symbol_set, days_back=195)
    sorted_dates = sorted(history.keys())

    is_market_hours = (
        now_ist.weekday() < 5
        and ((now_ist.hour == 9 and now_ist.minute >= 15) or (10 <= now_ist.hour <= 15))
    )

    current_quotes = {}
    source_label = "NSE EOD Bhavcopy"
    market_status = "Closed (EOD)"

    if is_market_hours:
        market_status = "Live (Market Open)"
        kite_quotes = fetch_zerodha_intraday(unique_symbols)
        if kite_quotes:
            current_quotes = kite_quotes
            source_label = "10m Update • Zerodha API & NSE EOD"
        else:
            yf_quotes = fetch_yfinance_fallback(unique_symbols)
            if yf_quotes:
                current_quotes = yf_quotes
                source_label = "15m Fallback • Intraday & NSE EOD"

    if not current_quotes and sorted_dates:
        latest_date = sorted_dates[-1]
        prev_date = sorted_dates[-2] if len(sorted_dates) >= 2 else latest_date
        for sym in unique_symbols:
            curr_entry = history[latest_date].get(sym)
            prev_entry = history[prev_date].get(sym, curr_entry)
            curr_px = extract_close(curr_entry)
            prev_px = extract_close(prev_entry)
            if curr_px:
                current_quotes[sym] = {
                    "price": curr_px,
                    "prev_close": prev_px,
                    "volume": extract_vol(curr_entry),
                }
        source_label = f"NSE EOD Bhavcopy ({latest_date})"

    def get_past_close(sym, trading_days_ago):
        if not sorted_dates:
            return None
        hist_dates = [d for d in sorted_dates if d != now_ist.strftime("%Y-%m-%d")] or sorted_dates
        idx = max(0, len(hist_dates) - trading_days_ago)
        for offset in range(idx, len(hist_dates)):
            val = extract_close(history[hist_dates[offset]].get(sym))
            if val:
                return val
        return None

    stock_metrics = {}
    for sym in unique_symbols:
        q = current_quotes.get(sym)
        if not q:
            continue
        px = q["price"]
        stock_metrics[sym] = {
            "symbol": sym,
            "price": round(px, 2),
            "volume": q.get("volume", 0),
            "r1d": pct_change(px, q["prev_close"]),
            "r1w": pct_change(px, get_past_close(sym, 5)),
            "r1m": pct_change(px, get_past_close(sym, 21)),
            "r3m": pct_change(px, get_past_close(sym, 63)),
            "r6m": pct_change(px, get_past_close(sym, 126)),
        }

    themes_output = []
    all_unique_loaded = {}

    for theme_name, theme_group in themes_df.groupby("Theme", sort=False):
        subthemes_output = []
        theme_stocks_seen = {}

        for sub_name, sub_group in theme_group.groupby("SubTheme", sort=False):
            stocks_list = []
            for sym in sub_group["Symbol"].unique():
                if sym in stock_metrics:
                    stocks_list.append(stock_metrics[sym])
                    theme_stocks_seen[sym] = stock_metrics[sym]
                    all_unique_loaded[sym] = stock_metrics[sym]

            if not stocks_list:
                continue

            stocks_list.sort(key=lambda x: x["r1d"], reverse=True)
            n = len(stocks_list)
            subthemes_output.append(
                {
                    "name": sub_name,
                    "count": n,
                    "r1d": round(sum(s["r1d"] for s in stocks_list) / n, 2),
                    "r1w": round(sum(s["r1w"] for s in stocks_list) / n, 2),
                    "r1m": round(sum(s["r1m"] for s in stocks_list) / n, 2),
                    "r3m": round(sum(s["r3m"] for s in stocks_list) / n, 2),
                    "r6m": round(sum(s["r6m"] for s in stocks_list) / n, 2),
                    "advancers": sum(1 for s in stocks_list if s["r1d"] > 0),
                    "decliners": sum(1 for s in stocks_list if s["r1d"] < 0),
                    "leader": stocks_list[0]["symbol"],
                    "stocks": stocks_list,
                }
            )

        if not theme_stocks_seen:
            continue

        all_t_stocks = list(theme_stocks_seen.values())
        tn = len(all_t_stocks)
        subthemes_output.sort(key=lambda x: x["r1d"], reverse=True)

        themes_output.append(
            {
                "name": theme_name,
                "subtheme_count": len(subthemes_output),
                "stock_count": tn,
                "r1d": round(sum(s["r1d"] for s in all_t_stocks) / tn, 2),
                "r1w": round(sum(s["r1w"] for s in all_t_stocks) / tn, 2),
                "r1m": round(sum(s["r1m"] for s in all_t_stocks) / tn, 2),
                "r3m": round(sum(s["r3m"] for s in all_t_stocks) / tn, 2),
                "r6m": round(sum(s["r6m"] for s in all_t_stocks) / tn, 2),
                "advancers": sum(1 for s in all_t_stocks if s["r1d"] > 0),
                "decliners": sum(1 for s in all_t_stocks if s["r1d"] < 0),
                "leader": max(all_t_stocks, key=lambda x: x["r1d"])["symbol"],
                "subthemes": subthemes_output,
            }
        )

    themes_output.sort(key=lambda x: x["r1d"], reverse=True)

    total_adv = sum(1 for s in all_unique_loaded.values() if s["r1d"] > 0)
    total_dec = sum(1 for s in all_unique_loaded.values() if s["r1d"] < 0)

    payload = {
        "updated_at": now_ist.strftime("%d %b %Y, %I:%M %p IST"),
        "source": source_label,
        "market_status": market_status,
        "summary": {
            "themes": len(themes_output),
            "subthemes": sum(t["subtheme_count"] for t in themes_output),
            "stocks": len(all_unique_loaded),
            "advancers": total_adv,
            "decliners": total_dec,
        },
        "themes": themes_output,
    }

    os.makedirs(DATA_DIR, exist_ok=True)
    with open(OUTPUT_FILE, "w") as f:
        json.dump(payload, f, indent=2)
    print(f"Successfully wrote {OUTPUT_FILE} ({len(themes_output)} themes, {len(all_unique_loaded)} stocks)")


if __name__ == "__main__":
    build_dashboard_json()
