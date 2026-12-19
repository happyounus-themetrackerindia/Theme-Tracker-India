import json
import math
import os
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import yfinance as yf

IST = timezone(timedelta(hours=5, minutes=30))
OUTPUT_FILE = "market_data.json"
TICKERS_FILE = "tickers.json"
BATCH_SIZE = 100

# 279 NSE scrips from your Dec 8 Drive backup (update_nse.py)
DEFAULT_SYMBOLS = [
    "CGPOWER", "KAYNES", "MOSCHIP", "SPEL", "TATAELXSI", "KPITTECH", "LTTS", "CYIENT",
    "MTARTECH", "CENTUM", "AVALON", "QUICKHEAL", "TAC", "PROTEAN", "INFIBEAM", "OFSS",
    "INTELLECT", "RATEGAIN", "NEWGEN", "TANLA", "PERSISTENT", "COFORGE", "LTIM", "MPHASIS",
    "HAPPSTMNDS", "WELSPUNLIV", "TRIDENT", "ICIL", "VARDHMAN", "KPRMILL", "NITINSPIN",
    "SUTLEJTEX", "PAGEIND", "ARVIND", "RAYMOND", "GOKEX", "SPAL", "DIXON", "SYRMA", "PGEL",
    "AMBER", "EPACK", "ELIN", "CYIENTDLM", "DCXINDIA", "POWERINDIA", "GVT&D", "ABB",
    "SIEMENS", "TARIL", "VOLTAMP", "CUMMINSIND", "BLUESTARCO", "VOLTAS", "KRN", "NETWEB",
    "GENUSPOWER", "HPL", "SCHNEIDER", "TDPS", "POLYCAB", "KEI", "APARINDS", "FINCABLES",
    "RRKABEL", "DIACABS", "HAVELLS", "CROMPTON", "VGUARD", "BAJAJELEC", "WAAREEENER",
    "PREMIERENE", "VIKRAMSOLR", "WEBSOL", "ALPEXSOLAR", "TATAPOWER", "WAAREERTL", "SWSOLAR",
    "KPIGREEN", "ORIANA", "SUZLON", "INOXWIND", "NTPCGREEN", "ADANIGREEN", "JSWENERGY",
    "HAL", "BEL", "DATAPATTNS", "PARAS", "ASTRAZEN", "ZENTEC", "MAZDOCK", "COCHINSHIP",
    "GRSE", "SOLARINDS", "BDL", "BHARATFORG", "MIDHANI", "TITAGARH", "TEXRAIL", "JWL",
    "BEML", "RVNL", "IRCON", "IRFC", "RITES", "KERNEX", "HBLENGINE", "BSE", "MCX", "CDSL",
    "CAMS", "KFINTECH", "ANGELONE", "MOTILALOFS", "360ONE", "NUVAMA", "HDFCAMC",
    "NAM-INDIA", "DIVISLAB", "SYNGENE", "LAURUSLABS", "SUVENPHAR", "NEULANDLAB",
    "PIRAMALPHARM", "GRANULES", "AARTIPHARM", "SOLARA", "GLAND", "MARKSANS", "SUNPHARMA",
    "CIPLA", "DRREDDY", "LUPIN", "AUROPHARMA", "MANKIND", "APOLLOHOSP", "MAXHEALTH",
    "FORTIS", "MEDANTA", "NH", "KIMS", "ASTERDM", "LALPATHLAB", "METROPOLIS", "VIJAYA",
    "THYROCARE", "TATAMOTORS", "M&M", "OLAELEC", "OLECTRA", "JBMA", "TVSMOTOR", "SONACOMS",
    "UNOMINDA", "EXIDEIND", "ARE&M", "MOTHERSON", "ENDURANCE", "INDHOTEL", "EIHOTEL",
    "CHALET", "LEMONTREE", "JUNIPER", "SAMHI", "INDIGO", "EASEMYTRIP", "YATRA",
    "THOMASCOOK", "IRCTC", "SRF", "NAVINFLUOR", "FLUOROCHEM", "ATUL", "PIIND", "UPL",
    "DEEPAKNTR", "AARTIIND", "CLEAN", "FINEORG", "ASTRAL", "SUPREMEIND", "FINPIPE",
    "PRINCEPIPE", "APOLLOPIPE", "WABAG", "IONEXCHANG", "EMSLIMITED", "JASH", "HINDALCO",
    "VEDL", "HINDCOPPER", "NATIONALUM", "HINDZINC", "TATASTEEL", "JSWSTEEL", "JINDALSTEL",
    "SAIL", "APLAPOLLO", "GRAVITA", "ECORECO", "JAINREC", "BAJAJHIND", "DLF", "LODHA",
    "GODREJPROP", "OBEROIRLTY", "PRESTIGE", "BRIGADE", "PHOENIXLTD", "KAJARIACER", "CERA",
    "SOMANYCERA", "CENTURYPLY", "GREENPANEL", "ETERNAL", "SWIGGY", "POLICYBZR", "PAYTM",
    "NAUKRI", "INDIAMART", "CARTRADE", "NYKAA", "TITAN", "KALYANKJIL", "SENCO",
    "THANGAMAYL", "PCJEWELLER", "TRENT", "VMM", "METROBRAND", "BATAINDIA", "JUBLFOOD",
    "DEVYANI", "SBIN", "BANKBARODA", "PNB", "CANBK", "UNIONBANK", "INDIANB", "HDFCBANK",
    "ICICIBANK", "BAJFINANCE", "SHRIRAMFIN", "CHOLAFIN", "MUTHOOTFIN", "AAVAS", "HOMEFIRST",
    "APTUS", "PNBHOUSING", "LICHSGFIN", "ADANIPORTS", "JSWINFRA", "GPPL", "SCI",
    "DELHIVERY", "BLUEDART", "TCIEXP", "CONCOR", "VRL", "BHARTIARTL", "IDEA", "INDUSTOWER",
    "TATACOMM", "TEJASNET", "HFCL", "STLTECH", "ITI", "COROMANDEL", "CHAMBLFERT", "FACT",
    "RCF", "GNFC", "DEEPAKFERT", "BALRAMCHIN", "TRIVENI", "RENUKA", "EIDPARRY", "PRAJIND",
]


def load_symbols() -> list[str]:
    """Preserve existing repo universe (~2,200 tickers) if present, else fallback to 279."""
    if os.path.exists(TICKERS_FILE):
        with open(TICKERS_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
        syms = raw if isinstance(raw, list) else raw.get("symbols", [])
        if syms:
            return sorted({str(s).strip().upper() for s in syms if str(s).strip()})

    if os.path.exists(OUTPUT_FILE):
        try:
            with open(OUTPUT_FILE, "r", encoding="utf-8") as f:
                existing = json.load(f)
            existing_syms = list(existing.get("stocks", {}).keys())
            if len(existing_syms) >= len(DEFAULT_SYMBOLS):
                return sorted({s.strip().upper() for s in existing_syms if s.strip()})
        except Exception as exc:
            print(f"Could not read existing {OUTPUT_FILE}: {exc}")

    return DEFAULT_SYMBOLS


def extract_ticker_df(df: pd.DataFrame, ns_ticker: str) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()
    if isinstance(df.columns, pd.MultiIndex):
        lvl0 = df.columns.get_level_values(0)
        if ns_ticker in lvl0:
            sub = df[ns_ticker].copy()
        elif ns_ticker in df.columns.get_level_values(-1):
            sub = df.xs(ns_ticker, axis=1, level=-1).copy()
        else:
            return pd.DataFrame()
    else:
        sub = df.copy()
    if "Close" not in sub.columns:
        return pd.DataFrame()
    return sub.dropna(subset=["Close"])


def is_nse_market_hours(now_ist: datetime) -> bool:
    if now_ist.weekday() >= 5:  # Sat/Sun
        return False
    minutes = now_ist.hour * 60 + now_ist.minute
    return (9 * 60 + 15) <= minutes <= (15 * 60 + 40)


def fetch_batch(symbols: list[str], period: str, interval: str) -> pd.DataFrame:
    tickers = [f"{s}.NS" for s in symbols]
    for attempt in range(2):
        try:
            return yf.download(
                tickers,
                period=period,
                interval=interval,
                group_by="ticker",
                auto_adjust=True,
                progress=False,
                threads=True,
            )
        except Exception as exc:
            print(f"Batch fetch error (attempt {attempt + 1}): {exc}")
            time.sleep(2)
    return pd.DataFrame()


def main() -> None:
    now_ist = datetime.now(IST)
    market_open = is_nse_market_hours(now_ist)
    symbols = load_symbols()
    print(f"[{now_ist.strftime('%d-%b-%Y %I:%M %p IST')}] Updating {len(symbols)} NSE tickers (market_open={market_open})")

    out_stocks: dict[str, dict] = {}
    skipped: list[str] = []

    for i in range(0, len(symbols), BATCH_SIZE):
        chunk = symbols[i : i + BATCH_SIZE]
        df_daily = fetch_batch(chunk, period="3mo", interval="1d")
        df_15m = fetch_batch(chunk, period="1d", interval="15m") if market_open else pd.DataFrame()

        for sym in chunk:
            ns = f"{sym}.NS"
            try:
                sub = extract_ticker_df(df_daily, ns)
                closes = [float(x) for x in sub["Close"].tolist() if math.isfinite(float(x))]
                if len(closes) < 2:
                    skipped.append(sym)
                    continue

                vols = [
                    float(x) if math.isfinite(float(x)) else 0.0
                    for x in sub["Volume"].fillna(0).tolist()
                ] if "Volume" in sub.columns else [0.0] * len(closes)

                cmp_val = closes[-1]
                prev_close = closes[-2]

                # Overlay latest 15m price during market hours when available
                if market_open and not df_15m.empty:
                    sub_15m = extract_ticker_df(df_15m, ns)
                    if not sub_15m.empty:
                        live_px = float(sub_15m["Close"].iloc[-1])
                        if math.isfinite(live_px) and live_px > 0:
                            cmp_val = live_px

                if prev_close <= 0 or not math.isfinite(cmp_val):
                    skipped.append(sym)
                    continue

                c1w = closes[-6] if len(closes) >= 6 else closes[0]
                c1m = closes[-22] if len(closes) >= 22 else closes[0]
                c3m = closes[0]

                last50_vols = vols[-50:]
                avg_vol_lakhs = round((sum(last50_vols) / len(last50_vols)) / 100000.0, 2) if last50_vols else 0.0

                last50_closes = closes[-50:]
                sma50 = sum(last50_closes) / len(last50_closes)

                out_stocks[sym] = {
                    "cmp": round(cmp_val, 2),
                    "prevClose": round(prev_close, 2),
                    "d1": round(((cmp_val - prev_close) / prev_close) * 100, 2),
                    "w1": round(((cmp_val - c1w) / c1w) * 100, 2) if c1w > 0 else 0.0,
                    "m1": round(((cmp_val - c1m) / c1m) * 100, 2) if c1m > 0 else 0.0,
                    "m3": round(((cmp_val - c3m) / c3m) * 100, 2) if c3m > 0 else 0.0,
                    "vol50d": avg_vol_lakhs,
                    "above50": bool(cmp_val >= sma50),
                }
            except Exception as exc:
                print(f"Skipped {sym}: {exc}")
                skipped.append(sym)

        time.sleep(1.0)  # Gentle pacing to limit Yahoo rate throttling

    if not out_stocks:
        raise RuntimeError("No NSE stock data fetched; aborting so existing JSON is preserved.")

    payload = {
        "updatedAt": now_ist.strftime("%d-%b-%Y %I:%M %p IST"),
        "mode": "intraday-15m" if market_open else "eod",
        "count": len(out_stocks),
        "skippedCount": len(skipped),
        "stocks": out_stocks,
    }

    tmp_file = f"{OUTPUT_FILE}.tmp"
    with open(tmp_file, "w", encoding="utf-8") as f:
        json.dump(payload, f, separators=(",", ":"), allow_nan=False)
    os.replace(tmp_file, OUTPUT_FILE)

    print(f"Done: updated {len(out_stocks)} stocks, skipped {len(skipped)} -> {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
