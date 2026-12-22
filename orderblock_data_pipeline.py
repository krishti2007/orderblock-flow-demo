#!/usr/bin/env python3
"""
OrderBlock Flow — data collector
- Reads a broker REST JSON response when BROKER_DATA_URL + BROKER_API_TOKEN are set.
- Otherwise reads INPUT_CSV or INPUT_JSON.
- Normalizes OHLC, volume, OI and price fields into public/data.json.
- Does NOT place orders or generate trade instructions.

Expected normalized input fields:
symbol, timestamp, open, high, low, close, volume, oi
Optional: previous_oi, avg_volume, name, candles (array of OHLCV/OI objects)

CSV columns:
symbol,timestamp,open,high,low,close,volume,oi,previous_oi,avg_volume,name

JSON input may be either:
  {"data": [ ...rows... ]}
or a list of row objects.
"""

import csv
import json
import os
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
INPUT_CSV = Path(os.getenv("INPUT_CSV", ROOT / "input" / "market.csv"))
INPUT_JSON = Path(os.getenv("INPUT_JSON", ROOT / "input" / "market.json"))
OUTPUT = Path(os.getenv("OUTPUT_JSON", ROOT / "public" / "data.json"))
BROKER_DATA_URL = os.getenv("BROKER_DATA_URL", "").strip()
BROKER_API_TOKEN = os.getenv("BROKER_API_TOKEN", "").strip()


def number(value: Any, default=None):
    if value is None or value == "":
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def read_broker_json(url: str, token: str) -> Any:
    """Generic broker adapter: configure URL to return the documented row schema above."""
    request = urllib.request.Request(
        url,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "User-Agent": "OrderBlockFlow-data-pipeline/1.0",
        },
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def extract_rows(payload: Any) -> list[dict]:
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        for key in ("data", "rows", "records", "candles"):
            if isinstance(payload.get(key), list):
                return payload[key]
    raise ValueError("Input JSON must be a list or contain a data/rows/records/candles list.")


def read_csv(path: Path) -> list[dict]:
    with path.open("r", newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def read_json_file(path: Path) -> list[dict]:
    with path.open("r", encoding="utf-8") as f:
        return extract_rows(json.load(f))


def normalize_row(row: dict) -> dict | None:
    symbol = str(row.get("symbol", row.get("tradingsymbol", ""))).strip().upper()
    if not symbol:
        return None

    close = number(row.get("close", row.get("ltp", row.get("last_price"))))
    if close is None or close <= 0:
        return None

    open_ = number(row.get("open"), close)
    high = number(row.get("high"), max(open_, close))
    low = number(row.get("low"), min(open_, close))
    volume = number(row.get("volume", row.get("vol")), 0)
    oi = number(row.get("oi", row.get("open_interest")), 0)
    previous_oi = number(row.get("previous_oi", row.get("prev_oi")))
    avg_volume = number(row.get("avg_volume", row.get("volume_avg")))
    prev_close = number(row.get("previous_close", row.get("prev_close")))

    # Change is computed only when the source supplies a previous close.
    change_pct = (
        ((close - prev_close) / prev_close) * 100
        if prev_close and prev_close > 0 else number(row.get("changePct"), 0)
    )

    oi_chg = (
        ((oi - previous_oi) / previous_oi) * 100
        if previous_oi and previous_oi > 0 else number(row.get("oiChg"), 0)
    )

    if change_pct > 0 and oi_chg > 0:
        buildup = "LONG BUILD-UP"
    elif change_pct < 0 and oi_chg > 0:
        buildup = "SHORT BUILD-UP"
    elif change_pct > 0 and oi_chg < 0:
        buildup = "SHORT COVERING"
    elif change_pct < 0 and oi_chg < 0:
        buildup = "LONG UNWINDING"
    else:
        buildup = "MIXED / FLAT"

    vol_spike = (volume / avg_volume) if avg_volume and avg_volume > 0 else None

    # A neutral descriptive score for sorting the UI only; not a probability or trade signal.
    strength = min(
        100,
        round(min(55, abs(change_pct) * 8) + min(25, abs(oi_chg) * 1.5)
              + min(20, max(0, (vol_spike or 1) - 1) * 8))
    )

    candles = row.get("candles") if isinstance(row.get("candles"), list) else []
    clean_candles = []
    for candle in candles:
        c_close = number(candle.get("close", candle.get("c")))
        if c_close is None:
            continue
        c_open = number(candle.get("open", candle.get("o")), c_close)
        c_high = number(candle.get("high", candle.get("h")), max(c_open, c_close))
        c_low = number(candle.get("low", candle.get("l")), min(c_open, c_close))
        clean_candles.append({
            "timestamp": candle.get("timestamp", candle.get("time")),
            "open": c_open, "high": c_high, "low": c_low, "close": c_close,
            "volume": number(candle.get("volume", candle.get("v")), 0),
            "oi": number(candle.get("oi"), 0),
        })

    return {
        "symbol": symbol,
        "name": str(row.get("name") or symbol),
        "ltp": round(close, 2),
        "open": round(open_, 2),
        "high": round(high, 2),
        "low": round(low, 2),
        "close": round(close, 2),
        "changePct": round(change_pct, 2),
        "volume": int(volume),
        "oi": int(oi),
        "oiChg": round(oi_chg, 2),
        "volSpike": round(vol_spike, 2) if vol_spike is not None else None,
        "buildUp": buildup,
        "strength": strength,
        "timestamp": row.get("timestamp") or row.get("datetime") or None,
        "candles": clean_candles,
        "dataQuality": {
            "hasPreviousOI": previous_oi is not None,
            "hasAverageVolume": avg_volume is not None,
            "hasCandles": bool(clean_candles),
        },
    }


def main():
    source = "broker-rest" if BROKER_DATA_URL and BROKER_API_TOKEN else None

    if source:
        payload = read_broker_json(BROKER_DATA_URL, BROKER_API_TOKEN)
        raw_rows = extract_rows(payload)
    elif INPUT_CSV.exists():
        source = "csv"
        raw_rows = read_csv(INPUT_CSV)
    elif INPUT_JSON.exists():
        source = "json"
        raw_rows = read_json_file(INPUT_JSON)
    else:
        raise FileNotFoundError(
            f"No data source found. Add {INPUT_CSV} or {INPUT_JSON}, "
            "or configure BROKER_DATA_URL and BROKER_API_TOKEN."
        )

    stocks = [item for row in raw_rows if (item := normalize_row(row))]
    if not stocks:
        raise ValueError("No valid stock rows found; check source field names and values.")

    payload = {
        "schemaVersion": 1,
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "timezone": "Asia/Kolkata",
        "source": source,
        "isLive": False,
        "disclaimer": (
            "Market data may be delayed or incomplete. Descriptive analytics only; "
            "not investment advice or an instruction to buy/sell."
        ),
        "stocks": stocks,
    }

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    temp = OUTPUT.with_suffix(OUTPUT.suffix + ".tmp")
    temp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    temp.replace(OUTPUT)
    print(f"Wrote {len(stocks)} symbols to {OUTPUT} (source={source})")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
