import argparse
import csv
import hashlib
import html
import io
import json
import os
import math
import re
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import ccxt
import feedparser
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import requests
import yfinance as yf
from dotenv import load_dotenv
from google import genai

load_dotenv()

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite").strip()
SCAN_HOURS = [h.strip() for h in os.getenv("SCAN_HOURS", "09:00,19:00").split(",") if h.strip()]
EARLY_CHECK_MINUTES = int(os.getenv("EARLY_CHECK_MINUTES", "60"))

TZ = ZoneInfo("Europe/Warsaw")
NY_TZ = ZoneInfo("America/New_York")
DATA_DIR = Path("/app/data")
SEEN_FILE = DATA_DIR / "seen_news.json"
JOURNAL_FILE = DATA_DIR / "journal.json"
JOURNAL_CSV = DATA_DIR / "journal.csv"
EVENTS_FILE = DATA_DIR / "events.json"
SEC_TICKERS_FILE = DATA_DIR / "sec_company_tickers.json"

# SEC просить User-Agent із контактом; можна задати свій у .env
SEC_USER_AGENT = os.getenv("SEC_USER_AGENT", "").strip() or "KrakenRadarResearch/1.0 admin@example.com"
JOURNAL_MAX_HOLD_DAYS = 14

HEADERS = {"User-Agent": "KrakenRadarResearch/1.0 (personal-analytics@localhost)"}
TV_HEADERS = {"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}
BROWSER_HEADERS = {"User-Agent": "Mozilla/5.0"}

CRYPTO_ASSETS = [
    {"symbol": "BTC/EUR", "name": "Bitcoin", "query": '"Bitcoin" OR ("BTC" ETF)'},
    {"symbol": "ETH/EUR", "name": "Ethereum", "query": '"Ethereum" OR "Glamsterdam" OR ("ETH" ETF)'},
    {"symbol": "HBAR/EUR", "name": "Hedera", "query": '"Hedera" OR ("HBAR" crypto)'},
    {"symbol": "SOL/EUR", "name": "Solana", "query": '"Solana" (crypto OR blockchain OR SOL)'},
    {"symbol": "XRP/EUR", "name": "XRP", "query": '"XRP" OR "Ripple" (crypto OR SEC OR ETF)'},
    {"symbol": "SUI/EUR", "name": "Sui", "query": '"Sui" (crypto OR blockchain OR token)'},
    {"symbol": "LINK/EUR", "name": "Chainlink", "query": '"Chainlink" OR ("LINK" CCIP crypto)'},
    {"symbol": "AVAX/EUR", "name": "Avalanche", "query": '"Avalanche" (crypto OR AVAX)'},
    {"symbol": "ADA/EUR", "name": "Cardano", "query": '"Cardano" OR ("ADA" crypto)'},
    {"symbol": "NEAR/EUR", "name": "NEAR", "query": '"NEAR Protocol" OR ("NEAR" AI crypto)'},
]

STOCK_ASSETS = [
    {"ticker": "NVDA", "name": "Nvidia", "query": "Nvidia OR NVDA"},
    {"ticker": "AMD", "name": "AMD", "query": "AMD semiconductor OR CES OR earnings"},
    {"ticker": "AVGO", "name": "Broadcom", "query": "Broadcom OR AVGO stock"},
    {"ticker": "AAPL", "name": "Apple", "query": "Apple OR AAPL"},
    {"ticker": "MSFT", "name": "Microsoft", "query": "Microsoft OR MSFT"},
    {"ticker": "GOOGL", "name": "Alphabet", "query": "Google OR Alphabet OR GOOGL stock"},
    {"ticker": "AMZN", "name": "Amazon", "query": "Amazon OR AMZN"},
    {"ticker": "META", "name": "Meta", "query": "Meta Platforms OR META stock"},
    {"ticker": "TSLA", "name": "Tesla", "query": "Tesla OR TSLA"},
    {"ticker": "COIN", "name": "Coinbase", "query": "Coinbase OR COIN stock"},
    {"ticker": "SPY", "name": "S&P 500 ETF", "query": "S&P 500 OR Federal Reserve OR inflation"},
]

COMMON_COIN_NAMES = {
    "KAS": "Kaspa", "TAO": "Bittensor", "FET": "Fetch.ai", "RENDER": "Render",
    "INJ": "Injective", "PEPE": "Pepe", "DOGE": "Dogecoin", "SHIB": "Shiba Inu",
    "TON": "Toncoin", "ARB": "Arbitrum", "OP": "Optimism", "SEI": "Sei",
    "DOT": "Polkadot", "ATOM": "Cosmos", "LTC": "Litecoin", "BCH": "Bitcoin Cash",
    "TRX": "Tron", "UNI": "Uniswap", "AAVE": "Aave", "APT": "Aptos",
    "ICP": "Internet Computer", "FIL": "Filecoin", "ALGO": "Algorand",
    "VET": "VeChain", "BONK": "Bonk", "WIF": "dogwifhat", "FLOKI": "Floki",
    "STX": "Stacks", "IMX": "Immutable", "ONDO": "Ondo", "ENA": "Ethena",
    "ICNT": "Impossible Cloud Network", "INIT": "Initia", "VVV": "Venice Token",
}

STABLECOINS = {
    "USDT", "USDC", "DAI", "EURC", "EURT", "EURCV", "AEUR", "EURI", "EURR",
    "EURS", "EUROC", "TUSD", "FDUSD", "RLUSD", "USDQ", "EURQ", "PYUSD", "USDE",
    "USDS", "GUSD", "USDP", "BUSD", "USD1", "EUR1",
}

POLYMARKET_QUERIES = [
    "ECB interest rate",
    "Fed interest rate",
    "Bitcoin",
    "Ethereum",
]

# Локальні події по конкретних активах: за 0-2 дні до дати статус автоматично стає СПОСТЕРІГАТИ
ASSET_EVENT_BLOCKS = {
    "ETH/EUR": [("2026-12-15", "тестнет Glamsterdam Hoodi")],
    "HBAR/EUR": [("2026-12-31", "плановий квартальний анлок")],
}

# Довідковий календар подій (періодично звіряйте з першоджерелами)
SCHEDULED_EVENTS = [
    ("2026-12-15", "ETH: тестнет Glamsterdam Hoodi (19:12 UTC)"),
    ("2026-12-17", "ЄЦБ: рішення по ставці EUR (14:15 CET) та пресконференція"),
    ("2026-12-31", "Hedera (HBAR): плановий квартальний анлок"),
    ("2027-01-02", "Tesla (TSLA): орієнтовний звіт про поставки за Q4 2026"),
    ("2027-01-05", "CES 2027 (5-9.01): презентації AMD (5.01) та Nvidia (6.01)"),
    ("2027-01-08", "США NFP: звіт по ринку праці (14:30 CET)"),
    ("2027-01-13", "США CPI: інфляція за грудень (14:30 CET)"),
    ("2027-01-26", "ETH: ціль Glamsterdam у мейннеті (перевірити дату)"),
    ("2027-01-27", "ФРС США (FOMC): рішення по ставці (20:00 CET)"),
    ("2027-02-04", "ЄЦБ: рішення по ставці EUR (14:15 CET)"),
    ("2027-02-11", "США CPI: інфляція за січень (14:30 CET)"),
    ("2027-03-10", "США CPI: інфляція за лютий (13:30 CET)"),
    ("2027-03-17", "ФРС США (FOMC) + прогноз по ставках"),
    ("2027-03-18", "ЄЦБ: рішення по ставці EUR (14:15 CET)"),
    ("2027-03-31", "Solana (SOL): ціль постквантового реєстру в мейннеті"),
]

OFFICIAL_INSTITUTIONAL_FEEDS = [
    ("Fed Monetary", "https://www.federalreserve.gov/feeds/press_monetary.xml"),
    ("Fed Press", "https://www.federalreserve.gov/feeds/press_all.xml"),
    ("US SEC", "https://www.sec.gov/news/pressreleases.rss"),
    ("ECB", "https://www.ecb.europa.eu/rss/press.html"),
    ("EU EBA", "https://www.eba.europa.eu/news-press/news/rss.xml"),
    ("CNBC", "https://www.cnbc.com/id/100003114/device/rss/rss.html"),
    ("BBC Business", "https://feeds.bbci.co.uk/news/business/rss.xml"),
]

TRUSTED_DOMAINS = (
    "site:reuters.com OR site:bloomberg.com OR site:wsj.com OR site:ft.com OR "
    "site:cnbc.com OR site:apnews.com OR site:sec.gov OR site:federalreserve.gov OR "
    "site:ecb.europa.eu OR site:hedera.com OR site:ethereum.org OR site:kraken.com OR "
    "site:coindesk.com OR site:theblock.co OR site:decrypt.co OR site:blockworks.co"
)

# Збіг по цілих словах, щоб "ap" не ловив "Capital.com" тощо
TRUSTED_YF_PUBLISHERS_RE = re.compile(
    r"\b(?:reuters|bloomberg|associated press|ap|wall street journal|wsj|financial times|cnbc|"
    r"barron'?s(?:\.com)?|marketwatch|yahoo finance(?: video)?|pr newswire|business wire|"
    r"globenewswire|fortune|forbes|investor'?s business daily)\b",
    re.I,
)

# Офіційні блоги проєктів = першоджерело (tier 0). Список перевірено: RSS віддає записи.
# bases=None -> новина зіставляється з монетою за тикером/назвою в заголовку.
OFFICIAL_PROJECT_FEEDS = [
    ("Ethereum Foundation", "https://blog.ethereum.org/feed.xml", ["ETH"]),
    ("Solana", "https://solana.com/news/rss.xml", ["SOL"]),
    ("Sui", "https://blog.sui.io/rss/", ["SUI"]),
    ("Kraken Blog", "https://blog.kraken.com/feed", None),
]

BLOCKED_KEYWORDS = [
    "price prediction", "could surge", "will skyrocket", "millionaire", "here's why",
    "reasons to buy", "stocks to buy", "motley fool", "coingape", "ambcrypto",
    "u.today", "newsbtc", "cryptopotato", "24/7 wall st", "investorplace", "zacks",
    "could hit", "next big", "top crypto to buy",
    # сторінки-котирування, а не новини
    "price today", "live price", "price index", "live chart", "converter",
    "stock price, news, quote", "stock price and data", "stock price today", "interactive stock chart",
]

# Додаткові назви для перевірки, що заголовок справді про актив
ASSET_ALIASES = {
    "BTC": ["Bitcoin"], "ETH": ["Ethereum", "Ether", "Glamsterdam"], "XRP": ["Ripple"],
    "HBAR": ["Hedera"], "SOL": ["Solana"], "LINK": ["Chainlink"], "AVAX": ["Avalanche"],
    "ADA": ["Cardano"], "GOOGL": ["Google", "Alphabet"], "META": ["Facebook", "Instagram", "WhatsApp"],
    "SPY": ["S&P 500", "Federal Reserve", "Fed", "inflation", "stocks"],
}
NAME_SUFFIXES_RE = re.compile(r"\b(?:inc|corp|corporation|co|plc|ltd|holdings?|group|company|the|token|protocol|network)\b\.?", re.I)

HIGH_SIGNAL_KEYWORDS = [
    "fomc", "federal reserve", "interest rate", "cpi", "inflation", "sec", "etf",
    "inflow", "outflow", "ecb", "mica", "earnings", "guidance", "revenue", "hack",
    "exploit", "unlock", "treasury", "lawsuit", "approval", "quantum", "tokeniz",
    "stablecoin", "upgrade", "testnet", "mainnet", "partnership", "downgrade", "tariff",
]

# Цілі слова: "hack" не має ловити "hackathon", "shutdown" — урядовий shutdown
DANGER_NEWS_PATTERNS = [
    (re.compile(r"\bhack(?:ed|s|ers?)?\b"), "hack"),
    (re.compile(r"\bexploit(?:ed|s)?\b"), "exploit"),
    (re.compile(r"\bkey[- ]flaw\b|\bsigning[- ](?:flaw|software)\b"), "вразливість підпису"),
    (re.compile(r"\bdelist(?:ed|ing|s)?\b"), "делістинг"),
    (re.compile(r"\bbankrupt(?:cy)?\b|\binsolven(?:t|cy)\b"), "банкрутство"),
    (re.compile(r"\bfraud\b"), "fraud"),
    (re.compile(r"\bstolen\b|\bdrained\b"), "викрадення коштів"),
    (re.compile(r"\b(?:network|chain|mainnet|blockchain) (?:halt(?:ed|s)?|outage|shutdown)\b"), "зупинка мережі"),
]
SOFTWARE_PATCH_IGNORE = ["windows", "patch tuesday", "chrome", "ios", "macos", "edge", "office"]
MACRO_EVENT_MARKERS = ("ЄЦБ", "ФРС", "FOMC", "CPI", "NFP")


def safe(exc) -> str:
    """Маскує секрети Telegram/Gemini перед виводом помилок у логи."""
    txt = str(exc)
    if TELEGRAM_BOT_TOKEN:
        txt = txt.replace(TELEGRAM_BOT_TOKEN, "***")
    if GEMINI_API_KEY:
        txt = txt.replace(GEMINI_API_KEY, "***")
    txt = re.sub(r"bot\d+:[A-Za-z0-9_-]+", "bot***", txt)
    txt = re.sub(r"AIza[A-Za-z0-9_-]{20,}", "AIza***", txt)
    return txt


def tv_crypto_url(pair: str) -> str:
    sym = pair.replace("/", "").upper()
    return f"https://www.tradingview.com/chart/?symbol=KRAKEN%3A{sym}"


def kraken_trade_url(pair: str) -> str:
    slug = pair.replace("/", "-").lower()
    return f"https://pro.kraken.com/app/trade/{slug}"


def tv_stock_url(ticker: str, exchange: str = "") -> str:
    ex = f"{exchange.upper()}%3A" if exchange else ""
    return f"https://www.tradingview.com/chart/?symbol={ex}{ticker.upper()}"


def yahoo_stock_url(ticker: str) -> str:
    return f"https://finance.yahoo.com/quote/{ticker.upper()}"


def esc(val) -> str:
    return html.escape(str(val), quote=True)


def r_price(val: float, ref_price: float) -> float:
    # --- FIXES V1 ---
    if ref_price <= 0:
        return val
    if ref_price >= 10:
        return round(val, 2)
    if ref_price >= 1:
        return round(val, 3)
    if ref_price >= 0.01:
        return round(val, 4)
    exp = int(f"{ref_price:e}".split("e")[1])  # порядок числа: 3.7e-06 -> -6
    return round(val, min(3 - exp, 14))  # 4 значущі цифри для дрібних токенів


def clean_text(raw: str, max_len: int = 160) -> str:
    if not raw:
        return ""
    text = re.sub(r"<[^>]+>", " ", html.unescape(raw))
    text = re.sub(r"\s+", " ", text).strip()
    return text[:max_len] + ("..." if len(text) > max_len else "")


def load_seen() -> dict[str, float]:
    try:
        if SEEN_FILE.exists():
            data = json.loads(SEEN_FILE.read_text(encoding="utf-8"))
            cutoff = time.time() - 7 * 86400
            return {k: v for k, v in data.items() if v >= cutoff}
    except Exception:
        pass
    return {}


def save_seen(seen: dict[str, float]) -> None:
    try:
        SEEN_FILE.parent.mkdir(parents=True, exist_ok=True)
        SEEN_FILE.write_text(json.dumps(seen), encoding="utf-8")
    except Exception as exc:
        print(f"[WARN] Could not save seen_news.json: {safe(exc)}")


def load_journal() -> list[dict]:
    try:
        if JOURNAL_FILE.exists():
            data = json.loads(JOURNAL_FILE.read_text(encoding="utf-8"))
            return data if isinstance(data, list) else []
    except Exception:
        pass
    return []


def save_journal(entries: list[dict]) -> None:
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        trimmed = entries[-300:]
        JOURNAL_FILE.write_text(json.dumps(trimmed, ensure_ascii=False, indent=2), encoding="utf-8")
        fields = [
            "date", "id", "category", "status", "basis", "price", "entry", "sl", "tp", "currency",
            "ret_1d", "ret_3d", "ret_7d", "filled", "outcome", "outcome_pct",
        ]
        with JOURNAL_CSV.open("w", encoding="utf-8-sig", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(trimmed)
    except Exception as exc:
        print(f"[WARN] Could not save journal: {safe(exc)}")


def lookup_price_for_journal(item_id: str, category: str, current_metrics: dict[str, dict], kraken_tickers: dict) -> float | None:
    if item_id in current_metrics:
        return float(current_metrics[item_id]["price"])
    if category == "crypto" and item_id in kraken_tickers:
        last = kraken_tickers[item_id].get("last")
        return float(last) if last else None
    if category == "stock":
        try:
            hist = yf.Ticker(item_id).history(period="5d", interval="1d")
            if not hist.empty:
                return float(hist["Close"].iloc[-1])
        except Exception:
            pass
    return None


def fetch_candles_since(item_id: str, category: str, since_ts: float, exchange) -> pd.DataFrame | None:
    """Годинні свічки після моменту сигналу: колонки ts (сек, UTC), high, low, close."""
    try:
        if category == "crypto":
            ohlcv = exchange.fetch_ohlcv(item_id, timeframe="1h", since=int(since_ts * 1000), limit=720)
            df = pd.DataFrame(ohlcv, columns=["ts", "open", "high", "low", "close", "volume"])
            df["ts"] = df["ts"] / 1000.0
        else:
            # запас у 4 дні: якщо сигнал був у вихідні, вікно все одно не буде порожнім
            start = (datetime.fromtimestamp(since_ts, tz=timezone.utc) - timedelta(days=4)).date().isoformat()
            hist = yf_history_retry(item_id, start=start, interval="1h")
            if hist.empty:
                return None
            df = pd.DataFrame({
                "ts": [ix.timestamp() for ix in hist.index],
                "high": hist["High"].values,
                "low": hist["Low"].values,
                "close": hist["Close"].values,
            })
        df = df[df["ts"] >= since_ts].reset_index(drop=True)
        return df if not df.empty else None
    except Exception as exc:
        print(f"[WARN] Journal candles {item_id}: {safe(exc)}")
        return None


def evaluate_journal_row(row: dict, candles: pd.DataFrame | None, now_ts: float, fallback_price: float | None) -> None:
    """Рахує дохідність за 1/3/7 днів на момент T+N (а не на момент перевірки)
    і перевіряє евристичний план: чи виконався ліміт, що спрацювало першим — стоп чи ціль."""
    ts = float(row.get("ts") or now_ts)
    base_p = float(row.get("price") or 0)
    rows_c = []
    if candles is not None:
        rows_c = [r for r in candles.itertuples(index=False) if r.ts <= ts + JOURNAL_MAX_HOLD_DAYS * 86400]

    for days, key in ((1, "ret_1d"), (3, "ret_3d"), (7, "ret_7d")):
        horizon = ts + days * 86400
        if row.get(key) is not None or now_ts < horizon or base_p <= 0:
            continue
        upto = [r for r in rows_c if r.ts <= horizon]
        px = float(upto[-1].close) if upto else fallback_price
        if px:
            row[key] = round((px / base_p - 1.0) * 100.0, 2)

    if row.get("closed"):
        return
    entry, sl, tp = (float(row.get(k) or 0) for k in ("entry", "sl", "tp"))
    if entry <= 0 or sl <= 0 or tp <= 0 or not rows_c:
        row.setdefault("outcome", "WAIT")
        if row.get("outcome") is None:
            row["outcome"] = "WAIT"
        if now_ts - ts > (JOURNAL_MAX_HOLD_DAYS + 1) * 86400:
            row["closed"] = True
        return

    filled = False
    outcome = None
    for r in rows_c:
        if not filled:
            if r.low <= entry:
                filled = True
                if r.low <= sl:  # вхід і стоп в одній свічці — рахуємо консервативно як стоп
                    outcome = "SL"
                    break
            continue
        if r.low <= sl:  # стоп і ціль в одній свічці — теж консервативно стоп
            outcome = "SL"
            break
        if r.high >= tp:
            outcome = "TP"
            break

    expired = now_ts - ts >= JOURNAL_MAX_HOLD_DAYS * 86400
    row["filled"] = filled
    if outcome == "TP":
        row.update(outcome="TP", outcome_pct=round((tp / entry - 1) * 100, 2), closed=True)
    elif outcome == "SL":
        row.update(outcome="SL", outcome_pct=round((sl / entry - 1) * 100, 2), closed=True)
    elif not filled:
        row.update(outcome="NO_FILL" if expired else "WAIT", outcome_pct=None, closed=expired)
    else:
        last = float(rows_c[-1].close)
        row.update(outcome="EXPIRED" if expired else "OPEN", outcome_pct=round((last / entry - 1) * 100, 2), closed=expired)


def update_and_log_journal(
    candidates: list[dict],
    all_metrics_by_id: dict[str, dict],
    kraken_tickers: dict,
    exchange,
) -> list[dict]:
    entries = load_journal()
    now_ts = time.time()
    now_str = datetime.now(TZ).strftime("%Y-%m-%d %H:%M")

    # 1. Оновлюємо незакриті сигнали: свічки тягнемо один раз на актив від найранішого сигналу
    pending: dict[tuple[str, str], list[dict]] = {}
    for row in entries:
        needs_ret = any(row.get(k) is None for k in ("ret_1d", "ret_3d", "ret_7d"))
        if row.get("closed") and not needs_ret:
            continue
        if now_ts - float(row.get("ts") or now_ts) > 30 * 86400:
            row["closed"] = True
            continue
        pending.setdefault((row["id"], row.get("category", "crypto")), []).append(row)

    for (item_id, category), rows in pending.items():
        since = min(float(r.get("ts") or now_ts) for r in rows)
        candles = fetch_candles_since(item_id, category, since, exchange)
        fallback = None
        if candles is None:
            fallback = lookup_price_for_journal(item_id, category, all_metrics_by_id, kraken_tickers)
        for row in rows:
            evaluate_journal_row(row, candles, now_ts, fallback)

    # 2. Додаємо нові активні кандидати (не частіше 1 разу за 20 год по одному активу)
    recent_cutoff = now_ts - 20 * 3600
    recently_logged = {e["id"] for e in entries if float(e.get("ts") or 0) >= recent_cutoff}
    for m in candidates:
        if not m["verdict"]["show_order"] or m["id"] in recently_logged:
            continue
        plan = m["order_plan"]
        entries.append({
            "ts": round(now_ts, 0),
            "date": now_str,
            "id": m["id"],
            "category": m["category"],
            "status": m["verdict"]["status"],
            "basis": m["verdict"].get("basis", "ТЕХНІКА"),
            "price": m["price"],
            "entry": plan["entry"],
            "sl": plan["sl"],
            "tp": plan["tp"],
            "currency": m["currency"],
            "ret_1d": None,
            "ret_3d": None,
            "ret_7d": None,
            "filled": False,
            "outcome": "WAIT",
            "outcome_pct": None,
            "closed": False,
        })
        recently_logged.add(m["id"])

    save_journal(entries)
    return entries


def format_journal_summary(entries: list[dict], limit: int = 5) -> str:
    if not entries:
        return "Поки немає записаних кандидатів."
    lines = []
    for row in entries[-limit:][::-1]:
        d1 = f"1d:{row['ret_1d']:+.1f}%" if row.get("ret_1d") is not None else "1d:..."
        d3 = f"3d:{row['ret_3d']:+.1f}%" if row.get("ret_3d") is not None else "3d:..."
        d7 = f"7d:{row['ret_7d']:+.1f}%" if row.get("ret_7d") is not None else "7d:..."
        outcome = row.get("outcome") or "?"
        if row.get("outcome_pct") is not None:
            outcome += f" {row['outcome_pct']:+.1f}%"
        basis = row.get("basis") or "—"
        lines.append(
            f"- {row['date']} | {row['id']} [{basis}] @ {row['price']} {row['currency']} -> {d1} | {d3} | {d7} | план: {outcome}"
        )
    return "\n".join(lines)


def journal_basis_stats(entries: list[dict]) -> list[str]:
    """Результат евристичного плану за причиною сигналу: що реально працює."""
    groups: dict[str, list[dict]] = {}
    for e in entries:
        groups.setdefault(e.get("basis") or "СТАРІ ЗАПИСИ", []).append(e)
    lines = []
    for basis, rows in sorted(groups.items(), key=lambda kv: -len(kv[1])):
        tp = sum(1 for r in rows if r.get("outcome") == "TP")
        sl = sum(1 for r in rows if r.get("outcome") == "SL")
        nofill = sum(1 for r in rows if r.get("outcome") == "NO_FILL")
        open_n = sum(1 for r in rows if r.get("outcome") in ("OPEN", "WAIT"))
        closed_pct = [r["outcome_pct"] for r in rows if r.get("outcome") in ("TP", "SL", "EXPIRED") and r.get("outcome_pct") is not None]
        avg = f" | сер. результат {sum(closed_pct) / len(closed_pct):+.2f}%" if closed_pct else ""
        lines.append(f"{basis}: сигналів {len(rows)} | ціль {tp} | стоп {sl} | не виконано {nofill} | відкрито {open_n}{avg}")
    return lines


def item_hash(title: str) -> str:
    norm = re.sub(r"\W+", "", title.lower())
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()[:16]


def is_spam(title: str, source: str = "") -> bool:
    blob = f"{title} {source}".lower()
    if re.match(r"\s*convert [\d.,]+ ", title.lower()):  # сторінки-конвертери валют
        return True
    return any(bad in blob for bad in BLOCKED_KEYWORDS)


def has_high_signal(title: str, summary: str = "") -> bool:
    blob = f"{title} {summary}".lower()
    return any(kw in blob for kw in HIGH_SIGNAL_KEYWORDS)


def has_danger_news(news_items: list[dict], max_age_hours: float = 48.0) -> str:
    """Блокує вхід лише за свіжими новинами з перевірених джерел (tier 0/1)."""
    for it in news_items:
        if it.get("tier", 1) > 1:
            continue
        age_h = it.get("age_h")
        if age_h is not None and age_h > max_age_hours:
            continue
        blob = f"{it.get('title', '')} {it.get('summary', '')}".lower()
        if any(ig in blob for ig in SOFTWARE_PATCH_IGNORE):
            continue
        for pattern, label in DANGER_NEWS_PATTERNS:
            if pattern.search(blob):
                return f"тривожна новина: {label} ({it.get('source') or 'джерело'})"
    return ""


def age_label(age_h: float | None) -> str:
    if age_h is None:
        return "?"
    if age_h < 1:
        return f"{int(age_h * 60)}хв"
    if age_h < 48:
        return f"{int(age_h)}год"
    return f"{int(age_h / 24)}дн"


def safe_link(url: str | None) -> str:
    url = (url or "").strip()
    return url if url.startswith(("https://", "http://")) else ""


def news_links_html(items: list[dict], limit: int = 3) -> str:
    parts = []
    for it in items[:limit]:
        label = f"{it.get('source') or 'джерело'} {age_label(it.get('age_h'))}"
        if it.get("tier", 1) == 0:
            label = f"офіц. {label}"
        elif it.get("tier", 1) >= 2:
            label = f"{label} (неперев.)"
        link = safe_link(it.get("link"))
        parts.append(f'<a href="{esc(link)}">{esc(label)}</a>' if link else esc(label))
    return " | ".join(parts)


def parse_age_hours(entry) -> float | None:
    for field in ("published_parsed", "updated_parsed"):
        val = getattr(entry, field, None)
        if val:
            try:
                dt = datetime(*val[:6], tzinfo=timezone.utc)
                return max(0.0, (datetime.now(timezone.utc) - dt).total_seconds() / 3600.0)
            except Exception:
                pass
    return None


def freshness_badge(age_h: float | None) -> str:
    if age_h is None:
        return "?h"
    if age_h < 2:
        return f"ТЕРМІНОВО {int(age_h * 60)}m"
    if age_h < 12:
        return f"СВІЖЕ {int(age_h)}h"
    if age_h < 24:
        return f"ДОБА {int(age_h)}h"
    return f"{int(age_h)}h"


def format_news_item(item: dict, seen: dict[str, float]) -> str:
    is_new = item_hash(item["title"]) not in seen
    tag = "НОВЕ" if is_new else "РАНІШЕ"
    fresh = freshness_badge(item.get("age_h"))
    src = item.get("source") or "Source"
    tier = {0: " | ОФІЦІЙНО", 1: ""}.get(item.get("tier", 1), " | НЕПЕРЕВІРЕНО")
    summary = f" — {item['summary']}" if item.get("summary") else ""
    return f"[{tag} | {fresh} | {src}{tier}] {item['title']}{summary}"


def tv_rating_label(score: float | None) -> str:
    if score is None:
        return "N/A"
    if score >= 0.5:
        return "STRONG_BUY"
    if score >= 0.1:
        return "BUY"
    if score > -0.1:
        return "NEUTRAL"
    if score > -0.5:
        return "SELL"
    return "STRONG_SELL"


def calc_order_plan(
    price: float,
    ema20: float,
    rsi: float,
    atr_pct: float,
    sup_48: float,
    res_48: float,
    chg_short: float,
    currency: str,
    bid: float | None = None,
    ask: float | None = None,
    quote_vol_24h: float | None = None,
) -> dict:
    if chg_short >= 6.0 or rsi >= 60.0:
        entry_mode = "орієнтир відкату"
        mid_wave = (sup_48 + price) / 2.0
        raw_entry = min(price * 0.965, max(ema20, mid_wave))
        raw_entry = max(raw_entry, sup_48 * 1.02)
        if raw_entry >= price * 0.98:
            raw_entry = price * 0.94
    else:
        entry_mode = "орієнтир біля поточної"
        ref_bid = bid if (bid and 0 < bid < price) else price * 0.992
        raw_entry = min(price * 0.994, max(ref_bid, ema20 if ema20 < price * 0.995 else ref_bid))

    entry = r_price(raw_entry, price)
    atr_abs = entry * (max(atr_pct, 1.5) / 100.0)

    raw_sl = min(entry * 0.955, max(sup_48 * 0.985, entry - 1.8 * atr_abs))
    raw_sl = max(entry * 0.90, min(entry * 0.965, raw_sl))
    sl = r_price(raw_sl, price)

    risk = max(entry - sl, entry * 0.03)
    tp_rr = entry + 2.2 * risk
    raw_tp = min(entry + 3.5 * risk, max(tp_rr, res_48 * 0.99)) if res_48 > entry * 1.06 else tp_rr
    tp = r_price(raw_tp, price)

    rr = round((tp - entry) / risk, 1)
    upside_pct = round((tp / entry - 1) * 100, 1)
    risk_pct = round((1 - sl / entry) * 100, 1)
    entry_diff_pct = round((entry / price - 1) * 100, 1)

    spread_pct = None
    liq_warn = ""
    if bid and ask and ask > 0:
        spread_pct = round((ask - bid) / ask * 100, 2)
        if spread_pct > 0.7:
            liq_warn = f"високий спред {spread_pct}%"
    if quote_vol_24h is not None and quote_vol_24h < 60_000:
        vol_k = int(quote_vol_24h / 1000)
        liq_warn = (liq_warn + "; " if liq_warn else "") + f"тонкий стакан (~{vol_k}k EUR/24h)"

    summary = (
        f"{entry_mode}: {entry} {currency} ({entry_diff_pct:+.1f}%) | "
        f"Стоп: {sl} (-{risk_pct}%) | Ціль: {tp} (+{upside_pct}%) | R:R {rr}:1"
    )
    if spread_pct is not None:
        summary += f" | Спред {spread_pct}%"
    if liq_warn:
        summary += f" | {liq_warn}"

    return {
        "mode": entry_mode,
        "entry": entry,
        "sl": sl,
        "tp": tp,
        "rr": rr,
        "spread_pct": spread_pct,
        "quote_vol_24h": quote_vol_24h,
        "liq_warn": liq_warn,
        "summary": summary,
    }


def compute_final_verdict(
    m: dict,
    tv_item: dict | None,
    news_items: list[dict],
    early_reason: str = "",
    macro_days_near: int | None = None,
) -> dict:
    """Пріоритет: 0 — теза росту зі звітів, 1 — технічний кандидат, 2 — ліміт на відкат / теза без входу,
    3 — спостерігати, 4 — не входити. Технічні індикатори для тези визначають лише точку входу."""
    rsi = m["rsi"]
    chg = m["chg_short"]
    st = m["status"]
    plan = m["order_plan"]
    qv = plan.get("quote_vol_24h")
    spread = plan.get("spread_pct")
    thesis = m.get("thesis") or {}
    has_thesis = thesis.get("state") == "ріст"
    thesis_against = thesis.get("state") == "проти"

    def out(status: str, tag: str, show: bool, prio: int, basis: str = "ТЕХНІКА") -> dict:
        if show and thesis.get("miss"):
            tag += "; увага: останній звіт нижче прогнозу"
        return {"status": status, "tag": tag, "show_order": show, "priority": prio, "basis": basis}

    danger = has_danger_news(news_items)
    if danger:
        return out("НЕ ВХОДИТИ", danger, False, 4)

    earn_days = m.get("earn_days")
    if earn_days is not None and 0 <= earn_days <= 2:
        if has_thesis:
            return out("ТЕЗА РОСТУ: ЧЕКАТИ ЗВІТ", f"звіт через {earn_days} дн., результат невідомий", False, 2, "ЗВІТ")
        return out("СПОСТЕРІГАТИ", f"звіт через {earn_days} дн.", False, 3)

    today_date = datetime.now(TZ).date()
    for d_str, ev_label in ASSET_EVENT_BLOCKS.get(m["id"], []):
        try:
            days_ev = (datetime.strptime(d_str, "%Y-%m-%d").date() - today_date).days
            if 0 <= days_ev <= 2:
                return out("СПОСТЕРІГАТИ", f"{ev_label} через {days_ev} дн.", False, 3)
        except ValueError:
            pass

    if m["category"] == "crypto" and qv is not None and qv < 60_000:
        return out("СПОСТЕРІГАТИ", f"тонкий стакан (~{int(qv/1000)}k EUR/24h)", False, 3)

    if spread is not None and spread > 0.8:
        return out("СПОСТЕРІГАТИ", f"високий спред {spread}%", False, 3)

    if has_thesis:
        kind = thesis.get("kind") or "ЗВІТ"
        if "СЛАБКИЙ / СПАДНИЙ ФОН" in st:
            return out("ТЕЗА РОСТУ: ЧЕКАТИ РОЗВОРОТУ", f"{kind}; ціна нижче EMA20/50", False, 2, kind)
        if macro_days_near is not None and macro_days_near <= 1:
            return out("ТЕЗА РОСТУ: СПОСТЕРІГАТИ", f"{kind}; макро-подія сьогодні/завтра", False, 2, kind)
        if rsi > 70.0 or chg >= 6.0:
            return out("ТЕЗА РОСТУ: ЛІМІТ НА ВІДКАТ", f"{kind}; після стрибка вхід лише дешевше", True, 0, kind)
        return out("ТЕЗА РОСТУ: ЛІМІТ-ОРДЕР", kind, True, 0, kind)

    if rsi > 70.0:
        return out("НЕ ВХОДИТИ", f"перегріто (RSI {rsi})", False, 4)

    if "СЛАБКИЙ / СПАДНИЙ ФОН" in st or "ПЕРЕПРОДАНО" in st:
        return out("НЕ ВХОДИТИ", "спадний тренд (ціна нижче EMA20/50)", False, 4)

    if macro_days_near is not None and macro_days_near <= 1:
        return out("СПОСТЕРІГАТИ", "макро-подія сьогодні/завтра", False, 3)

    is_tv_bull = bool(tv_item and tv_item.get("tv_label") in ("STRONG_BUY", "BUY"))
    tech_signal = bool(early_reason or "ЗДОРОВИЙ" in st or "ПРОБУДЖЕННЯ" in st or is_tv_bull)
    basis = "РАННІЙ" if early_reason else ("ТЕХНІКА" if ("ЗДОРОВИЙ" in st or "ПРОБУДЖЕННЯ" in st) else "TV")

    if tech_signal and thesis_against:
        return out("СПОСТЕРІГАТИ", "техніка є, але звіти/прогнози проти", False, 3)

    if chg >= 6.0 or rsi >= 60.0:
        if tech_signal:
            return out("ЛІМІТ НА ВІДКАТ", "ріст уже був, вхід лише дешевше", True, 2, basis)
        return out("СПОСТЕРІГАТИ", "перегріто без сильного сигналу", False, 3)

    if tech_signal:
        tag = early_reason or (f"TV {tv_item['tv_label']}" if is_tv_bull else st.split(" (")[0])
        return out("КАНДИДАТ: ЛІМІТ-ОРДЕР", tag, True, 1, basis)

    return out("СПОСТЕРІГАТИ", "боковик без тригера", False, 3)


def fetch_tv_strong_buy_stocks(limit: int = 10) -> tuple[list[dict], str]:
    items = []
    try:
        payload = {
            "filter": [
                {"left": "exchange", "operation": "in_range", "right": ["NASDAQ", "NYSE"]},
                {"left": "type", "operation": "equal", "right": "stock"},
                {"left": "market_cap_basic", "operation": "egreater", "right": 5_000_000_000},
                {"left": "average_volume_10d_calc", "operation": "egreater", "right": 1_000_000},
                {"left": "Recommend.All", "operation": "egreater", "right": 0.1},
            ],
            "options": {"lang": "en"},
            "columns": ["name", "description", "close", "change", "RSI", "Recommend.All", "market_cap_basic", "exchange"],
            "sort": {"sortBy": "Recommend.All", "sortOrder": "desc"},
            "range": [0, 35],
        }
        r = requests.post("https://scanner.tradingview.com/america/scan", json=payload, headers=TV_HEADERS, timeout=12)
        if not r.ok:
            return [], f"HTTP {r.status_code}"
        seen_tickers = set()
        for row in r.json().get("data") or []:
            d = row.get("d") or []
            if len(d) < 8 or d[0] is None or d[5] is None:
                continue
            ticker = str(d[0]).strip()
            if "." in ticker or "/" in ticker or ticker in seen_tickers:
                continue
            seen_tickers.add(ticker)
            rec = round(float(d[5]), 2)
            items.append({
                "ticker": ticker,
                "name": clean_text(str(d[1] or ticker), 40),
                "price": round(float(d[2] or 0), 2),
                "change": round(float(d[3] or 0), 2),
                "rsi": round(float(d[4] or 50), 1),
                "tv_score": rec,
                "tv_label": tv_rating_label(rec),
                "exchange": str(d[7] or ""),
            })
            if len(items) >= limit:
                break
        return items, ""
    except Exception as exc:
        msg = safe(exc)
        print(f"[WARN] TV stock scan error: {msg}")
        return [], msg[:80]


def fetch_tv_strong_buy_crypto(exchange, kraken_tickers: dict, limit: int = 10) -> tuple[list[dict], str]:
    items = []
    try:
        payload = {
            "filter": [
                {"left": "exchange", "operation": "equal", "right": "KRAKEN"},
                {"left": "Recommend.All", "operation": "egreater", "right": 0.1},
            ],
            "options": {"lang": "en"},
            "columns": ["name", "description", "close", "change", "RSI", "Recommend.All", "Recommend.All|240"],
            "sort": {"sortBy": "Recommend.All", "sortOrder": "desc"},
            "range": [0, 150],
        }
        r = requests.post("https://scanner.tradingview.com/crypto/scan", json=payload, headers=TV_HEADERS, timeout=12)
        if not r.ok:
            return [], f"HTTP {r.status_code}"

        seen_pairs = set()
        for row in r.json().get("data") or []:
            d = row.get("d") or []
            if len(d) < 6 or not d[0] or d[5] is None:
                continue
            raw_sym = str(d[0]).strip().upper()
            if not raw_sym.endswith("EUR"):
                continue
            base = raw_sym[:-3]
            if not base or base in STABLECOINS or "EUR" in base or "USD" in base:
                continue
            pair = f"{base}/EUR"
            if pair in seen_pairs:
                continue

            tk_info = kraken_tickers.get(pair)
            qv = 0.0
            if tk_info:
                qv = float(tk_info.get("quoteVolume") or 0) or (
                    float(tk_info.get("baseVolume") or 0) * float(tk_info.get("last") or 0)
                )
                if qv < 30000:
                    continue
            elif kraken_tickers:
                continue

            seen_pairs.add(pair)
            rec_1d = round(float(d[5]), 2)
            rec_4h = round(float(d[6]), 2) if len(d) > 6 and d[6] is not None else None
            items.append({
                "symbol": pair,
                "base": base,
                "name": COMMON_COIN_NAMES.get(base) or clean_text(str(d[1] or base).replace(" / Euro", ""), 35),
                "price": r_price(float(d[2] or 0), float(d[2] or 1)),
                "change": round(float(d[3] or 0), 2),
                "rsi": round(float(d[4] or 50), 1),
                "tv_score": rec_1d,
                "tv_4h": rec_4h,
                "tv_label": tv_rating_label(rec_1d),
            })
            if len(items) >= limit:
                break
        return items, ""
    except Exception as exc:
        msg = safe(exc)
        print(f"[WARN] TV crypto scan error: {msg}")
        return [], msg[:80]


def parse_json_list(val) -> list:
    if isinstance(val, list):
        return val
    if isinstance(val, str):
        try:
            parsed = json.loads(val)
            return parsed if isinstance(parsed, list) else []
        except Exception:
            return []
    return []


def parse_kalshi_prob(m: dict) -> float | None:
    for key in ("last_price_dollars", "yes_bid_dollars", "yes_ask_dollars"):
        v = m.get(key)
        if v is not None:
            try:
                pr = float(v) * 100
                if 0 < pr < 100:
                    return round(pr, 1)
            except Exception:
                pass
    for key in ("last_price", "yes_bid"):
        v = m.get(key)
        if v is not None:
            try:
                pr = float(v)
                if 0 < pr < 100:
                    return round(pr, 1)
            except Exception:
                pass
    return None


def fetch_kalshi_odds() -> list[str]:
    out = []
    for series, label in [("KXFEDDECISION", "Kalshi ФРС"), ("KXCPI", "Kalshi CPI"), ("KXRECSSNBER", "Kalshi Рецесія")]:
        try:
            r = requests.get(
                "https://external-api.kalshi.com/trade-api/v2/markets",
                params={"series_ticker": series, "status": "open", "limit": 8},
                timeout=8,
                headers=HEADERS,
            )
            if not r.ok:
                continue
            parsed = []
            for m in (r.json().get("markets") or []):
                prob = parse_kalshi_prob(m)
                if prob is None or prob < 2.0:
                    continue
                name = clean_text(m.get("yes_sub_title") or m.get("subtitle") or m.get("title") or m.get("ticker"), 55)
                parsed.append((prob, f"{name}: {prob}%"))
            if parsed:
                parsed.sort(key=lambda x: x[0], reverse=True)
                out.append(f"{label}: " + ", ".join(x[1] for x in parsed[:3]))
        except Exception as exc:
            print(f"[WARN] Kalshi error ({series}): {safe(exc)}")
    return out


def fetch_polymarket_odds() -> list[str]:
    results = []
    seen_slugs = set()
    for q in POLYMARKET_QUERIES:
        try:
            r = requests.get(
                "https://gamma-api.polymarket.com/public-search",
                params={"q": q, "events_status": "active", "limit_per_type": 5},
                timeout=5,
                headers=HEADERS,
            )
            if not r.ok:
                continue
            events = r.json().get("events") or []
            events.sort(key=lambda e: float(e.get("volume") or 0), reverse=True)
            added = 0
            for ev in events:
                slug = ev.get("slug") or ev.get("title")
                if not slug or slug in seen_slugs:
                    continue
                vol = float(ev.get("volume") or 0)
                if vol < 10000:
                    continue
                active_markets = [m for m in (ev.get("markets") or []) if not m.get("closed")]
                if not active_markets:
                    continue
                odds_parts = []
                for m in active_markets:
                    prices = parse_json_list(m.get("outcomePrices"))
                    outcomes = parse_json_list(m.get("outcomes"))
                    if not prices or not outcomes:
                        continue
                    try:
                        yes_p = round(float(prices[0]) * 100, 1)
                    except Exception:
                        continue
                    label = outcomes[0] if len(active_markets) == 1 else (m.get("groupItemTitle") or outcomes[0] or "").strip()
                    if yes_p >= 1.0:
                        odds_parts.append((yes_p, f"{label}: {yes_p}%"))
                if not odds_parts:
                    continue
                odds_parts.sort(key=lambda x: x[0], reverse=True)
                top_odds = ", ".join(p[1] for p in odds_parts[:3])
                vol_k = f"${int(vol / 1000)}k" if vol < 1_000_000 else f"${vol / 1_000_000:.1f}M"
                results.append(f"{clean_text(ev.get('title') or '', 90)} -> {top_odds} (Vol {vol_k})")
                seen_slugs.add(slug)
                added += 1
                if added >= 2:
                    break
        except requests.exceptions.ConnectTimeout:
            print(f"[WARN] Polymarket timeout ({q}) — skipping remaining queries.")
            break
        except Exception as exc:
            print(f"[WARN] Polymarket error ({q}): {safe(exc)}")
    if not results:
        results.extend(fetch_kalshi_odds())
    return results[:8]


def load_scheduled_events() -> list[tuple[str, str]]:
    """Вбудований календар + data/events.json ([["2027-04-01", "опис"], ...] або [{"date":..,"desc":..}])."""
    events = list(SCHEDULED_EVENTS)
    try:
        if EVENTS_FILE.exists():
            for it in json.loads(EVENTS_FILE.read_text(encoding="utf-8")):
                d_str, desc = (it.get("date"), it.get("desc")) if isinstance(it, dict) else (it[0], it[1])
                datetime.strptime(str(d_str), "%Y-%m-%d")
                events.append((str(d_str), str(desc)))
    except Exception as exc:
        print(f"[WARN] events.json error: {safe(exc)}")
    return sorted(set(events))


def get_upcoming_events(days_ahead: int = 21) -> tuple[list[str], int | None, str]:
    today = datetime.now(TZ).date()
    alerts = []
    nearest_macro_days = None
    events = load_scheduled_events()
    for date_str, desc in events:
        ev_date = datetime.strptime(date_str, "%Y-%m-%d").date()
        days_left = (ev_date - today).days
        if 0 <= days_left <= days_ahead:
            when = "СЬОГОДНІ" if days_left == 0 else ("ЗАВТРА" if days_left == 1 else f"через {days_left} дн.")
            alerts.append(f"{date_str} ({when}): {desc}")
            if any(mk in desc for mk in MACRO_EVENT_MARKERS) and (nearest_macro_days is None or days_left < nearest_macro_days):
                nearest_macro_days = days_left
    stale_warn = ""
    last_date = max((datetime.strptime(d, "%Y-%m-%d").date() for d, _ in events), default=today)
    if (last_date - today).days < days_ahead:
        stale_warn = f"Календар подій закінчується {last_date}: додайте нові дати в data/events.json"
    return alerts, nearest_macro_days, stale_warn


def fetch_official_macro_news(max_age_hours: float = 72.0) -> list[dict]:
    items = []
    for source_name, url in OFFICIAL_INSTITUTIONAL_FEEDS:
        try:
            resp = requests.get(url, timeout=10, headers=HEADERS)
            if not resp.ok:
                continue
            feed = feedparser.parse(resp.text)
            for entry in feed.entries[:8]:
                title = clean_text(getattr(entry, "title", ""), 180)
                if not title or is_spam(title, source_name):
                    continue
                age_h = parse_age_hours(entry)
                if age_h is not None and age_h > max_age_hours:
                    continue
                summary = clean_text(getattr(entry, "summary", "") or getattr(entry, "description", ""), 140)
                items.append({
                    "title": title, "summary": summary, "source": source_name, "age_h": age_h, "tier": 1,
                    "link": safe_link(getattr(entry, "link", "")),
                })
        except Exception as exc:
            print(f"[WARN] Official feed error ({source_name}): {safe(exc)}")
    items.sort(key=lambda x: (0 if has_high_signal(x["title"], x["summary"]) else 1, x["age_h"] if x["age_h"] is not None else 999))
    return items[:10]


def fetch_official_project_news(max_age_hours: float = 168.0) -> list[dict]:
    """Офіційні блоги проєктів (tier 0). Блоги пишуть рідше за ЗМІ, тому вікно 7 днів."""
    items = []
    for source_name, url, bases in OFFICIAL_PROJECT_FEEDS:
        try:
            resp = requests.get(url, timeout=10, headers=BROWSER_HEADERS)
            if not resp.ok:
                print(f"[WARN] Project feed {source_name}: HTTP {resp.status_code}")
                continue
            feed = feedparser.parse(resp.text)
            for entry in feed.entries[:15]:
                title = clean_text(getattr(entry, "title", ""), 180)
                if not title:
                    continue
                age_h = parse_age_hours(entry)
                if age_h is None or age_h > max_age_hours:
                    continue
                items.append({
                    "title": title,
                    "summary": clean_text(getattr(entry, "summary", "") or "", 140),
                    "source": source_name,
                    "age_h": age_h,
                    "tier": 0,
                    "link": safe_link(getattr(entry, "link", "")),
                    "bases": bases,
                })
        except Exception as exc:
            print(f"[WARN] Project feed error ({source_name}): {safe(exc)}")
    return items


def title_mentions_asset(title: str, base: str, name: str) -> bool:
    """Заголовок справді про актив: тикер (з урахуванням регістру), основне слово назви або відомий синонім.
    Відсікає збіги на кшталт TRUST -> 'bond market trust' або NEAR -> 'near-term'."""
    if re.search(rf"(?<![A-Za-z0-9]){re.escape(base)}(?![A-Za-z0-9])", title):
        return True
    words = [w for w in re.split(r"[\s,()/]+", NAME_SUFFIXES_RE.sub(" ", name or "")) if len(w) >= 3]
    if words and words[0].upper() != base.upper() and re.search(rf"\b{re.escape(words[0])}\b", title, re.I):
        return True
    return any(re.search(rf"\b{re.escape(a)}\b", title, re.I) for a in ASSET_ALIASES.get(base, []))


def filter_relevant(items: list[dict], base: str, name: str) -> list[dict]:
    return [it for it in items if title_mentions_asset(it["title"], base, name)]


def crypto_news_queries(name: str, base: str) -> tuple[str, str]:
    if name and name.lower() != base.lower():
        return f'"{name}" OR ("{base}" crypto)', f'"{name}" crypto'
    return f'"{base}" (crypto OR token OR blockchain)', f'"{base}" crypto'


def match_project_news(items: list[dict], base: str, name: str) -> list[dict]:
    out = []
    for it in items:
        bases = it.get("bases")
        if bases is not None:
            if base in bases:
                out.append(it)
        elif title_mentions_asset(it["title"], base, name):
            out.append(it)
    return out


def fetch_google_news(query: str, trusted_only: bool = True, limit: int = 3, max_age_hours: float = 72.0, raw_mode: bool = False) -> list[dict]:
    items = []
    try:
        if raw_mode:
            full_q = f"{query} when:3d"
        elif trusted_only:
            full_q = f"({query}) ({TRUSTED_DOMAINS}) when:3d"
        else:
            full_q = f"({query}) (ETF OR SEC OR unlock OR upgrade OR testnet OR mainnet OR partnership OR hack OR exploit OR earnings OR quantum) when:3d"
        encoded = urllib.parse.quote(full_q)
        url = f"https://news.google.com/rss/search?q={encoded}&hl=en-US&gl=US&ceid=US:en"
        resp = requests.get(url, timeout=10, headers=HEADERS)
        feed = feedparser.parse(resp.text)
        for entry in feed.entries[:10]:
            raw_title = clean_text(getattr(entry, "title", ""), 200)
            if not raw_title:
                continue
            if " - " in raw_title:
                title_part, source = raw_title.rsplit(" - ", 1)
            else:
                title_part, source = raw_title, ""
            if is_spam(title_part, source):
                continue
            age_h = parse_age_hours(entry)
            if age_h is not None and age_h > max_age_hours:
                continue
            items.append({
                "title": title_part.strip(),
                "summary": "",
                "source": source.strip() or ("Tier-1" if trusted_only else "Web"),
                "age_h": age_h,
                "tier": 1 if (trusted_only and not raw_mode) else 2,
                "link": safe_link(getattr(entry, "link", "")),
            })
            if len(items) >= limit:
                break
    except Exception as exc:
        print(f"[WARN] Google RSS error: {safe(exc)}")
    return items


def fetch_stock_yf_trusted_news(ticker: str, limit: int = 3, max_age_hours: float = 72.0) -> list[dict]:
    items = []
    try:
        raw_items = yf.Ticker(ticker).news or []
        now_utc = datetime.now(timezone.utc)
        for raw in raw_items[:10]:
            content = raw.get("content") or {}
            title = clean_text(content.get("title") or raw.get("title") or "", 180)
            if not title:
                continue
            provider = ((content.get("provider") or {}).get("displayName") or raw.get("publisher") or "").strip()
            if is_spam(title, provider):
                continue
            if not TRUSTED_YF_PUBLISHERS_RE.search(provider):
                continue
            age_h = None
            pub_date = content.get("pubDate")
            if pub_date:
                try:
                    dt = datetime.fromisoformat(pub_date.replace("Z", "+00:00"))
                    age_h = max(0.0, (now_utc - dt).total_seconds() / 3600.0)
                except Exception:
                    pass
            elif raw.get("providerPublishTime"):
                age_h = max(0.0, (time.time() - float(raw["providerPublishTime"])) / 3600.0)
            if age_h is not None and age_h > max_age_hours:
                continue
            summary = clean_text(content.get("summary") or "", 130)
            link = safe_link(
                (content.get("canonicalUrl") or {}).get("url")
                or (content.get("clickThroughUrl") or {}).get("url")
                or raw.get("link")
            )
            items.append({"title": title, "summary": summary, "source": provider or "Yahoo/Wire", "age_h": age_h, "tier": 1, "link": link})
            if len(items) >= limit:
                break
    except Exception:
        pass
    return items


def get_stock_calendar_note(ticker: str) -> tuple[str, int | None]:
    """Повертає (примітка, днів до найближчого звіту або None)."""
    try:
        cal = yf.Ticker(ticker).calendar
        if not isinstance(cal, dict):
            return "", None
        today = datetime.now(NY_TZ).date()
        notes = []
        earn_days = None
        edates = cal.get("Earnings Date") or []
        future_ed = [d.date() if isinstance(d, datetime) else d for d in edates]
        future_ed = [d for d in future_ed if isinstance(d, date) and d >= today]
        if future_ed:
            nearest = min(future_ed)
            earn_days = (nearest - today).days
            if earn_days <= 14:
                notes.append(f"Звіт через {earn_days} дн. ({nearest})")
        ex_div = cal.get("Ex-Dividend Date")
        if ex_div:
            exd = ex_div.date() if isinstance(ex_div, datetime) else ex_div
            dl_div = (exd - today).days
            if 0 <= dl_div <= 7:
                notes.append(f"Ex-Div через {dl_div} дн.")
        return "; ".join(notes), earn_days
    except Exception:
        return "", None


def get_stock_events_and_52w(ticker: str, df: pd.DataFrame, price: float, is_etf: bool = False) -> tuple[str, int | None]:
    notes = []
    earn_days = None
    if not is_etf:
        cal_note, earn_days = get_stock_calendar_note(ticker)
        if cal_note:
            notes.append(cal_note)
    try:
        high_52w = float(df["High"].max())
        low_52w = float(df["Low"].min())
        if high_52w > 0 and (high_52w - price) / high_52w <= 0.03:
            notes.append("біля 52W макс")
        elif low_52w > 0 and (price - low_52w) / low_52w <= 0.05:
            notes.append("біля 52W мін")
    except Exception:
        pass
    return "; ".join(notes), earn_days


# ---------- Звіти та прогнози аналітиків (акції) ----------

_FUND_CACHE: dict[str, tuple[float, dict]] = {}
_FUND_CACHE_TTL = 3 * 3600
_SEC_CIK: dict[str, int] | None = None
_SEC_LOCK = threading.Lock()


def _num(val) -> float | None:
    try:
        f = float(val)
        return None if math.isnan(f) or math.isinf(f) else f
    except (TypeError, ValueError):
        return None


def _yf_attr(t, name: str):
    for attempt in range(2):
        try:
            return getattr(t, name)
        except Exception as exc:
            if "locked" in str(exc).lower() and attempt == 0:
                time.sleep(1.0)
                continue
            print(f"[WARN] yfinance {t.ticker}.{name}: {safe(exc)}")
            return None
    return None


def sec_cik_for(ticker: str) -> int | None:
    global _SEC_CIK
    with _SEC_LOCK:
        if _SEC_CIK is None:
            data = None
            try:
                if SEC_TICKERS_FILE.exists() and time.time() - SEC_TICKERS_FILE.stat().st_mtime < 7 * 86400:
                    data = json.loads(SEC_TICKERS_FILE.read_text(encoding="utf-8"))
            except Exception:
                data = None
            if data is None:
                try:
                    r = requests.get("https://www.sec.gov/files/company_tickers.json", headers={"User-Agent": SEC_USER_AGENT}, timeout=15)
                    if r.ok:
                        data = r.json()
                        try:
                            DATA_DIR.mkdir(parents=True, exist_ok=True)
                            SEC_TICKERS_FILE.write_text(r.text, encoding="utf-8")
                        except Exception:
                            pass
                    else:
                        print(f"[WARN] SEC tickers: HTTP {r.status_code}")
                except Exception as exc:
                    print(f"[WARN] SEC tickers error: {safe(exc)}")
            if not data:
                return None  # не кешуємо невдачу — спробуємо при наступному виклику
            _SEC_CIK = {str(v.get("ticker", "")).upper(): int(v["cik_str"]) for v in data.values() if v.get("cik_str")}
        return _SEC_CIK.get(ticker.upper().replace(".", "-"))


def fetch_sec_earnings_8k(ticker: str, max_age_days: int = 120) -> dict | None:
    """Останній 8-K з Item 2.02 (Results of Operations) — першоджерело квартального звіту."""
    cik = sec_cik_for(ticker)
    if not cik:
        return None
    try:
        r = requests.get(f"https://data.sec.gov/submissions/CIK{cik:010d}.json", headers={"User-Agent": SEC_USER_AGENT}, timeout=15)
        if not r.ok:
            return None
        rec = (r.json().get("filings") or {}).get("recent") or {}
        forms, dates = rec.get("form") or [], rec.get("filingDate") or []
        items, accs = rec.get("items") or [], rec.get("accessionNumber") or []
        today = datetime.now(NY_TZ).date()
        for i, form in enumerate(forms):
            if i >= len(dates) or i >= len(accs):
                break
            age = (today - date.fromisoformat(dates[i])).days
            if age > max_age_days:
                break  # список відсортовано від нових до старих
            if form in ("8-K", "8-K/A") and "2.02" in str(items[i] if i < len(items) else ""):
                acc = accs[i]
                return {
                    "date": dates[i],
                    "url": f"https://www.sec.gov/Archives/edgar/data/{cik}/{acc.replace('-', '')}/{acc}-index.htm",
                }
    except Exception as exc:
        print(f"[WARN] SEC submissions {ticker}: {safe(exc)}")
    return None


def fetch_stock_fundamentals(ticker: str) -> dict:
    cached = _FUND_CACHE.get(ticker)
    if cached and time.time() - cached[0] < _FUND_CACHE_TTL:
        return cached[1]

    t = yf.Ticker(ticker)
    f: dict = {}
    today = datetime.now(NY_TZ).date()

    # 1. Останній звіт: факт EPS проти консенсусу
    ed = _yf_attr(t, "earnings_dates")
    if isinstance(ed, pd.DataFrame) and not ed.empty and "Reported EPS" in ed.columns:
        past = ed.dropna(subset=["Reported EPS"]).sort_index()
        if not past.empty:
            ix, row = past.index[-1], past.iloc[-1]
            rep_date = ix.date() if hasattr(ix, "date") else ix
            f["report_date"] = rep_date.isoformat()
            f["days_since_report"] = (today - rep_date).days
            f["eps_actual"] = _num(row.get("Reported EPS"))
            f["eps_estimate"] = _num(row.get("EPS Estimate"))
            f["eps_surprise_pct"] = _num(row.get("Surprise(%)"))
    if f.get("eps_actual") is None:
        eh = _yf_attr(t, "earnings_history")
        if isinstance(eh, pd.DataFrame) and not eh.empty:
            row = eh.sort_index().iloc[-1]
            f["eps_actual"] = _num(row.get("epsActual"))
            f["eps_estimate"] = _num(row.get("epsEstimate"))
            sp = _num(row.get("surprisePercent"))
            f["eps_surprise_pct"] = round(sp * 100, 2) if sp is not None else None
    if f.get("eps_surprise_pct") is None and f.get("eps_actual") is not None and f.get("eps_estimate"):
        f["eps_surprise_pct"] = round((f["eps_actual"] - f["eps_estimate"]) / abs(f["eps_estimate"]) * 100, 2)

    # 2. Зміна консенсус-прогнозу EPS за 30 днів і кількість переглядів
    tr = _yf_attr(t, "eps_trend")
    if isinstance(tr, pd.DataFrame):
        for period in ("0y", "0q"):
            if period not in tr.index:
                continue
            cur, ago = _num(tr.loc[period].get("current")), _num(tr.loc[period].get("30daysAgo"))
            if cur is not None and ago is not None and ago > 0:
                f["eps_rev_30d_pct"] = round((cur / ago - 1) * 100, 1)
                f["eps_rev_period"] = "рік" if period == "0y" else "квартал"
                break
    rv = _yf_attr(t, "eps_revisions")
    if isinstance(rv, pd.DataFrame):
        for period in ("0y", "0q"):
            if period in rv.index:
                up, down = _num(rv.loc[period].get("upLast30days")), _num(rv.loc[period].get("downLast30days"))
                if up is not None and down is not None:
                    f["rev_up_30d"], f["rev_down_30d"] = int(up), int(down)
                    break

    # 3. Дії аналітиків за 14 днів
    ud = _yf_attr(t, "upgrades_downgrades")
    if isinstance(ud, pd.DataFrame) and not ud.empty:
        idx = pd.to_datetime(ud.index)
        if idx.tz is not None:
            idx = idx.tz_localize(None)
        recent = ud[idx >= pd.Timestamp(datetime.now() - timedelta(days=14))]
        action = recent.get("Action", pd.Series(dtype=str)).astype(str).str.lower()
        pt_act = recent.get("priceTargetAction", pd.Series(dtype=str)).astype(str).str.lower()
        f["analyst_up_14d"] = int((action == "up").sum())
        f["analyst_down_14d"] = int((action == "down").sum())
        f["pt_raise_14d"] = int((pt_act == "raises").sum())
        f["pt_cut_14d"] = int((pt_act == "lowers").sum())
        notes = []
        for gd, r in recent.head(4).iterrows():
            cur_pt, prior_pt = _num(r.get("currentPriceTarget")), _num(r.get("priorPriceTarget"))
            pt = f", ціль {prior_pt:g}->{cur_pt:g}" if cur_pt and prior_pt else (f", ціль {cur_pt:g}" if cur_pt else "")
            grade = f"{r.get('FromGrade') or '—'}->{r.get('ToGrade') or '—'}"
            notes.append(f"{pd.Timestamp(gd).date()} {r.get('Firm')}: {grade}{pt}")
        f["analyst_notes"] = notes

    # 4. Ріст виручки і консенсус-ціль
    info = _yf_attr(t, "info") or {}
    f["revenue_growth"] = _num(info.get("revenueGrowth"))
    f["target_mean"] = _num(info.get("targetMeanPrice"))
    f["analyst_count"] = int(_num(info.get("numberOfAnalystOpinions")) or 0)

    # 5. Першоджерело: 8-K Item 2.02 у SEC EDGAR
    f["sec_8k"] = fetch_sec_earnings_8k(ticker)

    _FUND_CACHE[ticker] = (time.time(), f)
    return f


def assess_growth_thesis(f: dict, price: float) -> dict:
    """Теза росту лише з перевірених даних: звіт, перегляд прогнозів, дії аналітиків.
    state: 'ріст' | 'проти' | 'нейтрально'."""
    pro, con = [], []
    score = 0
    report_based = False
    miss = False

    sp, days = f.get("eps_surprise_pct"), f.get("days_since_report")
    recent_report = days is not None and days <= 45
    beat = recent_report and sp is not None and sp >= 3.0
    if recent_report and sp is not None:
        eps_txt = f"EPS {f['eps_actual']:g} проти прогнозу {f['eps_estimate']:g}" if f.get("eps_estimate") is not None else "EPS"
        if beat:
            score += 2
            report_based = True
            pro.append(f"звіт {f['report_date']}: {eps_txt} ({sp:+.1f}%)")
        elif sp <= -3.0:
            score -= 2
            miss = True
            con.append(f"звіт {f['report_date']}: {eps_txt} ({sp:+.1f}%)")

    rg = f.get("revenue_growth")
    if rg is not None:
        if rg >= 0.10:
            score += 1
            pro.append(f"виручка {rg * 100:+.0f}% р/р")
        elif rg < 0:
            score -= 1
            con.append(f"виручка {rg * 100:+.0f}% р/р")

    rev, up, down = f.get("eps_rev_30d_pct"), f.get("rev_up_30d"), f.get("rev_down_30d")
    rev_signal = 0
    if rev is not None and abs(rev) >= 1.0:
        rev_signal = 1 if rev > 0 else -1
    elif up is not None and down is not None and abs(up - down) >= 3:
        rev_signal = 1 if up > down else -1
    if rev_signal:
        parts = []
        if rev is not None:
            parts.append(f"консенсус EPS ({f.get('eps_rev_period', 'рік')}) за 30 дн. {rev:+.1f}%")
        if up is not None and down is not None:
            parts.append(f"переглядів вгору {up}, вниз {down}")
        (pro if rev_signal > 0 else con).append("; ".join(parts))
        score += rev_signal
        report_based = report_based or rev_signal > 0

    net = (f.get("analyst_up_14d", 0) + f.get("pt_raise_14d", 0)) - (f.get("analyst_down_14d", 0) + f.get("pt_cut_14d", 0))
    if abs(net) >= 2:
        txt = (
            f"аналітики за 14 дн.: рейтинг вгору {f.get('analyst_up_14d', 0)}/вниз {f.get('analyst_down_14d', 0)}, "
            f"ціль вгору {f.get('pt_raise_14d', 0)}/вниз {f.get('pt_cut_14d', 0)}"
        )
        (pro if net > 0 else con).append(txt)
        score += 1 if net > 0 else -1

    tgt, n = f.get("target_mean"), f.get("analyst_count", 0)
    if tgt and price > 0 and n >= 8:
        upside = (tgt / price - 1) * 100
        if upside >= 15:
            score += 1
            pro.append(f"середня ціль аналітиків {tgt:.2f} ({upside:+.0f}%, {n} аналітиків)")
        elif upside < 0:
            score -= 1
            con.append(f"ціна вища за середню ціль аналітиків {tgt:.2f} ({upside:+.0f}%)")

    if score >= 3 and report_based and not miss:
        state, kind = "ріст", ("ЗВІТ" if beat else "ПРОГНОЗИ")
    elif score <= -2:
        state, kind = "проти", None
    else:
        state, kind = "нейтрально", None
    return {"state": state, "kind": kind, "score": score, "pro": pro, "con": con, "miss": miss}


def fundamentals_facts(f: dict, price: float) -> list[str]:
    """Короткі факти для Telegram і промпту (тільки дані, без інтерпретацій)."""
    parts = []
    if f.get("eps_actual") is not None and f.get("eps_estimate") is not None:
        when = f"звіт {f['report_date']}" if f.get("report_date") else "останній звіт"
        sp = f.get("eps_surprise_pct")
        parts.append(f"{when}: EPS {f['eps_actual']:g} vs {f['eps_estimate']:g}" + (f" ({sp:+.1f}%)" if sp is not None else ""))
    if f.get("revenue_growth") is not None:
        parts.append(f"виручка {f['revenue_growth'] * 100:+.0f}% р/р")
    if f.get("eps_rev_30d_pct") is not None:
        rv = f"прогноз EPS 30д {f['eps_rev_30d_pct']:+.1f}%"
        if f.get("rev_up_30d") is not None:
            rv += f" (вгору {f['rev_up_30d']}, вниз {f['rev_down_30d']})"
        parts.append(rv)
    if any(f.get(k) for k in ("analyst_up_14d", "analyst_down_14d", "pt_raise_14d", "pt_cut_14d")):
        parts.append(
            f"аналітики 14д: рейтинг +{f.get('analyst_up_14d', 0)}/-{f.get('analyst_down_14d', 0)}, "
            f"ціль +{f.get('pt_raise_14d', 0)}/-{f.get('pt_cut_14d', 0)}"
        )
    if f.get("target_mean") and price > 0 and f.get("analyst_count"):
        parts.append(f"сер. ціль {f['target_mean']:.2f} ({(f['target_mean'] / price - 1) * 100:+.0f}%, {f['analyst_count']} ан.)")
    return parts


def calc_ema(series: pd.Series, span: int) -> pd.Series:
    return series.ewm(span=span, adjust=False).mean()


def calc_rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0, float("nan"))
    return (100 - (100 / (1 + rs))).fillna(50.0)


def calc_atr_pct(df: pd.DataFrame, period: int = 14) -> float:
    high = df["high"] if "high" in df else df["High"]
    low = df["low"] if "low" in df else df["Low"]
    close = df["close"] if "close" in df else df["Close"]
    prev_close = close.shift(1)
    tr = pd.concat([high - low, (high - prev_close).abs(), (low - prev_close).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / period, min_periods=period, adjust=False).mean().iloc[-1]
    last_close = float(close.iloc[-1]) or 1.0
    return round(float(atr) / last_close * 100, 2)


def is_bb_squeeze(close: pd.Series) -> bool:
    if len(close) < 45:
        return False
    sma20 = close.rolling(20).mean()
    std20 = close.rolling(20).std()
    bb_w = ((2 * std20) / sma20.replace(0, float("nan"))).dropna()
    if len(bb_w) < 25:
        return False
    return float(bb_w.iloc[-1]) <= float(bb_w.tail(40).quantile(0.15))


def classify_setup(price: float, ema20: float, ema50: float, rsi: float, chg_short: float, vol_ratio: float) -> str:
    if rsi > 68 or chg_short > 8.0:
        return "ПЕРЕГРІТО (не гнатися, чекати відкату)"
    if rsi < 30:
        return "ПЕРЕПРОДАНО (можливий відскок, але ризик падіння)"
    if price > ema50 and 35 <= rsi <= 58:
        return "ЗДОРОВИЙ ВІДКАТ У ТРЕНДІ (кандидат на приціл)"
    if price > ema20 and vol_ratio >= 1.4 and rsi <= 65:
        return "ПРОБУДЖЕННЯ НА ОБ'ЄМІ (перевірити новини)"
    if price < ema20 and price < ema50:
        return "СЛАБКИЙ / СПАДНИЙ ФОН"
    return "НЕЙТРАЛЬНО / БОКОВИК"


def fetch_crypto_metrics(exchange, pair: str, name: str, tk_info: dict | None = None) -> dict | None:
    try:
        ohlcv = exchange.fetch_ohlcv(pair, timeframe="4h", limit=120)
        df = pd.DataFrame(ohlcv, columns=["ts", "open", "high", "low", "close", "volume"])
        if len(df) < 56:
            return None

        closed = df.iloc[:-1]
        close = df["close"]
        price = float(close.iloc[-1])
        ema20_s = calc_ema(closed["close"], 20)
        ema50_s = calc_ema(closed["close"], 50)
        ema20 = float(ema20_s.iloc[-1])
        ema50 = float(ema50_s.iloc[-1])
        rsi = float(calc_rsi(closed["close"], 14).iloc[-1])
        atr_pct = calc_atr_pct(closed, 14)
        squeeze = is_bb_squeeze(closed["close"])

        chg_4h = (price / float(closed["close"].iloc[-1]) - 1) * 100
        chg_closed_4h = (float(closed["close"].iloc[-1]) / float(closed["close"].iloc[-2]) - 1) * 100
        chg_24h = (price / float(close.iloc[-7]) - 1) * 100
        chg_7d = (price / float(close.iloc[-43]) - 1) * 100

        avg_vol = float(closed["volume"].iloc[-21:-1].mean()) or 1.0
        vol_ratio = float(closed["volume"].iloc[-1]) / avg_vol

        plot_df = pd.DataFrame({
            "close": closed["close"].values,
            "high": closed["high"].values,
            "low": closed["low"].values,
            "ema20": ema20_s.values,
            "ema50": ema50_s.values,
        }).tail(48).reset_index(drop=True)

        sup_48 = float(plot_df["low"].min())
        res_48 = float(plot_df["high"].max())

        bid = tk_info.get("bid") if tk_info else None
        ask = tk_info.get("ask") if tk_info else None
        qv = None
        if tk_info:
            qv = float(tk_info.get("quoteVolume") or 0) or (
                float(tk_info.get("baseVolume") or 0) * float(tk_info.get("last") or 0)
            )

        order_plan = calc_order_plan(
            price, ema20, rsi, atr_pct, sup_48, res_48, chg_24h, "EUR", bid=bid, ask=ask, quote_vol_24h=qv
        )

        return {
            "id": pair,
            "base": pair.split("/")[0],
            "name": name,
            "category": "crypto",
            "type": "CRYPTO (Kraken 4h)",
            "price": r_price(price, price),
            "currency": "EUR",
            "chg_fast": round(chg_4h, 2),
            "chg_closed_4h": round(chg_closed_4h, 2),
            "chg_fast_label": "4h",
            "chg_short": round(chg_24h, 2),
            "chg_med": round(chg_7d, 2),
            "rel_strength": None,
            "rsi": round(rsi, 1),
            "atr_pct": atr_pct,
            "squeeze": squeeze,
            "ema20": r_price(ema20, price),
            "ema50": r_price(ema50, price),
            "vol_ratio": round(vol_ratio, 2),
            "sup_48": r_price(sup_48, price),
            "res_48": r_price(res_48, price),
            "event_warn": "",
            "earn_days": None,
            "exchange": "KRAKEN",
            "status": classify_setup(price, ema20, ema50, rsi, chg_24h, vol_ratio),
            "order_plan": order_plan,
            "plot_df": plot_df,
        }
    except Exception as exc:
        print(f"[WARN] Crypto {pair} error: {safe(exc)}")
        return None


def yf_history_retry(ticker: str, retries: int = 3, **kwargs):
    """yfinance.history із повтором, якщо кеш SQLite тимчасово заблокований паралельними потоками."""
    last_exc = None
    for attempt in range(retries):
        try:
            return yf.Ticker(ticker).history(**kwargs)
        except Exception as exc:
            last_exc = exc
            if "locked" not in str(exc).lower():
                raise
            time.sleep(1.0 + attempt)
    raise last_exc


def fetch_stock_metrics(ticker: str, name: str, exchange_name: str = "") -> dict | None:
    try:
        df = yf_history_retry(ticker, period="1y", interval="1d")
        if df.empty or len(df) < 56:
            return None

        close = df["Close"]
        vol = df["Volume"]
        price = float(close.iloc[-1])
        ema20_s = calc_ema(close, 20)
        ema50_s = calc_ema(close, 50)
        ema20 = float(ema20_s.iloc[-1])
        ema50 = float(ema50_s.iloc[-1])
        rsi = float(calc_rsi(close, 14).iloc[-1])
        atr_pct = calc_atr_pct(df, 14)

        chg_1d = (price / float(close.iloc[-2]) - 1) * 100
        chg_5d = (price / float(close.iloc[-6]) - 1) * 100

        ny_now = datetime.now(NY_TZ)
        is_us_open = ny_now.weekday() < 5 and (9, 30) <= (ny_now.hour, ny_now.minute) < (16, 0)
        last_bar_is_intraday = (df.index[-1].date() == ny_now.date()) and is_us_open
        if last_bar_is_intraday:
            avg_vol = float(vol.iloc[-22:-2].mean()) or 1.0
            vol_ratio = float(vol.iloc[-2]) / avg_vol
        else:
            avg_vol = float(vol.iloc[-21:-1].mean()) or 1.0
            vol_ratio = float(vol.iloc[-1]) / avg_vol

        plot_df = pd.DataFrame({
            "close": close.values,
            "high": df["High"].values,
            "low": df["Low"].values,
            "ema20": ema20_s.values,
            "ema50": ema50_s.values,
        }).tail(48).reset_index(drop=True)

        sup_48 = float(plot_df["low"].min())
        res_48 = float(plot_df["high"].max())
        order_plan = calc_order_plan(price, ema20, rsi, atr_pct, sup_48, res_48, chg_1d, "USD")
        event_warn, earn_days = get_stock_events_and_52w(ticker, df, price, is_etf=(ticker == "SPY"))

        return {
            "id": ticker,
            "base": ticker,
            "name": name,
            "category": "stock",
            "type": "STOCK/xStock (1D)",
            "price": round(price, 2),
            "currency": "USD",
            "chg_fast": round(chg_1d, 2),
            "chg_fast_label": "1D",
            "chg_short": round(chg_1d, 2),
            "chg_med": round(chg_5d, 2),
            "rel_strength": None,
            "rsi": round(rsi, 1),
            "atr_pct": atr_pct,
            "squeeze": False,
            "ema20": round(ema20, 2),
            "ema50": round(ema50, 2),
            "vol_ratio": round(vol_ratio, 2),
            "sup_48": round(sup_48, 2),
            "res_48": round(res_48, 2),
            "event_warn": event_warn,
            "earn_days": earn_days,
            "exchange": exchange_name,
            "status": classify_setup(price, ema20, ema50, rsi, chg_1d, vol_ratio),
            "order_plan": order_plan,
            "plot_df": plot_df,
        }
    except Exception as exc:
        print(f"[WARN] Stock {ticker} error: {safe(exc)}")
        return None


def detect_early_breakout_candidates(exchange, kraken_tickers: dict, limit_pairs: int = 35) -> list[dict]:
    try:
        if not exchange.markets:
            exchange.load_markets()
    except Exception:
        pass
    candidates = []
    liquid_pairs = []
    for pair, info in kraken_tickers.items():
        if not pair.endswith("/EUR"):
            continue
        base = pair.split("/")[0]
        if base in STABLECOINS or "EUR" in base or "USD" in base:
            continue
        qv = float(info.get("quoteVolume") or 0) or (
            float(info.get("baseVolume") or 0) * float(info.get("last") or 0)
        )
        if qv >= 100_000:
            liquid_pairs.append((qv, pair, base, info))

    liquid_pairs.sort(key=lambda x: x[0], reverse=True)
    for qv, pair, base, info in liquid_pairs[:limit_pairs]:
        curr_name = (exchange.currencies.get(base) or {}).get("name") if getattr(exchange, "currencies", None) else None
        full_name = COMMON_COIN_NAMES.get(base) or curr_name or base
        m = fetch_crypto_metrics(exchange, pair, full_name, tk_info=info)
        if not m:
            continue
        reason = ""
        if m["vol_ratio"] >= 1.8 and 0.3 <= m["chg_closed_4h"] <= 4.5 and 42 <= m["rsi"] <= 63 and m["price"] >= m["ema50"] * 0.98:
            reason = f"ТИХЕ НАКОПИЧЕННЯ (Vol x{m['vol_ratio']}, 4h {m['chg_closed_4h']:+.1f}%)"
        elif m["squeeze"] and m["vol_ratio"] >= 1.1 and m["price"] > m["ema20"] and 48 <= m["rsi"] <= 62:
            reason = f"СТИСНЕННЯ ПРУЖИНИ (BB Squeeze + вище EMA20, Vol x{m['vol_ratio']})"

        if reason:
            m["early_reason"] = reason
            candidates.append(m)

    candidates.sort(key=lambda x: x["vol_ratio"], reverse=True)
    return candidates[:4]


def render_chart_grid(items: list[dict], title: str) -> bytes | None:
    if not items:
        return None
    items = items[:4]
    fig, axes = plt.subplots(2, 2, figsize=(11, 6.8), dpi=140)
    fig.patch.set_facecolor("#0f172a")
    fig.suptitle(title, color="#f8fafc", fontsize=13, fontweight="bold", y=0.98)

    for idx, ax in enumerate(axes.flatten()):
        ax.set_facecolor("#1e293b")
        if idx >= len(items):
            ax.axis("off")
            continue
        m = items[idx]
        pdf = m["plot_df"]
        x = range(len(pdf))
        ax.plot(x, pdf["close"], color="#38bdf8", linewidth=2.0, label="Price")
        ax.plot(x, pdf["ema20"], color="#facc15", linewidth=1.2, label="EMA20")
        ax.plot(x, pdf["ema50"], color="#fb923c", linewidth=1.2, label="EMA50")
        ax.axhline(float(pdf["low"].min()), color="#22c55e", linewidth=0.9, linestyle="--", alpha=0.8)
        ax.axhline(float(pdf["high"].max()), color="#ef4444", linewidth=0.9, linestyle="--", alpha=0.8)

        sign = "+" if m["chg_short"] > 0 else ""
        ax.set_title(
            f"{m['id']}: {m['price']} {m['currency']} ({sign}{m['chg_short']}%) | RSI {m['rsi']} | Vol x{m['vol_ratio']}",
            color="#e2e8f0",
            fontsize=9.5,
            pad=6,
        )
        ax.tick_params(colors="#94a3b8", labelsize=8)
        ax.grid(color="#334155", linestyle=":", linewidth=0.6, alpha=0.7)
        for spine in ax.spines.values():
            spine.set_color("#334155")
        if idx == 0:
            ax.legend(loc="upper left", fontsize=7.5, facecolor="#0f172a", edgecolor="#334155", labelcolor="#e2e8f0")

    plt.tight_layout(rect=[0, 0, 1, 0.94])
    buf = io.BytesIO()
    plt.savefig(buf, format="png", facecolor=fig.get_facecolor())
    plt.close(fig)
    buf.seek(0)
    return buf.getvalue()


def enrich_relative_strength(metrics: list[dict]) -> None:
    btc = next((m for m in metrics if m["id"] == "BTC/EUR"), None)
    spy = next((m for m in metrics if m["id"] == "SPY"), None)
    for m in metrics:
        if m["category"] == "crypto" and btc and m["id"] != "BTC/EUR":
            diff = round(m["chg_short"] - btc["chg_short"], 2)
            m["rel_strength"] = f"{'+' if diff > 0 else ''}{diff}% vs BTC"
        elif m["category"] == "stock" and spy and m["id"] != "SPY":
            diff = round(m["chg_short"] - spy["chg_short"], 2)
            m["rel_strength"] = f"{'+' if diff > 0 else ''}{diff}% vs SPY"


def dedupe_and_sort_news(items: list[dict], seen: dict[str, float], limit: int = 3) -> list[dict]:
    unique = {}
    for it in items:
        h = item_hash(it["title"])
        if h not in unique:
            unique[h] = it
    ranked = list(unique.values())
    # Спершу надійність джерела (офіційне > перевірене > неперевірене), потім новизна
    ranked.sort(
        key=lambda x: (
            x.get("tier", 1),
            0 if item_hash(x["title"]) not in seen else 1,
            0 if has_high_signal(x["title"], x["summary"]) else 1,
            x["age_h"] if x["age_h"] is not None else 999,
        )
    )
    return ranked[:limit]


def build_macro_prompt(
    upcoming_events: list[str],
    polymarket_odds: list[str],
    official_macro: list[dict],
    crypto_catalysts: list[dict],
    top_crypto: list[dict],
    top_stocks: list[dict],
    tv_warnings: list[str],
    seen: dict[str, float],
) -> str:
    now_str = datetime.now(TZ).strftime("%Y-%m-%d %H:%M %Z")
    actionable_c = [f"{x['id']} ({x['verdict']['status']})" for x in top_crypto if x["verdict"]["show_order"]]
    actionable_s = [f"{x['id']} ({x['verdict']['status']})" for x in top_stocks if x["verdict"]["show_order"]]
    theses = [
        f"{x['id']} ({x['verdict'].get('basis')}): {'; '.join((x.get('thesis') or {}).get('pro', [])[:2])}"
        for x in top_stocks if (x.get("thesis") or {}).get("state") == "ріст"
    ]

    lines = [
        f"Поточний час: {now_str}. Біржа: Kraken Pro (Польща).",
        "НЕ СУПЕРЕЧ відібраному списку нижче і НЕ вигадуй гарантій чи цінових прогнозів.",
        "Спирайся ЛИШЕ на дані нижче. Новини з позначкою НЕПЕРЕВІРЕНО не можуть бути основою висновку.",
        f"Кандидати для перевірки (крипта): {', '.join(actionable_c) if actionable_c else 'Немає (кеш EUR)'}",
        f"Кандидати для перевірки (акції): {', '.join(actionable_s) if actionable_s else 'Немає'}",
        f"Тези росту зі звітів (акції): {' || '.join(theses) if theses else 'Немає'}",
        "",
        "=== МАЙБУТНІ ПОДІЇ (21 день) ===",
    ]
    lines.extend(f"- {r}" for r in (upcoming_events or ["Немає великих подій."]))
    lines.append("\n=== ПОЛІМАРКЕТ / КАЛШІ ===")
    lines.extend(f"- {p}" for p in (polymarket_odds or ["Немає даних."]))
    lines.append("\n=== ОФІЦІЙНИЙ МАКРОФОН ===")
    lines.extend(f"- {format_news_item(it, seen)}" for it in (official_macro or []))
    lines.append("\n=== КРИПТО-КАТАЛІЗАТОРИ ===")
    lines.extend(f"- {format_news_item(it, seen)}" for it in (crypto_catalysts or []))
    if tv_warnings:
        lines.append("\n=== ТЕХНІЧНЕ ПОПЕРЕДЖЕННЯ ===")
        lines.extend(f"- {w}" for w in tv_warnings)

    lines.append(
        """
=== ІНСТРУКЦІЯ (МАКРО ТА КОНТЕКСТ, ДО 1600 СИМВОЛІВ, УКРАЇНСЬКОЮ) ===
1. ПОЛІМАРКЕТ І СЦЕНАРІЇ РЕАКЦІЇ:
   - Візьми головну найближчу подію зі списку МАЙБУТНІ ПОДІЇ, наведи ймовірність з Polymarket/Kalshi (якщо є в даних) і опиши, як зазвичай реагує ринок у 3 варіантах (очікувано / м'якше / жорсткіше).
2. ТЕЗИ РОСТУ ЗІ ЗВІТІВ (2-4 речення):
   - Якщо є тези росту — коротко поясни, на яких фактах зі звітів/прогнозів вони стоять і що з макро може їм завадити. Якщо тез немає — так і напиши.
3. ЗАГАЛЬНИЙ КОНТЕКСТ (2-3 речення):
   - Узгодься зі списком кандидатів вище: поясни, чому зараз режим обережності (кеш EUR) або вибіркова перевірка лише окремих активів.
   - НЕ згадуй бюджет, розмір депозиту чи суми ордерів.
Кожен факт супроводжуй джерелом у дужках (назва видання/регулятора або "звіт"). Пиши чистим текстом без * _ #.
"""
    )
    return "\n".join(lines)


def build_rationale_prompt(selected_assets: list[dict], news_map: dict[str, list[dict]], seen: dict[str, float]) -> str:
    lines = [
        "Для КОЖНОГО активу нижче напиши рівно 1 рядок стислого розбору (статус НЕ змінюй!).",
        "Формат СТРОГО: ТИКЕР | розбір.",
        "Правила:",
        "- Якщо статус починається з 'ТЕЗА РОСТУ' — сформулюй припущення про ріст через 1-2 конкретні факти з блоку 'Звіти' "
        "(дата звіту, surprise EPS, перегляд прогнозів, дії аналітиків) і назви головний ризик.",
        "- Використовуй ЛИШЕ факти з даних нижче, після кожного факту вкажи джерело в дужках: (звіт), (SEC 8-K), (аналітики) або назву видання.",
        "- Новини з позначкою НЕПЕРЕВІРЕНО не можуть бути основою тези — максимум згадка як чутка.",
        "- Не вигадуй цільових цін; дозволено лише середню ціль аналітиків, якщо вона є в даних.",
        "- Якщо підтверджень зі звітів чи перевірених джерел немає — прямо напиши 'підтверджень зі звітів немає' і опиши лише техніку.",
        "Без * _ #.",
        "",
    ]
    for m in selected_assets:
        v = m["verdict"]
        n_list = news_map.get(m["id"], [])
        n_txt = " // ".join(format_news_item(it, seen) for it in n_list) if n_list else "Свіжих новин немає"
        rel = f" | {m['rel_strength']}" if m.get("rel_strength") else ""
        ev = f" | {m['event_warn']}" if m.get("event_warn") else ""
        fund = ""
        if m["category"] == "stock":
            f = m.get("fundamentals") or {}
            facts = fundamentals_facts(f, m["price"])
            sec = f.get("sec_8k")
            if sec:
                facts.append(f"SEC 8-K (результати) від {sec['date']}")
            if f.get("analyst_notes"):
                facts.append("останні дії аналітиків: " + "; ".join(f["analyst_notes"][:3]))
            th = m.get("thesis") or {}
            fund = f" | Звіти: {'; '.join(facts) if facts else 'немає даних'}"
            if th:
                fund += f" | Оцінка звітів: {th.get('state')} (за: {'; '.join(th.get('pro', [])) or '—'}; проти: {'; '.join(th.get('con', [])) or '—'})"
        lines.append(
            f"- {m['id']} | СТАТУС: {v['status']} ({v['tag']}) | "
            f"Ціна {m['price']} {m['currency']} | 24h/1D {m['chg_short']}%{rel} | RSI {m['rsi']}{ev}{fund} | Новини: {n_txt}"
        )
    return "\n".join(lines)


def parse_rationales(raw_text: str) -> dict[str, str]:
    out = {}
    for line in raw_text.splitlines():
        if "|" not in line:
            continue
        left, right = line.split("|", 1)
        key = re.sub(r"^[-\s•*\d.]+", "", left).strip().upper()
        val = right.strip()
        if key and val:
            out[key] = val
    return out


def format_final_recommendations_html(
    top_crypto: list[dict],
    top_stocks: list[dict],
    rationales: dict[str, str],
    now_label: str,
    news_map: dict[str, list[dict]] | None = None,
) -> str:
    news_map = news_map or {}
    lines = [f"<b>КАНДИДАТИ ДЛЯ ПЕРЕВІРКИ (ОРІЄНТОВНІ РІВНІ, {esc(now_label)})</b>\n"]

    def render_group(title: str, items: list[dict], is_crypto: bool) -> None:
        lines.append(f"<b>{esc(title)}</b>")
        for idx, m in enumerate(items, 1):
            v = m["verdict"]
            tv_badge = f" [{esc(m['tv_badge'])}]" if m.get("tv_badge") else ""
            early_badge = " [РАННІЙ]" if m.get("early_reason") else ""
            if is_crypto:
                l1 = f'<a href="{tv_crypto_url(m["id"])}">TV</a>'
                l2 = f'<a href="{kraken_trade_url(m["id"])}">Kraken</a>'
            else:
                l1 = f'<a href="{tv_stock_url(m["id"], m.get("exchange", ""))}">TV</a>'
                l2 = f'<a href="{yahoo_stock_url(m["id"])}">Yahoo</a>'

            lines.append(
                f"\n<b>{idx}. {esc(m['id'])}</b>{tv_badge}{early_badge} — <b>{esc(v['status'])}</b> ({esc(v['tag'])})"
            )
            if not is_crypto:
                f = m.get("fundamentals") or {}
                facts = fundamentals_facts(f, m["price"])
                sec = f.get("sec_8k")
                sec_link = f' | <a href="{esc(sec["url"])}">SEC 8-K {esc(sec["date"])}</a>' if sec else ""
                if facts or sec_link:
                    lines.append(f"   <b>Звіти:</b> {esc(' | '.join(facts) or 'немає даних')}{sec_link}")
            reason = rationales.get(m["id"].upper()) or rationales.get(m["base"].upper())
            if reason:
                lines.append(f"   {esc(reason)}")
            if v["show_order"]:
                lines.append(f"   <b>Евристичний план:</b> {esc(m['order_plan']['summary'])} | {l1} | {l2}")
            else:
                lines.append(f"   Ціна: {m['price']} {esc(m['currency'])} ({m['chg_short']:+.1f}%) | RSI {m['rsi']} | {l1} | {l2}")
            src = news_links_html(news_map.get(m["id"], []))
            if src:
                lines.append(f"   Джерела: {src}")

    render_group("1. АКЦІЇ США: ТЕЗИ ЗІ ЗВІТІВ І КАНДИДАТИ (до 10)", top_stocks, is_crypto=False)
    lines.append("")
    render_group("2. КРИПТОВАЛЮТИ ТА АЛЬТКОЇНИ (до 10 на Kraken EUR)", top_crypto, is_crypto=True)
    return "\n".join(lines)


def build_reference_html(
    metrics: list[dict],
    upcoming_events: list[str],
    polymarket_odds: list[str],
    tv_warnings: list[str],
    journal_entries: list[dict],
    macro_sources: list[dict] | None = None,
) -> str:
    lines = ["<b>--- МАЙБУТНІ РИЗИКИ ТА ПОДІЇ ---</b>"]
    for r in (upcoming_events[:6] or ["Найближчими тижнями великих календарних подій немає."]):
        lines.append(f"- {esc(r)}")

    stock_warns = [f"{m['id']}: {m['event_warn']}" for m in metrics if m.get("event_warn")]
    if stock_warns:
        lines.append("- Події акцій: " + esc(" | ".join(stock_warns)))

    if tv_warnings:
        lines.append("\n<b>--- ТЕХНІЧНІ ЗБОЇ ---</b>")
        for w in tv_warnings:
            lines.append(f"- {esc(w)}")

    lines.append("\n<b>--- ПОЛІМАРКЕТ / КАЛШІ ---</b>")
    for p in (polymarket_odds[:6] or ["Немає активних даних."]):
        lines.append(f"- {esc(p)}")

    if macro_sources:
        lines.append("\n<b>--- ДЖЕРЕЛА МАКРО-РОЗБОРУ ---</b>")
        for it in macro_sources[:8]:
            link = safe_link(it.get("link"))
            title = esc(clean_text(it["title"], 110))
            title_html = f'<a href="{esc(link)}">{title}</a>' if link else title
            lines.append(f"- {esc(it.get('source') or '')} {esc(age_label(it.get('age_h')))}: {title_html}")

    lines.append("\n<b>--- ЖУРНАЛ ПЕРЕВІРКИ (ОСТАННІ СИГНАЛИ) ---</b>")
    lines.append(esc(format_journal_summary(journal_entries, limit=4)))

    lines.append("\n<b>--- ДОВІДКА ПО БАЗОВОМУ КОШИКУ ---</b>")
    for m in metrics:
        sign = "+" if m["chg_short"] > 0 else ""
        rel = f" | {m['rel_strength']}" if m.get("rel_strength") else ""
        v_st = m["verdict"]["status"]
        if m["category"] == "crypto":
            l1 = f'<a href="{tv_crypto_url(m["id"])}">TV</a>'
            l2 = f'<a href="{kraken_trade_url(m["id"])}">Kraken</a>'
        else:
            l1 = f'<a href="{tv_stock_url(m["id"], m.get("exchange", ""))}">TV</a>'
            l2 = f'<a href="{yahoo_stock_url(m["id"])}">Yahoo</a>'
        lines.append(
            f"{esc(m['id'])}: {m['price']} {esc(m['currency'])} ({sign}{m['chg_short']}%{esc(rel)}) | "
            f"RSI {m['rsi']} | <b>{esc(v_st)}</b> | {l1} | {l2}"
        )
    return "\n".join(lines)


def analyze_with_gemini(prompt: str) -> str:
    client = genai.Client(api_key=GEMINI_API_KEY)
    resp = client.models.generate_content(model=GEMINI_MODEL, contents=prompt)
    return (resp.text or "").strip()


def send_telegram_payload(text: str, parse_mode: str | None = None) -> None:
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    max_len = 3800
    chunks = []
    current = ""
    for line in text.splitlines(keepends=True):
        if len(current) + len(line) > max_len and current:
            chunks.append(current.rstrip())
            current = line
        else:
            current += line
    if current.strip():
        chunks.append(current.rstrip())

    for chunk in chunks:
        payload = {"chat_id": TELEGRAM_CHAT_ID, "text": chunk, "disable_web_page_preview": True}
        if parse_mode:
            payload["parse_mode"] = parse_mode
        for attempt in range(3):
            try:
                r = requests.post(url, json=payload, timeout=15)
            except Exception as exc:
                print(f"[WARN] Telegram sendMessage attempt {attempt + 1} failed: {safe(exc)}")
                time.sleep(2 * (attempt + 1))
                continue
            if r.ok:
                break
            if r.status_code == 400 and "parse_mode" in payload:
                print(f"[WARN] Telegram rejected HTML, resending as plain text: {safe(r.text)}")
                plain = re.sub(r"<[^>]+>", "", html.unescape(chunk))
                payload = {"chat_id": TELEGRAM_CHAT_ID, "text": plain, "disable_web_page_preview": True}
                continue
            if r.status_code == 429 or r.status_code >= 500:
                wait = 3
                try:
                    wait = int((r.json().get("parameters") or {}).get("retry_after", 3))
                except Exception:
                    pass
                time.sleep(min(max(wait, 1), 30))
                continue
            print(f"[ERROR] Telegram sendMessage failed: {r.status_code} {safe(r.text)}")
            break
        else:
            print("[ERROR] Telegram sendMessage: усі спроби невдалі")


def send_telegram_text(text: str) -> None:
    send_telegram_payload(text, parse_mode=None)


def send_telegram_html(html_text: str) -> None:
    send_telegram_payload(html_text, parse_mode="HTML")


def send_telegram_photo(png_bytes: bytes | None, caption: str) -> None:
    if not png_bytes:
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendPhoto"
    try:
        r = requests.post(
            url,
            data={"chat_id": TELEGRAM_CHAT_ID, "caption": caption[:1000]},
            files={"photo": ("chart.png", png_bytes, "image/png")},
            timeout=20,
        )
        if not r.ok:
            print(f"[ERROR] Telegram sendPhoto failed: {r.status_code} {safe(r.text)}")
    except Exception as exc:
        print(f"[ERROR] Telegram sendPhoto exception: {safe(exc)}")


def run_quick_prices() -> None:
    print(f"[{datetime.now(TZ).strftime('%Y-%m-%d %H:%M:%S')}] Quick price check requested...")
    exchange = ccxt.kraken({"enableRateLimit": True})
    try:
        kraken_tickers = exchange.fetch_tickers()
    except Exception as exc:
        print(f"[WARN] Kraken fetch_tickers error: {safe(exc)}")
        kraken_tickers = {}

    metrics = []
    for asset in CRYPTO_ASSETS:
        m = fetch_crypto_metrics(exchange, asset["symbol"], asset["name"], tk_info=kraken_tickers.get(asset["symbol"]))
        if m:
            metrics.append(m)
    with ThreadPoolExecutor(max_workers=5) as ex:
        for m in ex.map(lambda a: fetch_stock_metrics(a["ticker"], a["name"]), STOCK_ASSETS):
            if m:
                metrics.append(m)

    enrich_relative_strength(metrics)
    if not metrics:
        send_telegram_text("Не вдалося отримати ціни.")
        return

    lines = [f"<b>ШВИДКІ ЦІНИ ({esc(datetime.now(TZ).strftime('%d.%m %H:%M'))})</b>"]
    for m in metrics:
        sign = "+" if m["chg_short"] > 0 else ""
        short_st = m["status"].split(" (")[0]
        rel = f" | {m['rel_strength']}" if m.get("rel_strength") else ""
        if m["category"] == "crypto":
            l1 = f'<a href="{tv_crypto_url(m["id"])}">TV</a>'
            l2 = f'<a href="{kraken_trade_url(m["id"])}">Kraken</a>'
        else:
            l1 = f'<a href="{tv_stock_url(m["id"])}">TV</a>'
            l2 = f'<a href="{yahoo_stock_url(m["id"])}">Yahoo</a>'
        lines.append(
            f"{esc(m['id'])}: {m['price']} {esc(m['currency'])} ({sign}{m['chg_short']}%{esc(rel)}) | "
            f"RSI {m['rsi']} | Vol x{m['vol_ratio']} | {esc(short_st)} | {l1} | {l2}"
        )
    send_telegram_html("\n".join(lines))


def run_stats_command() -> None:
    entries = load_journal()
    if not entries:
        send_telegram_text("Журнал перевірки поки порожній — він заповнюється автоматично при появі кандидатів.")
        return
    done_1d = [e["ret_1d"] for e in entries if e.get("ret_1d") is not None]
    done_3d = [e["ret_3d"] for e in entries if e.get("ret_3d") is not None]
    done_7d = [e["ret_7d"] for e in entries if e.get("ret_7d") is not None]

    def stat_line(label: str, vals: list[float]) -> str:
        if not vals:
            return f"{label}: ще збираються дані"
        avg = round(sum(vals) / len(vals), 2)
        wins = sum(1 for v in vals if v > 0)
        return f"{label}: сер. {avg:+.2f}% | в плюс {wins}/{len(vals)}"

    msg = [
        f"<b>ЖУРНАЛ ПЕРЕВІРКИ СИГНАЛІВ (всього: {len(entries)})</b>",
        stat_line("Через 1 день", done_1d),
        stat_line("Через 3 дні", done_3d),
        stat_line("Через 7 днів", done_7d),
        "",
        f"<b>Евристичний план за причиною сигналу (вікно {JOURNAL_MAX_HOLD_DAYS} дн.):</b>",
        *[esc(x) for x in journal_basis_stats(entries)],
        "",
        "<b>Останні 10 записів:</b>",
        esc(format_journal_summary(entries, limit=10)),
    ]
    send_telegram_html("\n".join(msg))


def run_early_watch(manual: bool = False) -> None:
    print(f"[{datetime.now(TZ).strftime('%Y-%m-%d %H:%M:%S')}] Running pre-breakout early detector...")
    seen = load_seen()
    exchange = ccxt.kraken({"enableRateLimit": True})
    try:
        kraken_tickers = exchange.fetch_tickers()
    except Exception as exc:
        print(f"[WARN] Early check fetch_tickers failed: {safe(exc)}")
        if manual:
            send_telegram_text("Помилка підключення до Kraken для ранніх сигналів.")
        return

    candidates = detect_early_breakout_candidates(exchange, kraken_tickers, limit_pairs=35)
    project_news = fetch_official_project_news() if candidates else []
    now_ts = time.time()
    fresh_hits = [c for c in candidates if manual or (now_ts - seen.get(f"early:{c['id']}", 0) >= 12 * 3600)]

    if not fresh_hits:
        if manual:
            send_telegram_text("Ранній детектор: серед топ-35 пар Kraken EUR нових сигналів немає.")
        return

    lines = [f"<b>РАННІ СИГНАЛИ 'ДО СТРИБКА' ({esc(datetime.now(TZ).strftime('%d.%m %H:%M'))})</b>\n"]
    prompt_lines = [
        "Коротко поясни по кожній монеті, що відбувається в новинах/техніці та головний ризик (2-3 речення). "
        "Спирайся лише на дані нижче; новини з позначкою НЕПЕРЕВІРЕНО — лише як чутки; біля факту вказуй джерело в дужках. "
        "Чистий текст без * _ #:\n"
    ]

    for c in fresh_hits:
        q1, q2 = crypto_news_queries(c["name"], c["base"])
        google = fetch_google_news(q1, trusted_only=True, limit=5) + fetch_google_news(q2, trusted_only=False, limit=6, raw_mode=True)
        news = dedupe_and_sort_news(
            match_project_news(project_news, c["base"], c["name"]) + filter_relevant(google, c["base"], c["name"]),
            seen, limit=4,
        )
        verdict = compute_final_verdict(c, None, news, early_reason=c["early_reason"])
        news_str = " // ".join(format_news_item(n, seen) for n in news) if news else "Свіжих новин немає"
        src_html = news_links_html(news)
        tv_l = f'<a href="{tv_crypto_url(c["id"])}">TV</a>'
        kr_l = f'<a href="{kraken_trade_url(c["id"])}">Kraken</a>'
        lines.append(
            f"<b>{esc(c['id'])}</b> — <b>{esc(verdict['status'])}</b> ({esc(verdict['tag'])})\n"
            f"Тригер: {esc(c['early_reason'])}\n"
            f"Ціна: {c['price']} EUR | RSI {c['rsi']} | ATR {c['atr_pct']}%\n"
            + (f"Евристика: {esc(c['order_plan']['summary'])}\n" if verdict["show_order"] else "")
            + f"Новини: {esc(' // '.join(n['title'] for n in news) if news else 'Свіжих новин немає')}\n"
            + (f"Джерела: {src_html}\n" if src_html else "")
            + f"Посилання: {tv_l} | {kr_l}\n"
        )
        prompt_lines.append(f"- {c['id']} ({verdict['status']}): {c['early_reason']} | Новини: {news_str}")
        seen[f"early:{c['id']}"] = now_ts

    try:
        lines.append(f"<b>AI-коментар:</b>\n{esc(analyze_with_gemini(chr(10).join(prompt_lines)))}")
    except Exception as exc:
        print(f"[WARN] Gemini early comment error: {safe(exc)}")

    send_telegram_html("\n".join(lines))
    save_seen(seen)


def run_scan() -> None:
    print(f"[{datetime.now(TZ).strftime('%Y-%m-%d %H:%M:%S')}] Starting unified scan...")
    seen = load_seen()
    exchange = ccxt.kraken({"enableRateLimit": True})
    try:
        kraken_tickers = exchange.fetch_tickers()
    except Exception as exc:
        print(f"[WARN] Kraken fetch_tickers error: {safe(exc)}")
        kraken_tickers = {}

    crypto_map: dict[str, dict] = {}
    stock_map: dict[str, dict] = {}
    news_map: dict[str, list[dict]] = {}
    all_shown_items = []
    tv_warnings = []

    for asset in CRYPTO_ASSETS:
        m = fetch_crypto_metrics(exchange, asset["symbol"], asset["name"], tk_info=kraken_tickers.get(asset["symbol"]))
        if m:
            crypto_map[m["id"]] = m

    tv_crypto, tv_c_err = fetch_tv_strong_buy_crypto(exchange, kraken_tickers, limit=10)
    if tv_c_err:
        tv_warnings.append(f"TradingView Крипта недоступний ({tv_c_err})")

    tv_stocks, tv_s_err = fetch_tv_strong_buy_stocks(limit=10)
    if tv_s_err:
        tv_warnings.append(f"TradingView Акції недоступний ({tv_s_err})")

    early_candidates = detect_early_breakout_candidates(exchange, kraken_tickers, limit_pairs=35)

    tv_crypto_by_id = {c["symbol"]: c for c in tv_crypto}
    tv_stocks_by_id = {s["ticker"]: s for s in tv_stocks}
    early_by_id = {e["id"]: e for e in early_candidates}

    for c in tv_crypto[:8]:
        if c["symbol"] not in crypto_map:
            m = fetch_crypto_metrics(exchange, c["symbol"], c["name"], tk_info=kraken_tickers.get(c["symbol"]))
            if m:
                crypto_map[m["id"]] = m

    for e in early_candidates:
        if e["id"] not in crypto_map:
            crypto_map[e["id"]] = e

    project_news = fetch_official_project_news()

    stock_targets = [(a["ticker"], a["name"], "") for a in STOCK_ASSETS]
    known_stock_ids = {a["ticker"] for a in STOCK_ASSETS}
    for s in tv_stocks[:7]:
        if s["ticker"] not in known_stock_ids:
            stock_targets.append((s["ticker"], s["name"], s.get("exchange", "")))

    with ThreadPoolExecutor(max_workers=7) as ex:
        def fetch_crypto_news_task(m: dict):
            q1, q2 = crypto_news_queries(m["name"], m["base"])
            google = fetch_google_news(q1, trusted_only=True, limit=5) + fetch_google_news(q2, trusted_only=False, limit=5, raw_mode=True)
            raw = match_project_news(project_news, m["base"], m["name"]) + filter_relevant(google, m["base"], m["name"])
            return m["id"], raw

        for sym, raw in ex.map(fetch_crypto_news_task, list(crypto_map.values())):
            selected = dedupe_and_sort_news(raw, seen, limit=3)
            news_map[sym] = selected
            all_shown_items.extend(selected)

        def fetch_stock_full_task(target):
            tk, nm, exch = target
            m = fetch_stock_metrics(tk, nm, exchange_name=exch)
            if m and tk != "SPY":
                m["fundamentals"] = fetch_stock_fundamentals(tk)
                m["thesis"] = assess_growth_thesis(m["fundamentals"], m["price"])
            yf_n = fetch_stock_yf_trusted_news(tk, limit=3)
            g_n = filter_relevant(fetch_google_news(f'"{tk}" OR "{nm}"', trusted_only=True, limit=5), tk, nm)
            comb = yf_n + g_n or filter_relevant(fetch_google_news(f'"{tk}" stock', trusted_only=False, limit=4), tk, nm)
            return m, tk, comb

        for m, tk, raw in ex.map(fetch_stock_full_task, stock_targets):
            if m:
                stock_map[tk] = m
            selected = dedupe_and_sort_news(raw, seen, limit=3)
            news_map[tk] = selected
            all_shown_items.extend(selected)

    base_metrics = [crypto_map[a["symbol"]] for a in CRYPTO_ASSETS if a["symbol"] in crypto_map] + [
        stock_map[a["ticker"]] for a in STOCK_ASSETS if a["ticker"] in stock_map
    ]
    all_crypto = list(crypto_map.values())
    all_stocks = list(stock_map.values())
    all_metrics_by_id = {m["id"]: m for m in all_crypto + all_stocks}
    enrich_relative_strength(all_crypto + all_stocks)

    upcoming_events, nearest_macro_days, calendar_warn = get_upcoming_events(days_ahead=21)
    if calendar_warn:
        tv_warnings.append(calendar_warn)

    for m in all_crypto:
        tv_it = tv_crypto_by_id.get(m["id"])
        if tv_it:
            m["tv_badge"] = f"TV {tv_it['tv_label']}"
        er = early_by_id.get(m["id"], {}).get("early_reason", "")
        if er:
            m["early_reason"] = er
        m["verdict"] = compute_final_verdict(m, tv_it, news_map.get(m["id"], []), early_reason=er, macro_days_near=nearest_macro_days)

    for m in all_stocks:
        tv_it = tv_stocks_by_id.get(m["id"])
        if tv_it:
            m["tv_badge"] = f"TV {tv_it['tv_label']}"
            if not m.get("exchange"):
                m["exchange"] = tv_it.get("exchange", "")
        m["verdict"] = compute_final_verdict(m, tv_it, news_map.get(m["id"], []), macro_days_near=nearest_macro_days)

    all_crypto.sort(key=lambda x: (x["verdict"]["priority"], 0 if x.get("tv_badge") else 1, -x["vol_ratio"]))
    stocks_no_spy = [m for m in all_stocks if m["id"] != "SPY"]
    stocks_no_spy.sort(key=lambda x: (x["verdict"]["priority"], 0 if x.get("tv_badge") else 1, -x["vol_ratio"]))

    top_crypto = all_crypto[:10]
    top_stocks = stocks_no_spy[:10]

    journal_entries = update_and_log_journal(top_crypto + top_stocks, all_metrics_by_id, kraken_tickers, exchange)

    official_macro = fetch_official_macro_news(max_age_hours=72.0)
    crypto_catalysts = dedupe_and_sort_news(
        fetch_google_news('"Bitcoin ETF" OR "Ethereum ETF" OR "HBAR ETF" OR "XRP ETF" OR "crypto hack" OR "token unlock"', trusted_only=True, limit=5),
        seen, limit=5,
    )
    polymarket_odds = fetch_polymarket_odds()
    all_shown_items.extend(official_macro)
    all_shown_items.extend(crypto_catalysts)

    if not base_metrics:
        send_telegram_text("Kraken Radar: не вдалося отримати ринкові дані.")
        return

    crypto_chart_items = [crypto_map[k] for k in ("BTC/EUR", "ETH/EUR", "HBAR/EUR", "SOL/EUR") if k in crypto_map]
    stock_chart_items = [stock_map[k] for k in ("NVDA", "TSLA", "COIN", "SPY") if k in stock_map]

    crypto_png = render_chart_grid(crypto_chart_items, "Kraken Crypto (4h): Price, EMA20 (yellow), EMA50 (orange), Support/Res")
    stock_png = render_chart_grid(stock_chart_items, "US Stocks (1D): Price, EMA20 (yellow), EMA50 (orange), Support/Res")

    try:
        macro_report = analyze_with_gemini(
            build_macro_prompt(upcoming_events, polymarket_odds, official_macro, crypto_catalysts, top_crypto, top_stocks, tv_warnings, seen)
        )
    except Exception as exc:
        print(f"[ERROR] Gemini macro error: {safe(exc)}")
        macro_report = "Помилка Gemini API при формуванні макро-розбору."

    time.sleep(1.5)
    rationales = {}
    try:
        raw_rat = analyze_with_gemini(build_rationale_prompt(top_crypto + top_stocks, news_map, seen))
        rationales = parse_rationales(raw_rat)
    except Exception as exc:
        print(f"[ERROR] Gemini rationale error: {safe(exc)}")

    now_label = datetime.now(TZ).strftime("%d.%m %H:%M")
    final_reco_html = format_final_recommendations_html(top_crypto, top_stocks, rationales, now_label, news_map)
    reference_html = build_reference_html(
        base_metrics, upcoming_events, polymarket_odds, tv_warnings, journal_entries,
        macro_sources=official_macro + crypto_catalysts,
    )

    send_telegram_photo(crypto_png, f"Графіки Крипта 4h ({now_label})")
    send_telegram_photo(stock_png, f"Графіки Акції 1D ({now_label})")
    send_telegram_text(f"KRAKEN AI RADAR — МАКРО І ВЕРДИКТ ({now_label})\n\n" + macro_report)
    send_telegram_html(final_reco_html)
    send_telegram_html(reference_html)

    now_ts = time.time()
    for it in all_shown_items:
        seen[item_hash(it["title"])] = now_ts
    save_seen(seen)
    print("[OK] Unified report & journal updated.")


def check_due_slot(now: datetime, scan_hours: list[str], done_slots: set[str]) -> str | None:
    today_str = now.strftime("%Y-%m-%d")
    for hhmm in scan_hours:
        try:
            h, m = map(int, hhmm.split(":"))
            slot_dt = now.replace(hour=h, minute=m, second=0, microsecond=0)
        except ValueError:
            continue
        diff_min = (now - slot_dt).total_seconds() / 60.0
        slot_key = f"{today_str} {hhmm}"
        if 0.0 <= diff_min <= 30.0 and slot_key not in done_slots:
            return slot_key
    return None


def register_bot_commands() -> None:
    try:
        requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/setMyCommands",
            json={
                "commands": [
                    {"command": "scan", "description": "Повний AI-звіт, графіки та кандидати для перевірки"},
                    {"command": "early", "description": "Пошук монет ДО стрибка (об'єм + стиснення)"},
                    {"command": "price", "description": "Швидкі ціни, RSI та лінки TV/Kraken (3 сек)"},
                    {"command": "stats", "description": "Журнал перевірки сигналів за 1/3/7 днів"},
                    {"command": "help", "description": "Довідка команд"},
                ]
            },
            timeout=10,
        )
    except Exception as exc:
        print(f"[WARN] setMyCommands failed: {safe(exc)}")


def drain_old_updates() -> int:
    try:
        r = requests.get(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates", params={"timeout": 0}, timeout=10)
        if r.ok:
            res = r.json().get("result") or []
            if res:
                return max(u["update_id"] for u in res) + 1
    except Exception as exc:
        print(f"[WARN] drain_old_updates error: {safe(exc)}")
    return 0


def poll_telegram_commands(offset: int) -> int:
    try:
        r = requests.get(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates",
            params={"offset": offset, "timeout": 20, "allowed_updates": '["message"]'},
            timeout=25,
        )
        if not r.ok:
            time.sleep(3)
            return offset

        updates = r.json().get("result") or []
        run_full = False
        run_prices = False
        run_early = False
        run_stats = False
        show_help = False

        for upd in updates:
            offset = max(offset, upd["update_id"] + 1)
            msg = upd.get("message") or {}
            chat_id = str((msg.get("chat") or {}).get("id") or "")
            if chat_id != TELEGRAM_CHAT_ID:
                continue
            text = (msg.get("text") or "").strip().lower()
            if not text:
                continue
            if text.startswith("/scan") or text in {"оновити", "онови", "оновлення", "scan", "радар"}:
                run_full = True
            elif text.startswith("/early") or text in {"сигнали", "early", "стрибки"}:
                run_early = True
            elif text.startswith("/price") or text in {"ціни", "ціна", "price"}:
                run_prices = True
            elif text.startswith("/stats") or text in {"журнал", "статистика", "stats"}:
                run_stats = True
            elif text.startswith("/help") or text.startswith("/start") or text in {"допомога", "команди"}:
                show_help = True

        if show_help:
            send_telegram_text(
                "Команди Kraken Radar:\n"
                "/scan — повний AI-звіт і кандидати для перевірки\n"
                "/early — пошук монет ДО стрибка (топ-35 пар Kraken)\n"
                "/price — швидкі ціни, RSI та лінки (~3 сек)\n"
                "/stats — журнал: дохідність за 1/3/7 днів і результат плану (ціль/стоп) за причиною сигналу\n"
                "Пріоритет у звіті: тези росту зі звітів (EPS, перегляди прогнозів, аналітики, SEC 8-K), далі технічні кандидати\n"
                f"Автозвіт: {', '.join(SCAN_HOURS)} | Тихий детектор: кожні {EARLY_CHECK_MINUTES} хв"
            )
        if run_stats and not run_full:
            run_stats_command()
        if run_prices and not run_full:
            run_quick_prices()
        if run_early and not run_full:
            send_telegram_text("Перевіряю топ-35 пар Kraken EUR на ранні сигнали, ~15 сек...")
            run_early_watch(manual=True)
        if run_full:
            send_telegram_text("Запускаю скан (звіти + кандидати + графіки + журнал перевірки), ~1-2 хв...")
            run_scan()
            offset = max(offset, drain_old_updates())
    except Exception as exc:
        print(f"[WARN] Telegram poll error: {safe(exc)}")
        time.sleep(5)
    return offset


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="Run one scan and exit")
    args = parser.parse_args()

    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID or not GEMINI_API_KEY:
        raise RuntimeError("Заповніть TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID та GEMINI_API_KEY у файлі .env")

    if args.once:
        try:
            run_scan()
        except Exception as exc:
            print(f"[ERROR] Scan failed: {safe(exc)}")
            raise SystemExit(1)
        return

    register_bot_commands()
    offset = drain_old_updates()
    done_slots: set[str] = set()

    startup_slot = check_due_slot(datetime.now(TZ), SCAN_HOURS, done_slots)
    if startup_slot:
        done_slots.add(startup_slot)

    try:
        run_scan()
    except Exception as exc:
        print(f"[ERROR] Startup scan error: {safe(exc)}")

    last_early_ts = time.time()
    while True:
        offset = poll_telegram_commands(offset)
        now = datetime.now(TZ)
        due_slot = check_due_slot(now, SCAN_HOURS, done_slots)
        if due_slot:
            done_slots.add(due_slot)
            today_prefix = now.strftime("%Y-%m-%d")
            done_slots = {s for s in done_slots if s.startswith(today_prefix)}
            last_early_ts = time.time()
            try:
                run_scan()
            except Exception as exc:
                print(f"[ERROR] Scheduled scan error: {safe(exc)}")
        elif time.time() - last_early_ts >= EARLY_CHECK_MINUTES * 60:
            last_early_ts = time.time()
            try:
                run_early_watch(manual=False)
            except Exception as exc:
                print(f"[WARN] Periodic early check error: {safe(exc)}")


if __name__ == "__main__":
    main()