import argparse
import csv
import hashlib
import html
import io
import json
import os
import re
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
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

HEADERS = {"User-Agent": "KrakenRadarResearch/1.0 (personal-analytics@localhost)"}
TV_HEADERS = {"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}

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

TRUSTED_YF_PUBLISHERS = {
    "reuters", "bloomberg", "associated press", "ap", "wall street journal", "wsj",
    "financial times", "cnbc", "barron's", "marketwatch", "yahoo finance",
    "pr newswire", "business wire", "globenewswire", "sec", "fortune", "forbes",
}

BLOCKED_KEYWORDS = [
    "price prediction", "could surge", "will skyrocket", "millionaire", "here's why",
    "reasons to buy", "stocks to buy", "motley fool", "coingape", "ambcrypto",
    "u.today", "newsbtc", "cryptopotato", "24/7 wall st", "investorplace", "zacks",
    "could hit", "next big", "top crypto to buy",
]

HIGH_SIGNAL_KEYWORDS = [
    "fomc", "federal reserve", "interest rate", "cpi", "inflation", "sec", "etf",
    "inflow", "outflow", "ecb", "mica", "earnings", "guidance", "revenue", "hack",
    "exploit", "unlock", "treasury", "lawsuit", "approval", "quantum", "tokeniz",
    "stablecoin", "upgrade", "testnet", "mainnet", "partnership", "downgrade", "tariff",
]

DANGER_NEWS_WORDS = [
    "hack", "exploit", "key-flaw", "signing flaw", "signing-software",
    "shutdown", "delist", "bankrupt", "insolvency", "fraud", "stolen", "drained",
]
SOFTWARE_PATCH_IGNORE = ["windows", "patch tuesday", "chrome", "ios", "macos", "edge", "office"]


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
        trimmed = entries[-200:]
        JOURNAL_FILE.write_text(json.dumps(trimmed, ensure_ascii=False, indent=2), encoding="utf-8")
        fields = ["date", "id", "category", "status", "price", "entry", "sl", "tp", "currency", "ret_1d", "ret_3d", "ret_7d"]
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


def update_and_log_journal(
    candidates: list[dict],
    all_metrics_by_id: dict[str, dict],
    kraken_tickers: dict,
) -> list[dict]:
    entries = load_journal()
    now_ts = time.time()
    now_str = datetime.now(TZ).strftime("%Y-%m-%d %H:%M")

    # 1. Оновлюємо результати за 1, 3 і 7 днів для попередніх сигналів
    for row in entries:
        age_h = (now_ts - float(row.get("ts") or now_ts)) / 3600.0
        need_1d = age_h >= 24.0 and row.get("ret_1d") is None
        need_3d = age_h >= 72.0 and row.get("ret_3d") is None
        need_7d = age_h >= 168.0 and row.get("ret_7d") is None
        if not (need_1d or need_3d or need_7d):
            continue
        cur_p = lookup_price_for_journal(row["id"], row.get("category", "crypto"), all_metrics_by_id, kraken_tickers)
        base_p = float(row.get("price") or 0)
        if cur_p and base_p > 0:
            pct = round((cur_p / base_p - 1.0) * 100.0, 2)
            if need_1d:
                row["ret_1d"] = pct
            if need_3d:
                row["ret_3d"] = pct
            if need_7d:
                row["ret_7d"] = pct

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
            "price": m["price"],
            "entry": plan["entry"],
            "sl": plan["sl"],
            "tp": plan["tp"],
            "currency": m["currency"],
            "ret_1d": None,
            "ret_3d": None,
            "ret_7d": None,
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
        lines.append(
            f"- {row['date']} | {row['id']} ({row['status']}) @ {row['price']} {row['currency']} -> {d1} | {d3} | {d7}"
        )
    return "\n".join(lines)


def item_hash(title: str) -> str:
    norm = re.sub(r"\W+", "", title.lower())
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()[:16]


def is_spam(title: str, source: str = "") -> bool:
    blob = f"{title} {source}".lower()
    return any(bad in blob for bad in BLOCKED_KEYWORDS)


def has_high_signal(title: str, summary: str = "") -> bool:
    blob = f"{title} {summary}".lower()
    return any(kw in blob for kw in HIGH_SIGNAL_KEYWORDS)


def has_danger_news(news_items: list[dict]) -> str:
    for it in news_items:
        blob = f"{it.get('title', '')} {it.get('summary', '')}".lower()
        if any(ig in blob for ig in SOFTWARE_PATCH_IGNORE):
            continue
        for kw in DANGER_NEWS_WORDS:
            if kw in blob:
                return f"тривожна новина ({kw})"
    return ""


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
    tier = "" if item.get("tier", 1) == 1 else " | Ширші ЗМІ"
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
    rsi = m["rsi"]
    chg = m["chg_short"]
    st = m["status"]
    plan = m["order_plan"]
    qv = plan.get("quote_vol_24h")
    spread = plan.get("spread_pct")

    danger = has_danger_news(news_items)
    if danger:
        return {"status": "НЕ ВХОДИТИ", "tag": danger, "show_order": False, "priority": 4}

    if rsi > 70.0:
        return {"status": "НЕ ВХОДИТИ", "tag": f"перегріто (RSI {rsi})", "show_order": False, "priority": 4}

    ev_warn = m.get("event_warn") or ""
    if any(x in ev_warn for x in ("Звіт через 0", "Звіт через 1", "Звіт через 2")):
        return {"status": "СПОСТЕРІГАТИ", "tag": f"скоро звіт ({ev_warn})", "show_order": False, "priority": 3}

    today_date = datetime.now(TZ).date()
    for d_str, ev_label in ASSET_EVENT_BLOCKS.get(m["id"], []):
        try:
            days_ev = (datetime.strptime(d_str, "%Y-%m-%d").date() - today_date).days
            if 0 <= days_ev <= 2:
                return {"status": "СПОСТЕРІГАТИ", "tag": f"{ev_label} через {days_ev} дн.", "show_order": False, "priority": 3}
        except ValueError:
            pass

    if m["category"] == "crypto" and qv is not None and qv < 60_000:
        return {"status": "СПОСТЕРІГАТИ", "tag": f"тонкий стакан (~{int(qv/1000)}k EUR/24h)", "show_order": False, "priority": 3}

    if spread is not None and spread > 0.8:
        return {"status": "СПОСТЕРІГАТИ", "tag": f"високий спред {spread}%", "show_order": False, "priority": 3}

    if "СЛАБКИЙ / СПАДНИЙ ФОН" in st or "ПЕРЕПРОДАНО" in st:
        return {"status": "НЕ ВХОДИТИ", "tag": "спадний тренд (ціна нижче EMA20/50)", "show_order": False, "priority": 4}

    if macro_days_near is not None and macro_days_near <= 1:
        return {"status": "СПОСТЕРІГАТИ", "tag": "макро-подія сьогодні/завтра", "show_order": False, "priority": 3}

    is_tv_bull = tv_item and tv_item.get("tv_label") in ("STRONG_BUY", "BUY")

    if chg >= 6.0 or rsi >= 60.0:
        if is_tv_bull or "ЗДОРОВИЙ" in st or "ПРОБУДЖЕННЯ" in st or early_reason:
            return {"status": "ЛІМІТ НА ВІДКАТ", "tag": "ріст уже був, вхід лише дешевше", "show_order": True, "priority": 2}
        return {"status": "СПОСТЕРІГАТИ", "tag": "перегріто без сильного сигналу", "show_order": False, "priority": 3}

    if early_reason or "ЗДОРОВИЙ ВІДКАТ" in st or "ПРОБУДЖЕННЯ" in st or is_tv_bull:
        tag = early_reason or (f"TV {tv_item['tv_label']}" if is_tv_bull else st.split(" (")[0])
        return {"status": "КАНДИДАТ: ЛІМІТ-ОРДЕР", "tag": tag, "show_order": True, "priority": 1}

    return {"status": "СПОСТЕРІГАТИ", "tag": "боковик без тригера", "show_order": False, "priority": 3}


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


def get_upcoming_events(days_ahead: int = 21) -> tuple[list[str], int | None]:
    today = datetime.now(TZ).date()
    alerts = []
    nearest_macro_days = None
    for date_str, desc in SCHEDULED_EVENTS:
        ev_date = datetime.strptime(date_str, "%Y-%m-%d").date()
        days_left = (ev_date - today).days
        if 0 <= days_left <= days_ahead:
            when = "СЬОГОДНІ" if days_left == 0 else ("ЗАВТРА" if days_left == 1 else f"через {days_left} дн.")
            alerts.append(f"{date_str} ({when}): {desc}")
            if ("ЄЦБ" in desc or "ФРС" in desc or "CPI" in desc) and (nearest_macro_days is None or days_left < nearest_macro_days):
                nearest_macro_days = days_left
    return alerts, nearest_macro_days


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
                items.append({"title": title, "summary": summary, "source": source_name, "age_h": age_h, "tier": 1})
        except Exception as exc:
            print(f"[WARN] Official feed error ({source_name}): {safe(exc)}")
    items.sort(key=lambda x: (0 if has_high_signal(x["title"], x["summary"]) else 1, x["age_h"] if x["age_h"] is not None else 999))
    return items[:10]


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
                "tier": 1 if trusted_only else 2,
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
            if not any(p in provider.lower() for p in TRUSTED_YF_PUBLISHERS):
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
            items.append({"title": title, "summary": summary, "source": provider or "Yahoo/Wire", "age_h": age_h, "tier": 1})
            if len(items) >= limit:
                break
    except Exception:
        pass
    return items


def get_stock_calendar_note(ticker: str) -> str:
    try:
        cal = yf.Ticker(ticker).calendar
        if not isinstance(cal, dict):
            return ""
        today = datetime.now(NY_TZ).date()
        notes = []
        edates = cal.get("Earnings Date") or []
        future_ed = [d.date() if hasattr(d, "date") else d for d in edates]
        future_ed = [d for d in future_ed if d >= today]
        if future_ed:
            nearest = min(future_ed)
            dl = (nearest - today).days
            if dl <= 14:
                notes.append(f"Звіт через {dl} дн. ({nearest})")
        ex_div = cal.get("Ex-Dividend Date")
        if ex_div:
            exd = ex_div.date() if hasattr(ex_div, "date") else ex_div
            dl_div = (exd - today).days
            if 0 <= dl_div <= 7:
                notes.append(f"Ex-Div через {dl_div} дн.")
        return "; ".join(notes)
    except Exception:
        return ""


def get_stock_events_and_52w(ticker: str, df: pd.DataFrame, price: float, is_etf: bool = False) -> str:
    notes = []
    if not is_etf:
        cal_note = get_stock_calendar_note(ticker)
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
    return "; ".join(notes)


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
            "event_warn": get_stock_events_and_52w(ticker, df, price, is_etf=(ticker == "SPY")),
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
    ranked.sort(
        key=lambda x: (
            0 if item_hash(x["title"]) not in seen else 1,
            x.get("tier", 1),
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

    lines = [
        f"Поточний час: {now_str}. Біржа: Kraken Pro (Польща), бюджет до 100 EUR (малі ордери 25-50 EUR, комісія ~0.4% maker).",
        "НЕ СУПЕРЕЧ відібраному списку нижче і НЕ вигадуй гарантій чи цінових прогнозів.",
        f"Кандидати для перевірки (крипта): {', '.join(actionable_c) if actionable_c else 'Немає (кеш EUR)'}",
        f"Кандидати для перевірки (акції): {', '.join(actionable_s) if actionable_s else 'Немає'}",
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
=== ІНСТРУКЦІЯ (МАКРО ТА КОНТЕКСТ, ДО 1400 СИМВОЛІВ, УКРАЇНСЬКОЮ) ===
1. ПОЛІМАРКЕТ І СЦЕНАРІЇ РЕАКЦІЇ:
   - По головній найближчій події (ЄЦБ 17.12, ФРС або апгрейд ETH) наведи ймовірність з Polymarket/Kalshi і опиши, як зазвичай реагує ринок у 3 варіантах (очікувано / м'якше / жорсткіше).
2. КОНТЕКСТ ДЛЯ ТЕСТОВОГО БЮДЖЕТУ (2-3 речення):
   - Узгодься зі списком кандидатів вище: поясни, чому зараз режим обережності (кеш EUR) або вибіркова перевірка лише окремих активів. Нагадай про вплив комісій Kraken на малих сумах.
Пиши чистим текстом без * _ #.
"""
    )
    return "\n".join(lines)


def build_rationale_prompt(selected_assets: list[dict], news_map: dict[str, list[dict]], seen: dict[str, float]) -> str:
    lines = [
        "Для КОЖНОГО активу нижче напиши рівно 1 рядок стислого розбору (без зміни статусу!).",
        "Формат СТРОГО: ТИКЕР | що сталося в новинах/техніці та чому це важливо (головний фактор і ризик, БЕЗ вигадування цільової ціни).",
        "Якщо новин немає — так і вкажи, спираючись лише на техніку і рівні. Без * _ #.",
        "",
    ]
    for m in selected_assets:
        v = m["verdict"]
        n_list = news_map.get(m["id"], [])
        n_txt = " // ".join(format_news_item(it, seen) for it in n_list) if n_list else "Свіжих новин за 72 год немає"
        rel = f" | {m['rel_strength']}" if m.get("rel_strength") else ""
        ev = f" | {m['event_warn']}" if m.get("event_warn") else ""
        lines.append(
            f"- {m['id']} | СТАТУС: {v['status']} ({v['tag']}) | "
            f"Ціна {m['price']} {m['currency']} | 24h/1D {m['chg_short']}%{rel} | RSI {m['rsi']}{ev} | Новини: {n_txt}"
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
) -> str:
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
            reason = rationales.get(m["id"].upper()) or rationales.get(m["base"].upper())
            if reason:
                lines.append(f"   {esc(reason)}")
            if v["show_order"]:
                lines.append(f"   <b>Евристичний план:</b> {esc(m['order_plan']['summary'])} | {l1} | {l2}")
            else:
                lines.append(f"   Ціна: {m['price']} {esc(m['currency'])} ({m['chg_short']:+.1f}%) | RSI {m['rsi']} | {l1} | {l2}")

    render_group("1. КРИПТОВАЛЮТИ ТА АЛЬТКОЇНИ (до 10 на Kraken EUR)", top_crypto, is_crypto=True)
    lines.append("")
    render_group("2. АКЦІЇ США (до 10)", top_stocks, is_crypto=False)
    return "\n".join(lines)


def build_reference_html(
    metrics: list[dict],
    upcoming_events: list[str],
    polymarket_odds: list[str],
    tv_warnings: list[str],
    journal_entries: list[dict],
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
    now_ts = time.time()
    fresh_hits = [c for c in candidates if manual or (now_ts - seen.get(f"early:{c['id']}", 0) >= 12 * 3600)]

    if not fresh_hits:
        if manual:
            send_telegram_text("Ранній детектор: серед топ-35 пар Kraken EUR нових сигналів немає.")
        return

    lines = [f"<b>РАННІ СИГНАЛИ 'ДО СТРИБКА' ({esc(datetime.now(TZ).strftime('%d.%m %H:%M'))})</b>\n"]
    prompt_lines = ["Коротко поясни по кожній монеті, що відбувається в новинах/техніці та головний ризик (2-3 речення). Чистий текст без * _ #:\n"]

    for c in fresh_hits:
        q1 = f'"{c["name"]}" OR ("{c["base"]}" crypto)'
        q2 = f'"{c["name"]}" crypto' if c["name"].lower() != c["base"].lower() else f'"{c["base"]}" crypto'
        news = dedupe_and_sort_news(
            fetch_google_news(q1, trusted_only=True, limit=3) + fetch_google_news(q2, trusted_only=False, limit=4, raw_mode=True),
            seen, limit=4,
        )
        verdict = compute_final_verdict(c, None, news, early_reason=c["early_reason"])
        news_str = " // ".join(n["title"] for n in news) if news else "Свіжих новин немає"
        tv_l = f'<a href="{tv_crypto_url(c["id"])}">TV</a>'
        kr_l = f'<a href="{kraken_trade_url(c["id"])}">Kraken</a>'
        lines.append(
            f"<b>{esc(c['id'])}</b> — <b>{esc(verdict['status'])}</b> ({esc(verdict['tag'])})\n"
            f"Тригер: {esc(c['early_reason'])}\n"
            f"Ціна: {c['price']} EUR | RSI {c['rsi']} | ATR {c['atr_pct']}%\n"
            + (f"Евристика: {esc(c['order_plan']['summary'])}\n" if verdict["show_order"] else "")
            + f"Новини: {esc(news_str)}\n"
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

    stock_targets = [(a["ticker"], a["name"], "") for a in STOCK_ASSETS]
    known_stock_ids = {a["ticker"] for a in STOCK_ASSETS}
    for s in tv_stocks[:7]:
        if s["ticker"] not in known_stock_ids:
            stock_targets.append((s["ticker"], s["name"], s.get("exchange", "")))

    with ThreadPoolExecutor(max_workers=7) as ex:
        def fetch_crypto_news_task(m: dict):
            q1 = f'"{m["name"]}" OR ("{m["base"]}" crypto)'
            q2 = f'"{m["name"]}" crypto' if m["name"].lower() != m["base"].lower() else f'"{m["base"]}" crypto'
            raw = fetch_google_news(q1, trusted_only=True, limit=3) + fetch_google_news(q2, trusted_only=False, limit=3, raw_mode=True)
            return m["id"], raw

        for sym, raw in ex.map(fetch_crypto_news_task, list(crypto_map.values())):
            selected = dedupe_and_sort_news(raw, seen, limit=3)
            news_map[sym] = selected
            all_shown_items.extend(selected)

        def fetch_stock_full_task(target):
            tk, nm, exch = target
            m = fetch_stock_metrics(tk, nm, exchange_name=exch)
            yf_n = fetch_stock_yf_trusted_news(tk, limit=3)
            g_n = fetch_google_news(f'"{tk}" OR "{nm}"', trusted_only=True, limit=3)
            comb = yf_n + g_n or fetch_google_news(f'"{tk}" stock', trusted_only=False, limit=2)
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

    upcoming_events, nearest_macro_days = get_upcoming_events(days_ahead=21)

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

    journal_entries = update_and_log_journal(top_crypto + top_stocks, all_metrics_by_id, kraken_tickers)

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
    final_reco_html = format_final_recommendations_html(top_crypto, top_stocks, rationales, now_label)
    reference_html = build_reference_html(base_metrics, upcoming_events, polymarket_odds, tv_warnings, journal_entries)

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
                "/stats — статистика журналу перевірки за 1/3/7 днів\n"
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
            send_telegram_text("Запускаю скан (кандидати + графіки + журнал перевірки), ~35 сек...")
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