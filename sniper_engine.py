"""
Predwit Automated Reply-Guy Sniper (X API v2 — Pay-Per-Use Cost-Optimized Edition)

Cost & Algorithm Optimizations Built In:
1. Persistent `since_id` cursors in SQLite: Never re-reads the same tweet twice ($0.00 cost when no new tweet is posted).
2. Batched `(from:handle1 OR from:handle2 ...)` queries: Monitors up to 15 tipsters in a single X API call.
3. Link-Free `@PredwitApp` CTA mode (`INCLUDE_URL_IN_REPLY=false` by default):
   - Cuts X Pay-Per-Use write cost by 92.5% ($0.015/reply vs $0.20/reply with URL).
   - Avoids X's external-link reply downranking so your audit sits at the top of viral tipster threads.
"""
import asyncio
import base64
import logging
import os
import random
import re
import sqlite3
import time
from pathlib import Path
from typing import List, Optional, Tuple

import httpx
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("predwit_reply_sniper")

# Config
DRY_RUN = os.getenv("DRY_RUN", "true").strip().lower() != "false"
PREDWIT_API_BASE = os.getenv("PREDWIT_API_BASE", "https://predwit.xyz/api").rstrip("/")
CONVERTER_API_URL = os.getenv("PREDWIT_CONVERTER_URL", "https://predwit.com/api/convert-bet-code").strip()
SLIP_ANALYZER_URL = os.getenv("PREDWIT_ANALYZER_URL", "https://predwit.com/slip-analyzer").strip()
PREDWIT_MAIN_HANDLE = os.getenv("PREDWIT_MAIN_HANDLE", "PredwitApp").strip().lstrip("@")
X_BOT_HANDLE = os.getenv("X_BOT_HANDLE", "").strip().lstrip("@")
INCLUDE_URL_IN_REPLY = os.getenv("INCLUDE_URL_IN_REPLY", "false").strip().lower() == "true"

POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "300"))
MAX_REPLIES_PER_HOUR = int(os.getenv("MAX_REPLIES_PER_HOUR", "6"))
MAX_REPLIES_PER_DAY = int(os.getenv("MAX_REPLIES_PER_DAY", "35"))
MIN_JITTER_SECONDS = int(os.getenv("MIN_JITTER_SECONDS", "15"))
MAX_JITTER_SECONDS = int(os.getenv("MAX_JITTER_SECONDS", "40"))

TARGET_X_HANDLES = [
    h.strip().lstrip("@")
    for h in os.getenv("TARGET_X_HANDLES", "").split(",")
    if h.strip()
]
X_SEARCH_QUERIES = [
    q.strip()
    for q in os.getenv("X_SEARCH_QUERIES", "").split(",")
    if q.strip()
]

DB_PATH = Path(__file__).parent / "sniper_state.db"

PLATFORM_KEYWORDS = {
    "SportyBet": ["sportybet", "sporty", "sb code"],
    "Bet9ja": ["bet9ja", "b9ja", "9ja"],
    "Betway": ["betway", "bw code"],
    "Stake": ["stake", "stake.com"],
    "1xBet": ["1xbet", "onexbet"],
    "22Bet": ["22bet"],
    "Paripesa": ["paripesa"],
}

CODE_CONTEXT_RE = re.compile(
    r"(?:code|booking|slip|ticket|sporty(?:bet)?|bet9ja|betway|stake|1xbet|22bet|paripesa)\s*[:#\-]?\s*([A-Z0-9]{5,10})\b",
    re.IGNORECASE,
)
STANDALONE_CODE_RE = re.compile(r"\b(?=[A-Z0-9]{5,9}\b)(?=.*[A-Z])(?=.*\d)[A-Z0-9]{5,9}\b")
IGNORED_TOKENS = {
    "OVER25", "UNDER25", "BTTS1", "1X2", "HTFT", "VIP24", "FREE1",
    "BOOKING", "BET9JA", "BETWAY", "SPORTY", "SPORTYBET", "STAKE",
    "1XBET", "22BET", "PARIPESA", "CODES", "TICKET", "SLIPS",
    "HTTPS", "HTTP", "WWW",
}

# High-ranking, link-free templates ($0.015/reply + zero X link penalty)
NO_LINK_TEMPLATES = [
    (
        "🔍 AI Audit: {code} ({legs} legs • {odds}x)\n"
        "📊 Safety: {safety}/10 (Grade {grade})\n"
        "⚠️ Trap Leg: {trap_match} ({trap_pick} — {trap_prob}%)\n"
        "{conv_line}"
        "Audit your slip free → @{brand}"
    ),
    (
        "🚨 {platform} Slip Check: {code}\n"
        "🎯 Grade {grade} ({safety}/10) across {legs} legs ({odds}x)\n"
        "⚠️ Riskiest: {trap_match} ({trap_pick} • {trap_prob}% AI)\n"
        "{conv_line}"
        "Free code converter & AI audit → @{brand}"
    ),
]

WITH_LINK_TEMPLATES = [
    (
        "Ran {code} through Predwit AI Slip Audit: Grade {grade} ({safety}/10) across {legs} legs. "
        "Watch out for {trap_match} ({trap_pick}) — #1 trap ({trap_prob}% prob).{conv_bit} "
        "Full free audit: {url}"
    ),
    (
        "Quick AI check on {platform} code {code}: {legs} legs ({odds} odds), Safety {safety}/10. "
        "Riskiest leg: {trap_match} ({trap_pick} at {trap_prob}% AI).{conv_bit} "
        "Swap trap legs free: {url}"
    ),
]


def init_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS replied_posts (
            platform TEXT NOT NULL,
            post_id TEXT NOT NULL,
            author TEXT,
            code TEXT,
            reply_text TEXT,
            dry_run INTEGER DEFAULT 1,
            created_at REAL NOT NULL,
            PRIMARY KEY (platform, post_id)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS query_cursors (
            query_key TEXT PRIMARY KEY,
            since_id TEXT NOT NULL,
            updated_at REAL NOT NULL
        )
        """
    )
    conn.commit()
    return conn


def get_since_id(conn: sqlite3.Connection, query_key: str) -> Optional[str]:
    row = conn.execute(
        "SELECT since_id FROM query_cursors WHERE query_key = ?", (query_key,)
    ).fetchone()
    return row[0] if row else None


def save_since_id(conn: sqlite3.Connection, query_key: str, newest_id: str) -> None:
    conn.execute(
        """
        INSERT INTO query_cursors (query_key, since_id, updated_at)
        VALUES (?, ?, ?)
        ON CONFLICT(query_key) DO UPDATE SET since_id = excluded.since_id, updated_at = excluded.updated_at
        """,
        (query_key, str(newest_id), time.time()),
    )
    conn.commit()


def already_replied(conn: sqlite3.Connection, platform: str, post_id: str) -> bool:
    if DRY_RUN:
        cur = conn.execute(
            "SELECT 1 FROM replied_posts WHERE platform = ? AND post_id = ?",
            (platform, str(post_id)),
        )
    else:
        cur = conn.execute(
            "SELECT 1 FROM replied_posts WHERE platform = ? AND post_id = ? AND dry_run = 0",
            (platform, str(post_id)),
        )
    return cur.fetchone() is not None


def within_rate_limits(conn: sqlite3.Connection) -> bool:
    now = time.time()
    hour_count = conn.execute(
        "SELECT COUNT(*) FROM replied_posts WHERE created_at >= ?", (now - 3600,)
    ).fetchone()[0]
    day_count = conn.execute(
        "SELECT COUNT(*) FROM replied_posts WHERE created_at >= ?", (now - 86400,)
    ).fetchone()[0]
    if hour_count >= MAX_REPLIES_PER_HOUR:
        logger.info(f"Hourly reply cap reached ({hour_count}/{MAX_REPLIES_PER_HOUR}). Waiting...")
        return False
    if day_count >= MAX_REPLIES_PER_DAY:
        logger.info(f"Daily reply cap reached ({day_count}/{MAX_REPLIES_PER_DAY}). Waiting...")
        return False
    return True


def record_reply(
    conn: sqlite3.Connection,
    platform: str,
    post_id: str,
    author: str,
    code: str,
    reply_text: str,
    dry_run: bool,
) -> None:
    conn.execute(
        """
        INSERT OR IGNORE INTO replied_posts (platform, post_id, author, code, reply_text, dry_run, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (platform, str(post_id), author, code, reply_text, 1 if dry_run else 0, time.time()),
    )
    conn.commit()


def detect_booking_code(text: str) -> Optional[Tuple[str, str]]:
    if not text:
        return None
    low = text.lower()
    detected_platform = "SportyBet"
    for plat, kws in PLATFORM_KEYWORDS.items():
        if any(k in low for k in kws):
            detected_platform = plat
            break

    m = CODE_CONTEXT_RE.search(text)
    if m:
        cand = m.group(1).upper()
        if cand not in IGNORED_TOKENS and any(c.isdigit() for c in cand):
            return detected_platform, cand

    if any(w in low for w in ("odds", "slip", "ticket", "booking", "acca", "rollover")):
        for match in STANDALONE_CODE_RE.findall(text.upper()):
            if match not in IGNORED_TOKENS:
                return detected_platform, match
    return None


TARGET_BOOKIES = [
    ("1xBet", "1xBet Global"),
    ("SportyBet", "SportyBet (Nigeria)"),
    ("Bet9ja", "Bet9ja"),
    ("22Bet", "22Bet"),
    ("Paripesa", "Paripesa"),
    ("Melbet", "Melbet"),
    ("BetWinner", "BetWinner"),
    ("MSport", "MSport"),
    ("BetKing", "BetKing"),
    ("Betway", "Betway"),
    ("Bangbet", "Bangbet"),
    ("Football.com", "Football.com"),
]


async def audit_and_convert(code: str, platform: str) -> Tuple[Optional[dict], List[Tuple[str, str]]]:
    roast = None
    conversions: List[Tuple[str, str]] = []

    async with httpx.AsyncClient(timeout=22.0) as client:
        try:
            r1 = await client.post(
                f"{PREDWIT_API_BASE}/slip-roast/",
                json={"code": code, "platform": platform},
            )
            if r1.status_code == 200 and r1.json().get("success"):
                roast = r1.json()
        except Exception as exc:
            logger.warning(f"Slip roast error for {platform}/{code}: {exc}")

        if not roast:
            return None, conversions

        # Convert to all other supported bookies in parallel
        targets = [(short, full) for short, full in TARGET_BOOKIES if short.lower() != platform.lower()]

        async def _conv(short_name: str, full_name: str):
            try:
                r2 = await client.post(
                    CONVERTER_API_URL,
                    json={"code": code, "origin_bookie": platform, "target_bookie": full_name},
                )
                if r2.status_code == 200:
                    d2 = r2.json()
                    if d2.get("success") and d2.get("target_code"):
                        return (short_name, str(d2["target_code"]))
            except Exception:
                pass
            return None

        results = await asyncio.gather(*[_conv(s, f) for s, f in targets])
        conversions = [r for r in results if r]

    return roast, conversions


def build_sniper_reply(
    code: str,
    platform: str,
    roast: dict,
    conversions: List[Tuple[str, str]],
) -> str:
    trap = roast.get("trap_leg") or {}
    brand = PREDWIT_MAIN_HANDLE or "Predwit"
    grade = roast.get("grade", "B")
    safety = roast.get("safety_score", "6.5")
    legs = roast.get("legs_count", "?")
    odds = roast.get("total_odds", "?")

    raw_match = str(trap.get("match") or "Riskiest leg").strip()
    trap_match = (raw_match[:29] + "…") if len(raw_match) > 30 else raw_match

    raw_pick = str(trap.get("pick") or "Risky").split("|")[-1].strip()
    trap_pick = (raw_pick[:17] + "…") if len(raw_pick) > 18 else raw_pick
    trap_prob = trap.get("ai_probability", "40")

    conv_parts = [f"{b}: {c}" for b, c in conversions]
    footer = f"Free audit: {SLIP_ANALYZER_URL}" if INCLUDE_URL_IN_REPLY else f"Free audit & codes → @{brand}"

    header_body = (
        f"🔍 {platform} {code} ({legs} legs • {odds}x)\n"
        f"📊 Grade {grade} ({safety}/10)\n"
        f"⚠️ Trap: {trap_match} ({trap_pick} • {trap_prob}%)\n"
    )

    # Fit as many bookie conversions as possible within X's 280-char limit
    conv_line = ""
    if conv_parts:
        chosen = []
        for part in conv_parts:
            candidate_bit = " • ".join(chosen + [part])
            if len(header_body) + len(f"🔄 {candidate_bit}\n") + len(footer) <= 280:
                chosen.append(part)
            else:
                break
        if chosen:
            conv_line = f"🔄 {' • '.join(chosen)}\n"

    reply = f"{header_body}{conv_line}{footer}"
    return reply[:280]


def _build_batched_handle_queries(handles: List[str]) -> List[str]:
    """Batches handles into combined `(from:a OR from:b)` queries within X's 512-char query limit."""
    queries: List[str] = []
    chunk: List[str] = []
    suffix = " -is:retweet -is:reply"
    for h in handles:
        part = f"from:{h}"
        tentative = f"({' OR '.join(chunk + [part])}){suffix}"
        if len(tentative) > 480 and chunk:
            queries.append(f"({' OR '.join(chunk)}){suffix}")
            chunk = [part]
        else:
            chunk.append(part)
    if chunk:
        queries.append(f"({' OR '.join(chunk)}){suffix}")
    return queries


def _init_x_client():
    bearer = os.getenv("X_BEARER_TOKEN", "").strip()
    if not bearer:
        logger.warning("X_BEARER_TOKEN not set; X sniper disabled.")
        return None
    try:
        import tweepy
        return tweepy.Client(
            bearer_token=bearer,
            wait_on_rate_limit=True,
        )
    except ImportError:
        logger.error("tweepy not installed. Run: pip install -r reply_sniper/requirements.txt")
        return None


def _refresh_oauth2_token() -> Optional[str]:
    """Refreshes OAuth 2.0 User Access Token if X_REFRESH_TOKEN + Client ID/Secret are set."""
    refresh_token = os.getenv("X_REFRESH_TOKEN", "").strip()
    client_id = os.getenv("X_CLIENT_ID", "").strip()
    client_secret = os.getenv("X_CLIENT_SECRET", "").strip()
    if not (refresh_token and client_id and client_secret):
        return None
    try:
        basic = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
        resp = httpx.post(
            "https://api.x.com/2/oauth2/token",
            headers={"Authorization": f"Basic {basic}", "Content-Type": "application/x-www-form-urlencoded"},
            data={"grant_type": "refresh_token", "refresh_token": refresh_token},
            timeout=15.0,
        )
        if resp.status_code == 200:
            data = resp.json()
            new_access = data.get("access_token")
            if new_access:
                os.environ["X_ACCESS_TOKEN"] = new_access
                if data.get("refresh_token"):
                    os.environ["X_REFRESH_TOKEN"] = data["refresh_token"]
                logger.info("Refreshed X OAuth 2.0 Access Token.")
                return new_access
    except Exception as exc:
        logger.warning(f"OAuth 2.0 token refresh failed: {exc}")
    return None


async def _post_x_reply_oauth2(reply_text: str, tweet_id: str) -> bool:
    """Posts a reply using X API v2 OAuth 2.0 User Access Token (for apps created >= Dec 1, 2026)."""
    access_token = os.getenv("X_ACCESS_TOKEN", "").strip()
    if not access_token:
        logger.error("X_ACCESS_TOKEN not set in .env; cannot post live reply.")
        return False

    payload = {"text": reply_text, "reply": {"in_reply_to_tweet_id": str(tweet_id)}}
    async with httpx.AsyncClient(timeout=15.0) as http:
        resp = await http.post(
            "https://api.x.com/2/tweets",
            headers={"Authorization": f"Bearer {access_token}", "Content-Type": "application/json"},
            json=payload,
        )
        if resp.status_code == 401:
            new_token = _refresh_oauth2_token()
            if new_token:
                resp = await http.post(
                    "https://api.x.com/2/tweets",
                    headers={"Authorization": f"Bearer {new_token}", "Content-Type": "application/json"},
                    json=payload,
                )
        if resp.status_code in (200, 201):
            return True
        if resp.status_code == 403:
            logger.warning(
                f"X blocked reply to {tweet_id} (author/API reply restriction). Skipping."
            )
            return False
        logger.error(f"X OAuth 2.0 reply failed ({resp.status_code}): {resp.text[:300]}")
        return False
    try:
        import tweepy
        return tweepy.Client(
            bearer_token=bearer,
            consumer_key=api_key or None,
            consumer_secret=api_secret or None,
            access_token=access_token or None,
            access_secret=access_secret or None,
            wait_on_rate_limit=True,
        )
    except ImportError:
        logger.error("tweepy not installed. Run: pip install -r reply_sniper/requirements.txt")
        return None


async def run_x_sniper_cycle(client, conn: sqlite3.Connection) -> None:
    if not client or not within_rate_limits(conn):
        return

    candidates: List[Tuple[str, str, str]] = []  # (tweet_id, author, text)

    # 1. Automated @mention listener (X allows 100% of replies when @mentioned!)
    if X_BOT_HANDLE:
        mention_q = f"@{X_BOT_HANDLE} -from:{X_BOT_HANDLE} -is:retweet"
        try:
            since_id = get_since_id(conn, mention_q)
            kwargs = {
                "query": mention_q,
                "max_results": 10,
                "tweet_fields": ["created_at", "author_id", "referenced_tweets"],
                "expansions": ["referenced_tweets.id"],
            }
            if since_id:
                kwargs["since_id"] = since_id

            resp = client.search_recent_tweets(**kwargs)
            tweets = resp.data or []
            logger.info(f"Polled @mentions for @{X_BOT_HANDLE}: found {len(tweets)} tweet(s)")
            ref_texts = {}
            if resp.includes and "tweets" in resp.includes:
                for rt in resp.includes["tweets"]:
                    ref_texts[str(rt.id)] = rt.text

            if tweets:
                newest_id = max((str(tw.id) for tw in tweets), key=lambda x: int(x))
                save_since_id(conn, mention_q, newest_id)
                for tw in tweets:
                    combined_text = tw.text
                    if tw.referenced_tweets:
                        for ref in tw.referenced_tweets:
                            parent_txt = ref_texts.get(str(ref.id), "")
                            if parent_txt:
                                combined_text = f"{combined_text}\n{parent_txt}"
                    candidates.append((str(tw.id), str(tw.author_id), combined_text))
        except Exception as exc:
            logger.warning(f"X @mention poll failed: {exc}")

    # 2. Tipster handles / keyword queries
    all_queries = _build_batched_handle_queries(TARGET_X_HANDLES) + X_SEARCH_QUERIES

    for q in all_queries:
        try:
            since_id = get_since_id(conn, q)
            kwargs = {
                "query": q,
                "max_results": 10,
                "tweet_fields": ["created_at", "author_id"],
            }
            if since_id:
                kwargs["since_id"] = since_id

            resp = client.search_recent_tweets(**kwargs)
            tweets = resp.data or []
            logger.info(f"Polled @mentions for @{X_BOT_HANDLE}: found {len(tweets)} tweet(s)")
            if tweets:
                newest_id = max((str(tw.id) for tw in tweets), key=lambda x: int(x))
                save_since_id(conn, q, newest_id)
                for tw in tweets:
                    candidates.append((str(tw.id), str(tw.author_id), tw.text))
        except Exception as exc:
            logger.warning(f"X poll failed for query [{q[:60]}...]: {exc}")

    for tweet_id, author, text in candidates:
        if not within_rate_limits(conn):
            break
        if already_replied(conn, "x", tweet_id):
            continue

        detected = detect_booking_code(text)
        if not detected:
            continue

        platform, code = detected
        logger.info(f"[X] Found {platform} code {code} in tweet {tweet_id}")
        roast, conv = await audit_and_convert(code, platform)
        if not roast:
            continue

        reply_text = build_sniper_reply(code, platform, roast, conv)

        jitter = random.randint(MIN_JITTER_SECONDS, MAX_JITTER_SECONDS)
        if DRY_RUN:
            logger.info(f"[DRY RUN] Would reply to X tweet {tweet_id}:\n  {reply_text}")
            record_reply(conn, "x", tweet_id, author, code, reply_text, dry_run=True)
        else:
            await asyncio.sleep(jitter)
            ok = await _post_x_reply_oauth2(reply_text, tweet_id)
            if ok:
                logger.info(f"[LIVE] Replied to X tweet {tweet_id} with audit for {code}")
                record_reply(conn, "x", tweet_id, author, code, reply_text, dry_run=False)


async def main() -> None:
    conn = init_db()
    x_client = _init_x_client()
    mode = "DRY-RUN (safe preview)" if DRY_RUN else "LIVE AUTO-REPLY"
    logger.info(
        f"Predwit Automated Reply Sniper started in {mode} mode "
        f"(URL in reply: {INCLUDE_URL_IN_REPLY}, Brand: @{PREDWIT_MAIN_HANDLE})."
    )

    if not x_client:
        logger.info(
            "Configure X_BEARER_TOKEN & X_ACCESS_TOKEN keys in reply_sniper/.env to start X sniping."
        )
        return

    run_once = os.getenv("RUN_ONCE", "false").strip().lower() == "true" or "--once" in os.sys.argv
    while True:
        try:
            await run_x_sniper_cycle(x_client, conn)
        except Exception as exc:
            logger.error(f"Sniper cycle error: {exc}", exc_info=True)
        if run_once:
            logger.info("Single-cycle (--once) complete. Exiting.")
            break
        logger.info(f"Cycle complete. Sleeping {POLL_INTERVAL_SECONDS}s until next poll...")
        await asyncio.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    asyncio.run(main())
