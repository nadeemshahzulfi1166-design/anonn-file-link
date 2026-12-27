#!/usr/bin/env python3
"""Anonn File Link — Telegram file to direct download link, FileToLink-style.

Zero-storage architecture: files stay on Telegram's servers. The bot only
stores metadata (chat/message id, name, size) and replies with a signed
direct link. When the link is opened, this server streams the file from
Telegram on demand via MTProto (Telethon) — no download-then-reupload,
and no 20 MB Bot API limit: files up to 2 GB work.

Required environment variables:
    TELEGRAM_BOT_TOKEN   token from @BotFather
    TELEGRAM_API_ID      from my.telegram.org
    TELEGRAM_API_HASH    from my.telegram.org
    PUBLIC_BASE_URL      public https URL of this service

Optional:
    PORT                 HTTP port, default: 8080
    LINK_SECRET          secret for signing links (default: derived)
    ALLOWED_USER_IDS     comma-separated Telegram user IDs; empty = everyone
    DATA_FILE            metadata store path, default: data.json
    SESSION_FILE         Telethon session path, default: anonn.session
    ADMIN_USER_IDS       owner user IDs for /admin + support/request
                         DMs (aliases OWNER_ID/OWNER_IDS/ADMIN_IDS)
    SUPPORT_INGEST_URL + SUPPORT_INGEST_SECRET
                         optional: forward support tickets and bot
                         requests/suggestions to the Anonn Support
                         bot ingest endpoint (preferred route)
    SUPPORT_BOT_TOKEN + SUPPORT_CHAT_ID
                         optional fallback: send those cards via the
                         Support bot token to that chat instead;
                         owner DM is used when forwarding is unset
                         or fails
    GITHUB_LOG_TOKEN     permanent-log repo token (alias LOG_TOKEN)
    GITHUB_LOG_REPO      permanent-log repo (alias LOG_REPO)
    ANTHROPIC_API_KEY    optional: Claude chat replies to text messages
    CLAUDE_MODEL         default: claude-sonnet-5-6
    AI_API_KEY           optional: enables 🤖 Summarize + /ai (free
                         Gemini/Groq/OpenRouter key; default OFF)
    AI_BASE_URL          OpenAI-compatible base (default: Gemini)
    AI_MODEL             default: gemini-3.5-flash-lite
    EXTRA_BOT_TOKENS     optional: comma-separated extra bot tokens;
                         round-robin pool for streaming downloads only
                         (see README "Multi-token streaming pool")
    TRUST_PROXY_HEADERS  set 1 only behind a trusted proxy (Render)
                         so per-IP limits use X-Forwarded-For
    STREAM_CHUNK_BYTES   MTProto request/chunk size (default 1 MiB,
                         snapped to a power-of-two divisor of 1 MiB)
    STREAM_PREFETCH_CHUNKS chunks buffered ahead while writing to the
                         client (default 4; 0 = old serial path)
    META_CACHE_MAX/TTL   hot-file message cache: max entries (256)
                         and TTL seconds (600); 0 disables either way
    META_PREFETCH        warm the cache on link creation / watch
                         page / HEAD (default 1)
    HTTP_KEEPALIVE       HTTP/1.1 persistent connections (default 1)
    HTTP_KEEPALIVE_TIMEOUT/MAX idle seconds (30) / requests per
                         connection (100) before a clean close
    HTTP_STREAM_TIMEOUT  socket timeout while streaming (120)
    HTTP_TCP_NODELAY     disable Nagle on client sockets (default 1)
    DL_MAX_CONCURRENT    soft overload threshold (109): NO queue,
                         every download starts at once; past it the
                         user gets the overloaded/slow warning and
                         chunk/prefetch shrink so 1000 fit in RAM
    DL_MAX_PER_IP / DL_MAX_PER_USER  soft per-IP / per-owner
                         thresholds (4/8): warning only, never wait
    DL_PER_TOKEN_CONCURRENT  soft per-lane threshold (8); lanes are
                         picked least-loaded first
    DL_FIRST_BYTE_TIMEOUT  fail fast if Telegram sends no first
                         chunk in this many seconds (25)
    TG_*                 Telethon connection tuning (retries, delay,
                         flood-sleep threshold, timeout, reconnect)
    SHUTDOWN_TIMEOUT     graceful SIGTERM/SIGINT drain budget (25s)
    HEALTH_STALE_SECONDS /health 503 if loop heartbeat older (75)
    DISK_MIN_FREE_MB     refuse store writes below this free (8)
    RSS_WARN_MB/RSS_MAX_MB log / refuse new downloads by RSS
                         (450 / 0=never refuse)
    RECONNECT_MAX_DELAY  reconnect backoff cap seconds (300)
    PENDING_STATE_TTL    resume window for pending states that
                         have no own expiry, seconds (21600)
    LINK_TTL_SECONDS     default link lifetime seconds (86400 = 24h;
                         0 disables default expiry)
    MANAGER_URL + ORCHESTRATOR_SECRET
                         optional: Manager orchestrator base URL +
                         bearer secret; enables live worker list in
                         owner-only Admin > 🖥 Servers
"""

import asyncio
import base64
import hashlib
import heapq
import html
import io
import ipaddress
import hmac
import json
import mimetypes
import random
import re
import os
import shutil
import signal
import socket
import struct
import sys
import zlib
import threading
import time
import traceback
import urllib.parse
import urllib.request
import secrets
from collections import Counter, OrderedDict
from datetime import datetime, timedelta, timezone
try:
    from zoneinfo import ZoneInfo
    PKT = ZoneInfo("Asia/Karachi")
except Exception:  # pragma: no cover - PKT has no DST
    PKT = timezone(timedelta(hours=5), "PKT")
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from telethon import Button, TelegramClient, events
try:
    from telethon.sessions import StringSession
except Exception:
    StringSession = None
try:
    from telethon.errors import FloodWaitError
except Exception:  # local test stub
    class FloodWaitError(Exception):
        seconds = 0
try:
    from telethon.tl.types import InputDocumentFileLocation
except Exception:  # local test stub / very old telethon
    InputDocumentFileLocation = None
try:
    import botapi10  # Bot API 9.3-10.5 raw HTTP, env-flagged off
except Exception:  # pragma: no cover
    botapi10 = None

def _env_int(name, default, lo, hi):
    """Clamped int env; garbage/unset falls back to the default
    instead of crashing the process at import time."""
    try:
        value = int(os.environ.get(name, "").strip())
    except (TypeError, ValueError):
        return default
    return max(lo, min(hi, value))

def _env_bool(name, default=True):
    raw = os.environ.get(name, "").strip().lower()
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    return default

def _snap_chunk(value):
    """Largest power of two <= value in [16 KiB, 1 MiB]. Telegram's
    upload.getFile requires limit to divide 1 MiB evenly and never
    cross a 1 MiB boundary; powers of two always satisfy that."""
    size = 16 * 1024
    while size * 2 <= value and size < 1024 * 1024:
        size *= 2
    return size

BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
API_ID = os.environ.get("TELEGRAM_API_ID", "")
API_HASH = os.environ.get("TELEGRAM_API_HASH", "")
PUBLIC_BASE_URL = os.environ.get("PUBLIC_BASE_URL", "").rstrip("/")
PORT = int(os.environ.get("PORT", "8080"))
# Only enable behind a trusted reverse proxy (e.g. Render) that sets
# X-Forwarded-For; otherwise clients could spoof it to dodge the
# per-IP download/password limits.
TRUST_PROXY_HEADERS = os.environ.get(
    "TRUST_PROXY_HEADERS", "").strip().lower() in ("1", "true", "yes")
LINK_SECRET = os.environ.get("LINK_SECRET") or hashlib.sha256(
    ("anonn-file-link:" + BOT_TOKEN).encode()
).hexdigest()
DATA_FILE = os.environ.get("DATA_FILE", "data.json")
SESSION_FILE = os.environ.get("SESSION_FILE", "anonn")
LOG_TOKEN = os.environ.get("GITHUB_LOG_TOKEN") or os.environ.get("LOG_TOKEN", "")
LOG_REPO = (os.environ.get("GITHUB_LOG_REPO") or os.environ.get("LOG_REPO")
    or "nadeemshahzulfi1166-design/anonn-file-link-log")
ANTHROPIC_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
MODEL = os.environ.get("CLAUDE_MODEL", "claude-sonnet-5-6")
# Optional extra bots used ONLY as extra streaming download lanes.
# Empty (default) = single-token behavior, byte-for-byte as before.
EXTRA_BOT_TOKENS = list(dict.fromkeys(
    t.strip() for t in os.environ.get("EXTRA_BOT_TOKENS", "")
    .replace("\n", ",").split(",")
    if t.strip() and t.strip() != BOT_TOKEN))
ALLOWED = {
    int(x) for x in os.environ.get("ALLOWED_USER_IDS", "").replace(" ", "").split(",") if x
}
# Owner(s) allowed to use /admin (stats + file log) and receive
# support / bot-request DMs. Canonical env: ADMIN_USER_IDS.
# Aliases accepted because hosts/users commonly set OWNER_ID
# instead -- with only the canonical name read, a misnamed env
# silently meant ZERO DM recipients (the "msgs stay in bot, no
# DM" bug). Parsing is forgiving: any separator, brackets, junk
# tokens ignored instead of crashing startup on int().
def _parse_id_env(names, environ=None):
    environ = os.environ if environ is None else environ
    ids = set()
    for name in names:
        for tok in re.split(r"[^0-9]+", str(environ.get(name, ""))):
            if tok:
                ids.add(int(tok))
    return ids

OWNER_IDS = _parse_id_env(
    ("OWNER_ID", "OWNER_IDS", "OWNER_USER_ID", "OWNER_USER_IDS"))
ADMIN_IDS = _parse_id_env(
    ("ADMIN_USER_IDS", "ADMIN_IDS", "ADMIN_ID", "ADMIN_USER_ID")
) | OWNER_IDS
MANAGER_URL = os.environ.get("MANAGER_URL", "").rstrip("/")
ORCHESTRATOR_SECRET = os.environ.get("ORCHESTRATOR_SECRET", "")
# Worker-pool download base (Oracle main): when set, /d/ links point
# at the worker, which parallel-fetches from this origin and serves
# direct worker->user. Empty = origin serves downloads (old behavior).
WORKER_DOWNLOAD_URL = os.environ.get(
    "WORKER_DOWNLOAD_URL", "").rstrip("/")
DL_PARALLEL_SEGMENTS = _env_int("DL_PARALLEL_SEGMENTS", 8, 1, 32)

# ------------------------------------------------- Anonn bot catalog
# Single source of truth for cross-promo, fields aligned with the
# Manager catalog.json (id/name/username/emoji/tagline/status/
# category). Adding a future bot = ONE new line here; flip its
# status to "live" and generic cross-promo buttons pick it up
# automatically (self is always excluded). An entry may carry an
# explicit "url" instead of relying on the t.me/<username> form.
SELF_BOT_ID = "file-link"
BOTS = [
    {"id": "file-link", "name": "Anonn File Link", "username": "anonn_file_link_bot", "emoji": "🔗", "tagline": "Telegram file → direct download & stream link, up to 2 GB.", "status": "live", "category": "files"},
    {"id": "unzip", "name": "Anonn Unzip", "username": "anonn_unzip_bot", "emoji": "📦", "tagline": "Extract & merge archives — preview first, pick only what you need.", "status": "soon", "category": "files"},
    {"id": "convert", "name": "Anonn Convert", "username": "anonn_convert_bot", "emoji": "🔄", "tagline": "Convert & compress files: PDF, image, doc, audio, video, OCR.", "status": "soon", "category": "media"},
    {"id": "quote", "name": "Anonn Quote", "username": "anonn_quote_bot", "emoji": "💬", "tagline": "Turn any message into a beautiful quote sticker.", "status": "soon", "category": "fun"},
    {"id": "manager", "name": "Anonn Manager", "username": "anonn_manager_bot", "emoji": "🧭", "tagline": "Every Anonn bot, one tap away.", "status": "soon", "category": "meta"},
]

def bot_by_id(bot_id, bots=None):
    for entry in (BOTS if bots is None else bots):
        if entry.get("id") == bot_id:
            return entry
    return None

def bot_url(entry, source):
    """Tracked t.me link for a catalog entry (or bot id)."""
    if isinstance(entry, str):
        entry = bot_by_id(entry) or {}
    base = (entry.get("url") or
            f"https://t.me/{entry.get('username', '')}").rstrip("/")
    sep = "&" if "?" in base else "?"
    return f"{base}{sep}start={source}"

def cross_promo_button(bot_id, source, label=None):
    """One cross-promo URL button built from the catalog entry:
    emoji always comes from config, label defaults to the bot name."""
    entry = bot_by_id(bot_id) or {}
    short = str(entry.get("name", bot_id)).removeprefix("Anonn ")
    text = f"{entry.get('emoji', '🤖')} {label or short}"
    if entry.get("status") == "soon" and label is None:
        text += " · soon"
    return Button.url(text, bot_url(entry, source))

def cross_promo_buttons(source, statuses=("live",), bots=None):
    """Auto-generated cross-promo rows (2 per row) for every catalog
    bot except self whose status is in `statuses`. Generic surfaces
    use live-only so unlaunched bots never get dead buttons;
    contextual surfaces (archive → Unzip) call cross_promo_button
    directly for their one relevant bot."""
    rows, row = [], []
    for entry in (BOTS if bots is None else bots):
        if entry.get("id") == SELF_BOT_ID:
            continue
        if entry.get("username") == (bot_by_id(SELF_BOT_ID) or {}).get(
                "username"):
            continue
        if entry.get("status") not in statuses:
            continue
        short = str(entry.get("name", "")).removeprefix("Anonn ")
        label = f"{entry.get('emoji', '🤖')} {short}"
        if entry.get("status") == "soon":
            label += " · soon"
        row.append(Button.url(label, bot_url(entry, source)))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    return rows

# ------------------------------------------------------------ UI kit
SEP = "━━━━━━━━━━━━━━━"  # one clean separator on every screen

def back_button(uid=None):
    # tu() is defined in the i18n section below; resolved at call
    # time, so the label follows the user's saved language.
    label = tu(uid, "back") if uid is not None else "🔙 Back"
    return Button.inline(label, b"ui:home")

def request_bot_button(uid=None):
    """Short full-width tile (All Anonn Bots screen only); the
    family screen text carries the "Didn't find…" explanation."""
    label = tu(uid, "request_bot") if uid is not None \
        else "💡 Request a bot / Suggestions"
    return [Button.inline(label, b"ui:request_bot")]

def _button_data(b):
    return b[1] if isinstance(b, (list, tuple)) and len(b) > 1 \
        else getattr(b, "data", None)

def _button_label(b):
    if isinstance(b, (list, tuple)) and b:
        return b[0] if isinstance(b[0], str) else ""
    return getattr(b, "text", "") or ""

def _is_back(b):
    """Any Back-looking button: the standard ui:home one, or any
    🔙-labelled variant a view/handler added (🔙 Panel, 🔙 Users,
    onboarding's localized Back…). All collapse to one."""
    return _button_data(b) in (b"ui:home", "ui:home") \
        or _button_label(b).startswith("🔙")

def strip_back(buttons):
    """Buttons with every Back removed (root/start screens: the
    one place Back must NOT appear)."""
    rows = []
    for row in (buttons or []):
        # Tolerate a flat single button instead of a row of them.
        if isinstance(row, (list, tuple)) and row \
                and isinstance(row[0], str):
            row = [row]
        elif not isinstance(row, (list, tuple)):
            row = [row]
        kept = [b for b in row if not _is_back(b)]
        if kept:
            rows.append(kept)
    return rows

def with_back(buttons, uid=None):
    """Exactly ONE Back, always its own last row.

    Global dedupe: every existing Back is stripped from wherever
    a view put it — own row or crammed beside another button —
    then one standard Back row is appended. Idempotent, so a
    view that already carries Back plus the callback handler
    re-applying with_back can never double it up, and nothing
    (e.g. a promo tile) can end up below Back."""
    rows = strip_back(buttons)
    rows.append([back_button(uid)])
    return rows

# ------------------------------------------- Performance / connection tuning
# All optional; defaults are the tuned values, env only overrides.
# Streaming: 1 MiB MTProto requests (Telegram's max per getFile, was
# 512 KiB) + a bounded prefetch pipeline so the next chunk is fetched
# while the current one is written to the client. Worst-case buffer
# per download ~= (STREAM_PREFETCH_CHUNKS + 1) * STREAM_CHUNK_BYTES;
# times DL_MAX_CONCURRENT for the process ceiling.
STREAM_CHUNK_BYTES = _snap_chunk(_env_int(
    "STREAM_CHUNK_BYTES", 1024 * 1024, 16 * 1024, 1024 * 1024))
STREAM_PREFETCH_CHUNKS = _env_int("STREAM_PREFETCH_CHUNKS", 4, 0, 16)
STREAM_READ_TIMEOUT = _env_int("STREAM_READ_TIMEOUT", 300, 10, 3600)
# Hot-file metadata cache: resolved Telegram messages (media +
# file_reference) in a bounded LRU with TTL, so repeat Range
# requests (video seeking!) skip the get_messages round trip.
META_CACHE_MAX = _env_int("META_CACHE_MAX", 256, 0, 4096)
META_CACHE_TTL = _env_int("META_CACHE_TTL", 600, 0, 86400)
META_PREFETCH = _env_bool("META_PREFETCH", True)
# HTTP side: HTTP/1.1 keepalive so browsers/players/proxies reuse one
# connection across Range requests instead of TCP+TLS per chunk.
HTTP_KEEPALIVE = _env_bool("HTTP_KEEPALIVE", True)
HTTP_KEEPALIVE_TIMEOUT = _env_int("HTTP_KEEPALIVE_TIMEOUT", 30, 1, 300)
HTTP_KEEPALIVE_MAX = _env_int("HTTP_KEEPALIVE_MAX", 100, 1, 10000)
HTTP_STREAM_TIMEOUT = _env_int("HTTP_STREAM_TIMEOUT", 120, 10, 3600)
HTTP_TCP_NODELAY = _env_bool("HTTP_TCP_NODELAY", True)
HTTP_REQUEST_QUEUE = _env_int("HTTP_REQUEST_QUEUE", 1024, 5, 8192)
# Scale target: 1000 users, ALL downloads start at once (user rule:
# no queue). DL_* values are soft overload thresholds: past them a
# download still starts immediately, carries OVERLOAD_WARNING, and
# chunk/prefetch shrink hard so 1000 slow clients share bandwidth
# (slower each) instead of OOM-killing a 512 MB host.
DL_MAX_CONCURRENT = _env_int("DL_MAX_CONCURRENT", 109, 1, 100000)
DL_MAX_PER_IP = _env_int("DL_MAX_PER_IP", 4, 1, 100000)
DL_MAX_PER_USER = _env_int("DL_MAX_PER_USER", 8, 1, 100000)
DL_PER_TOKEN_CONCURRENT = _env_int("DL_PER_TOKEN_CONCURRENT", 8, 1, 100000)
DL_FIRST_BYTE_TIMEOUT = _env_int("DL_FIRST_BYTE_TIMEOUT", 25, 5, 300)
OVERLOAD_WARNING = ("⚠️ Servers overloaded — download started, "
                    "but speed will be slow.")
# Header-safe ASCII twin (HTTP headers cannot carry the emoji).
OVERLOAD_WARNING_HEADER = ("Servers overloaded - download started, "
                           "but speed will be slow.")

def stream_profile(active=None):
    """(chunk_bytes, prefetch_chunks) for the current load.
    Outstanding speed when quiet, survival when slammed: <=8
    active = 1 MiB x5 buffered (~5 MiB/dl); 109 = 256 KiB x2;
    1000 = 32 KiB serial (~64 KiB/dl, ~64 MiB total) so all-start
    cannot OOM a 512 MB host. Env chunk/prefetch are ceilings."""
    if active is None:
        active = _dl_gate.active if "_dl_gate" in globals() else 0
    if active <= 8:
        chunk, prefetch = STREAM_CHUNK_BYTES, STREAM_PREFETCH_CHUNKS
    elif active <= 32:
        chunk = min(STREAM_CHUNK_BYTES, 512 * 1024)
        prefetch = min(STREAM_PREFETCH_CHUNKS, 2)
    elif active <= 109:
        chunk = min(STREAM_CHUNK_BYTES, 256 * 1024)
        prefetch = min(STREAM_PREFETCH_CHUNKS, 1)
    elif active <= 256:
        chunk = min(STREAM_CHUNK_BYTES, 128 * 1024)
        prefetch = min(STREAM_PREFETCH_CHUNKS, 1)
    elif active <= 512:
        chunk = min(STREAM_CHUNK_BYTES, 64 * 1024)
        prefetch = min(STREAM_PREFETCH_CHUNKS, 1)
    else:
        chunk = min(STREAM_CHUNK_BYTES, 32 * 1024)
        prefetch = 0  # serial: one small buffer per download
    return chunk, prefetch
# Telethon connection tuning; defaults match Telethon's own, so
# setting nothing preserves the previous behavior exactly.
TG_CONNECTION_RETRIES = _env_int("TG_CONNECTION_RETRIES", 5, 0, 100)
TG_RETRY_DELAY = _env_int("TG_RETRY_DELAY", 1, 0, 60)
TG_REQUEST_RETRIES = _env_int("TG_REQUEST_RETRIES", 5, 0, 100)
TG_FLOOD_SLEEP_THRESHOLD = _env_int(
    "TG_FLOOD_SLEEP_THRESHOLD", 60, 0, 3600)
TG_TIMEOUT = _env_int("TG_TIMEOUT", 10, 1, 120)
TG_AUTO_RECONNECT = _env_bool("TG_AUTO_RECONNECT", True)
# Reliability tuning; defaults are safe on a 512 MB free-tier host.
SHUTDOWN_TIMEOUT = _env_int("SHUTDOWN_TIMEOUT", 25, 1, 120)
HEALTH_STALE_SECONDS = _env_int("HEALTH_STALE_SECONDS", 75, 15, 3600)
DISK_MIN_FREE_BYTES = _env_int("DISK_MIN_FREE_MB", 8, 0, 102400) * 1024 * 1024
RSS_WARN_BYTES = _env_int("RSS_WARN_MB", 450, 0, 102400) * 1024 * 1024
RSS_MAX_BYTES = _env_int("RSS_MAX_MB", 0, 0, 102400) * 1024 * 1024
RECONNECT_MAX_DELAY = _env_int("RECONNECT_MAX_DELAY", 300, 5, 3600)
PENDING_STATE_TTL = _env_int("PENDING_STATE_TTL", 21600, 60, 604800)
LINK_TTL_SECONDS = _env_int("LINK_TTL_SECONDS", 86400, 0, 31536000)

def _tg_client_kwargs():
    """Connection-tuning kwargs shared by the main client and every
    pool lane, so lanes behave identically to the main bot."""
    return {"connection_retries": TG_CONNECTION_RETRIES,
            "retry_delay": TG_RETRY_DELAY,
            "request_retries": TG_REQUEST_RETRIES,
            "flood_sleep_threshold": TG_FLOOD_SLEEP_THRESHOLD,
            "timeout": TG_TIMEOUT,
            "auto_reconnect": TG_AUTO_RECONNECT}

# ------------------------------------------------------- Optional AI layer
# Provider-agnostic OpenAI-compatible chat completions. Default OFF:
# no AI_API_KEY -> every AI button/command below stays hidden.
# Recommended free provider: Google Gemini (AI Studio key, no card) via
# its OpenAI-compatible endpoint; Groq/OpenRouter/Cloudflare also work
# by changing AI_BASE_URL + AI_MODEL. See README "Optional AI".
AI_API_KEY = os.environ.get("AI_API_KEY", "").strip()
AI_BASE_URL = (os.environ.get("AI_BASE_URL", "").strip().rstrip("/")
               or "https://generativelanguage.googleapis.com/v1beta/openai")
AI_MODEL = os.environ.get("AI_MODEL", "").strip() or "gemini-3.5-flash-lite"
AI_TIMEOUT = max(5, min(120, int(os.environ.get("AI_TIMEOUT", "30") or 30)))
AI_MAX_INPUT_CHARS = 12000
AI_DISCLAIMER = "🤖 AI-generated — may be wrong. Verify before relying on it."

class AIError(Exception):
    pass

def ai_enabled():
    return bool(AI_API_KEY and AI_MODEL)

def _ai_day(now=None):
    return time.strftime("%Y-%m-%d", time.gmtime(now or time.time()))

def ai_usage_today(uid, now=None):
    rec = STORE.get("ai_usage", {}).get(str(uid), {})
    return int(rec.get("count", 0)) if rec.get("date") == _ai_day(now) else 0

def _ai_record(uid, kind, ok, chars_in=0, chars_out=0, error=None,
               count_attempt=True):
    """Admin log + daily counter. Prompt/answer content is NEVER logged."""
    with _lock:
        usage = STORE.setdefault("ai_usage", {})
        rec = usage.get(str(uid), {})
        count = int(rec.get("count", 0)) if rec.get("date") == _ai_day() else 0
        usage[str(uid)] = {"date": _ai_day(),
                           "count": count + (1 if count_attempt else 0)}
        log = STORE.setdefault("ai_log", [])
        log.append({"ts": time.time(), "user_id": uid, "kind": kind,
                    "model": AI_MODEL, "ok": bool(ok),
                    "chars_in": int(chars_in), "chars_out": int(chars_out),
                    "error": (str(error)[:80] if error else None)})
        save_store(STORE)
    sync_log_async()

def ai_check_cap(uid):
    """Error text if today's AI cap is hit, else None. Counts attempts
    (recorded in ai_ask) so failures can't be spammed for free."""
    cap = ai_daily_cap(uid)
    if ai_usage_today(uid) >= cap:
        return (f"🚫 Daily AI limit reached ({cap}/day). "
                "It resets at 00:00 UTC.")
    return None

def _ai_reserve(uid):
    """Atomically check + count one attempt BEFORE the provider call,
    so concurrent requests can't all pass the cap check at once."""
    with _lock:
        err = ai_check_cap(uid)
        if err:
            return err
        usage = STORE.setdefault("ai_usage", {})
        usage[str(uid)] = {"date": _ai_day(),
                           "count": ai_usage_today(uid) + 1}
        save_store(STORE)
    return None

def ai_chat(messages, timeout=None):
    """One OpenAI-compatible chat completion. Raises AIError with a
    user-safe message; provider bodies/keys never leak to users."""
    if not ai_enabled():
        raise AIError("AI is not enabled on this bot.")
    payload = {"model": AI_MODEL, "messages": messages,
               "max_tokens": 900, "temperature": 0.4}
    req = urllib.request.Request(
        AI_BASE_URL + "/chat/completions",
        data=json.dumps(payload).encode(), method="POST",
        headers={"Content-Type": "application/json",
                 "Authorization": f"Bearer {AI_API_KEY}",
                 "User-Agent": "anonn-bots"})
    try:
        with urllib.request.urlopen(req, timeout=timeout or AI_TIMEOUT) as r:
            raw = r.read(1024 * 1024 + 1)
            if len(raw) > 1024 * 1024:
                raise AIError("🤖 AI returned an oversized reply.")
            result = json.loads(raw)
    except AIError:
        raise
    except urllib.error.HTTPError as e:
        if e.code == 429:
            raise AIError("🤖 AI free quota is busy/exhausted right now — "
                          "try again later.")
        raise AIError(f"🤖 AI provider error (HTTP {e.code}). Try later.")
    except Exception:
        raise AIError("🤖 AI is unreachable right now — try again later.")
    try:
        text = result["choices"][0]["message"]["content"]
        if isinstance(text, list):  # some providers return content parts
            text = "".join(p.get("text", "") for p in text
                           if isinstance(p, dict))
    except Exception:
        raise AIError("🤖 AI returned an unreadable reply. Try again.")
    text = (text or "").strip()
    if not text:
        raise AIError("🤖 AI returned an empty reply. Try again.")
    return text[:3500]

def ai_ask(uid, kind, system, user_text):
    """Cap-checked, logged AI call. Returns answer text or raises AIError."""
    err = _ai_reserve(uid)
    if err:
        raise AIError(err)
    user_text = (user_text or "")[:AI_MAX_INPUT_CHARS]
    try:
        answer = ai_chat([{"role": "system", "content": system},
                          {"role": "user", "content": user_text}])
    except AIError as e:
        _ai_record(uid, kind, False, len(user_text), 0, type(e).__name__,
                   count_attempt=False)
        raise
    _ai_record(uid, kind, True, len(user_text), len(answer),
               count_attempt=False)
    return answer

def ai_admin_line():
    log = STORE.get("ai_log", [])
    today = [e for e in log if _ai_day(e.get("ts")) == _ai_day()]
    ok = sum(1 for e in today if e.get("ok"))
    return (f"🤖 AI ({AI_MODEL}): {len(today)} call(s) today · {ok} ok · "
            f"{len(today) - ok} failed" if ai_enabled()
            else "🤖 AI: off (no AI_API_KEY)")

def ai_daily_cap(uid):
    """File Link has no tiers: regular users 5/day, admins 100/day
    (still capped — protects the shared free-provider quota)."""
    return 100 if is_admin(uid) else 5

AI_TEXT_EXTS = (".txt", ".md", ".log", ".csv", ".tsv", ".json", ".xml",
                ".html", ".htm", ".srt", ".ini", ".yaml", ".yml")
AI_SUMMARY_MAX_BYTES = 5 * 1024 * 1024

def is_summarizable(meta):
    name = (meta.get("name") or "").lower()
    mime = (meta.get("mime") or "").lower()
    if (meta.get("size") or 0) > AI_SUMMARY_MAX_BYTES:
        return False
    return (name.endswith(AI_TEXT_EXTS) or name.endswith(".pdf")
            or mime.startswith("text/") or mime == "application/pdf"
            or mime == "application/json")

def extract_pdf_text(data, limit=AI_MAX_INPUT_CHARS):
    """Best-effort text from simple PDFs: FlateDecode streams + Tj/TJ
    string operators. Scanned/image PDFs yield '' (handled gracefully)."""
    chunks = []
    budget = 1024 * 1024  # decompression-bomb guard: text we keep is
    # capped at `limit` chars anyway, never inflate unboundedly.
    for m in re.finditer(rb"stream\r?\n(.*?)\r?\nendstream", data, re.S):
        if budget <= 0:
            break
        raw = m.group(1)
        try:
            raw = zlib.decompressobj().decompress(raw, budget)
        except Exception:
            raw = raw[:budget]
        budget -= len(raw)
        for s in re.findall(rb"\((?:\\.|[^\\()])*\)\s*Tj", raw):
            chunks.append(s[1:s.rfind(b")")])
        for arr in re.findall(rb"\[(.*?)\]\s*TJ", raw, re.S):
            chunks.extend(re.findall(rb"\((?:\\.|[^\\()])*\)", arr))
    text = b" ".join(c[1:-1] if c.startswith(b"(") else c for c in chunks)
    text = text.replace(b"\\(", b"(").replace(b"\\)", b")") \
               .replace(b"\\\\", b"\\")
    return text.decode("utf-8", "ignore")[:limit].strip()

def file_text_for_ai(meta, data):
    name = (meta.get("name") or "").lower()
    if name.endswith(".pdf") or (meta.get("mime") or "") == "application/pdf":
        return extract_pdf_text(data)
    return data.decode("utf-8", "ignore")[:AI_MAX_INPUT_CHARS].strip()

_lock = threading.RLock()
_client = None
_connected = False
_log_loaded = threading.Event()
_dl_per_ip = {}          # ip -> active count (compat/metrics)
_dl_ip_lock = threading.Lock()

class DownloadGate:
    """No-queue admission (user rule): EVERY download starts at
    once. max_active / per-IP / per-user are soft overload
    thresholds only — crossing one flags the download overloaded
    (warning to the user, smaller buffers via stream_profile),
    it never waits and is never rejected for load. Thread-safe,
    O(1) admit/release so admission itself is never the bottleneck."""
    def __init__(self, max_active, max_per_ip, max_per_user,
                 max_queue=None):  # max_queue: ignored, legacy env
        self.max_active = max_active
        self.max_per_ip = max_per_ip
        self.max_per_user = max_per_user
        self._lock = threading.Lock()
        self._active = 0
        self._overloaded_active = 0
        self._overloaded_started = 0
        self._per_ip = {}
        self._per_user = {}
    @property
    def active(self):
        with self._lock:
            return self._active
    @property
    def queued(self):
        return 0  # compat: there is no queue
    @property
    def overloaded(self):
        with self._lock:
            return self._active >= self.max_active
    def admit(self, ip, user=None):
        """Start now; returns True if this download is overloaded
        (past a soft threshold) so the caller can warn the user.
        Caller must release(ip, user, overloaded)."""
        with self._lock:
            overloaded = (
                self._active >= self.max_active
                or self._per_ip.get(ip, 0) >= self.max_per_ip
                or (user is not None
                    and self._per_user.get(user, 0) >= self.max_per_user))
            self._active += 1
            self._per_ip[ip] = self._per_ip.get(ip, 0) + 1
            if user is not None:
                self._per_user[user] = self._per_user.get(user, 0) + 1
            if overloaded:
                self._overloaded_active += 1
                self._overloaded_started += 1
            with _dl_ip_lock:
                _dl_per_ip[ip] = self._per_ip[ip]
            return overloaded
    def acquire(self, ip, user=None, timeout=None):
        """Compat wrapper: always True, immediately (no queue)."""
        self.admit(ip, user)
        return True
    def release(self, ip, user=None, overloaded=False):
        with self._lock:
            self._active = max(0, self._active - 1)
            if overloaded:
                self._overloaded_active = max(
                    0, self._overloaded_active - 1)
            for table, key in ((self._per_ip, ip),
                               (self._per_user, user)):
                if key is not None and table.get(key):
                    table[key] -= 1
                    if table[key] <= 0:
                        table.pop(key, None)
            with _dl_ip_lock:
                if self._per_ip.get(ip):
                    _dl_per_ip[ip] = self._per_ip[ip]
                else:
                    _dl_per_ip.pop(ip, None)
    def status(self):
        with self._lock:
            overloaded = self._active >= self.max_active
            return {"active": self._active,
                    "queued": 0,
                    "max_concurrent": self.max_active,
                    "per_ip_cap": self.max_per_ip,
                    "per_user_cap": self.max_per_user,
                    "overloaded": overloaded,
                    "overloaded_active": self._overloaded_active,
                    "overloaded_started": self._overloaded_started,
                    "warning": OVERLOAD_WARNING if overloaded else None}

_dl_gate = DownloadGate(DL_MAX_CONCURRENT, DL_MAX_PER_IP,
                        DL_MAX_PER_USER)

def overload_warning_text():
    """Exact user warning when the pool is past its soft cap,
    else '' — for link replies / watch page. Downloads still
    start either way; this only sets speed expectations."""
    return OVERLOAD_WARNING if _dl_gate.overloaded else ""

# ------------------------------------------------------- Reliability core
# One bad update / HTTP request / background task must never kill the
# bot; a wedged loop must show up in /health; SIGTERM must flush
# state before exit; pending user states must survive a restart (or
# expire cleanly). Helpers here reference later-defined globals
# (STORE, save_store, pending dicts, ...) at call time only.
_heartbeat_at = 0.0        # last watchdog tick (loop-alive proof)
_ever_connected = False    # watchdog may re-mark connected only after
_shutting_down = False
_force_shutdown = False    # second signal: stop waiting, exit fast
_shutdown_thread_event = threading.Event()
_shutdown_async_event = None   # asyncio.Event, created in main()
_http_server = None
_store_dirty = False       # a save was refused/failed; retry later
_pending_restored = False  # snapshot-on-save armed only after restore
_inflight_handlers = set()     # asyncio Tasks running update handlers
_bg_tasks = set()              # spawned background Tasks (tracked)
_inflight_http = 0             # HTTP streams in progress (threads)
_inflight_http_lock = threading.Lock()
_resource_warn_at = 0.0
_boot_info = {}            # {boots_10min, crash_loop, ts} for alerts

def _log_exc(context, exc):
    """Log with traceback; never raise (logging must not kill us)."""
    try:
        print(f"{context}: {exc!r}", file=sys.stderr, flush=True)
        traceback.print_exception(type(exc), exc, exc.__traceback__,
                                  file=sys.stderr)
    except Exception:
        pass

def _record_failure_safe(kind):
    try:
        fn = globals().get("record_failure")
        if fn is not None:
            fn(kind)
    except Exception:
        pass  # failure-counting must never become the failure

def backoff_delay(attempt, base=1.0, cap=None, rand=None):
    """Exponential backoff with equal jitter, capped. attempt>=0."""
    cap = RECONNECT_MAX_DELAY if cap is None else cap
    ceiling = min(cap, base * (2 ** max(0, min(attempt, 30))))
    rand = random.random if rand is None else rand
    return ceiling / 2 + rand() * (ceiling / 2)

# Config/auth failures retrying cannot fix: surface them (exit /
# give up the lane) instead of crash-looping or spinning forever.
_FATAL_AUTH_ERRORS = frozenset({
    "AccessTokenInvalidError", "AccessTokenExpiredError",
    "ApiIdInvalidError", "ApiIdPublishedFloodError",
    "AuthKeyUnregisteredError", "AuthKeyDuplicatedError",
    "BotMethodInvalidError", "UserDeactivatedBanError"})

def floodwait_delay(exc, cap=3600, buffer=5):
    """Sleep for a FloodWait: its seconds + small buffer, clamped so
    a bogus/huge value can't park the bot (retry re-waits if needed)."""
    try:
        seconds = float(getattr(exc, "seconds", 0) or 0)
    except (TypeError, ValueError):
        seconds = 0.0
    return max(0.0, min(cap, seconds + buffer))

def disk_free_bytes(path=None):
    try:
        target = path or os.path.dirname(os.path.abspath(DATA_FILE))
        return shutil.disk_usage(target).free
    except Exception:
        return None  # unknown: don't block work on a failed probe

def disk_ok(needed=0):
    free = disk_free_bytes()
    return free is None or free >= needed + DISK_MIN_FREE_BYTES

def rss_bytes():
    """Current RSS where the OS exposes it (/proc), else peak RSS."""
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
    except Exception:
        pass
    try:
        import resource
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    except Exception:
        return None

def memory_ok(extra=0):
    if not RSS_MAX_BYTES:
        return True
    rss = rss_bytes()
    return rss is None or rss + max(0, extra) <= RSS_MAX_BYTES

def resource_status():
    return {"disk_free": disk_free_bytes(), "rss": rss_bytes(),
            "store_dirty": _store_dirty}

def _resource_check_log():
    """Throttled warn when disk/RSS cross thresholds (log only;
    hard refusals happen at the write/download call sites)."""
    global _resource_warn_at
    now = time.time()
    if now - _resource_warn_at < 300:
        return
    free, rss = disk_free_bytes(), rss_bytes()
    problems = []
    if free is not None and free < DISK_MIN_FREE_BYTES:
        problems.append(f"disk free {free // (1024 * 1024)} MiB")
    if RSS_WARN_BYTES and rss and rss > RSS_WARN_BYTES:
        problems.append(f"RSS {rss // (1024 * 1024)} MiB")
    if problems:
        _resource_warn_at = now
        print("Resource warning: " + ", ".join(problems),
              file=sys.stderr, flush=True)

def health_status(now=None):
    """(ok, detail): ok only if Telegram is connected AND the event
    loop heartbeat is fresh AND we're not shutting down. HTTP being
    up alone is never enough."""
    now = time.time() if now is None else now
    loop = globals().get("_loop")
    client_connected = None
    if _client is not None:
        checker = getattr(_client, "is_connected", None)
        if callable(checker):
            try:
                client_connected = bool(checker())
            except Exception:
                client_connected = False
    heartbeat_age = (now - _heartbeat_at) if _heartbeat_at else None
    reasons = []
    if _shutting_down:
        reasons.append("shutting down")
    if _client is None or not _connected:
        reasons.append("telegram not connected")
    elif client_connected is False:
        reasons.append("telegram disconnected")
    if loop is None or not loop.is_running():
        reasons.append("event loop not running")
    elif heartbeat_age is None or heartbeat_age > HEALTH_STALE_SECONDS:
        reasons.append("event loop heartbeat stale")
    detail = {"ok": not reasons, "reasons": reasons,
              "connected": bool(_connected and _client is not None),
              "heartbeat_age": heartbeat_age,
              "uptime": round(now - START_TIME, 1)
              if "START_TIME" in globals() else None,
              "downloads": _dl_gate.status(),
              "tokens": pool_status() if "pool_status" in globals()
              else {"configured": len(EXTRA_BOT_TOKENS)},
              **resource_status()}
    return not reasons, detail

def _spawn(coro, name="background"):
    """create_task with tracking + exception isolation: a failing
    background job logs and dies alone, never silently, never taking
    the loop (or a 'exception never retrieved' warning) with it."""
    async def _runner():
        try:
            return await coro
        except asyncio.CancelledError:
            raise
        except FloodWaitError as e:
            print(f"{name}: FloodWait {getattr(e, 'seconds', '?')}s",
                  file=sys.stderr, flush=True)
            _record_failure_safe("floodwait")
        except Exception as e:
            _log_exc(name, e)
            _record_failure_safe(name.replace(" ", "_")[:32])
    task = asyncio.ensure_future(_runner())
    _bg_tasks.add(task)
    task.add_done_callback(_bg_tasks.discard)
    return task

def guarded_handler(name, fn):
    """Wrap a Telethon update handler: one bad update logs, counts,
    best-effort replies, persists pending state, and returns — the
    bot keeps serving the next update no matter what."""
    async def _wrapped(event):
        if _shutting_down:
            print(f"{name}: update dropped (shutting down)",
                  file=sys.stderr, flush=True)
            return None
        task = asyncio.current_task()
        if task is not None:
            _inflight_handlers.add(task)
        try:
            return await fn(event)
        except asyncio.CancelledError:
            raise
        except FloodWaitError as e:
            print(f"{name}: FloodWait {getattr(e, 'seconds', '?')}s; "
                  "update dropped, bot alive",
                  file=sys.stderr, flush=True)
            _record_failure_safe("floodwait")
            return None
        except Exception as e:
            _log_exc(f"{name} handler error", e)
            _record_failure_safe(name)
            try:  # tell the user, but a failed reply changes nothing
                if name == "callback" and hasattr(event, "answer"):
                    await event.answer(
                        tu(getattr(event, "sender_id", None),
                           "err_failed_short"),
                        alert=True)
                elif name == "inline" and hasattr(event, "answer"):
                    await event.answer([], cache_time=0, private=True)
                elif hasattr(event, "reply"):
                    _uid = getattr(event, "sender_id", None)
                    view, buttons = error_view(
                        tu(_uid, "err_generic"), uid=_uid)
                    await event.reply(view, buttons=buttons)
            except Exception:
                pass
            return None
        finally:
            if task is not None:
                _inflight_handlers.discard(task)
            try:
                persist_pending()
            except Exception as e:
                _log_exc("persist_pending", e)
    _wrapped.__name__ = f"guarded_{name}"
    return _wrapped

# ------------------------------------------- Pending-state persistence
# Batch / password / support / search / broadcast-compose states used
# to live only in RAM: a restart silently ate them. They are now
# snapshotted (serializable parts only — no events/timers/messages,
# never a password itself) into STORE["pending"], which rides both
# data.json and the permanent GitHub log, and restored on boot.
# Expired or malformed entries are dropped cleanly, never crash.
def _pending_dict(name):
    value = globals().get(name)
    return value if isinstance(value, dict) else {}

def _valid_pending_meta(meta):
    return (isinstance(meta, dict)
            and isinstance(meta.get("chat_id"), int)
            and isinstance(meta.get("message_id"), int)
            and isinstance(meta.get("size", 0), int)
            and meta.get("size", 0) >= 0)

def pending_snapshot(now=None):
    now = time.time() if now is None else now
    batches = []
    for key, batch in _pending_dict("_batches").items():
        if not (isinstance(key, tuple) and len(key) == 2
                and isinstance(batch, dict)):
            continue
        items = [dict(m) for m in batch.get("items", [])
                 if _valid_pending_meta(m)][:50]
        batches.append({"chat_id": key[0], "sender_id": key[1],
                        "items": items,
                        "explicit": bool(batch.get("explicit")),
                        "started": batch.get("started") or now})
    def _triples(name):
        out = {}
        for uid, value in _pending_dict(name).items():
            if isinstance(value, (list, tuple)) and len(value) == 3 \
                    and isinstance(value[2], (int, float)) \
                    and value[2] > now:
                out[str(uid)] = [value[0], value[1], value[2]]
        return out
    def _expiries(name):
        return {str(uid): exp for uid, exp
                in _pending_dict(name).items()
                if isinstance(exp, (int, float)) and exp > now}
    broadcast = {}
    for uid, state in _pending_dict("_broadcast").items():
        if isinstance(state, dict) and state.get("stage") in (
                "compose", "audience", "preview", "confirm",
                "stopped", "sending"):
            # A send in flight at snapshot time restores as
            # 'stopped' with its checkpointed remaining list
            # (persisted every 10 sends): the admin resumes
            # manually; a hard crash may re-send up to the
            # last checkpoint window, a clean Stop never does.
            stage = state["stage"]
            remaining = []
            for r in state.get("remaining") or []:
                if isinstance(r, int) and not isinstance(r, bool):
                    remaining.append(r)
            broadcast[str(uid)] = {
                "stage": "stopped" if stage == "sending" else stage,
                "text": str(state.get("text", ""))[:3500],
                "audience": state.get("audience", "all"),
                "remaining": remaining[:10000]}
    return {"v": 1, "saved_at": now, "batches": batches,
            "pw_awaiting": _triples("_pw_awaiting"),
            "zip_search_awaiting": _triples("_zip_search_awaiting"),
            "support_awaiting": _expiries("_support_awaiting"),
            "bot_request_awaiting": _expiries(
                "_bot_request_awaiting"),
            "search_awaiting": _expiries("_search_awaiting"),
            "support_reply_awaiting": {
                str(uid): str(tid) for uid, tid in
                _pending_dict("_support_reply_awaiting").items()},
            "broadcast": broadcast}

def persist_pending(now=None):
    """Snapshot pending state if it changed; save + sync. No-op
    until restore has run (so a boot-time save can't wipe the
    not-yet-restored snapshot with empty live dicts)."""
    if not _pending_restored:
        return False
    snapshot = pending_snapshot(now)
    with _lock:
        old = STORE.get("pending") or {}
        comparable_old = {k: v for k, v in old.items()
                          if k != "saved_at"}
        comparable_new = {k: v for k, v in snapshot.items()
                          if k != "saved_at"}
        if comparable_old == comparable_new:
            return False
        STORE["pending"] = snapshot
        save_store(STORE)
    sync_log_async()
    return True

def prune_pending(now=None):
    """Drop already-expired awaiting entries (watchdog housekeeping;
    they are dead weight and would only confuse later messages)."""
    now = time.time() if now is None else now
    removed = 0
    for name in ("_pw_awaiting", "_zip_search_awaiting"):
        for uid, value in list(_pending_dict(name).items()):
            if not (isinstance(value, (list, tuple))
                    and len(value) == 3
                    and isinstance(value[2], (int, float))
                    and value[2] > now):
                _pending_dict(name).pop(uid, None)
                removed += 1
    for name in ("_support_awaiting", "_search_awaiting",
                 "_bot_request_awaiting"):
        for uid, exp in list(_pending_dict(name).items()):
            if not isinstance(exp, (int, float)) or exp <= now:
                _pending_dict(name).pop(uid, None)
                removed += 1
    return removed

def restore_pending(now=None):
    """Restore STORE["pending"] into the live dicts. Returns
    (counts, flush_keys): auto-batches whose window passed while we
    were down (with >=2 files) come back in _batches and their keys
    are returned so the caller can flush their summary once
    connected. Anything expired/malformed is dropped, never raised."""
    global _pending_restored
    now = time.time() if now is None else now
    counts = {"batches": 0, "pw": 0, "support": 0, "broadcast": 0,
              "dropped": 0}
    flush_keys = []
    try:
        snapshot = STORE.get("pending")
        if not isinstance(snapshot, dict):
            snapshot = {}
        saved_at = snapshot.get("saved_at")
        snapshot_fresh = isinstance(saved_at, (int, float)) and \
            now - saved_at <= PENDING_STATE_TTL
        batch_window = globals().get("BATCH_WINDOW", 10.0)
        for entry in snapshot.get("batches") or []:
            try:
                if not isinstance(entry, dict):
                    raise ValueError("batch not an object")
                chat_id, sender_id = entry["chat_id"], entry["sender_id"]
                if not isinstance(chat_id, int) \
                        or not isinstance(sender_id, int):
                    raise ValueError("batch ids not ints")
                items = [dict(m) for m in entry.get("items") or []
                         if _valid_pending_meta(m)][:50]
                started = entry.get("started")
                started = started if isinstance(started, (int, float)) \
                    else now
                explicit = bool(entry.get("explicit"))
                if explicit and now - started > PENDING_STATE_TTL:
                    counts["dropped"] += 1
                    continue  # stale collecting session: expire clean
                key = (chat_id, sender_id)
                _pending_dict("_batches")[key] = {
                    "items": items, "explicit": explicit,
                    "event": None, "started": started, "timer": None,
                    "screen_msg": None}
                counts["batches"] += 1
                if not explicit and now - started > batch_window:
                    if len(items) >= 2:
                        flush_keys.append(key)  # summary still owed
                    else:
                        _pending_dict("_batches").pop(key, None)
                        counts["batches"] -= 1  # link already sent
                elif not explicit:
                    schedule = globals().get("_schedule_batch_flush")
                    if schedule is not None:
                        try:
                            schedule(key, max(
                                0.1, started + batch_window - now))
                        except Exception:
                            pass  # watchdog flushes it when due
            except Exception:
                counts["dropped"] += 1
        def _restore_triples(snap_key, dict_name, count_key):
            for uid, value in (snapshot.get(snap_key) or {}).items():
                try:
                    if isinstance(value, (list, tuple)) \
                            and len(value) == 3 \
                            and isinstance(value[2], (int, float)) \
                            and value[2] > now:
                        _pending_dict(dict_name)[int(uid)] = (
                            value[0], value[1], value[2])
                        counts[count_key] += 1
                    else:
                        counts["dropped"] += 1
                except Exception:
                    counts["dropped"] += 1
        def _restore_expiries(snap_key, dict_name, count_key):
            for uid, exp in (snapshot.get(snap_key) or {}).items():
                try:
                    if isinstance(exp, (int, float)) and exp > now:
                        _pending_dict(dict_name)[int(uid)] = exp
                        counts[count_key] += 1
                    else:
                        counts["dropped"] += 1
                except Exception:
                    counts["dropped"] += 1
        _restore_triples("pw_awaiting", "_pw_awaiting", "pw")
        _restore_triples("zip_search_awaiting",
                         "_zip_search_awaiting", "dropped")
        _restore_expiries("support_awaiting", "_support_awaiting",
                          "support")
        _restore_expiries("bot_request_awaiting",
                          "_bot_request_awaiting", "dropped")
        _restore_expiries("search_awaiting", "_search_awaiting",
                          "dropped")
        # States with no own expiry resume only from a fresh snapshot.
        if snapshot_fresh:
            for uid, tid in (snapshot.get("support_reply_awaiting")
                             or {}).items():
                try:
                    _pending_dict("_support_reply_awaiting")[int(uid)] \
                        = str(tid)
                    counts["support"] += 1
                except Exception:
                    counts["dropped"] += 1
            for uid, state in (snapshot.get("broadcast")
                               or {}).items():
                try:
                    if isinstance(state, dict) and state.get(
                            "stage") in ("compose", "audience",
                                         "preview", "confirm",
                                         "stopped", "sending"):
                        stage = state["stage"]
                        remaining = [r for r in
                                     state.get("remaining") or []
                                     if isinstance(r, int)
                                     and not isinstance(r, bool)]
                        _pending_dict("_broadcast")[int(uid)] = {
                            "stage": ("stopped" if stage == "sending"
                                      else stage),
                            "text": str(state.get("text", ""))[:3500],
                            "audience": state.get("audience", "all"),
                            "remaining": remaining[:10000]}
                        counts["broadcast"] += 1
                    else:
                        counts["dropped"] += 1
                except Exception:
                    counts["dropped"] += 1
    except Exception as e:
        _log_exc("restore_pending", e)
    finally:
        _pending_restored = True
    if any(counts.values()):
        print(f"Pending state restored: {counts} "
              f"(flush owed: {len(flush_keys)})", flush=True)
    return counts, flush_keys

def record_boot(now=None):
    """Persist this boot's timestamp (rides the permanent log, so it
    survives disk wipes) and report crash-looping: >3 boots/10min."""
    global _boot_info
    now = time.time() if now is None else now
    with _lock:
        boots = [b for b in STORE.get("boots", [])
                 if isinstance(b, (int, float))]
        boots.append(now)
        STORE["boots"] = boots  # kept in full, like every log here
        recent = [b for b in boots if now - b <= 600]
        _boot_info = {"ts": now, "boots_10min": len(recent),
                      "crash_loop": len(recent) > 3}
        try:
            _record_admin_action(
                None, "crash_loop" if _boot_info["crash_loop"]
                else "restart",
                detail={"boots_10min": len(recent)})
        except Exception:
            pass
        save_store(STORE)
    sync_log_async()
    return dict(_boot_info)

def cleanup_stale_temps():
    """Remove leftover store temp files from a crashed write.
    Only our own DATA_FILE.<pid>.<tid>.tmp pattern, never data."""
    removed = 0
    try:
        directory = os.path.dirname(os.path.abspath(DATA_FILE))
        prefix = os.path.basename(DATA_FILE) + "."
        for name in os.listdir(directory):
            if name.startswith(prefix) and name.endswith(".tmp") \
                    and f".{os.getpid()}." not in name:
                try:
                    os.remove(os.path.join(directory, name))
                    removed += 1
                except OSError:
                    pass
    except Exception as e:
        _log_exc("cleanup_stale_temps", e)
    if removed:
        print(f"Cleaned {removed} stale temp file(s)", flush=True)
    return removed

def startup_self_check(probe_log=False):
    """Non-fatal boot diagnostics: env, store shape, disk/RSS, and
    permanent-log reachability. Returns a dict; logs one summary.
    Missing required env is reported (main still exits on it);
    everything else degrades, never blocks startup."""
    check = {}
    try:
        check["env_missing"] = [n for n, v in (
            ("TELEGRAM_BOT_TOKEN", BOT_TOKEN),
            ("TELEGRAM_API_ID", API_ID),
            ("TELEGRAM_API_HASH", API_HASH)) if not v]
        check["public_base_url"] = bool(PUBLIC_BASE_URL)
        _recips = owner_recipients()
        check["owner_dm_recipients"] = len(_recips)
        if not _recips:
            check["owner_dm"] = ("NOT CONFIGURED: set ADMIN_USER_IDS "
                                 "(or OWNER_ID) on the host -- support/"
                                 "request DMs have nowhere to go")
        store = globals().get("STORE") or {}
        check["store"] = {
            "users": len(store.get("users", {}))
            if isinstance(store.get("users"), dict) else "bad",
            "log_entries": len(store.get("log", []))
            if isinstance(store.get("log"), list) else "bad",
            "bad_log_entries": sum(
                1 for e in store.get("log", [])
                if not isinstance(e, dict))
            if isinstance(store.get("log"), list) else "bad"}
        check.update(resource_status())
        if not LOG_TOKEN:
            check["log_repo"] = "local-only (LOG_TOKEN unset)"
        elif probe_log:
            try:
                _gh_log("GET", timeout=5)
                check["log_repo"] = "reachable"
            except Exception as e:
                # 404 = reachable, just no log.json yet.
                check["log_repo"] = "reachable (no log yet)" \
                    if getattr(e, "code", None) == 404 \
                    else f"unreachable: {e!r}"
        else:
            check["log_repo"] = "ok" if globals().get(
                "_log_load_ok") else "load failed (sync paused)"
    except Exception as e:
        _log_exc("startup_self_check", e)
        check["error"] = repr(e)
    print(f"Startup self-check: {check}", flush=True)
    return check

def flush_permanent_log(timeout=15):
    """Synchronous permanent-log sync for shutdown. Waits for the
    async worker to go idle first so two PUTs never race; bounded,
    never raises. True if synced (or nothing to sync)."""
    if not LOG_TOKEN:
        return True
    deadline = time.time() + max(0, timeout)
    while globals().get("_sync_running") and time.time() < deadline \
            and not _force_shutdown:
        time.sleep(0.1)
    if globals().get("_sync_running"):
        print("Log sync worker busy; skipping final sync",
              file=sys.stderr, flush=True)
        return False
    try:
        _sync_log_once()
        return True
    except Exception as e:
        _log_exc("final log sync", e)
        return False

def flush_state(timeout=15):
    """Park everything durable: pending snapshot, store file,
    permanent log. Bounded and never raises (shutdown path)."""
    deadline = time.time() + max(0, timeout)
    try:
        if _pending_restored:
            with _lock:
                STORE["pending"] = pending_snapshot()
        impl = globals().get("_save_store_impl")
        if impl is not None:
            impl(STORE, force=True)
        else:
            save_store(STORE)
    except Exception as e:
        _log_exc("flush_state store", e)
    return flush_permanent_log(
        timeout=max(0, deadline - time.time()))

async def _watchdog():
    """Loop-alive heartbeat + housekeeping. Each tick is isolated:
    a housekeeping bug logs and the heartbeat keeps beating."""
    global _heartbeat_at, _connected
    while not _shutting_down:
        _heartbeat_at = time.time()
        try:
            if _client is not None:
                checker = getattr(_client, "is_connected", None)
                if callable(checker):
                    # Keep the flag truthful both ways: Telethon may
                    # auto-reconnect under run_until_disconnected.
                    actual = bool(checker())
                    if actual and not _connected and _ever_connected \
                            and not _shutting_down:
                        _connected = True
                        print("Watchdog: Telegram reconnected; "
                              "/health ok again", flush=True)
                    elif not actual and _connected:
                        _connected = False
                        print("Watchdog: Telegram disconnected; "
                              "/health now 503 until reconnect",
                              file=sys.stderr, flush=True)
            prune_pending()
            await expire_link_messages()
            _resource_check_log()
            if _store_dirty:
                impl = globals().get("_save_store_impl")
                if impl is not None:
                    impl(STORE)  # retry a refused/failed save
            # Auto-batches whose timer died with a restart: flush
            # when due instead of collecting forever.
            now = time.time()
            window = globals().get("BATCH_WINDOW", 10.0)
            for key, batch in list(_pending_dict("_batches").items()):
                if not isinstance(batch, dict):
                    continue
                started = batch.get("started") or now
                if not batch.get("explicit") \
                        and now - started > window + 1:
                    if len(batch.get("items") or []) >= 2:
                        _spawn(flush_batch(key), "batch flush")
                    else:
                        _pending_dict("_batches").pop(key, None)
                elif batch.get("explicit") \
                        and now - started > PENDING_STATE_TTL \
                        and batch.get("items"):
                    _spawn(flush_batch(key), "batch expiry flush")
            persist_pending()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            _log_exc("watchdog tick", e)
        try:
            await asyncio.wait_for(
                _shutdown_async_event.wait(), timeout=15) \
                if _shutdown_async_event is not None \
                else await asyncio.sleep(15)
            break  # shutdown requested
        except asyncio.TimeoutError:
            pass

def _request_shutdown(signum=None):
    """Signal entry point (loop thread via add_signal_handler, or
    any thread via signal.signal fallback). First signal: graceful
    drain. Second: force — stop waiting and exit fast."""
    global _shutting_down, _force_shutdown
    if _shutting_down:
        _force_shutdown = True
        print("Second signal: forcing shutdown", flush=True)
    else:
        _shutting_down = True
        print(f"Shutdown requested (signal {signum}); draining…",
              flush=True)
    _shutdown_thread_event.set()
    event = _shutdown_async_event
    loop = globals().get("_loop")
    if event is not None and loop is not None:
        try:
            loop.call_soon_threadsafe(event.set)
        except Exception:
            pass

def install_signal_handlers(loop):
    installed = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _request_shutdown, sig)
            installed.append(sig)
        except (NotImplementedError, RuntimeError, ValueError):
            try:
                signal.signal(
                    sig, lambda s, _f: _request_shutdown(s))
                installed.append(sig)
            except (ValueError, OSError):
                pass  # not main thread etc.: host restart still works
    return installed

async def _wait_inflight(timeout):
    """Wait (bounded) for handler tasks + HTTP streams to finish.
    Returns how many were still running when we stopped waiting."""
    deadline = time.time() + max(0, timeout)
    current = asyncio.current_task()
    while time.time() < deadline and not _force_shutdown:
        pending = [t for t in _inflight_handlers
                   if t is not current and not t.done()]
        with _inflight_http_lock:
            http = _inflight_http
        if not pending and http <= 0:
            return 0
        await asyncio.sleep(0.1)
    pending = [t for t in _inflight_handlers
               if t is not current and not t.done()]
    with _inflight_http_lock:
        return len(pending) + max(0, _inflight_http)

async def _graceful_shutdown(server=None, timeout=None):
    """Drain in-flight work, flush store + permanent log, disconnect
    Telegram + pool lanes, stop HTTP. Every step bounded/isolated;
    total budget SHUTDOWN_TIMEOUT (host SIGKILL grace)."""
    global _connected
    timeout = SHUTDOWN_TIMEOUT if timeout is None else timeout
    deadline = time.time() + timeout
    def _left():
        return max(0.0, deadline - time.time())
    left = await _wait_inflight(_left() * 0.5)
    if left:
        print(f"Shutdown: {left} in-flight item(s) parked "
              "(pending state persisted)", flush=True)
    try:
        await asyncio.wait_for(
            asyncio.to_thread(flush_state, _left() * 0.6),
            timeout=max(0.1, _left() * 0.7))
    except Exception as e:
        _log_exc("shutdown flush", e)
    save_session = globals().get("_save_session_async")
    if save_session is not None and _client is not None:
        try:  # persist a rotated session so restart skips re-login
            await asyncio.wait_for(save_session(),
                                   timeout=max(0.1, _left() * 0.2))
        except Exception as e:
            _log_exc("shutdown session save", e)
    for lane in list(globals().get("_pool_clients") or []):
        try:
            await asyncio.wait_for(lane.disconnect(),
                                   timeout=max(0.1, _left() * 0.3))
        except Exception:
            pass
    if _client is not None:
        try:
            await asyncio.wait_for(_client.disconnect(),
                                   timeout=max(0.1, _left() * 0.5))
        except Exception as e:
            _log_exc("shutdown disconnect", e)
    _connected = False
    server = server if server is not None else _http_server
    if server is not None:
        try:
            await asyncio.wait_for(
                asyncio.to_thread(server.shutdown),
                timeout=max(0.1, _left()))
            server.server_close()
        except Exception as e:
            _log_exc("shutdown http", e)
    current = asyncio.current_task()
    for task in list(_bg_tasks):
        if task is not current and not task.done():
            task.cancel()
    if _bg_tasks:
        try:
            await asyncio.wait_for(
                asyncio.gather(*list(_bg_tasks),
                               return_exceptions=True),
                timeout=max(0.1, _left()))
        except Exception:
            pass
    print("Shutdown complete.", flush=True)

def md_escape(text):
    """Escape user data for Telethon Markdown."""
    return re.sub(r"([\\_*`\[\]()])", r"\\\1", str(text if text is not None else ""))

def _ct_equal(a, b):
    """Constant-time compare that never raises on non-ASCII input
    (hmac.compare_digest(str, str) raises TypeError there, which a
    crafted signature/hash/cookie could use to crash a handler)."""
    if a is None or b is None:
        return False
    return hmac.compare_digest(str(a).encode("utf-8", "surrogatepass"),
                               str(b).encode("utf-8", "surrogatepass"))

def safe_filename(name):
    """Download filename: basename only (both separators), no control
    chars / quotes / backslashes — a crafted Telegram file_name must
    not become path traversal or HTTP header injection."""
    base = re.split(r"[/\\]", str(name or "file"))[-1]
    base = re.sub(r"[\x00-\x1f\x7f\"\\]", "_", base).strip().strip(".")
    return (base or "file")[:200]

_MIME_RE = re.compile(
    r"^[a-z0-9][a-z0-9!#$&^_.+-]*/[a-z0-9][a-z0-9!#$&^_.+-]*$")

def safe_mime(mime):
    """Validated type/subtype or octet-stream. Telegram mime_type is
    sender-controlled; never reflect it raw into a response header."""
    m = str(mime or "").split(";")[0].strip().lower()
    return m if _MIME_RE.match(m) else "application/octet-stream"

def parse_range(header, size):
    """Return (start,end) inclusive, None for no/invalid-ignored, or
    'unsatisfiable'. Handles suffix ranges and clamps end."""
    if not header or size <= 0:
        return None if not header else "unsatisfiable"
    if not header.startswith("bytes=") or "," in header:
        return None
    spec = header[6:].strip()
    lo, sep, hi = spec.partition("-")
    if not sep:
        return None
    lo, hi = lo.strip(), hi.strip()
    # Digits only: int() would also accept "+5", " 5 ", "5_0" and
    # non-ASCII digits — none of those are valid byte-range specs.
    if (lo and not lo.isascii() or hi and not hi.isascii()
            or lo and not lo.isdigit() or hi and not hi.isdigit()
            or len(lo) > 19 or len(hi) > 19):
        return None
    if lo == "" and hi == "":
        return None
    if lo == "":
        n = int(hi)
        if n <= 0:
            return "unsatisfiable"
        return (max(0, size - n), size - 1)
    start = int(lo)
    if start >= size:
        return "unsatisfiable"
    end = size - 1 if hi == "" else min(int(hi), size - 1)
    if end < start:
        return "unsatisfiable"
    return (start, end)

SAFE_INLINE_MIMES = ("video/", "audio/", "image/png", "image/jpeg",
                     "image/gif", "image/webp", "application/pdf")

def safe_inline_mime(mime):
    m = safe_mime(mime)
    if m.startswith(("video/", "audio/")) or m in SAFE_INLINE_MIMES[2:]:
        return m
    return "application/octet-stream"

_loop = None
START_TIME = time.time()
BOT_USERNAME = bot_by_id(SELF_BOT_ID)["username"]
UNZIP_BOT_USERNAME = bot_by_id("unzip")["username"]
# --- Differentiation / BotFather copy (username unchanged) ---
# USP vs dead/force-sub file-to-link rivals: alive, no force-subscribe
# wall, watch page, revoke+counts, password/expiry, playlist+M3U,
# channel auto-buttons, inner-ZIP preview. Mirror in README; apply in
# BotFather manually (no auto-apply on deploy).
BOT_DISPLAY_NAME = "Anonn File Link ⚡ File to Direct Link & Stream"
BOTFATHER_DESCRIPTION = (
    "Send any file up to 2 GB → instant direct download + stream link. "
    "No force-subscribe wall, no re-upload, links expire in 24 hours. "
    "Watch videos on a watch page (VLC/MX), batch files into a playlist "
    "+ .m3u, add a password, see download counts, revoke "
    "anytime. Channels: auto Download/Watch buttons on file posts. "
    "ZIP? Preview inside and link single files without extracting. "
    "Just send a file — no commands to learn.")
BOTFATHER_ABOUT = (
    "File → direct download + stream link (≤2 GB). No force-sub, "
    "24-hour links. Watch page, playlist/.m3u, revoke & counts.")
BOT_COMMANDS = (
    ("start", "Send a file, get a direct download + stream link"),
    ("help", "Tasks by button: batch, password, channels, support"),
    ("mylinks", "Your links, download counts, revoke/restore"),
    ("batch", "Collect many files → playlist page + .m3u"),
    ("status", "Your links, downloads/streams, rate limit"),
    ("enablechannel", "Channel owners: auto Download/Watch buttons"),
    ("support", "Message the admin (you get a ticket ID)"),
    ("terms", "Terms of use"),
    ("paysupport", "Payment help (this bot is free)"),
    ("top", "Most downloaded file types"),
    ("lang", "Choose language 🌐"),
    ("share", "Share this bot"),
)
def bot_link(source, username=None):
    """Tracked t.me link; one unique src_* per surface."""
    return f"https://t.me/{username or BOT_USERNAME}?start={source}"
# Directory placeholders: use ONLY when actually submitting there.
SOURCE_LINKS = {
    "share_result": bot_link("src_share_result"),
    "share_batch": bot_link("src_share_batch"),
    "landing": bot_link("src_landing"),
    "readme": bot_link("src_readme"),
    "watch_footer": bot_link("src_watch"),
    "playlist_footer": bot_link("src_playlist"),
    "inline": bot_link("src_inline"),
    "guest": bot_link("src_guest"),
    "cross_unzip_archive": bot_url("unzip", "src_filelink_archive"),
    "cross_unzip_zip_preview": bot_url("unzip",
                                       "src_filelink_zip_preview"),
    "cross_unzip_zip_entry": bot_url("unzip", "src_filelink_zip_entry"),
    "cross_unzip_help_zip": bot_url("unzip", "src_filelink_help_zip"),
    "directory_botsarchive": bot_link("src_dir_botsarchive"),
    "directory_botlist": bot_link("src_dir_botlist"),
    "directory_tgbots": bot_link("src_dir_tgbots"),
}
ARCHIVE_EXTS = (".zip", ".rar", ".7z", ".tar", ".tgz", ".gz", ".xz",
                ".bz2", ".zst", ".iso", ".apk", ".001")


_STORE_SHAPE = (("files", {}), ("chats", {}), ("users", {}),
                ("log", []), ("admins", []), ("blocked", []),
                ("revoked", []), ("counts", {}), ("channels", {}),
                ("tickets", []), ("broadcasts", []), ("ai_log", []),
                ("admin_log", []), ("boots", []), ("pending", {}),
                ("bot_requests", []), ("owner_dm_map", {}),
                ("link_expiry_edits", []),
                ("set_tombstones", {}))

def load_store():
    """Load data.json; a corrupt file is preserved aside (never
    silently overwritten) and we start from the permanent log."""
    try:
        with open(DATA_FILE) as f:
            data = json.load(f)
    except FileNotFoundError:
        return {"files": {}, "chats": {}, "users": {}, "log": []}
    except (OSError, json.JSONDecodeError, UnicodeDecodeError) as e:
        print(f"Store unreadable ({e!r}); preserving it aside",
              file=sys.stderr, flush=True)
        try:
            os.replace(DATA_FILE, f"{DATA_FILE}.corrupt-"
                       f"{time.strftime('%Y%m%d%H%M%S', time.gmtime())}")
        except OSError:
            pass
        return {"files": {}, "chats": {}, "users": {}, "log": []}
    if not isinstance(data, dict):
        print("Store is not an object; preserving it aside",
              file=sys.stderr, flush=True)
        try:
            os.replace(DATA_FILE, f"{DATA_FILE}.corrupt-"
                       f"{time.strftime('%Y%m%d%H%M%S', time.gmtime())}")
        except OSError:
            pass
        return {"files": {}, "chats": {}, "users": {}, "log": []}
    for key, default in _STORE_SHAPE:
        if key in data and not isinstance(data.get(key),
                                          type(default)):
            print(f"Store key {key!r} has wrong type; resetting it",
                  file=sys.stderr, flush=True)
            data[key] = type(default)()
    for key, default in _STORE_SHAPE[:4]:
        data.setdefault(key, type(default)())
    return data


# Save sequencing: snapshots are taken under _lock (cheap 2-level
# copy), but JSON serialization + write + fsync happen OUTSIDE it, so
# a multi-MB store no longer blocks every handler/download for the
# whole write. A sequence number stops an older snapshot that lost
# the write race from overwriting a newer one; _store_gen is bumped
# by debounced mutations (hit/failure counts) so a save that started
# before them cannot clear their dirty flag.
_save_seq = 0
_save_written_seq = 0
_save_write_lock = threading.Lock()
_store_gen = 0

def _copy2(value):
    """2-level copy: dicts of dicts/lists and lists of dicts are
    copied, scalars shared. Enough to serialize a store/payload
    snapshot outside _lock: every nested record that mutates in
    place (user, counts, log/ticket entry, channel, day bucket)
    is copied; deeper structures are treated as immutable."""
    if isinstance(value, dict):
        return {k: (dict(v) if isinstance(v, dict)
                    else list(v) if isinstance(v, list) else v)
                for k, v in value.items()}
    if isinstance(value, list):
        return [dict(e) if isinstance(e, dict) else e for e in value]
    return value

def _mark_store_dirty():
    """Debounced durability for high-frequency counters: flag the
    store dirty; the watchdog flushes within ~15s, shutdown forces
    a save, and any other save in between includes the counts.
    (Permanent-log sync of counts was already debounced 30s.)"""
    global _store_dirty, _store_gen
    with _lock:
        _store_dirty = True
        _store_gen += 1

def _save_store_impl(store, force=False):
    """Atomic owner-only store write that NEVER raises: disk-full /
    serialization / IO failures log, mark the store dirty for the
    watchdog to retry, and return False — in-memory state (and the
    permanent-log sync from it) carries on. force=True (shutdown)
    writes even below the free-disk reserve."""
    global _store_dirty, _save_seq, _save_written_seq
    # Snapshot under the lock (RLock: callers may hold it), then
    # serialize + write outside it. Owner-only file: the store
    # holds user/file metadata, tickets and chat history.
    with _lock:
        if _pending_restored and store is STORE:
            try:
                store["pending"] = pending_snapshot()
            except Exception as e:
                _log_exc("pending snapshot on save", e)
        snapshot = {k: _copy2(v) for k, v in store.items()} \
            if isinstance(store, dict) else store
        _save_seq += 1
        seq, gen = _save_seq, _store_gen
    try:
        raw = json.dumps(snapshot, separators=(",", ":"),
                         ensure_ascii=False).encode()
    except (TypeError, ValueError) as e:
        with _lock:
            _store_dirty = True
        _log_exc("save_store serialize", e)
        return False
    if not force and not disk_ok(len(raw)):
        with _lock:
            _store_dirty = True
        print(f"save_store skipped: disk nearly full "
              f"(free={disk_free_bytes()}, need={len(raw)}+reserve)",
              file=sys.stderr, flush=True)
        return False
    tmp = f"{DATA_FILE}.{os.getpid()}.{threading.get_ident()}.tmp"
    with _save_write_lock:
        if seq < _save_written_seq:
            return True  # a newer snapshot already landed
        try:
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
                         0o600)
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "wb") as f:
                f.write(raw)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, DATA_FILE)
            try:  # fsync the directory so the rename itself is durable
                dir_fd = os.open(os.path.dirname(
                    os.path.abspath(DATA_FILE)), os.O_RDONLY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
            except OSError:
                pass
        except OSError as e:
            with _lock:
                _store_dirty = True
            _log_exc("save_store write", e)
            try:
                os.remove(tmp)
            except OSError:
                pass
            return False
        _save_written_seq = seq
    with _lock:
        if gen == _store_gen and seq == _save_seq:
            _store_dirty = False
    return True


def save_store(store):
    return _save_store_impl(store)


STORE = load_store()

# ------------------------------------------- In-memory store indexes
# The permanent log only grows, so per-request scans over all of it
# (own stats, my-links, miniapp, admin, inline, ownership checks)
# get slower forever. These indexes are rebuilt on load / whenever
# the log list is replaced, extended incrementally on append (the
# common case: record_use), and validated by list identity + length
# + prefix tail identity, so a replaced/merged log can never serve
# stale results. Entries are shared references (read-only for
# callers); the log itself is never truncated or reordered.
_idx = {"log_id": None, "len": 0, "tail": None, "by_user": {},
        "by_file": {}, "ext": Counter(), "search": None}
_set_cache = {}  # store key -> (fingerprint, frozenset)

def _search_haystack(entry):
    return "\x00".join((
        (entry.get("file") or "").lower(),
        str(entry.get("user_id")),
        (entry.get("user") or "").lower(),
        (entry.get("username") or "").lower()))

def _idx_add(entry):
    if not isinstance(entry, dict):
        if _idx["search"] is not None:
            _idx["search"].append("")
        return
    _idx["by_user"].setdefault(
        str(entry.get("user_id")), []).append(entry)
    _idx["by_file"].setdefault(
        (str(entry.get("chat_id")), str(entry.get("message_id"))),
        []).append(entry)
    name = entry.get("file") or ""
    ext = (name.rsplit(".", 1)[-1].lower()[:8]
           if "." in name else "file")
    _idx["ext"][ext] += 1
    if _idx["search"] is not None:
        _idx["search"].append(_search_haystack(entry))

def _log_index():
    """Validated index over STORE["log"]; see header comment."""
    with _lock:
        log = STORE.get("log", [])
        if not isinstance(log, list):
            log = []
        cached = _idx["len"]
        if (_idx["log_id"] == id(log) and len(log) >= cached
                and (cached == 0 or (log and log[cached - 1]
                                     is _idx["tail"]))):
            start = cached
        else:
            _idx.update(log_id=id(log), len=0, tail=None,
                        by_user={}, by_file={}, ext=Counter(),
                        search=None)
            start = 0
        for entry in log[start:]:
            _idx_add(entry)
        _idx["len"] = len(log)
        _idx["tail"] = log[-1] if log else None
        return _idx

def _user_log_entries(user_id):
    """This user's log entries, oldest first (read-only)."""
    return _log_index()["by_user"].get(str(user_id), ())

def _file_log_entries(chat_id, message_id):
    """Log entries for one chat/message, oldest first (read-only)."""
    return _log_index()["by_file"].get(
        (str(chat_id), str(message_id)), ())

def _latest_user_entries(user_id, limit, need_chat=False):
    """Newest `limit` entries for a user, newest first, stopping
    as soon as enough are found (no full-history scan)."""
    out = []
    for entry in reversed(_user_log_entries(user_id)):
        if need_chat and entry.get("chat_id") is None:
            continue
        out.append(entry)
        if len(out) >= limit:
            break
    return out

def _store_set(key):
    """STORE[key] list as a cached frozenset (revoked / blocked /
    admins membership was an O(n) list scan per request). Lists
    are replaced wholesale on change; fingerprint = identity +
    length + ends, so appends/replacements rebuild the set."""
    values = STORE.get(key, [])
    if not isinstance(values, list):
        return frozenset()
    fingerprint = (id(values), len(values),
                   values[0] if values else None,
                   values[-1] if values else None)
    cached = _set_cache.get(key)
    if cached is None or cached[0] != fingerprint:
        cached = (fingerprint, frozenset(values))
        _set_cache[key] = cached
    return cached[1]

def is_blocked(uid):
    return uid in _store_set("blocked")


# ------------------------------------------- Permanent log (private GitHub)
# Free-server disk wipes on restart; this private repo does not. The log
# (users + file entries, no file contents) syncs there on every change
# and loads back on startup. Token: fine-grained, this repo only,
# Contents read/write, no expiration -- so it cannot die on its own.

def is_admin(uid):
    return uid in ADMIN_IDS or uid in _store_set("admins")

def all_admins():
    return ADMIN_IDS | _store_set("admins")

# Timestamped membership records ("tombstones") for the three
# mutable sets. A plain union merge of admins/blocked/revoked
# resurrects a demoted admin / unblocked user / restored link
# whenever the synced copy is older than the removal. Every
# add AND remove now records {ts, present}; merge takes the
# newest record per member (removal wins ties), and only
# members with no record at all fall back to legacy union.
# Records are kept forever, like every other log here.
SET_TOMBSTONE_KEYS = ("admins", "blocked", "revoked")

def _tombstone_rec(rec):
    """(ts, present) for a valid record, else None."""
    if not isinstance(rec, dict) \
            or not isinstance(rec.get("present"), bool):
        return None
    ts = rec.get("ts")
    if not isinstance(ts, (int, float)) or isinstance(ts, bool) \
            or ts != ts or ts in (float("inf"), float("-inf")) \
            or ts < 0:
        return None
    return float(ts), rec["present"]

def _record_set_change(key, value, present, ts=None):
    """Record one admins/blocked/revoked add/remove. Caller
    saves + syncs. Monotonic per member, so a promote+demote
    inside one clock tick (or a clock step backwards) still
    orders correctly."""
    if key not in SET_TOMBSTONE_KEYS:
        return None
    with _lock:
        all_tombs = STORE.get("set_tombstones")
        if not isinstance(all_tombs, dict):
            all_tombs = STORE["set_tombstones"] = {}
        bucket = all_tombs.get(key)
        if not isinstance(bucket, dict):
            bucket = all_tombs[key] = {}
        now = time.time() if ts is None else float(ts)
        old = _tombstone_rec(bucket.get(str(value)))
        if old is not None and now <= old[0]:
            now = old[0] + 0.001
        rec = {"ts": now, "present": bool(present)}
        bucket[str(value)] = rec
        return rec

def _set_member(key, raw):
    """Canonical member value for a set, or None if malformed.
    admins/blocked hold positive user ids; revoked holds
    '<chat_id>_<message_id>' link keys."""
    if key in ("admins", "blocked"):
        if isinstance(raw, bool):
            return None
        if isinstance(raw, int):
            value = raw
        elif isinstance(raw, str) and re.fullmatch(r"[0-9]{1,19}", raw):
            value = int(raw)
        else:
            return None
        return value if 0 < value <= 2 ** 63 - 1 else None
    if isinstance(raw, str) and re.fullmatch(
            r"-?[0-9]{1,20}_[0-9]{1,20}", raw):
        return raw
    return None

def _merge_set_with_tombstones(key, local_values, saved_values,
                               *tomb_sources):
    """(sorted members, merged tombstone bucket) for one set.
    Newest record per member decides; no record -> legacy union
    of both lists. Malformed values/records are dropped, never
    crash the permanent-log load."""
    members = set()
    for values in (local_values, saved_values):
        if isinstance(values, list):
            for raw in values:
                member = _set_member(key, raw)
                if member is not None:
                    members.add(member)
    merged = {}
    for source in tomb_sources:
        if not isinstance(source, dict):
            continue
        for raw, rec in source.items():
            member = _set_member(key, raw)
            parsed = _tombstone_rec(rec)
            if member is None or parsed is None:
                continue
            old = _tombstone_rec(merged.get(str(member)))
            # Newest wins; on a tie the removal wins (fail closed
            # for admins, fail safe for blocked/revoked).
            if old is None or parsed[0] > old[0] or (
                    parsed[0] == old[0] and not parsed[1]):
                merged[str(member)] = {"ts": parsed[0],
                                       "present": parsed[1]}
    for raw, rec in merged.items():
        member = _set_member(key, raw)
        if rec["present"]:
            members.add(member)
        else:
            members.discard(member)
    return sorted(members), merged

_ADMIN_LOG_SET_ACTIONS = {
    "promote": ("admins", True), "demote": ("admins", False),
    "block": ("blocked", True), "unblock": ("blocked", False),
    "revoke": ("revoked", True), "restore": ("revoked", False)}

def _tombstones_from_admin_log(entries):
    """Removal records derived from the permanent admin log, so
    a demote/unblock/restore recorded before tombstones existed
    still beats an older synced set on merge. Only members
    whose LATEST logged action is a removal are returned:
    legacy union already preserves additions, and returning
    every add would bloat the main log payload forever."""
    out = {key: {} for key in SET_TOMBSTONE_KEYS}
    for entry in entries or []:
        if not isinstance(entry, dict):
            continue
        mapped = _ADMIN_LOG_SET_ACTIONS.get(entry.get("action"))
        if mapped is None:
            continue
        key, present = mapped
        member = _set_member(key, entry.get("target"))
        ts = entry.get("ts")
        if member is None or not isinstance(ts, (int, float)) \
                or isinstance(ts, bool) or ts < 0:
            continue
        raw = str(member)
        old = _tombstone_rec(out[key].get(raw))
        if old is None or ts > old[0] or (ts == old[0]
                                          and not present):
            out[key][raw] = {"ts": float(ts), "present": present}
    return {key: {raw: rec for raw, rec in bucket.items()
                  if not rec["present"]}
            for key, bucket in out.items()}

def _record_admin_action(admin_id, action, target=None, detail=None):
    """Append one entry to the retained admin/audit log (never capped,
    synced + archive-sharded like every other log list). Caller saves
    + syncs. Message/prompt content is never recorded here."""
    entry = {"ts": time.time(),
             "time": time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime()),
             "admin_id": admin_id, "action": action,
             "target": target, "detail": detail}
    with _lock:
        STORE.setdefault("admin_log", []).append(entry)
    return entry

def merge_channels(local, saved):
    """Channel auto-link toggles: newest ts per channel wins, so a
    /disablechannel is never resurrected by an older synced copy."""
    merged = {}
    for src in (saved or {}, local or {}):
        for cid, entry in src.items():
            if not isinstance(entry, dict):
                continue
            old = merged.get(str(cid))
            if old is None or (entry.get("ts") or 0) >= (old.get("ts") or 0):
                merged[str(cid)] = dict(entry)
    return merged

_log_sha = None
_log_lock = threading.Lock()
_log_load_ok = False  # True only after a successful GitHub load:
# a sync must never overwrite history it hasn't read yet.

# Retention: EVERY log entry is kept forever -- no truncation caps on
# any log list. GitHub's Contents API only returns file content up to
# ~1 MB, so when the main log.json payload would exceed ~850 KB the
# OLDEST entries of the list fields move into archive shard files
# (log-archive-<key>-0001.json, -0002, ...) in the same private repo,
# chunked oldest-first so early shards never change once full.
# log.json keeps the newest tail plus "_archives": [shard filenames].
# Shards are written BEFORE log.json; on load they are fetched and
# prepended, deduped against the tail in case a sync was interrupted
# after writing shards but before writing the new log.json.
LOG_ARCHIVE_KEYS = ("log", "broadcasts", "tickets", "ai_log",
                    "admin_log", "bot_requests")
LOG_SYNC_LIMIT = 850_000  # bytes of JSON; safely under the ~1 MB cap
_ARCHIVE_RE = re.compile(
    r"^log-archive-(log|broadcasts|tickets|ai_log|admin_log|bot_requests)"
    r"-(\d{4,})\.json$")
_archive_counts = {}  # key -> # oldest entries known archived (monotonic)

def _gh_contents_url(filename):
    """GitHub contents URL with each repo segment quoted, so a
    mis-set LOG_REPO can't traverse to another API path with the
    log token attached."""
    repo = "/".join(
        "%2E" * len(part) if part in (".", "..")
        else urllib.parse.quote(part, safe="")
        for part in LOG_REPO.split("/") if part)
    return (f"https://api.github.com/repos/{repo}/contents/"
            + urllib.parse.quote(filename, safe=""))

def _gh_log(method, payload=None, filename="log.json", timeout=30):
    req = urllib.request.Request(
        _gh_contents_url(filename),
        data=json.dumps(payload).encode() if payload else None,
        headers={"Authorization": f"Bearer {LOG_TOKEN}",
                 "Accept": "application/vnd.github+json",
                 "User-Agent": "anonn-file-link"},
        method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read())

# filename -> (sha256 of raw, verified_at, sha). Stable archive
# shards were re-GET (full ~850 KB content) on every 30s sync just
# to confirm they were unchanged; now a shard verified/written by
# this process is trusted for an hour, then re-verified, so an
# externally deleted/changed shard is still healed. Bounded.
_gh_write_cache = {}
_GH_WRITE_CACHE_TTL = 3600

def _gh_write_file(filename, raw, message):
    """Create/update one repo file. GETs the current sha first (PUT
    needs it for updates); skips the PUT when content is unchanged,
    so stable early archive shards are never rewritten."""
    digest = hashlib.sha256(raw).hexdigest()
    cached = _gh_write_cache.get(filename)
    if cached and cached[0] == digest and \
            time.time() - cached[1] < _GH_WRITE_CACHE_TTL:
        return cached[2]
    sha = None
    try:
        current = _gh_log("GET", filename=filename)
        sha = current["sha"]
        try:
            if base64.b64decode(current.get("content") or "") == raw:
                if len(_gh_write_cache) > 5000:
                    _gh_write_cache.clear()
                _gh_write_cache[filename] = (digest, time.time(), sha)
                return sha
        except Exception:
            pass  # undecodable current content: fall through to PUT
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise
    body = {"message": message,
            "content": base64.b64encode(raw).decode()}
    if sha:
        body["sha"] = sha
    sha = _gh_log("PUT", body, filename=filename)["content"]["sha"]
    if len(_gh_write_cache) > 5000:
        _gh_write_cache.clear()
    _gh_write_cache[filename] = (digest, time.time(), sha)
    return sha

def _entry_key(entry):
    return json.dumps(entry, sort_keys=True, default=str)

def _entry_ts(entry):
    try:
        return float(entry.get("ts"))
    except (TypeError, ValueError, AttributeError):
        return 0.0

def _fetch_archive_entries(saved):
    """Fetch + validate archive shards listed in saved['_archives'].
    Returns {key: [entries oldest-first]}. Filenames must match the
    strict shard pattern -- anything else is skipped, never fetched,
    so a tampered log.json can't steer the token to another path."""
    names, seen_names = [], set()
    for name in saved.get("_archives") or []:
        if isinstance(name, str) and _ARCHIVE_RE.match(name):
            if name not in seen_names:
                seen_names.add(name)
                names.append(name)
        else:
            print(f"Ignoring invalid archive name: {name!r}",
                  file=sys.stderr)
    def _sort_key(name):
        m = _ARCHIVE_RE.match(name)
        return (LOG_ARCHIVE_KEYS.index(m.group(1)), int(m.group(2)))
    ordered = sorted(names, key=_sort_key)
    def _fetch_one(name):
        data = _gh_log("GET", filename=name)
        shard = json.loads(base64.b64decode(data["content"]))
        if isinstance(shard, dict):  # tolerate {"entries": [...]}
            shard = shard.get("entries")
        if not isinstance(shard, list):
            raise ValueError(f"archive shard {name} is not a list")
        return shard
    if len(ordered) > 1:
        # Startup blocks on this load: fetch shards concurrently
        # (bounded), results kept in sorted order.
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(
                max_workers=min(8, len(ordered))) as pool:
            shards = list(pool.map(_fetch_one, ordered))
    else:
        shards = [_fetch_one(name) for name in ordered]
    entries = {k: [] for k in LOG_ARCHIVE_KEYS}
    for name, shard in zip(ordered, shards):
        entries[_ARCHIVE_RE.match(name).group(1)].extend(shard)
    return entries

def load_log_from_github():
    global _log_sha, _log_load_ok, _archive_counts
    if not LOG_TOKEN:
        print("LOG_TOKEN unset; log is local-only")
        _log_load_ok = True  # nothing remote to overwrite
        _log_loaded.set()
        return
    try:
        try:
            data = _gh_log("GET")
        except urllib.error.HTTPError as e:
            if e.code != 404:
                raise
            _log_load_ok = True  # fresh repo: first sync creates it
            print("No permanent log yet; first sync will create it")
            return
        _log_sha = data["sha"]
        saved = json.loads(base64.b64decode(data["content"]))
        if not isinstance(saved, dict):
            raise ValueError("permanent log is not an object")
        archived = _fetch_archive_entries(saved)
        _ek_cache = {}
        def _ek(entry):
            key = _ek_cache.get(id(entry))
            if key is None:
                key = _ek_cache[id(entry)] = _entry_key(entry)
            return key
        # Full saved history per list: shards (oldest) + log.json tail,
        # deduped in case an interrupted sync left tail entries that
        # were already archived.
        saved_lists = {}
        for _k in LOG_ARCHIVE_KEYS:
            _seen = {_ek(e) for e in archived[_k]}
            saved_lists[_k] = archived[_k] + [
                e for e in saved.get(_k, [])
                if _ek(e) not in _seen]
        with _lock:
            # Merge, never overwrite: local entries not yet synced
            # survive, and nothing is ever truncated.
            for _k in LOG_ARCHIVE_KEYS:
                base = saved_lists[_k]
                if _k == "log":
                    _ids = {(e.get("chat_id"), e.get("message_id"))
                            for e in base
                            if e.get("chat_id") is not None
                            and e.get("message_id") is not None}
                    _seen = {_ek(e) for e in base}
                    extra = [e for e in STORE.get(_k, [])
                             if not ((e.get("chat_id"),
                                      e.get("message_id")) in _ids
                                     if e.get("chat_id") is not None
                                     and e.get("message_id") is not None
                                     else _ek(e) in _seen)]
                else:
                    _seen = {_ek(e) for e in base}
                    extra = [e for e in STORE.get(_k, [])
                             if _ek(e) not in _seen]
                STORE[_k] = base + extra
            users = saved.get("users", {})
            if not isinstance(users, dict):
                users = {}
            local_users = STORE.get("users", {})
            if not isinstance(local_users, dict):
                local_users = {}
            def _files(rec):
                files = rec.get("files")
                return files if isinstance(files, (int, float)) \
                    and not isinstance(files, bool) else 0
            for uid, u in local_users.items():
                if not isinstance(u, dict):
                    continue
                saved_u = users.get(uid)
                if not isinstance(saved_u, dict):
                    users[uid] = u
                    continue
                # Higher file count is the fuller record, but a
                # lang-only/sparse record must neither crash the
                # merge (killing permanent-log load) nor lose its
                # language to the other side. Local lang wins when
                # present: data.json is at least as new as the
                # last async permanent-log sync.
                if _files(u) >= _files(saved_u):
                    merged = dict(saved_u)
                    merged.update(u)
                else:
                    merged = dict(u)
                    merged.update(saved_u)
                    if u.get("lang"):
                        merged["lang"] = u["lang"]
                users[uid] = merged
            STORE["users"] = users
            # Membership sets merge by newest tombstone, never
            # plain union: an older synced copy must not
            # resurrect a demoted admin / unblocked user /
            # restored link. The permanent admin log seeds
            # records for changes made before tombstones.
            _local_tombs = STORE.get("set_tombstones")
            _saved_tombs = saved.get("set_tombstones")
            _derived_tombs = _tombstones_from_admin_log(
                STORE.get("admin_log", []))
            _merged_tombs = {}
            for _k in SET_TOMBSTONE_KEYS:
                STORE[_k], _merged_tombs[_k] = \
                    _merge_set_with_tombstones(
                        _k, STORE.get(_k, []), saved.get(_k, []),
                        _local_tombs.get(_k)
                        if isinstance(_local_tombs, dict) else None,
                        _saved_tombs.get(_k)
                        if isinstance(_saved_tombs, dict) else None,
                        _derived_tombs.get(_k))
            STORE["set_tombstones"] = _merged_tombs
            counts = saved.get("counts", {})
            for key, c in STORE.get("counts", {}).items():
                old = counts.setdefault(key, {"d": 0, "s": 0})
                old["d"] = max(old.get("d", 0), c.get("d", 0))
                old["s"] = max(old.get("s", 0), c.get("s", 0))
            STORE["counts"] = counts
            STORE["failures"] = max(STORE.get("failures", 0),
                                    saved.get("failures", 0))
            for _k in ("hits_by_day", "failures_by_day"):
                merged = dict(saved.get(_k, {}))
                for day, vals in STORE.get(_k, {}).items():
                    old = merged.setdefault(day, {})
                    for kk, vv in (vals or {}).items():
                        old[kk] = max(old.get(kk, 0), vv or 0)
                STORE[_k] = merged
            STORE["ticket_seq"] = max(STORE.get("ticket_seq", 0),
                                      saved.get("ticket_seq", 0))
            STORE["bot_request_seq"] = max(
                STORE.get("bot_request_seq", 0),
                saved.get("bot_request_seq", 0))
            # Owner-DM reply map: union, newest record per DM wins,
            # so replying to an old notification still relays after
            # a disk wipe + permanent-log restore.
            _dm_map = {}
            for _src in (saved.get("owner_dm_map"),
                         STORE.get("owner_dm_map")):
                if not isinstance(_src, dict):
                    continue
                for _k, _v in _src.items():
                    if not isinstance(_v, dict):
                        continue
                    _old = _dm_map.get(_k)
                    if _old is None or (_v.get("ts") or 0) >= \
                            (_old.get("ts") or 0):
                        _dm_map[_k] = _v
            STORE["owner_dm_map"] = _dm_map
            STORE["channels"] = merge_channels(STORE.get("channels", {}),
                                               saved.get("channels", {}))
            _edits = {}
            for _src in (saved.get("link_expiry_edits"),
                         STORE.get("link_expiry_edits")):
                for _r in (_src or []):
                    if isinstance(_r, dict):
                        _edits[(_r.get("chat_id"),
                                _r.get("message_id"))] = _r
            STORE["link_expiry_edits"] = list(_edits.values())[-5000:]
            ai_usage = dict(saved.get("ai_usage", {}))
            for uid, rec in STORE.get("ai_usage", {}).items():
                old = ai_usage.get(uid, {})
                if rec.get("date", "") > old.get("date", ""):
                    ai_usage[uid] = rec
                elif rec.get("date") == old.get("date"):
                    ai_usage[uid] = {"date": rec["date"], "count": max(
                        rec.get("count", 0), old.get("count", 0))}
            STORE["ai_usage"] = ai_usage
            # Pending states: newest snapshot wins wholesale (it is
            # a point-in-time view, not an append-only log).
            _saved_pending = saved.get("pending")
            _local_pending = STORE.get("pending")
            if isinstance(_saved_pending, dict) and (
                    not isinstance(_local_pending, dict)
                    or (_saved_pending.get("saved_at") or 0)
                    >= (_local_pending.get("saved_at") or 0)):
                STORE["pending"] = _saved_pending
            # Boot history: union, kept in full (crash-loop record).
            STORE["boots"] = sorted({
                b for b in (STORE.get("boots", [])
                            + saved.get("boots", []))
                if isinstance(b, (int, float))})
            _archive_counts = {k: len(archived[k])
                               for k in LOG_ARCHIVE_KEYS if archived[k]}
            save_store(STORE)
        _log_load_ok = True
        print(f"Loaded permanent log: {len(STORE['log'])} files")
    except Exception as e:
        # Never let a later sync overwrite history we failed to read.
        _log_load_ok = False
        print(f"Permanent log load failed: {e!r}", file=sys.stderr)
    finally:
        _log_loaded.set()

def _shard_chunks(sizes, count):
    """[(shard_index, start, end)] chunking the first `count`
    entries (serialized sizes) oldest-first into <=LOG_SYNC_LIMIT
    shards. Deterministic from the entry prefix, so early shards
    are byte-stable as history grows."""
    chunks, chunk_size, index, start = [], 2, 1, 0  # "[]"
    for i in range(count):
        size = sizes[i]
        if i > start and chunk_size + 1 + size > LOG_SYNC_LIMIT:
            chunks.append((index, start, i))
            index += 1
            start, chunk_size = i, 2
        chunk_size += (1 if i > start else 0) + size
    if count > start:
        chunks.append((index, start, count))
    return chunks

def _shards_from_raws(raws_by_key, counts):
    """{shard_filename: raw_json_bytes} assembled by joining the
    pre-serialized entries (identical bytes to dumps of the chunk,
    without re-serializing every archived entry per sync)."""
    shards = {}
    for key in LOG_ARCHIVE_KEYS:
        raws = raws_by_key.get(key, [])
        sizes = [len(r) for r in raws]
        for index, start, end in _shard_chunks(
                sizes, min(counts.get(key, 0), len(raws))):
            shards[f"log-archive-{key}-{index:04d}.json"] = \
                b"[" + b",".join(raws[start:end]) + b"]"
    return shards

def _chunk_archives(payload, counts):
    """{shard_filename: raw_json_bytes} for the oldest counts[key]
    entries of each list, chunked oldest-first into <=LOG_SYNC_LIMIT
    shards. Deterministic from the entry prefix, so early shards are
    byte-stable as history grows."""
    encode = json.JSONEncoder(separators=(",", ":")).encode
    raws = {k: [encode(e).encode()
                for e in payload.get(k, [])[:counts.get(k, 0)]]
            for k in LOG_ARCHIVE_KEYS}
    return _shards_from_raws(raws, counts)

def _log_payload_and_shards():
    """(main_payload, shards, counts): full history, split so the
    main log.json JSON fits LOG_SYNC_LIMIT by archiving the oldest
    entries across all log lists (oldest head first). Already-
    archived counts never shrink. If non-list data alone exceeds
    the limit, every list entry is archived and main is written
    as-is -- nothing is dropped either way.

    Single serialization pass: each list entry is dumped once,
    main's size is computed arithmetically from entry sizes, and
    shards are assembled from those same bytes. (This used to
    deep-copy the payload via dumps+loads under _lock, then
    re-dump every archived entry + chunk + main on each sizing
    iteration -- seconds of CPU and lock time on a large log.)"""
    with _lock:
        payload = {"users": STORE.get("users", {}),
                   "log": STORE.get("log", []),
                   "admins": STORE.get("admins", []),
                   "blocked": STORE.get("blocked", []),
                   "counts": STORE.get("counts", {}),
                   "revoked": STORE.get("revoked", []),
                   "set_tombstones": STORE.get("set_tombstones", {}),
                   "failures": STORE.get("failures", 0),
                   "hits_by_day": STORE.get("hits_by_day", {}),
                   "failures_by_day": STORE.get("failures_by_day", {}),
                   "broadcasts": STORE.get("broadcasts", []),
                   "tickets": STORE.get("tickets", []),
                   "ticket_seq": STORE.get("ticket_seq", 0),
                   "channels": STORE.get("channels", {}),
                   "ai_usage": STORE.get("ai_usage", {}),
                   "ai_log": STORE.get("ai_log", []),
                   "admin_log": STORE.get("admin_log", []),
                   "bot_requests": STORE.get("bot_requests", []),
                   "bot_request_seq": STORE.get("bot_request_seq", 0),
                   "owner_dm_map": STORE.get("owner_dm_map", {}),
                   "link_expiry_edits":
                       STORE.get("link_expiry_edits", []),
                   "boots": STORE.get("boots", []),
                   "pending": pending_snapshot()
                   if _pending_restored
                   else STORE.get("pending", {})}
        # Snapshot: list copies stop later appends leaking in;
        # 2-level copies stop nested dict mutation (users/counts)
        # racing the serialization below. Archive entries are
        # append-only records, shared by reference.
        if not payload.get("link_expiry_edits"):
            payload.pop("link_expiry_edits", None)
        payload = {k: (list(v) if k in LOG_ARCHIVE_KEYS
                       and isinstance(v, list) else _copy2(v))
                   for k, v in payload.items()}
    encode = json.JSONEncoder(separators=(",", ":")).encode
    raws, sizes, prefix = {}, {}, {}
    for k in LOG_ARCHIVE_KEYS:
        entries = payload[k] if isinstance(payload[k], list) else []
        payload[k] = entries
        raws[k] = [encode(e).encode() for e in entries]
        sizes[k] = [len(r) for r in raws[k]]
        running = [0]
        for size in sizes[k]:
            running.append(running[-1] + size)
        prefix[k] = running
    counts = {k: min(_archive_counts.get(k, 0), len(payload[k]))
              for k in LOG_ARCHIVE_KEYS}
    base = dict(payload)
    for k in LOG_ARCHIVE_KEYS:
        base[k] = []
    base["_archives"] = []
    base_size = len(json.dumps(base, separators=(",", ":")).encode())
    def _main_size():
        total = base_size
        names = []
        for k in LOG_ARCHIVE_KEYS:
            tail = len(payload[k]) - counts[k]
            if tail:
                total += (prefix[k][-1] - prefix[k][counts[k]]
                          + tail - 1)  # entry bytes + commas
            names += [f"log-archive-{k}-{index:04d}.json"
                      for index, _s, _e in _shard_chunks(
                          sizes[k], counts[k])]
        if names:
            total += sum(len(n) + 2 for n in names) + len(names) - 1
        return total
    size = _main_size()
    while size > LOG_SYNC_LIMIT and any(
            counts[k] < len(payload[k]) for k in LOG_ARCHIVE_KEYS):
        excess = size - LOG_SYNC_LIMIT
        while excess > 0:
            heads = [(_entry_ts(payload[k][counts[k]]), i, k)
                     for i, k in enumerate(LOG_ARCHIVE_KEYS)
                     if counts[k] < len(payload[k])]
            if not heads:
                break
            _, _, key = min(heads)
            excess -= sizes[key][counts[key]] + 1
            counts[key] += 1
        size = _main_size()  # exact; shard-name growth is tiny
    main = dict(payload)
    for k in LOG_ARCHIVE_KEYS:
        main[k] = payload[k][counts[k]:]
    shards = _shards_from_raws(raws, counts)
    main["_archives"] = list(shards)
    return main, shards, counts

_sync_dirty = False
_sync_running = False

def _sync_log_once():
    global _log_sha, _archive_counts
    if not _log_load_ok:
        load_log_from_github()  # retry the read before any overwrite
        if not _log_load_ok:
            raise RuntimeError(
                "permanent log load failed; refusing to overwrite it")
    main, shards, counts = _log_payload_and_shards()
    # Shards BEFORE main: an interrupted sync then leaves the old
    # log.json pointing at a subset of shards (load dedupes the
    # overlap), never a log.json pointing at missing shards.
    for filename, raw in shards.items():
        _gh_write_file(filename, raw, f"Archive log shard {filename}")
    body = {"message": "Update admin log",
            "content": base64.b64encode(json.dumps(
                main, separators=(",", ":")).encode()).decode()}
    if _log_sha:
        body["sha"] = _log_sha
    _log_sha = _gh_log("PUT", body)["content"]["sha"]
    _archive_counts = {k: v for k, v in counts.items() if v}

def _sync_worker():
    """Single-flight: coalesce bursts, flush at most every 30s.
    Failures retry with exponential backoff + jitter (capped) and
    the dirty flag is KEPT, so a failed sync is never silently
    dropped — the permanent log eventually lands or shutdown's
    final flush reports it. One daemon thread, never a pile-up."""
    global _sync_dirty, _sync_running
    _log_loaded.wait(timeout=120)  # gate: never overwrite before load
    attempt = 0
    while True:
        with _log_lock:
            if not _sync_dirty:
                _sync_running = False
                return
            _sync_dirty = False
        try:
            _sync_log_once()
            attempt = 0
        except Exception as e:
            attempt += 1
            print(f"Log sync attempt {attempt} failed: {e!r}",
                  file=sys.stderr, flush=True)
            try:
                globals()["_log_sha"] = _gh_log("GET")["sha"]
            except Exception:
                pass
            with _log_lock:
                _sync_dirty = True  # retry; history must not be lost
            if _shutting_down:
                with _log_lock:
                    _sync_running = False
                return
            time.sleep(backoff_delay(attempt, base=2, cap=300))
            continue
        time.sleep(30)  # coalesce window

def sync_log_async():
    global _sync_dirty, _sync_running
    if not LOG_TOKEN:
        return
    with _log_lock:
        _sync_dirty = True
        if _sync_running:
            return
        _sync_running = True
    threading.Thread(target=_sync_worker, daemon=True).start()


def sign(key):
    return hmac.new(LINK_SECRET.encode(), key.encode(), hashlib.sha256).hexdigest()[:32]


def direct_link(meta):
    """Stateless signed link: metadata rides in the URL, so links survive
    restarts/redeploys (free hosts wipe local files like data.json)."""
    payload = base64.urlsafe_b64encode(
        json.dumps(meta, separators=(",", ":")).encode()
    ).decode().rstrip("=")
    base = WORKER_DOWNLOAD_URL or PUBLIC_BASE_URL
    return f"{base}/d/{sign(payload)}/{payload}"


def stream_link(meta):
    # Streaming stays on the origin (Range/seek); only /d/ offloads.
    return direct_link(meta).replace(
        (WORKER_DOWNLOAD_URL or PUBLIC_BASE_URL) + "/d/",
        PUBLIC_BASE_URL + "/s/", 1)

def watch_link(meta):
    return direct_link(meta).replace(
        (WORKER_DOWNLOAD_URL or PUBLIC_BASE_URL) + "/d/",
        PUBLIC_BASE_URL + "/w/", 1)

# ------------------------------------------------------- Batch playlist
# Signed /p/<sig>/<payload>: payload is a compact JSON list of
# [chat_id, message_id, name, size, mime] (+ optional pw/exp dict), so
# the page is stateless like /d/ links. Signature is domain-separated
# ("p:") so a playlist payload can't be replayed as a file link.
PLAYLIST_MAX_ITEMS = 50
PLAYLIST_MAX_PAYLOAD = 6000  # chars; keeps the URL sane for sharing

def _compact_meta(meta):
    row = [meta.get("chat_id"), meta.get("message_id"),
           str(meta.get("name") or "file")[:120],
           int(meta.get("size") or 0),
           (str(meta.get("mime"))[:64] if meta.get("mime") else None)]
    extra = {k: meta[k] for k in ("pw_salt", "pw_hash", "exp")
             if meta.get(k)}
    if extra:
        row.append(extra)
    return row

def playlist_encode(items):
    rows = [_compact_meta(m) for m in list(items)[:PLAYLIST_MAX_ITEMS]
            if m.get("chat_id") is not None
            and m.get("message_id") is not None]
    while rows:
        payload = base64.urlsafe_b64encode(json.dumps(
            rows, separators=(",", ":"), ensure_ascii=False
        ).encode()).decode().rstrip("=")
        if len(payload) <= PLAYLIST_MAX_PAYLOAD or len(rows) == 1:
            return payload
        rows.pop()  # drop from the end until the URL is sane
    return ""

def playlist_decode(payload):
    pad = "=" * (-len(payload) % 4)
    rows = json.loads(base64.urlsafe_b64decode(payload + pad))
    if not isinstance(rows, list):
        raise ValueError("playlist payload is not a list")
    items = []
    for row in rows[:PLAYLIST_MAX_ITEMS]:
        if not isinstance(row, list) or len(row) < 5:
            continue
        if not _bounded_int(row[0], -(2 ** 63 - 1), 2 ** 63 - 1) \
                or row[0] == 0 \
                or not _bounded_int(row[1], 1, 2 ** 63 - 1) \
                or not _bounded_int(row[3], 0, 4 * 1024 ** 3):
            continue
        meta = {"chat_id": row[0], "message_id": row[1],
                "name": str(row[2] or "file")[:200],
                "size": row[3],
                "mime": row[4][:128]
                if isinstance(row[4], str) else None}
        if len(row) > 5 and isinstance(row[5], dict):
            for k in ("pw_salt", "pw_hash", "exp"):
                if row[5].get(k):
                    meta[k] = row[5][k]
        if not _valid_meta(meta):
            continue
        items.append(meta)
    return items

def playlist_link(items):
    payload = playlist_encode(items)
    return f"{PUBLIC_BASE_URL}/p/{sign('p:' + payload)}/{payload}"

def playlist_m3u_link(items):
    return playlist_link(items) + "/playlist.m3u"

def _playlist_state(meta):
    """'ok' | 'revoked' | 'expired' | 'password' for one playlist item."""
    if is_revoked(meta):
        return "revoked"
    if is_expired(meta):
        return "expired"
    if meta.get("pw_hash"):
        return "password"
    return "ok"

def playlist_page(items):
    rows, total, available = [], 0, 0
    for i, meta in enumerate(items, 1):
        name = html.escape(meta.get("name") or "file")
        size = human_size(meta.get("size"))
        state = _playlist_state(meta)
        if state in ("revoked", "expired"):
            label = "🚫 Revoked" if state == "revoked" else "⏳ Expired"
            rows.append(f'<li class="off"><span class="n">{i}. {name}</span>'
                        f'<span class="s">{size} · {label} — unavailable'
                        f'</span></li>')
            continue
        total += meta.get("size") or 0
        available += 1
        av = (meta.get("mime") or "").startswith(("video/", "audio/"))
        watch = (f'<a class="btn alt" href="{html.escape(watch_link(meta), quote=True)}">▶️ Watch</a>'
                 if av else
                 f'<a class="btn alt" href="{html.escape(stream_link(meta), quote=True)}">▶️ Stream</a>')
        lock = " 🔐" if state == "password" else ""
        rows.append(
            f'<li><span class="n">{i}. {name}{lock}</span>'
            f'<span class="s">{size}</span><span class="a">'
            f'<a class="btn" href="{html.escape(direct_link(meta), quote=True)}">⬇️ Download</a>'
            f'{watch}</span></li>')
    body = "\n".join(rows) or '<li class="off">No files in this playlist.</li>'
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>🎬 Playlist ({available} files) — Anonn File Link</title>
<meta name="robots" content="noindex,nofollow">
<meta property="og:title" content="🎬 Playlist — {available} files, {human_size(total)}">
<meta property="og:description" content="Download or watch — streams straight from Telegram.">
<style>body{{font-family:system-ui;background:#0b1020;color:#e8ecff;margin:0;padding:20px}}
main{{max-width:820px;margin:auto}}h1{{font-size:1.4rem;text-align:center}}
p.sub{{color:#aab3d6;text-align:center}}ul{{list-style:none;padding:0}}
li{{background:#141c38;border:1px solid #26315e;border-radius:14px;padding:14px 16px;margin:10px 0;display:flex;flex-wrap:wrap;gap:8px;align-items:center}}
li.off{{opacity:.55}}.n{{flex:1 1 260px;word-break:break-all;font-weight:600}}
.s{{color:#aab3d6}}.a{{display:flex;gap:8px;flex-wrap:wrap}}
a.btn{{background:linear-gradient(90deg,#22d3ee,#a78bfa);color:#0b1020;font-weight:700;padding:9px 16px;border-radius:999px;text-decoration:none}}
a.alt{{background:#1a2340;color:#e8ecff}}
footer{{margin-top:26px;color:#aab3d6;text-align:center}}footer a{{color:#22d3ee;text-decoration:none;font-weight:700}}</style></head>
<body><main><h1>🎬 Playlist</h1>
<p class="sub">📂 {available} file(s) · 📦 Total: {human_size(total)}</p>
<ul>
{body}
</ul>
<footer>⚡ Made with <a href="{bot_link('src_playlist')}">@{BOT_USERNAME}</a>
— send a file, get a direct download + stream link (24-hour links)</footer></main></body></html>"""

def playlist_m3u(items):
    """#EXTM3U for VLC/MX/etc. Revoked/expired/password items are
    skipped (players can't answer a password prompt)."""
    lines = ["#EXTM3U"]
    for meta in items:
        if _playlist_state(meta) != "ok":
            continue
        name = re.sub(r"[\r\n]+", " ", str(meta.get("name") or "file"))
        av = (meta.get("mime") or "").startswith(("video/", "audio/"))
        url = stream_link(meta) if av else direct_link(meta)
        lines.append(f"#EXTINF:-1,{name}")
        lines.append(url)
    return "\n".join(lines) + "\n"

# ------------------------------------------------- Password / expiry links
# Variants ride in the signed payload (pw_salt/pw_hash, exp); normal
# links have neither field and behave exactly as before.

def make_password_meta(meta, password):
    salt = secrets.token_hex(8)
    digest = hmac.new(LINK_SECRET.encode(),
                      f"{salt}:{password}".encode(),
                      hashlib.sha256).hexdigest()
    return {**meta, "pw_salt": salt, "pw_hash": digest}

def verify_password(meta, password):
    if not meta.get("pw_hash"):
        return True
    digest = hmac.new(LINK_SECRET.encode(),
                      f"{meta.get('pw_salt', '')}:{password}".encode(),
                      hashlib.sha256).hexdigest()
    return _ct_equal(digest, meta["pw_hash"])

def make_expiry_meta(meta, seconds):
    if not seconds:
        return {k: v for k, v in meta.items() if k != "exp"}
    return {**meta, "exp": int(time.time()) + int(seconds)}

def is_expired(meta, now=None):
    exp = meta.get("exp")
    if not isinstance(exp, (int, float)) or isinstance(exp, bool):
        return bool(exp)  # malformed expiry: fail closed, never crash
    return bool(exp) and (now or time.time()) > exp

def with_default_expiry(meta, now=None):
    """Stamp the default 24h expiry on a fresh link meta (existing
    exp, e.g. a user-chosen variant, is never overwritten)."""
    if meta.get("exp") or not LINK_TTL_SECONDS:
        return meta
    return {**meta, "exp": int(now or time.time()) + LINK_TTL_SECONDS}

# Chat messages carrying a link, edited to "link expired" once the
# link dies. Persisted in STORE (rides data.json + permanent log),
# so a restart/redeploy inside the 24h window still edits on time;
# watchdog sweeps due entries. Logs themselves are never deleted.
EXPIRED_LINK_TEXT = ("⏳ **Link expired**\n"
                     "Send the file again for a fresh 24-hour link.")

def schedule_link_expiry_edit(chat_id, message_id, exp, kind="chat"):
    if not exp or chat_id is None or not message_id:
        return False
    entry = {"chat_id": chat_id, "message_id": int(message_id),
             "exp": int(exp), "kind": kind}
    with _lock:
        rows = [r for r in STORE.get("link_expiry_edits", [])
                if isinstance(r, dict)
                and not (r.get("chat_id") == chat_id
                         and r.get("message_id") == int(message_id))]
        rows.append(entry)
        STORE["link_expiry_edits"] = rows[-5000:]
        save_store(STORE)
    sync_log_async()
    return True

def schedule_meta_expiry_edit(chat_id, sent, meta, kind="chat"):
    """Register a just-sent bot message for the expiry edit."""
    mid = getattr(sent, "id", None)
    if mid is None and isinstance(sent, dict):
        mid = sent.get("id")
    return schedule_link_expiry_edit(chat_id, mid,
                                     (meta or {}).get("exp"), kind)

async def expire_link_messages(now=None):
    """Edit every due link message to 'link expired' (channel posts
    only lose their buttons — post text is the channel's own).
    Entries drop after a successful edit or a permanent failure
    (message gone / not editable); transient errors retry next tick."""
    now = time.time() if now is None else now
    with _lock:
        rows = [r for r in STORE.get("link_expiry_edits", [])
                if isinstance(r, dict)]
    due = [r for r in rows if isinstance(r.get("exp"), (int, float))
           and r["exp"] <= now]
    if not due or _client is None:
        return 0
    done = []
    for r in due[:50]:  # bounded per tick; watchdog runs every 15s
        try:
            if r.get("kind") == "channel":
                await _client.edit_message(r["chat_id"],
                                           r["message_id"],
                                           buttons=None)
            else:
                await _client.edit_message(r["chat_id"],
                                           r["message_id"],
                                           EXPIRED_LINK_TEXT,
                                           buttons=None)
            done.append(r)
        except FloodWaitError:
            break  # retry next tick, don't burn the queue
        except Exception as e:
            name = type(e).__name__
            if any(k in name for k in ("MessageIdInvalid",
                    "MessageNotModified", "MessageAuthorRequired",
                    "ChatWriteForbidden", "ChannelPrivate",
                    "PeerIdInvalid", "MessageDeleteForbidden")):
                done.append(r)  # permanent: message gone/not ours
            else:
                print(f"Expiry edit retry later: {e!r}",
                      file=sys.stderr, flush=True)
    if done:
        with _lock:
            STORE["link_expiry_edits"] = [
                r for r in STORE.get("link_expiry_edits", [])
                if r not in done]
            save_store(STORE)
        sync_log_async()
    return len(done)

# ------------------------------------------------- Media metadata
# message.file is None/empty for photos (no document) and nameless
# for stickers/voice/video-notes, which produced size-0 links named
# file_<id> that stream nothing. Read the real media instead.
_MIME_EXT = {"image/jpeg": ".jpg", "image/png": ".png",
             "image/webp": ".webp", "image/gif": ".gif",
             "video/mp4": ".mp4", "video/webm": ".webm",
             "audio/mpeg": ".mp3", "audio/ogg": ".ogg",
             "audio/mp4": ".m4a", "application/x-tgsticker": ".tgs"}

def _photo_size(photo):
    sizes = getattr(photo, "sizes", None) or []
    best = 0
    for sz in sizes:
        cand = getattr(sz, "size", None)
        if isinstance(cand, int):
            best = max(best, cand)
        for cand in (getattr(sz, "sizes", None) or []):
            if isinstance(cand, int):
                best = max(best, cand)
    return best

def extract_file_meta(message, chat_id=None):
    """{chat_id,message_id,name,size,mime} for any media message,
    or None when the media carries no downloadable file (poll,
    geo, contact, webpage preview...)."""
    media = getattr(message, "media", None)
    if media is None:
        return None
    mid = getattr(message, "id", None)
    file = getattr(message, "file", None)
    doc = getattr(message, "document", None) or \
        getattr(media, "document", None)
    photo = getattr(message, "photo", None) or \
        getattr(media, "photo", None)
    name = getattr(file, "name", None)
    size = getattr(file, "size", None)
    mime = getattr(file, "mime_type", None)
    if doc is not None:
        size = size or getattr(doc, "size", None)
        mime = mime or getattr(doc, "mime_type", None)
        if not name:
            for attr in (getattr(doc, "attributes", None) or []):
                name = getattr(attr, "file_name", None) or name
                if getattr(attr, "voice", None):
                    name = name or f"voice_{mid}.ogg"
                    mime = mime or "audio/ogg"
                if getattr(attr, "round_message", None):
                    name = name or f"video_note_{mid}.mp4"
                    mime = mime or "video/mp4"
        if not name:  # sticker / animation / unnamed document
            kind = ("sticker" if mime in ("image/webp",
                    "application/x-tgsticker", "video/webm")
                    else "file")
            name = f"{kind}_{mid}{_MIME_EXT.get(mime or '', '')}"
    elif photo is not None:
        size = size or _photo_size(photo)
        mime = mime or "image/jpeg"
        name = name or f"photo_{mid}.jpg"
    elif not size:
        return None
    if not size:
        return None  # never mint a size-0 dead link
    return {"chat_id": chat_id, "message_id": mid,
            "name": name or f"file_{mid}", "size": int(size),
            "mime": mime}

def password_page(name, error=""):
    safe = html.escape(name or "file")
    err = f'<p style="color:#f87171">{html.escape(error)}</p>' if error else ""
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>🔐 {safe} — Anonn File Link</title>
<meta name="robots" content="noindex,nofollow">
<style>body{{font-family:system-ui;background:#0b1020;color:#e8ecff;display:grid;place-items:center;min-height:100vh;margin:0;text-align:center;padding:24px}}
input{{padding:12px 16px;border-radius:999px;border:1px solid #334;background:#1a2340;color:#e8ecff;font-size:1rem}}
button{{background:linear-gradient(90deg,#22d3ee,#a78bfa);color:#0b1020;font-weight:700;padding:12px 24px;border-radius:999px;border:0;cursor:pointer}}
h1{{font-size:1.15rem;word-break:break-all}}</style></head>
<body><main><div style="font-size:3rem">🔐</div><h1>{safe}</h1>
<p>This link is password protected.</p>{err}
<form method="post"><input type="password" name="password" autofocus
placeholder="Password" required> <button type="submit">Unlock</button></form>
</main></body></html>"""

_NON_ZIP_EXTS = (".xz", ".gz", ".tgz", ".bz2", ".zst", ".rar",
                 ".7z", ".tar", ".iso", ".apk", ".img", ".001")

def is_zip(name, mime=None):
    """True ZIP only (not rar/7z/apk/xz): inner preview reads the
    ZIP central directory, so other containers don't qualify.
    Extension wins over mime: Telegram labelled a .img.xz as
    application/zip and it wrongly got Preview/Extract-ZIP UI."""
    low = (name or "").lower()
    if low.endswith(".zip"):
        return True
    if low.endswith(_NON_ZIP_EXTS) or re.search(
            r"\.part\d+\.rar$", low):
        return False
    return (mime or "").lower() in (
        "application/zip", "application/x-zip-compressed")

def is_archive(name, mime=None):
    low = (name or "").lower()
    return low.endswith(ARCHIVE_EXTS) or bool(
        re.search(r"\.part\d+\.rar$", low)) or (mime or "") in (
        "application/zip", "application/x-rar-compressed",
        "application/x-7z-compressed", "application/x-tar")

def link_key(meta):
    return f"{meta.get('chat_id')}_{meta.get('message_id')}"

def is_revoked(meta):
    return link_key(meta) in _store_set("revoked")

_count_sync_at = 0.0

# ---------------------------------------------------------- UX helpers
# Rate-limit tuning (env, clamped): sustained cap per window plus
# a short burst cap so 30 files can't land in one second (each
# file also forwards an alert to admins). Defaults preserve the
# old 30/hour behaviour; burst 20/min only bites true spam.
RATE_LIMIT = _env_int("RATE_LIMIT_FILES", 30, 5, 300)
RATE_WINDOW = _env_int("RATE_WINDOW_SECONDS", 3600, 300, 86400)
RATE_BURST_LIMIT = min(RATE_LIMIT,
                       _env_int("RATE_BURST_LIMIT", 20, 5, 300))
RATE_BURST_WINDOW = _env_int("RATE_BURST_WINDOW_SECONDS", 60, 10, 3600)

def human_duration(seconds):
    """45s / 2m 30s / 1h 5m / 2d 3h — used for uptime, ETA, resets."""
    s = max(0, int(round(seconds or 0)))
    if s < 60:
        return f"{s}s"
    m, s = divmod(s, 60)
    if m < 60:
        return f"{m}m {s}s" if s else f"{m}m"
    h, m = divmod(m, 60)
    if h < 24:
        return f"{h}h {m}m" if m else f"{h}h"
    d, h = divmod(h, 24)
    return f"{d}d {h}h" if h else f"{d}d"

def human_eta(seconds):
    s = max(0, int(round(seconds or 0)))
    return "now" if s <= 0 else f"in {human_duration(s)}"

def parse_time(value):
    """Stored time -> epoch. Accepts epoch, 'YYYY-MM-DD HH:MM UTC', ISO."""
    if value is None or value == "" or value == "-":
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    for fmt in ("%Y-%m-%d %H:%M UTC", "%Y-%m-%d %H:%M:%S UTC",
                "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt).replace(
                tzinfo=timezone.utc).timestamp()
        except ValueError:
            pass
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None

def pkt_dt(value=None):
    ts = time.time() if value is None else parse_time(value)
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, tz=timezone.utc).astimezone(PKT)

def pkt_time(value=None, with_date=True):
    """Display a stored (UTC/epoch) time in Asia/Karachi."""
    dt = pkt_dt(value)
    if dt is None:
        return str(value) if value else "-"
    fmt = "%Y-%m-%d %H:%M PKT" if with_date else "%H:%M PKT"
    return dt.strftime(fmt)

_pkt_day_cache = (None, 0.0)  # (day string, epoch it stops being today)

def pkt_day(value=None):
    global _pkt_day_cache
    if value is None:
        now = time.time()
        day, until = _pkt_day_cache
        if day is not None and now < until:
            return day
        dt = pkt_dt(now)
        day = dt.strftime("%Y-%m-%d") if dt else None
        # PKT is UTC+5 with no DST: next PKT midnight epoch.
        until = (int((now + 5 * 3600) // 86400) + 1) * 86400 - 5 * 3600
        _pkt_day_cache = (day, until)
        return day
    dt = pkt_dt(value)
    return dt.strftime("%Y-%m-%d") if dt else None

def _pkt_day_num(ts):
    """PKT calendar-day number for an epoch ts (UTC+5, no DST):
    pure arithmetic, no datetime/strftime per log entry."""
    return int((ts + 5 * 3600) // 86400)

def paginate(items, page=0, per_page=8):
    items = list(items)
    pages = max(1, (len(items) + per_page - 1) // per_page)
    page = max(0, min(int(page or 0), pages - 1))
    return items[page * per_page:(page + 1) * per_page], page, pages

def record_failure(kind="error"):
    # No synchronous full-store rewrite per failure (it blocked the
    # caller + every _lock user on serialize+fsync): mark dirty,
    # watchdog flushes <=15s, shutdown forces, sync as before.
    with _lock:
        STORE["failures"] = STORE.get("failures", 0) + 1
        day = STORE.setdefault("failures_by_day", {}).setdefault(
            pkt_day(), {})
        day[kind] = day.get(kind, 0) + 1
        failures = STORE["failures"]
    _mark_store_dirty()
    sync_log_async()
    return failures

def error_view(message, retry=True, uid=None):
    """User-facing error + recovery buttons. Never name internals."""
    row = []
    if retry:
        row.append(Button.inline(tu(uid, "retry"), b"ui:retry"))
    row.append(Button.inline(tu(uid, "help"), b"ui:help"))
    return message, with_back(
        [row, [Button.inline(tu(uid, "support"), b"ui:support")]],
        uid)

def confirm_view(title, body, confirm_data, cancel_data,
                 confirm_label="✅ Confirm"):
    return (f"⚠️ **{title}**\n{SEP}\n{body}\n\nAre you sure?",
            [[Button.inline(confirm_label, confirm_data),
              Button.inline("✖️ Cancel", cancel_data)]])

def rate_hits(user_id, now=None):
    now = time.time() if now is None else now
    hits = [t for t in _rate.get(user_id, [])
            if now - t < RATE_WINDOW]
    if user_id in _rate:      # prune in place: no stale growth
        if hits:
            _rate[user_id] = hits
        else:
            _rate.pop(user_id, None)
    return hits

def rate_reset_time(user_id, now=None):
    """Epoch when the oldest hit leaves the window (slot frees)."""
    hits = rate_hits(user_id, now)
    return (min(hits) + RATE_WINDOW) if hits else None

def rate_check(user_id, now=None):
    """(allowed, reason, retry_after_seconds). Pure check — the
    caller appends the hit only when the file is really linked,
    so setup failures never burn a user's quota. reason is
    'burst' (too many too fast) or 'window' (sustained cap)."""
    now = time.time() if now is None else now
    hits = rate_hits(user_id, now)
    if len(hits) >= RATE_LIMIT:
        return False, "window", max(1, min(hits) + RATE_WINDOW - now)
    burst = [t for t in hits if now - t < RATE_BURST_WINDOW]
    if len(burst) >= RATE_BURST_LIMIT:
        return False, "burst", max(
            1, min(burst) + RATE_BURST_WINDOW - now)
    return True, None, 0

def rate_record(user_id, now=None):
    now = time.time() if now is None else now
    hits = rate_hits(user_id, now)
    hits.append(now)
    _rate[user_id] = hits
    global _rate_sweep_at
    if len(_rate) > 1000 and now - _rate_sweep_at >= 60:
        _rate_sweep_at = now  # sweep at most once a minute
        for k in [k for k, v in _rate.items()
                  if not v or now - v[-1] >= RATE_WINDOW]:
            _rate.pop(k, None)
    return hits

def rate_limit_view(user_id, now=None, reason=None, retry_after=None):
    now = time.time() if now is None else now
    if reason == "burst":
        wait = retry_after if retry_after is not None else 60
        return error_view(
            f"⏳ **Too fast** — max {RATE_BURST_LIMIT} files per "
            f"{human_duration(RATE_BURST_WINDOW)}. "
            f"Try again {human_eta(wait)}.", retry=False,
            uid=user_id)
    reset = rate_reset_time(user_id, now)
    when = (f" Try again at **{pkt_time(reset, with_date=False)}** "
            f"({human_eta(reset - now)}).") if reset else " Try again soon."
    return error_view(
        f"⏳ **Rate limit reached** — {RATE_LIMIT} files per "
        f"{human_duration(RATE_WINDOW)}.{when}", retry=False,
        uid=user_id)

def record_hit(meta, kind):
    """Count a download/stream (kind 'd'/'s'); sync debounced 30s so
    Range-heavy players don't spam the permanent log. Local save is
    debounced too (dirty flag -> watchdog flush <=15s, shutdown
    forces): rewriting+fsyncing the whole store here used to delay
    every stream start and block all _lock users behind it."""
    global _count_sync_at
    with _lock:
        c = STORE.setdefault("counts", {}).setdefault(
            link_key(meta), {"d": 0, "s": 0})
        c[kind] = c.get(kind, 0) + 1
        day = STORE.setdefault("hits_by_day", {}).setdefault(pkt_day(), {})
        day[kind] = day.get(kind, 0) + 1
        due = time.time() - _count_sync_at >= 30
        if due:
            _count_sync_at = time.time()
    _mark_store_dirty()
    if due:
        sync_log_async()
    return c

def hit_counts(meta):
    c = STORE.get("counts", {}).get(link_key(meta), {})
    return c.get("d", 0), c.get("s", 0)

def share_bot_url(source="src_share_result"):
    return ("https://t.me/share/url?url="
            + urllib.parse.quote(bot_link(source), safe="")
            + "&text=" + urllib.parse.quote(
                "⚡ Anonn File Link: send any Telegram file (≤2 GB), get "
                "a direct download + stream link. No force-subscribe, "
                "24-hour links — watch page, playlist/.m3u, revoke & counts."))

_result_metas = OrderedDict()  # (chat,msg) -> meta, LRU cap 500

def file_reply_buttons(meta, expanded=False):
    """Hierarchy: Download/Watch first, secondary row, the rest
    (Password, Expiry, Share, Unzip) behind 'More options'."""
    cid, mid = meta.get("chat_id"), meta.get("message_id")
    if cid is not None and mid is not None:
        _result_metas[(str(cid), str(mid))] = dict(meta)
        _result_metas.move_to_end((str(cid), str(mid)))
        while len(_result_metas) > 500:
            _result_metas.popitem(last=False)
    link = direct_link(meta)
    rows = [[Button.url("⬇️ Download", link)]]
    av = (meta.get("mime") or "").startswith(("video/", "audio/"))
    if av:
        rows[0].append(Button.url("▶️ Watch / Stream", stream_link(meta)))
    # ZIP gets its own full-width row right under Download: preview
    # inside + link single files is the headline archive feature,
    # never buried in a crowded secondary row.
    if is_zip(meta.get("name"), meta.get("mime")) \
            and cid is not None and mid is not None:
        rows.append([Button.inline(
            "📦 Preview inside ZIP", f"zip:p:{cid}:{mid}:0".encode())])
    secondary = []
    if av:
        secondary.append(Button.url("🎬 Watch Page", watch_link(meta)))
    if ai_enabled() and is_summarizable(meta) \
            and cid is not None and mid is not None:
        secondary.append(Button.inline(
            "🤖 Summarize", f"ai:sum:{cid}:{mid}".encode()))
    if is_archive(meta.get("name"), meta.get("mime")):
        # Relevant-only cross-promo from the catalog: archive ->
        # Unzip, one tap, visible (own row for non-ZIP archives,
        # where there is no Preview row above it).
        extract = cross_promo_button("unzip", "src_filelink_archive",
                                     label="Extract with Unzip")
        if is_zip(meta.get("name"), meta.get("mime")):
            secondary.append(extract)
        else:
            rows.append([extract])
    if cid is not None and mid is not None and not expanded:
        secondary.append(Button.inline(
            "➕ More options", f"opt:more:{cid}:{mid}".encode()))
    for i in range(0, len(secondary), 2):  # never cram 3 in a row
        rows.append(secondary[i:i + 2])
    if expanded:
        if cid is not None and mid is not None:
            rows.append([
                Button.inline("🔐 Password Link",
                              f"opt:pw:{cid}:{mid}".encode()),
                Button.inline("⏳ Expiry",
                              f"opt:exp:{cid}:{mid}".encode()),
            ])
        rows.append([Button.url("📤 Share Bot",
                                 share_bot_url("src_share_result"))])
        if cid is not None and mid is not None:
            rows.append([Button.inline(
                "➖ Less options", f"opt:less:{cid}:{mid}".encode())])
    return rows

def archive_hint_text(meta):
    """One obvious next-step line under a fresh link for archives:
    ZIP -> preview inside; other archives -> extract in Unzip."""
    if is_zip(meta.get("name"), meta.get("mime")):
        return ("\n📦 **ZIP?** Tap **Preview inside ZIP** 👇\n"
                "     See inside & link single files")
    if is_archive(meta.get("name"), meta.get("mime")):
        return ("\n📦 **Archive?** Tap **Extract with Unzip** 👇\n"
                f"     Opens @{UNZIP_BOT_USERNAME}")
    return ""

def watch_page(meta, sig, payload):
    name = html.escape(meta.get("name") or "video")
    stream = f"/s/{sig}/{payload}"
    download = f"/d/{sig}/{payload}"
    abs_stream = f"{PUBLIC_BASE_URL}{stream}" if PUBLIC_BASE_URL else stream
    bare = abs_stream.split("://", 1)[-1]
    vlc = (f"intent://{bare}#Intent;scheme=https;"
           "package=org.videolan.vlc;end")
    mx = (f"intent://{bare}#Intent;scheme=https;"
          "package=com.mxtech.videoplayer.ad;end")
    mime = html.escape(safe_mime(meta.get("mime")) if meta.get("mime")
                       else "video/mp4", quote=True)
    stream, download, vlc, mx = (
        html.escape(u, quote=True) for u in (stream, download, vlc, mx))
    _warn = overload_warning_text()
    overload_banner = (f'<p style="color:#fbbf24;font-weight:700">'
                       f'{html.escape(_warn)}</p>' if _warn else "")
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{name} — Anonn File Link</title>
<meta name="robots" content="noindex,nofollow">
<meta property="og:title" content="{name}">
<meta property="og:description" content="Watch or download — streams straight from Telegram.">
<style>body{{font-family:system-ui;background:#0b1020;color:#e8ecff;margin:0;padding:20px;text-align:center}}
video{{width:min(960px,100%);max-height:75vh;background:#000;border-radius:14px}}
a.btn{{background:linear-gradient(90deg,#22d3ee,#a78bfa);color:#0b1020;font-weight:700;padding:12px 22px;border-radius:999px;text-decoration:none;display:inline-block;margin:8px 4px}}
a.alt{{background:#1a2340;color:#e8ecff}}
footer{{margin-top:26px;color:#aab3d6}}footer a{{color:#22d3ee;text-decoration:none;font-weight:700}}
h1{{font-size:1.15rem;word-break:break-all}}</style></head>
<body><h1>🎬 {name}</h1>{overload_banner}
<video controls playsinline preload="metadata" src="{stream}">
<source src="{stream}" type="{mime}"></video>
<div><a class="btn" href="{download}">⬇️ Download</a>
<a class="btn alt" href="{vlc}">Open in VLC</a>
<a class="btn alt" href="{mx}">Open in MX Player</a></div>
<p style="color:#aab3d6">Won't play here (MKV/HEVC)? Use VLC or MX Player.</p>
<footer>⚡ Made with <a href="{bot_link('src_watch')}">@{BOT_USERNAME}</a>
— send a file, get a download + stream link (24-hour links, no force-subscribe)</footer></body></html>"""

def decode_link(payload):
    pad = "=" * (-len(payload) % 4)
    return json.loads(base64.urlsafe_b64decode(payload + pad))


def human_size(size):
    size = max(0, size or 0)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024


def file_key(chat_id, message_id):
    return f"{chat_id}_{message_id}"


def landing_page(base=None):
    """SEO landing (GET /). Canonical/OG URLs derive from
    PUBLIC_BASE_URL at request time (never a guessed domain);
    without it those tags are omitted rather than pointing at a
    wrong host. JSON-LD mirrors the visible FAQ word-for-word in
    substance — no claims the page itself doesn't make."""
    base = (PUBLIC_BASE_URL if base is None else base).rstrip("/")
    canonical = (f'<link rel="canonical" href="{html.escape(base, quote=True)}/">\n'
                 f'<meta property="og:url" content="{html.escape(base, quote=True)}/">\n'
                 ) if base else ""
    faq = [
        ("How do I turn a Telegram file into a direct link?",
         "Open @anonn_file_link_bot and send or forward any file up "
         "to 2 GB. You instantly get a direct download link and a "
         "stream link — no re-upload, it streams straight from "
         "Telegram."),
        ("Do the links expire?",
         "Links expire after 24 hours. Send the file again for a "
         "fresh link; you can also add a password or revoke anytime."),
        ("Is there a force-subscribe wall?",
         "No. There is no force-subscribe and no channel you must "
         "join before using the bot."),
        ("Can I watch videos or make a playlist?",
         "Yes. Videos get a watch page (browser, VLC or MX Player), "
         "and batches get a playlist page plus a .m3u file."),
    ]
    ld = {
        "@context": "https://schema.org",
        "@graph": [
            {"@type": "SoftwareApplication",
             "name": "Anonn File Link",
             "applicationCategory": "UtilitiesApplication",
             "operatingSystem": "Telegram",
             "url": (base + "/") if base else
                    "https://t.me/anonn_file_link_bot",
             "description": "Send any Telegram file (up to 2 GB) and "
                            "get a direct download + stream link "
                            "instantly. No force-subscribe, 24-hour links.",
             "offers": {"@type": "Offer", "price": "0",
                        "priceCurrency": "USD"}},
            {"@type": "FAQPage",
             "mainEntity": [
                 {"@type": "Question", "name": q,
                  "acceptedAnswer": {"@type": "Answer", "text": a}}
                 for q, a in faq]},
        ],
    }
    ld_json = json.dumps(ld).replace("<", "\\u003c")
    faq_html = "\n".join(
        f"<details><summary>{html.escape(q)}</summary>"
        f"<p>{html.escape(a)}</p></details>" for q, a in faq)
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Anonn File Link ⚡ Telegram File to Direct Link &amp; Stream Bot — No Expiry</title>
<meta name="description" content="Send any Telegram file (≤2 GB), get a direct download + stream link instantly. No force-subscribe, 24-hour links. Watch page, playlist/.m3u, password, revoke.">
<meta name="keywords" content="telegram file to link, file to link bot, filetolink, direct download link generator, telegram direct link, stream telegram video, watch telegram video online, telegram playlist m3u, password protected file link, revoke download link, channel download buttons">
<meta name="robots" content="index,follow">
<meta name="theme-color" content="#0b1020">
{canonical}<meta property="og:type" content="website">
<meta property="og:site_name" content="Anonn File Link">
<meta property="og:title" content="Anonn File Link ⚡ File to Direct Link &amp; Stream">
<meta property="og:description" content="Send a file (≤2 GB) → direct download + stream link. No force-subscribe, 24-hour links. Watch page, playlist/.m3u, password, revoke &amp; counts.">
<meta name="twitter:card" content="summary">
<meta name="twitter:title" content="Anonn File Link ⚡ File to Direct Link &amp; Stream">
<meta name="twitter:description" content="Send a Telegram file (≤2 GB) → direct download + stream link. No force-subscribe, 24-hour links.">
<script type="application/ld+json">{ld_json}</script>
<style>body{{font-family:system-ui;background:#0b1020;color:#e8ecff;margin:0;text-align:center;padding:24px}}main{{max-width:640px;margin:auto}}a.cta{{background:linear-gradient(90deg,#22d3ee,#a78bfa);color:#0b1020;font-weight:700;padding:14px 28px;border-radius:999px;text-decoration:none;display:inline-block;margin-top:18px}}h1{{font-size:2.2rem;margin:.2em 0}}h2{{font-size:1.25rem;margin:1.6em 0 .4em;text-align:left}}p,li,details{{color:#aab3d6;line-height:1.6}}ul,ol{{text-align:left;max-width:520px;margin:14px auto 0}}details{{text-align:left;max-width:560px;margin:8px auto}}summary{{cursor:pointer;color:#e8ecff;font-weight:600}}footer{{margin-top:32px;color:#aab3d6}}footer a{{color:#22d3ee}}</style>
</head><body><main>
<header><div style="font-size:3rem" aria-hidden="true">🔗⬇️</div>
<h1>Anonn File Link ⚡ File to Direct Link &amp; Stream</h1>
<p>Send any Telegram file up to 2 GB — get a direct download + stream link instantly. No re-upload: it streams straight from Telegram, resumable.</p>
<a class="cta" href="https://t.me/anonn_file_link_bot?start=src_landing" rel="noopener">Open @anonn_file_link_bot — just send a file</a></header>
<section aria-label="Features"><h2>Features</h2>
<ul>
<li>🚫 No force-subscribe wall · ⏳ links expire in 24 hours</li>
<li>🎬 Watch page for video (VLC/MX) · 🎵 batch playlist + .m3u</li>
<li>🔐 Optional password/expiry · 📊 download counts · 🚫 revoke anytime</li>
<li>📣 Channels: auto Download/Watch buttons · 📂 preview inside a ZIP</li>
</ul></section>
<section aria-label="How it works"><h2>How it works</h2>
<ol>
<li>Open <a href="https://t.me/anonn_file_link_bot?start=src_landing" rel="noopener">@anonn_file_link_bot</a> on Telegram.</li>
<li>Send or forward any file up to 2 GB.</li>
<li>Copy your direct download or stream link and share it anywhere.</li>
</ol></section>
<section aria-label="Frequently asked questions"><h2>FAQ</h2>
{faq_html}
</section>
<footer>⚡ Anonn File Link — <a href="https://t.me/anonn_file_link_bot?start=src_landing" rel="noopener">@anonn_file_link_bot</a></footer>
</main></body></html>"""

# Back-compat snapshot (handler re-renders per request so a
# PUBLIC_BASE_URL set after import is honoured).
LANDING = landing_page()

def robots_txt(base=None):
    """Only the landing is indexable; signed file/watch/playlist
    URLs and API/health stay out of indexes."""
    base = (PUBLIC_BASE_URL if base is None else base).rstrip("/")
    lines = ["User-agent: *", "Allow: /$",
             "Disallow: /d/", "Disallow: /s/", "Disallow: /w/",
             "Disallow: /p/", "Disallow: /z/", "Disallow: /zs/",
             "Disallow: /api/", "Disallow: /miniapp",
             "Disallow: /health"]
    if base:
        lines.append(f"Sitemap: {base}/sitemap.xml")
    return "\n".join(lines) + "\n"

def sitemap_xml(base=None):
    base = (PUBLIC_BASE_URL if base is None else base).rstrip("/")
    loc = html.escape((base + "/") if base else "/", quote=False)
    return ('<?xml version="1.0" encoding="UTF-8"?>\n'
            '<urlset xmlns="http://www.sitemaps.org/schemas/'
            'sitemap/0.9">\n'
            f"<url><loc>{loc}</loc><changefreq>weekly</changefreq>"
            "<priority>1.0</priority></url>\n</urlset>\n")


# ---------------------------------------------------------------- HTTP side

# ------------------------------------------------------------ Mini App
# Telegram Mini App (WebApp) dashboard served by this same HTTP server.
# Auth: Telegram initData HMAC per core.telegram.org/bots/webapps —
# secret = HMAC_SHA256("WebAppData", bot_token); hash over the sorted
# data-check-string of every field except "hash". No user id is ever
# trusted from the frontend without a valid signature + fresh auth_date.

# Clamped like every other env int: garbage falls back to the
# default instead of crashing at import, and the cap can never
# be widened past a day (replay window) or set negative/zero.
MINIAPP_INITDATA_MAX_AGE = _env_int(
    "MINIAPP_INITDATA_MAX_AGE", 86400, 60, 86400)
MINIAPP_INITDATA_MAX_LEN = 8192  # chars; real initData is ~1 KB
MINIAPP_HTML_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "miniapp.html")
_miniapp_html_cache = None


def miniapp_html():
    global _miniapp_html_cache
    if _miniapp_html_cache is None:
        try:
            with open(MINIAPP_HTML_PATH, encoding="utf-8") as f:
                _miniapp_html_cache = f.read()
        except OSError:
            _miniapp_html_cache = ("<!doctype html><title>Mini App</title>"
                                   "<p>Mini App page missing on server.</p>")
    return _miniapp_html_cache


def validate_init_data(init_data, bot_token=None, now=None):
    """Validate Telegram WebApp initData. Returns user dict or None.

    Rejects: oversized input, missing/duplicate keys, bad hash,
    wrong token, missing/malformed/stale/future auth_date,
    malformed user JSON, non-positive or oversized user id."""
    if not init_data or not isinstance(init_data, str) \
            or len(init_data) > MINIAPP_INITDATA_MAX_LEN:
        return None
    token = BOT_TOKEN if bot_token is None else bot_token
    if not token:
        return None
    pairs = urllib.parse.parse_qsl(init_data, keep_blank_values=True)
    keys = [k for k, _ in pairs]
    if len(keys) != len(set(keys)):          # duplicate keys: reject
        return None
    data = dict(pairs)
    given_hash = data.pop("hash", "")
    if not re.fullmatch(r"[0-9a-fA-F]{64}", given_hash or ""):
        return None
    check = "\n".join(f"{k}={data[k]}" for k in sorted(data))
    secret = hmac.new(b"WebAppData", token.encode(),
                      hashlib.sha256).digest()
    calc = hmac.new(secret, check.encode(), hashlib.sha256).hexdigest()
    if not _ct_equal(calc, given_hash):
        return None
    # ASCII digits only: int() would also accept "+1", " 1 ",
    # "1_0" and non-ASCII digits. Bounded length, positive.
    raw_auth_date = data.get("auth_date", "")
    if not re.fullmatch(r"[0-9]{1,12}", raw_auth_date or ""):
        return None
    auth_date = int(raw_auth_date)
    if auth_date <= 0:
        return None
    now = time.time() if now is None else now
    if auth_date > now + 300:                # far-future: reject
        return None
    if now - auth_date > MINIAPP_INITDATA_MAX_AGE:
        return None
    try:
        user = json.loads(data.get("user", ""))
        if not isinstance(user, dict) or isinstance(user.get("id"), bool) \
                or not isinstance(user.get("id"), int):
            return None
        uid = user["id"]
    except (ValueError, KeyError, TypeError):
        return None
    if not 0 < uid <= 2 ** 63 - 1:
        return None
    for field in ("first_name", "last_name", "username",
                  "language_code"):
        value = user.get(field)
        if value is not None and (not isinstance(value, str)
                                  or len(value) > 256):
            return None
    user["id"] = uid
    return user


def _miniapp_auth(handler):
    """(user, error_status) from X-Telegram-Init-Data / Authorization:
    tma <initData> / JSON body initData. Blocked users get 403."""
    init_data = handler.headers.get("X-Telegram-Init-Data", "")
    if not init_data:
        auth = handler.headers.get("Authorization", "")
        if auth.lower().startswith("tma "):
            init_data = auth[4:].strip()
    if not init_data and getattr(handler, "_json_body", None):
        init_data = handler._json_body.get("initData", "") or ""
    user = validate_init_data(init_data)
    if not user:
        return None, 401
    if is_blocked(user["id"]):
        return None, 403
    return user, None


def _send_json(handler, status, obj):
    body = json.dumps(obj).encode()
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Cache-Control", "no-store")
    handler.send_header("Referrer-Policy", "no-referrer")
    handler.send_header("X-Content-Type-Options", "nosniff")
    if hasattr(handler, "_connection_headers"):
        handler._connection_headers()
    handler.end_headers()
    if getattr(handler, "_head_only", False):
        return
    try:
        handler.wfile.write(body)
    except (BrokenPipeError, ConnectionResetError):
        handler._close_after = True


def _send_miniapp_page(handler):
    body = miniapp_html().encode()
    handler.send_response(200)
    handler.send_header("Content-Type", "text/html; charset=utf-8")
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Cache-Control", "no-cache")
    handler.send_header("Referrer-Policy", "no-referrer")
    handler.send_header(
        "Content-Security-Policy",
        "default-src 'none'; script-src https://telegram.org "
        "'unsafe-inline'; style-src 'unsafe-inline'; "
        "connect-src 'self'; img-src data:; base-uri 'none'; "
        "form-action 'none'")
    handler.send_header("X-Content-Type-Options", "nosniff")
    if hasattr(handler, "_connection_headers"):
        handler._connection_headers()
    handler.end_headers()
    if getattr(handler, "_head_only", False):
        return
    try:
        handler.wfile.write(body)
    except (BrokenPipeError, ConnectionResetError):
        handler._close_after = True


def _read_json_body(handler):
    try:
        declared = int(handler.headers.get("Content-Length") or 0)
    except ValueError:
        declared = 0
    if declared > 65536:
        handler._close_after = True  # unread remainder: no reuse
    length = max(0, min(declared, 65536))
    raw = handler.rfile.read(length) if length > 0 else b""
    try:
        data = json.loads(raw.decode("utf-8", "ignore") or "{}")
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def miniapp_links(user_id, query="", limit=30, offset=0):
    """Own links only, deduped by chat/message, newest first."""
    query = (query or "").strip().lower()
    limit = max(1, min(int(limit or 30), 100))
    offset = max(0, int(offset or 0))
    seen, mine = set(), []
    for e in reversed(_user_log_entries(user_id)):
        if e.get("chat_id") is None or e.get("message_id") is None:
            continue
        key = file_key(e["chat_id"], e["message_id"])
        if key in seen:
            continue
        seen.add(key)
        if query and query not in (e.get("file") or "").lower():
            continue
        mine.append(e)
    total = len(mine)
    page = mine[offset:offset + limit]
    links = []
    for e in page:
        meta = {"chat_id": e["chat_id"], "message_id": e["message_id"],
                "name": e.get("file"), "size": e.get("size"),
                "mime": e.get("mime")}
        d, s = hit_counts(meta)
        links.append({
            "key": file_key(e["chat_id"], e["message_id"]),
            "name": e.get("file"), "size": e.get("size") or 0,
            "mime": e.get("mime"), "ts": e.get("ts") or parse_time(e.get("time")),
            "downloads": d, "streams": s, "revoked": is_revoked(meta),
            "download_url": direct_link(meta),
            "stream_url": stream_link(meta),
            "watch_url": watch_link(meta),
        })
    stats = own_stats(user_id)
    return {"links": links, "total": total,
            "has_more": offset + len(page) < total,
            "totals": {"links": stats["links"], "bytes": stats["bytes"],
                       "downloads": stats["downloads"],
                       "streams": stats["streams"]}}


def miniapp_set_revoked(user_id, key, revoked):
    """Revoke/restore only a link the caller owns. True if applied."""
    owned = any(
        file_key(e.get("chat_id"), e.get("message_id")) == key
        for e in _user_log_entries(user_id))
    if not owned:
        return False
    with _lock:
        current = set(STORE.get("revoked", []))
        if revoked:
            current.add(key)
        else:
            current.discard(key)
        STORE["revoked"] = sorted(current)
        _record_set_change("revoked", key, revoked)
        _record_admin_action(user_id, "revoke" if revoked else "restore",
                             target=key, detail="miniapp")
        save_store(STORE)
    sync_log_async()
    return True


def handle_miniapp(handler, method, parsed):
    """Route /miniapp + /api/miniapp/*. True if handled."""
    path = parsed.path
    if path == "/miniapp" and method in ("GET", "HEAD"):
        _send_miniapp_page(handler)
        return True
    if not path.startswith("/api/miniapp/"):
        return False
    handler._json_body = _read_json_body(handler) if method == "POST" else {}
    user, err = _miniapp_auth(handler)
    if err:
        _send_json(handler, err, {"error": "Blocked" if err == 403
                                  else "Open from inside Telegram"})
        return True
    if ALLOWED and user["id"] not in ALLOWED and not is_admin(user["id"]):
        _send_json(handler, 403, {"error": "Not allowed"})
        return True
    qs = urllib.parse.parse_qs(parsed.query)
    if path == "/api/miniapp/links" and method == "GET":
        try:
            limit = int((qs.get("limit") or ["30"])[0])
            offset = int((qs.get("offset") or ["0"])[0])
        except ValueError:
            limit, offset = 30, 0
        data = miniapp_links(user["id"], (qs.get("q") or [""])[0],
                             limit, offset)
        data["user"] = {"id": user["id"],
                        "first_name": user.get("first_name"),
                        "username": user.get("username")}
        _send_json(handler, 200, data)
        return True
    if path == "/api/miniapp/me" and method == "GET":
        stats = own_stats(user["id"])
        _send_json(handler, 200, {
            "user": {"id": user["id"],
                     "first_name": user.get("first_name"),
                     "username": user.get("username")},
            "stats": stats, "is_admin": is_admin(user["id"])})
        return True
    if path == "/api/miniapp/revoke" and method == "POST":
        key = str(handler._json_body.get("key") or "")
        revoked = bool(handler._json_body.get("revoked", True))
        if not key or not miniapp_set_revoked(user["id"], key, revoked):
            _send_json(handler, 404, {"error": "Link not found"})
            return True
        _send_json(handler, 200, {"ok": True, "key": key,
                                  "revoked": revoked})
        return True
    _send_json(handler, 404, {"error": "Not found"})
    return True


# ------------------------------------------------- Multi-token pool
# Optional EXTRA_BOT_TOKENS: extra bots used ONLY as extra streaming
# download lanes (round-robin), spreading FloodWait/bandwidth load.
# They never receive updates or send messages. The main bot still
# resolves every message (fresh file_reference); an extra lane then
# downloads via InputDocumentFileLocation, since it is not a member
# of the user's chat with the main bot. If a lane fails before the
# first byte it is benched with a cooldown and the download falls
# back to the main bot. No EXTRA_BOT_TOKENS = pool_pick() always
# returns the main client: single-token behavior is unchanged.
_pool_clients = []       # connected extra Telethon clients
_pool_lock = threading.Lock()
_pool_idx = 0
_pool_health = {}        # id(client) -> {"fails", "down_until", "ok"}
_pool_load = {}          # id(client) -> active downloads on lane
POOL_FAIL_COOLDOWN = 300  # max bench time after repeated failures

def pool_all():
    clients = [_client] if _client is not None else []
    return clients + [c for c in _pool_clients if c is not None]

def _pool_healthy(client, now=None):
    if client is _client:
        return True  # main is always the fallback lane
    health = _pool_health.get(id(client), {})
    return (health.get("down_until") or 0) <= (now or time.time())

def pool_pick():
    """Least-loaded healthy lane (round-robin tie-break), so work
    spreads evenly and no token takes every download while others
    idle. No cap gate: past DL_PER_TOKEN_CONCURRENT a lane is
    overloaded, not closed. Main-only when pool is off."""
    global _pool_idx
    clients = [c for c in pool_all() if _pool_healthy(c)]
    if not clients:
        return _client
    with _pool_lock:
        least = min(_pool_load.get(id(c), 0) for c in clients)
        tied = [c for c in clients
                if _pool_load.get(id(c), 0) == least]
        client = tied[_pool_idx % len(tied)]
        _pool_idx += 1
    return client

def _lane_acquire(client):
    with _pool_lock:
        _pool_load[id(client)] = _pool_load.get(id(client), 0) + 1

def _lane_release(client):
    with _pool_lock:
        load = _pool_load.get(id(client), 0) - 1
        if load > 0:
            _pool_load[id(client)] = load
        else:
            _pool_load.pop(id(client), None)

class _LaneTracked:
    """Async iterator wrapper releasing the lane slot exactly
    once on exhaustion, error, or aclose() — including aclose()
    before iteration starts (an async generator's finally would
    not run then, leaking the slot)."""
    def __init__(self, ait, lane):
        self._ait = ait
        self._lane = lane
        self._released = False
    def __aiter__(self):
        return self
    async def __anext__(self):
        try:
            return await self._ait.__anext__()
        except BaseException:
            await self.aclose()
            raise
    async def aclose(self):
        if not self._released:
            self._released = True
            _lane_release(self._lane)
        try:
            await self._ait.aclose()
        except Exception:
            pass

def _lane_tracked(ait, lane):
    return _LaneTracked(ait, lane)

def pool_mark_ok(client):
    if client is None or client is _client:
        return
    with _pool_lock:
        health = _pool_health.setdefault(id(client), {})
        health["fails"] = 0
        health["down_until"] = 0
        health["ok"] = health.get("ok", 0) + 1

def pool_mark_fail(client):
    if client is None or client is _client:
        return
    with _pool_lock:
        health = _pool_health.setdefault(id(client), {})
        health["fails"] = health.get("fails", 0) + 1
        health["down_until"] = time.time() + min(
            POOL_FAIL_COOLDOWN, 60 * health["fails"])

def pool_status():
    clients = pool_all()
    return {"configured": len(EXTRA_BOT_TOKENS),
            "connected": len(_pool_clients),
            "healthy": sum(1 for c in clients if _pool_healthy(c)),
            "total": len(clients),
            "per_token_cap": DL_PER_TOKEN_CONCURRENT,
            "lane_loads": [_pool_load.get(id(c), 0)
                           for c in clients]}

def _pool_session_key(token):
    return hashlib.sha256(token.encode()).hexdigest()[:12]

def _load_pool_sessions():
    """Persisted extra-lane sessions (encrypted, private log repo)
    so restarts don't re-login every lane and trip FloodWait."""
    if not LOG_TOKEN:
        return {}
    try:
        req = urllib.request.Request(
            _gh_contents_url("pool_sessions.json"),
            headers={"Authorization": f"Bearer {LOG_TOKEN}",
                     "Accept": "application/vnd.github+json"})
        with urllib.request.urlopen(req, timeout=15) as r:
            saved = json.loads(r.read())
        raw = base64.b64decode(saved["content"])
        return json.loads(session_decrypt(raw))
    except Exception:
        return {}

def _save_pool_sessions(sessions):
    if not LOG_TOKEN or not sessions:
        return
    def put(sha=None):
        body = {"message": "Update pool sessions",
                "content": base64.b64encode(session_encrypt(
                    json.dumps(sessions))).decode()}
        if sha:
            body["sha"] = sha
        req = urllib.request.Request(
            _gh_contents_url("pool_sessions.json"),
            data=json.dumps(body).encode(), method="PUT",
            headers={"Authorization": f"Bearer {LOG_TOKEN}",
                     "Accept": "application/vnd.github+json"})
        urllib.request.urlopen(req, timeout=15).read()
    try:
        put()
    except Exception:
        try:
            req = urllib.request.Request(
                _gh_contents_url("pool_sessions.json"),
                headers={"Authorization": f"Bearer {LOG_TOKEN}",
                         "Accept": "application/vnd.github+json"})
            with urllib.request.urlopen(req, timeout=15) as r:
                sha = json.loads(r.read())["sha"]
            put(sha)
        except Exception as e:
            print(f"Pool session save failed: {e}")

async def _start_one_pool_client(token, index, sessions):
    key = _pool_session_key(token)
    saved = sessions.get(key)
    session = (StringSession(saved or None) if StringSession
               else f"{SESSION_FILE}_pool{index}")
    client = TelegramClient(session, int(API_ID), API_HASH,
                            **_tg_client_kwargs())
    for attempt in range(5):
        if _shutting_down:
            return None
        try:
            await client.start(bot_token=token)
            break
        except FloodWaitError as e:
            delay = floodwait_delay(e)
            print(f"Pool lane {index}: FloodWait "
                  f"{getattr(e, 'seconds', '?')}s; sleeping {delay:.0f}s")
            await asyncio.sleep(delay)
        except Exception as e:
            if type(e).__name__ in _FATAL_AUTH_ERRORS:
                print(f"Pool lane {index} auth failed: {e!r}",
                      file=sys.stderr)
                return None
            print(f"Pool lane {index} start attempt {attempt + 1} "
                  f"failed: {e!r}", file=sys.stderr)
            await asyncio.sleep(backoff_delay(attempt, base=2))
    else:
        print(f"Pool lane {index}: still failing, giving up "
              "(main lane unaffected)", file=sys.stderr)
        return None
    _pool_clients.append(client)
    print(f"Pool lane {index} connected "
          f"({len(_pool_clients)}/{len(EXTRA_BOT_TOKENS)} extra)")
    if StringSession:
        try:
            sessions[key] = client.session.save()
        except Exception:
            pass
    return client

async def start_pool():
    """Connect extra lanes in the background; never blocks the bot."""
    if not EXTRA_BOT_TOKENS:
        return []
    sessions = await asyncio.to_thread(_load_pool_sessions)
    results = await asyncio.gather(*(
        _start_one_pool_client(token, i + 1, sessions)
        for i, token in enumerate(EXTRA_BOT_TOKENS)),
        return_exceptions=True)
    await asyncio.to_thread(_save_pool_sessions, sessions)
    return [r for r in results if r is not None
            and not isinstance(r, Exception)]

# ------------------------------------------- Hot-file metadata cache
# Resolved messages (media + file_reference) for recently used
# files, bounded LRU + TTL. Video players fire many Range requests
# per play; each one used to pay a get_messages round trip before
# the first byte. Now only the first (or a TTL-expired) request
# resolves, concurrent resolves of the same file share one
# in-flight task (single-flight), and a failure on a cached entry
# (stale file_reference) evicts it and retries once with a fresh
# resolve. In-memory only: never written to the permanent log.
_meta_cache = OrderedDict()       # (chat_id, message_id) -> (ts, msg)
_meta_cache_lock = threading.Lock()
_meta_cache_stats = {"hits": 0, "misses": 0, "evictions": 0,
                     "prefetches": 0}
_meta_inflight = {}               # key -> Task resolving the message

def _meta_key(meta):
    return (meta.get("chat_id"), meta.get("message_id"))

def _meta_cache_enabled():
    return META_CACHE_MAX > 0 and META_CACHE_TTL > 0

def meta_cache_get(meta, now=None, count=True):
    if not _meta_cache_enabled():
        return None
    key = _meta_key(meta)
    now = time.time() if now is None else now
    with _meta_cache_lock:
        entry = _meta_cache.get(key)
        if entry is None or now - entry[0] >= META_CACHE_TTL:
            if entry is not None:
                _meta_cache.pop(key, None)  # expired
            if count:
                _meta_cache_stats["misses"] += 1
            return None
        _meta_cache.move_to_end(key)  # LRU: hot files stay resident
        if count:
            _meta_cache_stats["hits"] += 1
        return entry[1]

def meta_cache_put(meta, message, now=None):
    if not _meta_cache_enabled() or message is None \
            or not getattr(message, "media", None):
        return False
    key = _meta_key(meta)
    if key[0] is None or key[1] is None:
        return False
    with _meta_cache_lock:
        _meta_cache[key] = (time.time() if now is None else now, message)
        _meta_cache.move_to_end(key)
        while len(_meta_cache) > META_CACHE_MAX:
            _meta_cache.popitem(last=False)  # evict least-recently-used
            _meta_cache_stats["evictions"] += 1
    return True

def meta_cache_invalidate(meta):
    with _meta_cache_lock:
        return _meta_cache.pop(_meta_key(meta), None) is not None

def meta_cache_status():
    with _meta_cache_lock:
        return {"size": len(_meta_cache), "max": META_CACHE_MAX,
                "ttl": META_CACHE_TTL, **_meta_cache_stats}

def cache_message_from_event(meta, message):
    """Warm the cache from a message already in hand (link creation,
    channel post): zero extra round trips, first download is hot.
    Document media only — pool lanes need a document location, and
    photos resolve+cached on their first download instead."""
    if not META_PREFETCH:
        return False
    doc = getattr(message, "document", None) or getattr(
        getattr(message, "media", None), "document", None)
    if doc is None:
        return False
    return meta_cache_put(meta, message)

async def _resolve_message_fresh(meta):
    if _client is None:
        raise RuntimeError("Telegram not connected yet")
    try:
        message = await _client.get_messages(
            meta["chat_id"], ids=meta["message_id"])
    except FloodWaitError as e:
        if (getattr(e, "seconds", 0) or 0) > 60 or _shutting_down:
            raise
        print(f"Resolve FloodWait {e.seconds}s; sleeping + retry",
              file=sys.stderr, flush=True)
        await asyncio.sleep(floodwait_delay(e))
        message = await _client.get_messages(
            meta["chat_id"], ids=meta["message_id"])
    if not message or not getattr(message, "media", None):
        raise RuntimeError("message/media gone")
    meta_cache_put(meta, message)
    return message

async def resolve_message(meta, force=False):
    """(message, from_cache). Cache hit = no round trip; concurrent
    misses for the same file share one get_messages call."""
    if not force:
        cached = meta_cache_get(meta)
        if cached is not None:
            return cached, True
    key = _meta_key(meta)
    task = _meta_inflight.get(key)
    if task is None or task.done():
        task = asyncio.ensure_future(_resolve_message_fresh(meta))
        _meta_inflight[key] = task
        task.add_done_callback(
            lambda t, k=key: _meta_inflight.pop(k, None)
            if _meta_inflight.get(k) is t else None)
    try:
        return await asyncio.shield(task), False
    finally:
        if task.done() and _meta_inflight.get(key) is task:
            _meta_inflight.pop(key, None)

async def prefetch_message(meta):
    """Best-effort cache warm; failures stay silent (the real
    request surfaces the error) and never touch the logs/counts."""
    if not META_PREFETCH or not _meta_cache_enabled():
        return False
    if meta_cache_get(meta, count=False) is not None:
        return True
    with _meta_cache_lock:
        _meta_cache_stats["prefetches"] += 1
    try:
        await resolve_message(meta)
        return True
    except Exception:
        return False

def schedule_prefetch(meta):
    """Fire-and-forget prefetch from an HTTP handler thread (watch
    page / HEAD / playlist): the resolve overlaps the user reading
    the page or the player issuing its first Range request."""
    if not META_PREFETCH or _loop is None or _client is None:
        return False
    try:
        if not _loop.is_running():
            return False
    except Exception:
        return False
    if meta_cache_get(meta, count=False) is not None:
        return False
    try:
        asyncio.run_coroutine_threadsafe(prefetch_message(meta), _loop)
    except Exception:
        return False
    return True

def _stream_chunk_size(length=None):
    """MTProto request/chunk size for a read of `length` bytes
    (None = open-ended). Full-size for streams; scaled down to the
    smallest power of two covering small Range probes / ZIP
    metadata reads so a 64 KiB probe doesn't fetch 1 MiB."""
    size = stream_profile()[0]
    if length and length > 0:
        want = 16 * 1024
        while want < length and want < size:
            want *= 2
        size = min(size, want)
    return size

class _PoolUnsupported(RuntimeError):
    """Extra lane cannot serve this media (e.g. photo, no document
    location). Not a stale-cache or lane-health signal."""

async def open_download(meta, offset=0, client=None, length=None,
                        message=None):
    """Open iter_download on the chosen lane. The message resolves
    via the MAIN client (hot-file cache first, fresh file_reference
    on miss); extra lanes download by document location, the main
    lane uses message.media as always."""
    if message is None:
        message, _from_cache = await resolve_message(meta)
    lane = client or _client
    chunk = _stream_chunk_size(length)
    if lane is _client:
        return lane.iter_download(
            message.media, offset=offset, chunk_size=chunk,
            request_size=chunk)
    doc = getattr(message, "document", None) or getattr(
        message.media, "document", None)
    if doc is None or InputDocumentFileLocation is None:
        raise _PoolUnsupported("pool lane unsupported for this media")
    location = InputDocumentFileLocation(
        id=doc.id, access_hash=doc.access_hash,
        file_reference=doc.file_reference, thumb_size="")
    kwargs = {"offset": offset, "chunk_size": chunk,
              "request_size": chunk}
    if getattr(doc, "dc_id", None):
        kwargs["dc_id"] = doc.dc_id
    if meta.get("size"):
        kwargs["file_size"] = meta["size"]
    return lane.iter_download(location, **kwargs)

async def _open_first_chunk(meta, offset, length, candidate, message):
    ait = await open_download(meta, offset=offset, client=candidate,
                              length=length, message=message)
    try:
        # Fail fast: headers are held until the first chunk, so an
        # unbounded wait here is a silent hang for the client
        # (observed: 0 bytes/no first byte in 30s, /health fine).
        first = await asyncio.wait_for(
            ait.__anext__(), timeout=DL_FIRST_BYTE_TIMEOUT)
    except StopAsyncIteration:
        first = b""
    except BaseException:
        try:
            await ait.aclose()
        except Exception:
            pass
        raise
    return ait, first

async def open_download_pooled(meta, offset=0, length=None):
    """Open a download on the round-robin lane and pull the first
    chunk; if an extra lane fails before the first byte, bench it
    and fall back to the main bot. A failure on a cached message
    (stale file_reference) evicts it and retries once fresh on the
    same lane before any benching/fallback. Returns
    (iterator, first, lane)."""
    message, from_cache = await asyncio.wait_for(
        resolve_message(meta), timeout=DL_FIRST_BYTE_TIMEOUT)
    lane = pool_pick()
    lanes = [lane] if lane is None or lane is _client else [lane, _client]
    last_error = None
    for candidate in lanes:
        try:
            ait, first = await _open_first_chunk(
                meta, offset, length, candidate, message)
            pool_mark_ok(candidate)
            _lane_acquire(candidate)
            return _lane_tracked(ait, candidate), first, candidate
        except FloodWaitError as e:
            last_error = e
            if (getattr(e, "seconds", 0) or 0) <= 10 \
                    and not _shutting_down:
                # Short flood wait: sleep it out, retry same lane
                # once instead of failing the download outright.
                print(f"Download FloodWait {e.seconds}s; "
                      "sleeping + retry", file=sys.stderr, flush=True)
                await asyncio.sleep(floodwait_delay(e))
                try:
                    ait, first = await _open_first_chunk(
                        meta, offset, length, candidate, message)
                    pool_mark_ok(candidate)
                    _lane_acquire(candidate)
                    return (_lane_tracked(ait, candidate), first,
                            candidate)
                except Exception as retry_error:
                    last_error = retry_error
            pool_mark_fail(candidate)
            if candidate is not _client:
                print(f"Pool lane FloodWait, falling back to main: "
                      f"{last_error!r}", file=sys.stderr)
        except Exception as e:
            last_error = e
            if from_cache and not isinstance(e, _PoolUnsupported):
                # Possibly a stale file_reference: evict, resolve
                # fresh, retry this lane once before giving up on it.
                meta_cache_invalidate(meta)
                try:
                    message, from_cache = await resolve_message(
                        meta, force=True)
                    ait, first = await _open_first_chunk(
                        meta, offset, length, candidate, message)
                    pool_mark_ok(candidate)
                    _lane_acquire(candidate)
                    return (_lane_tracked(ait, candidate), first,
                            candidate)
                except Exception as fresh_error:
                    last_error = fresh_error
            pool_mark_fail(candidate)
            if candidate is not _client:
                print(f"Pool lane failed, falling back to main: "
                      f"{last_error!r}", file=sys.stderr)
    raise last_error or RuntimeError("no download lane available")

def _parallel_width():
    """Concurrent MTProto segments by load: wide when quiet (speed),
    1 when slammed (1000-user survival, no queue)."""
    active = _dl_gate.active if "_dl_gate" in globals() else 0
    if active <= 8:
        return DL_PARALLEL_SEGMENTS
    if active <= 32:
        return min(4, DL_PARALLEL_SEGMENTS)
    if active <= 109:
        return min(2, DL_PARALLEL_SEGMENTS)
    return 1


async def _fetch_segment(meta, message, offset, length):
    ait = await open_download(meta, offset=offset, length=length,
                              message=message)
    out = bytearray()
    try:
        async for chunk in ait:
            out += chunk[:length - len(out)]
            if len(out) >= length:
                break
    finally:
        try:
            await ait.aclose()
        except Exception:
            pass
    if len(out) < length:
        raise IOError("short segment from Telegram")
    return bytes(out)


async def parallel_chunks(meta, start, length):
    """Yield [start, start+length) fetching 2 MiB segments in
    parallel (pipelined getFile beats the ~0.4 MB/s single-stream
    latency cap), delivered strictly in order. Bounded memory:
    width x 2 MiB. Raises before first byte on resolve failure so
    the caller can fall back to the pooled serial path."""
    width = _parallel_width()
    seg = 2 * 1024 * 1024
    message, _c = await asyncio.wait_for(
        resolve_message(meta), timeout=DL_FIRST_BYTE_TIMEOUT)
    offsets = list(range(start, start + length, seg))
    tasks = {}
    idx = 0
    try:
        while idx < len(offsets):
            while len(tasks) < width and idx + len(tasks) < len(offsets):
                j = idx + len(tasks)
                off = offsets[j]
                tasks[j] = asyncio.ensure_future(_fetch_segment(
                    meta, message, off,
                    min(seg, start + length - off)))
            data = await tasks.pop(idx)
            idx += 1
            yield data
    finally:
        for t in tasks.values():
            t.cancel()


async def read_range(meta, offset, length):
    """Read exactly [offset, offset+length) of a Telegram file via
    MTProto Range reads on the main client (small metadata reads:
    ZIP tail / central directory / local header). No full download.
    Chunk size scales to the read; a stale cached message retries
    once with a fresh resolve."""
    if length <= 0:
        return b""
    for attempt in (0, 1):
        message, from_cache = await resolve_message(
            meta, force=attempt > 0)
        try:
            ait = await open_download(meta, offset=offset,
                                      client=_client, length=length,
                                      message=message)
            out = bytearray()
            try:
                async for chunk in ait:
                    out += chunk[:length - len(out)]
                    if len(out) >= length:
                        break
            finally:
                try:
                    await ait.aclose()
                except Exception:
                    pass
            return bytes(out)
        except Exception:
            if from_cache and attempt == 0:
                meta_cache_invalidate(meta)
                continue
            raise

# ------------------------------------------- Inner-ZIP preview
# For .zip files: read ONLY the tail (End Of Central Directory) +
# central directory via Range reads, list entries in chat
# (paginated/searchable), and stream a single inner file on tap via
# a signed /z/ (download) or /zs/ (stream) link: Range-read the
# entry's compressed bytes from Telegram and inflate on the fly.
# Stored (0) and deflated (8) entries only; anything else gets a
# graceful "use the Unzip bot" message. Zero storage, like /d/.
ZIP_TAIL_BYTES = 256 * 1024       # EOCD + max comment + zip64 locator
ZIP_MAX_ENTRIES = 5000            # listing cap (truncation noted)
ZIP_MAX_CD_BYTES = 16 * 1024 * 1024
ZIP_MAX_ENTRY_BYTES = 2 * 1024 ** 3
ZIP_MAX_RATIO = 1000              # zip-bomb guard (large entries)
ZIP_PAGE_SIZE = 8
ZIP_CACHE_TTL = _env_int("ZIP_CACHE_TTL", 3600, 0, 86400)
ZIP_CACHE_MAX = _env_int("ZIP_CACHE_MAX", 50, 0, 1000)
_zip_cache = OrderedDict()        # (chat,msg) -> {ts,size,entries,trunc}
_zip_inflight = {}                # key -> Task fetching the directory
_zip_search_awaiting = {}         # user_id -> (chat_id, message_id, exp)
_zip_queries = {}                 # (user_id, chat_id, message_id) -> query

class ZipPreviewError(Exception):
    """User-presentable ZIP preview failure."""

class _Zip64Needed(Exception):
    def __init__(self, offset):
        self.offset = offset

def zip_parse_eocd(tail, file_size):
    """(entries, cd_size, cd_offset) from the file tail.
    Raises _Zip64Needed(offset) when the real values live in the
    ZIP64 end record, ZipPreviewError when this isn't a ZIP."""
    # The real EOCD ends exactly at EOF (22 + comment length); a
    # signature inside the archive comment must not be mistaken for it.
    pos = -1
    search_end = len(tail)
    while True:
        cand = tail.rfind(b"PK\x05\x06", 0, search_end)
        if cand < 0 or cand + 22 > len(tail):
            break
        comment_len = struct.unpack_from("<H", tail, cand + 20)[0]
        if cand + 22 + comment_len == len(tail):
            pos = cand
            break
        search_end = cand
    if pos < 0:
        raise ZipPreviewError(
            "Couldn't read this ZIP's directory — it may be corrupt "
            f"or not a real ZIP. Try @{UNZIP_BOT_USERNAME} instead.")
    (_sig, _disk, _cd_disk, _entries_disk, entries,
     cd_size, cd_offset, _comment) = struct.unpack_from(
        "<IHHHHIIH", tail, pos)
    if _disk or _cd_disk:
        raise ZipPreviewError("Multi-disk ZIPs aren't supported.")
    if entries == 0xFFFF or cd_size == 0xFFFFFFFF \
            or cd_offset == 0xFFFFFFFF:
        loc = pos - 20
        if loc < 0 or tail[loc:loc + 4] != b"PK\x06\x07":
            raise ZipPreviewError("ZIP64 directory locator missing.")
        offset64 = struct.unpack_from("<Q", tail, loc + 8)[0]
        raise _Zip64Needed(offset64)
    if cd_offset + cd_size > file_size:
        raise ZipPreviewError("ZIP directory points outside the file.")
    return entries, cd_size, cd_offset

def zip_parse_eocd64(data, file_size=None):
    if len(data) < 56 or data[:4] != b"PK\x06\x06":
        raise ZipPreviewError("ZIP64 end record unreadable.")
    fields = struct.unpack_from("<IQHHIIQQQQ", data, 0)
    # sig, size, ver_made, ver_need, disk, cd_disk, entries_disk,
    # entries, cd_size, cd_offset
    if fields[4] or fields[5]:
        raise ZipPreviewError("Multi-disk ZIPs aren't supported.")
    if file_size is not None and fields[9] + fields[8] > file_size:
        raise ZipPreviewError("ZIP directory points outside the file.")
    return fields[7], fields[8], fields[9]

def zip_parse_central_directory(data, max_entries=ZIP_MAX_ENTRIES):
    """Parse central-directory bytes -> (entries, truncated).
    Entry: {name,size,comp,method,offset,crc,flags,dir}."""
    entries, pos, truncated = [], 0, False
    while pos + 46 <= len(data):
        if data[pos:pos + 4] != b"PK\x01\x02":
            if not entries:
                raise ZipPreviewError("ZIP directory is corrupt.")
            break
        (_sig, _ver_made, _ver_need, flags, method, _mtime, _mdate,
         crc, comp, size, name_len, extra_len, comment_len,
         _disk, _iattr, _eattr, offset) = struct.unpack_from(
            "<IHHHHHHIIIHHHHHII", data, pos)
        name_start = pos + 46
        name_end = name_start + name_len
        extra_end = name_end + extra_len
        if extra_end + comment_len > len(data):
            raise ZipPreviewError("ZIP directory is truncated.")
        name_bytes = data[name_start:name_end]
        encoding = "utf-8" if flags & 0x800 else "cp437"
        name = name_bytes.decode(encoding, "replace")
        # ZIP64 extra field (0x0001): 8-byte values, in order, for
        # each of size/comp/offset that was stored as 0xFFFFFFFF.
        extra = data[name_end:extra_end]
        epos = 0
        while epos + 4 <= len(extra):
            hid, hsize = struct.unpack_from("<HH", extra, epos)
            body = extra[epos + 4:epos + 4 + hsize]
            if hid == 0x0001:
                values = [struct.unpack_from("<Q", body, i)[0]
                          for i in range(0, len(body) - 7, 8)]
                for field in ("size", "comp", "offset"):
                    current = {"size": size, "comp": comp,
                               "offset": offset}[field]
                    if current == 0xFFFFFFFF and values:
                        value = values.pop(0)
                        if field == "size":
                            size = value
                        elif field == "comp":
                            comp = value
                        else:
                            offset = value
            epos += 4 + hsize
        entries.append({"name": name, "size": size, "comp": comp,
                        "method": method, "offset": offset, "crc": crc,
                        "flags": flags, "dir": name.endswith("/")})
        pos = extra_end + comment_len
        if len(entries) >= max_entries:
            truncated = pos < len(data)
            break
    return entries, truncated

def zip_entry_supported(entry):
    """(ok, reason) — stored/deflated, unencrypted, sane sizes only."""
    if entry.get("dir"):
        return False, "That's a folder inside the ZIP."
    if entry.get("flags", 0) & 0x1:
        return False, ("🔐 This entry is password-encrypted — preview "
                       f"can't open it. Use @{UNZIP_BOT_USERNAME}.")
    if entry.get("method") not in (0, 8):
        return False, (f"Compression method {entry.get('method')} "
                       "isn't supported by preview (stored/deflate "
                       f"only). Use @{UNZIP_BOT_USERNAME} to extract it.")
    if (entry.get("size") or 0) < 0 or (entry.get("comp") or 0) < 0 \
            or (entry.get("offset") or 0) < 0:
        return False, "That inner file's directory entry is invalid."
    if (entry.get("size") or 0) > ZIP_MAX_ENTRY_BYTES:
        return False, "That inner file is over the 2 GB preview limit."
    comp, size = entry.get("comp") or 0, entry.get("size") or 0
    if comp > 0 and size > 64 * 1024 * 1024 \
            and size / comp > ZIP_MAX_RATIO:
        return False, ("⚠️ Suspicious compression ratio "
                       f"({size // comp}:1) — blocked as a possible "
                       "zip bomb.")
    return True, ""

async def zip_fetch_entries(meta, force=False):
    """Entries for a .zip meta, reading only tail + central
    directory from Telegram. Bounded LRU cache (ZIP_CACHE_MAX /
    ZIP_CACHE_TTL); concurrent previews of the same ZIP share one
    in-flight fetch instead of re-reading the directory."""
    key = (str(meta.get("chat_id")), str(meta.get("message_id")))
    size = meta.get("size") or 0
    if not force and ZIP_CACHE_MAX > 0 and ZIP_CACHE_TTL > 0:
        cached = _zip_cache.get(key)
        if cached and cached["size"] == size \
                and time.time() - cached["ts"] < ZIP_CACHE_TTL:
            _zip_cache.move_to_end(key)
            return cached["entries"], cached["truncated"]
    if force:
        return await _zip_fetch_entries_fresh(meta, key, size)
    task = _zip_inflight.get(key)
    if task is None or task.done():
        task = asyncio.ensure_future(
            _zip_fetch_entries_fresh(meta, key, size))
        _zip_inflight[key] = task
        task.add_done_callback(
            lambda t, k=key: _zip_inflight.pop(k, None)
            if _zip_inflight.get(k) is t else None)
    try:
        return await asyncio.shield(task)
    finally:
        if task.done() and _zip_inflight.get(key) is task:
            _zip_inflight.pop(key, None)

async def _zip_fetch_entries_fresh(meta, key, size):
    if size < 22:
        raise ZipPreviewError("That file is too small to be a ZIP.")
    tail_len = min(size, ZIP_TAIL_BYTES)
    tail = await read_range(meta, size - tail_len, tail_len)
    try:
        count, cd_size, cd_offset = zip_parse_eocd(tail, size)
    except _Zip64Needed as needed:
        if needed.offset < 0 or needed.offset + 56 > size:
            raise ZipPreviewError("ZIP64 directory points outside "
                                  "the file.")
        record = await read_range(meta, needed.offset, 56)
        count, cd_size, cd_offset = zip_parse_eocd64(record, size)
    if cd_offset < 0 or cd_size < 0 or cd_offset + cd_size > size:
        raise ZipPreviewError("ZIP directory points outside the file.")
    if cd_size > ZIP_MAX_CD_BYTES:
        raise ZipPreviewError(
            "This ZIP has too many entries to preview "
            f"(directory over {human_size(ZIP_MAX_CD_BYTES)}). "
            f"Use @{UNZIP_BOT_USERNAME}.")
    cd = await read_range(meta, cd_offset, cd_size) if cd_size else b""
    entries, truncated = zip_parse_central_directory(cd)
    if count > len(entries):
        truncated = True
    if ZIP_CACHE_MAX > 0 and ZIP_CACHE_TTL > 0:
        _zip_cache[key] = {"ts": time.time(), "size": size,
                           "entries": entries, "truncated": truncated}
        _zip_cache.move_to_end(key)
        while len(_zip_cache) > ZIP_CACHE_MAX:
            _zip_cache.popitem(last=False)  # evict least-recently-used
    return entries, truncated

def zip_inner_meta(meta, entry, index):
    """Stateless signed-link payload for one inner file: everything
    the /z/ handler needs to Range-read + inflate it, no cache."""
    name = safe_filename(entry["name"].rstrip("/"))
    inner = {"chat_id": meta.get("chat_id"),
             "message_id": meta.get("message_id"),
             "name": name, "size": entry["size"],
             "mime": mimetypes.guess_type(name)[0],
             "zip_name": meta.get("name"), "zip_size": meta.get("size"),
             "entry_name": entry["name"], "entry_index": index,
             "z_off": entry["offset"], "z_comp": entry["comp"],
             "z_method": entry["method"], "z_crc": entry["crc"],
             "z_flags": entry["flags"]}
    # A password/expiry variant of the parent link must protect
    # its inner files too — never mint an unprotected inner link
    # out of a protected parent.
    for key in ("pw_salt", "pw_hash", "exp"):
        if meta.get(key):
            inner[key] = meta[key]
    return inner

def zip_inner_link(meta, entry, index, stream=False):
    payload = base64.urlsafe_b64encode(json.dumps(
        zip_inner_meta(meta, entry, index),
        separators=(",", ":")).encode()).decode().rstrip("=")
    prefix = "/zs/" if stream else "/z/"
    return f"{PUBLIC_BASE_URL}{prefix}{sign('z:' + payload)}/{payload}"

async def zip_entry_data_offset(meta, inner):
    """Local-header offset -> compressed-data start, verifying the
    local name still matches the signed entry."""
    if not isinstance(inner.get("z_off"), int) or inner["z_off"] < 0:
        raise ZipPreviewError("Inner file header unreadable.")
    buf = await read_range(meta, inner["z_off"], 8192)
    if len(buf) < 30 or buf[:4] != b"PK\x03\x04":
        raise ZipPreviewError("Inner file header unreadable.")
    name_len, extra_len = struct.unpack_from("<HH", buf, 26)
    if name_len > 8192:
        raise ZipPreviewError("Inner file name is unreasonably long.")
    # Always verify the local name (a long name must not skip this):
    # fetch the name bytes specifically when they exceed the first read.
    name_bytes = buf[30:30 + name_len]
    if len(name_bytes) < name_len:
        name_bytes = await read_range(meta, inner["z_off"] + 30, name_len)
    if len(name_bytes) != name_len:
        raise ZipPreviewError("Inner file header unreadable.")
    flags = struct.unpack_from("<H", buf, 6)[0]
    encoding = "utf-8" if flags & 0x800 else "cp437"
    if name_bytes.decode(encoding, "replace") != inner.get("entry_name"):
        raise ZipPreviewError("ZIP contents changed; re-preview.")
    data_offset = inner["z_off"] + 30 + name_len + extra_len
    zip_size = inner.get("zip_size")
    if isinstance(zip_size, int) and data_offset > zip_size:
        raise ZipPreviewError("Inner file points outside the ZIP.")
    return data_offset

async def zip_inner_chunks(meta, inner, start=0):
    """Yield the inner file's bytes from `start`. Stored entries
    Range-read directly; deflated entries inflate on the fly
    (Range = decompress-and-skip, so seeking works but the server
    inflates from the beginning). CRC + size verified at the end."""
    entry = {"name": inner.get("entry_name", ""), "size": inner["size"],
             "comp": inner["z_comp"], "method": inner["z_method"],
             "flags": inner.get("z_flags", 0), "dir": False}
    ok, reason = zip_entry_supported(entry)
    if not ok:
        raise ZipPreviewError(reason)
    data_offset = await zip_entry_data_offset(meta, inner)
    size, comp = inner["size"], inner["z_comp"]
    crc = 0
    produced = 0

    async def compressed_pieces():
        # Compressed bytes only, via the streaming pool.
        offset = data_offset + (start if inner["z_method"] == 0 else 0)
        remaining = (comp - start) if inner["z_method"] == 0 else comp
        ait, first, _lane = await open_download_pooled(
            meta, offset=offset, length=remaining)
        chunk = first
        try:
            while remaining > 0 and chunk:
                piece = chunk[:remaining]
                remaining -= len(piece)
                yield piece
                if remaining <= 0:
                    break
                try:
                    chunk = await ait.__anext__()
                except StopAsyncIteration:
                    break
        finally:
            try:
                await ait.aclose()
            except Exception:
                pass

    if inner["z_method"] == 0:  # stored: bytes are already final
        async for piece in compressed_pieces():
            crc = zlib.crc32(piece, crc)
            produced += len(piece)
            if produced > size - start:
                raise ZipPreviewError("Inner file larger than declared.")
            yield piece
        if produced != size - start:
            raise ZipPreviewError(
                f"Inner file truncated ({produced}/{size - start} bytes).")
        # CRC covers the whole entry; a Range slice can't verify it.
        if start == 0 and produced == size \
                and (crc & 0xFFFFFFFF) != inner.get("z_crc"):
            raise ZipPreviewError("Inner file CRC mismatch.")
        return
    decompressor = zlib.decompressobj(-15)  # raw deflate
    skip = start
    carry = b""  # unconsumed input retained across pieces, never dropped
    async for piece in compressed_pieces():
        pending = carry + piece
        carry = b""
        while pending:
            out = decompressor.decompress(pending, STREAM_CHUNK_BYTES)
            pending = decompressor.unconsumed_tail
            if not out:
                if len(pending) > 1024 * 1024:
                    raise ZipPreviewError("Inner file stream is corrupt.")
                carry = pending
                break
            crc = zlib.crc32(out, crc)
            produced += len(out)
            if produced > size or produced > ZIP_MAX_ENTRY_BYTES:
                raise ZipPreviewError(
                    "Inner file larger than declared (zip-bomb guard).")
            if skip >= len(out):
                skip -= len(out)
                continue
            if skip:
                out = out[skip:]
                skip = 0
            yield out
    tail = decompressor.flush(STREAM_CHUNK_BYTES)
    while tail:
        crc = zlib.crc32(tail, crc)
        produced += len(tail)
        if produced > size or produced > ZIP_MAX_ENTRY_BYTES:
            raise ZipPreviewError(
                "Inner file larger than declared (zip-bomb guard).")
        if skip >= len(tail):
            skip -= len(tail)
        elif skip:
            yield tail[skip:]
            skip = 0
        else:
            yield tail
        tail = decompressor.flush(STREAM_CHUNK_BYTES)
    if produced != size:
        raise ZipPreviewError(
            f"Inner file truncated ({produced}/{size} bytes).")
    if (crc & 0xFFFFFFFF) != inner.get("z_crc"):
        raise ZipPreviewError("Inner file CRC mismatch.")

def zip_preview_view(meta, entries, page=0, query="", truncated=False):
    """Paginated, searchable entry list. Buttons are the list."""
    cid, mid = meta.get("chat_id"), meta.get("message_id")
    if query:
        needle = query.lower()
        shown = [(i, e) for i, e in enumerate(entries)
                 if needle in e["name"].lower()]
    else:
        shown = list(enumerate(entries))
    pages = max(1, (len(shown) + ZIP_PAGE_SIZE - 1) // ZIP_PAGE_SIZE)
    page = min(max(0, page), pages - 1)
    total = sum(e["size"] for e in entries if not e["dir"])
    lines = [f"📦 **ZIP Preview — {md_escape(meta.get('name'))}**",
             SEP,
             f"🗂 {len(entries)} entries",
             f"📦 {human_size(total)} uncompressed"]
    if truncated:
        lines.append(f"⚠️ Showing first {len(entries)} entries only.")
    if query:
        lines.append(f"🔍 Filter: **{md_escape(query)}** "
                     f"({len(shown)} match(es))")
    if shown:
        lines += [SEP,
                  "👆 Tap a file below",
                  "⬇️ Get its own download / stream link"]
    else:
        lines.append("No entries match.")
    buttons = []
    for index, entry in shown[page * ZIP_PAGE_SIZE:
                              (page + 1) * ZIP_PAGE_SIZE]:
        if entry["dir"]:
            label = f"📁 {_short(entry['name'], 44)}"
        else:
            ok, _reason = zip_entry_supported(entry)
            icon = "📄" if ok else "🔒"
            label = (f"{icon} {_short(entry['name'], 38)} · "
                     f"{human_size(entry['size'])}")
        buttons.append([Button.inline(
            label, f"zip:e:{cid}:{mid}:{index}:{page}".encode())])
    nav = []
    if page > 0:
        nav.append(Button.inline(
            "⬅️ Prev", f"zip:p:{cid}:{mid}:{page - 1}".encode()))
    if pages > 1:
        nav.append(Button.inline(
            f"{page + 1}/{pages}", f"zip:p:{cid}:{mid}:{page}".encode()))
    if page < pages - 1:
        nav.append(Button.inline(
            "Next ➡️", f"zip:p:{cid}:{mid}:{page + 1}".encode()))
    if nav:
        buttons.append(nav)
    tools = [Button.inline("🔍 Search inside",
                           f"zip:s:{cid}:{mid}".encode())]
    if query:
        tools.append(Button.inline(
            "✖️ Clear filter", f"zip:x:{cid}:{mid}".encode()))
    buttons.append(tools)
    # Extract-everything cross-promo (catalog-driven), own row so
    # the preview-vs-extract choice is obvious at a glance.
    buttons.append([cross_promo_button(
        "unzip", "src_filelink_zip_preview",
        label="Extract all with Unzip")])
    buttons.append([Button.url("⬇️ Download whole ZIP",
                               direct_link(meta))])
    return "\n".join(lines), with_back(buttons)

def zip_entry_view(meta, entry, index, page=0):
    cid, mid = meta.get("chat_id"), meta.get("message_id")
    ok, reason = zip_entry_supported(entry)
    method = {0: "stored", 8: "deflate"}.get(
        entry["method"], f"method {entry['method']}")
    lines = [f"📄 **{md_escape(entry['name'])}**",
             SEP,
             f"📦 Size: {human_size(entry['size'])}",
             f"🗜 Compressed: {human_size(entry['comp'])} ({method})",
             f"🗂 Inside: {md_escape(meta.get('name'))}"]
    buttons = []
    if ok:
        lines += [SEP,
                  "⚡ Streams just this file out of the ZIP",
                  "🚫 No full download · no extraction wait"]
        buttons.append([
            Button.url("⬇️ Download",
                       zip_inner_link(meta, entry, index)),
            Button.url("▶️ Stream",
                       zip_inner_link(meta, entry, index, stream=True))])
        buttons.append([cross_promo_button(
            "unzip", "src_filelink_zip_entry",
            label="Extract all with Unzip")])
    else:
        lines.append(reason)
        buttons.append([cross_promo_button(
            "unzip", "src_filelink_zip_entry",
            label="Extract with Unzip")])
    buttons.append([Button.inline(
        "📦 Contents", f"zip:p:{cid}:{mid}:{page}".encode())])
    return "\n".join(lines), with_back(buttons)

def _client_ip(handler):
    if TRUST_PROXY_HEADERS:
        forwarded = handler.headers.get("X-Forwarded-For", "")
        first = forwarded.split(",")[0].strip()
        try:
            return str(ipaddress.ip_address(first))
        except ValueError:
            pass
    return handler.client_address[0] if handler.client_address else "?"

# Password-guess throttling: per (IP, link), failures only.
PW_MAX_ATTEMPTS = 10
PW_WINDOW = 600
_pw_attempts = {}
_pw_lock = threading.Lock()

def _pw_attempts_prune(now):
    """Bounded: drop expired entries; if still over the cap (many
    distinct attackers inside one window), evict oldest-inserted."""
    if len(_pw_attempts) > 10000:
        for key in [k for k, v in _pw_attempts.items()
                    if not v or now - v[-1] >= PW_WINDOW]:
            _pw_attempts.pop(key, None)
        while len(_pw_attempts) > 10000:
            _pw_attempts.pop(next(iter(_pw_attempts)), None)

def _pw_allowed(ip, sig, now=None):
    now = time.time() if now is None else now
    with _pw_lock:
        hits = [t for t in _pw_attempts.get((ip, sig), [])
                if now - t < PW_WINDOW]
        if hits:  # never create an entry for a clean (ip, sig)
            _pw_attempts[(ip, sig)] = hits
        else:
            _pw_attempts.pop((ip, sig), None)
        return len(hits) < PW_MAX_ATTEMPTS

def _pw_record_failure(ip, sig, now=None):
    now = time.time() if now is None else now
    with _pw_lock:
        _pw_attempts_prune(now)
        hits = [t for t in _pw_attempts.get((ip, sig), [])
                if now - t < PW_WINDOW]
        hits.append(now)
        _pw_attempts.pop((ip, sig), None)  # refresh eviction order
        _pw_attempts[(ip, sig)] = hits

def _pw_clear(ip, sig):
    with _pw_lock:
        _pw_attempts.pop((ip, sig), None)

def _pw_reserve_attempt(ip, sig, now=None):
    """Atomic check+record for one password guess. The attempt
    is recorded BEFORE verification under the same lock hold
    that checks the cap, so parallel guesses can never slip
    past PW_MAX_ATTEMPTS between a separate check and record.
    A correct guess clears the slate via _pw_clear; a wrong
    one simply leaves its reservation as the failure record."""
    now = time.time() if now is None else now
    with _pw_lock:
        _pw_attempts_prune(now)
        hits = [t for t in _pw_attempts.get((ip, sig), [])
                if now - t < PW_WINDOW]
        if len(hits) >= PW_MAX_ATTEMPTS:
            if hits:
                _pw_attempts[(ip, sig)] = hits
            return False
        hits.append(now)
        _pw_attempts.pop((ip, sig), None)  # refresh eviction order
        _pw_attempts[(ip, sig)] = hits
        return True

def _bounded_int(value, lo, hi):
    return (isinstance(value, int) and not isinstance(value, bool)
            and lo <= value <= hi)

def _valid_meta(meta):
    """Signed payloads are bot-generated, but validate shape and
    bounds anyway so a malformed payload can never crash a
    handler thread or name an impossible chat/message/size."""
    if not isinstance(meta, dict):
        return False
    if not _bounded_int(meta.get("chat_id"), -(2 ** 63 - 1),
                        2 ** 63 - 1) or meta.get("chat_id") == 0:
        return False
    if not _bounded_int(meta.get("message_id"), 1, 2 ** 63 - 1):
        return False
    size = meta.get("size")
    if size is not None and not _bounded_int(size, 0, 4 * 1024 ** 3):
        return False
    name = meta.get("name")
    if name is not None and (not isinstance(name, str)
                             or len(name) > 1024):
        return False
    mime = meta.get("mime")
    if mime is not None and (not isinstance(mime, str)
                             or len(mime) > 128):
        return False
    for key in ("pw_salt", "pw_hash"):
        value = meta.get(key)
        if value is not None and not (
                isinstance(value, str)
                and re.fullmatch(r"[0-9a-fA-F]{1,128}", value)):
            return False
    exp = meta.get("exp")
    if exp is not None and not (
            _bounded_int(exp, 0, 4102444800)  # ..2100-01-01
            or (isinstance(exp, float) and 0 <= exp <= 4102444800)):
        return False
    return True

def _valid_zip_inner(inner):
    """Bounds for a signed inner-ZIP payload (see _valid_meta)."""
    if not _valid_meta(inner):
        return False
    entry_name = inner.get("entry_name")
    if not isinstance(entry_name, str) \
            or not 1 <= len(entry_name) <= 4096:
        return False
    zip_name = inner.get("zip_name")
    if zip_name is not None and (not isinstance(zip_name, str)
                                 or len(zip_name) > 1024):
        return False
    if inner.get("zip_size") is not None and not _bounded_int(
            inner.get("zip_size"), 0, 4 * 1024 ** 3):
        return False
    return (_bounded_int(inner.get("size"), 0, ZIP_MAX_ENTRY_BYTES)
            and _bounded_int(inner.get("entry_index"), 0, 99999)
            and _bounded_int(inner.get("z_off"), 0, 4 * 1024 ** 3)
            and _bounded_int(inner.get("z_comp"), 0, 4 * 1024 ** 3)
            and inner.get("z_method") in (0, 8)
            and _bounded_int(inner.get("z_crc"), 0, 2 ** 32 - 1)
            and _bounded_int(inner.get("z_flags", 0), 0, 65535))

async def _prefetch_producer(ait, first, length, queue):
    """Pull chunks from Telegram ahead of the socket writer into a
    bounded queue, so MTProto fetch and client write overlap
    instead of alternating. Byte budget = the Range length, so a
    small closed Range never prefetches past its end. Owns `ait`
    and closes it exactly once, including on cancellation."""
    produced, chunk = 0, first
    try:
        while chunk and produced < length:
            await queue.put(chunk)
            produced += len(chunk)
            if produced >= length:
                break
            try:
                chunk = await ait.__anext__()
            except StopAsyncIteration:
                break
        await queue.put(None)  # clean EOF
    except asyncio.CancelledError:
        raise
    except Exception as e:
        await queue.put(e)  # surfaced to the writer in order
    finally:
        try:
            await ait.aclose()
        except Exception:
            pass

async def _start_prefetch(ait, first, length):
    queue = asyncio.Queue(maxsize=max(1, stream_profile()[1]))
    task = asyncio.ensure_future(
        _prefetch_producer(ait, first, length, queue))
    return queue, task

async def _finish_prefetch(task):
    if not task.done():
        task.cancel()
    try:
        await task
    except BaseException:
        pass

_HTML_CSP = ("default-src 'none'; style-src 'unsafe-inline'; "
             "media-src 'self'; img-src data:; base-uri 'none'; "
             "form-action 'self'")

_SIGNED_ROUTES = frozenset({"d", "s", "w", "p", "z", "zs"})
_PUBLIC_ROUTES = frozenset({"/", "/health", "/status", "/robots.txt",
                            "/sitemap.xml", "/miniapp"})

def _redacted_path(path):
    """Route prefix only, for server logs: a signed link's
    signature+payload (and any query string, which can carry
    Mini App initData) must never land in host logs, where
    anyone with log access could replay the link."""
    if not isinstance(path, str) or not path:
        return "/<redacted>"
    clean = path.split("?", 1)[0].split("#", 1)[0]
    if clean in _PUBLIC_ROUTES:
        return clean
    segment = clean.split("/")[1] if clean.startswith("/") else ""
    if segment in _SIGNED_ROUTES:
        return f"/{segment}/<redacted>"
    if re.fullmatch(r"[A-Za-z0-9._-]{1,32}", segment or ""):
        return f"/{segment}/<redacted>"
    return "/<redacted>"

class Handler(BaseHTTPRequestHandler):
    server_version = "AnonnFileLink"
    sys_version = ""
    # HTTP/1.1 persistent connections: browsers, video players and
    # the host proxy reuse one connection across Range requests
    # instead of paying TCP+TLS per chunk. Every response below
    # carries an exact Content-Length; anything truncated, errored
    # or over the per-connection cap closes cleanly instead.
    protocol_version = "HTTP/1.1" if HTTP_KEEPALIVE else "HTTP/1.0"
    # Idle/read timeout between requests (also the slow-loris
    # guard); streaming raises it to HTTP_STREAM_TIMEOUT and the
    # idle value is restored afterwards for keepalive reuse.
    timeout = HTTP_KEEPALIVE_TIMEOUT if HTTP_KEEPALIVE else 60

    def log_message(self, *args):
        # Stdlib access log stays OFF: its request line carries
        # the full signed path (signature + payload = the link).
        pass

    def setup(self):
        super().setup()
        self._requests_served = 0
        self._close_after = not HTTP_KEEPALIVE
        try:
            if HTTP_TCP_NODELAY:
                # Headers + first chunk must not wait on Nagle.
                self.connection.setsockopt(
                    socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            self.connection.setsockopt(
                socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            # Probe idle pooled connections (proxy/player) so dead
            # peers are reaped instead of holding a handler thread.
            for _opt, _val in (("TCP_KEEPIDLE", 60),
                               ("TCP_KEEPINTVL", 15),
                               ("TCP_KEEPCNT", 4)):
                if hasattr(socket, _opt):
                    self.connection.setsockopt(
                        socket.IPPROTO_TCP, getattr(socket, _opt), _val)
        except (OSError, AttributeError):
            pass

    def handle(self):
        # Mirrors BaseHTTPRequestHandler.handle: close_connection is
        # only set by parse_request inside handle_one_request.
        # Isolated: a broken connection/request closes this handler
        # thread only, never the server.
        try:
            self.close_connection = True
            self.handle_one_request()
            while not self.close_connection:
                if getattr(self, "_close_after", False):
                    self.close_connection = True
                    break
                self.handle_one_request()
        except (ConnectionError, TimeoutError, OSError):
            self.close_connection = True
        except Exception as e:
            _log_exc("http handle", e)
            self.close_connection = True

    def send_response(self, code, message=None):
        self._headers_sent = True
        super().send_response(code, message)

    def _dispatch(self, method):
        """Exception isolation per HTTP request: log, count, 500 if
        we still can, close the connection — server keeps serving."""
        self._headers_sent = False
        try:
            if method == "POST":
                self._handle_post()
            else:
                self._handle_get()
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            self._close_after = True
            self.close_connection = True
        except Exception as e:
            _log_exc(f"http {method} "
                     f"{_redacted_path(getattr(self, 'path', ''))}", e)
            _record_failure_safe("http")
            self._close_after = True
            self.close_connection = True
            if not getattr(self, "_headers_sent", False):
                try:
                    self.send_error(500, "Internal error")
                except Exception:
                    pass

    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        self._dispatch("POST")

    def send_error(self, code, message=None, explain=None):
        # Errors always close: the stdlib already sends
        # "Connection: close", so make the socket match the header.
        self._close_after = True
        self.close_connection = True
        super().send_error(code, message, explain)

    def _begin_request(self):
        """Per-request keepalive bookkeeping (GET/POST entry)."""
        # Handler instances now live across requests: per-request
        # state must reset, or a HEAD would suppress the body of
        # the next GET on the same connection.
        command = getattr(self, "command", None)
        if command is not None:
            self._head_only = command == "HEAD"
        self._requests_served = getattr(self, "_requests_served", 0) + 1
        self._close_after = (not HTTP_KEEPALIVE
                             or self._requests_served
                             >= HTTP_KEEPALIVE_MAX)
        # A body we never read would corrupt the next request on a
        # reused connection; GET/HEAD bodies are not expected here.
        try:
            if int(self.headers.get("Content-Length") or 0) > 0 \
                    and getattr(self, "command", "GET") in ("GET",
                                                            "HEAD"):
                self._close_after = True
        except (TypeError, ValueError):
            self._close_after = True

    def _connection_headers(self):
        if getattr(self, "_close_after", False) \
                or getattr(self, "close_connection", False) \
                or not HTTP_KEEPALIVE:
            self.send_header("Connection", "close")
        else:
            self.send_header("Connection", "keep-alive")
            self.send_header(
                "Keep-Alive",
                f"timeout={HTTP_KEEPALIVE_TIMEOUT}, "
                f"max={HTTP_KEEPALIVE_MAX}")

    def _send_html(self, body, status=200,
                   ctype="text/html; charset=utf-8", extra=None):
        if isinstance(body, str):
            body = body.encode()
        headers = {"Content-Type": ctype,
                   "Content-Length": str(len(body)),
                   "Cache-Control": "no-store",
                   "Referrer-Policy": "no-referrer",
                   "X-Content-Type-Options": "nosniff"}
        if ctype.startswith("text/html"):
            headers["Content-Security-Policy"] = _HTML_CSP
        headers.update(extra or {})  # caller wins, no duplicates
        self.send_response(status)
        for key, value in headers.items():
            self.send_header(key, value)
        self._connection_headers()
        self.end_headers()
        if getattr(self, "_head_only", False):
            return
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            self._close_after = True

    def _pw_cookie_ok(self, sig, payload):
        from http.cookies import SimpleCookie
        try:
            cookie = SimpleCookie(self.headers.get("Cookie", ""))
        except Exception:
            return False
        morsel = cookie.get(f"anonn_pw_{sig}")
        return bool(morsel) and _ct_equal(
            morsel.value, sign(f"pw:{payload}"))

    def do_HEAD(self):
        # Same routing/validation as GET; body writes are suppressed
        # and file streaming short-circuits to headers only.
        self._head_only = True
        self._dispatch("GET")

    def _handle_post(self):
        self._begin_request()
        parsed = urllib.parse.urlparse(self.path)
        if handle_miniapp(self, "POST", parsed):
            return
        parts = parsed.path.split("/")
        if len(parts) != 4 or parts[1] not in ("d", "s", "w",
                                               "z", "zs"):
            self.send_error(404, "Not found")
            return
        sig, payload = parts[2], urllib.parse.unquote(parts[3])
        # Inner-ZIP links are domain-separated ("z:") and carry
        # the parent's password/expiry; their unlock POST lands
        # here too, so a protected inner file can be opened.
        expected = sign("z:" + payload) if parts[1] in ("z", "zs") \
            else sign(payload)
        if len(payload) > 16384 or not _ct_equal(sig, expected):
            self.send_error(403, "Bad link signature")
            return
        try:
            meta = decode_link(payload)
        except Exception:
            self.send_error(404, "Unknown file")
            return
        valid = _valid_zip_inner(meta) if parts[1] in ("z", "zs") \
            else _valid_meta(meta)
        if not valid or not meta.get("pw_hash"):
            self.send_error(404, "Unknown file")
            return
        if is_revoked(meta) or is_expired(meta):
            self.send_error(410, "This link is no longer available")
            return
        ip = _client_ip(self)
        try:
            # Clamp both ways: a negative length would make
            # rfile.read(-n) read until EOF (hang + unbounded).
            declared = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            declared = 0
        if declared > 4096:
            self._close_after = True  # unread remainder: no reuse
        length = max(0, min(declared, 4096))
        form = urllib.parse.parse_qs(
            self.rfile.read(length).decode("utf-8", "ignore"))
        password = (form.get("password") or [""])[0]
        # Atomic check+record: parallel guesses share one cap.
        if not _pw_reserve_attempt(ip, sig):
            self._send_html(
                "Too many password attempts. Try again later.",
                status=429, ctype="text/plain; charset=utf-8",
                extra={"Retry-After": str(PW_WINDOW)})
            return
        if not verify_password(meta, password):
            # Reservation already recorded this failure.
            self._send_html(password_page(
                meta.get("name"), "Wrong password, try again."),
                status=401)
            return
        _pw_clear(ip, sig)
        secure = "; Secure" if PUBLIC_BASE_URL.startswith("https://") \
            else ""
        self.send_response(303)
        self.send_header(
            "Set-Cookie",
            f"anonn_pw_{sig}={sign(f'pw:{payload}')}; Path=/; "
            f"HttpOnly; SameSite=Lax; Max-Age=86400{secure}")
        self.send_header("Location", parsed.path)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Length", "0")
        self._connection_headers()
        self.end_headers()

    def _handle_get(self):
        self._begin_request()
        parsed = urllib.parse.urlparse(self.path)
        if handle_miniapp(self, "GET", parsed):
            return
        if parsed.path == "/":
            self._send_html(landing_page(), extra={
                "Cache-Control": "public, max-age=3600"})
            return
        if parsed.path == "/robots.txt":
            self._send_html(robots_txt(),
                            ctype="text/plain; charset=utf-8",
                            extra={"Cache-Control":
                                   "public, max-age=3600"})
            return
        if parsed.path == "/sitemap.xml":
            self._send_html(sitemap_xml(),
                            ctype="application/xml; charset=utf-8",
                            extra={"Cache-Control":
                                   "public, max-age=3600"})
            return
        if parsed.path == "/status":
            ok, detail = health_status()
            _send_json(self, 200 if ok else 503, detail)
            return
        if parsed.path == "/health":
            # Accurate: Telegram connected AND loop heartbeat fresh
            # AND not shutting down — not merely "HTTP is up".
            ok, detail = health_status()
            body = b"Anonn File Link is running." if ok else (
                "Telegram not connected yet. ("
                + "; ".join(detail["reasons"]) + ")").encode()
            self._send_html(body, status=200 if ok else 503,
                            ctype="text/plain; charset=utf-8")
            return
        parts = parsed.path.split("/")
        if parts[1:2] == ["p"] and len(parts) in (4, 5):
            # /p/<sig>/<payload>[/playlist.m3u] or ?format=m3u
            sig, payload = parts[2], urllib.parse.unquote(parts[3])
            if len(payload) > 16384 \
                    or not _ct_equal(sig, sign("p:" + payload)):
                self.send_error(403, "Bad link signature")
                return
            try:
                items = playlist_decode(payload)
            except Exception:
                self.send_error(404, "Unknown playlist")
                return
            want_m3u = (len(parts) == 5
                        and parts[4] == "playlist.m3u") or \
                urllib.parse.parse_qs(parsed.query).get(
                    "format", [""])[0] == "m3u"
            if len(parts) == 5 and parts[4] != "playlist.m3u":
                self.send_error(404, "Not found")
                return
            _warmed = 0
            for _item in items:
                if _warmed >= 3:
                    break
                if _playlist_state(_item) == "ok":
                    # Warm the first few: players advance through
                    # the list, and each resolve is single-flight.
                    if schedule_prefetch(_item):
                        _warmed += 1
                    elif meta_cache_get(_item, count=False) is not None:
                        _warmed += 1
            if want_m3u:
                self._send_html(
                    playlist_m3u(items),
                    ctype="audio/x-mpegurl; charset=utf-8",
                    extra={"Content-Disposition":
                           'attachment; filename="anonn-playlist.m3u"'})
            else:
                self._send_html(playlist_page(items))
            return
        if len(parts) == 4 and parts[1] in ("z", "zs"):
            # /z/<sig>/<payload> inner-ZIP download, /zs/ stream.
            # Signature is domain-separated ("z:") like playlists.
            sig, payload = parts[2], urllib.parse.unquote(parts[3])
            if len(payload) > 16384 \
                    or not _ct_equal(sig, sign("z:" + payload)):
                self.send_error(403, "Bad link signature")
                return
            try:
                inner = decode_link(payload)
                parent = {"chat_id": inner["chat_id"],
                          "message_id": inner["message_id"],
                          "name": inner.get("zip_name"),
                          "size": inner.get("zip_size")}
            except Exception:
                self.send_error(404, "Unknown file")
                return
            if not _valid_zip_inner(inner) \
                    or not _valid_meta(parent):
                self.send_error(404, "Unknown file")
                return
            if is_revoked(parent):
                self.send_error(410, "This link was revoked by its owner")
                return
            # Parent password/expiry ride in the inner payload
            # and are enforced exactly like a /d/ link.
            if is_expired(inner):
                self.send_error(410, "This link has expired")
                return
            if inner.get("pw_hash") \
                    and not self._pw_cookie_ok(sig, payload):
                self._send_html(password_page(inner.get("name")),
                                status=401)
                return
            rng = self.headers.get("Range", "")
            if not getattr(self, "_head_only", False) and (
                    not rng or rng.startswith("bytes=0-")):
                record_hit(parent, "d" if parts[1] == "z" else "s")
            self.stream_file(parent, inline=(parts[1] == "zs"),
                             inner=inner)
            return
        if len(parts) == 4 and parts[1] in ("d", "s", "w"):
            sig, payload = parts[2], urllib.parse.unquote(parts[3])
            if len(payload) > 16384 \
                    or not _ct_equal(sig, sign(payload)):
                self.send_error(403, "Bad link signature")
                return
            try:
                meta = decode_link(payload)
            except Exception:
                meta = STORE.get("files", {}).get(payload)  # old-style
            if not _valid_meta(meta):
                self.send_error(404, "Unknown file")
                return
            if is_revoked(meta):
                self.send_error(410, "This link was revoked by its owner")
                return
            if is_expired(meta):
                self.send_error(410, "This link has expired")
                return
            if meta.get("pw_hash") and not self._pw_cookie_ok(sig, payload):
                self._send_html(password_page(meta.get("name")),
                                status=401)
                return
            if parts[1] == "w":
                schedule_prefetch(meta)
                self._send_html(watch_page(meta, sig, payload))
                return
            # Count once per play/download, not per Range chunk.
            rng = self.headers.get("Range", "")
            if not getattr(self, "_head_only", False) and (
                    not rng or rng.startswith("bytes=0-")):
                record_hit(meta, parts[1])
            self.stream_file(meta, inline=(parts[1] == "s"))
            return
        self.send_error(404, "Not found")

    def _send_busy(self, retry_after=10):
        body = b"Server busy, try again shortly"
        self.send_response(503)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Retry-After", str(int(retry_after)))
        self._connection_headers()
        self.end_headers()
        if not getattr(self, "_head_only", False):
            try:
                self.wfile.write(body)
            except Exception:
                pass

    def stream_file(self, meta, inline=False, inner=None):
        # No queue, no load rejection: every download starts now.
        # Only a shutting-down process refuses (restart in flight);
        # overload is handled by warning + tiny adaptive buffers,
        # and streaming is zero-storage so disk state never blocks.
        if _shutting_down:
            self.send_error(503, "Server restarting, try again shortly")
            return
        ip = _client_ip(self)
        user = meta.get("chat_id")
        global _inflight_http
        with _inflight_http_lock:
            _inflight_http += 1
        overloaded = _dl_gate.admit(ip, user)
        self._dl_overloaded = overloaded
        try:
            if inner is not None:
                self._stream_zip_inner(meta, inner, inline)
            else:
                self._stream_file(meta, inline)
        finally:
            try:
                self.connection.settimeout(self.timeout)
            except Exception:
                pass
            _dl_gate.release(ip, user, overloaded)
            with _inflight_http_lock:
                _inflight_http = max(0, _inflight_http - 1)

    @staticmethod
    def _file_etag(meta, inner=None):
        """Strong validator for an immutable Telegram message file
        (or one ZIP entry). Lets download managers use If-Range
        safely: a mismatched validator gets a full 200, never a
        slice of the wrong bytes appended to a partial file."""
        def _int(value):
            return value if isinstance(value, int) \
                and not isinstance(value, bool) else 0
        chat_id, message_id = meta.get("chat_id"), meta.get("message_id")
        if not isinstance(chat_id, int) or not isinstance(message_id, int):
            return None
        if inner is not None:
            return (f'"{chat_id}-{message_id}-z'
                    f'{_int(inner.get("entry_index"))}'
                    f'-{_int(inner.get("z_crc"))}'
                    f'-{_int(inner.get("size"))}"')
        return f'"{chat_id}-{message_id}-{_int(meta.get("size"))}"'

    def _honor_range(self, parsed, etag):
        """Apply If-Range: honor the Range only if the validator
        still matches; otherwise ignore it (full 200 response)."""
        if not parsed or parsed == "unsatisfiable" or not etag:
            return parsed
        if_range = self.headers.get("If-Range", "").strip()
        if not if_range:
            return parsed
        if if_range.startswith("W/"):
            if_range = if_range[2:].strip()
        return parsed if if_range == etag else None

    def _send_range_unsatisfiable(self, size):
        self.send_response(416)
        self.send_header("Content-Range", f"bytes */{size}")
        self.send_header("Content-Length", "0")
        self._connection_headers()
        self.end_headers()

    def _send_file_headers(self, name, mime, inline, start, end, size,
                           parsed, etag=None):
        # name/mime are sender-controlled: sanitize both so they can
        # never inject response headers or a traversal filename.
        name = safe_filename(name)
        self.send_response(206 if parsed else 200)
        self.send_header("Content-Type", safe_mime(mime))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "private, no-store")
        self.send_header("Referrer-Policy", "no-referrer")
        ascii_name = name.encode("ascii", "ignore").decode() or "file"
        self.send_header(
            "Content-Disposition",
            f'{"inline" if inline else "attachment"}; '
            f'filename="{ascii_name}"; '
            f"filename*=UTF-8''{urllib.parse.quote(name, safe='')}")
        self.send_header("Accept-Ranges", "bytes")
        if getattr(self, "_dl_overloaded", False):
            self.send_header("X-Anonn-Overloaded", "1")
            self.send_header("X-Anonn-Warning",
                             OVERLOAD_WARNING_HEADER)
        if etag:
            self.send_header("ETag", etag)
        if parsed:
            self.send_header("Content-Range",
                             f"bytes {start}-{end}/{size}")
        self.send_header("Content-Length", str(max(0, end - start + 1)))
        self._connection_headers()
        self.end_headers()

    def _write_chunks(self, ait, first, length, meta=None):
        """Write exactly `length` bytes, fetching ahead of the
        socket via the bounded prefetch pipeline (serial when
        STREAM_PREFETCH_CHUNKS=0). A truncated/errored body closes
        the connection: Content-Length was already promised, so
        keepalive reuse would corrupt the next response. Returns
        True only if the full length was written."""
        if stream_profile()[1] <= 0 or _loop is None:
            return self._write_chunks_serial(ait, first, length, meta)
        try:
            queue, task = asyncio.run_coroutine_threadsafe(
                _start_prefetch(ait, first, length), _loop).result(
                    timeout=10)
        except Exception:
            return self._write_chunks_serial(ait, first, length, meta)
        remaining, complete = length, length <= 0
        try:
            while remaining > 0:
                item = asyncio.run_coroutine_threadsafe(
                    queue.get(), _loop).result(
                        timeout=STREAM_READ_TIMEOUT)
                if item is None:
                    break  # EOF before length: truncated
                if isinstance(item, BaseException):
                    print(f"Stream error mid-download: {item!r}",
                          file=sys.stderr)
                    if meta is not None:
                        meta_cache_invalidate(meta)
                    break
                piece = item[:remaining]
                try:
                    self.wfile.write(piece)
                except (BrokenPipeError, ConnectionResetError,
                        TimeoutError):
                    self._close_after = True
                    return False
                remaining -= len(piece)
            complete = remaining <= 0
            if not complete and meta is not None:
                meta_cache_invalidate(meta)  # stale/gone: re-resolve
            return complete
        except Exception as e:
            print(f"Stream error mid-download: {e!r}", file=sys.stderr)
            if meta is not None:
                meta_cache_invalidate(meta)
            return False
        finally:
            if not complete:
                self._close_after = True
            try:
                asyncio.run_coroutine_threadsafe(
                    _finish_prefetch(task), _loop).result(timeout=10)
            except Exception:
                pass

    def _write_chunks_serial(self, ait, first, length, meta=None):
        remaining, chunk, complete = length, first, length <= 0
        try:
            while remaining > 0 and chunk:
                piece = chunk[:remaining]
                try:
                    self.wfile.write(piece)
                except (BrokenPipeError, ConnectionResetError,
                        TimeoutError):
                    self._close_after = True
                    return False
                remaining -= len(piece)
                if remaining <= 0:
                    break
                try:
                    chunk = asyncio.run_coroutine_threadsafe(
                        ait.__anext__(), _loop).result(
                            timeout=STREAM_READ_TIMEOUT)
                except StopAsyncIteration:
                    break
                except Exception as e:
                    print(f"Stream error mid-download: {e!r}",
                          file=sys.stderr)
                    if meta is not None:
                        meta_cache_invalidate(meta)
                    break
            complete = remaining <= 0
            if not complete and meta is not None:
                meta_cache_invalidate(meta)
            return complete
        finally:
            if not complete:
                self._close_after = True
            try:
                asyncio.run_coroutine_threadsafe(
                    ait.aclose(), _loop).result(timeout=10)
            except Exception:
                pass

    def _stream_zip_inner(self, meta, inner, inline=False):
        """Stream one file out of a ZIP: Range-read its compressed
        bytes from Telegram (pool lane) and inflate on the fly."""
        self.connection.settimeout(HTTP_STREAM_TIMEOUT)
        size = inner.get("size") or 0
        etag = self._file_etag(meta, inner)
        parsed = self._honor_range(
            parse_range(self.headers.get("Range", ""), size), etag)
        if parsed == "unsatisfiable":
            self._send_range_unsatisfiable(size)
            return
        start, end = parsed if parsed else (0, size - 1)
        length = max(0, end - start + 1)
        if getattr(self, "_head_only", False):
            schedule_prefetch(meta)  # HEAD usually precedes the GET
            mime = safe_inline_mime(inner.get("mime")) if inline else \
                safe_mime(inner.get("mime"))
            self._send_file_headers(inner.get("name") or "file", mime,
                                    inline, start, end, size, parsed,
                                    etag=etag)
            return
        ait = zip_inner_chunks(meta, inner, start=start)
        try:
            first = asyncio.run_coroutine_threadsafe(
                ait.__anext__(), _loop).result(
                    timeout=DL_FIRST_BYTE_TIMEOUT + 5)
        except StopAsyncIteration:
            first = b""
        except ZipPreviewError as e:
            print(f"ZIP inner error: {e}", file=sys.stderr)
            record_failure("zip_inner")
            self.send_error(502, "Could not read that file from the ZIP")
            return
        except Exception as e:
            print(f"ZIP inner error: {e!r}", file=sys.stderr)
            record_failure("zip_inner")
            self.send_error(502, "Could not fetch file from Telegram")
            return
        mime = safe_inline_mime(inner.get("mime")) if inline else \
            safe_mime(inner.get("mime"))
        self._send_file_headers(inner.get("name") or "file", mime,
                                inline, start, end, size, parsed,
                                etag=etag)
        self._write_chunks(ait, first, length, meta=meta)

    def _stream_file(self, meta, inline=False):
        """Stream from Telegram via MTProto, honoring Range requests."""
        self.connection.settimeout(HTTP_STREAM_TIMEOUT)
        size = meta.get("size") or 0
        etag = self._file_etag(meta)
        parsed = self._honor_range(
            parse_range(self.headers.get("Range", ""), size), etag)
        if parsed == "unsatisfiable":
            self._send_range_unsatisfiable(size)
            return
        start, end = parsed if parsed else (0, size - 1)
        length = max(0, end - start + 1)
        if getattr(self, "_head_only", False):
            schedule_prefetch(meta)  # HEAD usually precedes the GET
            mime = safe_inline_mime(meta.get("mime")) if inline else \
                safe_mime(meta.get("mime"))
            self._send_file_headers(meta.get("name") or "file", mime,
                                    inline, start, end, size, parsed,
                                    etag=etag)
            return
        try:
            # Round-robin pool lane (main only when pool is off),
            # with fallback to main before the first byte. Length
            # scales the MTProto chunk for small Range probes.
            if length >= 4 * 1024 * 1024 and _parallel_width() > 1:
                # Parallel segments first; any pre-first-byte failure
                # falls through to the pooled serial path below.
                try:
                    ait = parallel_chunks(meta, start, length)
                    first = asyncio.run_coroutine_threadsafe(
                        ait.__anext__(), _loop).result(
                            timeout=DL_FIRST_BYTE_TIMEOUT + 5)
                except Exception as par_e:
                    print(f"Parallel download fallback: {par_e!r}",
                          file=sys.stderr)
                    ait, first, _lane = asyncio.run_coroutine_threadsafe(
                        open_download_pooled(meta, offset=start,
                                             length=length),
                        _loop).result(timeout=DL_FIRST_BYTE_TIMEOUT + 5)
            else:
                ait, first, _lane = asyncio.run_coroutine_threadsafe(
                    open_download_pooled(meta, offset=start,
                                         length=length),
                    _loop).result(timeout=DL_FIRST_BYTE_TIMEOUT + 5)
        except Exception as e:
            print(f"Stream error: {e!r}", file=sys.stderr)
            record_failure("stream")
            if isinstance(e, (TimeoutError, asyncio.TimeoutError)) \
                    or "Timeout" in type(e).__name__:
                self._send_busy(retry_after=15)
            else:
                self.send_error(502,
                                "Could not fetch file from Telegram")
            return
        mime = safe_inline_mime(meta.get("mime")) if inline else \
            safe_mime(meta.get("mime"))
        self._send_file_headers(meta.get("name") or "file", mime,
                                inline, start, end, size, parsed,
                                etag=etag)
        self._write_chunks(ait, first, length, meta=meta)

def ask_claude(messages):
    req = urllib.request.Request(
        "https://api.anthropic.com/v1/messages",
        data=json.dumps({
            "model": MODEL,
            "max_tokens": 1024,
            "system": "You are Anonn File Link, a Telegram bot that turns files "
                      "into downloadable direct links. Be brief and helpful.",
            "messages": messages,
        }).encode(),
        headers={
            "Content-Type": "application/json",
            "x-api-key": ANTHROPIC_KEY,
            "anthropic-version": "2023-06-01",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=120) as resp:
        result = json.loads(resp.read(1024 * 1024))
    return "".join(
        b.get("text", "") for b in result.get("content", []) if b.get("type") == "text"
    ).strip() or "(empty reply)"


# ------------------------------------------------------------ Telegram side

def record_use(event, name, size, meta=None):
    """Track who used the bot + log the file (for owner /admin)."""
    sender = event.sender
    uname = getattr(sender, "username", None)
    display = " ".join(filter(None, [
        getattr(sender, "first_name", None), getattr(sender, "last_name", None)
    ])) or (f"@{uname}" if uname else str(event.sender_id))
    now = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime())
    ts = time.time()
    with _lock:
        users = STORE.setdefault("users", {})
        u = users.setdefault(str(event.sender_id), {
            "name": display, "username": uname, "files": 0, "bytes": 0,
            "first": now, "last": now, "first_ts": ts,
        })
        u.update(name=display, username=uname, last=now, last_ts=ts)
        # A lang-seeded/picker-only record may lack counters yet.
        u.setdefault("first", now)
        u.setdefault("first_ts", ts)
        u["files"] = u.get("files", 0) + 1
        u["bytes"] = u.get("bytes", 0) + size
        STORE.setdefault("log", []).append({
            "time": now, "ts": ts, "user": display, "username": uname,
            "user_id": event.sender_id, "file": name, "size": size,
            "chat_id": (meta or {}).get("chat_id"),
            "message_id": (meta or {}).get("message_id"),
            "mime": (meta or {}).get("mime"),
            "exp": (meta or {}).get("exp"),
        })
        save_store(STORE)
    sync_log_async()
    return display, uname


def _display_name(event):
    sender = event.sender
    uname = getattr(sender, "username", None)
    display = " ".join(filter(None, [
        getattr(sender, "first_name", None),
        getattr(sender, "last_name", None)])) or (
        f"@{uname}" if uname else str(event.sender_id))
    return display, uname

def record_source(event, src):
    """Start-param source tracking: /start <src> (botsarchive, share…)."""
    src = re.sub(r"[^A-Za-z0-9_-]", "", (src or ""))[:64]
    if not src:
        return None
    display, uname = _display_name(event)
    now = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime())
    with _lock:
        users = STORE.setdefault("users", {})
        u = users.setdefault(str(event.sender_id), {
            "name": display, "username": uname, "files": 0, "bytes": 0,
            "first": now, "last": now})
        u.setdefault("source", src)       # first-touch source wins
        u["last_source"] = src
        u["last"] = now
        u["last_ts"] = time.time()
        u.setdefault("first_ts", u["last_ts"])
        save_store(STORE)
    sync_log_async()
    return src

def _uptime():
    return human_duration(time.time() - START_TIME)

def own_stats(user_id):
    seen, mine = set(), []
    for e in _user_log_entries(user_id):
        if e.get("chat_id") is None:
            continue
        key = file_key(e["chat_id"], e.get("message_id"))
        if key in seen:      # duplicate log entry: count once
            continue
        seen.add(key)
        mine.append(e)
    downloads = streams = 0
    counts = STORE.get("counts", {})
    for e in mine:
        c = counts.get(file_key(e["chat_id"], e["message_id"]), {})
        downloads += c.get("d", 0)
        streams += c.get("s", 0)
    u = STORE.get("users", {}).get(str(user_id), {})
    return {"links": len(mine), "files": u.get("files", len(mine)),
            "bytes": u.get("bytes", sum(e.get("size") or 0 for e in mine)),
            "downloads": downloads, "streams": streams}

def is_returning(user_id):
    u = STORE.get("users", {}).get(str(user_id))
    return bool(u and (u.get("files") or own_stats(user_id)["links"]))

# ------------------------------------------------------------ i18n
# Config-driven languages: adding one = ONE line in LANGS plus one
# STRINGS dict below (missing keys fall back to English, so a new
# language can ship partial). Persisted per user in the existing
# STORE["users"][uid]["lang"] field (rides data.json + permanent log).
LANGS = [("en","🇬🇧","English"),("es","🇪🇸","Español"),("hi","🇮🇳","हिन्दी"),("ar","🇸🇦","العربية"),("ru","🇷🇺","Русский"),("pt","🇧🇷","Português"),("fr","🇫🇷","Français"),("de","🇩🇪","Deutsch"),("tr","🇹🇷","Türkçe"),("id","🇮🇩","Bahasa Indonesia"),("ur","🇵🇰","اردو")]
LANG_CODES = frozenset(code for code, _flag, _name in LANGS)

# Key strings translated for every language: start/welcome, help
# headings, main buttons, common errors. Deeper screens fall back
# to English via tr() until translated.
STRINGS = {
 "en": {
  "request_bot": "💡 Request a bot / Suggestions",
  "request_bot_prompt": "💡 Got a bot idea? Don't be shy — ask! It's free. I'll try to make it in time, but no guarantee of course. Suggestions for existing bots are welcome too!\n✍️ Describe your bot idea in one message",
  "request_bot_done": "I'll try to make it in time, but no guarantee — it's free 💡",
  "request_bot_limit": "💡 You already requested a bot today.\n⏳ One request per day — try again tomorrow.",
  "request_bot_cancelled": "💡 Bot request cancelled.",
  "language": "Language", "choose_language": "Choose your language",
  "welcome": "👇 **Send any file** (≤2 GB)\n⬇️ Download + stream link\n▶️ Videos get a watch page\n📦 ZIP? Preview inside, link single files",
  "welcome_back": "👋 Welcome back!\n🔗 {links} links · ⬇️ {downloads} downloads",
  "send_file_link": "📤 Send a file — get link", "send_file": "📤 Send a file",
  "my_links": "🔗 My Links", "help": "❓ Help", "status": "📊 Status",
  "support": "💬 Support", "back": "🔙 Back",
  "all_bots": "🧭 All Anonn Bots", "top": "🏆 Top", "share": "📤 Share",
  "help_title": "❓ **Help — what do you want to do?**",
  "pick_task": "👇 Pick a task", "family": "🧭 Anonn family 👇",
  "family_intro": "Every Anonn bot, one tap away 👇", "live": "🟢 live", "soon": "🕐 soon",
  "family_request": "💡 Didn't find what you want?\n     Request it free below 👇",
  "password_links": "🔐 Password Links",
  "all_help_topics": "❓ All help topics",
  "open_support": "💬 Open support", "online": "🟢 Online",
  "uptime": "⏱ Uptime: {time}", "no_links": "📭 No links yet",
  "no_links_hint": "👇 Send me a file — your first\n     link will appear here!",
  "support_prompt": "✍️ Describe your problem in one message\n🎫 I'll open a ticket for the admins\n↩️ The reply lands right here",
  "cancel": "✖️ Cancel", "retry": "🔁 Retry",
  "err_generic": "⚠️ Something failed on my side — please try again.",
  "err_failed_short": "⚠️ Something failed — try Help/Support.",
  "err_admin_only": "⛔ Admin only.", "err_blocked": "⛔ Blocked.",
  "err_private": "⛔ This bot is private.",
  "err_not_yours": "⛔ Not your file.",
  "next": "➡️ Next", "skip": "⏭ Skip", "done": "✅ Done",
  "step": "Step {step}/3",
  "ob1_title": "🔗 Anonn File Link ⚡ 👋 Welcome!",
  "ob1": "1️⃣ Send any file (≤2 GB)", "ob2_title": "2️⃣ Get link",
  "ob2": "⬇️ Download + ▶️ stream link instantly",
  "ob3_title": "3️⃣ More",
  "ob3": "📦 ZIP preview · 🔗 My Links · 🧭 Anonn family",
  "sendfile_body": "👇 Send or forward any file (≤2 GB)\n⬇️ I'll reply with a download +\n     stream link instantly ⚡\n📦 ZIP? Then tap **Preview inside ZIP**",
  "topic_getlink": "📤 Get a link", "topic_batch": "📦 Batch many files",
  "topic_password": "🔐 Password link",
  "topic_expiry": "⏳ Expiring link",
  "topic_mylinks": "🔗 My links & revoke",
  "topic_groups": "👥 Groups & channels",
  "topic_ai": "🤖 AI summarize & ask", "topic_support": "💬 Support",
  "topic_terms": "📜 Terms",
  "password_links_body": "🔑 Protect a link with a password\n1️⃣ Pick one of your files below\n     — or send a new file first\n2️⃣ Send the password\n🔐 Opening that link asks for it first",
  "password_links_pick": "👇 Tap a file to protect it",
  "password_links_empty": "📭 No files yet — send one first,\n     then come back here"},
 "es": {
  "request_bot": "💡 Pedir bot / Sugerencias",
  "request_bot_prompt": "💡 ¿Tienes una idea de bot? ¡No seas tímido, pide! Es gratis. Intentaré hacerlo a tiempo, pero sin garantía, por supuesto. ¡Las sugerencias para bots existentes también son bienvenidas!\n✍️ Describe tu idea de bot en un mensaje",
  "request_bot_done": "Intentaré hacerlo a tiempo, pero sin garantía — es gratis 💡",
  "request_bot_limit": "💡 Ya pediste un bot hoy.\n⏳ Un pedido por día — inténtalo mañana.",
  "request_bot_cancelled": "💡 Pedido de bot cancelado.",
  "language": "Idioma", "choose_language": "Elige tu idioma",
  "welcome": "👇 **Envía cualquier archivo ahora** (≤2 GB)\n⬇️ Enlace directo de descarga + streaming\n▶️ Los vídeos tienen página para verlos\n📦 ¿ZIP? Mira dentro y enlaza archivos sueltos",
  "welcome_back": "👋 ¡Bienvenido de nuevo!\n🔗 {links} enlaces · ⬇️ {downloads} descargas",
  "send_file_link": "📤 Enviar un archivo — obtener enlace",
  "send_file": "📤 Enviar un archivo", "my_links": "🔗 Mis enlaces",
  "help": "❓ Ayuda", "status": "📊 Estado", "support": "💬 Soporte",
  "back": "🔙 Atrás", "all_bots": "🧭 Todos los bots Anonn",
  "top": "🏆 Top", "share": "📤 Compartir",
  "help_title": "❓ **Ayuda — ¿qué quieres hacer?**",
  "pick_task": "👇 Elige una tarea", "family": "🧭 Familia Anonn 👇",
  "family_intro": "Todos los bots Anonn, a un toque 👇", "live": "🟢 activo", "soon": "🕐 pronto",
  "family_request": "💡 ¿No encontraste lo que buscas?\n     Pídelo gratis abajo 👇",
  "password_links": "🔐 Con contraseña",
  "password_links_body": "🔑 Protege un enlace con contraseña\n1️⃣ Elige uno de tus archivos abajo\n     — o envía primero un archivo nuevo\n2️⃣ Envía la contraseña\n🔐 Al abrir ese enlace la pedirá primero",
  "password_links_pick": "👇 Toca un archivo para protegerlo",
  "password_links_empty": "📭 Aún no hay archivos — envía uno primero,\n     luego vuelve aquí",
  "all_help_topics": "❓ Todos los temas de ayuda",
  "open_support": "💬 Abrir soporte", "online": "🟢 En línea",
  "uptime": "⏱ Tiempo activo: {time}",
  "no_links": "📭 Aún no hay enlaces",
  "no_links_hint": "👇 Envíame un archivo — ¡tu primer\n     enlace aparecerá aquí!",
  "support_prompt": "✍️ Describe tu problema en un mensaje\n🎫 Abriré un ticket para los admins\n↩️ La respuesta llegará aquí mismo",
  "cancel": "✖️ Cancelar", "retry": "🔁 Reintentar",
  "err_generic": "⚠️ Algo falló de mi lado — inténtalo de nuevo.",
  "err_failed_short": "⚠️ Algo falló — prueba Ayuda/Soporte.",
  "err_admin_only": "⛔ Solo admins.", "err_blocked": "⛔ Bloqueado.",
  "err_private": "⛔ Este bot es privado.",
  "err_not_yours": "⛔ No es tu archivo.",
  "next": "➡️ Siguiente", "skip": "⏭ Saltar", "done": "✅ Listo",
  "step": "Paso {step}/3",
  "ob1_title": "🔗 Anonn File Link ⚡ 👋 ¡Bienvenido!",
  "ob1": "1️⃣ Envía cualquier archivo (≤2 GB)",
  "ob2_title": "2️⃣ Obtén el enlace",
  "ob2": "⬇️ Enlace de descarga + ▶️ streaming al instante",
  "ob3_title": "3️⃣ Más",
  "ob3": "📦 Vista previa ZIP · 🔗 Mis enlaces · 🧭 Familia Anonn",
  "sendfile_body": "👇 Envía o reenvía cualquier archivo (≤2 GB)\n⬇️ Responderé con un enlace de\n     descarga + streaming al instante ⚡\n📦 ¿ZIP? Toca **Vista previa del ZIP**",
  "topic_getlink": "📤 Obtener un enlace",
  "topic_batch": "📦 Muchos archivos a la vez",
  "topic_password": "🔐 Enlace con contraseña",
  "topic_expiry": "⏳ Enlace que caduca",
  "topic_mylinks": "🔗 Mis enlaces y revocar",
  "topic_groups": "👥 Grupos y canales",
  "topic_ai": "🤖 IA: resumir y preguntar",
  "topic_support": "💬 Soporte", "topic_terms": "📜 Términos"},
 "hi": {
  "request_bot": "💡 बॉट माँगें / सुझाव",
  "request_bot_prompt": "💡 बॉट का कोई आइडिया है? शर्माएँ नहीं — माँगें! यह मुफ़्त है। मैं समय पर बनाने की कोशिश करूँगा, लेकिन ज़ाहिर है कोई गारंटी नहीं। मौजूदा बॉट्स के लिए सुझाव भी स्वागत योग्य हैं!\n✍️ अपने बॉट का आइडिया एक संदेश में बताएँ",
  "request_bot_done": "मैं समय पर बनाने की कोशिश करूँगा, लेकिन कोई गारंटी नहीं — यह मुफ़्त है 💡",
  "request_bot_limit": "💡 आप आज पहले ही एक बॉट माँग चुके हैं।\n⏳ दिन में एक अनुरोध — कल फिर कोशिश करें।",
  "request_bot_cancelled": "💡 बॉट अनुरोध रद्द किया गया।",
  "language": "भाषा", "choose_language": "अपनी भाषा चुनें",
  "welcome": "👇 **अभी कोई फ़ाइल भेजें** (≤2 GB)\n⬇️ सीधा डाउनलोड + स्ट्रीम लिंक\n▶️ वीडियो के लिए वॉच पेज\n📦 ZIP? अंदर देखें और अलग फ़ाइलों के लिंक बनाएँ",
  "welcome_back": "👋 फिर से स्वागत है!\n🔗 {links} लिंक · ⬇️ {downloads} डाउनलोड",
  "send_file_link": "📤 फ़ाइल भेजें — लिंक पाएँ",
  "send_file": "📤 फ़ाइल भेजें", "my_links": "🔗 मेरे लिंक",
  "help": "❓ मदद", "status": "📊 स्थिति", "support": "💬 सहायता",
  "back": "🔙 वापस", "all_bots": "🧭 सभी Anonn बॉट",
  "top": "🏆 टॉप", "share": "📤 साझा करें",
  "help_title": "❓ **मदद — आप क्या करना चाहते हैं?**",
  "pick_task": "👇 एक काम चुनें", "family": "🧭 Anonn परिवार 👇",
  "family_intro": "सभी Anonn बॉट, एक टैप दूर 👇", "live": "🟢 लाइव", "soon": "🕐 जल्द",
  "family_request": "💡 जो चाहिए था नहीं मिला?\n     नीचे मुफ़्त में माँगें 👇",
  "password_links": "🔐 पासवर्ड लिंक",
  "password_links_body": "🔑 पासवर्ड से लिंक सुरक्षित करें\n1️⃣ नीचे अपनी कोई फ़ाइल चुनें\n     — या पहले नई फ़ाइल भेजें\n2️⃣ पासवर्ड भेजें\n🔐 वह लिंक खोलने पर पहले पासवर्ड माँगेगा",
  "password_links_pick": "👇 सुरक्षित करने के लिए फ़ाइल दबाएँ",
  "password_links_empty": "📭 अभी कोई फ़ाइल नहीं — पहले एक भेजें,\n     फिर यहाँ वापस आएँ",
  "all_help_topics": "❓ मदद के सभी विषय",
  "open_support": "💬 सहायता खोलें", "online": "🟢 ऑनलाइन",
  "uptime": "⏱ अपटाइम: {time}", "no_links": "📭 अभी कोई लिंक नहीं",
  "no_links_hint": "👇 मुझे एक फ़ाइल भेजें — आपका पहला\n     लिंक यहाँ दिखेगा!",
  "support_prompt": "✍️ अपनी समस्या एक संदेश में बताएँ\n🎫 मैं एडमिन के लिए टिकट खोलूँगा\n↩️ जवाब यहीं मिलेगा",
  "cancel": "✖️ रद्द करें", "retry": "🔁 फिर कोशिश करें",
  "err_generic": "⚠️ मेरी तरफ से कुछ गड़बड़ हुई — फिर कोशिश करें।",
  "err_failed_short": "⚠️ कुछ गड़बड़ हुई — मदद/सहायता आज़माएँ।",
  "err_admin_only": "⛔ केवल एडमिन।", "err_blocked": "⛔ ब्लॉक किया गया।",
  "err_private": "⛔ यह बॉट प्राइवेट है।",
  "err_not_yours": "⛔ यह आपकी फ़ाइल नहीं है।",
  "next": "➡️ आगे", "skip": "⏭ छोड़ें", "done": "✅ हो गया",
  "step": "चरण {step}/3",
  "ob1_title": "🔗 Anonn File Link ⚡ 👋 स्वागत है!",
  "ob1": "1️⃣ कोई फ़ाइल भेजें (≤2 GB)", "ob2_title": "2️⃣ लिंक पाएँ",
  "ob2": "⬇️ डाउनलोड + ▶️ स्ट्रीम लिंक तुरंत",
  "ob3_title": "3️⃣ और भी",
  "ob3": "📦 ZIP झलक · 🔗 मेरे लिंक · 🧭 Anonn परिवार",
  "sendfile_body": "👇 कोई फ़ाइल भेजें या फ़ॉरवर्ड करें (≤2 GB)\n⬇️ मैं तुरंत डाउनलोड +\n     स्ट्रीम लिंक भेजूँगा ⚡\n📦 ZIP? फिर **ZIP के अंदर देखें** दबाएँ",
  "topic_getlink": "📤 लिंक पाएँ", "topic_batch": "📦 कई फ़ाइलें एक साथ",
  "topic_password": "🔐 पासवर्ड लिंक",
  "topic_expiry": "⏳ समाप्त होने वाला लिंक",
  "topic_mylinks": "🔗 मेरे लिंक और रद्द करना",
  "topic_groups": "👥 समूह और चैनल",
  "topic_ai": "🤖 AI सारांश और सवाल", "topic_support": "💬 सहायता",
  "topic_terms": "📜 शर्तें"},
 "ar": {
  "request_bot": "💡 اطلب بوتًا / اقتراحات",
  "request_bot_prompt": "💡 لديك فكرة بوت؟ لا تخجل — اطلب! إنه مجاني. سأحاول صنعه في الوقت، لكن بلا ضمان بالطبع. الاقتراحات للبوتات الحالية مرحب بها أيضًا!\n✍️ صِف فكرة البوت في رسالة واحدة",
  "request_bot_done": "سأحاول صنعه في الوقت، لكن بلا ضمان — إنه مجاني 💡",
  "request_bot_limit": "💡 لقد طلبت بوتًا اليوم بالفعل.\n⏳ طلب واحد في اليوم — حاول غدًا.",
  "request_bot_cancelled": "💡 أُلغي طلب البوت.",
  "language": "اللغة", "choose_language": "اختر لغتك",
  "welcome": "👇 **أرسل أي ملف الآن** (≤2 GB)\n⬇️ رابط تحميل مباشر + بث\n▶️ الفيديوهات تحصل على صفحة مشاهدة\n📦 ZIP؟ عاين بالداخل واربط ملفات منفردة",
  "welcome_back": "👋 مرحبًا بعودتك!\n🔗 {links} روابط · ⬇️ {downloads} تحميلات",
  "send_file_link": "📤 أرسل ملفًا — احصل على رابط",
  "send_file": "📤 أرسل ملفًا", "my_links": "🔗 روابطي",
  "help": "❓ مساعدة", "status": "📊 الحالة", "support": "💬 الدعم",
  "back": "🔙 رجوع", "all_bots": "🧭 كل بوتات Anonn",
  "top": "🏆 الأعلى", "share": "📤 مشاركة",
  "help_title": "❓ **مساعدة — ماذا تريد أن تفعل؟**",
  "pick_task": "👇 اختر مهمة", "family": "🧭 عائلة Anonn 👇",
  "family_intro": "كل بوتات Anonn على بُعد نقرة 👇", "live": "🟢 متاح", "soon": "🕐 قريبًا",
  "family_request": "💡 لم تجد ما تريده؟\n     اطلبه مجانًا بالأسفل 👇",
  "password_links": "🔐 روابط بكلمة مرور",
  "password_links_body": "🔑 احمِ رابطًا بكلمة مرور\n1️⃣ اختر أحد ملفاتك بالأسفل\n     — أو أرسل ملفًا جديدًا أولًا\n2️⃣ أرسل كلمة المرور\n🔐 فتح ذلك الرابط سيطلبها أولًا",
  "password_links_pick": "👇 اضغط ملفًا لحمايته",
  "password_links_empty": "📭 لا ملفات بعد — أرسل واحدًا أولًا،\n     ثم عد إلى هنا",
  "all_help_topics": "❓ كل مواضيع المساعدة",
  "open_support": "💬 فتح الدعم", "online": "🟢 متصل",
  "uptime": "⏱ مدة التشغيل: {time}", "no_links": "📭 لا روابط بعد",
  "no_links_hint": "👇 أرسل لي ملفًا — سيظهر أول\n     رابط لك هنا!",
  "support_prompt": "✍️ صِف مشكلتك في رسالة واحدة\n🎫 سأفتح تذكرة للمشرفين\n↩️ سيصلك الرد هنا مباشرة",
  "cancel": "✖️ إلغاء", "retry": "🔁 إعادة المحاولة",
  "err_generic": "⚠️ حدث خطأ من جهتي — حاول مرة أخرى.",
  "err_failed_short": "⚠️ حدث خطأ — جرّب المساعدة/الدعم.",
  "err_admin_only": "⛔ للمشرفين فقط.", "err_blocked": "⛔ محظور.",
  "err_private": "⛔ هذا البوت خاص.",
  "err_not_yours": "⛔ ليس ملفك.",
  "next": "➡️ التالي", "skip": "⏭ تخطي", "done": "✅ تم",
  "step": "الخطوة {step}/3",
  "ob1_title": "🔗 Anonn File Link ⚡ 👋 مرحبًا!",
  "ob1": "1️⃣ أرسل أي ملف (≤2 GB)", "ob2_title": "2️⃣ احصل على الرابط",
  "ob2": "⬇️ رابط تحميل + ▶️ بث فورًا",
  "ob3_title": "3️⃣ المزيد",
  "ob3": "📦 معاينة ZIP · 🔗 روابطي · 🧭 عائلة Anonn",
  "sendfile_body": "👇 أرسل أو حوّل أي ملف (≤2 GB)\n⬇️ سأرد برابط تحميل +\n     بث فورًا ⚡\n📦 ZIP؟ اضغط **معاينة داخل ZIP**",
  "topic_getlink": "📤 الحصول على رابط",
  "topic_batch": "📦 ملفات كثيرة دفعة واحدة",
  "topic_password": "🔐 رابط بكلمة مرور",
  "topic_expiry": "⏳ رابط منتهي الصلاحية",
  "topic_mylinks": "🔗 روابطي والإلغاء",
  "topic_groups": "👥 المجموعات والقنوات",
  "topic_ai": "🤖 الذكاء الاصطناعي: تلخيص وسؤال",
  "topic_support": "💬 الدعم", "topic_terms": "📜 الشروط"},
 "ru": {
  "request_bot": "💡 Запросить бота / Предложения",
  "request_bot_prompt": "💡 Есть идея бота? Не стесняйтесь — просите! Это бесплатно. Постараюсь сделать вовремя, но, конечно, без гарантии. Предложения по существующим ботам тоже приветствуются!\n✍️ Опишите идею бота одним сообщением",
  "request_bot_done": "Постараюсь сделать вовремя, но без гарантии — это бесплатно 💡",
  "request_bot_limit": "💡 Вы уже запрашивали бота сегодня.\n⏳ Один запрос в день — попробуйте завтра.",
  "request_bot_cancelled": "💡 Запрос бота отменён.",
  "language": "Язык", "choose_language": "Выберите язык",
  "welcome": "👇 **Отправьте любой файл** (≤2 ГБ)\n⬇️ Прямая ссылка для скачивания + стрима\n▶️ Для видео — страница просмотра\n📦 ZIP? Загляните внутрь и ссылайтесь на отдельные файлы",
  "welcome_back": "👋 С возвращением!\n🔗 {links} ссылок · ⬇️ {downloads} скачиваний",
  "send_file_link": "📤 Отправить файл — получить ссылку",
  "send_file": "📤 Отправить файл", "my_links": "🔗 Мои ссылки",
  "help": "❓ Помощь", "status": "📊 Статус", "support": "💬 Поддержка",
  "back": "🔙 Назад", "all_bots": "🧭 Все боты Anonn",
  "top": "🏆 Топ", "share": "📤 Поделиться",
  "help_title": "❓ **Помощь — что вы хотите сделать?**",
  "pick_task": "👇 Выберите задачу", "family": "🧭 Семья Anonn 👇",
  "family_intro": "Все боты Anonn — в одно касание 👇", "live": "🟢 работает", "soon": "🕐 скоро",
  "family_request": "💡 Не нашли нужное?\n     Запросите бесплатно ниже 👇",
  "password_links": "🔐 Ссылки с паролем",
  "password_links_body": "🔑 Защитите ссылку паролем\n1️⃣ Выберите файл ниже\n     — или сначала отправьте новый\n2️⃣ Отправьте пароль\n🔐 При открытии ссылка сначала спросит его",
  "password_links_pick": "👇 Нажмите файл, чтобы защитить его",
  "password_links_empty": "📭 Файлов пока нет — сначала отправьте один,\n     затем вернитесь сюда",
  "all_help_topics": "❓ Все темы помощи",
  "open_support": "💬 Открыть поддержку", "online": "🟢 Онлайн",
  "uptime": "⏱ Время работы: {time}", "no_links": "📭 Ссылок пока нет",
  "no_links_hint": "👇 Отправьте мне файл — первая\n     ссылка появится здесь!",
  "support_prompt": "✍️ Опишите проблему одним сообщением\n🎫 Я открою тикет для админов\n↩️ Ответ придёт прямо сюда",
  "cancel": "✖️ Отмена", "retry": "🔁 Повторить",
  "err_generic": "⚠️ Что-то пошло не так с моей стороны — попробуйте ещё раз.",
  "err_failed_short": "⚠️ Что-то пошло не так — попробуйте Помощь/Поддержку.",
  "err_admin_only": "⛔ Только для админов.",
  "err_blocked": "⛔ Заблокировано.",
  "err_private": "⛔ Этот бот приватный.",
  "err_not_yours": "⛔ Это не ваш файл.",
  "next": "➡️ Далее", "skip": "⏭ Пропустить", "done": "✅ Готово",
  "step": "Шаг {step}/3",
  "ob1_title": "🔗 Anonn File Link ⚡ 👋 Добро пожаловать!",
  "ob1": "1️⃣ Отправьте любой файл (≤2 ГБ)",
  "ob2_title": "2️⃣ Получите ссылку",
  "ob2": "⬇️ Ссылка для скачивания + ▶️ стрима сразу",
  "ob3_title": "3️⃣ Ещё",
  "ob3": "📦 Просмотр ZIP · 🔗 Мои ссылки · 🧭 Семья Anonn",
  "sendfile_body": "👇 Отправьте или перешлите любой файл (≤2 ГБ)\n⬇️ Я сразу отвечу ссылкой для\n     скачивания + стрима ⚡\n📦 ZIP? Нажмите **Просмотр внутри ZIP**",
  "topic_getlink": "📤 Получить ссылку",
  "topic_batch": "📦 Много файлов сразу",
  "topic_password": "🔐 Ссылка с паролем",
  "topic_expiry": "⏳ Истекающая ссылка",
  "topic_mylinks": "🔗 Мои ссылки и отзыв",
  "topic_groups": "👥 Группы и каналы",
  "topic_ai": "🤖 ИИ: кратко и спросить",
  "topic_support": "💬 Поддержка", "topic_terms": "📜 Условия"},
 "pt": {
  "request_bot": "💡 Pedir bot / Sugestões",
  "request_bot_prompt": "💡 Tem uma ideia de bot? Não seja tímido — peça! É grátis. Vou tentar fazer a tempo, mas sem garantia, claro. Sugestões para bots existentes também são bem-vindas!\n✍️ Descreva sua ideia de bot em uma mensagem",
  "request_bot_done": "Vou tentar fazer a tempo, mas sem garantia — é grátis 💡",
  "request_bot_limit": "💡 Você já pediu um bot hoje.\n⏳ Um pedido por dia — tente amanhã.",
  "request_bot_cancelled": "💡 Pedido de bot cancelado.",
  "language": "Idioma", "choose_language": "Escolha seu idioma",
  "welcome": "👇 **Envie qualquer arquivo agora** (≤2 GB)\n⬇️ Link direto de download + streaming\n▶️ Vídeos ganham página para assistir\n📦 ZIP? Veja por dentro e link arquivos avulsos",
  "welcome_back": "👋 Bem-vindo de volta!\n🔗 {links} links · ⬇️ {downloads} downloads",
  "send_file_link": "📤 Enviar um arquivo — pegar link",
  "send_file": "📤 Enviar um arquivo", "my_links": "🔗 Meus links",
  "help": "❓ Ajuda", "status": "📊 Status", "support": "💬 Suporte",
  "back": "🔙 Voltar", "all_bots": "🧭 Todos os bots Anonn",
  "top": "🏆 Top", "share": "📤 Compartilhar",
  "help_title": "❓ **Ajuda — o que você quer fazer?**",
  "pick_task": "👇 Escolha uma tarefa", "family": "🧭 Família Anonn 👇",
  "family_intro": "Todos os bots Anonn, a um toque 👇", "live": "🟢 ativo", "soon": "🕐 em breve",
  "family_request": "💡 Não achou o que queria?\n     Peça grátis abaixo 👇",
  "password_links": "🔐 Links com senha",
  "password_links_body": "🔑 Proteja um link com senha\n1️⃣ Escolha um dos seus arquivos abaixo\n     — ou envie um novo primeiro\n2️⃣ Envie a senha\n🔐 Abrir esse link pede a senha primeiro",
  "password_links_pick": "👇 Toque em um arquivo para protegê-lo",
  "password_links_empty": "📭 Nenhum arquivo ainda — envie um primeiro,\n     depois volte aqui",
  "all_help_topics": "❓ Todos os tópicos de ajuda",
  "open_support": "💬 Abrir suporte", "online": "🟢 Online",
  "uptime": "⏱ Tempo ativo: {time}", "no_links": "📭 Nenhum link ainda",
  "no_links_hint": "👇 Envie-me um arquivo — seu primeiro\n     link aparecerá aqui!",
  "support_prompt": "✍️ Descreva seu problema em uma mensagem\n🎫 Abrirei um ticket para os admins\n↩️ A resposta chega aqui mesmo",
  "cancel": "✖️ Cancelar", "retry": "🔁 Tentar de novo",
  "err_generic": "⚠️ Algo falhou do meu lado — tente de novo.",
  "err_failed_short": "⚠️ Algo falhou — tente Ajuda/Suporte.",
  "err_admin_only": "⛔ Só admins.", "err_blocked": "⛔ Bloqueado.",
  "err_private": "⛔ Este bot é privado.",
  "err_not_yours": "⛔ Não é seu arquivo.",
  "next": "➡️ Próximo", "skip": "⏭ Pular", "done": "✅ Pronto",
  "step": "Passo {step}/3",
  "ob1_title": "🔗 Anonn File Link ⚡ 👋 Bem-vindo!",
  "ob1": "1️⃣ Envie qualquer arquivo (≤2 GB)",
  "ob2_title": "2️⃣ Pegue o link",
  "ob2": "⬇️ Link de download + ▶️ streaming na hora",
  "ob3_title": "3️⃣ Mais",
  "ob3": "📦 Prévia ZIP · 🔗 Meus links · 🧭 Família Anonn",
  "sendfile_body": "👇 Envie ou encaminhe qualquer arquivo (≤2 GB)\n⬇️ Respondo com link de download +\n     streaming na hora ⚡\n📦 ZIP? Toque em **Prévia dentro do ZIP**",
  "topic_getlink": "📤 Pegar um link",
  "topic_batch": "📦 Muitos arquivos de uma vez",
  "topic_password": "🔐 Link com senha",
  "topic_expiry": "⏳ Link que expira",
  "topic_mylinks": "🔗 Meus links e revogar",
  "topic_groups": "👥 Grupos e canais",
  "topic_ai": "🤖 IA: resumir e perguntar",
  "topic_support": "💬 Suporte", "topic_terms": "📜 Termos"},
 "fr": {
  "request_bot": "💡 Demander bot / Suggestions",
  "request_bot_prompt": "💡 Une idée de bot ? Ne soyez pas timide — demandez ! C'est gratuit. J'essaierai de le faire à temps, mais sans garantie, bien sûr. Les suggestions pour les bots existants sont aussi bienvenues !\n✍️ Décrivez votre idée de bot en un message",
  "request_bot_done": "J'essaierai de le faire à temps, mais sans garantie — c'est gratuit 💡",
  "request_bot_limit": "💡 Vous avez déjà demandé un bot aujourd'hui.\n⏳ Une demande par jour — réessayez demain.",
  "request_bot_cancelled": "💡 Demande de bot annulée.",
  "language": "Langue", "choose_language": "Choisissez votre langue",
  "welcome": "👇 **Envoyez n'importe quel fichier** (≤2 Go)\n⬇️ Lien direct de téléchargement + streaming\n▶️ Les vidéos ont une page de lecture\n📦 ZIP ? Aperçu à l'intérieur, liens par fichier",
  "welcome_back": "👋 Bon retour !\n🔗 {links} liens · ⬇️ {downloads} téléchargements",
  "send_file_link": "📤 Envoyer un fichier — obtenir le lien",
  "send_file": "📤 Envoyer un fichier", "my_links": "🔗 Mes liens",
  "help": "❓ Aide", "status": "📊 Statut", "support": "💬 Support",
  "back": "🔙 Retour", "all_bots": "🧭 Tous les bots Anonn",
  "top": "🏆 Top", "share": "📤 Partager",
  "help_title": "❓ **Aide — que voulez-vous faire ?**",
  "pick_task": "👇 Choisissez une tâche",
  "family": "🧭 Famille Anonn 👇",
  "family_intro": "Tous les bots Anonn, à un toucher 👇", "live": "🟢 en ligne", "soon": "🕐 bientôt",
  "family_request": "💡 Introuvable ?\n     Demandez-le gratuitement ci-dessous 👇",
  "password_links": "🔐 Liens protégés",
  "password_links_body": "🔑 Protégez un lien avec un mot de passe\n1️⃣ Choisissez un de vos fichiers ci-dessous\n     — ou envoyez-en d'abord un nouveau\n2️⃣ Envoyez le mot de passe\n🔐 L'ouverture du lien le demandera d'abord",
  "password_links_pick": "👇 Touchez un fichier pour le protéger",
  "password_links_empty": "📭 Aucun fichier — envoyez-en un d'abord,\n     puis revenez ici",
  "all_help_topics": "❓ Tous les sujets d'aide",
  "open_support": "💬 Ouvrir le support", "online": "🟢 En ligne",
  "uptime": "⏱ Temps de fonctionnement : {time}",
  "no_links": "📭 Aucun lien pour l'instant",
  "no_links_hint": "👇 Envoyez-moi un fichier — votre premier\n     lien apparaîtra ici !",
  "support_prompt": "✍️ Décrivez votre problème en un message\n🎫 J'ouvrirai un ticket pour les admins\n↩️ La réponse arrivera ici même",
  "cancel": "✖️ Annuler", "retry": "🔁 Réessayer",
  "err_generic": "⚠️ Quelque chose a échoué de mon côté — réessayez.",
  "err_failed_short": "⚠️ Échec — essayez Aide/Support.",
  "err_admin_only": "⛔ Admins uniquement.",
  "err_blocked": "⛔ Bloqué.", "err_private": "⛔ Ce bot est privé.",
  "err_not_yours": "⛔ Ce n'est pas votre fichier.",
  "next": "➡️ Suivant", "skip": "⏭ Passer", "done": "✅ Terminé",
  "step": "Étape {step}/3",
  "ob1_title": "🔗 Anonn File Link ⚡ 👋 Bienvenue !",
  "ob1": "1️⃣ Envoyez n'importe quel fichier (≤2 Go)",
  "ob2_title": "2️⃣ Obtenez le lien",
  "ob2": "⬇️ Lien de téléchargement + ▶️ streaming instantané",
  "ob3_title": "3️⃣ Plus",
  "ob3": "📦 Aperçu ZIP · 🔗 Mes liens · 🧭 Famille Anonn",
  "sendfile_body": "👇 Envoyez ou transférez un fichier (≤2 Go)\n⬇️ Je réponds avec un lien de\n     téléchargement + streaming ⚡\n📦 ZIP ? Touchez **Aperçu dans le ZIP**",
  "topic_getlink": "📤 Obtenir un lien",
  "topic_batch": "📦 Plusieurs fichiers à la fois",
  "topic_password": "🔐 Lien avec mot de passe",
  "topic_expiry": "⏳ Lien qui expire",
  "topic_mylinks": "🔗 Mes liens et révoquer",
  "topic_groups": "👥 Groupes et canaux",
  "topic_ai": "🤖 IA : résumer et demander",
  "topic_support": "💬 Support", "topic_terms": "📜 Conditions"},
 "de": {
  "request_bot": "💡 Bot anfragen / Vorschläge",
  "request_bot_prompt": "💡 Hast du eine Bot-Idee? Sei nicht schüchtern — frag einfach! Es ist kostenlos. Ich versuche, ihn rechtzeitig zu machen, aber natürlich ohne Garantie. Vorschläge für bestehende Bots sind auch willkommen!\n✍️ Beschreibe deine Bot-Idee in einer Nachricht",
  "request_bot_done": "Ich versuche, ihn rechtzeitig zu machen, aber ohne Garantie — er ist kostenlos 💡",
  "request_bot_limit": "💡 Du hast heute schon einen Bot angefragt.\n⏳ Eine Anfrage pro Tag — versuch es morgen wieder.",
  "request_bot_cancelled": "💡 Bot-Anfrage abgebrochen.",
  "language": "Sprache", "choose_language": "Wähle deine Sprache",
  "welcome": "👇 **Sende jetzt eine Datei** (≤2 GB)\n⬇️ Direkter Download- + Stream-Link\n▶️ Videos bekommen eine Watch-Seite\n📦 ZIP? Hineinschauen & einzelne Dateien verlinken",
  "welcome_back": "👋 Willkommen zurück!\n🔗 {links} Links · ⬇️ {downloads} Downloads",
  "send_file_link": "📤 Datei senden — Link erhalten",
  "send_file": "📤 Datei senden", "my_links": "🔗 Meine Links",
  "help": "❓ Hilfe", "status": "📊 Status", "support": "💬 Support",
  "back": "🔙 Zurück", "all_bots": "🧭 Alle Anonn-Bots",
  "top": "🏆 Top", "share": "📤 Teilen",
  "help_title": "❓ **Hilfe — was möchtest du tun?**",
  "pick_task": "👇 Wähle eine Aufgabe", "family": "🧭 Anonn-Familie 👇",
  "family_intro": "Alle Anonn-Bots, einen Tipp entfernt 👇", "live": "🟢 aktiv", "soon": "🕐 bald",
  "family_request": "💡 Nicht gefunden?\n     Kostenlos unten anfragen 👇",
  "password_links": "🔐 Passwort-Links",
  "password_links_body": "🔑 Link mit Passwort schützen\n1️⃣ Wähle unten eine deiner Dateien\n     — oder sende zuerst eine neue\n2️⃣ Sende das Passwort\n🔐 Beim Öffnen wird es zuerst abgefragt",
  "password_links_pick": "👇 Tippe auf eine Datei, um sie zu schützen",
  "password_links_empty": "📭 Noch keine Dateien — sende zuerst eine,\n     dann komm hierher zurück",
  "all_help_topics": "❓ Alle Hilfethemen",
  "open_support": "💬 Support öffnen", "online": "🟢 Online",
  "uptime": "⏱ Laufzeit: {time}", "no_links": "📭 Noch keine Links",
  "no_links_hint": "👇 Sende mir eine Datei — dein erster\n     Link erscheint hier!",
  "support_prompt": "✍️ Beschreibe dein Problem in einer Nachricht\n🎫 Ich öffne ein Ticket für die Admins\n↩️ Die Antwort kommt direkt hierher",
  "cancel": "✖️ Abbrechen", "retry": "🔁 Erneut versuchen",
  "err_generic": "⚠️ Bei mir ist etwas fehlgeschlagen — versuch es erneut.",
  "err_failed_short": "⚠️ Fehlgeschlagen — Hilfe/Support versuchen.",
  "err_admin_only": "⛔ Nur Admins.", "err_blocked": "⛔ Blockiert.",
  "err_private": "⛔ Dieser Bot ist privat.",
  "err_not_yours": "⛔ Nicht deine Datei.",
  "next": "➡️ Weiter", "skip": "⏭ Überspringen", "done": "✅ Fertig",
  "step": "Schritt {step}/3",
  "ob1_title": "🔗 Anonn File Link ⚡ 👋 Willkommen!",
  "ob1": "1️⃣ Sende eine Datei (≤2 GB)", "ob2_title": "2️⃣ Link erhalten",
  "ob2": "⬇️ Download- + ▶️ Stream-Link sofort",
  "ob3_title": "3️⃣ Mehr",
  "ob3": "📦 ZIP-Vorschau · 🔗 Meine Links · 🧭 Anonn-Familie",
  "sendfile_body": "👇 Sende oder leite eine Datei weiter (≤2 GB)\n⬇️ Ich antworte sofort mit Download- +\n     Stream-Link ⚡\n📦 ZIP? Tippe auf **In ZIP hineinschauen**",
  "topic_getlink": "📤 Link erhalten",
  "topic_batch": "📦 Viele Dateien auf einmal",
  "topic_password": "🔐 Passwort-Link",
  "topic_expiry": "⏳ Ablaufender Link",
  "topic_mylinks": "🔗 Meine Links & widerrufen",
  "topic_groups": "👥 Gruppen & Kanäle",
  "topic_ai": "🤖 KI: zusammenfassen & fragen",
  "topic_support": "💬 Support", "topic_terms": "📜 Bedingungen"},
 "tr": {
  "request_bot": "💡 Bot iste / Öneriler",
  "request_bot_prompt": "💡 Bir bot fikrin mi var? Çekinme — iste! Ücretsiz. Zamanında yapmaya çalışacağım, ama elbette garanti yok. Mevcut botlar için öneriler de hoş karşılanır!\n✍️ Bot fikrini tek mesajda anlat",
  "request_bot_done": "Zamanında yapmaya çalışacağım, ama garanti yok — ücretsiz 💡",
  "request_bot_limit": "💡 Bugün zaten bir bot istedin.\n⏳ Günde bir istek — yarın tekrar dene.",
  "request_bot_cancelled": "💡 Bot isteği iptal edildi.",
  "language": "Dil", "choose_language": "Dilini seç",
  "welcome": "👇 **Şimdi bir dosya gönder** (≤2 GB)\n⬇️ Doğrudan indirme + yayın bağlantısı\n▶️ Videolara izleme sayfası\n📦 ZIP? İçine bak, tek tek dosya bağlantısı al",
  "welcome_back": "👋 Tekrar hoş geldin!\n🔗 {links} bağlantı · ⬇️ {downloads} indirme",
  "send_file_link": "📤 Dosya gönder — bağlantı al",
  "send_file": "📤 Dosya gönder", "my_links": "🔗 Bağlantılarım",
  "help": "❓ Yardım", "status": "📊 Durum", "support": "💬 Destek",
  "back": "🔙 Geri", "all_bots": "🧭 Tüm Anonn Botları",
  "top": "🏆 En İyi", "share": "📤 Paylaş",
  "help_title": "❓ **Yardım — ne yapmak istersin?**",
  "pick_task": "👇 Bir görev seç", "family": "🧭 Anonn ailesi 👇",
  "family_intro": "Tüm Anonn botları tek dokunuşla 👇", "live": "🟢 aktif", "soon": "🕐 yakında",
  "family_request": "💡 Aradığını bulamadın mı?\n     Aşağıdan ücretsiz iste 👇",
  "password_links": "🔐 Parolalı Bağlantılar",
  "password_links_body": "🔑 Bağlantıyı parolayla koru\n1️⃣ Aşağıdan bir dosyanı seç\n     — ya da önce yeni dosya gönder\n2️⃣ Parolayı gönder\n🔐 Bağlantı açılınca önce parola sorar",
  "password_links_pick": "👇 Korumak için bir dosyaya dokun",
  "password_links_empty": "📭 Henüz dosya yok — önce bir tane gönder,\n     sonra buraya dön",
  "all_help_topics": "❓ Tüm yardım konuları",
  "open_support": "💬 Desteği aç", "online": "🟢 Çevrimiçi",
  "uptime": "⏱ Çalışma süresi: {time}",
  "no_links": "📭 Henüz bağlantı yok",
  "no_links_hint": "👇 Bana bir dosya gönder — ilk\n     bağlantın burada görünecek!",
  "support_prompt": "✍️ Sorununu tek mesajda anlat\n🎫 Yöneticiler için bir talep açacağım\n↩️ Cevap tam buraya gelecek",
  "cancel": "✖️ İptal", "retry": "🔁 Tekrar dene",
  "err_generic": "⚠️ Benim tarafımda bir şeyler ters gitti — tekrar dene.",
  "err_failed_short": "⚠️ Bir şeyler ters gitti — Yardım/Destek'i dene.",
  "err_admin_only": "⛔ Yalnızca yöneticiler.",
  "err_blocked": "⛔ Engellendi.", "err_private": "⛔ Bu bot özel.",
  "err_not_yours": "⛔ Dosyan değil.",
  "next": "➡️ İleri", "skip": "⏭ Atla", "done": "✅ Bitti",
  "step": "Adım {step}/3",
  "ob1_title": "🔗 Anonn File Link ⚡ 👋 Hoş geldin!",
  "ob1": "1️⃣ Bir dosya gönder (≤2 GB)",
  "ob2_title": "2️⃣ Bağlantıyı al",
  "ob2": "⬇️ İndirme + ▶️ yayın bağlantısı anında",
  "ob3_title": "3️⃣ Daha fazlası",
  "ob3": "📦 ZIP önizleme · 🔗 Bağlantılarım · 🧭 Anonn ailesi",
  "sendfile_body": "👇 Bir dosya gönder veya ilet (≤2 GB)\n⬇️ Anında indirme +\n     yayın bağlantısıyla cevap vereceğim ⚡\n📦 ZIP? **ZIP içine bak**'a dokun",
  "topic_getlink": "📤 Bağlantı al",
  "topic_batch": "📦 Birçok dosya birden",
  "topic_password": "🔐 Parolalı bağlantı",
  "topic_expiry": "⏳ Süresi dolan bağlantı",
  "topic_mylinks": "🔗 Bağlantılarım ve iptal",
  "topic_groups": "👥 Gruplar ve kanallar",
  "topic_ai": "🤖 Yapay zekâ: özetle ve sor",
  "topic_support": "💬 Destek", "topic_terms": "📜 Şartlar"},
 "id": {
  "request_bot": "💡 Minta bot / Saran",
  "request_bot_prompt": "💡 Punya ide bot? Jangan malu — minta saja! Gratis. Saya akan coba membuatnya tepat waktu, tapi tentu tanpa jaminan. Saran untuk bot yang sudah ada juga diterima!\n✍️ Jelaskan ide botmu dalam satu pesan",
  "request_bot_done": "Saya akan coba membuatnya tepat waktu, tapi tanpa jaminan — ini gratis 💡",
  "request_bot_limit": "💡 Kamu sudah meminta bot hari ini.\n⏳ Satu permintaan per hari — coba lagi besok.",
  "request_bot_cancelled": "💡 Permintaan bot dibatalkan.",
  "language": "Bahasa", "choose_language": "Pilih bahasamu",
  "welcome": "👇 **Kirim file apa saja sekarang** (≤2 GB)\n⬇️ Link unduh langsung + streaming\n▶️ Video dapat halaman tonton\n📦 ZIP? Lihat isinya & link file satuan",
  "welcome_back": "👋 Selamat datang kembali!\n🔗 {links} link · ⬇️ {downloads} unduhan",
  "send_file_link": "📤 Kirim file — dapat link",
  "send_file": "📤 Kirim file", "my_links": "🔗 Link Saya",
  "help": "❓ Bantuan", "status": "📊 Status", "support": "💬 Dukungan",
  "back": "🔙 Kembali", "all_bots": "🧭 Semua Bot Anonn",
  "top": "🏆 Teratas", "share": "📤 Bagikan",
  "help_title": "❓ **Bantuan — mau melakukan apa?**",
  "pick_task": "👇 Pilih tugas", "family": "🧭 Keluarga Anonn 👇",
  "family_intro": "Semua bot Anonn, sekali ketuk 👇", "live": "🟢 aktif", "soon": "🕐 segera",
  "family_request": "💡 Tidak menemukan yang dicari?\n     Minta gratis di bawah 👇",
  "password_links": "🔐 Link Kata Sandi",
  "password_links_body": "🔑 Lindungi link dengan kata sandi\n1️⃣ Pilih salah satu filemu di bawah\n     — atau kirim file baru dulu\n2️⃣ Kirim kata sandinya\n🔐 Membuka link itu akan memintanya dulu",
  "password_links_pick": "👇 Ketuk file untuk melindunginya",
  "password_links_empty": "📭 Belum ada file — kirim satu dulu,\n     lalu kembali ke sini",
  "all_help_topics": "❓ Semua topik bantuan",
  "open_support": "💬 Buka dukungan", "online": "🟢 Online",
  "uptime": "⏱ Waktu aktif: {time}", "no_links": "📭 Belum ada link",
  "no_links_hint": "👇 Kirim file ke saya — link\n     pertamamu akan muncul di sini!",
  "support_prompt": "✍️ Jelaskan masalahmu dalam satu pesan\n🎫 Saya buka tiket untuk admin\n↩️ Balasannya datang ke sini",
  "cancel": "✖️ Batal", "retry": "🔁 Coba lagi",
  "err_generic": "⚠️ Ada yang gagal di pihak saya — coba lagi.",
  "err_failed_short": "⚠️ Gagal — coba Bantuan/Dukungan.",
  "err_admin_only": "⛔ Khusus admin.", "err_blocked": "⛔ Diblokir.",
  "err_private": "⛔ Bot ini privat.",
  "err_not_yours": "⛔ Bukan filemu.",
  "next": "➡️ Berikutnya", "skip": "⏭ Lewati", "done": "✅ Selesai",
  "step": "Langkah {step}/3",
  "ob1_title": "🔗 Anonn File Link ⚡ 👋 Selamat datang!",
  "ob1": "1️⃣ Kirim file apa saja (≤2 GB)",
  "ob2_title": "2️⃣ Dapatkan link",
  "ob2": "⬇️ Link unduh + ▶️ streaming seketika",
  "ob3_title": "3️⃣ Lainnya",
  "ob3": "📦 Pratinjau ZIP · 🔗 Link Saya · 🧭 Keluarga Anonn",
  "sendfile_body": "👇 Kirim atau teruskan file apa saja (≤2 GB)\n⬇️ Saya balas dengan link unduh +\n     streaming seketika ⚡\n📦 ZIP? Ketuk **Lihat isi ZIP**",
  "topic_getlink": "📤 Dapatkan link",
  "topic_batch": "📦 Banyak file sekaligus",
  "topic_password": "🔐 Link kata sandi",
  "topic_expiry": "⏳ Link kedaluwarsa",
  "topic_mylinks": "🔗 Link saya & cabut",
  "topic_groups": "👥 Grup & saluran",
  "topic_ai": "🤖 AI: ringkas & tanya",
  "topic_support": "💬 Dukungan", "topic_terms": "📜 Ketentuan"},
 "ur": {
  "request_bot": "💡 بوٹ مانگیں / تجاویز",
  "request_bot_prompt": "💡 بوٹ کا کوئی آئیڈیا ہے؟ شرمائیں نہیں — مانگیں! یہ مفت ہے۔ میں وقت پر بنانے کی کوشش کروں گا، لیکن ظاہر ہے کوئی ضمانت نہیں۔ موجودہ بوٹس کے لیے تجاویز بھی خوش آمدید ہیں!\n✍️ اپنے بوٹ کا آئیڈیا ایک پیغام میں بتائیں",
  "request_bot_done": "میں وقت پر بنانے کی کوشش کروں گا، لیکن کوئی ضمانت نہیں — یہ مفت ہے 💡",
  "request_bot_limit": "💡 آپ آج پہلے ہی ایک بوٹ کی درخواست کر چکے ہیں۔\n⏳ دن میں ایک درخواست — کل دوبارہ کوشش کریں۔",
  "request_bot_cancelled": "💡 بوٹ کی درخواست منسوخ کر دی گئی۔",
  "language": "زبان", "choose_language": "اپنی زبان چنیں",
  "welcome": "👇 کوئی فائل بھیجیں (≤2 GB)\n⬇️ ڈاؤن لوڈ + اسٹریم لنک فوراً\n📦 ZIP؟ اندر دیکھیں بٹن دبائیں",
  "welcome_back": "👋 واپسی پر خوش آمدید!\n🔗 {links} لنکس · ⬇️ {downloads} ڈاؤن لوڈز",
  "send_file_link": "📤 فائل بھیجیں — لنک لیں",
  "send_file": "📤 فائل بھیجیں", "my_links": "🔗 میرے لنکس",
  "help": "❓ مدد", "status": "📊 حالت", "support": "💬 سپورٹ",
  "back": "🔙 واپس", "all_bots": "🧭 تمام Anonn بوٹس",
  "top": "🏆 ٹاپ", "share": "📤 شیئر کریں",
  "help_title": "❓ **مدد — آپ کیا کرنا چاہتے ہیں؟**",
  "pick_task": "👇 کوئی کام چنیں", "family": "🧭 Anonn خاندان 👇",
  "family_intro": "تمام Anonn بوٹس، ایک ٹیپ کی دوری پر 👇", "live": "🟢 لائیو", "soon": "🕐 جلد",
  "family_request": "💡 جو چاہیے تھا نہیں ملا؟\n     نیچے مفت میں مانگیں 👇",
  "password_links": "🔐 پاس ورڈ لنکس",
  "password_links_body": "🔑 پاس ورڈ سے لنک محفوظ کریں\n1️⃣ نیچے اپنی کوئی فائل چنیں\n     — یا پہلے نئی فائل بھیجیں\n2️⃣ پاس ورڈ بھیجیں\n🔐 وہ لنک کھولنے پر پہلے پاس ورڈ مانگے گا",
  "password_links_pick": "👇 محفوظ کرنے کے لیے فائل دبائیں",
  "password_links_empty": "📭 ابھی کوئی فائل نہیں — پہلے ایک بھیجیں،\n     پھر یہاں واپس آئیں",
  "all_help_topics": "❓ مدد کے تمام موضوعات",
  "open_support": "💬 سپورٹ کھولیں", "online": "🟢 آن لائن",
  "uptime": "⏱ اپ ٹائم: {time}", "no_links": "📭 ابھی کوئی لنک نہیں",
  "no_links_hint": "👇 مجھے ایک فائل بھیجیں — آپ کا پہلا\n     لنک یہاں آئے گا!",
  "support_prompt": "✍️ اپنا مسئلہ ایک پیغام میں بتائیں\n🎫 میں ایڈمنز کے لیے ٹکٹ کھولوں گا\n↩️ جواب یہیں آئے گا",
  "cancel": "✖️ منسوخ کریں", "retry": "🔁 دوبارہ کوشش کریں",
  "err_generic": "⚠️ میری طرف سے کچھ خراب ہوا — دوبارہ کوشش کریں۔",
  "err_failed_short": "⚠️ کچھ خراب ہوا — مدد/سپورٹ آزمائیں۔",
  "err_admin_only": "⛔ صرف ایڈمن۔", "err_blocked": "⛔ بلاک کر دیا گیا۔",
  "err_private": "⛔ یہ بوٹ پرائیویٹ ہے۔",
  "err_not_yours": "⛔ یہ آپ کی فائل نہیں ہے۔",
  "next": "➡️ اگلا", "skip": "⏭ چھوڑیں", "done": "✅ ہو گیا",
  "step": "مرحلہ {step}/3",
  "ob1_title": "🔗 Anonn File Link ⚡ 👋 خوش آمدید!",
  "ob1": "1️⃣ کوئی فائل بھیجیں (≤2 GB)", "ob2_title": "2️⃣ لنک لیں",
  "ob2": "⬇️ ڈاؤن لوڈ + ▶️ اسٹریم لنک فوراً",
  "ob3_title": "3️⃣ مزید",
  "ob3": "📦 ZIP پیش نظارہ · 🔗 میرے لنکس",
  "sendfile_body": "👇 کوئی فائل بھیجیں یا فارورڈ کریں (≤2 GB)\n⬇️ میں فوراً ڈاؤن لوڈ +\n     اسٹریم لنک بھیجوں گا ⚡\n📦 ZIP؟ پھر **ZIP کے اندر دیکھیں** دبائیں",
  "topic_getlink": "📤 لنک لیں", "topic_batch": "📦 کئی فائلیں ایک ساتھ",
  "topic_password": "🔐 پاس ورڈ لنک",
  "topic_expiry": "⏳ ختم ہونے والا لنک",
  "topic_mylinks": "🔗 میرے لنکس اور منسوخی",
  "topic_groups": "👥 گروپس اور چینلز",
  "topic_ai": "🤖 AI خلاصہ اور سوال", "topic_support": "💬 سپورٹ",
  "topic_terms": "📜 شرائط"},
}

def _norm_lang(lang):
    """Known code or English: unknown/garbage never breaks a screen."""
    return lang if lang in LANG_CODES else "en"

def lang_of(uid):
    users = STORE.get("users", {})
    user = users.get(str(uid), {}) if isinstance(users, dict) else {}
    return _norm_lang(user.get("lang") if isinstance(user, dict)
                      else None)

def set_lang(uid, lang):
    """Manual picker choice: always wins and persists (data.json +
    permanent log via sync); auto-detection never overwrites it."""
    lang = _norm_lang(lang)
    with _lock:
        users = STORE.setdefault("users", {})
        u = users.get(str(uid))
        if not isinstance(u, dict):
            u = users[str(uid)] = {}
        u["lang"] = lang
        save_store(STORE)
    sync_log_async()
    return lang

def lang_from_telegram_code(code):
    """Telegram language_code -> supported base code: es-MX -> es,
    pt-BR -> pt, en-US -> en; unsupported/missing/garbage -> en."""
    if not isinstance(code, str):
        return "en"
    base = code.strip().lower().replace("_", "-").split("-", 1)[0]
    return base if base in LANG_CODES else "en"

def _stored_lang(uid):
    """Persisted valid lang for uid, or None if never set/invalid."""
    users = STORE.get("users", {})
    user = users.get(str(uid)) if isinstance(users, dict) else None
    lang = user.get("lang") if isinstance(user, dict) else None
    return lang if lang in LANG_CODES else None

def _set_lang_if_missing(uid, lang):
    """Seed lang only if still unset, rechecked under the lock so a
    manual pick racing detection is never overwritten. Persists
    like set_lang: data.json + permanent-log sync."""
    lang = _norm_lang(lang)
    with _lock:
        stored = _stored_lang(uid)
        if stored is not None:
            return stored
        users = STORE.setdefault("users", {})
        u = users.get(str(uid))
        if not isinstance(u, dict):
            u = users[str(uid)] = {}
        u["lang"] = lang
        save_store(STORE)
    sync_log_async()
    return lang

# uid -> ts of last detection attempt that found no Telegram code.
# Only those users are cached: a stored lang short-circuits before
# any sender fetch, so get_sender runs at most once per new user
# (plus one retry/hour if Telegram gave us no code at all).
_lang_seed_attempted = {}
_LANG_SEED_RETRY_SECONDS = 3600

def _sender_lang_code(sender):
    """lang_code off a Telethon sender entity (language_code alias
    and plain dicts tolerated); None when absent/blank."""
    if isinstance(sender, dict):
        code = sender.get("lang_code") or sender.get("language_code")
    else:
        code = getattr(sender, "lang_code", None) \
            or getattr(sender, "language_code", None)
    return code.strip() if isinstance(code, str) and code.strip() \
        else None

async def ensure_default_lang(event):
    """First-contact default: seed the user's language from their
    Telegram language_code (sender entity lang_code) when they have
    no stored lang yet, before the handler renders anything. A
    stored/manual lang is never touched and costs no get_sender
    call. No code from Telegram -> leave unset (English renders
    meanwhile, picker still works) and cache the attempt so the
    sender is not refetched on every message. Returns the
    stored/seeded lang, or None if still unset."""
    uid = getattr(event, "sender_id", None)
    if not isinstance(uid, int) or isinstance(uid, bool) or uid <= 0:
        return None  # channel/anonymous posts are not a user
    stored = _stored_lang(uid)
    if stored is not None:
        return stored
    now = time.time()
    attempted = _lang_seed_attempted.get(uid)
    if attempted is not None \
            and now - attempted < _LANG_SEED_RETRY_SECONDS:
        return None
    code = _sender_lang_code(getattr(event, "sender", None))
    if code is None:
        get_sender = getattr(event, "get_sender", None)
        if not callable(get_sender):
            return None  # nothing to fetch from; cheap to retry
        try:
            sender = await get_sender()
        except Exception:
            return None  # transient: retry on a later message
        code = _sender_lang_code(sender)
        if code is None and sender is None:
            return None
    if code is None:
        if len(_lang_seed_attempted) > 10000:
            for _old in list(_lang_seed_attempted)[:5000]:
                _lang_seed_attempted.pop(_old, None)
        _lang_seed_attempted[uid] = now
        return None
    _lang_seed_attempted.pop(uid, None)
    return _set_lang_if_missing(uid, lang_from_telegram_code(code))

def tr(lang, key, **fmt):
    """Translate `key` for language code `lang`; missing key or
    unknown language falls back to English, then to the key itself."""
    text = STRINGS.get(_norm_lang(lang), {}).get(key) \
        or STRINGS["en"].get(key) or key
    if fmt:
        try:
            return text.format(**fmt)
        except (KeyError, IndexError, ValueError):
            return text
    return text

def tu(uid, key, **fmt):
    """tr() in the user's saved language (uid None = English)."""
    return tr(lang_of(uid) if uid is not None else "en", key, **fmt)

def lang_flag(lang):
    lang = _norm_lang(lang)
    return next(flag for code, flag, _name in LANGS if code == lang)

def language_button(uid):
    return Button.inline(
        f"🌐 {tu(uid, 'language')} {lang_flag(lang_of(uid))}",
        b"ui:lang")

def lang_picker_view(uid):
    """Flag + native-name buttons, 2 per row, ✅ on the current
    language, standard 🔙 Back (ui:home) underneath."""
    current = lang_of(uid)
    buttons = []
    for i in range(0, len(LANGS), 2):
        row = []
        for code, flag, name in LANGS[i:i + 2]:
            label = f"{flag} {name}" + (" ✅" if code == current
                                         else "")
            row.append(Button.inline(
                label, f"ui:lang:{code}".encode()))
        buttons.append(row)
    text = (f"🌐 **{tu(uid, 'language')}**\n{SEP}\n"
            f"👇 {tu(uid, 'choose_language')}")
    return text, with_back(buttons, uid)
def top_view(uid):
    c = _log_index()["ext"]  # maintained incrementally, no scan
    lines=["🏆 **Top file types**",SEP]
    if not c: lines.append("No links yet — be first! 📤")
    for i,(k,v) in enumerate(c.most_common(10),1):
        lines.append(f"{i}. .{k} {'█'*min(10,v)} {v}")
    return "\n".join(lines), with_back(
        [[Button.url(tu(uid, "share"),
                     share_bot_url("src_share_top"))]], uid)
def onboarding_view(uid,step=1):
    step=min(max(step,1),3)
    title=tu(uid,f"ob{step}_title"); body=tu(uid,f"ob{step}")
    btns=[]
    if step<3: btns.append([Button.inline(tu(uid,"next"),f"ob:{step+1}".encode()),Button.inline(tu(uid,"skip"),b"ob:skip")])
    else: btns.append([Button.inline(tu(uid,"done"),b"ob:done")])
    if step>1: btns.append([Button.inline(tu(uid,"back"),f"ob:{step-1}".encode())])
    btns.append([language_button(uid)])
    return f"{title}\n{SEP}\n{body}\n\n{tu(uid,'step',step=step)}",btns

def start_view(user_id):
    """Short, button-first. Returning users get their own numbers."""
    # Clean grid: max 2 buttons per row, full-width only for the
    # primary action and the family catalog. Help (ui:help) and
    # All Anonn Bots (ui:family) are distinct screens. The free-bot
    # request tile lives ONLY on the family screen, not here.
    # Support lives inside Help (topic + open-support), not here.
    buttons = [
        [Button.inline(tu(user_id, "send_file_link"), b"ui:sendfile")],
        [Button.inline(tu(user_id, "password_links"), b"ui:password"),
         Button.inline(tu(user_id, "my_links"), b"ui:mylinks")],
        [Button.inline(tu(user_id, "help"), b"ui:help"),
         Button.inline(tu(user_id, "status"), b"ui:status")],
        # No 🏆 Top on start/home — /top stays a hidden command
        # (handler + ui:top callback unchanged). Balanced pairs;
        # full-width rows are the primary action + catalog only.
        [Button.url(tu(user_id, "share"),
                    share_bot_url("src_share_start")),
         language_button(user_id)],
        [Button.inline(tu(user_id, "all_bots"), b"ui:family")],
    ]
    extras = []
    if ai_enabled():
        extras.append(Button.inline("🤖 Ask AI", b"ui:ai"))
    if is_admin(user_id):
        extras.append(Button.inline("👑 Admin Panel", b"adm:home"))
    for i in range(0, len(extras), 2):
        buttons.append(extras[i:i + 2])
    lang = lang_of(user_id)
    if lang == "ur":
        text=("🔗 **Anonn File Link ⚡**\n"+SEP+"\n"+tu(user_id,"welcome"))
    elif lang != "en":
        text = ("🔗 **Anonn File Link ⚡**\n" f"{SEP}\n")
        if is_returning(user_id):
            st = own_stats(user_id)
            text += (tu(user_id, "welcome_back", links=st["links"],
                        downloads=st["downloads"])
                     + f"\n{SEP}\n")
        text += tu(user_id, "welcome")
    elif is_returning(user_id):
        st = own_stats(user_id)
        text = ("🔗 **Anonn File Link ⚡**\n"
                f"{SEP}\n"
                "👋 Welcome back!\n"
                f"🔗 {st['links']} links · "
                f"⬇️ {st['downloads']} downloads\n"
                f"{SEP}\n"
                "👇 **Send any file** (≤2 GB)\n"
                "⬇️ Download + stream link\n"
                "📦 ZIP? Preview inside, link single files")
    else:
        text = ("🔗 **Anonn File Link ⚡**\n"
                f"{SEP}\n"
                "👇 **Send any file** (≤2 GB)\n"
                "⬇️ Download + stream link\n"
                "▶️ Videos get a watch page\n"
                f"{SEP}\n"
                "🚫 No force-subscribe · ⏳ 24-hour links\n"
                "📦 ZIP? Preview inside, link single files")
    return text, strip_back(buttons)  # root: never a Back

HELP_TOPICS = {
    "getlink": ("📤 Get a link",
                "1️⃣ Send or forward any file (≤2 GB)\n"
                "2️⃣ Get a direct download link instantly\n"
                "▶️ Videos/audio also get a Watch page\n"
                "🚫 No force-subscribe · no commands to learn\n"
                "⏳ Links expire after 24 hours"),
    "batch": ("📦 Batch many files",
              "📂 Send files quickly together (auto-batch)\n"
              "   — or /batch, then tap Finish ✅\n"
              "🔗 One message with all links\n"
              "🎬 Playlist page + 🎵 .m3u for VLC/MX"),
    "password": ("🔐 Password link",
                 "1️⃣ On a link message: ➕ More options\n"
                 "2️⃣ Tap 🔐 Password Link\n"
                 "3️⃣ Send the password\n"
                 "🔑 Opening that link asks for it first"),
    "expiry": ("⏳ Expiring link",
               "1️⃣ On a link message: ➕ More options\n"
               "2️⃣ Tap ⏳ Expiry\n"
               "3️⃣ Pick 1 hour, 24 hours or 7 days"),
    "mylinks": ("🔗 My links & revoke",
                "🔗 /mylinks — your latest links + counts\n"
                "🚫 Revoke kills a link (asks first)\n"
                "♻️ Restore brings it back"),
    "groups": ("👥 Groups & channels",
               "👥 Groups: reply to a file with /link\n"
               f"     or mention @{BOT_USERNAME}\n"
               "📣 Channels: add me as admin, then\n"
               "     post /enablechannel there\n"
               "⬇️ New file posts get Download/Watch\n"
               "     buttons automatically\n"
               f"✨ Anywhere: type @{BOT_USERNAME} inline"),
    "ai": ("🤖 AI summarize & ask",
           "🤖 Small text/PDF: tap Summarize\n"
           "💬 /ai <question> — ask anything\n"
           "⏳ Daily caps apply\n"
           "⚠️ AI answers may be wrong — verify"),
    "support": ("💬 Support",
                "💬 /support, then describe the problem\n"
                "🎫 You get a ticket ID\n"
                "↩️ An admin replies right here"),
    "terms": ("📜 Terms", None),  # filled from terms_text()
}

def terms_text():
    return (f"📜 **Terms — Anonn File Link**\n{SEP}\n"
            "• This bot only creates links to files you send it.\n"
            "• 🚫 No 18+/adult content.\n"
            "• 🚫 No copyrighted material you don't have rights to share.\n"
            "• 🚫 Nothing illegal, harmful, or spam.\n"
            "• You are fully responsible for your files and links.\n"
            "• Abuse may get you banned and content reported/removed."
            + ("\n• 🤖 AI features send the text you ask about to a "
               "third-party AI provider; don't submit sensitive or "
               "personal information. AI output may be wrong."
               if ai_enabled() else ""))

def help_view(uid=None):
    """Help ONLY: task index, one button per task, 2 per row.
    The bot catalog lives on its own family screen (ui:family);
    no cross-promo and no free-bot tile here."""
    keys = [k for k in HELP_TOPICS if k != "ai" or ai_enabled()]
    buttons = [[Button.inline(tu(uid, f"topic_{k}"),
                              f"ui:help:{k}".encode())
                for k in keys[i:i + 2]] for i in range(0, len(keys), 2)]
    text = (tu(uid, "help_title") + "\n"
            f"{SEP}\n"
            + tu(uid, "pick_task"))
    buttons.append([Button.inline(tu(uid, "send_file"), b"ui:sendfile")])
    return text, with_back(buttons, uid)

def family_view(uid=None):
    """🧭 All Anonn Bots: its OWN catalog screen (ui:family),
    separate from Help. Every BOTS entry with tagline, live/soon
    status and a URL button (2 per row); the free-bot request
    tile sits here — and only here — above the single Back."""
    lines = [f"**{tu(uid, 'all_bots')}**", SEP,
             tu(uid, "family_intro"), SEP]
    buttons, row = [], []
    for entry in BOTS:
        status = tu(uid, "live" if entry.get("status") == "live"
                    else "soon")
        lines.append(f"{entry.get('emoji', '🤖')} "
                     f"**{entry.get('name', '')}** — {status}")
        if entry.get("tagline"):
            lines.append(f"     {entry['tagline']}")
        short = str(entry.get("name", "")).removeprefix("Anonn ")
        label = f"{entry.get('emoji', '🤖')} {short}"
        if entry.get("id") == SELF_BOT_ID:
            label += " ✅"
        elif entry.get("status") == "soon":
            label += f" · {tu(uid, 'soon').split(' ', 1)[-1]}"
        row.append(Button.url(
            label, bot_url(entry, "src_filelink_family")))
        if len(row) == 2:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)
    lines += [SEP, tu(uid, "family_request")]
    buttons.append(request_bot_button(uid))
    return "\n".join(lines), with_back(buttons, uid)

def help_topic_view(topic, uid=None):
    _en_title, body = HELP_TOPICS.get(topic, HELP_TOPICS["getlink"])
    title = tu(uid, f"topic_{topic}") \
        if topic in HELP_TOPICS else tu(uid, "topic_getlink")
    if topic == "terms":
        text = terms_text()
    else:
        text = f"❓ **{title}**\n{SEP}\n{body}"
    buttons = []
    buttons.append([Button.inline(tu(uid, "all_help_topics"), b"ui:help"),
                    Button.inline(tu(uid, "send_file"), b"ui:sendfile")])
    if topic == "support":
        buttons[-1][1] = Button.inline(tu(uid, "open_support"),
                                       b"ui:support")
    if topic == "mylinks":
        buttons[-1][1] = Button.inline(tu(uid, "my_links"),
                                       b"ui:mylinks")
    return text, with_back(buttons, uid)

def status_text(user_id=None):
    """User-centred: non-admins see only their own numbers.
    Admins additionally see global totals."""
    lines = ["⚡ **Anonn File Link — "
             + tu(user_id, "status").split(" ", 1)[-1] + "**", SEP,
             tu(user_id, "online"),
             tu(user_id, "uptime", time=_uptime())]
    if user_id is not None:
        st = own_stats(user_id)
        lines += [SEP,
                  f"🔗 Your links: {st['links']} · "
                  f"📦 {human_size(st['bytes'])}",
                  f"⬇️ {st['downloads']} downloads",
                  f"▶️ {st['streams']} streams"]
        if not is_admin(user_id):
            used = len(rate_hits(user_id))
            lines.append(f"⏳ Rate: {used}/{RATE_LIMIT} files per "
                         f"{human_duration(RATE_WINDOW)}")
            if ai_enabled():
                lines.append(f"🤖 AI today: {ai_usage_today(user_id)}/"
                             f"{ai_daily_cap(user_id)}")
            if used:
                reset = rate_reset_time(user_id)
                lines.append(
                    f"🕘 Next slot frees "
                    f"{human_eta(reset - time.time())} "
                    f"({pkt_time(reset, with_date=False)})")
    if user_id is not None and is_admin(user_id):
        users = STORE.get("users", {})
        total_files = sum(u.get("files", 0) for u in users.values())
        total_bytes = sum(u.get("bytes", 0) for u in users.values())
        downloads = sum(c.get("d", 0)
                        for c in STORE.get("counts", {}).values())
        streams = sum(c.get("s", 0)
                      for c in STORE.get("counts", {}).values())
        lines += [SEP, "👑 **Global (admin)**",
                  f"👥 {len(users)} users",
                  f"📂 {total_files} files · 📦 {human_size(total_bytes)}",
                  f"⬇️ {downloads} downloads · ▶️ {streams} streams"]
        cache = meta_cache_status()
        lines.append(
            f"⚡ Meta cache: {cache['size']}/{cache['max']} files · "
            f"{cache['hits']} hits · {cache['misses']} misses · "
            f"{cache['prefetches']} prefetches")
        if EXTRA_BOT_TOKENS:
            pool = pool_status()
            lines.append(
                f"🔀 Stream pool: {pool['healthy']}/{pool['total']} "
                f"lanes healthy ({pool['connected']}/"
                f"{pool['configured']} extra connected)")
    return "\n".join(lines)

def status_view(user_id):
    buttons = [[Button.inline(tu(user_id, "my_links"), b"ui:mylinks"),
                Button.inline(tu(user_id, "help"), b"ui:help")]]
    if is_admin(user_id):
        buttons.append([Button.inline("👑 Admin Panel", b"adm:home")])
    return status_text(user_id), with_back(buttons, user_id)

def mylinks_view(user_id):
    mine = _latest_user_entries(user_id, 10, need_chat=True)
    if not mine:
        return (f"**{tu(user_id, 'my_links')}**\n"
                f"{SEP}\n"
                + tu(user_id, "no_links") + "\n"
                + tu(user_id, "no_links_hint"),
                with_back([[Button.inline(tu(user_id, "send_file"),
                                          b"ui:sendfile"),
                            Button.inline(tu(user_id, "help"),
                                          b"ui:help")]], user_id))
    lines = [f"**{tu(user_id, 'my_links')}** (latest 10)", SEP]
    buttons = []
    for i, e in enumerate(mine, 1):
        meta = {"chat_id": e["chat_id"], "message_id": e["message_id"],
                "name": e["file"], "size": e["size"], "mime": e.get("mime"),
                "exp": e.get("exp")}
        d, s = hit_counts(meta)
        revoked = is_revoked(meta)
        lines.append(
            f"{i}. {'🚫' if revoked else '📄'} "
            f"**{md_escape(e['file'])}**\n"
            f"     📦 {human_size(e['size'])} · "
            f"⬇️ {d} downloads · ▶️ {s} streams"
            + (" · **revoked**" if revoked else ""))
        row = []
        if PUBLIC_BASE_URL and not revoked:
            row.append(Button.url(
                f"⬇️ {_short(e['file'], 30)}", direct_link(meta)))
            row.append(Button.inline(
                "🚫 Revoke",
                f"my:revoke:{e['chat_id']}:{e['message_id']}".encode()))
        elif revoked:
            row.append(Button.inline(
                "♻️ Restore",
                f"my:restore:{e['chat_id']}:{e['message_id']}".encode()))
        if row:
            buttons.append(row)
    buttons.append([Button.inline(tu(user_id, "send_file"),
                                  b"ui:sendfile")])
    return "\n".join(lines), with_back(buttons, user_id)


def password_links_view(uid=None):
    """🔐 Password Links (from the start panel): explains the
    feature and wires straight into it — tap a recent file to
    set its password via the existing opt:pw flow (ownership is
    re-checked in the callback). One Back, last row."""
    mine = _latest_user_entries(uid, 5, need_chat=True) \
        if uid is not None else []
    lines = [f"**{tu(uid, 'password_links')}**", SEP,
             tu(uid, "password_links_body")]
    buttons = []
    if mine:
        lines += [SEP, tu(uid, "password_links_pick")]
        for e in mine:
            buttons.append([Button.inline(
                _short(f"🔐 {e['file']}", 40),
                f"opt:pw:{e['chat_id']}:{e['message_id']}".encode())])
    else:
        lines += [SEP, tu(uid, "password_links_empty")]
    buttons.append([Button.inline(tu(uid, "send_file"),
                                  b"ui:sendfile"),
                    Button.inline(tu(uid, "my_links"),
                                  b"ui:mylinks")])
    return "\n".join(lines), with_back(buttons, uid)

def _entry_day(e):
    return pkt_day(e.get("ts") or e.get("time"))

def _sparkline(values):
    """Unicode block sparkline; flat/empty series stay readable."""
    vals = [max(0, v or 0) for v in values]
    if not vals or max(vals) == 0:
        return "▁" * len(vals)
    blocks = "▁▂▃▄▅▆▇█"
    top = max(vals)
    return "".join(blocks[min(7, int(v / top * 7.999))] for v in vals)

_dashboard_cache = (None, 0.0, None)  # (key, monotonic ts, result)

def dashboard_stats(now=None):
    """Today (PKT), failures, sources, 7/30-day activity, WoW,
    top files, open tickets / last broadcast. Single pass over
    the log (was 7 full scans); all legacy keys preserved.
    Cached <=10s: admin-panel refresh taps shouldn't rescan the
    whole history; the key covers log/users/counts identity+size,
    hit/failure generation, tickets/broadcasts/blocked/revoked
    sizes and the PKT day, so real changes show immediately."""
    global _dashboard_cache
    now = time.time() if now is None else now
    _key = (_pkt_day_num(now), id(STORE.get("log")),
            len(STORE.get("log", [])), id(STORE.get("users")),
            len(STORE.get("users", {})), id(STORE.get("counts")),
            len(STORE.get("counts", {})), _store_gen,
            STORE.get("failures", 0),
            len(STORE.get("tickets", [])),
            len(STORE.get("broadcasts", [])),
            len(STORE.get("blocked", [])),
            len(STORE.get("revoked", [])))
    _cached_key, _cached_at, _cached = _dashboard_cache
    if _cached is not None and _cached_key == _key and \
            time.monotonic() - _cached_at < 10:
        return dict(_cached)
    today = pkt_day(now)
    users, log = STORE.get("users", {}), STORE.get("log", [])
    base = pkt_dt(now)
    day_index = {(base - timedelta(days=i)).strftime("%Y-%m-%d"): i
                 for i in range(30)}  # 0=today … 29
    # [files, bytes, {user_ids}] per day offset 0=today..29
    buckets = [[0, 0, set()] for _ in range(30)]
    today_num = _pkt_day_num(now)
    for e in log:
        ts = e.get("ts")
        if isinstance(ts, (int, float)) and ts:
            i = today_num - int((ts + 18000) // 86400)
            if not 0 <= i < 30:
                continue
        else:  # legacy entries with only a time string
            i = day_index.get(_entry_day(e))
            if i is None:
                continue
        b = buckets[i]
        b[0] += 1
        b[1] += e.get("size") or 0
        b[2].add(str(e.get("user_id")))
    def _window(days, offset=0):
        sel = buckets[offset:offset + days]
        return {"files": sum(b[0] for b in sel),
                "bytes": sum(b[1] for b in sel),
                "users": len(set().union(
                    *(b[2] for b in sel))) if sel else 0}
    last7w, prev7w = _window(7), _window(7, 7)
    last30w = _window(30)
    hits_by_day = STORE.get("hits_by_day", {})
    def _hits(days):
        d = s_ = 0
        for i in range(days):
            day = (base - timedelta(days=i)).strftime("%Y-%m-%d")
            h = hits_by_day.get(day, {})
            d += h.get("d", 0); s_ += h.get("s", 0)
        return d, s_
    d7, s7 = _hits(7)
    hits = hits_by_day.get(today, {})
    fails_today_map = STORE.get("failures_by_day", {}).get(today, {})
    sources, new_today = Counter(), []
    total_files = total_bytes = 0
    for u in users.values():
        sources[u.get("source") or "direct"] += 1
        total_files += u.get("files", 0)
        total_bytes += u.get("bytes", 0)
        first_ts = u.get("first_ts")
        if isinstance(first_ts, (int, float)) and first_ts:
            if _pkt_day_num(first_ts) == today_num:
                new_today.append(u)
        elif pkt_day(u.get("first")) == today:
            new_today.append(u)
    days = []
    for i in range(6, -1, -1):
        day = (base - timedelta(days=i)).strftime("%Y-%m-%d")
        days.append({"day": day, "files": buckets[i][0],
                     "users": len(buckets[i][2]),
                     "bytes": buckets[i][1]})
    # Top files by downloads+streams (counts joined to log names
    # via the by-file index; nlargest instead of sorting all counts).
    def _top_name(key):
        chat, _, msg = key.rpartition("_")
        entries = _file_log_entries(chat, msg)
        if entries and entries[-1].get("chat_id") is not None:
            return entries[-1].get("file")
        return key
    total_downloads = total_streams = 0
    candidates = []
    for idx, (k, c) in enumerate(STORE.get("counts", {}).items()):
        d, s_ = c.get("d", 0), c.get("s", 0)
        total_downloads += d
        total_streams += s_
        if d + s_ > 0:
            # -idx keeps insertion order on ties, like sorted()
            candidates.append((d + s_, -idx, k, d, s_))
    top_files = [
        {"file": _top_name(k), "downloads": d, "streams": s_,
         "total": total}
        for total, _neg_idx, k, d, s_ in heapq.nlargest(5, candidates)]
    broadcasts = STORE.get("broadcasts", [])
    wow = None
    if prev7w["files"]:
        wow = round((last7w["files"] - prev7w["files"])
                    / prev7w["files"] * 100)
    _result = {
        "today": today,
        "users_today": len(buckets[0][2]),
        "new_users_today": len(new_today),
        "returning_today": max(
            0, len(buckets[0][2]) - len(new_today)),
        "files_today": buckets[0][0],
        "bytes_today": buckets[0][1],
        "downloads_today": hits.get("d", 0),
        "streams_today": hits.get("s", 0),
        "failures": STORE.get("failures", 0),
        "failures_today": sum(fails_today_map.values()),
        "failure_kinds_today": Counter(
            fails_today_map).most_common(3),
        "sources": sources.most_common(5),
        "sources_today": Counter(
            (u.get("source") or "direct")
            for u in new_today).most_common(5),
        "last7": days,
        "spark7": _sparkline([d["files"] for d in days]),
        "files_7d": last7w["files"], "users_7d": last7w["users"],
        "bytes_7d": last7w["bytes"],
        "downloads_7d": d7, "streams_7d": s7,
        "files_prev7d": prev7w["files"],
        "wow_files_pct": wow,
        "files_30d": last30w["files"],
        "users_30d": last30w["users"],
        "top_files": top_files,
        "open_tickets": sum(
            1 for t in STORE.get("tickets", [])
            if t.get("status") == "open"),
        "blocked_users": len(STORE.get("blocked", [])),
        "revoked_links": len(STORE.get("revoked", [])),
        "last_broadcast": broadcasts[-1] if broadcasts else None,
        "total_users": len(users),
        "total_files": total_files,
        "total_bytes": total_bytes,
        "total_downloads": total_downloads,
        "total_streams": total_streams,
    }
    _dashboard_cache = (_key, time.monotonic(), _result)
    return dict(_result)

def admin_report():
    """Clean user-wise log: one section per user, their files under them.
    Times shown in PKT."""
    users = STORE.get("users", {})
    total_files = sum(u.get("files", 0) for u in users.values())
    total_bytes = sum(u.get("bytes", 0) for u in users.values())
    lines = [
        "👑 **Admin — Anonn File Link**",
        f"👥 {len(users)} users · 📂 {total_files} files · 📦 {human_size(total_bytes)}",
        "━━━━━━━━━━━━━━━",
    ]
    if not users:
        lines.append("Nobody has used it yet.")
    ranked = sorted(users.items(),
                    key=lambda kv: kv[1].get("files", 0), reverse=True)
    for uid, u in ranked[:10]:
        handle = f" (@{u['username']})" if u.get("username") else ""
        lines.append(f"👤 **{md_escape(u.get('name', uid))}**{handle}")
        lines.append(
            f"   {u.get('files', 0)} files · {human_size(u.get('bytes', 0))} · "
            f"last {pkt_time(u.get('last_ts') or u.get('last'))}")
        mine = _latest_user_entries(uid, 5)
        for e in mine:
            lines.append(f"   📄 {md_escape(e.get('file'))} "
                         f"({human_size(e.get('size'))}) — "
                         f"{pkt_time(e.get('ts') or e.get('time'))}")
        lines.append("")
    return "\n".join(lines)

# ------------------------------------------------------- Admin panel UI
# One panel message edited in place per tap, breadcrumbs, pagination.

def _short(text, n=38):
    text = str(text if text is not None else "")
    return text if len(text) <= n else text[:n - 1] + "…"

def _page_nav(prefix, page, pages):
    nav = []
    if page > 0:
        nav.append(Button.inline("⬅️ Prev", f"{prefix}:{page-1}".encode()))
    nav.append(Button.inline(f"📄 {page+1}/{pages}",
                             f"{prefix}:{page}".encode()))
    if page < pages - 1:
        nav.append(Button.inline("➡️ Next", f"{prefix}:{page+1}".encode()))
    return nav

def _local_metrics():
    """This host (Render) live CPU/RAM/GPU, cheap /proc reads."""
    m = {"cpu_pct": None, "ram_used_mb": None,
         "ram_total_mb": None, "gpu_pct": None}
    try:
        m["cpu_pct"] = round(min(100, os.getloadavg()[0]
                                 / max(1, os.cpu_count() or 1) * 100), 1)
    except Exception:
        pass
    try:
        d = {}
        with open("/proc/meminfo") as fh:
            for line in fh:
                k, v = line.split(":", 1)
                d[k] = int(v.split()[0]) // 1024
        m["ram_total_mb"] = d.get("MemTotal")
        m["ram_used_mb"] = d["MemTotal"] - d.get("MemAvailable", 0)
    except Exception:
        rss = rss_bytes()
        m["ram_used_mb"] = rss // (1024 * 1024) if rss else None
    try:
        import subprocess
        out = subprocess.run(
            ["nvidia-smi", "--query-gpu=utilization.gpu",
             "--format=csv,noheader,nounits"],
            capture_output=True, text=True, timeout=2)
        if out.returncode == 0 and out.stdout.strip():
            m["gpu_pct"] = float(out.stdout.splitlines()[0])
    except Exception:
        pass
    return m

def _fmt_metric(v, suffix="%"):
    return "—" if v is None else f"{v:g}{suffix}"

def fetch_workers(timeout=3):
    """Live workers from Manager GET /workers; [] if unset/down.
    Never raises — Servers view must open even if Manager is dead."""
    if not MANAGER_URL:
        return []
    try:
        req = urllib.request.Request(MANAGER_URL + "/workers")
        if ORCHESTRATOR_SECRET:
            req.add_header("Authorization",
                           f"Bearer {ORCHESTRATOR_SECRET}")
        with urllib.request.urlopen(req, timeout=timeout) as r:
            data = json.loads(r.read().decode() or "{}")
        return data.get("workers") or []
    except Exception:
        return []

def admin_servers(workers=None):
    """Owner-only 🖥 Servers: live workers, CPU/RAM/GPU if the
    host reports it, active downloads, overloaded. Simple."""
    if workers is None:
        workers = fetch_workers()
    dl = _dl_gate.status()
    lines = ["🖥 **Servers**", "Panel > Servers", "━━━━━━━━━━━━━━━",
             f"⬇️ Downloads now: **{dl['active']}**"
             + ("  ⚠️ **OVERLOADED** — slow speed" if dl["overloaded"]
                else "  🟢 OK")]
    m = _local_metrics()
    ram = (f"{m['ram_used_mb']}/{m['ram_total_mb']} MB"
           if m["ram_used_mb"] is not None and m["ram_total_mb"]
           else _fmt_metric(m["ram_used_mb"], " MB"))
    lines.append(f"\n**This bot (Render)** 🟢\n"
                 f"   CPU {_fmt_metric(m['cpu_pct'])} · RAM {ram} · "
                 f"GPU {_fmt_metric(m['gpu_pct'])}")
    if not workers:
        lines.append("\nWorkers: not connected yet "
                     "(set MANAGER_URL when Manager is live).")
    for w in workers:
        if w.get("id") == "render-1":
            continue  # shown above as this bot
        if not w.get("enabled"):
            icon, state = "⚪", "not deployed"
        elif w.get("circuit_open"):
            icon, state = "🔴", "benched (failover)"
        elif w.get("healthy"):
            icon, state = "🟢", "live"
        elif w.get("healthy") is False:
            icon, state = "🔴", "down"
        else:
            icon, state = "🟡", "unknown"
        wram = (f"{w['ram_used_mb']}/{w.get('ram_total_mb') or w.get('ram_mb')} MB"
                if w.get("ram_used_mb") is not None
                else f"—/{w.get('ram_mb', '—')} MB")
        lines.append(
            f"\n**{md_escape(w.get('provider') or w.get('id'))}** "
            f"{icon} {state}"
            + (" ⚠️ OVERLOADED" if w.get("overloaded") else "")
            + f"\n   CPU {_fmt_metric(w.get('cpu_pct'))} · RAM {wram} · "
              f"GPU {_fmt_metric(w.get('gpu_pct'))}"
            + f"\n   Jobs {w.get('active', 0)}/{w.get('max_concurrent', '—')}"
              f" · ⬇️ {w.get('active_downloads') if w.get('active_downloads') is not None else '—'}")
    buttons = [[Button.inline("🔄 Refresh", b"adm:servers")],
               [Button.inline("🔙 Panel", b"adm:home")]]
    return "\n".join(lines), buttons

def admin_home(uid=None):
    st = dashboard_stats()
    src = " · ".join(f"{md_escape(k)} {v}" for k, v in st["sources"]) \
        or "none yet"
    week = "\n".join(f"   {d['day'][5:]}: 📂 {d['files']} · 👥 {d['users']}"
                     for d in st["last7"])
    wow = (f" ({st['wow_files_pct']:+d}% vs prev 7d)"
           if st.get("wow_files_pct") is not None else "")
    kinds = " · ".join(f"{md_escape(k)} {v}"
                        for k, v in st["failure_kinds_today"])
    top = "\n".join(
        f"   ⬇️{f['downloads']} ▶️{f['streams']} "
        f"{md_escape(_short(f['file'], 34))}"
        for f in st["top_files"][:3]) or "   none yet"
    last_bc = st.get("last_broadcast")
    bc_line = (f"📣 Last broadcast: ✅{last_bc.get('sent', 0)}/"
               f"{last_bc.get('total', 0)} · "
               f"{pkt_time(last_bc.get('ts'))}"
               + (" · 🛑 stopped" if last_bc.get("stopped") else "")
               ) if last_bc else "📣 Last broadcast: none yet"
    text = ("👑 **Admin Panel — Anonn File Link**\n"
            "Panel\n━━━━━━━━━━━━━━━\n"
            f"👥 **{st['total_users']}** users   📂 **{st['total_files']}** files   "
            f"📦 **{human_size(st['total_bytes'])}**\n"
            f"📅 **Today ({st['today']} PKT):** 👥 {st['users_today']} active "
            f"({st['new_users_today']} new) · 📂 {st['files_today']} files · "
            f"⬇️ {st['downloads_today']} downloads · ▶️ {st['streams_today']} streams\n"
            f"⚠️ Failures: {st['failures']} total · {st['failures_today']} today"
            + (f" ({kinds})" if kinds else "") + "\n"
            f"🧭 Sources: {src}\n"
            f"{ai_admin_line()}\n"
            f"{owner_dm_admin_line()}\n"
            f"📈 **Last 7 days** {st['spark7']} — 📂 {st['files_7d']} files{wow} · "
            f"👥 {st['users_7d']} active · ⬇️ {st['downloads_7d']} · "
            f"▶️ {st['streams_7d']} · 📦 {human_size(st['bytes_7d'])}\n"
            f"🗓 **30d:** 📂 {st['files_30d']} files · 👥 {st['users_30d']} active · "
            f"🎫 {st['open_tickets']} open tickets · 🚫 {st['blocked_users']} blocked · "
            f"🔗 {st['revoked_links']} revoked\n"
            f"{bc_line}\n"
            f"🏆 **Top files** (downloads · streams)\n{top}\n"
            f"{week}\n"
            "━━━━━━━━━━━━━━━\nPick a section 👇")
    buttons = [
        [Button.inline(f"👥 Users ({st['total_users']})", b"adm:users:0"),
         Button.inline("🕘 Recent Files", b"adm:recent:0")],
        [Button.inline("📣 Broadcast", b"adm:broadcast"),
         Button.inline("🔍 Search", b"adm:search")],
        [Button.inline("🔄 Refresh", b"adm:home")],
    ]
    if uid in ADMIN_IDS:  # owner only, not promoted admins
        buttons.insert(2, [Button.inline("🖥 Servers", b"adm:servers")])
    return text, with_back(buttons)

def admin_users(page=0, per_page=8):
    users = STORE.get("users", {})
    ranked = sorted(users.items(),
                    key=lambda kv: kv[1].get("files", 0), reverse=True)
    chunk, page, pages = paginate(ranked, page, per_page)
    lines = ["👥 **Users**", "Panel > Users", "━━━━━━━━━━━━━━━",
             f"Page {page+1}/{pages} · {len(ranked)} users"]
    buttons = []
    for uid, u in chunk:
        handle = f" @{u['username']}" if u.get("username") else ""
        lines.append(f"👤 **{md_escape(u.get('name', uid))}**{handle} — "
                     f"{u.get('files', 0)} files · {human_size(u.get('bytes', 0))}")
        buttons.append([Button.inline(
            _short(f"👤 {u.get('name', uid)} · {u.get('files', 0)} files"),
            f"adm:u:{uid}".encode())])
    if not ranked:
        lines.append("Nobody has used it yet.")
    if pages > 1:
        buttons.append(_page_nav("adm:users", page, pages))
    buttons.append([Button.inline("🔙 Panel", b"adm:home")])
    return "\n".join(lines), buttons

def _file_button(e):
    return [Button.inline(
        _short(f"📄 {e.get('file')} ({human_size(e.get('size'))})"),
        f"adm:f:{e.get('chat_id')}:{e.get('message_id')}".encode())]

def admin_user(uid, page=0, per_page=8):
    uid = str(uid)
    u = STORE.get("users", {}).get(uid, {})
    mine = list(reversed(_user_log_entries(uid)))
    chunk, page, pages = paginate(mine, page, per_page)
    handle = f" (@{u['username']})" if u.get("username") else ""
    name = u.get("name", uid)
    lines = [f"👤 **{md_escape(name)}**{handle}",
             f"Panel > Users > {md_escape(name)}", "━━━━━━━━━━━━━━━",
             f"📂 {u.get('files', 0)} files · 📦 {human_size(u.get('bytes', 0))}",
             f"🕘 Last: {pkt_time(u.get('last_ts') or u.get('last'))}",
             f"🧭 Source: {md_escape(u.get('source') or 'direct')}"]
    try:
        uid_int = int(uid)
    except ValueError:
        uid_int = -1
    if uid_int in ADMIN_IDS:
        lines.append("👑 Owner (permanent)")  # label as text, not a button
    elif uid_int in _store_set("admins"):
        lines.append("👑 Admin")
    if is_blocked(uid_int):
        lines.append("🚫 Blocked")
    lines += ["", "Tap a file to fetch it 👇" if mine else "No files yet."]
    buttons = [_file_button(e) for e in chunk]
    if pages > 1:
        buttons.append(_page_nav(f"adm:up:{uid}", page, pages))
    if uid_int not in ADMIN_IDS:
        if uid_int in _store_set("admins"):
            buttons.append([Button.inline("⛔ Remove Admin",
                            f"adm:demote:{uid}".encode())])
        else:
            buttons.append([Button.inline("👑 Make Admin",
                            f"adm:promote:{uid}".encode())])
        if is_blocked(uid_int):
            buttons.append([Button.inline("✅ Unblock User",
                            f"adm:unblock:{uid}".encode())])
        else:
            buttons.append([Button.inline("🚫 Block User",
                            f"adm:block:{uid}".encode())])
    buttons.append([Button.inline("🔙 Users", b"adm:users:0"),
                    Button.inline("🏠 Panel", b"adm:home")])
    return "\n".join(lines), buttons

def admin_recent(page=0, per_page=8):
    log = STORE.get("log", [])
    pages = max(1, (len(log) + per_page - 1) // per_page)
    page = max(0, min(int(page or 0), pages - 1))
    start = len(log) - page * per_page
    chunk = log[max(0, start - per_page):start][::-1]
    lines = ["🕘 **Recent files**", "Panel > Recent Files",
             "━━━━━━━━━━━━━━━", f"Page {page+1}/{pages} · {len(log)} files"]
    buttons = []
    for e in chunk:
        lines.append(f"📄 {md_escape(e.get('file'))} "
                     f"({human_size(e.get('size'))}) — "
                     f"{pkt_time(e.get('ts') or e.get('time'))}")
        buttons.append(_file_button(e))
    if not log:
        lines.append("No files logged yet.")
    if pages > 1:
        buttons.append(_page_nav("adm:recent", page, pages))
    buttons.append([Button.inline("🔙 Panel", b"adm:home")])
    return "\n".join(lines), buttons

def _find_log(chat_id, message_id):
    entries = _file_log_entries(chat_id, message_id)
    return entries[-1] if entries else None

def admin_file(chat_id, message_id):
    e = _find_log(chat_id, message_id)
    if not e:
        # One Back only — never error_view's Back + a Panel below it.
        return ("⚠️ That log entry is no longer available.",
                [[Button.inline("🔙 Panel", b"adm:home")]])
    meta = {"chat_id": e["chat_id"], "message_id": e["message_id"],
            "name": e["file"], "size": e["size"], "mime": e.get("mime")}
    link = direct_link(meta) if PUBLIC_BASE_URL else ""
    text = (f"📄 **{md_escape(e['file'])}**\n"
            f"Panel > Recent Files > {md_escape(_short(e['file'], 30))}\n"
            "━━━━━━━━━━━━━━━\n"
            f"👤 {md_escape(e.get('user'))}\n📦 {human_size(e.get('size'))}\n"
            f"🕘 {pkt_time(e.get('ts') or e.get('time'))}")
    buttons = []
    if link:
        buttons.append([Button.url("⬇️ Download Link", link)])
    buttons.append([Button.inline("📤 Fetch File Here",
                    f"adm:get:{chat_id}:{message_id}".encode())])
    buttons.append([Button.inline("🔙 User", f"adm:u:{e['user_id']}".encode()),
                    Button.inline("🏠 Panel", b"adm:home")])
    return text, buttons

_search_awaiting = {}   # admin_id -> expiry ts
_search_query = {}      # admin_id -> last query

def search_logs(query, page=0, per_page=8):
    """Lightweight in-memory admin search over users + file log."""
    q = (query or "").strip().lower()[:64]
    if not q:
        return "🔍 Send a name, @username, user ID or filename.", None, 0
    hits = []
    for uid, u in STORE.get("users", {}).items():
        if q in uid or q in (u.get("name") or "").lower() or \
                q in (u.get("username") or "").lower():
            hits.append(("user", uid, u))
    idx = _log_index()
    log = STORE.get("log", [])
    if idx["search"] is None or len(idx["search"]) != len(log):
        # Built lazily on first search, then kept in sync on append
        # by _idx_add; lowercasing the whole history per search was
        # the cost. Non-dict entries get an empty haystack.
        idx["search"] = [_search_haystack(e) if isinstance(e, dict)
                         else "" for e in log]
    for e, haystack in zip(reversed(log), reversed(idx["search"])):
        if q in haystack:
            hits.append(("file", e, None))
    total = len(hits)
    hits = hits[:200]
    pages = max(1, (len(hits) + per_page - 1) // per_page)
    page = max(0, min(page, pages - 1))
    lines = [f"🔍 **Search:** {md_escape(query)}", "Panel > Search",
             f"{total} result(s) · page {page+1}/{pages}",
             "━━━━━━━━━━━━━━━"]
    buttons = []
    for kind, a, b in hits[page*per_page:(page+1)*per_page]:
        if kind == "user":
            lines.append(f"👤 **{md_escape(b.get('name', a))}**"
                         f"{' @'+b['username'] if b.get('username') else ''}"
                         f" — {b.get('files',0)} files")
            buttons.append([Button.inline(
                _short(f"👤 {b.get('name', a)}"), f"adm:u:{a}".encode())])
        else:
            e = a
            lines.append(f"📄 {md_escape(e.get('file'))} "
                         f"({human_size(e.get('size'))}) — {md_escape(e.get('user'))}")
            if e.get("chat_id") is not None:
                buttons.append(_file_button(e))
    if not hits:
        lines.append("Nothing found.")
    nav = []
    if page > 0:
        nav.append(Button.inline("⬅️ Prev", f"adm:sp:{page-1}".encode()))
    if page < pages - 1:
        nav.append(Button.inline("➡️ Next", f"adm:sp:{page+1}".encode()))
    if nav:
        buttons.append(nav)
    buttons.append([Button.inline("🔙 Panel", b"adm:home")])
    return "\n".join(lines)[:4000], buttons, total

# ------------------------------------------------------------- Batch mode
# Explicit: /batch start ... files ... /batch stop -> one summary.
# Auto: a 2nd file within BATCH_WINDOW of the 1st switches to collecting;
# the 1st link already went out instantly, the summary lists them all.
BATCH_WINDOW = 10.0
BATCH_MAX = 50
_batches = {}   # (chat_id, sender_id) -> {items, explicit, event, timer}

def batch_summary(items):
    lines = [f"⚡ **Batch — {len(items)} links generated!**",
             "━━━━━━━━━━━━━━━"]
    buttons = []
    total = 0
    for i, meta in enumerate(items, 1):
        total += meta.get("size") or 0
        lines.append(f"{i}. 📂 **{md_escape(meta.get('name'))}** "
                     f"({human_size(meta.get('size'))})\n"
                     f"   📥 {direct_link(meta)}")
        buttons.append([Button.url(
            _short(f"⬇️ {meta.get('name')}", 40), direct_link(meta))])
    lines.append(f"📦 Total: {human_size(total)}")
    lines.append("🔸 Links expire in 24 hours — streams straight from Telegram.")
    if PUBLIC_BASE_URL and items:
        buttons.append([
            Button.url("🎬 Playlist page", playlist_link(items)),
            Button.url("🎵 .m3u for VLC/MX", playlist_m3u_link(items))])
    buttons.append([Button.url("📤 Share Bot",
                                share_bot_url("src_share_batch"))])
    buttons.append([Button.inline("🔗 My Links", b"ui:mylinks")])
    return "\n".join(lines)[:4000], with_back(buttons)

def batch_screen(items, explicit=True):
    """Live collecting screen: count, total size, truncated list."""
    total = sum(m.get("size") or 0 for m in items)
    title = "📦 **Batch collecting…**" if explicit else \
        "📦 **Batch collecting (auto)…**"
    lines = [title, "━━━━━━━━━━━━━━━",
             f"📂 **{len(items)}** file(s) · 📦 **{human_size(total)}** total"]
    if not items:
        lines.append("Send your files — I'll collect them here.")
    for i, meta in enumerate(items[:10], 1):
        lines.append(f"{i}. 📄 {md_escape(_short(meta.get('name'), 42))} "
                     f"({human_size(meta.get('size'))})")
    if len(items) > 10:
        lines.append(f"…and {len(items) - 10} more")
    lines.append("Tap Finish ✅ when done, or keep sending files.")
    buttons = [[Button.inline("✅ Finish", b"batch:finish"),
                Button.inline("✖️ Cancel", b"batch:cancel")]]
    return "\n".join(lines), buttons

async def _update_batch_screen(event, key):
    """Edit the one live screen message; fall back to a fresh reply
    when there is no editable message (e.g. first show)."""
    batch = _batches.get(key)
    if not batch:
        return None
    text, buttons = batch_screen(batch["items"],
                                 batch.get("explicit", True))
    msg = batch.get("screen_msg")
    if msg is not None and hasattr(msg, "edit"):
        try:
            await msg.edit(text, buttons=buttons)
            return text
        except Exception:
            batch["screen_msg"] = None
    if event is not None:
        sent = await event.reply(text, buttons=buttons)
        if sent is not None and hasattr(sent, "edit"):
            batch["screen_msg"] = sent
    elif _client is not None:
        sent = await _client.send_message(key[0], text, buttons=buttons)
        if sent is not None and hasattr(sent, "edit"):
            batch["screen_msg"] = sent
    return text

async def cancel_batch(key, event=None, edit_event=False):
    batch = _batches.pop(key, None)
    if batch and batch.get("timer"):
        batch["timer"].cancel()
    text = "📦 Batch cancelled — no links were sent for it."
    buttons = with_back([[Button.inline("📤 Send a file",
                                        b"ui:sendfile"),
                          Button.inline("❓ Help", b"ui:help")]])
    msg = (batch or {}).get("screen_msg")
    if msg is not None and hasattr(msg, "edit"):
        try:
            await msg.edit(text, buttons=buttons)
            return text
        except Exception:
            pass
    if event is not None:
        if edit_event and hasattr(event, "edit"):
            await event.edit(text, buttons=buttons)
        elif hasattr(event, "reply"):
            await event.reply(text, buttons=buttons)
        elif hasattr(event, "edit"):
            await event.edit(text, buttons=buttons)
    return text

async def flush_batch(key):
    try:
        return await _flush_batch(key)
    finally:
        try:
            persist_pending()
        except Exception as e:
            _log_exc("persist_pending after batch flush", e)

async def _flush_batch(key):
    batch = _batches.pop(key, None)
    if not batch or not batch.get("items"):
        return None
    if batch.get("timer"):
        batch["timer"].cancel()
    text, buttons = batch_summary(batch["items"])
    exp = max((m.get("exp") or 0 for m in batch["items"]), default=0)
    msg = batch.get("screen_msg")
    if msg is not None and hasattr(msg, "edit"):
        try:
            await msg.edit(text, buttons=buttons)
            schedule_link_expiry_edit(key[0], getattr(msg, "id", None), exp)
            return text
        except Exception:
            pass
    event = batch.get("event")
    sent = None
    if event is not None:
        sent = await event.reply(text, buttons=buttons)
    elif _client is not None:
        sent = await _client.send_message(key[0], text, buttons=buttons)
    schedule_link_expiry_edit(key[0], getattr(sent, "id", None), exp)
    return text

def _schedule_batch_flush(key, delay):
    batch = _batches.get(key)
    if not batch:
        return
    if batch.get("timer"):
        batch["timer"].cancel()
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    batch["timer"] = loop.call_later(
        delay, lambda: _spawn(flush_batch(key), "batch flush"))

# ------------------------------------------------------------- Broadcast
# Admin-only composer: compose -> audience -> preview -> FINAL
# confirm (count + ETA + duplicate warning) -> progress + Stop.
# Never sends to blocked users. A stopped/interrupted send keeps
# its remaining recipients (checkpointed into pending state), so
# Resume continues exactly where it left off — no re-sends.
_broadcast = {}        # admin_id -> {stage, text, audience, remaining}
_broadcast_stop = set()  # admin_ids who tapped Stop mid-send
_broadcast_sending = set()  # admins with a send in flight (no doubles)
# Telegram tolerates ~30 msg/s for bots; 20/s leaves headroom for
# normal replies/alerts sharing the same token. Env-clamped 1..25.
BROADCAST_MAX_PER_SEC = _env_int("BROADCAST_MAX_PER_SEC", 20, 1, 25)
BROADCAST_DELAY = 1.0 / BROADCAST_MAX_PER_SEC
BROADCAST_FLOOD_MAX_WAITS = _env_int(
    "BROADCAST_FLOOD_MAX_WAITS", 5, 1, 20)
BROADCAST_AUDIENCES = ("all", "active30")

def _bc_kind(kind):
    return kind if kind in BROADCAST_AUDIENCES else "all"

def broadcast_audience(kind="all", now=None):
    kind = _bc_kind(kind)
    now = time.time() if now is None else now
    blocked = set(STORE.get("blocked", []))
    out = []
    for uid, u in STORE.get("users", {}).items():
        try:
            uid_int = int(uid)
        except (TypeError, ValueError):
            continue
        if uid_int in blocked:
            continue
        if kind == "active30":
            last = parse_time(u.get("last_ts") or u.get("last"))
            if last is None or now - last > 30 * 86400:
                continue
        out.append(uid_int)
    return sorted(out)

def broadcast_warnings(text, now=None):
    """Duplicate / too-recent warnings for the confirm screen."""
    now = time.time() if now is None else now
    out = []
    past = STORE.get("broadcasts", [])
    if past:
        last = past[-1]
        age = now - (last.get("ts") or 0)
        if last.get("text") and text and last["text"] == text \
                and age < 600:
            out.append("⚠️ **Same text** was broadcast "
                       f"{human_duration(age)} ago — duplicate?")
        elif age < 3600:
            out.append("⚠️ Last broadcast was "
                       f"{human_duration(age)} ago.")
    return out

def broadcast_preview_view(admin_id):
    state = _broadcast.get(admin_id, {})
    kind = _bc_kind(state.get("audience", "all"))
    audience = broadcast_audience(kind)
    label = "All users" if kind == "all" else "Active (30d)"
    warnings = broadcast_warnings(state.get("text", ""))
    warn = ("\n" + "\n".join(warnings)) if warnings else ""
    text = ("📣 **Broadcast preview**\nPanel > Broadcast\n"
            "━━━━━━━━━━━━━━━\n"
            f"👥 Audience: **{label}** — {len(audience)} recipient(s) "
            "(blocked excluded)\n"
            f"⏱ ETA ~{human_duration(BROADCAST_DELAY * len(audience))} "
            f"at {BROADCAST_MAX_PER_SEC}/s · "
            f"{len(state.get('text', ''))} chars{warn}\n\n"
            f"{state.get('text', '')}\n\n"
            "Send a test to yourself first, or confirm to send.")
    buttons = [
        [Button.inline("👥 All users", b"bc:aud:all"),
         Button.inline("🟢 Active 30d", b"bc:aud:active30")],
        [Button.inline("🧪 Test to me", b"bc:test"),
         Button.inline("📣 Confirm send", b"bc:confirm")],
        [Button.inline("✖️ Cancel", b"bc:cancel")],
    ]
    return text, buttons

def broadcast_confirm_view(admin_id):
    """Final gate: exact count/ETA re-computed now, warnings
    repeated, one unmistakable send button. Resume reuses it
    with the remaining count."""
    state = _broadcast.get(admin_id, {})
    resume = state.get("stage") in ("stopped", "confirm") \
        and state.get("remaining")
    if resume:
        blocked = set(STORE.get("blocked", []))
        count = len([u for u in state["remaining"]
                     if u not in blocked])
        title = "📣 **Resume broadcast?**"
        send_label = f"📣 Resume to {count}"
    else:
        kind = _bc_kind(state.get("audience", "all"))
        count = len(broadcast_audience(kind))
        title = "📣 **Send broadcast?**"
        send_label = f"📣 Send to {count}"
    warnings = broadcast_warnings(state.get("text", ""))
    warn = ("\n" + "\n".join(warnings)) if warnings else ""
    empty = ("\n⛔ Audience is empty — nothing to send."
             if not count else "")
    text = (f"{title}\nPanel > Broadcast > Confirm\n"
            "━━━━━━━━━━━━━━━\n"
            f"👥 **{count} recipient(s)** (blocked excluded) · "
            f"⏱ ETA ~{human_duration(BROADCAST_DELAY * count)} "
            f"at {BROADCAST_MAX_PER_SEC}/s{warn}{empty}\n\n"
            f"{_short(state.get('text', ''), 500)}\n\n"
            "This cannot be unsent. Stop pauses it; Resume "
            "continues with whoever is left.")
    buttons = []
    if count:
        buttons.append([Button.inline(
            send_label, b"bc:resume" if resume else b"bc:send")])
    buttons.append([Button.inline("🔙 Preview", b"bc:preview"),
                    Button.inline("✖️ Cancel", b"bc:cancel")])
    return text, buttons

def broadcast_compose_view():
    return ("📣 **Broadcast**\nPanel > Broadcast\n━━━━━━━━━━━━━━━\n"
            "Send the message text now. Next you'll pick the audience "
            "and preview it before anything is sent. (/cancel to abort)",
            [[Button.inline("✖️ Cancel", b"bc:cancel"),
              Button.inline("🔙 Panel", b"adm:home")]])

async def send_broadcast(admin_id, text, audience, sender=None,
                         progress=None, delay=None, sleep=None,
                         audience_kind=None):
    """Rate-limited, FloodWait-aware, stoppable, resumable.
    `sender(uid, text)` is injectable for tests; default uses
    client. delay=None -> BROADCAST_DELAY (explicit 0 = tests).
    Result carries `remaining` (never-attempted recipients) and
    the text, both kept in the permanent broadcast log so a
    stopped send can resume even after a restart. One send per
    admin at a time: a double-tap raises instead of double-sending."""
    if admin_id in _broadcast_sending:
        raise ValueError("broadcast already sending")
    _broadcast_sending.add(admin_id)
    try:
        return await _send_broadcast(
            admin_id, text, audience, sender, progress,
            BROADCAST_DELAY if delay is None else delay, sleep,
            audience_kind)
    finally:
        _broadcast_sending.discard(admin_id)

async def _send_broadcast(admin_id, text, audience, sender,
                          progress, delay, sleep, audience_kind):
    sleep = sleep or asyncio.sleep
    if sender is None:
        async def sender(uid, msg):
            await _client.send_message(uid, msg)
    blocked = set(STORE.get("blocked", []))
    seen, targets = set(), []
    for uid in audience or []:
        try:
            uid = int(uid)
        except (TypeError, ValueError):
            continue
        if uid not in blocked and uid not in seen:
            seen.add(uid)
            targets.append(uid)
    sent = failed = 0
    stopped = False
    attempted = set()
    started = time.time()
    for i, uid in enumerate(targets):
        if admin_id in _broadcast_stop or _shutting_down:
            stopped = True  # parked: remaining stays resumable
            break
        attempted.add(uid)
        flood_waits = 0
        while True:
            try:
                await sender(uid, text)
                sent += 1
                break
            except FloodWaitError as e:
                flood_waits += 1
                if flood_waits > BROADCAST_FLOOD_MAX_WAITS:
                    failed += 1  # give up on this one, keep going
                    break
                # Sleep in short slices so Stop/shutdown stay
                # responsive instead of waiting out a huge wait.
                wait = floodwait_delay(e, cap=900, buffer=1)
                while wait > 0:
                    step = min(5, wait)
                    await sleep(step)
                    wait -= step
                    if admin_id in _broadcast_stop or _shutting_down:
                        break
                if admin_id in _broadcast_stop or _shutting_down:
                    stopped = True
                    break
                continue
            except Exception:
                failed += 1
                break
        if stopped:
            break
        state = _broadcast.get(admin_id)
        if isinstance(state, dict):
            state["remaining"] = targets[i + 1:]
        if (i + 1) % 10 == 0 or i + 1 == len(targets):
            # Checkpoint remaining recipients for crash-resume.
            if isinstance(state, dict):
                try:
                    persist_pending()
                except Exception as e:
                    _log_exc("broadcast checkpoint", e)
            if progress:
                eta = delay * (len(targets) - i - 1)
                try:
                    await progress(sent, failed, len(targets), eta)
                except Exception as e:
                    _log_exc("broadcast progress", e)
        if delay and i + 1 < len(targets):
            await sleep(delay)
    remaining = [u for u in targets if u not in attempted]
    if stopped and attempted and len(attempted) <= len(targets):
        # The in-flight recipient during a FloodWait-stop may or
        # may not have received it; it stays attempted (no dup).
        pass
    kind = _bc_kind(audience_kind or _broadcast.get(
        admin_id, {}).get("audience", "all"))
    result = {"time": time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime()),
              "ts": time.time(), "admin_id": admin_id,
              "audience": kind, "text": (text or "")[:3500],
              "total": len(targets), "sent": sent, "failed": failed,
              "stopped": stopped, "remaining": remaining,
              "seconds": round(time.time() - started, 1)}
    with _lock:
        STORE.setdefault("broadcasts", []).append(result)
        _record_admin_action(
            admin_id, "broadcast",
            detail={"audience": result["audience"],
                    "total": result["total"], "sent": result["sent"],
                    "failed": result["failed"],
                    "stopped": result["stopped"],
                    "remaining": len(remaining)})
        save_store(STORE)
    sync_log_async()
    return result

# -------------------------------------------------------- Support tickets
_support_awaiting = {}        # user_id -> expiry ts
# admin_id -> ref_id ("#S-0001" ticket / "#B-0001" bot request):
# set by the Reply button on an owner DM, next plain message relays.
_support_reply_awaiting = {}

# ------------------------------------------- Owner DM notifications
# Support tickets + free-bot requests notify the owner(s) by
# personal DM from the bot (never as clutter on admin log/panel
# screens — those keep counts only). The permanent log recording
# (tickets / bot_requests in data.json + GitHub log) is unchanged
# and happens BEFORE the DM, so a failed DM loses nothing.
# Each DM's message id is mapped persistently
# (STORE["owner_dm_map"], rides data.json + permanent log) to its
# user/ticket/request, so the owner can simply REPLY to the DM
# and the bot relays that reply to the original user — even
# after a restart / disk wipe. The Reply button is the fallback.
def _owner_dm_key(admin_id, message_id):
    return f"{admin_id}:{message_id}"

def owner_dm_lookup(admin_id, message_id):
    """Persisted {kind, ref_id, user_id, ts} for one owner DM
    message, or None (unknown/malformed entries never relay)."""
    if not isinstance(message_id, int) or isinstance(message_id, bool):
        return None
    dm_map = STORE.get("owner_dm_map")
    entry = dm_map.get(_owner_dm_key(admin_id, message_id)) \
        if isinstance(dm_map, dict) else None
    if not isinstance(entry, dict) \
            or entry.get("kind") not in ("support", "bot_request") \
            or not isinstance(entry.get("ref_id"), str) \
            or not isinstance(entry.get("user_id"), int):
        return None
    return entry

def _record_owner_dms(records):
    """Persist [(admin_id, message_id, kind, ref_id, user_id)]."""
    records = [r for r in records
               if isinstance(r[1], int) and not isinstance(r[1], bool)]
    if not records:
        return 0
    with _lock:
        dm_map = STORE.get("owner_dm_map")
        if not isinstance(dm_map, dict):
            dm_map = STORE["owner_dm_map"] = {}
        for admin_id, message_id, kind, ref_id, user_id in records:
            dm_map[_owner_dm_key(admin_id, message_id)] = {
                "kind": kind, "ref_id": ref_id,
                "user_id": user_id, "ts": time.time()}
        save_store(STORE)
    sync_log_async()
    return len(records)

def _reply_to_msg_id(event):
    """Message id this event replies to, across Telethon shapes
    (message.reply_to_msg_id / message.reply_to.reply_to_msg_id /
    event.reply_to_msg_id); None when not a reply."""
    message = getattr(event, "message", None)
    for holder in (message, getattr(message, "reply_to", None), event):
        value = getattr(holder, "reply_to_msg_id", None)
        if isinstance(value, int) and not isinstance(value, bool):
            return value
    return None

def owner_dm_text(kind, ref_id, display, username, user_id, text, ts):
    """Clean owner-DM body: who, when, their words, how to answer."""
    title = (f"💬 **Support {ref_id}**" if kind == "support"
             else f"💡 **Free bot request {ref_id}**")
    handle = f" (@{username})" if username else ""
    return (f"{title}\n{SEP}\n"
            f"👤 {md_escape(display)}{handle} (`{user_id}`)\n"
            f"🕘 {pkt_time(ts)}\n\n"
            f"{md_escape((text or '')[:3000])}\n\n"
            "↩️ Reply to this message to answer the user directly, "
            "or tap Reply below.")

def owner_recipients():
    """Who gets support/request DMs: explicit OWNER_* env ids if
    set, else every admin (ADMIN_USER_IDS env + promoted store
    admins). Empty = misconfigured host; callers must surface it,
    never silently drop the notification."""
    if OWNER_IDS:
        return set(OWNER_IDS)
    return set(all_admins())

def owner_dm_admin_line():
    """Visible admin-panel status so a broken DM setup is seen,
    not discovered from missing messages."""
    recips = owner_recipients()
    last = STORE.get("owner_dm_last") if isinstance(STORE, dict) else None
    if not recips:
        return ("📬 Owner DM: ⚠️ NOT CONFIGURED — set ADMIN_USER_IDS "
                "(or OWNER_ID) on the host")
    line = f"📬 Owner DM: ✅ {len(recips)} recipient(s)"
    if isinstance(last, dict) and last.get("ok") is False:
        line += (f" · ⚠️ last failed ({last.get('kind')} "
                 f"{last.get('ref_id')}): {last.get('error')}")
    return line

def _note_owner_dm(ok, kind, ref_id, error=None):
    with _lock:
        STORE["owner_dm_last"] = {
            "ok": bool(ok), "kind": kind, "ref_id": ref_id,
            "error": (str(error)[:300] if error else None),
            "ts": time.time()}
        save_store(STORE)

async def _send_owner_dm(admin_id, body, buttons):
    """Send to a bare user id; Telethon needs a cached entity /
    access hash for that, so on failure resolve the entity once
    and retry before giving up."""
    try:
        return await _client.send_message(admin_id, body,
                                          buttons=buttons)
    except Exception:
        get_entity = getattr(_client, "get_input_entity", None) \
            or getattr(_client, "get_entity", None)
        if get_entity is None:
            raise
        entity = await get_entity(admin_id)
        return await _client.send_message(entity, body,
                                          buttons=buttons)

def _support_kind(kind):
    """Normalize to the Support contract: support | bot_request."""
    norm = re.sub(r"[^a-z]+", "_", str(kind or "").strip().lower())
    norm = norm.strip("_")
    if norm in ("bot_request", "request", "bot", "suggestion",
                "suggestions", "free_bot_request") \
            or "bot" in norm or "suggest" in norm:
        return "bot_request"
    return "support"

def forward_to_support(kind, ref, user_id, name, username, text):
    """Forward one support ticket / bot request to Anonn Support.

    Preferred: POST JSON to SUPPORT_INGEST_URL with the
    X-Anonn-Secret header (SUPPORT_INGEST_SECRET). Fallback:
    Bot API sendMessage via SUPPORT_BOT_TOKEN to SUPPORT_CHAT_ID
    with a clean card tagged "🔗 Anonn File Link". Sync (call via
    asyncio.to_thread), 5s timeout, True only on success, never
    raises, and never logs the secret or token (failure reasons
    are deliberately not printed: a Bot API error can embed the
    token-bearing URL). Unset/partial env = False, so the caller
    falls back to the owner DM."""
    try:
        norm_kind = _support_kind(kind)
        ts = time.time()
        ingest_url = (os.environ.get("SUPPORT_INGEST_URL")
                      or "").strip()
        ingest_secret = (os.environ.get("SUPPORT_INGEST_SECRET")
                         or "").strip()
        if ingest_url and ingest_secret:
            payload = {
                "source_bot": "file-link",
                "kind": norm_kind,
                "ref": str(ref or ""),
                "user_id": user_id,
                "name": str(name or ""),
                "username": str(username or ""),
                "text": str(text or ""),
                "ts": ts,
            }
            req = urllib.request.Request(
                ingest_url,
                data=json.dumps(payload).encode(),
                method="POST",
                headers={"Content-Type": "application/json",
                         "X-Anonn-Secret": ingest_secret,
                         "User-Agent": "anonn-bots"})
            with urllib.request.urlopen(req, timeout=5) as resp:
                status = getattr(resp, "status", None)
                if status is None and hasattr(resp, "getcode"):
                    status = resp.getcode()
                resp.read(65536)
            return status is None or 200 <= status < 300
        support_token = (os.environ.get("SUPPORT_BOT_TOKEN")
                         or "").strip()
        support_chat = (os.environ.get("SUPPORT_CHAT_ID")
                        or "").strip()
        if support_token and support_chat:
            title = (f"💬 Support {ref}" if norm_kind == "support"
                     else f"💡 Bot request / suggestion {ref}")
            handle = f" (@{username})" if username else ""
            card = (f"🔗 Anonn File Link\n{SEP}\n"
                    f"{title}\n"
                    f"👤 {name or 'User'}{handle} ({user_id})\n"
                    f"🕘 {pkt_time(ts)}\n\n"
                    f"{str(text or '')[:3500]}")
            try:
                chat_id = int(support_chat)
            except ValueError:
                chat_id = support_chat
            req = urllib.request.Request(
                f"https://api.telegram.org/bot{support_token}"
                "/sendMessage",
                data=json.dumps({"chat_id": chat_id,
                                 "text": card}).encode(),
                method="POST",
                headers={"Content-Type": "application/json",
                         "User-Agent": "anonn-bots"})
            with urllib.request.urlopen(req, timeout=5) as resp:
                status = getattr(resp, "status", None)
                if status is None and hasattr(resp, "getcode"):
                    status = resp.getcode()
                raw = resp.read(65536)
            if status is not None and not 200 <= status < 300:
                return False
            try:
                result = json.loads(raw) if raw else {}
            except Exception:
                result = {}
            return not (isinstance(result, dict)
                        and result.get("ok") is False)
        return False
    except Exception:
        print("Support forward failed; falling back to owner DM",
              file=sys.stderr)
        return False

async def notify_owner_dm(kind, ref_id, user_id, display, username,
                          text, ts, reply_data):
    """Forward to Anonn Support first; if that succeeds, skip the
    owner DM and return 1. Otherwise DM every owner and map each
    sent DM id for reply relay. Best-effort per recipient: one
    failure never blocks the rest, and the permanent log entry
    already exists either way. Returns how many DMs were sent
    (1 when forwarded). Zero recipients / no client / all sends
    failing is LOUD: stderr + failure counter + a visible ⚠️
    line on the admin panel (owner_dm_last)."""
    try:
        forwarded = await asyncio.to_thread(
            forward_to_support, kind, ref_id, user_id, display,
            username, text)
    except Exception:
        forwarded = False
    if forwarded:
        return 1
    recips = owner_recipients()
    if _client is None or not recips:
        why = ("no Telegram client" if _client is None else
               "no owner configured: set ADMIN_USER_IDS (or "
               "OWNER_ID) on the host")
        print(f"Owner DM NOT sent ({kind} {ref_id}): {why}",
              file=sys.stderr)
        record_failure(f"{kind}_notify_no_owner")
        _note_owner_dm(False, kind, ref_id, why)
        return 0
    body = owner_dm_text(kind, ref_id, display, username, user_id,
                         text, ts)
    buttons = [[Button.inline(f"↩️ Reply {ref_id}", reply_data)]]
    records, sent, last_err = [], 0, None
    for admin_id in sorted(recips, key=str):
        try:
            message = await _send_owner_dm(admin_id, body, buttons)
        except Exception as e:
            last_err = e
            print(f"Owner DM notify error ({kind} {ref_id}) "
                  f"to {admin_id}: {e!r}", file=sys.stderr)
            record_failure(f"{kind}_notify")
            continue
        sent += 1
        records.append((admin_id, getattr(message, "id", None),
                        kind, ref_id, user_id))
    _record_owner_dms(records)
    _note_owner_dm(sent > 0, kind, ref_id,
                   None if sent else repr(last_err))
    return sent

def create_support_ticket(user_id, display, username, text):
    with _lock:
        seq = STORE.get("ticket_seq", 0) + 1
        STORE["ticket_seq"] = seq
        ticket = {"id": f"#S-{seq:04d}", "seq": seq,
                  "user_id": user_id, "name": display,
                  "username": username, "text": (text or "")[:2000],
                  "time": time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime()),
                  "ts": time.time(), "status": "open"}
        STORE.setdefault("tickets", []).append(ticket)
        save_store(STORE)
    sync_log_async()
    return ticket

def find_ticket(ticket_id):
    tid = ticket_id if str(ticket_id).startswith("#") else f"#S-{ticket_id}"
    for t in reversed(STORE.get("tickets", [])):
        if t.get("id") == tid or str(t.get("seq")) == str(ticket_id):
            return t
    return None

def support_prompt_view(uid=None):
    return (f"**{tu(uid, 'support')}**\n"
            f"{SEP}\n"
            + tu(uid, "support_prompt"),
            with_back([[Button.inline(tu(uid, "help"), b"ui:help"),
                        Button.inline(tu(uid, "cancel"),
                                      b"ui:cancel")]], uid))

SUPPORT_COOLDOWN = 300  # one ticket / 5 min / user (admin-notify spam)

async def open_support_ticket(event, text):
    if not is_admin(event.sender_id):
        recent = [t for t in STORE.get("tickets", [])
                  if str(t.get("user_id")) == str(event.sender_id)
                  and time.time() - (t.get("ts") or 0) < SUPPORT_COOLDOWN]
        if recent:
            await event.reply(
                f"💬 **Ticket {recent[-1]['id']} is already open.**\n"
                "Please wait a few minutes before opening another — "
                "an admin will reply here.")
            return None
    display, uname = _display_name(event)
    ticket = create_support_ticket(event.sender_id, display, uname, text)
    await notify_owner_dm(
        "support", ticket["id"], event.sender_id, display, uname,
        ticket["text"], ticket["ts"],
        f"sup:reply:{ticket['seq']}".encode())
    await event.reply(
        f"💬 **Ticket {ticket['id']} opened.**\n"
        "An admin will reply here — keep this chat open.",
        buttons=with_back([[Button.inline("❓ Help", b"ui:help")]],
                          event.sender_id))
    return ticket

# --------------------------------------------------- Free bot requests
_bot_request_awaiting = {}   # user_id -> expiry ts
BOT_REQUEST_COOLDOWN = 86400  # anti-spam: 1 request / day / user

def bot_request_recent(user_id, now=None):
    """Latest request inside the 1/day window, else None."""
    now = time.time() if now is None else now
    for entry in reversed(STORE.get("bot_requests", [])):
        if str(entry.get("user_id")) == str(user_id) \
                and now - (entry.get("ts") or 0) < BOT_REQUEST_COOLDOWN:
            return entry
    return None

def create_bot_request(user_id, display, username, idea, now=None):
    """Permanently save one request (data.json + permanent GitHub
    log via sync, archive-sharded like tickets). The 1/day check
    and the append share the lock, so racing submits can't both
    land. Returns the entry, or None when today's slot is used."""
    now = time.time() if now is None else now
    with _lock:
        if bot_request_recent(user_id, now):
            return None
        seq = STORE.get("bot_request_seq", 0) + 1
        STORE["bot_request_seq"] = seq
        entry = {"id": f"#B-{seq:04d}", "seq": seq,
                 "user_id": user_id, "name": display,
                 "username": username, "idea": (idea or "")[:2000],
                 "time": time.strftime("%Y-%m-%d %H:%M UTC",
                                       time.gmtime(now)),
                 "ts": now, "status": "open"}
        STORE.setdefault("bot_requests", []).append(entry)
        save_store(STORE)
    sync_log_async()
    return entry

def find_bot_request(request_id):
    rid = request_id if str(request_id).startswith("#") \
        else f"#B-{request_id}"
    for entry in reversed(STORE.get("bot_requests", [])):
        if entry.get("id") == rid \
                or str(entry.get("seq")) == str(request_id):
            return entry
    return None

def bot_request_prompt_view(uid=None):
    return (f"**{tu(uid, 'request_bot')}**\n"
            f"{SEP}\n"
            + tu(uid, "request_bot_prompt"),
            with_back([[Button.inline(tu(uid, "cancel"),
                                      b"ui:cancel")]], uid))

def bot_request_limit_view(uid=None):
    return (f"**{tu(uid, 'request_bot')}**\n"
            f"{SEP}\n"
            + tu(uid, "request_bot_limit"),
            with_back([], uid))

async def submit_bot_request(event, text):
    display, uname = _display_name(event)
    entry = create_bot_request(event.sender_id, display, uname, text)
    if entry is None:
        view, buttons = bot_request_limit_view(event.sender_id)
        await event.reply(view, buttons=buttons)
        return None
    await notify_owner_dm(
        "bot_request", entry["id"], event.sender_id, display, uname,
        entry["idea"], entry["ts"],
        f"req:reply:{entry['seq']}".encode())
    await event.reply(
        tu(event.sender_id, "request_bot_done"),
        buttons=[[back_button(event.sender_id)]])
    return entry

# ------------------------------------------- Owner reply relay
async def _relay_owner_reply(admin_id, kind, ref_id, text,
                             media=None):
    """Send the owner's answer to the original user and mark the
    ticket/request answered in the permanent log. True if sent;
    on delivery failure nothing is marked answered."""
    if kind == "support":
        record = find_ticket(ref_id)
        header = f"💬 **Support reply ({ref_id})**"
        buttons = [[Button.inline("💬 Reply / new ticket",
                                  b"ui:support")]]
        action = "ticket_reply"
    else:
        record = find_bot_request(ref_id)
        header = f"💡 **Free bot request reply ({ref_id})**"
        buttons = [[Button.inline("💡 Request a bot / Suggestions",
                                  b"ui:request_bot")]]
        action = "bot_request_reply"
    if not record or _client is None:
        return False
    body = header + (f"\n\n{text}" if text else "")
    try:
        if media is not None:
            await _client.send_message(record["user_id"], body,
                                       buttons=buttons, file=media)
        else:
            await _client.send_message(record["user_id"], body,
                                       buttons=buttons)
    except Exception as e:
        print(f"Owner reply relay error ({kind} {ref_id}): {e!r}",
              file=sys.stderr)
        record_failure(f"{kind}_reply")
        return False
    with _lock:
        record["status"] = "answered"
        record["answered_by"] = admin_id
        record["answered_ts"] = time.time()
        _record_admin_action(admin_id, action, target=ref_id,
                             detail={"user_id": record["user_id"]})
        save_store(STORE)
    sync_log_async()
    return True

async def relay_owner_dm_reply(event):
    """Owner replied (Telegram reply) to a notification DM ->
    relay to the original user. True when handled. Commands pass
    through untouched, and only admins in a private chat relay,
    so a user replying to anything can never trigger this."""
    if not getattr(event, "is_private", True) \
            or not is_admin(event.sender_id):
        return False
    entry = owner_dm_lookup(event.sender_id, _reply_to_msg_id(event))
    if entry is None:
        return False
    message = getattr(event, "message", None)
    text = (getattr(message, "text", "") or "").strip()
    media = getattr(message, "media", None)
    if text.startswith("/") or (not text and media is None):
        return False
    kind, ref_id = entry["kind"], entry["ref_id"]
    if _support_reply_awaiting.get(event.sender_id) == ref_id:
        _support_reply_awaiting.pop(event.sender_id, None)
    if await _relay_owner_reply(event.sender_id, kind, ref_id,
                                text, media=media):
        await event.reply(f"✅ Reply sent for {ref_id}.")
    else:
        await event.reply(
            f"⚠️ Couldn't deliver your reply for {ref_id} — "
            "the user may have blocked the bot. "
            "Reply to the notification again to retry.")
    return True

# ------------------------------------------------------------ Inline mode

def inline_results(builder, sender_id, query=""):
    """Share card + the user's recent links (filtered by query)."""
    q = (query or "").strip().lower()
    results = [builder.article(
        "⚡ Anonn File Link — file to direct link & stream",
        text=("🔗 **Anonn File Link ⚡**\nSend any file (≤2 GB), get a "
              "direct download + stream link. No force-subscribe, "
              "24-hour links — watch page, playlist/.m3u, revoke & counts.\n"
              + bot_link("src_inline")),
        description="File → download + stream link · 24-hour links · watch page",
        buttons=[Button.url("⚡ Open Bot — send a file",
                            bot_link("src_inline"))],
    )]
    mine = _latest_user_entries(sender_id, 10, need_chat=True)
    for e in mine:
        if q and q not in (e.get("file") or "").lower():
            continue
        meta = {"chat_id": e["chat_id"], "message_id": e["message_id"],
                "name": e["file"], "size": e["size"], "mime": e.get("mime"),
                "exp": e.get("exp")}
        if is_revoked(meta):
            continue
        link = direct_link(meta)
        results.append(builder.article(
            f"📄 {e['file']} ({human_size(e['size'])})",
            text=(f"📂 **{md_escape(e['file'])}** "
                  f"({human_size(e['size'])})\n📥 {link}"),
            description="Direct download link",
            buttons=[Button.url("⬇️ Download", link)],
        ))
    return results

async def on_inline(event):
    if is_blocked(event.sender_id) or (
            ALLOWED and event.sender_id not in ALLOWED
            and not is_admin(event.sender_id)):
        await event.answer([], cache_time=0, private=True)
        return
    await ensure_default_lang(event)
    results = inline_results(event.builder, event.sender_id,
                             getattr(event, "text", "") or "")
    await event.answer(results, cache_time=0, private=True)

_pw_awaiting = {}   # sender_id -> (chat_id, message_id, expiry_ts)

def _meta_owned(chat_id, message_id, user_id):
    for e in reversed(_file_log_entries(chat_id, message_id)):
        if str(e.get("user_id")) == str(user_id):
            return {"chat_id": e["chat_id"], "message_id": e["message_id"],
                    "name": e["file"], "size": e["size"],
                    "mime": e.get("mime"), "exp": e.get("exp")}
    return None

def _carry_variant(meta, chat_id, message_id):
    """Copy password/expiry from the cached result variant (the
    message the user actually tapped) onto an owned meta, so
    inner-ZIP links keep the parent's protection. Call only
    after ownership is proven."""
    cached = _result_metas.get((str(chat_id), str(message_id)))
    if cached:
        for key in ("pw_salt", "pw_hash", "exp"):
            if cached.get(key):
                meta[key] = cached[key]
    return meta

async def _send_private(event, text, buttons=None):
    if _client is not None:
        return await _client.send_message(event.sender_id, text,
                                          buttons=buttons)
    if hasattr(event, "respond"):
        return await event.respond(text, buttons=buttons)
    await event.edit(text, buttons=buttons)
    return None

async def _edit_or_send(event, text, buttons=None):
    if hasattr(event, "edit"):
        try:
            await event.edit(text, buttons=buttons)
            return
        except Exception:
            pass
    await _send_private(event, text, buttons=buttons)

# Callback grammar: Telegram caps callback_data at 64 bytes and
# every button this bot mints matches one shape below. Anything
# else is fuzz: answered and dropped with NO failure record and
# NO log line, so malformed callbacks can't churn the permanent
# log / failure counters. Value-level checks (expiry choice,
# audience, language, ownership, admin) still run in-handler.
CALLBACK_MAX_BYTES = 64
_CB_EXACT = frozenset({
    "ob:skip", "ob:done", "ui:family", "ui:help", "ui:password",
    "ui:mylinks", "ui:status", "ui:top", "ui:lang", "ui:sendfile",
    "ui:ai", "ui:support", "ui:request_bot", "ui:retry",
    "ui:home", "ui:cancel", "batch:finish", "batch:cancel",
    "my:cancelrevoke", "adm:broadcast", "adm:search", "adm:home",
    "adm:users", "adm:recent", "adm:servers", "bc:stop", "bc:cancel",
    "bc:preview", "bc:test", "bc:confirm", "bc:send",
    "bc:resume"})
_CB_CHAT = r"-?[1-9][0-9]{0,19}"  # chat ids may be negative
_CB_MSG = r"[1-9][0-9]{0,19}"     # message ids are positive
_CB_UID = r"[1-9][0-9]{0,18}"     # user ids are positive
_CB_PAGE = r"[0-9]{1,6}"
_CB_PATTERNS = tuple(re.compile(p) for p in (
    r"ob:[0-9]{1,2}",
    r"ui:help:[a-z_]{1,32}",
    r"ui:lang:[a-z]{2}",
    rf"opt:(?:more|less|pw|exp):{_CB_CHAT}:{_CB_MSG}",
    rf"opt:expval:{_CB_CHAT}:{_CB_MSG}:[0-9]{{1,12}}",
    rf"ai:sum:{_CB_CHAT}:{_CB_MSG}",
    rf"my:(?:revoke|restore|revokeok):{_CB_CHAT}:{_CB_MSG}",
    rf"zip:p:{_CB_CHAT}:{_CB_MSG}:{_CB_PAGE}",
    rf"zip:e:{_CB_CHAT}:{_CB_MSG}:{_CB_PAGE}:{_CB_PAGE}",
    rf"zip:[sx]:{_CB_CHAT}:{_CB_MSG}",
    r"sup:reply:[0-9]{1,10}",
    r"req:reply:[0-9]{1,10}",
    r"bc:aud:[a-z0-9_]{1,16}",
    rf"adm:(?:sp|users|recent):{_CB_PAGE}",
    rf"adm:up:{_CB_UID}:{_CB_PAGE}",
    rf"adm:u:{_CB_UID}",
    rf"adm:(?:f|get):{_CB_CHAT}:{_CB_MSG}",
    rf"adm:(?:promote|demote|block|unblock):{_CB_UID}",
    rf"adm:cf:(?:promote|demote|block):{_CB_UID}",
))

def _parse_uid(value):
    """Positive Telegram user id from callback text, else None.
    ASCII digits only (int() accepts '+1', ' 1 ', '1_0' and
    non-ASCII digits); negative/zero/oversized rejected."""
    if not isinstance(value, str) \
            or not re.fullmatch(r"[0-9]{1,19}", value):
        return None
    uid = int(value)
    return uid if 0 < uid <= 2 ** 63 - 1 else None

def _valid_callback_data(data):
    if not isinstance(data, str) or not data \
            or len(data.encode("utf-8", "replace")) \
            > CALLBACK_MAX_BYTES:
        return False
    if data in _CB_EXACT:
        return True
    return any(p.fullmatch(data) for p in _CB_PATTERNS)

async def on_callback(event):
    if not _bounded_int(getattr(event, "sender_id", None),
                        1, 2 ** 63 - 1):
        return
    if is_blocked(event.sender_id):
        await event.answer(tu(event.sender_id, "err_blocked"),
                           alert=True)
        return
    if ALLOWED and event.sender_id not in ALLOWED \
            and not is_admin(event.sender_id):
        await event.answer(tu(event.sender_id, "err_private"),
                           alert=True)
        return
    # Callback data is client-supplied: never trust it, never let
    # invalid UTF-8 crash the handler, and drop fuzz (oversized /
    # off-grammar) silently — no failure record, no log churn,
    # no language seeding for a button we never minted.
    raw = getattr(event, "data", None)
    if isinstance(raw, bytes):
        if len(raw) > CALLBACK_MAX_BYTES:
            await event.answer()
            return
        data = raw.decode("utf-8", "replace")
    elif isinstance(raw, str):
        data = raw
    else:
        await event.answer()
        return
    if not _valid_callback_data(data):
        await event.answer()
        return
    # First contact may be a button tap: seed default language
    # before rendering (a ui:lang:<code> tap below still overrides).
    await ensure_default_lang(event)
    try:
        # ---- generic UI / help / support entry ----
        if data.startswith("ob:"):
            await event.answer()
            if data in ("ob:skip","ob:done"):
                with _lock:
                    STORE.setdefault("users",{}).setdefault(str(event.sender_id),{})["onboarded"]=True; save_store(STORE)
                text,buttons=start_view(event.sender_id)
            else:
                text,buttons=onboarding_view(event.sender_id,int(data.split(":")[1]))
            await _edit_or_send(event,text,buttons); return
        if data.startswith("ui:"):
            await event.answer()
            if data == "ui:family":
                # 🧭 All Anonn Bots: own catalog screen, NOT Help.
                text, buttons = family_view(event.sender_id)
            elif data == "ui:help":
                text, buttons = help_view(event.sender_id)
            elif data.startswith("ui:help:"):
                text, buttons = help_topic_view(
                    data.split(":", 2)[2], event.sender_id)
            elif data == "ui:password":
                text, buttons = password_links_view(event.sender_id)
            elif data == "ui:mylinks":
                text, buttons = mylinks_view(event.sender_id)
            elif data == "ui:status":
                text, buttons = status_view(event.sender_id)
            elif data == "ui:top":
                text, buttons = top_view(event.sender_id)
            elif data == "ui:lang":
                text, buttons = lang_picker_view(event.sender_id)
            elif data.startswith("ui:lang:"):
                # Unknown code -> English via set_lang normalization;
                # land on start so the new language is visible at once.
                set_lang(event.sender_id, data.split(":", 2)[2])
                text, buttons = start_view(event.sender_id)
            elif data == "ui:sendfile":
                text, buttons = (
                    f"**{tu(event.sender_id, 'send_file')}**\n"
                    f"{SEP}\n"
                    + tu(event.sender_id, "sendfile_body"),
                    [[Button.inline(
                        tu(event.sender_id, "topic_batch"),
                        b"ui:help:batch"),
                      Button.inline(
                        tu(event.sender_id, "password_links"),
                        b"ui:password")],
                     [Button.inline(tu(event.sender_id, "help"),
                                    b"ui:help")]])
            elif data == "ui:ai":
                text, buttons = (
                    "🤖 **Ask AI**\n"
                    f"{SEP}\n"
                    "💬 Send `/ai your question`\n"
                    "     e.g. `/ai explain DNS simply`\n"
                    "📄 Small text/PDF files also get\n"
                    "     a 🤖 Summarize button\n"
                    f"⏳ Daily cap: {ai_daily_cap(event.sender_id)}/day\n"
                    + AI_DISCLAIMER,
                    [[Button.inline(tu(event.sender_id, "help"),
                                    b"ui:help")]])
            elif data == "ui:support":
                _bot_request_awaiting.pop(event.sender_id, None)
                _support_awaiting[event.sender_id] = time.time() + 600
                text, buttons = support_prompt_view(event.sender_id)
            elif data == "ui:request_bot":
                if bot_request_recent(event.sender_id):
                    _bot_request_awaiting.pop(event.sender_id, None)
                    text, buttons = bot_request_limit_view(
                        event.sender_id)
                else:
                    _support_awaiting.pop(event.sender_id, None)
                    _bot_request_awaiting[event.sender_id] = \
                        time.time() + 600
                    text, buttons = bot_request_prompt_view(
                        event.sender_id)
            elif data == "ui:retry":
                text, buttons = start_view(event.sender_id)
                text = "🔁 Let's try again — send the file once more.\n\n" + text
            elif data in ("ui:home", "ui:cancel"):
                # Back/Cancel always lands on the start screen and
                # clears any half-open support prompt.
                _support_awaiting.pop(event.sender_id, None)
                _bot_request_awaiting.pop(event.sender_id, None)
                _pw_awaiting.pop(event.sender_id, None)
                _zip_search_awaiting.pop(event.sender_id, None)
                text, buttons = start_view(event.sender_id)
            else:
                text, buttons = start_view(event.sender_id)
            _known_screen = data in (
                "ui:family", "ui:help", "ui:mylinks", "ui:status",
                "ui:top", "ui:lang", "ui:sendfile", "ui:ai",
                "ui:support", "ui:request_bot", "ui:password") \
                or data.startswith("ui:help:")
            _home_screen = not _known_screen \
                or data.startswith("ui:lang:")
            if not _home_screen:
                # Every non-home screen gets exactly one Back row;
                # with_back strips any Back the view already had,
                # so handler + view can never double it.
                buttons = with_back(buttons, event.sender_id)
            else:
                buttons = strip_back(buttons)  # root: zero Back
            await _edit_or_send(event, text, buttons)
            return
        # ---- batch Finish / Cancel ----
        if data in ("batch:finish", "batch:cancel"):
            await event.answer()
            key = next((k for k in _batches if k[1] == event.sender_id),
                       None)
            if key is None:
                text, buttons = error_view(
                    "📦 No batch is collecting right now.")
                await _edit_or_send(event, text, buttons)
                return
            if data == "batch:cancel":
                await cancel_batch(key, event, edit_event=True)
            else:
                batch = _batches.get(key, {})
                batch["event"] = batch.get("event") or event
                if not batch.get("items"):
                    text, buttons = batch_screen(
                        [], batch.get("explicit", True))
                    await _edit_or_send(
                        event, "📦 Nothing collected yet.\n\n" + text, buttons)
                    return
                # Summary replaces the screen when possible; otherwise
                # edit this callback message with it.
                await flush_batch(key)  # edits screen, else replies
            return
        # ---- result More/Less + password/expiry ----
        if data.startswith("opt:"):
            parts = data.split(":")
            kind, chat_id, message_id = parts[1], parts[2], parts[3]
            if kind in ("more", "less"):
                # Ownership first: the expanded buttons carry the
                # signed download link, so a crafted callback naming
                # someone else's chat/message must not reveal it.
                # (Cached variant meta is only used after this check,
                # so password/expiry variants stay intact for owners.)
                owned = _meta_owned(chat_id, message_id,
                                    event.sender_id)
                if not owned and is_admin(event.sender_id):
                    e = _find_log(chat_id, message_id)
                    if e:
                        owned = {"chat_id": e["chat_id"],
                                 "message_id": e["message_id"],
                                 "name": e["file"], "size": e["size"],
                                 "mime": e.get("mime")}
                if not owned:
                    await event.answer(tu(event.sender_id, "err_not_yours"),
                                       alert=True)
                    return
                meta = _result_metas.get((str(chat_id), str(message_id))) \
                    or owned
                await event.answer()
                # Edit buttons only where possible (keep message text).
                try:
                    await event.edit(
                        buttons=file_reply_buttons(
                            meta, expanded=(kind == "more")))
                except Exception:
                    await _send_private(
                        event, f"📂 **{md_escape(meta.get('name'))}**",
                        buttons=file_reply_buttons(
                            meta, expanded=(kind == "more")))
                return
            meta = _meta_owned(chat_id, message_id, event.sender_id)
            if not meta:
                await event.answer(tu(event.sender_id, "err_not_yours"),
                                       alert=True)
                return
            if kind == "pw":
                _pw_awaiting[event.sender_id] = (
                    chat_id, message_id, time.time() + 300)
                await event.answer()
                await _send_private(
                    event,
                    f"🔐 **Password link**\n{SEP}\n"
                    f"📂 {md_escape(meta['name'])}\n"
                    "✍️ Send the password in this chat\n"
                    "🔑 I'll reply with a protected link",
                    buttons=with_back([], event.sender_id))
                return
            if kind == "exp":
                await event.answer()
                await _send_private(
                    event,
                    f"⏳ **Expiry for {md_escape(meta['name'])}**\n"
                    "Pick how long the new link stays alive:",
                    buttons=with_back([[
                        Button.inline("24 hours",
                            f"opt:expval:{chat_id}:{message_id}:86400".encode()),
                        Button.inline("7 days",
                            f"opt:expval:{chat_id}:{message_id}:604800".encode()),
                        Button.inline("1 hour",
                            f"opt:expval:{chat_id}:{message_id}:3600".encode()),
                    ]], event.sender_id))
                return
            if kind == "expval":
                seconds = int(parts[4])
                if seconds not in (3600, 86400, 604800):
                    await event.answer("⚠️ Invalid expiry.", alert=True)
                    return
                variant = make_expiry_meta(meta, seconds)
                label = f"⏳ expires {human_eta(seconds)}"
                await event.answer()
                sent = await _send_private(
                    event,
                    f"⚡ **Link ready!**\n📂 **File:** {md_escape(meta['name'])}\n"
                    f"📥 **Download:** {direct_link(variant)}\n{label}",
                    buttons=file_reply_buttons(variant))
                schedule_meta_expiry_edit(event.sender_id, sent, variant)
                return
            await event.answer()
            return
        # ---- AI summarize (owner of the file only) ----
        if data.startswith("ai:sum:"):
            if not ai_enabled():
                await event.answer("🤖 AI is off.", alert=True)
                return
            _, _, chat_id, message_id = data.split(":", 3)
            meta = _meta_owned(chat_id, message_id, event.sender_id)
            if not meta:
                await event.answer(tu(event.sender_id, "err_not_yours"),
                                       alert=True)
                return
            if not is_summarizable(meta):
                await event.answer("🤖 Only small text/PDF files "
                                   "(≤5 MB) can be summarized.",
                                   alert=True)
                return
            err = ai_check_cap(event.sender_id)
            if err:
                await event.answer(err, alert=True)
                return
            await event.answer("🤖 Summarizing…")
            try:
                if not memory_ok(meta.get("size") or 0):
                    raise AIError("🤖 Server is busy right now — "
                                  "try summarizing again shortly.")
                msg = await _client.get_messages(int(chat_id),
                                                 ids=int(message_id))
                buf = io.BytesIO()
                await _client.download_media(msg, file=buf)
                text_in = file_text_for_ai(meta, buf.getvalue())
                if len(text_in) < 40:
                    raise AIError("🤖 Couldn't extract readable text "
                                  "(scanned/image PDF?).")
                answer = await asyncio.to_thread(
                    ai_ask, event.sender_id, "summarize",
                    "Summarize the user's document briefly: main points "
                    "as short bullets, then one-line takeaway. Plain "
                    "language. Do not invent facts not in the text.",
                    f"File: {meta.get('name')}\n\n{text_in}")
            except AIError as e:
                await _send_private(event, str(e))
                return
            except Exception as e:
                print(f"AI summarize error: {e!r}", file=sys.stderr)
                await _send_private(
                    event, "🤖 Summarize failed — try again later.")
                return
            await _send_private(
                event, f"🤖 **Summary — {md_escape(meta.get('name'))}**\n\n"
                f"{md_escape(answer)}\n\n{AI_DISCLAIMER}")
            return
        # ---- my links revoke: confirm first ----
        if data.startswith(("my:revoke:", "my:restore:",
                            "my:revokeok:", "my:cancelrevoke")):
            if data == "my:cancelrevoke":
                await event.answer("Kept.")
                text, buttons = mylinks_view(event.sender_id)
                await event.edit(text, buttons=buttons)
                return
            _, action, chat_id, message_id = data.split(":", 3)
            e = _find_log(chat_id, message_id)
            if not e or str(e.get("user_id")) != str(event.sender_id):
                await event.answer("⛔ Not your link.", alert=True)
                return
            if action == "revoke":
                await event.answer()
                text, buttons = confirm_view(
                    "Revoke this link?",
                    f"📄 **{md_escape(e.get('file'))}**\n"
                    "Anyone with the link will lose access. "
                    "You can restore it later from /mylinks.",
                    f"my:revokeok:{chat_id}:{message_id}".encode(),
                    b"my:cancelrevoke", confirm_label="🚫 Revoke")
                await event.edit(text, buttons=buttons)
                return
            key = f"{chat_id}_{message_id}"
            with _lock:
                revoked = set(STORE.get("revoked", []))
                if action == "revokeok":
                    revoked.add(key)
                else:
                    revoked.discard(key)
                STORE["revoked"] = sorted(revoked)
                _record_set_change("revoked", key,
                                   action == "revokeok")
                _record_admin_action(
                    event.sender_id,
                    "revoke" if action == "revokeok" else "restore",
                    target=key)
                save_store(STORE)
            sync_log_async()
            await event.answer("🚫 Link revoked." if action == "revokeok"
                               else "♻️ Link restored.")
            text, buttons = mylinks_view(event.sender_id)
            await event.edit(text, buttons=buttons)
            return
        # ---- inner-ZIP preview ----
        if data.startswith("zip:"):
            parts = data.split(":")
            action, chat_id, message_id = parts[1], parts[2], parts[3]
            meta = _meta_owned(chat_id, message_id, event.sender_id)
            if not meta and is_admin(event.sender_id):
                entry_log = _find_log(chat_id, message_id)
                if entry_log:
                    meta = {"chat_id": entry_log["chat_id"],
                            "message_id": entry_log["message_id"],
                            "name": entry_log["file"],
                            "size": entry_log["size"],
                            "mime": entry_log.get("mime")}
            if not meta:
                await event.answer(tu(event.sender_id, "err_not_yours"),
                                       alert=True)
                return
            _carry_variant(meta, chat_id, message_id)
            if not is_zip(meta.get("name"), meta.get("mime")):
                await event.answer("📦 Preview works for .zip files.",
                                   alert=True)
                return
            if action == "s":
                _zip_search_awaiting[event.sender_id] = (
                    chat_id, message_id, time.time() + 300)
                await event.answer()
                await _send_private(
                    event,
                    f"🔍 **Search inside ZIP**\n{SEP}\n"
                    f"📦 {md_escape(meta['name'])}\n"
                    "✍️ Send a name to search for\n"
                    "     e.g. `movie`",
                    buttons=with_back([], event.sender_id))
                return
            page = 0
            if action == "x":
                _zip_queries.pop(
                    (event.sender_id, chat_id, message_id), None)
                action = "p"
            try:
                entries, truncated = await zip_fetch_entries(meta)
            except ZipPreviewError as e:
                await event.answer(f"📂 {e}", alert=True)
                return
            except Exception as e:
                print(f"ZIP preview error: {e!r}", file=sys.stderr)
                record_failure("zip_preview")
                await event.answer(
                    "⚠️ Couldn't read that ZIP right now — try again "
                    f"or use @{UNZIP_BOT_USERNAME}.", alert=True)
                return
            if action == "p":
                page = int(parts[4]) if len(parts) > 4 else 0
                query = _zip_queries.get(
                    (event.sender_id, chat_id, message_id), "")
                text, buttons = zip_preview_view(
                    meta, entries, page=page, query=query,
                    truncated=truncated)
            elif action == "e":
                index = int(parts[4])
                page = int(parts[5]) if len(parts) > 5 else 0
                if not 0 <= index < len(entries):
                    await event.answer("⚠️ That entry is gone — "
                                       "re-open Preview.", alert=True)
                    return
                text, buttons = zip_entry_view(
                    meta, entries[index], index, page=page)
            else:
                await event.answer()
                return
            await event.answer()
            await _edit_or_send(event, text, buttons)
            return
        # ---- admin-only below ----
        if not is_admin(event.sender_id):
            await event.answer(tu(event.sender_id, "err_admin_only"),
                               alert=True)
            return
        # owner-DM Reply buttons (support ticket / free bot request)
        if data.startswith(("sup:reply:", "req:reply:")):
            is_ticket = data.startswith("sup:")
            record = (find_ticket if is_ticket else find_bot_request)(
                data.split(":", 2)[2])
            if not record:
                await event.answer(
                    "⚠️ Ticket not found." if is_ticket
                    else "⚠️ Bot request not found.", alert=True)
                return
            _support_reply_awaiting[event.sender_id] = record["id"]
            await event.answer()
            await _send_private(
                event,
                f"↩️ Replying to **{record['id']}** "
                f"({md_escape(record.get('name'))}). Send your reply "
                "now; I'll relay it to the user. (/cancel to abort)")
            return
        # broadcast composer
        if data == "adm:broadcast" or data.startswith("bc:"):
            if data == "bc:stop":
                _broadcast_stop.add(event.sender_id)
                await event.answer("🛑 Stopping after the current send…")
                return
            if event.sender_id in _broadcast_sending:
                # Double-taps / stale buttons during a send can
                # never start a second one.
                await event.answer(
                    "📣 Broadcast already sending — Stop first.",
                    alert=True)
                return
            if data == "adm:broadcast":
                state = _broadcast.get(event.sender_id)
                if state and state.get("stage") in (
                        "stopped", "confirm") \
                        and state.get("remaining"):
                    # This IS the confirm screen: arm bc:resume.
                    state["stage"] = "confirm"
                    persist_pending()
                    await event.answer()
                    text, buttons = broadcast_confirm_view(
                        event.sender_id)
                else:
                    _broadcast_stop.discard(event.sender_id)
                    _broadcast[event.sender_id] = {"stage": "compose"}
                    await event.answer()
                    text, buttons = broadcast_compose_view()
                await _edit_or_send(event, text, buttons)
                return
            if data == "bc:cancel":
                _broadcast_stop.discard(event.sender_id)
                _broadcast.pop(event.sender_id, None)
                persist_pending()
                await event.answer("Broadcast cancelled.")
                text, buttons = admin_home(event.sender_id)
                await _edit_or_send(event, text, buttons)
                return
            state = _broadcast.get(event.sender_id)
            if not state or not state.get("text"):
                await event.answer("📣 Compose a broadcast first (/broadcast).",
                                   alert=True)
                return
            if data.startswith("bc:aud:"):
                kind = data.split(":", 2)[2]
                if kind not in BROADCAST_AUDIENCES:
                    await event.answer("⚠️ Unknown audience.",
                                       alert=True)
                    return
                state["audience"] = kind
                state["stage"] = "preview"
                state.pop("remaining", None)
                await event.answer()
                text, buttons = broadcast_preview_view(event.sender_id)
                await _edit_or_send(event, text, buttons)
                return
            if data == "bc:preview":
                # Back to preview disarms send/resume: the final
                # confirm screen must be shown again first.
                state["stage"] = "preview"
                await event.answer()
                text, buttons = broadcast_preview_view(event.sender_id)
                await _edit_or_send(event, text, buttons)
                return
            if data == "bc:test":
                await event.answer("🧪 Sending test…")
                if _client is not None:
                    await _client.send_message(
                        event.sender_id,
                        "🧪 **Broadcast test**\n\n" + state["text"])
                return
            if data == "bc:confirm":
                # Final gate only — sending needs bc:send/bc:resume
                # from the confirm screen (exact count + ETA).
                # Stage becomes "confirm" even for a stopped send
                # (remaining preserved): that is what arms resume.
                state["stage"] = "confirm"
                persist_pending()
                await event.answer()
                text, buttons = broadcast_confirm_view(
                    event.sender_id)
                await _edit_or_send(event, text, buttons)
                return
            if data in ("bc:send", "bc:resume"):
                # Only the final confirm screen arms sending.
                # A crafted/stale bc:send from compose, audience
                # or preview stage (or bc:resume from stopped)
                # must never skip the exact-count confirm gate.
                resume = data == "bc:resume"
                if state.get("stage") != "confirm":
                    await event.answer(
                        "📣 Preview and confirm first.", alert=True)
                    return
                if resume:
                    if not state.get("remaining"):
                        await event.answer(
                            "📣 Nothing to resume.", alert=True)
                        return
                    audience = list(state["remaining"])
                else:
                    if state.get("remaining"):
                        await event.answer(
                            "📣 Resume the stopped broadcast "
                            "instead.", alert=True)
                        return
                    audience = broadcast_audience(
                        state.get("audience", "all"))
                blocked = set(STORE.get("blocked", []))
                audience = [u for u in audience if u not in blocked]
                if not audience:
                    await event.answer(
                        "⛔ Audience is empty — nothing sent.",
                        alert=True)
                    return
                _broadcast_stop.discard(event.sender_id)
                state["stage"] = "sending"
                state["remaining"] = list(audience)
                persist_pending()
                await event.answer("📣 Sending…")
                await _edit_or_send(
                    event,
                    f"📣 **Broadcast sending…**\n0/{len(audience)} · "
                    f"ETA {human_duration(BROADCAST_DELAY * len(audience))}",
                    [[Button.inline("🛑 Stop", b"bc:stop")]])
                async def _progress(sent, failed, total, eta):
                    await _edit_or_send(
                        event,
                        f"📣 **Broadcast sending…**\n"
                        f"✅ {sent} sent · ⚠️ {failed} failed · "
                        f"{sent + failed}/{total} · ETA {human_duration(eta)}",
                        [[Button.inline("🛑 Stop", b"bc:stop")]])
                try:
                    result = await send_broadcast(
                        event.sender_id, state["text"], audience,
                        progress=_progress,
                        audience_kind=state.get("audience", "all"))
                except ValueError:
                    await event.answer(
                        "📣 Broadcast already sending.", alert=True)
                    return
                _broadcast_stop.discard(event.sender_id)
                if result["stopped"] and result["remaining"]:
                    state["stage"] = "stopped"
                    state["remaining"] = result["remaining"]
                    persist_pending()
                    buttons = [
                        [Button.inline(
                            f"📣 Resume to {len(result['remaining'])}",
                            b"bc:confirm")],
                        [Button.inline("✖️ Cancel", b"bc:cancel"),
                         Button.inline("🔙 Panel", b"adm:home")]]
                else:
                    _broadcast.pop(event.sender_id, None)
                    persist_pending()
                    buttons = [[Button.inline("🔙 Panel",
                                               b"adm:home")]]
                await _edit_or_send(
                    event,
                    f"📣 **Broadcast {'stopped' if result['stopped'] else 'done'}**\n"
                    f"✅ {result['sent']} sent · ⚠️ {result['failed']} failed · "
                    f"👥 {result['total']} audience ({result['audience']})\n"
                    + (f"⏸ {len(result['remaining'])} left — "
                       "Resume continues from there.\n"
                       if result["remaining"] else "")
                    + f"⏱ Took {human_duration(result['seconds'])} · "
                    f"{pkt_time(result['ts'])}",
                    buttons)
                return
            await event.answer()
            return
        if data == "adm:search":
            _search_awaiting[event.sender_id] = time.time() + 300
            await event.edit("🔍 **Search logs**\nPanel > Search\n"
                             "Send a name, @username, user ID or filename.",
                             buttons=[[Button.inline("🔙 Panel", b"adm:home")]])
            await event.answer()
            return
        elif data.startswith("adm:sp:"):
            text, buttons, _ = search_logs(
                _search_query.get(event.sender_id, ""),
                int(data.split(":")[2]))
        elif data == "adm:servers":
            if event.sender_id not in ADMIN_IDS:  # owner only
                await event.answer("⛔ Only the owner can do that.",
                                   alert=True)
                return
            workers = await asyncio.to_thread(fetch_workers)
            text, buttons = admin_servers(workers)
        elif data == "adm:home":
            text, buttons = admin_home(event.sender_id)
        elif data == "adm:users" or data.startswith("adm:users:"):
            page = int(data.split(":")[2]) if data.count(":") > 1 else 0
            text, buttons = admin_users(page)
        elif data == "adm:recent" or data.startswith("adm:recent:"):
            page = int(data.split(":")[2]) if data.count(":") > 1 else 0
            text, buttons = admin_recent(page)
        elif data.startswith("adm:up:"):
            _, _, uid, page = data.split(":", 3)
            text, buttons = admin_user(uid, int(page))
        elif data.startswith("adm:u:"):
            text, buttons = admin_user(data[6:])
        elif data.startswith("adm:f:"):
            _, _, chat_id, message_id = data.split(":", 3)
            text, buttons = admin_file(chat_id, message_id)
        elif data.startswith(("adm:promote:", "adm:demote:", "adm:block:")):
            # Confirmation screen first; adm:cf:<action>:<uid> executes.
            if event.sender_id not in ADMIN_IDS:
                await event.answer("⛔ Only the owner can do that.",
                                   alert=True)
                return
            action, uid = data.split(":")[1], data.split(":")[2]
            if _parse_uid(uid) is None:
                await event.answer("⚠️ Invalid user.", alert=True)
                return
            u = STORE.get("users", {}).get(uid, {})
            label = {"promote": ("Make admin?", "👑 Make Admin"),
                     "demote": ("Remove admin?", "⛔ Remove Admin"),
                     "block": ("Block user?", "🚫 Block")}[action]
            body = (f"👤 **{md_escape(u.get('name', uid))}** (`{uid}`)")
            if action == "block":
                body += ("\nThey will be silently ignored and excluded "
                         "from broadcasts.")
            text, buttons = confirm_view(
                label[0], body, f"adm:cf:{action}:{uid}".encode(),
                f"adm:u:{uid}".encode(), confirm_label=label[1])
            await event.edit(text, buttons=buttons)
            await event.answer()
            return
        elif data.startswith(("adm:cf:", "adm:unblock:")):
            if event.sender_id not in ADMIN_IDS:
                await event.answer("⛔ Only the owner can do that.",
                                   alert=True)
                return
            if data.startswith("adm:cf:"):
                parts = data.split(":")
                if len(parts) != 4:
                    await event.answer("⚠️ Invalid action.",
                                       alert=True)
                    return
                action, uid_s = parts[2], parts[3]
                # Whitelist: an unknown action must NEVER fall
                # through to a default (it used to unblock).
                if action not in ("promote", "demote", "block"):
                    await event.answer("⚠️ Invalid action.",
                                       alert=True)
                    return
            else:
                parts = data.split(":")
                if len(parts) != 3:
                    await event.answer("⚠️ Invalid action.",
                                       alert=True)
                    return
                action, uid_s = "unblock", parts[2]
            uid = _parse_uid(uid_s)
            if uid is None:
                await event.answer("⚠️ Invalid user.", alert=True)
                return
            if uid in ADMIN_IDS and action in ("demote", "block"):
                await event.answer(
                    "⛔ The owner can't be demoted or blocked.",
                    alert=True)
                return
            with _lock:
                admins = set(STORE.get("admins", []))
                blocked = set(STORE.get("blocked", []))
                if action == "promote":
                    admins.add(uid)
                    _record_set_change("admins", uid, True)
                elif action == "demote":
                    admins.discard(uid)
                    _record_set_change("admins", uid, False)
                elif action == "block":
                    blocked.add(uid)
                    _record_set_change("blocked", uid, True)
                else:  # unblock, the only remaining whitelist entry
                    blocked.discard(uid)
                    _record_set_change("blocked", uid, False)
                STORE["admins"] = sorted(admins)
                STORE["blocked"] = sorted(blocked)
                _record_admin_action(event.sender_id, action, target=uid)
                save_store(STORE)
            sync_log_async()
            await event.answer("✅ Done.")
            text, buttons = admin_user(str(uid))
            await event.edit(text, buttons=buttons)
            return
        elif data.startswith("adm:get:"):
            _, _, chat_id, message_id = data.split(":", 3)
            e = _find_log(chat_id, message_id)
            if not e or e.get("chat_id") is None:
                await event.answer("⚠️ File no longer fetchable.", alert=True)
                return
            await event.answer("📤 Fetching file…")
            with _lock:
                _record_admin_action(event.sender_id, "fetch_file",
                                     target=f"{chat_id}_{message_id}")
                save_store(STORE)
            sync_log_async()
            await _client.forward_messages(
                event.sender_id, int(message_id), from_peer=int(chat_id))
            return
        else:
            await event.answer()
            return
        await event.edit(text, buttons=buttons)
        await event.answer()
    except (ValueError, IndexError, KeyError, TypeError):
        # Pure parse/shape error from client-supplied data:
        # answer and drop it. No failure record, no log line —
        # fuzz must not churn the permanent log. (Grammar above
        # should already have caught these; this is the net.)
        try:
            await event.answer()
        except Exception:
            pass
    except Exception as e:
        print(f"Callback error: {e!r}", file=sys.stderr)
        record_failure("callback")
        try:
            await event.answer(tu(event.sender_id, "err_failed_short"),
                               alert=True)
        except Exception:
            pass


_rate = {}
_rate_sweep_at = 0.0

# ------------------------------------------------------ Channel-admin mode
# Bot added as admin in a channel + /enablechannel posted there ->
# every new file post gets ⬇️ Download / ▶️ Watch buttons edited in.
# /disablechannel turns it off. State in STORE["channels"], synced in
# the permanent GitHub log (newest ts wins on merge).
CHANNEL_MAX_BUTTON_ROWS = 10
_channel_done = set()  # (chat_id, message_id) already edited: no loops

def channel_enabled(channel_id):
    entry = STORE.get("channels", {}).get(str(channel_id), {})
    return bool(entry.get("enabled"))

def set_channel_enabled(channel_id, enabled, by, ts=None):
    entry = {"enabled": bool(enabled), "by": by,
             "ts": time.time() if ts is None else ts}
    with _lock:
        STORE.setdefault("channels", {})[str(channel_id)] = entry
        save_store(STORE)
    sync_log_async()
    return entry

def channel_buttons(meta):
    row = [Button.url("⬇️ Download", direct_link(meta))]
    if (meta.get("mime") or "").startswith(("video/", "audio/")):
        row.append(Button.url("▶️ Watch", watch_link(meta)))
    return row

def _button_url(button):
    url = getattr(button, "url", None)
    if url:
        return url
    if isinstance(button, (tuple, list)) and len(button) > 1:
        return button[1] if isinstance(button[1], str) else None
    return None

def merge_channel_buttons(existing, meta):
    """Existing rows + our row appended. None = leave the post alone
    (already has our buttons, or too many rows to safely append)."""
    rows = [list(r) for r in (existing or []) if r]
    ours = direct_link(meta)
    for row in rows:
        for button in row:
            url = _button_url(button) or ""
            if url == ours or (PUBLIC_BASE_URL
                               and url.startswith(PUBLIC_BASE_URL + "/d/")):
                return None  # already linked: never edit twice
    if len(rows) >= CHANNEL_MAX_BUTTON_ROWS:
        return None
    rows.append(channel_buttons(meta))
    return rows

async def _channel_admin_ok(event):
    """Only channel admins/creator may toggle. Anonymous admins post
    as the channel itself (sender_id == chat_id) — accept those."""
    if event.sender_id is not None and event.sender_id == event.chat_id:
        return True
    if _client is None or event.sender_id is None:
        return False
    try:
        perms = await _client.get_permissions(event.chat_id,
                                              event.sender_id)
    except Exception as e:
        print(f"Channel permission check failed: {e!r}", file=sys.stderr)
        return False
    return bool(getattr(perms, "is_admin", False)
                or getattr(perms, "is_creator", False))

async def on_channel_message(event):
    message = event.message
    text = (message.text or "").strip()
    cmd = text.split()[0].split("@")[0].lower() \
        if text.startswith("/") else ""
    if cmd in ("/enablechannel", "/disablechannel"):
        if not await _channel_admin_ok(event):
            return  # silent: never spam a channel for non-admins
        enabled = cmd == "/enablechannel"
        set_channel_enabled(event.chat_id, enabled, event.sender_id)
        confirm = ("✅ **Anonn auto-links ON** — new file posts here "
                   "get ⬇️ Download / ▶️ Watch buttons. "
                   "Post /disablechannel to turn off." if enabled else
                   "🛑 **Anonn auto-links OFF** — new posts won't get "
                   "buttons. Post /enablechannel to turn back on.")
        try:
            await message.edit(confirm)
        except Exception:
            try:
                await event.reply(confirm)
            except Exception as e:
                print(f"Channel confirm failed: {e!r}", file=sys.stderr)
        return
    if not channel_enabled(event.chat_id) or not PUBLIC_BASE_URL:
        return
    if not getattr(message, "media", None):
        return
    _probe = extract_file_meta(message, event.chat_id)
    if not _probe or (_probe.get("mime") or "") == "application/x-tgsticker":
        return
    key = (event.chat_id, message.id)
    if key in _channel_done:
        return
    _channel_done.add(key)
    if len(_channel_done) > 2000:
        for _old in list(_channel_done)[:500]:
            _channel_done.discard(_old)
    meta = with_default_expiry(_probe)
    cache_message_from_event(meta, message)
    buttons = merge_channel_buttons(getattr(message, "buttons", None),
                                    meta)
    if buttons is None:
        return
    try:
        await message.edit(buttons=buttons)
        schedule_meta_expiry_edit(event.chat_id, message, meta,
                                  kind="channel")
    except Exception as e:
        print(f"Channel button edit failed: {e!r}", file=sys.stderr)
        record_failure("channel_edit")

# ------------------------------------------- Bot API 10.x (flagged off)
def _b10(name):
    return bool(botapi10 and botapi10.flags()[name])

async def _guest_handler(parsed):
    """Guest Mode (10.0): mentioned in a chat we're not in. We cannot
    stream a file from a chat the bot has no access to, so answer
    with a one-tap path into the bot (honest, no fake link)."""
    uid = parsed.get("from_id")
    if is_blocked(uid):
        return
    if ALLOWED and uid not in ALLOWED:
        return
    f = parsed.get("file") or {}
    if f.get("name") or f.get("kind"):
        label = f.get("name") or f.get("kind") or "that file"
        text = (f"⚡ <b>Anonn File Link</b>\n📂 {html.escape(str(label))}"
                + (f" ({human_size(f['size'])})" if f.get("size") else "")
                + "\nForward it to me and I'll turn it into a direct "
                  "download + stream link — 24-hour links, up to 2 GB.")
    else:
        text = ("⚡ <b>Anonn File Link</b>\nReply to a file mentioning "
                f"@{BOT_USERNAME}, or forward any file to me for a "
                "direct download + stream link (up to 2 GB).")
    await botapi10.answer_guest(
        BOT_TOKEN, parsed["guest_query_id"], "Anonn File Link", text,
        buttons=[[("⚡ Open Bot — send a file", bot_link("src_guest"))]])

def _start_botapi10():
    if not botapi10:
        return
    fl = botapi10.flags()
    print(f"BotAPI10 flags: {fl}", flush=True)
    if fl["set_my_settings"]:
        async def _apply():
            ok, detail = await botapi10.apply_my_settings(
                BOT_TOKEN, "file_link")
            print(detail, flush=True)
        _spawn(_apply(), "botapi10 settings")
    if fl["guest"]:
        # guest_poll_loop already isolates per-update errors and
        # backs off; _spawn tracks it for shutdown + final logging.
        _spawn(botapi10.guest_poll_loop(BOT_TOKEN, _guest_handler),
               "guest poll")

async def _ephemeral_link_reply(event, meta, name, size):
    """Ephemeral group reply (10.2): only the requester sees it.
    Returns True if sent; False -> caller sends the normal reply."""
    if not _b10("ephemeral"):
        return False
    link = direct_link(meta)
    rows = [[("⬇️ Download", link)]]
    if (meta.get("mime") or "").startswith(("video/", "audio/")):
        rows[0].append(("▶️ Watch", watch_link(meta)))
    try:
        await botapi10.send_ephemeral(
            BOT_TOKEN, event.chat_id, event.sender_id,
            f"⚡ <b>Your Link Generated!</b> (only you can see this)\n"
            f"📂 {html.escape(name)}\n📦 {human_size(size)}\n"
            f"📥 {html.escape(link)}",
            buttons=rows)
        return True
    except Exception as e:
        print(f"ephemeral reply failed, normal reply: {e}",
              file=sys.stderr, flush=True)
        return False

async def _rich_admin_summary(event):
    if not _b10("rich"):
        return
    try:
        st = dashboard_stats()
        await botapi10.send_rich(
            BOT_TOKEN, event.chat_id,
            botapi10.rich_table_html("👑 Anonn File Link — today", [
                ("Users", st["total_users"]),
                ("Files", st["total_files"]),
                ("Total size", human_size(st["total_bytes"])),
                ("Active today", st["users_today"]),
                ("Files today", st["files_today"]),
                ("Downloads today", st["downloads_today"]),
                ("Streams today", st["streams_today"]),
                ("Failures today", st["failures_today"]),
            ], footer="Rich message (Bot API 10.1) — panel below."))
    except Exception as e:
        print(f"rich admin failed: {e}", file=sys.stderr, flush=True)

async def _links_topic(event):
    """Private-chat topic (9.3) for link history; best-effort."""
    if not _b10("topics"):
        return
    try:
        topics = STORE.setdefault("topics", {})
        key = f"{event.sender_id}:links"
        tid = topics.get(key)
        if not tid:
            tid = await botapi10.create_private_topic(
                BOT_TOKEN, event.sender_id, "🔗 My Links")
            if tid:
                topics[key] = tid
                save_store(STORE)
        if tid:
            mine = _latest_user_entries(event.sender_id, 10)[::-1]
            items = [f"{e.get('file')} ({human_size(e.get('size'))})"
                     for e in mine] or ["No links yet"]
            await botapi10.send_rich(
                BOT_TOKEN, event.sender_id,
                botapi10.rich_list_html("🔗 My Links (latest)", items),
                message_thread_id=tid)
    except Exception as e:
        print(f"links topic failed: {e}", file=sys.stderr, flush=True)

async def process_file(event, message):
    """Link one file message; batch-aware in private chats."""
    if True:
        if not PUBLIC_BASE_URL:
            # Checked BEFORE quota: a server-setup failure must
            # never burn the user's rate-limit allowance.
            record_failure("links_unavailable")
            text, buttons = error_view(
                "⚠️ Links aren't available right now — the server is "
                "still being set up. Please try again shortly.")
            await event.reply(text, buttons=buttons)
            return
        if not is_admin(event.sender_id):
            now = time.time()
            allowed, reason, retry_after = rate_check(
                event.sender_id, now)
            if reason == "burst" and (
                    _batches.get((event.chat_id, event.sender_id))
                    or {}).get("explicit"):
                allowed = True  # deliberate /batch: burst-exempt,
                # sustained window cap still applies
            if not allowed:
                text, buttons = rate_limit_view(
                    event.sender_id, now, reason=reason,
                    retry_after=retry_after)
                await event.reply(text, buttons=buttons)
                return
            rate_record(event.sender_id, now)
        meta = extract_file_meta(message, event.chat_id)
        if meta is None:
            text, buttons = error_view(
                "⚠️ That media has no downloadable file. "
                "Send it as a file/document and try again.")
            await event.reply(text, buttons=buttons)
            return
        meta = with_default_expiry(meta)
        name, size = meta["name"], meta["size"]
        display, uname = await asyncio.to_thread(
            record_use, event, name, size, meta)
        cache_message_from_event(meta, message)
        link = direct_link(meta)
        safe_name = md_escape(name)
        private = getattr(event, "is_private", True)
        key = (event.chat_id, event.sender_id)
        batch = _batches.get(key) if private else None
        now = time.time()
        if batch and batch.get("explicit"):
            if len(batch["items"]) < BATCH_MAX:
                batch["items"].append(meta)
                batch["event"] = event
            await _update_batch_screen(event, key)
        elif batch and now - batch["started"] <= BATCH_WINDOW:
            # 2nd+ file inside the window: collect, show live screen
            if len(batch["items"]) < BATCH_MAX:
                batch["items"].append(meta)
            batch["event"] = event
            await _update_batch_screen(event, key)
            _schedule_batch_flush(
                key, max(0.1, batch["started"] + BATCH_WINDOW - now))
        else:
            if batch:  # stale auto-batch: flush before starting fresh
                await flush_batch(key)
            if not private and await _ephemeral_link_reply(
                    event, meta, name, size):
                pass  # requester-only reply sent; no group spam
            else:
                sent = await event.reply(
                f"⚡ **Your Link Generated!**\n"
                f"{SEP}\n"
                f"📂 **File:** {safe_name}\n"
                f"📦 **Size:** {human_size(size)}\n"
                f"📥 **Download:** {link}"
                f"{archive_hint_text(meta)}\n"
                f"{overload_warning_text() + chr(10) if overload_warning_text() else ''}"
                f"{SEP}\n"
                f"🔸 Link expires in 24 hours — streams straight from Telegram\n"
                f"🔗 /mylinks · 🗂 /batch for many files",
                buttons=file_reply_buttons(meta),
            )
                schedule_meta_expiry_edit(event.chat_id, sent, meta)
            if private:  # candidate: more files within window -> batch
                _batches[key] = {"items": [meta], "explicit": False,
                                 "event": event, "started": now,
                                 "timer": None}
                _schedule_batch_flush(key, BATCH_WINDOW + 0.1)
                # flush only sends if a 2nd file joined; see below
                batch = _batches[key]
                timer = batch.get("timer")
                if timer:
                    timer.cancel()
                try:
                    loop = asyncio.get_running_loop()
                    batch["timer"] = loop.call_later(
                        BATCH_WINDOW + 0.1,
                        lambda k=key: _batches.pop(k, None)
                        if len(_batches.get(k, {}).get("items", [])) < 2
                        else _spawn(flush_batch(k), "batch flush"))
                except RuntimeError:
                    pass
        async def _alert_admins():
            for admin_id in all_admins():
                if admin_id != event.sender_id:
                    try:
                        handle = f" (@{uname})" if uname else ""
                        await _client.send_message(
                            admin_id,
                            f"📥 **New file**\n👤 {md_escape(display)}{handle} "
                            f"(`{event.sender_id}`)\n📂 {md_escape(name)}\n"
                            f"📦 {human_size(size)}\n📥 {link}\n🆔 {event.chat_id}:{message.id}:{size}",
                            buttons=[Button.url("⬇️ Download", link)])
                        await _client.forward_messages(admin_id, message)
                    except Exception as e:
                        print(f"Admin notify error: {e!r}", file=sys.stderr)
                        record_failure("admin_notify")
        _spawn(_alert_admins(), "admin file alert")
        return

async def on_message(event):
    if is_blocked(event.sender_id):
        return  # silent drop: no reply-spam / FloodWait bait
    message = event.message
    text = (message.text or "").strip()
    private = getattr(event, "is_private", True)
    cmd0 = text.split()[0].split("@")[0].lower() if text.startswith("/") else ""
    mentioned = f"@{BOT_USERNAME}" in text.lower()
    if getattr(event, "is_channel", False):
        await on_channel_message(event)
        return
    if not private:
        # Groups: ONLY /link or @mention, on a file or replying to one.
        if cmd0 != "/link" and not mentioned:
            return
        if ALLOWED and event.sender_id not in ALLOWED:
            return
        # Acting on a group request is first contact too; ignored
        # group chatter above never triggers a sender fetch.
        await ensure_default_lang(event)
        if message.media:
            await process_file(event, message)
            return
        replied = None
        if hasattr(event, "get_reply_message"):
            replied = await event.get_reply_message()
        if replied is not None and getattr(replied, "media", None):
            await process_file(event, replied)
        return
    if ALLOWED and event.sender_id not in ALLOWED:
        await event.reply("Sorry, this bot is private.")
        return
    # Owner replying to a ticket/bot-request notification DM:
    # relay to the original user (before file handling, so a
    # media reply relays instead of becoming a download link).
    if await relay_owner_dm_reply(event):
        return
    # First contact: default to the user's Telegram language
    # before any screen/file reply renders (manual pick wins).
    await ensure_default_lang(event)
    if message.media and (not text.startswith("/")
                          or cmd0 == "/link" or mentioned):
        await process_file(event, message)
        return
    # Password-setting reply (private only)
    pending_pw = _pw_awaiting.get(event.sender_id)
    if pending_pw and text:
        if pending_pw[2] <= time.time() or text.lower() == "/cancel":
            _pw_awaiting.pop(event.sender_id, None)
            if text.lower() == "/cancel":
                await event.reply("🔐 Password link cancelled.")
                return
        else:
            _pw_awaiting.pop(event.sender_id, None)
            meta = _meta_owned(pending_pw[0], pending_pw[1],
                               event.sender_id)
            if not meta:
                text_e, buttons_e = error_view(
                    "⚠️ That file is no longer in your links.")
                await event.reply(text_e, buttons=buttons_e)
                return
            variant = with_default_expiry(make_password_meta(meta, text))
            sent = await event.reply(
                f"🔐 **Password link ready!**\n"
                f"📂 **File:** {md_escape(meta['name'])}\n"
                f"📥 **Download:** {direct_link(variant)}\n"
                "Opening it asks for the password first.",
                buttons=file_reply_buttons(variant))
            schedule_meta_expiry_edit(event.chat_id, sent, variant)
            return
    # Inner-ZIP preview search reply (private only).
    pending_zip = _zip_search_awaiting.get(event.sender_id)
    if pending_zip and text:
        if pending_zip[2] <= time.time() or text.lower() == "/cancel":
            _zip_search_awaiting.pop(event.sender_id, None)
            if text.lower() == "/cancel":
                await event.reply("🔍 ZIP search cancelled.")
                return
        elif not text.startswith("/"):
            _zip_search_awaiting.pop(event.sender_id, None)
            chat_id, message_id = pending_zip[0], pending_zip[1]
            meta = _meta_owned(chat_id, message_id, event.sender_id)
            if not meta and is_admin(event.sender_id):
                entry_log = _find_log(chat_id, message_id)
                if entry_log:
                    meta = {"chat_id": entry_log["chat_id"],
                            "message_id": entry_log["message_id"],
                            "name": entry_log["file"],
                            "size": entry_log["size"],
                            "mime": entry_log.get("mime")}
            if not meta:
                text_e, buttons_e = error_view(
                    "⚠️ That ZIP is no longer in your links.")
                await event.reply(text_e, buttons=buttons_e)
                return
            _carry_variant(meta, chat_id, message_id)
            query = text[:64]
            _zip_queries[(event.sender_id, chat_id, message_id)] = query
            while len(_zip_queries) > 1000:  # bounded, oldest first
                _zip_queries.pop(next(iter(_zip_queries)), None)
            try:
                entries, truncated = await zip_fetch_entries(meta)
            except ZipPreviewError as e:
                await event.reply(f"📂 {e}")
                return
            except Exception as e:
                print(f"ZIP search error: {e!r}", file=sys.stderr)
                record_failure("zip_preview")
                text_e, buttons_e = error_view(
                    "⚠️ Couldn't read that ZIP right now.")
                await event.reply(text_e, buttons=buttons_e)
                return
            view, buttons = zip_preview_view(
                meta, entries, page=0, query=query,
                truncated=truncated)
            await event.reply(view, buttons=buttons)
            return
    # Broadcast compose (admin) — before search/chat so text is captured.
    bc_state = _broadcast.get(event.sender_id)
    if (text and bc_state and bc_state.get("stage") == "compose"
            and is_admin(event.sender_id)):
        if text.lower() == "/cancel":
            _broadcast.pop(event.sender_id, None)
            await event.reply("📣 Broadcast cancelled.")
            return
        if not text.startswith("/"):
            bc_state["text"] = text[:3500]
            bc_state["stage"] = "audience"
            bc_state.setdefault("audience", "all")
            view, buttons = broadcast_preview_view(event.sender_id)
            await event.reply(view, buttons=buttons)
            return
    # Free bot request compose.
    if text and _bot_request_awaiting.get(event.sender_id, 0) \
            > time.time():
        if text.lower() == "/cancel":
            _bot_request_awaiting.pop(event.sender_id, None)
            await event.reply(
                tu(event.sender_id, "request_bot_cancelled"),
                buttons=[[back_button(event.sender_id)]])
            return
        if not text.startswith("/"):
            _bot_request_awaiting.pop(event.sender_id, None)
            await submit_bot_request(event, text)
            return
    # Support ticket compose.
    if text and _support_awaiting.get(event.sender_id, 0) > time.time():
        if text.lower() == "/cancel":
            _support_awaiting.pop(event.sender_id, None)
            await event.reply("💬 Support cancelled.")
            return
        if not text.startswith("/"):
            _support_awaiting.pop(event.sender_id, None)
            await open_support_ticket(event, text)
            return
    # Admin replying via the DM Reply button (ticket or bot
    # request; replying to the DM itself relays earlier above).
    if (text and event.sender_id in _support_reply_awaiting
            and is_admin(event.sender_id)):
        if text.lower() == "/cancel":
            _support_reply_awaiting.pop(event.sender_id, None)
            await event.reply("↩️ Reply cancelled.")
            return
        if not text.startswith("/"):
            ref_id = _support_reply_awaiting.pop(event.sender_id)
            kind = "bot_request" if str(ref_id).startswith("#B-") \
                else "support"
            record = (find_bot_request if kind == "bot_request"
                      else find_ticket)(ref_id)
            if not record:
                text_e, buttons_e = error_view(
                    "⚠️ Bot request not found."
                    if kind == "bot_request"
                    else "⚠️ Ticket not found.")
                await event.reply(text_e, buttons=buttons_e)
                return
            if await _relay_owner_reply(event.sender_id, kind,
                                        ref_id, text):
                await event.reply(f"✅ Reply sent for {ref_id}.")
            else:
                await event.reply(
                    f"⚠️ Couldn't deliver your reply for {ref_id} — "
                    "the user may have blocked the bot.")
            return
    if (text and not text.startswith("/")
            and _search_awaiting.get(event.sender_id, 0) > time.time()
            and is_admin(event.sender_id)
            and getattr(event, "is_private", True)):
        _search_awaiting.pop(event.sender_id, None)
        _search_query[event.sender_id] = text[:64]
        view, buttons, _ = search_logs(text)
        await event.reply(view, buttons=buttons)
        return
    cmd = text.split()[0].split("@")[0].lower() if text.startswith("/") else ""
    if cmd == "/ai":
        if not ai_enabled():  # feature hidden when no key configured
            view, buttons = start_view(event.sender_id)
            await event.reply(view, buttons=buttons)
            return
        question = text.split(maxsplit=1)[1].strip() \
            if len(text.split(maxsplit=1)) > 1 else ""
        if not question:
            await event.reply(
                "🤖 Usage: `/ai your question`\n"
                f"Daily cap: {ai_daily_cap(event.sender_id)}/day · "
                f"used {ai_usage_today(event.sender_id)} today.\n"
                + AI_DISCLAIMER)
            return
        try:
            async with _client.action(event.chat_id, "typing"):
                answer = await asyncio.to_thread(
                    ai_ask, event.sender_id, "ask",
                    "You are Anonn, a helpful assistant inside a Telegram "
                    "file-link bot. Be brief and accurate; say when unsure.",
                    question[:4000])
        except AIError as e:
            await event.reply(str(e))
            return
        await event.reply(f"🤖 {md_escape(answer)}\n\n{AI_DISCLAIMER}")
        return
    if cmd == "/batch":
        arg = text.split(maxsplit=1)[1].strip().lower() \
            if len(text.split(maxsplit=1)) > 1 else ""
        key = (event.chat_id, event.sender_id)
        if arg == "cancel":
            await cancel_batch(key, event)
            return
        if arg == "stop":
            batch = _batches.get(key)
            if not batch or not batch["items"]:
                _batches.pop(key, None)
                view, buttons = batch_screen([], True)
                await event.reply(
                    "📦 No files in this batch yet.\n\n" + view,
                    buttons=buttons)
                return
            batch["event"] = event
            await flush_batch(key)
            return
        # start (default): live collecting screen, updated per file
        existing = _batches.get(key)
        items = existing["items"] if existing else []
        _batches[key] = {"items": items, "explicit": True, "event": event,
                         "started": time.time(), "timer": None,
                         "screen_msg": (existing or {}).get("screen_msg")}
        await _update_batch_screen(event, key)
        return
    if cmd in ("/enablechannel", "/disablechannel"):
        await event.reply(
            "📣 **Channel auto-links**\n"
            f"{SEP}\n"
            "1️⃣ Add me as **admin** in your channel\n"
            "     (with edit permission)\n"
            "2️⃣ Post /enablechannel **in the channel**\n"
            "⬇️ New file posts get Download / Watch\n"
            "     buttons automatically\n"
            "🛑 /disablechannel turns it off",
            buttons=with_back(
                [[Button.inline(tu(event.sender_id, "help"),
                                b"ui:help")]], event.sender_id))
        return
    if cmd == "/link":
        view, buttons = help_topic_view("getlink", event.sender_id)
        await event.reply(view, buttons=buttons)
        return
    if cmd == "/broadcast":
        if not is_admin(event.sender_id):
            text_e, buttons_e = error_view(
                tu(event.sender_id, "err_admin_only"), retry=False,
                uid=event.sender_id)
            await event.reply(text_e, buttons=buttons_e)
            return
        arg = text.split(maxsplit=1)[1].strip() \
            if len(text.split(maxsplit=1)) > 1 else ""
        _bc_cur = _broadcast.get(event.sender_id) or {}
        if event.sender_id in _broadcast_sending or (
                _bc_cur.get("stage") in ("stopped", "confirm")
                and _bc_cur.get("remaining")):
            if event.sender_id not in _broadcast_sending:
                _bc_cur["stage"] = "confirm"  # confirm screen shown
                persist_pending()
            view, buttons = broadcast_confirm_view(event.sender_id)
            await event.reply(
                "⏸ A broadcast is "
                + ("sending" if event.sender_id
                   in _broadcast_sending else "stopped")
                + " — resume or cancel it first.\n\n" + view,
                buttons=buttons)
            return
        if arg:
            _broadcast[event.sender_id] = {
                "stage": "audience", "text": arg[:3500], "audience": "all"}
            view, buttons = broadcast_preview_view(event.sender_id)
        else:
            _broadcast[event.sender_id] = {"stage": "compose"}
            view, buttons = broadcast_compose_view()
        await event.reply(view, buttons=buttons)
        return
    if cmd == "/support":
        arg = text.split(maxsplit=1)[1].strip() \
            if len(text.split(maxsplit=1)) > 1 else ""
        if arg:
            await open_support_ticket(event, arg)
        else:
            _support_awaiting[event.sender_id] = time.time() + 600
            view, buttons = support_prompt_view(event.sender_id)
            await event.reply(view, buttons=buttons)
        return
    if cmd == "/admin" or text == "👑 Admin Panel":
        if not getattr(event, "is_private", True):
            return
        if not is_admin(event.sender_id):
            text_e, buttons_e = error_view(
                tu(event.sender_id, "err_admin_only"), retry=False,
                uid=event.sender_id)
            await event.reply(text_e, buttons=buttons_e)
            return
        await _rich_admin_summary(event)
        text, buttons = admin_home(event.sender_id)
        await event.reply(text, buttons=buttons)
        return
    if cmd == "/top":
        view, buttons = top_view(event.sender_id)
        await event.reply(view, buttons=buttons); return
    if cmd in ("/lang", "/language"):
        arg = text.split(maxsplit=1)[1].strip().lower() \
            if len(text.split(maxsplit=1)) > 1 else ""
        if arg in LANG_CODES:
            set_lang(event.sender_id, arg)
            view, buttons = start_view(event.sender_id)
        else:
            view, buttons = lang_picker_view(event.sender_id)
        await event.reply(view, buttons=buttons); return
    if cmd == "/share":
        await event.reply("📤 Share Anonn File Link 👇", buttons=with_back([[Button.url(tu(event.sender_id, "share"), share_bot_url("src_share_cmd"))]], event.sender_id)); return
    if cmd == "/status":
        view, buttons = status_view(event.sender_id)
        await event.reply(view, buttons=buttons)
        return
    if cmd == "/mylinks":
        await _links_topic(event)
        view, buttons = mylinks_view(event.sender_id)
        await event.reply(view, buttons=buttons)
        return
    if cmd == "/start":
        parts = text.split(maxsplit=1)
        if len(parts) > 1:
            await asyncio.to_thread(
                record_source, event, parts[1].split()[0])
        u=STORE.get("users",{}).get(str(event.sender_id),{})
        if not u.get("onboarded") and not is_returning(event.sender_id) and not is_admin(event.sender_id):
            view, buttons = onboarding_view(event.sender_id,1)
        else:
            view, buttons = start_view(event.sender_id)
        await event.reply(view, buttons=buttons)
        return
    if cmd == "/help":
        view, buttons = help_view(event.sender_id)
        await event.reply(view, buttons=buttons)
        return
    if cmd in ("/bots", "/family"):
        view, buttons = family_view(event.sender_id)
        await event.reply(view, buttons=buttons)
        return
    if cmd == "/terms":
        await event.reply(
            terms_text(),
            buttons=with_back(
                [[Button.inline(tu(event.sender_id, "help"),
                                b"ui:help"),
                  Button.inline(tu(event.sender_id, "support"),
                                b"ui:support")]], event.sender_id))
        return
    if cmd == "/paysupport":
        # Stub: this bot sells nothing (Stars tiers live in the unzip
        # bot), but Telegram expects /paysupport on bots that may
        # charge, so answer clearly instead of falling through to chat.
        await event.reply(
            "⭐ **Payment support — Anonn File Link**\n"
            f"{SEP}\n"
            "🆓 This bot is free — sells nothing\n"
            "     No Stars, no cards\n"
            "🎫 Paid for a tier / big-job pass?\n"
            f"     That's @{UNZIP_BOT_USERNAME} — use\n"
            "     /paysupport there with your\n"
            "     Telegram charge ID. See /terms.",
            buttons=with_back([[cross_promo_button(
                "unzip", "src_filelink_paysupport",
                label="Open Unzip")]], event.sender_id))
        return
    if cmd == "/reset":
        with _lock:
            STORE["chats"].pop(str(event.chat_id), None)
            save_store(STORE)
        await event.reply("Memory cleared.")
        return
    if not text:
        return
    if not ANTHROPIC_KEY:
        view, buttons = start_view(event.sender_id)
        await event.reply(view, buttons=buttons)
        return
    chat = str(event.chat_id)
    with _lock:
        convo = STORE["chats"].setdefault(chat, [])
        convo.append({"role": "user", "content": text})
        convo = convo[-20:]
        STORE["chats"][chat] = convo
    try:
        async with _client.action(event.chat_id, "typing"):
            reply = await asyncio.to_thread(ask_claude, list(convo))
    except Exception as e:
        print(f"Claude error: {e!r}", file=sys.stderr)
        record_failure("chat")
        reply, err_buttons = error_view(
            "⚠️ I hit an error. Send a file for a direct link, or retry.")
        convo.pop()
        await event.reply(reply, buttons=err_buttons)
        return
    convo.append({"role": "assistant", "content": reply})
    with _lock:
        STORE["chats"][chat] = convo[-20:]
        save_store(STORE)
    await event.reply(reply)


def _session_crypt(data: bytes) -> bytes:
    """Legacy XOR (read old sessions only)."""
    key = hashlib.sha256((BOT_TOKEN + "anonn-session").encode()).digest()
    return bytes(b ^ key[i % len(key)] for i, b in enumerate(data))

def _session_keystream(nonce, length):
    key = hashlib.sha256((BOT_TOKEN + "anonn-session-v2").encode()).digest()
    out, counter = b"", 0
    while len(out) < length:
        out += hmac.new(key, nonce + counter.to_bytes(8, "big"),
                        hashlib.sha256).digest()
        counter += 1
    return out[:length]

def session_encrypt(value: str) -> bytes:
    nonce = secrets.token_bytes(16)
    data = value.encode()
    ks = _session_keystream(nonce, len(data))
    return b"v2:" + nonce + bytes(a ^ b for a, b in zip(data, ks))

def session_decrypt(raw: bytes) -> str:
    if raw.startswith(b"v2:"):
        nonce, data = raw[3:19], raw[19:]
        ks = _session_keystream(nonce, len(data))
        return bytes(a ^ b for a, b in zip(data, ks)).decode()
    return _session_crypt(raw).decode()  # legacy

def load_session_string():
    if not LOG_TOKEN:
        return None
    try:
        req = urllib.request.Request(
            _gh_contents_url("session.txt"),
            headers={"Authorization": f"Bearer {LOG_TOKEN}",
                     "Accept": "application/vnd.github+json"})
        with urllib.request.urlopen(req, timeout=15) as r:
            saved = json.loads(r.read())
        raw = base64.b64decode(saved["content"])
        return session_decrypt(raw)
    except Exception:
        return None

def save_session_string(value):
    if not LOG_TOKEN or not value:
        return
    def put(sha=None):
        body = {"message": "Update bot session",
                "content": base64.b64encode(
                    session_encrypt(value)).decode()}
        if sha:
            body["sha"] = sha
        req = urllib.request.Request(
            _gh_contents_url("session.txt"),
            data=json.dumps(body).encode(), method="PUT",
            headers={"Authorization": f"Bearer {LOG_TOKEN}",
                     "Accept": "application/vnd.github+json"})
        urllib.request.urlopen(req, timeout=15).read()
    try:
        put()
    except Exception:
        try:
            req = urllib.request.Request(
                _gh_contents_url("session.txt"),
                headers={"Authorization": f"Bearer {LOG_TOKEN}",
                         "Accept": "application/vnd.github+json"})
            with urllib.request.urlopen(req, timeout=15) as r:
                sha = json.loads(r.read())["sha"]
            put(sha)
        except Exception as e:
            print(f"Session save failed: {e}")

class _HTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def handle_error(self, request, client_address):
        # One line, never a traceback storm, never fatal.
        print(f"HTTP handler error from {client_address}: "
              f"{sys.exc_info()[1]!r}", file=sys.stderr, flush=True)


async def _alert_admins_restart(boot, detail=""):
    """Admin DM on every boot; louder on crash-loop. Isolated per
    admin — a failed alert never affects the bot."""
    if not all_admins() or _client is None:
        print(f"Restart (no admin to alert): {boot}", flush=True)
        return
    if boot.get("crash_loop"):
        text = (f"🚨 **Anonn File Link crash-looping** — "
                f"{boot.get('boots_10min')} boots in 10 minutes.\n"
                "Check host logs; /health stays 503 until Telegram "
                "is connected and the loop heartbeat is fresh.")
    else:
        text = (f"🔁 **Anonn File Link restarted** "
                f"(boots in last 10 min: {boot.get('boots_10min')}).")
    if detail:
        text += f"\n{detail}"
    for admin_id in all_admins():
        try:
            await _client.send_message(admin_id, text)
        except FloodWaitError as e:
            print(f"Restart alert FloodWait {e.seconds}s",
                  file=sys.stderr, flush=True)
        except Exception as e:
            print(f"Restart alert failed for {admin_id}: {e!r}",
                  file=sys.stderr, flush=True)


async def _save_session_async():
    try:
        if StringSession and _client is not None:
            await asyncio.to_thread(
                save_session_string, _client.session.save())
    except Exception as e:
        _log_exc("save session", e)


async def _run_forever(client, on_connected=None, sleep=None):
    """Connect / run / reconnect loop: FloodWait sleeps it out,
    transient failures back off exponentially with jitter (capped),
    fatal auth errors surface, shutdown drains and exits cleanly.
    The process only dies on a fatal config/auth error or signal."""
    global _connected, _heartbeat_at, _ever_connected
    attempt = 0
    first = True

    async def _sleep(delay):
        if sleep is not None:
            await sleep(delay)
        elif _shutdown_async_event is not None:
            try:
                await asyncio.wait_for(
                    _shutdown_async_event.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass
        else:
            await asyncio.sleep(delay)

    while not _shutting_down:
        connected_at = None
        try:
            if _shutdown_async_event is not None:
                start_task = asyncio.ensure_future(
                    client.start(bot_token=BOT_TOKEN))
                shut_task = asyncio.ensure_future(
                    _shutdown_async_event.wait())
                try:
                    done, _pending = await asyncio.wait(
                        {start_task, shut_task},
                        return_when=asyncio.FIRST_COMPLETED)
                except asyncio.CancelledError:
                    start_task.cancel(); shut_task.cancel()
                    raise
                shut_task.cancel()
                if shut_task in done and start_task not in done:
                    start_task.cancel()
                    await asyncio.gather(start_task,
                                         return_exceptions=True)
                    break
                if not start_task.cancelled() \
                        and start_task.exception() is not None:
                    raise start_task.exception()
            else:
                await client.start(bot_token=BOT_TOKEN)
            _connected = True
            _ever_connected = True
            _heartbeat_at = time.time()
            connected_at = time.time()
            print(f"Anonn File Link running on port {PORT} "
                  f"(public: {PUBLIC_BASE_URL or 'unset'})",
                  flush=True)
            if on_connected is not None:
                try:
                    on_connected(first)
                except Exception as e:
                    _log_exc("on_connected", e)
            first = False
            if _shutdown_async_event is not None:
                run_task = asyncio.ensure_future(
                    client.run_until_disconnected())
                shut_task = asyncio.ensure_future(
                    _shutdown_async_event.wait())
                try:
                    done, _pending = await asyncio.wait(
                        {run_task, shut_task},
                        return_when=asyncio.FIRST_COMPLETED)
                except asyncio.CancelledError:
                    run_task.cancel()
                    shut_task.cancel()
                    raise
                if shut_task in done and run_task not in done:
                    # Drain handlers/streams, then disconnect so the
                    # run task ends; main's finally flushes state.
                    await _wait_inflight(SHUTDOWN_TIMEOUT * 0.5)
                    try:
                        await asyncio.wait_for(
                            client.disconnect(),
                            timeout=max(1, SHUTDOWN_TIMEOUT * 0.3))
                    except Exception as e:
                        _log_exc("shutdown disconnect", e)
                    run_task.cancel()
                    await asyncio.gather(run_task,
                                         return_exceptions=True)
                    break
                shut_task.cancel()
                if not run_task.cancelled() \
                        and run_task.exception() is not None:
                    raise run_task.exception()
            else:
                await client.run_until_disconnected()
            if _shutting_down:
                break
            raise ConnectionError("Telegram disconnected")
        except asyncio.CancelledError:
            _connected = False
            raise
        except FloodWaitError as e:
            _connected = False
            if _shutting_down:
                break
            delay = floodwait_delay(e)
            print(f"FloodWait {getattr(e, 'seconds', '?')}s; "
                  f"sleeping {delay:.0f}s (bot alive, /health 503)",
                  flush=True)
            _record_failure_safe("floodwait")
            await _sleep(delay)
        except Exception as e:
            _connected = False
            if type(e).__name__ in _FATAL_AUTH_ERRORS:
                print(f"Fatal Telegram auth/config error: {e!r}",
                      file=sys.stderr, flush=True)
                raise
            if _shutting_down:
                break
            # A connection that lasted a while resets the backoff;
            # rapid disconnects back off harder each time.
            attempt = attempt + 1 if connected_at is None \
                or time.time() - connected_at < 60 else 1
            delay = backoff_delay(attempt)
            print(f"Telegram connection failed ({e!r}); "
                  f"reconnecting in {delay:.0f}s "
                  f"(attempt {attempt})",
                  file=sys.stderr, flush=True)
            _record_failure_safe("reconnect")
            await _sleep(delay)
        finally:
            if _shutting_down:
                _connected = False


async def main():
    global _client, _loop, _connected, _http_server
    global _shutdown_async_event
    missing = [n for n, v in [
        ("TELEGRAM_BOT_TOKEN", BOT_TOKEN),
        ("TELEGRAM_API_ID", API_ID),
        ("TELEGRAM_API_HASH", API_HASH),
    ] if not v]
    if missing:
        sys.exit(f"Missing environment variables: {', '.join(missing)}")
    try:
        api_id = int(API_ID)
    except (TypeError, ValueError):
        sys.exit("TELEGRAM_API_ID must be a number")
    _loop = asyncio.get_running_loop()
    _shutdown_async_event = asyncio.Event()
    if _shutdown_thread_event.is_set():
        _shutdown_async_event.set()
    install_signal_handlers(_loop)
    cleanup_stale_temps()
    ThreadingHTTPServer.request_queue_size = HTTP_REQUEST_QUEUE
    server = _HTTPServer(("0.0.0.0", PORT), Handler)
    _http_server = server
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        load_log_from_github()  # before handlers go live: no race
        check = startup_self_check()
        counts, flush_keys = restore_pending()
        boot = record_boot()
        if boot["crash_loop"]:
            print(f"CRASH LOOP: {boot['boots_10min']} boots in "
                  "10 minutes", file=sys.stderr, flush=True)
        saved_session = load_session_string()
        session = StringSession(saved_session) if StringSession \
            else SESSION_FILE
        _client = TelegramClient(session, api_id, API_HASH,
                                 **_tg_client_kwargs())
        _client.add_event_handler(
            guarded_handler("message", on_message),
            events.NewMessage(incoming=True))
        _client.add_event_handler(
            guarded_handler("callback", on_callback),
            events.CallbackQuery)
        _client.add_event_handler(
            guarded_handler("inline", on_inline), events.InlineQuery)
        _spawn(_watchdog(), "watchdog")

        def _on_connected(first):
            _spawn(_save_session_async(), "save session")
            if not first:
                return
            _start_botapi10()
            if EXTRA_BOT_TOKENS:
                # Extra streaming lanes connect in the background;
                # downloads use main until each lane is ready.
                _spawn(start_pool(), "stream pool")
            for key in flush_keys:
                _spawn(flush_batch(key), "restored batch flush")
            detail = (f"Log repo: {check.get('log_repo')}; "
                      f"pending restored: {counts}")
            _spawn(_alert_admins_restart(boot, detail),
                   "restart alert")

        await _run_forever(_client, on_connected=_on_connected)
    finally:
        await _graceful_shutdown(server)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass  # SIGINT before handlers installed / second Ctrl-C
