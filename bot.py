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
    GITHUB_TOKEN/GITHUB_REPO   optional: URL messages get uploaded to
                         GitHub Releases instead of proxied
    ANTHROPIC_API_KEY    optional: Claude chat replies to text messages
    CLAUDE_MODEL         default: claude-sonnet-5-6
"""

import asyncio
import base64
import hashlib
import hmac
import json
import re
import os
import sys
import threading
import time
import urllib.parse
import urllib.request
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

BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
API_ID = os.environ.get("TELEGRAM_API_ID", "")
API_HASH = os.environ.get("TELEGRAM_API_HASH", "")
PUBLIC_BASE_URL = os.environ.get("PUBLIC_BASE_URL", "").rstrip("/")
PORT = int(os.environ.get("PORT", "8080"))
LINK_SECRET = os.environ.get("LINK_SECRET") or hashlib.sha256(
    ("anonn-file-link:" + BOT_TOKEN).encode()
).hexdigest()
DATA_FILE = os.environ.get("DATA_FILE", "data.json")
SESSION_FILE = os.environ.get("SESSION_FILE", "anonn")
GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "")
GITHUB_REPO = os.environ.get("GITHUB_REPO", "")
LOG_TOKEN = os.environ.get("LOG_TOKEN", "")
LOG_REPO = os.environ.get("LOG_REPO",
    "nadeemshahzulfi1166-design/anonn-file-link-log")
ANTHROPIC_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
MODEL = os.environ.get("CLAUDE_MODEL", "claude-sonnet-5-6")
ALLOWED = {
    int(x) for x in os.environ.get("ALLOWED_USER_IDS", "").replace(" ", "").split(",") if x
}
# Owner(s) allowed to use /admin (stats + file log). Set ADMIN_USER_IDS on host.
ADMIN_IDS = {
    int(x) for x in os.environ.get("ADMIN_USER_IDS", "").replace(" ", "").split(",") if x
}

_lock = threading.Lock()
_client = None
_loop = None


def load_store():
    try:
        with open(DATA_FILE) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {"files": {}, "chats": {}, "users": {}, "log": []}


def save_store(store):
    tmp = DATA_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(store, f)
    os.replace(tmp, DATA_FILE)


STORE = load_store()

# ------------------------------------------- Permanent log (private GitHub)
# Free-server disk wipes on restart; this private repo does not. The log
# (users + file entries, no file contents) syncs there on every change
# and loads back on startup. Token: fine-grained, this repo only,
# Contents read/write, no expiration -- so it cannot die on its own.

def is_admin(uid):
    return uid in ADMIN_IDS or uid in STORE.get("admins", [])

def all_admins():
    return ADMIN_IDS | set(STORE.get("admins", []))

_log_sha = None
_log_lock = threading.Lock()

def _gh_log(method, payload=None):
    req = urllib.request.Request(
        f"https://api.github.com/repos/{LOG_REPO}/contents/log.json",
        data=json.dumps(payload).encode() if payload else None,
        headers={"Authorization": f"Bearer {LOG_TOKEN}",
                 "Accept": "application/vnd.github+json",
                 "User-Agent": "anonn-file-link"},
        method=method)
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())

def load_log_from_github():
    global _log_sha
    if not LOG_TOKEN:
        print("LOG_TOKEN unset; log is local-only")
        return
    try:
        data = _gh_log("GET")
        _log_sha = data["sha"]
        saved = json.loads(base64.b64decode(data["content"]))
        with _lock:
            # Merge, never overwrite: local entries not yet synced survive.
            seen = {(e.get("chat_id"), e.get("message_id"))
                    for e in saved.get("log", [])}
            extra = [e for e in STORE.get("log", [])
                     if (e.get("chat_id"), e.get("message_id")) not in seen]
            STORE["log"] = (saved.get("log", []) + extra)[-500:]
            users = saved.get("users", {})
            for uid, u in STORE.get("users", {}).items():
                if uid not in users or u["files"] > users[uid]["files"]:
                    users[uid] = u
            STORE["users"] = users
            STORE["admins"] = sorted(set(STORE.get("admins", []))
                                     | set(saved.get("admins", [])))
            STORE["blocked"] = sorted(set(STORE.get("blocked", []))
                                      | set(saved.get("blocked", [])))
            save_store(STORE)
        print(f"Loaded permanent log: {len(STORE['log'])} files")
    except Exception as e:
        print(f"Permanent log load failed: {e!r}", file=sys.stderr)

def _sync_log():
    global _log_sha
    if not LOG_TOKEN:
        return
    with _log_lock:
        attempt = 0
        while True:  # retry until synced; log must not be lost
            attempt += 1
            try:
                with _lock:
                    payload = {"users": STORE.get("users", {}),
                               "log": STORE.get("log", []),
                               "admins": STORE.get("admins", []),
                               "blocked": STORE.get("blocked", [])}
                body = {"message": "Update admin log",
                        "content": base64.b64encode(
                            json.dumps(payload).encode()).decode()}
                if _log_sha:
                    body["sha"] = _log_sha
                _log_sha = _gh_log("PUT", body)["content"]["sha"]
                return
            except Exception as e:
                print(f"Log sync attempt {attempt} failed: {e!r}",
                      file=sys.stderr)
                try:  # sha may be stale; refresh and retry
                    _log_sha = _gh_log("GET")["sha"]
                except Exception:
                    pass
                time.sleep(min(60, 2 * attempt))

def sync_log_async():
    threading.Thread(target=_sync_log, daemon=True).start()



def sign(key):
    return hmac.new(LINK_SECRET.encode(), key.encode(), hashlib.sha256).hexdigest()[:32]


def direct_link(meta):
    """Stateless signed link: metadata rides in the URL, so links survive
    restarts/redeploys (free hosts wipe local files like data.json)."""
    payload = base64.urlsafe_b64encode(
        json.dumps(meta, separators=(",", ":")).encode()
    ).decode().rstrip("=")
    return f"{PUBLIC_BASE_URL}/d/{sign(payload)}/{payload}"


def stream_link(meta):
    return direct_link(meta).replace("/d/", "/s/", 1)

def decode_link(payload):
    pad = "=" * (-len(payload) % 4)
    return json.loads(base64.urlsafe_b64decode(payload + pad))


def human_size(size):
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024


def file_key(chat_id, message_id):
    return f"{chat_id}_{message_id}"


LANDING = """<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Anonn File Link — Telegram File to Direct Download Link Bot</title>
<meta name="description" content="Free Telegram bot that turns any file up to 2 GB into a direct download link and stream link. No expiry, no re-upload, resumable downloads, watch videos online. File to link, direct link generator.">
<meta name="keywords" content="telegram file to link, file to link bot, direct download link, telegram direct link generator, stream telegram video, file sharing bot">
<meta property="og:title" content="Anonn File Link — Telegram File to Link Bot">
<meta property="og:description" content="Send a file, get a direct download + stream link. Up to 2 GB, no expiry.">
<style>body{font-family:system-ui;background:#0b1020;color:#e8ecff;display:grid;place-items:center;min-height:100vh;margin:0;text-align:center;padding:24px}a{background:linear-gradient(90deg,#22d3ee,#a78bfa);color:#0b1020;font-weight:700;padding:14px 28px;border-radius:999px;text-decoration:none;display:inline-block;margin-top:18px}h1{font-size:2.2rem;margin:.2em 0}p{color:#aab3d6;max-width:520px;line-height:1.6}</style>
</head><body><main><div style="font-size:3rem">🔗⬇️</div>
<h1>Anonn File Link</h1>
<p>Telegram file to direct download link bot. Send any file up to 2 GB, get a direct download and stream link instantly. No expiry, no re-upload — streams straight from Telegram.</p>
<a href="https://t.me/anonn_file_link_bot">Open @anonn_file_link_bot</a>
</main></body></html>"""

# ---------------------------------------------------------------- HTTP side

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/":
            body = LANDING.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if parsed.path == "/health":
            body = b"Anonn File Link is running."
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        parts = parsed.path.split("/")
        if len(parts) == 4 and parts[1] in ("d", "s"):
            sig, payload = parts[2], urllib.parse.unquote(parts[3])
            if not hmac.compare_digest(sig, sign(payload)):
                self.send_error(403, "Bad link signature")
                return
            try:
                meta = decode_link(payload)
            except Exception:
                meta = STORE["files"].get(payload)  # old-style links
            if not meta:
                self.send_error(404, "Unknown file")
                return
            self.stream_file(meta, inline=(parts[1] == "s"))
            return
        self.send_error(404, "Not found")

    def stream_file(self, meta, inline=False):
        """Stream from Telegram via MTProto, honoring Range requests."""
        size = meta["size"]
        start, end = 0, size - 1
        range_header = self.headers.get("Range", "")
        if range_header.startswith("bytes="):
            try:
                lo, _, hi = range_header[6:].partition("-")
                if lo:
                    start = int(lo)
                if hi:
                    end = min(int(hi), size - 1)
            except ValueError:
                pass
        length = end - start + 1

        # Stream chunk-by-chunk: first byte goes out immediately and a
        # 2 GB file never sits in RAM (free hosts have ~512 MB).
        async def open_stream():
            message = await _client.get_messages(meta["chat_id"], ids=meta["message_id"])
            if not message or not message.media:
                raise RuntimeError("message/media gone")
            return _client.iter_download(
                message.media, offset=start, chunk_size=512 * 1024
            )

        try:
            ait = asyncio.run_coroutine_threadsafe(open_stream(), _loop).result(timeout=120)
            first = asyncio.run_coroutine_threadsafe(ait.__anext__(), _loop).result(timeout=300)
        except StopAsyncIteration:
            first = b""
        except Exception as e:
            print(f"Stream error: {e!r}", file=sys.stderr)
            self.send_error(502, "Could not fetch file from Telegram")
            return

        self.send_response(206 if range_header else 200)
        self.send_header("Content-Type", meta.get("mime") or "application/octet-stream")
        self.send_header(
            "Content-Disposition",
            f'attachment; filename="{urllib.parse.quote(meta["name"])}"',
        )
        self.send_header("Accept-Ranges", "bytes")
        if range_header:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.send_header("Content-Length", str(length))
        self.end_headers()

        remaining = length
        chunk = first
        while remaining > 0:
            if not chunk:
                break
            piece = chunk[:remaining]
            try:
                self.wfile.write(piece)
            except (BrokenPipeError, ConnectionResetError):
                return
            remaining -= len(piece)
            if remaining <= 0:
                break
            try:
                chunk = asyncio.run_coroutine_threadsafe(
                    ait.__anext__(), _loop
                ).result(timeout=300)
            except StopAsyncIteration:
                break
            except Exception as e:
                print(f"Stream error mid-download: {e!r}", file=sys.stderr)
                break

# ------------------------------------------------------------- GitHub (opt)

def github_upload(name, data):
    def api(method, path, payload=None, raw=None):
        url = path if path.startswith("http") else f"https://api.github.com{path}"
        body = raw if raw is not None else json.dumps(payload).encode()
        req = urllib.request.Request(
            url,
            data=body,
            headers={
                "Authorization": f"Bearer {GITHUB_TOKEN}",
                "Accept": "application/vnd.github+json",
                "User-Agent": "anonn-file-link",
                "Content-Type": "application/octet-stream" if raw else "application/json",
            },
            method=method,
        )
        with urllib.request.urlopen(req, timeout=600) as resp:
            return json.loads(resp.read() or b"{}")

    tag = "files-" + time.strftime("%Y%m%d-%H%M%S")
    release = api("POST", f"/repos/{GITHUB_REPO}/releases",
                  {"tag_name": tag, "name": f"Files {tag}"})
    upload_url = release["upload_url"].split("{")[0]
    asset = api("POST", f"{upload_url}?name={urllib.parse.quote(name)}", raw=data)
    return asset["browser_download_url"]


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
        result = json.loads(resp.read())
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
    with _lock:
        users = STORE.setdefault("users", {})
        u = users.setdefault(str(event.sender_id), {
            "name": display, "username": uname, "files": 0, "bytes": 0,
            "first": now, "last": now,
        })
        u.update(name=display, username=uname, last=now)
        u["files"] += 1
        u["bytes"] += size
        STORE.setdefault("log", []).append({
            "time": now, "user": display, "username": uname,
            "user_id": event.sender_id, "file": name, "size": size,
            "chat_id": (meta or {}).get("chat_id"),
            "message_id": (meta or {}).get("message_id"),
            "mime": (meta or {}).get("mime"),
        })
        STORE["log"] = STORE["log"][-500:]
        save_store(STORE)
    sync_log_async()
    return display, uname


def admin_report():
    """Clean user-wise log: one section per user, their files under them."""
    users = STORE.get("users", {})
    log = STORE.get("log", [])
    total_files = sum(u["files"] for u in users.values())
    total_bytes = sum(u["bytes"] for u in users.values())
    lines = [
        "👑 **Admin — Anonn File Link**",
        f"👥 {len(users)} users · 📂 {total_files} files · 📦 {human_size(total_bytes)}",
        "━━━━━━━━━━━━━━━",
    ]
    if not users:
        lines.append("Nobody has used it yet.")
    # Most active users first
    ranked = sorted(users.items(), key=lambda kv: kv[1]["files"], reverse=True)
    for uid, u in ranked[:10]:
        handle = f" (@{u['username']})" if u.get("username") else ""
        lines.append(f"👤 **{u['name']}**{handle}")
        lines.append(
            f"   {u['files']} files · {human_size(u['bytes'])} · "
            f"last {u['last']}"
        )
        mine = [e for e in log if str(e["user_id"]) == uid][-5:][::-1]
        for e in mine:
            lines.append(f"   📄 {e['file']} ({human_size(e['size'])}) — {e['time']}")
        lines.append("")
    lines.append("🔸 Stats reset when the free server restarts; "
                 "file alerts in your DM are the permanent log.")
    return "\n".join(lines)

# ------------------------------------------------------- Admin panel UI
# Cool style (researched): one panel message edited in place per tap,
# emoji section headers, divider lines, 2-button rows, back/refresh.

def _short(text, n=38):
    return text if len(text) <= n else text[:n - 1] + "…"

def admin_home():
    users, log = STORE.get("users", {}), STORE.get("log", [])
    total = sum(u["files"] for u in users.values())
    size = sum(u["bytes"] for u in users.values())
    text = ("👑 **Admin Panel — Anonn File Link**\n"
            "━━━━━━━━━━━━━━━\n"
            f"👥 **{len(users)}** users   📂 **{total}** files   "
            f"📦 **{human_size(size)}**\n"
            "━━━━━━━━━━━━━━━\n"
            "Pick a section 👇")
    buttons = [
        [Button.inline(f"👥 Users ({len(users)})", b"adm:users"),
         Button.inline("🕘 Recent Files", b"adm:recent")],
        [Button.inline("🔄 Refresh", b"adm:home")],
    ]
    return text, buttons

def admin_users():
    users = STORE.get("users", {})
    ranked = sorted(users.items(), key=lambda kv: kv[1]["files"], reverse=True)
    lines = ["👥 **Select a user**", "━━━━━━━━━━━━━━━"]
    buttons = []
    for uid, u in ranked[:15]:
        handle = f" @{u['username']}" if u.get("username") else ""
        lines.append(f"👤 **{u['name']}**{handle} — {u['files']} files · "
                     f"{human_size(u['bytes'])}")
        buttons.append([Button.inline(
            _short(f"👤 {u['name']} · {u['files']} files"),
            f"adm:u:{uid}".encode())])
    if not ranked:
        lines.append("Nobody has used it yet.")
    buttons.append([Button.inline("🔙 Back", b"adm:home")])
    return "\n".join(lines), buttons

def _file_button(e):
    return [Button.inline(
        _short(f"📄 {e['file']} ({human_size(e['size'])})"),
        f"adm:f:{e.get('chat_id')}:{e.get('message_id')}".encode())]

def admin_user(uid):
    u = STORE.get("users", {}).get(uid, {})
    mine = [e for e in STORE.get("log", []) if str(e["user_id"]) == uid]
    handle = f" (@{u['username']})" if u.get("username") else ""
    lines = [f"👤 **{u.get('name', uid)}**{handle}", "━━━━━━━━━━━━━━━",
             f"📂 {u.get('files', 0)} files · 📦 {human_size(u.get('bytes', 0))}",
             f"🕘 Last: {u.get('last', '-')}", "",
             "Tap a file to fetch it 👇"]
    buttons = [_file_button(e) for e in mine[-15:][::-1]]
    if int(uid) in ADMIN_IDS:
        buttons.append([Button.inline("👑 Owner (permanent)", b"adm:home")])
    elif int(uid) in STORE.get("admins", []):
        buttons.append([Button.inline("⛔ Remove Admin",
                        f"adm:demote:{uid}".encode())])
    else:
        buttons.append([Button.inline("👑 Make Admin",
                        f"adm:promote:{uid}".encode())])
    if int(uid) not in ADMIN_IDS:
        if int(uid) in STORE.get("blocked", []):
            buttons.append([Button.inline("✅ Unblock User",
                            f"adm:unblock:{uid}".encode())])
        else:
            buttons.append([Button.inline("🚫 Block User",
                            f"adm:block:{uid}".encode())])
    buttons.append([Button.inline("🔙 Users", b"adm:users"),
                    Button.inline("🏠 Panel", b"adm:home")])
    return "\n".join(lines), buttons

def admin_recent():
    log = STORE.get("log", [])[-15:][::-1]
    lines = ["🕘 **Recent files**", "━━━━━━━━━━━━━━━",
             "Tap a file to fetch it 👇"]
    buttons = [_file_button(e) for e in log]
    if not log:
        lines.append("No files logged yet.")
    buttons.append([Button.inline("🔙 Back", b"adm:home")])
    return "\n".join(lines), buttons

def _find_log(chat_id, message_id):
    for e in reversed(STORE.get("log", [])):
        if str(e.get("chat_id")) == chat_id and str(e.get("message_id")) == message_id:
            return e
    return None

def admin_file(chat_id, message_id):
    e = _find_log(chat_id, message_id)
    if not e:
        return ("⚠️ That log entry is gone (server restarted).",
                [[Button.inline("🏠 Panel", b"adm:home")]])
    meta = {"chat_id": e["chat_id"], "message_id": e["message_id"],
            "name": e["file"], "size": e["size"], "mime": e.get("mime")}
    link = direct_link(meta) if PUBLIC_BASE_URL else ""
    text = (f"📄 **{e['file']}**\n━━━━━━━━━━━━━━━\n"
            f"👤 {e['user']}\n📦 {human_size(e['size'])}\n🕘 {e['time']}")
    buttons = []
    if link:
        buttons.append([Button.url("⬇️ Download Link", link)])
    buttons.append([Button.inline("📤 Fetch File Here",
                    f"adm:get:{chat_id}:{message_id}".encode())])
    buttons.append([Button.inline("🔙 User", f"adm:u:{e['user_id']}".encode()),
                    Button.inline("🏠 Panel", b"adm:home")])
    return text, buttons

async def on_callback(event):
    if not is_admin(event.sender_id):
        await event.answer("⛔ Admin only.", alert=True)
        return
    data = event.data.decode()
    try:
        if data == "adm:home":
            text, buttons = admin_home()
        elif data == "adm:users":
            text, buttons = admin_users()
        elif data == "adm:recent":
            text, buttons = admin_recent()
        elif data.startswith("adm:u:"):
            text, buttons = admin_user(data[6:])
        elif data.startswith("adm:f:"):
            _, _, chat_id, message_id = data.split(":", 3)
            text, buttons = admin_file(chat_id, message_id)
        elif data.startswith(("adm:promote:", "adm:demote:", "adm:block:", "adm:unblock:")):
            if event.sender_id not in ADMIN_IDS:
                await event.answer("⛔ Only the owner can change admins.",
                                   alert=True)
                return
            uid = int(data.split(":")[2])
            admins = set(STORE.get("admins", []))
            blocked = set(STORE.get("blocked", []))
            if data.startswith("adm:promote:"):
                admins.add(uid)
            elif data.startswith("adm:demote:"):
                admins.discard(uid)
            elif data.startswith("adm:block:"):
                blocked.add(uid)
            else:
                blocked.discard(uid)
            with _lock:
                STORE["admins"] = sorted(admins)
                STORE["blocked"] = sorted(blocked)
                save_store(STORE)
            sync_log_async()
            await event.answer("👑 Admin updated.")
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
            await _client.forward_messages(
                event.sender_id, int(message_id), from_peer=int(chat_id))
            return
        else:
            await event.answer()
            return
        await event.edit(text, buttons=buttons)
        await event.answer()
    except Exception as e:
        print(f"Admin callback error: {e!r}", file=sys.stderr)
        await event.answer("⚠️ Something failed.", alert=True)


_rate = {}

async def on_message(event):
    if event.sender_id in STORE.get("blocked", []):
        await event.reply("🚫 You are blocked from using this bot.")
        return
    if ALLOWED and event.sender_id not in ALLOWED:
        await event.reply("Sorry, this bot is private.")
        return
    message = event.message
    text = (message.text or "").strip()

    if message.media and not text.startswith("/"):
        if not is_admin(event.sender_id):
            now = time.time()
            hits = [t for t in _rate.get(event.sender_id, [])
                    if now - t < 3600]
            if len(hits) >= 30:
                await event.reply("⏳ Rate limit: 30 files/hour. Try later.")
                return
            hits.append(now)
            _rate[event.sender_id] = hits
        file = message.file
        name = (file.name if file else None) or f"file_{message.id}"
        size = file.size if file else 0
        meta = {
            "chat_id": event.chat_id,
            "message_id": message.id,
            "name": name,
            "size": size,
            "mime": file.mime_type if file else None,
        }
        if not PUBLIC_BASE_URL:
            await event.reply("PUBLIC_BASE_URL is not set on the server yet.")
            return
        display, uname = record_use(event, name, size, meta)
        link = direct_link(meta)
        for admin_id in all_admins():
            if admin_id != event.sender_id:
                try:
                    handle = f" (@{uname})" if uname else ""
                    await _client.send_message(
                        admin_id,
                        f"📥 **New file**\n👤 {display}{handle} "
                        f"(`{event.sender_id}`)\n📂 {name}\n"
                        f"📦 {human_size(size)}\n📥 {link}\n🆔 {event.chat_id}:{message.id}:{size}",
                        buttons=[Button.url("⬇️ Download", link)],
                    )
                    # Forward the actual file too, so the owner can open
                    # it in Telegram, not just see its name in the log.
                    await _client.forward_messages(admin_id, message)
                except Exception as e:
                    print(f"Admin notify error: {e!r}", file=sys.stderr)
        safe_name = name.replace("_", "\\_").replace("*", "\\*").replace("`", "\\`")
        await event.reply(
            f"⚡ **Your Link Generated!**\n\n"
            f"📂 **File:** {safe_name}\n"
            f"📦 **Size:** {human_size(size)}\n"
            f"📥 **Download:** {link}\n\n"
            f"🔸 No expiry — streams straight from Telegram.",
            buttons=[Button.url("⬇️ Download", link)] +
                    ([Button.url("▶️ Watch / Stream", stream_link(meta))]
                     if (meta.get("mime") or "").startswith(
                         ("video/", "audio/")) else []),
        )
        return

    if text.startswith("/admin") or text == "👑 Admin Panel":
        if not is_admin(event.sender_id):
            await event.reply("⛔ Admin only.")
            return
        text, buttons = admin_home()
        await event.reply(text, buttons=buttons)
        return
    if text.startswith(("/start", "/help")):
        await event.reply(
            "🔗 **Anonn File Link**\n\n"
            "Send me any file (up to 2 GB) and I'll turn it into a "
            "direct download link. ⚡\n"
            "No re-upload, no expiry — it streams straight from Telegram.\n\n"
            "⚠️ **Disclaimer:** Do not use this bot for 18+ content, "
            "copyrighted material you don't own, or anything illegal. "
            "You are responsible for the files you share. Abuse = ban. "
            "See /terms.",
            buttons=[[Button.text("👑 Admin Panel", resize=True)]]
            if is_admin(event.sender_id) else None,
        )
        return
    if text.startswith("/terms"):
        await event.reply(
            "📜 **Terms — Anonn File Link**\n\n"
            "• This bot only creates links to files you send it.\n"
            "• 🚫 No 18+/adult content.\n"
            "• 🚫 No copyrighted material you don't have rights to share.\n"
            "• 🚫 Nothing illegal, harmful, or spam.\n"
            "• You are fully responsible for your files and links.\n"
            "• Abuse may get you banned and content reported/removed."
        )
        return
    if text.startswith("/reset"):
        with _lock:
            STORE["chats"].pop(str(event.chat_id), None)
            save_store(STORE)
        await event.reply("Memory cleared.")
        return
    if text.startswith(("http://", "https://")) and GITHUB_TOKEN and GITHUB_REPO:
        url = text.split()[0]
        name = os.path.basename(urllib.parse.unquote(urllib.parse.urlparse(url).path)) or "download.bin"
        await event.reply(f"Downloading {name} and uploading to GitHub ...")
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "anonn-file-link"})
            with urllib.request.urlopen(req, timeout=600) as resp:
                data = resp.read(2 * 1024**3 + 1)
            if len(data) > 2 * 1024**3:
                await event.reply("Too big for a GitHub release asset (2 GB cap).")
                return
            link = github_upload(name, data)
            await event.reply(f"Direct download link for {name}:\n{link}")
        except Exception as e:
            print(f"GitHub mode error: {e!r}", file=sys.stderr)
            await event.reply("That download/upload failed.")
        return
    if not text:
        return
    if not ANTHROPIC_KEY:
        await event.reply("Send me a file and I'll turn it into a direct link.")
        return
    chat = str(event.chat_id)
    with _lock:
        convo = STORE["chats"].setdefault(chat, [])
        convo.append({"role": "user", "content": text})
        convo = convo[-20:]
        STORE["chats"][chat] = convo
    try:
        async with _client.action(event.chat_id, "typing"):
            reply = ask_claude(convo)
    except Exception as e:
        print(f"Claude error: {e!r}", file=sys.stderr)
        reply = "I hit an error. Send a file for a direct link, or try again."
        convo.pop()
    convo.append({"role": "assistant", "content": reply})
    with _lock:
        STORE["chats"][chat] = convo[-20:]
        save_store(STORE)
    await event.reply(reply)


def _session_crypt(data: bytes) -> bytes:
    key = hashlib.sha256((BOT_TOKEN + "anonn-session").encode()).digest()
    return bytes(b ^ key[i % len(key)] for i, b in enumerate(data))

def load_session_string():
    if not LOG_TOKEN:
        return None
    try:
        req = urllib.request.Request(
            f"https://api.github.com/repos/{LOG_REPO}"
            "/contents/session.txt",
            headers={"Authorization": f"Bearer {LOG_TOKEN}",
                     "Accept": "application/vnd.github+json"})
        with urllib.request.urlopen(req, timeout=15) as r:
            saved = json.loads(r.read())
        raw = base64.b64decode(saved["content"])
        return _session_crypt(raw).decode()
    except Exception:
        return None

def save_session_string(value):
    if not LOG_TOKEN or not value:
        return
    def put(sha=None):
        body = {"message": "Update bot session",
                "content": base64.b64encode(
                    _session_crypt(value.encode())).decode()}
        if sha:
            body["sha"] = sha
        req = urllib.request.Request(
            f"https://api.github.com/repos/{LOG_REPO}"
            "/contents/session.txt",
            data=json.dumps(body).encode(), method="PUT",
            headers={"Authorization": f"Bearer {LOG_TOKEN}",
                     "Accept": "application/vnd.github+json"})
        urllib.request.urlopen(req, timeout=15).read()
    try:
        put()
    except Exception:
        try:
            req = urllib.request.Request(
                f"https://api.github.com/repos/{LOG_REPO}"
                "/contents/session.txt",
                headers={"Authorization": f"Bearer {LOG_TOKEN}",
                         "Accept": "application/vnd.github+json"})
            with urllib.request.urlopen(req, timeout=15) as r:
                sha = json.loads(r.read())["sha"]
            put(sha)
        except Exception as e:
            print(f"Session save failed: {e}")

async def main():
    global _client, _loop
    missing = [n for n, v in [
        ("TELEGRAM_BOT_TOKEN", BOT_TOKEN),
        ("TELEGRAM_API_ID", API_ID),
        ("TELEGRAM_API_HASH", API_HASH),
    ] if not v]
    if missing:
        sys.exit(f"Missing environment variables: {', '.join(missing)}")
    _loop = asyncio.get_running_loop()
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    saved_session = load_session_string()
    session = StringSession(saved_session) if StringSession else SESSION_FILE
    _client = TelegramClient(session, int(API_ID), API_HASH)
    _client.add_event_handler(on_message, events.NewMessage(incoming=True))
    _client.add_event_handler(on_callback, events.CallbackQuery)
    while True:  # FloodWait: sleep it out, never crash-loop
        try:
            await _client.start(bot_token=BOT_TOKEN)
            if StringSession:
                save_session_string(_client.session.save())
            break
        except FloodWaitError as e:
            print(f"FloodWait {e.seconds}s; sleeping")
            await asyncio.sleep(e.seconds + 5)
    load_log_from_github()
    print(f"Anonn File Link running on port {PORT} (public: {PUBLIC_BASE_URL or 'unset'})")
    await _client.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())
