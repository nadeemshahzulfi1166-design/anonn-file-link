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


def sign(key):
    return hmac.new(LINK_SECRET.encode(), key.encode(), hashlib.sha256).hexdigest()[:32]


def direct_link(meta):
    """Stateless signed link: metadata rides in the URL, so links survive
    restarts/redeploys (free hosts wipe local files like data.json)."""
    payload = base64.urlsafe_b64encode(
        json.dumps(meta, separators=(",", ":")).encode()
    ).decode().rstrip("=")
    return f"{PUBLIC_BASE_URL}/d/{sign(payload)}/{payload}"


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


# ---------------------------------------------------------------- HTTP side

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path in ("/", "/health"):
            body = b"Anonn File Link is running."
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        parts = parsed.path.split("/")
        if len(parts) == 4 and parts[1] == "d":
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
            self.stream_file(meta)
            return
        self.send_error(404, "Not found")

    def stream_file(self, meta):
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
        STORE["log"] = STORE["log"][-200:]
        save_store(STORE)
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
    if event.sender_id not in ADMIN_IDS:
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


async def on_message(event):
    if ALLOWED and event.sender_id not in ALLOWED:
        await event.reply("Sorry, this bot is private.")
        return
    message = event.message
    text = (message.text or "").strip()

    if message.media and not text.startswith("/"):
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
        for admin_id in ADMIN_IDS:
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
            buttons=[Button.url("⬇️ Download", link)],
        )
        return

    if text.startswith("/admin"):
        if event.sender_id not in ADMIN_IDS:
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
            "See /terms."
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


async def rebuild_log():
    """Permanent log: rebuild panel stats from the admin DM history.

    Free-server disk wipes on restart, but Telegram history does not.
    Other users' files come from the bot's alert messages; the owner's
    own files come from media they sent in this chat. Forwarded copies
    are skipped (they duplicate an alert).
    """
    if STORE.get("log") or not ADMIN_IDS:
        return
    admin_id = next(iter(ADMIN_IDS))
    owner_name = "You (owner)"
    try:
        me = await _client.get_entity(admin_id)
        owner_name = " ".join(filter(None, [me.first_name, me.last_name])) or owner_name
    except Exception:
        pass
    entries = []
    try:
        async for msg in _client.iter_messages(admin_id, limit=1000):
            text = msg.text or ""
            when = msg.date.strftime("%Y-%m-%d %H:%M UTC") if msg.date else ""
            if msg.out and "New file" in text:
                m = re.search(r"👤 (.+?)(?: \(@(\w+)\))? \(`?(\d+)`?\)", text)
                f = re.search(r"📂 (.+)", text)
                ids = re.search(r"🆔 (-?\d+):(\d+):(\d+)", text)
                if m and f and ids:
                    entries.append({
                        "time": when, "user": m.group(1),
                        "username": m.group(2), "user_id": int(m.group(3)),
                        "file": f.group(1).strip(), "size": int(ids.group(3)),
                        "chat_id": int(ids.group(1)),
                        "message_id": int(ids.group(2)), "mime": None,
                    })
            elif not msg.out and msg.media and not msg.forward:
                file = msg.file
                entries.append({
                    "time": when, "user": owner_name, "username": None,
                    "user_id": admin_id,
                    "file": (file.name if file else None) or f"file_{msg.id}",
                    "size": file.size if file else 0,
                    "chat_id": admin_id, "message_id": msg.id,
                    "mime": file.mime_type if file else None,
                })
    except Exception as e:
        print(f"Log rebuild error: {e!r}", file=sys.stderr)
        return
    if not entries:
        return
    entries.reverse()
    with _lock:
        STORE["log"] = entries[-200:]
        users = {}
        for e in STORE["log"]:
            u = users.setdefault(str(e["user_id"]), {
                "name": e["user"], "username": e["username"], "files": 0,
                "bytes": 0, "first": e["time"], "last": e["time"],
            })
            u["files"] += 1
            u["bytes"] += e["size"]
            u["last"] = e["time"]
        STORE["users"] = users
        save_store(STORE)
    print(f"Rebuilt log: {len(STORE['log'])} files from DM history")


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
    _client = TelegramClient(SESSION_FILE, int(API_ID), API_HASH)
    _client.add_event_handler(on_message, events.NewMessage(incoming=True))
    _client.add_event_handler(on_callback, events.CallbackQuery)
    await _client.start(bot_token=BOT_TOKEN)
    await rebuild_log()
    print(f"Anonn File Link running on port {PORT} (public: {PUBLIC_BASE_URL or 'unset'})")
    await _client.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())
