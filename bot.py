#!/usr/bin/env python3
"""Quil File Link — Telegram bot that turns files into direct download links.

Send the bot a file; it replies with a direct download link served by this
same process (the bot token never appears in the link).

Zero third-party dependencies: Telegram Bot API + optional Anthropic
Messages API chat, standard library only.

Required environment variables:
    TELEGRAM_BOT_TOKEN   token from @BotFather
    PUBLIC_BASE_URL      public https URL of this service, e.g.
                         https://quil-file-link.onrender.com

Optional:
    PORT                 HTTP port, default: 8080
    LINK_SECRET          secret for signing links (default: derived)
    ANTHROPIC_API_KEY    enables Claude chat replies to text messages
    CLAUDE_MODEL         default: claude-sonnet-5-6
    ALLOWED_USER_IDS     comma-separated Telegram user IDs; empty = everyone
    DATA_FILE            store path, default: data.json

Big files: send the bot a direct download URL instead of a Telegram
file. It downloads the file server-side and uploads it as a GitHub
Release asset (up to 2 GB per file), then replies with the GitHub
direct link. Needs GITHUB_TOKEN + GITHUB_REPO. WARNING: assets in a
public repo are public to anyone with the link.

Note: the standard Telegram Bot API can only download files up to 20 MB,
so big files must arrive by URL, not as Telegram attachments.
"""

import hashlib
import hmac
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
PUBLIC_BASE_URL = os.environ.get("PUBLIC_BASE_URL", "").rstrip("/")
PORT = int(os.environ.get("PORT", "8080"))
LINK_SECRET = os.environ.get("LINK_SECRET") or hashlib.sha256(
    ("quil-file-link:" + TELEGRAM_TOKEN).encode()
).hexdigest()
ANTHROPIC_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
MODEL = os.environ.get("CLAUDE_MODEL", "claude-sonnet-5-6")
DATA_FILE = os.environ.get("DATA_FILE", "data.json")
ALLOWED = {
    int(x) for x in os.environ.get("ALLOWED_USER_IDS", "").replace(" ", "").split(",") if x
}
MAX_BOT_API_BYTES = 20 * 1024 * 1024
GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "")
GITHUB_REPO = os.environ.get("GITHUB_REPO", "")  # owner/repo
MAX_GITHUB_BYTES = int(os.environ.get("MAX_GITHUB_BYTES", str(2 * 1024**3)))

TG_API = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}"
_lock = threading.Lock()


def http_json(url, payload, headers=None, timeout=120):
    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json", **(headers or {})},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode())


def tg(method, payload):
    return http_json(f"{TG_API}/{method}", payload, timeout=60)


def load_store():
    try:
        with open(DATA_FILE) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {"files": {}, "chats": {}}


def save_store(store):
    tmp = DATA_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(store, f)
    os.replace(tmp, DATA_FILE)


def sign(file_id):
    return hmac.new(
        LINK_SECRET.encode(), file_id.encode(), hashlib.sha256
    ).hexdigest()[:32]


def direct_link(file_id):
    return f"{PUBLIC_BASE_URL}/d/{sign(file_id)}/{urllib.parse.quote(file_id)}"


def extract_file(message):
    """Return (file_id, file_name, file_size) for any file-bearing message."""
    for kind in ("document", "video", "audio", "voice", "animation", "video_note"):
        item = message.get(kind)
        if item:
            name = item.get("file_name") or f"{kind}_{item['file_unique_id']}"
            return item["file_id"], name, item.get("file_size") or 0
    photos = message.get("photo")
    if photos:
        item = photos[-1]  # largest size
        return item["file_id"], f"photo_{item['file_unique_id']}.jpg", item.get("file_size") or 0
    return None


def ask_claude(messages):
    result = http_json(
        "https://api.anthropic.com/v1/messages",
        {
            "model": MODEL,
            "max_tokens": 1024,
            "system": (
                "You are Quil File Link, a Telegram bot that turns files into "
                "downloadable direct links. Be brief and helpful. If the user "
                "wants a link, tell them to send the file here."
            ),
            "messages": messages,
        },
        headers={"x-api-key": ANTHROPIC_KEY, "anthropic-version": "2023-06-01"},
    )
    parts = [b.get("text", "") for b in result.get("content", []) if b.get("type") == "text"]
    return "".join(parts).strip() or "(empty reply)"


def send_text(chat_id, text):
    for i in range(0, len(text), 4000):
        tg("sendMessage", {"chat_id": chat_id, "text": text[i : i + 4000]})


def github_api(method, path, payload=None, raw=None, content_type=None):
    url = path if path.startswith("http") else f"https://api.github.com{path}"
    data = raw if raw is not None else (json.dumps(payload).encode() if payload is not None else None)
    headers = {
        "Authorization": f"Bearer {GITHUB_TOKEN}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "quil-file-link",
    }
    if content_type:
        headers["Content-Type"] = content_type
    elif data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=600) as resp:
        body = resp.read()
        return json.loads(body) if body else {}


def upload_to_github(name, data):
    """Create a release and upload data as an asset; return direct link."""
    tag = "files-" + time.strftime("%Y%m%d-%H%M%S")
    release = github_api(
        "POST",
        f"/repos/{GITHUB_REPO}/releases",
        {"tag_name": tag, "name": f"Files {tag}", "body": "Uploaded by Quil File Link."},
    )
    upload_url = release["upload_url"].split("{")[0]
    asset = github_api(
        "POST",
        f"{upload_url}?name={urllib.parse.quote(name)}",
        raw=data,
        content_type="application/octet-stream",
    )
    return asset["browser_download_url"]


def handle_url(chat_id, url):
    if not (GITHUB_TOKEN and GITHUB_REPO):
        send_text(chat_id, "GitHub big-file mode is not configured yet "
                           "(GITHUB_TOKEN / GITHUB_REPO).")
        return
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("http", "https"):
        send_text(chat_id, "Only http/https direct links work.")
        return
    name = os.path.basename(urllib.parse.unquote(parsed.path)) or "download.bin"
    send_text(chat_id, f"Downloading {name} ...")
    req = urllib.request.Request(url, headers={"User-Agent": "quil-file-link"})
    with urllib.request.urlopen(req, timeout=600) as resp:
        length = int(resp.headers.get("Content-Length") or 0)
        if length > MAX_GITHUB_BYTES:
            send_text(chat_id, f"Too big: {length / 1073741824:.2f} GB "
                               "(GitHub release assets cap at 2 GB).")
            return
        data = resp.read(MAX_GITHUB_BYTES + 1)
    if len(data) > MAX_GITHUB_BYTES:
        send_text(chat_id, "Too big for a GitHub release asset (2 GB cap).")
        return
    send_text(chat_id, f"Uploading {len(data) / 1048576:.1f} MB to GitHub ...")
    link = upload_to_github(name, data)
    send_text(chat_id, f"Direct download link for {name}:\n{link}")


def handle(message, store):
    chat_id = str(message["chat"]["id"])
    user_id = message.get("from", {}).get("id")
    text = (message.get("text") or "").strip()
    if ALLOWED and user_id not in ALLOWED:
        send_text(chat_id, "Sorry, this bot is private.")
        return

    found = extract_file(message)
    if found:
        file_id, name, size = found
        if size > MAX_BOT_API_BYTES:
            send_text(
                chat_id,
                f"That file is {size / 1048576:.1f} MB. Telegram only lets "
                "bots download attachments up to 20 MB. For big files, send "
                "me the direct download URL instead and I'll put it on "
                "GitHub (up to 2 GB).",
            )
            return
        with _lock:
            store["files"][file_id] = {"name": name, "size": size}
            save_store(store)
        if not PUBLIC_BASE_URL:
            send_text(chat_id, "PUBLIC_BASE_URL is not set on the server yet.")
            return
        send_text(chat_id, f"Direct download link for {name}:\n{direct_link(file_id)}")
        return

    if text.startswith("/start") or text.startswith("/help"):
        send_text(
            chat_id,
            "Send me a file (up to 20 MB) for a direct link, or send a "
            "direct download URL and I'll upload it to GitHub for a "
            "big-file link (up to 2 GB).",
        )
        return
    if text.startswith("/reset"):
        with _lock:
            store["chats"].pop(chat_id, None)
            save_store(store)
        send_text(chat_id, "Memory cleared.")
        return
    if not text:
        return
    if text.startswith(("http://", "https://")):
        try:
            handle_url(chat_id, text.split()[0])
        except Exception as e:
            print(f"URL handle error: {e!r}", file=sys.stderr)
            send_text(chat_id, "That download/upload failed. Check the link "
                               "is a direct file link and try again.")
        return
    if not ANTHROPIC_KEY:
        send_text(chat_id, "Send me a file, or a direct download URL for a big file.")
        return

    with _lock:
        convo = store["chats"].setdefault(chat_id, [])
        convo.append({"role": "user", "content": text})
        convo = convo[-20:]
        store["chats"][chat_id] = convo
    try:
        tg("sendChatAction", {"chat_id": chat_id, "action": "typing"})
    except Exception:
        pass
    try:
        reply = ask_claude(convo)
    except Exception as e:
        print(f"Claude error: {e!r}", file=sys.stderr)
        reply = "I hit an error. Send a file for a direct link, or try again."
        convo.pop()
    convo.append({"role": "assistant", "content": reply})
    with _lock:
        store["chats"][chat_id] = convo[-20:]
        save_store(store)
    send_text(chat_id, reply)


class Handler(BaseHTTPRequestHandler):
    store = {"files": {}, "chats": {}}

    def log_message(self, *args):
        pass

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path in ("/", "/health"):
            body = b"Quil File Link is running."
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        parts = parsed.path.split("/")
        # /d/<sig>/<file_id>
        if len(parts) == 4 and parts[1] == "d":
            sig, file_id = parts[2], urllib.parse.unquote(parts[3])
            if not hmac.compare_digest(sig, sign(file_id)):
                self.send_error(403, "Bad link signature")
                return
            try:
                info = tg("getFile", {"file_id": file_id})["result"]
                url = f"https://api.telegram.org/file/bot{TELEGRAM_TOKEN}/{info['file_path']}"
                name = self.store["files"].get(file_id, {}).get(
                    "name", os.path.basename(info["file_path"])
                )
                with urllib.request.urlopen(url, timeout=120) as resp:
                    data = resp.read()
            except Exception as e:
                print(f"Download error: {e!r}", file=sys.stderr)
                self.send_error(502, "Could not fetch file from Telegram")
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header(
                "Content-Disposition",
                f'attachment; filename="{urllib.parse.quote(name)}"',
            )
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        self.send_error(404, "Not found")


def main():
    if not TELEGRAM_TOKEN:
        sys.exit("Missing environment variable: TELEGRAM_BOT_TOKEN")
    store = load_store()
    Handler.store = store
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"Quil File Link running on port {PORT} (public: {PUBLIC_BASE_URL or 'unset'})")

    offset = None
    while True:
        try:
            payload = {"timeout": 50, "allowed_updates": ["message"]}
            if offset is not None:
                payload["offset"] = offset
            result = tg("getUpdates", payload)
            for update in result.get("result", []):
                offset = update["update_id"] + 1
                if "message" in update:
                    handle(update["message"], store)
        except KeyboardInterrupt:
            print("Stopped.")
            return
        except Exception as e:
            print(f"Polling error: {e!r}; retrying in 5s", file=sys.stderr)
            time.sleep(5)


if __name__ == "__main__":
    main()
