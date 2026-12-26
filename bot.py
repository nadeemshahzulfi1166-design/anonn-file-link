#!/usr/bin/env python3
"""Quil — a Claude-powered Telegram assistant bot.

Zero third-party dependencies: talks to the Telegram Bot API and the
Anthropic Messages API with the standard library only.

Required environment variables:
    TELEGRAM_BOT_TOKEN   token from @BotFather
    ANTHROPIC_API_KEY    key from console.anthropic.com

Optional:
    CLAUDE_MODEL         default: claude-sonnet-5-6
    ANTHROPIC_VERSION    default: 2023-06-01
    MAX_TOKENS           default: 1024
    HISTORY_LIMIT        messages kept per chat, default: 20
    ALLOWED_USER_IDS     comma-separated Telegram user IDs; empty = everyone
    DATA_FILE            conversation store path, default: data.json
    SYSTEM_PROMPT        override the persona
"""

import json
import os
import sys
import time
import urllib.error
import urllib.request

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
ANTHROPIC_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
MODEL = os.environ.get("CLAUDE_MODEL", "claude-sonnet-5-6")
ANTHROPIC_VERSION = os.environ.get("ANTHROPIC_VERSION", "2023-06-01")
MAX_TOKENS = int(os.environ.get("MAX_TOKENS", "1024"))
HISTORY_LIMIT = int(os.environ.get("HISTORY_LIMIT", "20"))
DATA_FILE = os.environ.get("DATA_FILE", "data.json")
ALLOWED = {
    int(x) for x in os.environ.get("ALLOWED_USER_IDS", "").replace(" ", "").split(",") if x
}

SYSTEM_PROMPT = os.environ.get(
    "SYSTEM_PROMPT",
    "You are Quil, a friendly and intelligent personal assistant on Telegram. "
    "Be warm, helpful, a bit playful, and honest about your limits. "
    "Keep casual replies short like a person texting; give depth when the "
    "question needs it. You remember this conversation, but you do not have "
    "access to the user's phone, files, or accounts — say so plainly if asked.",
)

TG_API = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}"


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


def load_history():
    try:
        with open(DATA_FILE) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def save_history(history):
    tmp = DATA_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(history, f)
    os.replace(tmp, DATA_FILE)


def ask_claude(messages):
    result = http_json(
        "https://api.anthropic.com/v1/messages",
        {
            "model": MODEL,
            "max_tokens": MAX_TOKENS,
            "system": SYSTEM_PROMPT,
            "messages": messages,
        },
        headers={
            "x-api-key": ANTHROPIC_KEY,
            "anthropic-version": ANTHROPIC_VERSION,
        },
    )
    parts = [b.get("text", "") for b in result.get("content", []) if b.get("type") == "text"]
    return "".join(parts).strip() or "(empty reply)"


def send_text(chat_id, text):
    # Telegram caps messages at 4096 characters.
    for i in range(0, len(text), 4000):
        tg("sendMessage", {"chat_id": chat_id, "text": text[i : i + 4000]})


def handle(message, history):
    chat_id = str(message["chat"]["id"])
    user_id = message.get("from", {}).get("id")
    text = (message.get("text") or "").strip()
    if not text:
        return
    if ALLOWED and user_id not in ALLOWED:
        send_text(chat_id, "Sorry, this bot is private.")
        return

    if text.startswith("/start"):
        send_text(
            chat_id,
            "Hey, I'm Quil — your Claude-powered assistant. "
            "Ask me anything. /reset clears my memory of this chat.",
        )
        return
    if text.startswith("/reset"):
        history.pop(chat_id, None)
        save_history(history)
        send_text(chat_id, "Memory cleared. Fresh start.")
        return
    if text.startswith("/help"):
        send_text(chat_id, "Just chat with me. Commands: /start, /reset, /help.")
        return

    convo = history.setdefault(chat_id, [])
    convo.append({"role": "user", "content": text})
    convo = convo[-HISTORY_LIMIT:]
    history[chat_id] = convo

    try:
        tg("sendChatAction", {"chat_id": chat_id, "action": "typing"})
    except Exception:
        pass

    try:
        reply = ask_claude(convo)
    except urllib.error.HTTPError as e:
        body = e.read().decode(errors="replace")[:300]
        print(f"Claude API error {e.code}: {body}", file=sys.stderr)
        reply = "I hit an error talking to Claude. Check the API key/model and try again."
        convo.pop()  # don't keep a turn that never got an answer
    except Exception as e:  # network, timeout, bad JSON...
        print(f"Error: {e!r}", file=sys.stderr)
        reply = "Something went wrong on my side. Try again in a moment."
        convo.pop()

    convo.append({"role": "assistant", "content": reply})
    history[chat_id] = convo[-HISTORY_LIMIT:]
    save_history(history)
    send_text(chat_id, reply)


def main():
    missing = [
        name
        for name, value in [
            ("TELEGRAM_BOT_TOKEN", TELEGRAM_TOKEN),
            ("ANTHROPIC_API_KEY", ANTHROPIC_KEY),
        ]
        if not value
    ]
    if missing:
        sys.exit(f"Missing environment variables: {', '.join(missing)}")

    history = load_history()
    offset = None
    print(f"Quil bot running (model={MODEL}). Ctrl+C to stop.")
    while True:
        try:
            payload = {"timeout": 50, "allowed_updates": ["message"]}
            if offset is not None:
                payload["offset"] = offset
            result = tg("getUpdates", payload)
            for update in result.get("result", []):
                offset = update["update_id"] + 1
                if "message" in update:
                    handle(update["message"], history)
        except KeyboardInterrupt:
            print("Stopped.")
            return
        except Exception as e:
            print(f"Polling error: {e!r}; retrying in 5s", file=sys.stderr)
            time.sleep(5)


if __name__ == "__main__":
    main()
