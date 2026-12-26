#!/usr/bin/env python3
"""Bot API 9.3-10.5 features via raw HTTP, all env-flagged OFF.

Verified against core.telegram.org/bots/api (2026-12-26):
- Guest Mode (10.0): Update.guest_message, Message.guest_query_id,
  answerGuestQuery(guest_query_id, result: InlineQueryResult).
  Enable via setMySettings supports_guest_queries (10.5) or BotFather.
- Ephemeral group messages (10.2, params reshaped 10.3, callback
  replies 10.4): sendMessage/sendRichMessage with
  ephemeral_message_parameters {receiver_user_id, callback_query_id,
  replace_callback_query_message}. Visible only to that user + bot.
- Rich messages (10.1/10.2): sendRichMessage(chat_id, rich_message:
  InputRichMessage{html|markdown|blocks}, message_thread_id?,
  ephemeral_message_parameters?, reply_markup?).
- Private-chat topics (9.3/9.4): createForumTopic(chat_id=user_id,
  name) returns ForumTopic{message_thread_id}; sendMessage with
  message_thread_id posts into it. Needs has_topics_enabled
  (setMySettings 10.5) or BotFather toggle.
- setMySettings (10.5): supports_inline_queries, inline placeholder,
  can_join_groups, can_read_all_group_messages (privacy off),
  supports_guest_queries, has_topics_enabled,
  allows_users_to_create_topics, has_topic_sidebar,
  can_communicate_with_bots, callback_query_mode, ...

These bots run on Telethon/MTProto, which does not expose the above,
so this module speaks the HTTP Bot API directly. Every feature is
behind its own env flag (default OFF) and every caller must treat
failure as "fall back to the normal Telethon path" — nothing here is
allowed to break the core flow.

Flags (all default off):
    GUEST_MODE_ENABLED            poll guest_message updates + answer
    EPHEMERAL_REPLIES_ENABLED     group link replies visible only to
                                  the requester
    PRIVATE_TOPICS_ENABLED        per-job / per-section private topics
    RICH_MESSAGES_ENABLED         sendRichMessage tables where wired
    SET_MY_SETTINGS_ON_START      apply desired setMySettings at boot

Guest-mode polling note: getUpdates with
allowed_updates=["guest_message"] only. It still advances the Bot API
update offset, so do not enable it if anything else consumes this
bot's Bot API updates/webhook. The MTProto main flow is separate,
but test on the live bot before trusting it.
"""

import asyncio
import html as _html
import json
import os
import sys
import urllib.error
import urllib.request

API_BASE = "https://api.telegram.org"


def flag(name, env=None):
    env = os.environ if env is None else env
    return str(env.get(name, "")).strip().lower() in (
        "1", "true", "yes", "on")


def flags(env=None):
    return {
        "guest": flag("GUEST_MODE_ENABLED", env),
        "ephemeral": flag("EPHEMERAL_REPLIES_ENABLED", env),
        "topics": flag("PRIVATE_TOPICS_ENABLED", env),
        "rich": flag("RICH_MESSAGES_ENABLED", env),
        "set_my_settings": flag("SET_MY_SETTINGS_ON_START", env),
    }


class BotAPIError(Exception):
    def __init__(self, method, description, code=None):
        super().__init__(f"{method}: {description}")
        self.method = method
        self.description = description
        self.code = code


def _redact(text, token):
    """Strip the bot token from any error text: it rides in the
    request URL, and some transport exceptions embed that URL."""
    text = str(text)
    return text.replace(token, "<redacted>") if token else text


def call(token, method, payload=None, transport=None, timeout=30):
    """One Bot API call. transport(method, payload, timeout)->dict is
    injectable for tests. Returns the `result` field; raises
    BotAPIError on API/transport failure. Token is never logged."""
    if not token:
        raise BotAPIError(method, "no bot token configured")
    payload = dict(payload or {})
    if transport is not None:
        data = transport(method, payload, timeout)
    else:
        req = urllib.request.Request(
            f"{API_BASE}/bot{token}/{method}",
            data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read(4 * 1024 * 1024 + 1)
                if len(raw) > 4 * 1024 * 1024:
                    raise BotAPIError(method, "oversized API response")
                data = json.loads(raw or b"{}")
        except BotAPIError:
            raise
        except urllib.error.HTTPError as e:
            try:
                data = json.loads(e.read(65536) or b"{}")
            except Exception:
                raise BotAPIError(method, f"HTTP {e.code}", e.code)
        except Exception as e:  # network, timeout, bad JSON
            raise BotAPIError(
                method, _redact(f"transport: {e!r}", token))
    if not isinstance(data, dict) or not data.get("ok"):
        desc = (data or {}).get("description") or "unknown API error"
        raise BotAPIError(method, _redact(desc, token),
                          (data or {}).get("error_code"))
    return data.get("result")


async def acall(token, method, payload=None, transport=None,
                timeout=30):
    return await asyncio.to_thread(
        call, token, method, payload, transport, timeout)


# ------------------------------------------------------------- settings
def desired_settings(bot):
    """setMySettings payload per bot ('file_link' | 'unzip').
    Only keys we actually want changed; unspecified stay untouched.
    callback_query_mode stays 'default' on purpose: Telethon expects
    message-bearing callbacks."""
    base = {
        "supports_inline_queries": True,
        "can_join_groups": True,
        # Privacy mode OFF: group /link replies + mention handling
        # need to see replied-to files.
        "can_read_all_group_messages": True,
        "supports_guest_queries": True,
        "has_topics_enabled": True,
        "allows_users_to_create_topics": False,
        "has_topic_sidebar": True,
        "can_communicate_with_bots": True,
    }
    if bot == "file_link":
        base["inline_query_placeholder"] = "share or paste a file…"
    elif bot == "unzip":
        base["inline_query_placeholder"] = "extract archives…"
    return base


async def apply_my_settings(token, bot, transport=None):
    """Best-effort; returns (ok, detail). Never raises."""
    try:
        await acall(token, "setMySettings", desired_settings(bot),
                    transport=transport)
        return True, "setMySettings applied"
    except Exception as e:
        return False, f"setMySettings failed: {e}"


# ---------------------------------------------------------- guest mode
_FILE_KEYS = ("document", "video", "audio", "animation", "voice",
              "video_note", "photo")


def _file_of(message):
    if not isinstance(message, dict):
        return None
    for key in _FILE_KEYS:
        val = message.get(key)
        if isinstance(val, dict):
            return {"kind": key, "file_id": val.get("file_id"),
                    "name": val.get("file_name"),
                    "size": val.get("file_size"),
                    "mime": val.get("mime_type")}
        if key == "photo" and isinstance(val, list) and val:
            best = val[-1]
            return {"kind": "photo", "file_id": best.get("file_id"),
                    "name": None, "size": best.get("file_size"),
                    "mime": "image/jpeg"}
    return None


def parse_guest_update(update):
    """Normalize an Update with guest_message, or return None.
    The summoning message may itself carry a file or reply to one
    (reply_to_message / external_reply)."""
    if not isinstance(update, dict):
        return None
    msg = update.get("guest_message")
    if not isinstance(msg, dict) or not msg.get("guest_query_id"):
        return None
    replied = msg.get("reply_to_message") or {}
    file = _file_of(msg) or _file_of(replied)
    return {
        "guest_query_id": msg["guest_query_id"],
        "message_id": msg.get("message_id"),
        "chat_id": (msg.get("chat") or {}).get("id"),
        "chat_type": (msg.get("chat") or {}).get("type"),
        "from_id": (msg.get("from") or {}).get("id"),
        "from_username": (msg.get("from") or {}).get("username"),
        "text": msg.get("text") or msg.get("caption") or "",
        "replied_message_id": replied.get("message_id"),
        "file": file,
    }


def guest_result(title, text, buttons=None):
    """InlineQueryResultArticle for answerGuestQuery. buttons:
    [[(label, url), ...], ...] URL buttons only (one-shot reply)."""
    result = {
        "type": "article",
        "id": "anonn-guest",
        "title": title[:64],
        "input_message_content": {
            "message_text": text[:4096],
            "parse_mode": "HTML",
            "link_preview_options": {"is_disabled": True},
        },
    }
    rows = [[{"text": label, "url": url} for label, url in row]
            for row in (buttons or []) if row]
    if rows:
        result["reply_markup"] = {"inline_keyboard": rows}
    return result


async def answer_guest(token, guest_query_id, title, text,
                       buttons=None, transport=None):
    return await acall(token, "answerGuestQuery", {
        "guest_query_id": guest_query_id,
        "result": guest_result(title, text, buttons),
    }, transport=transport)


async def guest_poll_loop(token, handler, stop=None, transport=None,
                          offset=0):
    """Long-poll guest_message updates only; handler(parsed) is an
    async callable. Backs off on errors; never raises."""
    stop = stop or asyncio.Event()
    delay = 1
    while not stop.is_set():
        try:
            updates = await acall(token, "getUpdates", {
                "offset": offset, "timeout": 25, "limit": 20,
                "allowed_updates": ["guest_message"],
            }, transport=transport, timeout=40)
            delay = 1
            for update in updates or []:
                offset = max(offset, int(update.get("update_id", 0)) + 1)
                parsed = parse_guest_update(update)
                if parsed:
                    try:
                        await handler(parsed)
                    except Exception as e:
                        print(f"guest handler error: {e!r}",
                              file=sys.stderr, flush=True)
        except Exception as e:
            print(f"guest poll error: {e}", file=sys.stderr, flush=True)
            try:
                await asyncio.wait_for(stop.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass
            delay = min(delay * 2, 60)
    return offset


# ------------------------------------------------------------- ephemeral
def ephemeral_params(receiver_user_id=None, callback_query_id=None,
                     replace=False):
    params = {}
    if receiver_user_id is not None:
        params["receiver_user_id"] = int(receiver_user_id)
    if callback_query_id:
        params["callback_query_id"] = str(callback_query_id)
    if replace:
        params["replace_callback_query_message"] = True
    return params


def url_keyboard(buttons):
    rows = [[{"text": label, "url": url} for label, url in row]
            for row in (buttons or []) if row]
    return {"inline_keyboard": rows} if rows else None


async def send_ephemeral(token, chat_id, receiver_user_id, text,
                         buttons=None, parse_mode="HTML",
                         transport=None):
    """Group message visible only to receiver_user_id (+ bot).
    Raises BotAPIError — caller falls back to a normal reply."""
    payload = {
        "chat_id": chat_id,
        "text": text[:4096],
        "parse_mode": parse_mode,
        "ephemeral_message_parameters":
            ephemeral_params(receiver_user_id=receiver_user_id),
        "link_preview_options": {"is_disabled": True},
    }
    kb = url_keyboard(buttons)
    if kb:
        payload["reply_markup"] = kb
    return await acall(token, "sendMessage", payload,
                       transport=transport)


# ----------------------------------------------------------------- rich
def rich_table_html(title, rows, footer=None):
    """InputRichMessage html: heading + table. rows=[(k, v), ...];
    everything escaped — titles/values are user data."""
    cells = "".join(
        f"<tr><td><b>{_html.escape(str(k))}</b></td>"
        f"<td>{_html.escape(str(v))}</td></tr>"
        for k, v in rows)
    out = f"<h3>{_html.escape(str(title))}</h3><table>{cells}</table>"
    if footer:
        out += f"<p>{_html.escape(str(footer))}</p>"
    return out


def rich_list_html(title, items, footer=None):
    lis = "".join(f"<li>{_html.escape(str(i))}</li>" for i in items)
    out = f"<h3>{_html.escape(str(title))}</h3><ul>{lis}</ul>"
    if footer:
        out += f"<p>{_html.escape(str(footer))}</p>"
    return out


async def send_rich(token, chat_id, rich_html, buttons=None,
                    message_thread_id=None, receiver_user_id=None,
                    transport=None):
    payload = {"chat_id": chat_id,
               "rich_message": {"html": rich_html[:32000]}}
    if message_thread_id:
        payload["message_thread_id"] = int(message_thread_id)
    if receiver_user_id is not None:
        payload["ephemeral_message_parameters"] = ephemeral_params(
            receiver_user_id=receiver_user_id)
    kb = url_keyboard(buttons)
    if kb:
        payload["reply_markup"] = kb
    return await acall(token, "sendRichMessage", payload,
                       transport=transport)


# ---------------------------------------------------------------- topics
TOPIC_COLORS = (7322096, 16766590, 13338331, 9367192, 16749490,
                16478047)


async def create_private_topic(token, user_id, name, transport=None):
    """createForumTopic in a private chat; returns message_thread_id
    or None on any failure (topics off, old client, ...)."""
    try:
        topic = await acall(token, "createForumTopic", {
            "chat_id": int(user_id),
            "name": str(name)[:128] or "Anonn",
            "icon_color": TOPIC_COLORS[0],
        }, transport=transport)
        return (topic or {}).get("message_thread_id")
    except Exception as e:
        print(f"create_private_topic failed: {e}",
              file=sys.stderr, flush=True)
        return None


async def send_to_topic(token, user_id, message_thread_id, text,
                        buttons=None, parse_mode="HTML",
                        transport=None):
    payload = {"chat_id": int(user_id), "text": text[:4096],
               "parse_mode": parse_mode,
               "message_thread_id": int(message_thread_id),
               "link_preview_options": {"is_disabled": True}}
    kb = url_keyboard(buttons)
    if kb:
        payload["reply_markup"] = kb
    return await acall(token, "sendMessage", payload,
                       transport=transport)


def topic_link(bot_username, message_thread_id):
    return f"https://t.me/{bot_username}/{message_thread_id}"
