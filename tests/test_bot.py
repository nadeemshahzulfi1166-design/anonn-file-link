"""Smoke tests with Telethon/network mocked out.
Run: python3 tests/test_bot.py"""

import asyncio
import os
import sys
import types

os.environ.setdefault("TELEGRAM_BOT_TOKEN", "test-token")
os.environ.setdefault("TELEGRAM_API_ID", "12345")
os.environ.setdefault("TELEGRAM_API_HASH", "test-hash")
os.environ.setdefault("PUBLIC_BASE_URL", "https://example.com")

# Stub telethon so tests run without the dependency installed.
telethon = types.ModuleType("telethon")
telethon.TelegramClient = object
telethon.Button = types.SimpleNamespace(url=lambda text, url: (text, url))
events = types.ModuleType("telethon.events")
events.NewMessage = lambda **kw: None
telethon.events = events
sys.modules["telethon"] = telethon
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import bot  # noqa: E402

bot.save_store = lambda store: None


class FakeFile:
    name = "rom.zip"
    size = 1500 * 1024 * 1024  # 1.5 GB — over the old 20 MB limit
    mime_type = "application/zip"


class FakeMessage:
    id = 7
    text = ""
    media = object()
    file = FakeFile()


class FakeEvent:
    chat_id = 99
    sender_id = 42
    sender = None
    message = FakeMessage()
    replies = []

    async def reply(self, text, buttons=None):
        self.replies.append(text)
        self.buttons = buttons


def test_big_file_gets_signed_link():
    bot.STORE = {"files": {}, "chats": {}}
    event = FakeEvent()
    asyncio.run(bot.on_message(event))
    text = event.replies[-1]
    assert "https://example.com/d/" in text
    assert "1.5 GB" in text
    assert "test-token" not in text
    assert event.buttons and "Download" in event.buttons[0][0]
    # Stateless: metadata decodes from the link itself, no store needed.
    import re
    payload = re.search(r"https://example\.com/d/[^/]+/(\S+)", text).group(1)
    meta = bot.decode_link(payload)
    assert meta["chat_id"] == 99 and meta["message_id"] == 7
    assert meta["size"] == FakeFile.size


def test_human_size():
    assert bot.human_size(25) == "25 B"
    assert bot.human_size(214 * 1024 * 1024) == "214.0 MB"


def test_sign_verify():
    assert bot.sign("99_7") == bot.sign("99_7")
    assert bot.sign("99_7") != bot.sign("99_8")


def test_admin_only_and_stats():
    bot.ADMIN_IDS = {42}
    bot.STORE = {"files": {}, "chats": {}, "users": {}, "log": []}
    bot.record_use(FakeEvent(), "rom.zip", 1024)
    report = bot.admin_report()
    assert "Users: 1" in report and "rom.zip" in report
    # non-admin is refused
    class E(FakeEvent):
        sender_id = 7
        message = types.SimpleNamespace(id=1, text="/admin", media=None, file=None)
        replies = []
    ev = E(); asyncio.run(bot.on_message(ev))
    assert "Admin only" in ev.replies[-1]


if __name__ == "__main__":
    test_big_file_gets_signed_link()
    test_human_size()
    test_sign_verify()
    test_admin_only_and_stats()
    print("all tests passed")
