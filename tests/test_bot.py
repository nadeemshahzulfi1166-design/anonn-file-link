"""Smoke tests with the network mocked out. Run: python3 -m pytest tests/ -q
(or plain: python3 tests/test_bot.py)"""

import os
import sys

os.environ.setdefault("TELEGRAM_BOT_TOKEN", "test-token")
os.environ.setdefault("ANTHROPIC_API_KEY", "test-key")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import bot  # noqa: E402

sent = []
bot.tg = lambda method, payload: sent.append((method, payload)) or {"ok": True}
bot.ask_claude = lambda messages: "hello from claude"
bot.save_history = lambda history: None


def msg(text, chat=1, user=42):
    return {"chat": {"id": chat}, "from": {"id": user}, "text": text}


def test_start_and_chat_and_reset():
    history = {}
    bot.handle(msg("/start"), history)
    assert "Quil" in sent[-1][1]["text"]

    bot.handle(msg("hi"), history)
    assert sent[-1][1]["text"] == "hello from claude"
    assert history["1"][-1]["role"] == "assistant"

    bot.handle(msg("/reset"), history)
    assert "1" not in history


def test_long_reply_split():
    sent.clear()
    bot.send_text(1, "x" * 9000)
    assert len(sent) == 3
    assert all(len(p["text"]) <= 4000 for _, p in sent)


if __name__ == "__main__":
    test_start_and_chat_and_reset()
    test_long_reply_split()
    print("all tests passed")
