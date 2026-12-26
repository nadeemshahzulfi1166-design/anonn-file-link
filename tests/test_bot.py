"""Smoke tests with the network mocked out.
Run: python3 tests/test_bot.py"""

import os
import sys

os.environ.setdefault("TELEGRAM_BOT_TOKEN", "test-token")
os.environ.setdefault("PUBLIC_BASE_URL", "https://example.com")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import bot  # noqa: E402

sent = []
bot.tg = lambda method, payload: sent.append((method, payload)) or {"ok": True}
bot.save_store = lambda store: None


def msg(**kw):
    base = {"chat": {"id": 1}, "from": {"id": 42}}
    base.update(kw)
    return base


def test_file_becomes_signed_link():
    store = {"files": {}, "chats": {}}
    bot.handle(
        msg(document={"file_id": "ABC123", "file_unique_id": "u1",
                      "file_name": "rom.zip", "file_size": 1024}),
        store,
    )
    text = sent[-1][1]["text"]
    assert "https://example.com/d/" in text and "ABC123" in text
    assert "test-token" not in text
    assert store["files"]["ABC123"]["name"] == "rom.zip"


def test_oversize_rejected():
    store = {"files": {}, "chats": {}}
    bot.handle(
        msg(document={"file_id": "BIG", "file_unique_id": "u2",
                      "file_name": "big.zip", "file_size": 50 * 1024 * 1024}),
        store,
    )
    assert "20 MB" in sent[-1][1]["text"]
    assert "BIG" not in store["files"]


def test_start_and_text_without_claude():
    store = {"files": {}, "chats": {}}
    bot.handle(msg(text="/start"), store)
    assert "direct link" in sent[-1][1]["text"]
    bot.handle(msg(text="hello"), store)
    assert "Send me a file" in sent[-1][1]["text"]


def test_url_goes_to_github():
    store = {"files": {}, "chats": {}}
    bot.GITHUB_TOKEN = "gh-test"
    bot.GITHUB_REPO = "owner/repo"
    bot.upload_to_github = lambda name, data: f"https://github.com/owner/repo/releases/download/x/{name}"

    class Resp:
        headers = {"Content-Length": "4"}
        def read(self, n=-1): return b"data"
        def __enter__(self): return self
        def __exit__(self, *a): return False

    bot.urllib.request.urlopen = lambda req, timeout=0: Resp()
    bot.handle(msg(text="https://example.com/rom.zip"), store)
    assert "github.com/owner/repo/releases" in sent[-1][1]["text"]


if __name__ == "__main__":
    test_file_becomes_signed_link()
    test_oversize_rejected()
    test_start_and_text_without_claude()
    print("all tests passed")
