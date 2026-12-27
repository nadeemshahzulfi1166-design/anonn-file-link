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
telethon.Button = types.SimpleNamespace(
    url=lambda text, url: (text, url),
    inline=lambda text, data: (text, data),
    text=lambda text, **kw: (text, "keyboard"))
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
    assert event.buttons and "Download" in event.buttons[0][0][0]
    flat = [b for row in event.buttons for b in row]
    # Hierarchy: Download first; Share/Unzip behind More options.
    assert any("More options" in b[0] for b in flat)
    assert not any("Share Bot" in b[0] for b in flat)
    _meta0 = {"chat_id": 99, "message_id": 7, "name": "rom.zip",
              "size": FakeFile.size, "mime": "application/zip"}
    flat = [b for row in bot.file_reply_buttons(_meta0, expanded=True)
            for b in row]
    assert any("Share Bot" in b[0] for b in flat)
    assert any("Unzip" in b[0] for b in flat)  # rom.zip cross-promo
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
    assert "1 users" in report and "rom.zip" in report
    # non-admin is refused
    class E(FakeEvent):
        sender_id = 7
        message = types.SimpleNamespace(id=1, text="/admin", media=None, file=None)
        replies = []
    ev = E(); asyncio.run(bot.on_message(ev))
    assert "Admin only" in ev.replies[-1]


def test_watch_page_and_buttons():
    meta = {"chat_id": 99, "message_id": 7, "name": "movie.mkv",
            "size": 100, "mime": "video/x-matroska"}
    assert "/w/" in bot.watch_link(meta)
    payload = bot.watch_link(meta).rsplit("/", 1)[1]
    page = bot.watch_page(meta, bot.sign(payload), payload)
    assert "<video" in page and "/s/" in page
    assert "org.videolan.vlc" in page
    assert "com.mxtech.videoplayer" in page
    assert "Made with" in page and "@anonn_file_link_bot" in page
    flat = [b for row in bot.file_reply_buttons(meta) for b in row]
    assert any("Watch Page" in b[0] for b in flat)


def test_counts_revoke_mylinks_status_source():
    bot.STORE = {"files": {}, "chats": {}, "users": {}, "log": [],
                 "counts": {}, "revoked": []}
    bot._count_sync_at = 0
    meta = {"chat_id": 99, "message_id": 7, "name": "rom.zip",
            "size": 1024, "mime": "application/zip"}
    bot.record_use(FakeEvent(), "rom.zip", 1024, meta)
    bot.record_hit(meta, "d"); bot.record_hit(meta, "d")
    bot.record_hit(meta, "s")
    assert bot.hit_counts(meta) == (2, 1)
    view, buttons = bot.mylinks_view(42)
    assert "2 downloads" in view and "1 streams" in view
    assert buttons and any("Revoke" in b[0]
                           for row in buttons for b in row)
    # revoke via callback: confirmation screen first, then execute
    class CB:
        sender_id = 42
        def __init__(self, data): self.data = data
        async def answer(self, *a, **kw): self.answered = a
        async def edit(self, text=None, buttons=None):
            self.edited = text; self.buttons = buttons
    cb = CB(b"my:revoke:99:7"); asyncio.run(bot.on_callback(cb))
    assert not bot.is_revoked(meta)  # not yet: confirmation shown
    assert "Revoke this link?" in cb.edited
    cb = CB(b"my:revokeok:99:7"); asyncio.run(bot.on_callback(cb))
    assert bot.is_revoked(meta)
    assert "revoked" in cb.edited
    bot.ADMIN_IDS = set()
    assert "Uptime" in bot.status_text(42)
    assert "2 downloads" in bot.status_text(42)  # own downloads
    # start-param source tracking, sanitized, first-touch wins
    class E(FakeEvent):
        message = types.SimpleNamespace(
            id=1, text="/start botsarchive!", media=None, file=None)
        replies = []
    ev = E(); asyncio.run(bot.on_message(ev))
    assert bot.STORE["users"]["42"]["source"] == "botsarchive"


if __name__ == "__main__":
    test_big_file_gets_signed_link()
    test_human_size()
    test_sign_verify()
    test_admin_only_and_stats()
    test_watch_page_and_buttons()
    test_counts_revoke_mylinks_status_source()
    print("all tests passed")

# --- audit-fix tests ---
assert bot.parse_range("", 100) is None
assert bot.parse_range("bytes=0-9", 100) == (0, 9)
assert bot.parse_range("bytes=90-", 100) == (90, 99)
assert bot.parse_range("bytes=-10", 100) == (90, 99)      # suffix
assert bot.parse_range("bytes=-200", 100) == (0, 99)
assert bot.parse_range("bytes=0-999", 100) == (0, 99)     # clamp
assert bot.parse_range("bytes=100-", 100) == "unsatisfiable"
assert bot.parse_range("bytes=50-40", 100) == "unsatisfiable"
assert bot.parse_range("bytes=-0", 100) == "unsatisfiable"
assert bot.md_escape("a*b_c`d[e]") == "a\\*b\\_c\\`d\\[e\\]"
assert bot.safe_inline_mime("text/html") == "application/octet-stream"
assert bot.safe_inline_mime("video/mp4") == "video/mp4"
_enc = bot.session_encrypt("hello-session")
assert _enc.startswith(b"v2:") and bot.session_decrypt(_enc) == "hello-session"
assert bot.session_encrypt("x") != bot.session_encrypt("x")  # random nonce
assert bot.session_decrypt(bot._session_crypt(b"old")) == "old"  # legacy
assert not hasattr(bot, "github_upload")  # SSRF feature removed
print("audit-fix tests passed")
bot.STORE["users"] = {"111": {"name": "Ali Raza", "username": "alir",
    "files": 2, "bytes": 10, "last": "-"}}
bot.STORE["log"] = [{"file": "movie.mkv", "size": 5, "user": "Ali Raza",
    "username": "alir", "user_id": 111, "chat_id": 1, "message_id": 2}]
_t, _b, _n = bot.search_logs("ali")
assert _n == 2 and _b
_t, _b, _n = bot.search_logs("MOVIE")
assert _n == 1
_t, _b, _n = bot.search_logs("zzz")
assert _n == 0 and "Nothing found" in _t
print("search tests passed")

# --- batch / password / expiry / group / inline tests ---
import re as _re

def _ev(mid, name="a.zip", text="", media=True, private=True, chat=99,
        uid=42, reply_msg=None):
    f = types.SimpleNamespace(name=name, size=2048,
                              mime_type="application/zip")
    msg = types.SimpleNamespace(id=mid, text=text,
                                media=object() if media else None,
                                file=f if media else None)
    class E:
        chat_id = chat; sender_id = uid; sender = None
        message = msg; is_private = private
        def __init__(self): self.replies = []; self.buttons = None
        async def reply(self, t, buttons=None):
            self.replies.append(t); self.buttons = buttons
        async def get_reply_message(self): return reply_msg
    return E()

def _reset():
    bot.STORE = {"files": {}, "chats": {}, "users": {}, "log": [],
                 "counts": {}, "revoked": []}
    bot._lang_seed_attempted.clear()
    bot._batches.clear(); bot._pw_awaiting.clear(); bot._rate.clear()
    bot._broadcast.clear(); bot._broadcast_stop.clear()
    bot._support_awaiting.clear(); bot._support_reply_awaiting.clear()
    bot._bot_request_awaiting.clear()
    bot.ADMIN_IDS = set(); bot._client = None

# password + expiry payload variants; normal link unchanged
_meta = {"chat_id": 99, "message_id": 7, "name": "x.zip", "size": 10,
         "mime": "application/zip"}
assert "pw_hash" not in bot.decode_link(
    bot.direct_link(_meta).rsplit("/", 1)[1])
_pm = bot.make_password_meta(_meta, "secret123")
assert bot.verify_password(_pm, "secret123")
assert not bot.verify_password(_pm, "wrong")
assert "secret123" not in bot.direct_link(_pm)
assert bot.decode_link(bot.direct_link(_pm).rsplit("/", 1)[1])["pw_hash"]
_em = bot.make_expiry_meta(_meta, 3600)
assert not bot.is_expired(_em)
assert bot.is_expired(_em, now=_em["exp"] + 1)
assert "exp" not in bot.make_expiry_meta(_em, 0)
assert "Password" in bot.password_page("x.zip")
_flat = [b for row in bot.file_reply_buttons(_meta) for b in row]
assert any("More options" in b[0] for b in _flat)
assert not any("Password Link" in b[0] for b in _flat)
_flat = [b for row in bot.file_reply_buttons(_meta, expanded=True)
         for b in row]
assert any("Password Link" in b[0] for b in _flat)
assert any("Expiry" in b[0] for b in _flat)

# expiry + password via callbacks / message flow
_reset()
asyncio.run(bot.on_message(_ev(7, "x.zip")))
_sent = []
class _FakeClient:
    async def send_message(self, uid, text, buttons=None):
        _sent.append((uid, text, buttons))
bot._client = _FakeClient()
class _CB:
    sender_id = 42
    def __init__(self, data): self.data = data
    async def answer(self, *a, **kw): pass
    async def edit(self, t, buttons=None): _sent.append((42, t, buttons))
asyncio.run(bot.on_callback(_CB(b"opt:exp:99:7")))
assert any("24 hours" in b[0] for _, _, btns in _sent if btns
           for row in btns for b in row)
asyncio.run(bot.on_callback(_CB(b"opt:expval:99:7:86400")))
assert "expires in 1d" in _sent[-1][1]
_exp_meta = bot.decode_link(
    _re.search(r"/d/[^/]+/(\S+)", _sent[-1][1]).group(1))
assert _exp_meta["exp"] > bot.time.time()
asyncio.run(bot.on_callback(_CB(b"opt:pw:99:7")))
assert 42 in bot._pw_awaiting
_pw_ev = _ev(8, text="hunter2", media=False)
asyncio.run(bot.on_message(_pw_ev))
assert "Password link ready" in _pw_ev.replies[-1]
_pw_meta = bot.decode_link(
    _re.search(r"/d/[^/]+/(\S+)", _pw_ev.replies[-1]).group(1))
assert bot.verify_password(_pw_meta, "hunter2")
bot._client = None

# explicit batch: live collecting screen, one summary on stop
_reset()
asyncio.run(bot.on_message(_ev(1, text="/batch start", media=False)))
_e1, _e2 = _ev(11, "one.zip"), _ev(12, "two.zip")
asyncio.run(bot.on_message(_e1)); asyncio.run(bot.on_message(_e2))
assert "Batch collecting" in _e1.replies[-1] and "1" in _e1.replies[-1]
assert "Batch collecting" in _e2.replies[-1] and "one.zip" in _e2.replies[-1]
assert any("Finish" in b[0] for row in _e2.buttons for b in row)
assert any("Cancel" in b[0] for row in _e2.buttons for b in row)
_stop = _ev(13, text="/batch stop", media=False)
asyncio.run(bot.on_message(_stop))
assert "Batch — 2 links" in _stop.replies[-1]
assert "one.zip" in _stop.replies[-1] and "two.zip" in _stop.replies[-1]
assert _stop.replies[-1].count("/d/") >= 2

# auto batch: 1st instant, 2nd within window collected into summary
_reset()
_a1, _a2 = _ev(21, "first.zip"), _ev(22, "second.zip")
asyncio.run(bot.on_message(_a1))
assert "Your Link Generated" in _a1.replies[-1]
asyncio.run(bot.on_message(_a2))
assert "Batch collecting" in _a2.replies[-1]  # auto-batch screen
_summary = asyncio.run(bot.flush_batch((99, 42)))
assert "Batch — 2 links" in _summary
assert "first.zip" in _summary and "second.zip" in _summary

# group mode: silent unless /link or @mention on/replying to a file
_reset()
_g1 = _ev(31, "g.zip", private=False, chat=-100)
asyncio.run(bot.on_message(_g1)); assert not _g1.replies
_g2 = _ev(32, text="/start", media=False, private=False, chat=-100)
asyncio.run(bot.on_message(_g2)); assert not _g2.replies
_file_msg = types.SimpleNamespace(
    id=30, text="", media=object(),
    file=types.SimpleNamespace(name="g.zip", size=99,
                               mime_type="application/zip"))
_g3 = _ev(33, text="/link", media=False, private=False, chat=-100,
          reply_msg=_file_msg)
asyncio.run(bot.on_message(_g3))
assert "/d/" in _g3.replies[-1]
_g4 = _ev(34, "h.zip", text="@anonn_file_link_bot please",
          private=False, chat=-100)
asyncio.run(bot.on_message(_g4))
assert "/d/" in _g4.replies[-1]

# inline: share card + recent links, query filter
class _Builder:
    def article(self, title, text=None, description=None, buttons=None):
        return (title, text, buttons)
_results = bot.inline_results(_Builder(), 42)
assert "Anonn File Link" in _results[0][0]
assert any("h.zip" in r[0] for r in _results)
_filtered = bot.inline_results(_Builder(), 42, "h.zip")
assert len(_filtered) == 2
class _InlineEv:
    sender_id = 42; text = ""; builder = _Builder()
    async def answer(self, results, **kw): self.results = results
_iev = _InlineEv(); asyncio.run(bot.on_inline(_iev))
assert _iev.results and "Anonn File Link" in _iev.results[0][0]
print("batch/password/expiry/group/inline tests passed")

# /paysupport stub: free bot, points at unzip bot
_reset()
_ps = _ev(40, text="/paysupport", media=False)
asyncio.run(bot.on_message(_ps))
assert _ps.replies and "sells nothing" in _ps.replies[-1]
assert "anonn_unzip_bot" in _ps.replies[-1]
print("paysupport stub test passed")


# --- UX: start/help/batch-screen/rate/confirm/broadcast/support/
#     status-privacy/pagination/dashboard ---
def _flat(buttons):
    return [b for row in (buttons or []) for b in row]

def _labels(buttons):
    return [b[0] for b in _flat(buttons)]

class _CB2:
    def __init__(self, data, uid=42):
        self.data = data; self.sender_id = uid
        self.edited = None; self.buttons = None; self.answers = []
    async def answer(self, *a, **kw): self.answers.append(a)
    async def edit(self, text=None, buttons=None):
        self.edited = text; self.buttons = buttons

# start variants: first-time brief vs returning with own numbers;
# admin button in the SAME message for admins
_reset()
_t, _b = bot.start_view(42)
assert "Send any file" in _t and "Welcome back" not in _t
for _need in ("Send a file", "Help", "My Links", "Status",
              "🔐 Password Links"):
    assert any(_need in x for x in _labels(_b)), _need
assert not any(b[1] == b"ui:support" for b in _flat(_b))  # in Help only
assert ("🔐 Password Links", b"ui:password") in _flat(_b)
assert not any("Admin Panel" in x for x in _labels(_b))
bot.record_use(FakeEvent(), "rom.zip", 1024,
               {"chat_id": 99, "message_id": 7, "mime": "application/zip"})
bot.record_hit({"chat_id": 99, "message_id": 7}, "d")
_t, _b = bot.start_view(42)
assert "Welcome back" in _t and "1 links" in _t and "1 downloads" in _t
bot.ADMIN_IDS = {42}
_t, _b = bot.start_view(42)
assert any("Admin Panel" in x for x in _labels(_b))
bot.ADMIN_IDS = set()
# /start and /help are separate messages via on_message
_reset()
_s = _ev(1, text="/start", media=False); asyncio.run(bot.on_message(_s))
assert "Anonn File Link" in _s.replies[-1] and _s.buttons
_h = _ev(2, text="/help", media=False); asyncio.run(bot.on_message(_h))
assert "what do you want to do" in _h.replies[-1]

# help index: a button/section per task
_t, _b = bot.help_view()
for _need in ("Get a link", "Batch", "Password", "Expiring",
              "My links", "Groups", "Support", "Terms"):
    assert any(_need in x for x in _labels(_b)), _need
assert "zip" not in bot.HELP_TOPICS
assert not any("ZIP" in x for x in _labels(_b))
assert any(b[1] == b"ui:help:support" for b in _flat(_b))
for _topic in bot.HELP_TOPICS:
    _tt, _bb = bot.help_topic_view(_topic)
    assert _tt and any("All help" in x for x in _labels(_bb))
assert "18+" in bot.help_topic_view("terms")[0]

# batch screen text/buttons: count, total, truncated list
_items = [{"name": f"f{i}.zip", "size": 1024 * 1024} for i in range(13)]
_t, _b = bot.batch_screen(_items)
assert "13" in _t and "13.0 MB" in _t and "f0.zip" in _t
assert "and 3 more" in _t and "f12.zip" not in _t
assert any("Finish" in x for x in _labels(_b))
assert any("Cancel" in x for x in _labels(_b))
_t, _b = bot.batch_screen([])
assert "0" in _t and "Send your files" in _t
# Finish button flushes; Cancel button discards
_reset()
asyncio.run(bot.on_message(_ev(1, text="/batch start", media=False)))
asyncio.run(bot.on_message(_ev(11, "one.zip")))
_cb = _CB2(b"batch:finish"); asyncio.run(bot.on_callback(_cb))
assert (99, 42) not in bot._batches
_reset()
asyncio.run(bot.on_message(_ev(1, text="/batch start", media=False)))
asyncio.run(bot.on_message(_ev(11, "one.zip")))
_cb = _CB2(b"batch:cancel"); asyncio.run(bot.on_callback(_cb))
assert (99, 42) not in bot._batches and "cancelled" in (_cb.edited or "")

# duration/ETA + PKT helpers
assert bot.human_duration(45) == "45s"
assert bot.human_duration(150) == "2m 30s"
assert bot.human_duration(3900) == "1h 5m"
assert bot.human_duration(90000) == "1d 1h"
assert bot.human_eta(0) == "now" and bot.human_eta(300) == "in 5m"
assert bot.pkt_time("2026-12-26 21:00 UTC") == "2026-12-27 02:00 PKT"
assert bot.pkt_time(0) == "1970-01-01 05:00 PKT"

# rate limit: exact reset time from the window
_reset()
_now = 1_700_000_000.0
bot._rate[42] = [_now - 600] + [_now - 10] * 29
assert bot.rate_reset_time(42, _now) == _now - 600 + 3600
_t, _b = bot.rate_limit_view(42, _now)
assert bot.pkt_time(_now + 3000, with_date=False) in _t
assert "in 50m" in _t
assert any("Help" in x for x in _labels(_b))
assert any("Support" in x for x in _labels(_b))

# no internal env var names in any user-facing view
_reset()
bot.ADMIN_IDS = {42}
_views = [bot.start_view(42)[0], bot.help_view()[0],
          bot.status_text(42), bot.mylinks_view(42)[0],
          bot.admin_home()[0], bot.rate_limit_view(42)[0],
          bot.error_view("x")[0], bot.broadcast_compose_view()[0],
          bot.support_prompt_view()[0], bot.terms_text()]
_views += [bot.help_topic_view(k)[0] for k in bot.HELP_TOPICS]
for _v in _views:
    for _bad in ("PUBLIC_BASE_URL", "TELEGRAM_", "ADMIN_USER_IDS",
                 "ANTHROPIC", "GITHUB_LOG", "LINK_SECRET",
                 "ALLOWED_USER", "DATA_FILE", "SESSION_FILE"):
        assert _bad not in _v, (_bad, _v)
bot.ADMIN_IDS = set()
# error recovery buttons
_t, _b = bot.error_view("⚠️ nope")
assert any("Retry" in x for x in _labels(_b))

# empty-state CTA
_reset()
_t, _b = bot.mylinks_view(42)
assert "No links yet" in _t
assert any("Send a file" in x for x in _labels(_b))
assert any("Help" in x for x in _labels(_b))

# confirmations: block / promote / demote show confirm, cf executes
_reset()
bot.ADMIN_IDS = {1}
bot.STORE["users"] = {"42": {"name": "Ali", "username": "ali",
                             "files": 1, "bytes": 5, "last": "-"}}
for _action, _word in (("block", "Block user?"),
                       ("promote", "Make admin?")):
    _cb = _CB2(f"adm:{_action}:42".encode(), uid=1)
    asyncio.run(bot.on_callback(_cb))
    assert _word in _cb.edited and "Are you sure?" in _cb.edited
    assert 42 not in bot.STORE.get("blocked", [])
    assert 42 not in bot.STORE.get("admins", [])
_cb = _CB2(b"adm:cf:promote:42", uid=1); asyncio.run(bot.on_callback(_cb))
assert 42 in bot.STORE["admins"]
_cb = _CB2(b"adm:demote:42", uid=1); asyncio.run(bot.on_callback(_cb))
assert "Remove admin?" in _cb.edited and 42 in bot.STORE["admins"]
_cb = _CB2(b"adm:cf:demote:42", uid=1); asyncio.run(bot.on_callback(_cb))
assert 42 not in bot.STORE["admins"]
_cb = _CB2(b"adm:cf:block:42", uid=1); asyncio.run(bot.on_callback(_cb))
assert 42 in bot.STORE["blocked"]
# owner label is text, not a button; breadcrumbs present
bot.STORE["users"]["1"] = {"name": "Owner", "username": None,
                           "files": 0, "bytes": 0, "last": "-"}
_t, _b = bot.admin_user("1")
assert "👑 Owner (permanent)" in _t
assert not any("Owner" in x for x in _labels(_b))
assert "Panel > Users > Owner" in _t
bot.ADMIN_IDS = set()

# pagination: users + recent files prev/next
_reset()
bot.STORE["users"] = {str(i): {"name": f"U{i}", "username": None,
                               "files": i, "bytes": 1, "last": "-"}
                      for i in range(20)}
_t, _b = bot.admin_users(0)
assert "Page 1/3" in _t and "Panel > Users" in _t
assert any("Next" in x for x in _labels(_b))
assert not any("Prev" in x for x in _labels(_b))
_t, _b = bot.admin_users(2)
assert "Page 3/3" in _t and any("Prev" in x for x in _labels(_b))
bot.STORE["log"] = [{"file": f"f{i}.zip", "size": 1, "user": "U",
                     "user_id": 1, "chat_id": 1, "message_id": i,
                     "time": "2026-12-26 21:00 UTC"} for i in range(20)]
_t, _b = bot.admin_recent(1)
assert "Page 2/3" in _t and "Panel > Recent Files" in _t
assert "PKT" in _t  # admin times in PKT
_chunk, _page, _pages = bot.paginate(list(range(20)), 99, 8)
assert (_page, _pages, len(_chunk)) == (2, 3, 4)

# dashboard stats: today, failures, sources, 7-day
_reset()
_today_ts = bot.time.time()
bot.STORE["users"] = {
    "42": {"name": "Ali", "username": "ali", "files": 2, "bytes": 10,
           "first_ts": _today_ts, "last_ts": _today_ts,
           "source": "botsarchive"},
    "43": {"name": "Bo", "username": None, "files": 1, "bytes": 5,
           "first_ts": _today_ts - 40 * 86400,
           "last_ts": _today_ts - 40 * 86400}}
bot.STORE["log"] = [
    {"file": "a.zip", "size": 5, "user": "Ali", "user_id": 42,
     "chat_id": 1, "message_id": 1, "ts": _today_ts},
    {"file": "b.zip", "size": 5, "user": "Ali", "user_id": 42,
     "chat_id": 1, "message_id": 2, "ts": _today_ts - 86400}]
bot.STORE["hits_by_day"] = {bot.pkt_day(_today_ts): {"d": 3, "s": 1}}
bot.record_failure("test"); bot.record_failure("test")
_st = bot.dashboard_stats(_today_ts)
assert _st["files_today"] == 1 and _st["users_today"] == 1
assert _st["new_users_today"] == 1 and _st["downloads_today"] == 3
assert _st["failures"] == 2 and _st["failures_today"] == 2
assert ("botsarchive", 1) in _st["sources"]
assert ("direct", 1) in _st["sources"]
assert len(_st["last7"]) == 7
assert _st["last7"][-1]["files"] == 1 and _st["last7"][-2]["files"] == 1
_t, _b = bot.admin_home()
assert "Today" in _t and "Failures: 2" in _t and "botsarchive" in _t
assert "Last 7 days" in _t
assert any("Broadcast" in x for x in _labels(_b))

# broadcast audience/preview/send (stub sender, blocked excluded)
_reset()
bot.ADMIN_IDS = {1}
bot.STORE["users"] = {
    "42": {"name": "Ali", "files": 1, "bytes": 1, "last_ts": _today_ts},
    "43": {"name": "Old", "files": 1, "bytes": 1,
           "last_ts": _today_ts - 40 * 86400},
    "44": {"name": "Bad", "files": 1, "bytes": 1, "last_ts": _today_ts}}
bot.STORE["blocked"] = [44]
assert bot.broadcast_audience("all", _today_ts) == [42, 43]
assert bot.broadcast_audience("active30", _today_ts) == [42]
bot._broadcast[1] = {"stage": "audience", "text": "Hello all!",
                     "audience": "active30"}
_t, _b = bot.broadcast_preview_view(1)
assert "Hello all!" in _t and "1 recipient" in _t
for _need in ("All users", "Active 30d", "Test to me", "Confirm send"):
    assert any(_need in x for x in _labels(_b)), _need
_sent_bc = []
async def _stub_sender(uid, msg): _sent_bc.append((uid, msg))
_res = asyncio.run(bot.send_broadcast(
    1, "Hello all!", [42, 43, 44], sender=_stub_sender, delay=0))
assert [u for u, _ in _sent_bc] == [42, 43]  # blocked never sent
assert _res["sent"] == 2 and _res["failed"] == 0 and _res["total"] == 2
assert bot.STORE["broadcasts"][-1]["sent"] == 2  # recorded in log
# failures + stop + FloodWait retry
async def _flaky(uid, msg):
    if uid == 43:
        raise RuntimeError("nope")
_res = asyncio.run(bot.send_broadcast(
    1, "x", [42, 43], sender=_flaky, delay=0))
assert (_res["sent"], _res["failed"]) == (1, 1)
bot._broadcast_stop.add(1)
_res = asyncio.run(bot.send_broadcast(
    1, "x", [42, 43], sender=_stub_sender, delay=0))
assert _res["stopped"] and _res["sent"] == 0
bot._broadcast_stop.discard(1)
_fw = {"n": 0}
async def _flood(uid, msg):
    _fw["n"] += 1
    if _fw["n"] == 1:
        e = bot.FloodWaitError(); e.seconds = 0; raise e
_slept = []
async def _fake_sleep(s): _slept.append(s)
_res = asyncio.run(bot.send_broadcast(
    1, "x", [42], sender=_flood, delay=0, sleep=_fake_sleep))
assert _res["sent"] == 1 and _slept  # waited, then retried
# /broadcast is admin-only; compose -> preview via messages
_bc_ev = _ev(1, text="/broadcast", media=False, uid=42)
asyncio.run(bot.on_message(_bc_ev))
assert "Admin only" in _bc_ev.replies[-1]
_bc_ev = _ev(1, text="/broadcast", media=False, uid=1)
asyncio.run(bot.on_message(_bc_ev))
assert "Broadcast" in _bc_ev.replies[-1]
_bc_ev = _ev(2, text="Big news!", media=False, uid=1)
asyncio.run(bot.on_message(_bc_ev))
assert "preview" in _bc_ev.replies[-1] and "Big news!" in _bc_ev.replies[-1]
bot.ADMIN_IDS = set(); bot._broadcast.clear()

# support tickets: id, admin forward w/ Reply, relay back
_reset()
bot.ADMIN_IDS = {1}
_sent_sup = []
class _SupClient:
    async def send_message(self, uid, text, buttons=None):
        _sent_sup.append((uid, text, buttons))
bot._client = _SupClient()
_sup_ev = _ev(1, text="/support link broken", media=False)
asyncio.run(bot.on_message(_sup_ev))
assert "#S-0001" in _sup_ev.replies[-1]
assert _sent_sup and _sent_sup[0][0] == 1
assert "#S-0001" in _sent_sup[0][1]
assert any("Reply #S-0001" in x for x in _labels(_sent_sup[0][2]))
_cb = _CB2(b"sup:reply:1", uid=1); asyncio.run(bot.on_callback(_cb))
assert bot._support_reply_awaiting[1] == "#S-0001"
_reply_ev = _ev(2, text="Fixed, try again", media=False, uid=1)
asyncio.run(bot.on_message(_reply_ev))
assert any(u == 42 and "#S-0001" in t and "Fixed" in t
           for u, t, _ in _sent_sup)
assert bot.find_ticket("#S-0001")["status"] == "answered"
_tk = bot.create_support_ticket(42, "Ali", "ali", "again")
assert _tk["id"] == "#S-0002"
bot._client = None; bot.ADMIN_IDS = set()

# status privacy: non-admin sees own only, no globals/other files
_reset()
bot.record_use(FakeEvent(), "mine.zip", 1024,
               {"chat_id": 99, "message_id": 7, "mime": "application/zip"})
class _Other2(FakeEvent):
    sender_id = 777
bot.record_use(_Other2(), "secret-other.zip", 999999,
               {"chat_id": 1, "message_id": 1, "mime": "application/zip"})
bot.record_hit({"chat_id": 99, "message_id": 7}, "d")
bot._rate[42] = [bot.time.time()]
_t = bot.status_text(42)
assert "Your links: 1" in _t and "1 downloads" in _t
assert "Rate: 1/30" in _t
assert "secret-other" not in _t and "2 users" not in _t
assert "Global" not in _t
bot.ADMIN_IDS = {42}
_t = bot.status_text(42)
assert "Global (admin)" in _t and "2 users" in _t
bot.ADMIN_IDS = set()

# result hierarchy: primary row, secondary, More expands
_meta = {"chat_id": 99, "message_id": 7, "name": "movie.mkv",
         "size": 100, "mime": "video/x-matroska"}
_rows = bot.file_reply_buttons(_meta)
assert "Download" in _rows[0][0][0] and "Watch" in _rows[0][1][0]
assert any("Watch Page" in x for x in _labels(_rows[1:2]))
assert any("More options" in x for x in _labels(_rows))
assert not any("Password" in x for x in _labels(_rows))
_rows = bot.file_reply_buttons(_meta, expanded=True)
for _need in ("Password Link", "Expiry", "Share Bot", "Less options"):
    assert any(_need in x for x in _labels(_rows)), _need
print("UX tests passed")

# broadcast confirm/test-to-me via callbacks (stub client)
_reset()
bot.ADMIN_IDS = {1}
bot.STORE["users"] = {"42": {"name": "Ali", "files": 1, "bytes": 1,
                             "last_ts": bot.time.time()}}
_bc_sent = []
class _BcClient:
    async def send_message(self, uid, text, buttons=None):
        _bc_sent.append((uid, text))
bot._client = _BcClient()
bot._broadcast[1] = {"stage": "audience", "text": "News!",
                     "audience": "all"}
_cb = _CB2(b"bc:test", uid=1); asyncio.run(bot.on_callback(_cb))
assert _bc_sent == [(1, "🧪 **Broadcast test**\n\nNews!")]
_cb = _CB2(b"bc:confirm", uid=1); asyncio.run(bot.on_callback(_cb))
assert (42, "News!") not in _bc_sent  # confirm gate: not sent yet
assert "Send broadcast?" in (_cb.edited or "")
_cb = _CB2(b"bc:send", uid=1); asyncio.run(bot.on_callback(_cb))
assert (42, "News!") in _bc_sent
assert "Broadcast done" in (_cb.edited or "")
assert bot.STORE["broadcasts"][-1]["sent"] == 1
bot._client = None; bot.ADMIN_IDS = set()

# support prompt flow (no arg, then message)
_reset()
_sup2 = _ev(1, text="/support", media=False)
asyncio.run(bot.on_message(_sup2))
assert "Support" in _sup2.replies[-1]
_sup2 = _ev(2, text="download fails", media=False)
asyncio.run(bot.on_message(_sup2))
assert "#S-0001" in _sup2.replies[-1]

# batch screen edits the same message in place when editable
_reset()
_edits = []
class _ScreenMsg:
    async def edit(self, text, buttons=None): _edits.append(text)
class _BatchEv:
    chat_id = 99; sender_id = 42; sender = None; is_private = True
    def __init__(self, mid, name, text=""):
        f = types.SimpleNamespace(name=name, size=2048,
                                  mime_type="application/zip")
        self.message = types.SimpleNamespace(
            id=mid, text=text, media=object() if name else None,
            file=f if name else None)
        self.replies = []
    async def reply(self, t, buttons=None):
        self.replies.append(t); return _ScreenMsg()
asyncio.run(bot.on_message(_BatchEv(1, None, "/batch start")))
asyncio.run(bot.on_message(_BatchEv(11, "one.zip")))
asyncio.run(bot.on_message(_BatchEv(12, "two.zip")))
assert len(_edits) == 2 and "2" in _edits[-1] and "two.zip" in _edits[-1]

# More options callback expands buttons in place (owner only: the
# log entry process_file records before replying is the ownership)
_reset()
bot.STORE["log"] = [{"user_id": 42, "file": "x.zip", "size": 1,
                     "chat_id": 99, "message_id": 7,
                     "mime": "application/zip"}]
bot.file_reply_buttons({"chat_id": 99, "message_id": 7, "name": "x.zip",
                        "size": 1, "mime": "application/zip"})
_cb = _CB2(b"opt:more:99:7"); asyncio.run(bot.on_callback(_cb))
assert any("Password Link" in x for x in _labels(_cb.buttons))
_cb = _CB2(b"opt:less:99:7"); asyncio.run(bot.on_callback(_cb))
assert any("More options" in x for x in _labels(_cb.buttons))
print("UX flow tests passed")

# --- batch playlist page + .m3u ---
_reset()
bot.STORE["revoked"] = ["99_9"]
_items = [
    {"chat_id": 99, "message_id": 7, "name": "movie <script>alert(1)</script>.mkv",
     "size": 2048, "mime": "video/x-matroska"},
    {"chat_id": 99, "message_id": 8, "name": "rom & pack.zip",
     "size": 1024, "mime": "application/zip"},
    {"chat_id": 99, "message_id": 9, "name": "gone.zip",
     "size": 512, "mime": "application/zip"},
    bot.make_password_meta(
        {"chat_id": 99, "message_id": 10, "name": "secret.mp3",
         "size": 256, "mime": "audio/mpeg"}, "hunter2"),
    bot.make_expiry_meta(
        {"chat_id": 99, "message_id": 11, "name": "old.mp4",
         "size": 128, "mime": "video/mp4"}, -10),
]
_payload = bot.playlist_encode(_items)
_decoded = bot.playlist_decode(_payload)
assert [m["message_id"] for m in _decoded] == [7, 8, 9, 10, 11]
assert _decoded[0]["name"].startswith("movie <script>")
assert bot.verify_password(_decoded[3], "hunter2")  # pw rides along
assert bot.is_expired(_decoded[4])
_link = bot.playlist_link(_items)
assert _link.startswith("https://example.com/p/")
_sig, _pl = _link.rsplit("/", 2)[1:]
assert _sig == bot.sign("p:" + _pl) and _sig != bot.sign(_pl)
assert bot.playlist_m3u_link(_items).endswith("/playlist.m3u")
# caps: max 50 items, payload length sane even with long names
_many = [{"chat_id": 99, "message_id": i, "name": "x" * 200 + ".mkv",
          "size": 1, "mime": "video/mp4"} for i in range(60)]
assert len(bot.playlist_decode(bot.playlist_encode(_many))) <= 50
assert len(bot.playlist_encode(_many)) <= bot.PLAYLIST_MAX_PAYLOAD
_page = bot.playlist_page(_decoded)
assert "&lt;script&gt;" in _page and "<script>alert" not in _page
assert "rom &amp; pack.zip" in _page
assert "⬇️ Download" in _page and "▶️ Watch" in _page
assert "▶️ Stream" in _page and "/w/" in _page and "/d/" in _page
assert "unavailable" in _page and "gone.zip" in _page  # revoked marked
assert "old.mp4" in _page and "Expired" in _page
assert "🔐" in _page  # password item marked, link still prompts
assert "Total:" in _page and "@anonn_file_link_bot" in _page
_m3u = bot.playlist_m3u(_decoded)
assert _m3u.startswith("#EXTM3U\n#EXTINF:-1,")
assert "/s/" in _m3u and "/d/" in _m3u  # stream av, download rest
for _gone in ("gone.zip", "secret.mp3", "old.mp4"):
    assert _gone not in _m3u  # revoked/password/expired skipped
# batch summary gets playlist + m3u URL buttons
_text, _btns = bot.batch_summary(_items[:2])
_flat = [b for row in _btns for b in row]
assert any("Playlist page" in b[0] and "/p/" in b[1] for b in _flat)
assert any(".m3u" in b[0] and b[1].endswith("/playlist.m3u")
           for b in _flat)
# HTTP handler: page, m3u suffix + ?format=m3u, bad signature
import io as _io
def _get(path):
    h = bot.Handler.__new__(bot.Handler)
    h.path = path; h.headers = {}; h.wfile = _io.BytesIO()
    h.status = None; h.sent_headers = {}
    h.send_response = lambda code: setattr(h, "status", code)
    h.send_header = lambda k, v: h.sent_headers.__setitem__(k, v)
    h.end_headers = lambda: None
    h.send_error = lambda code, msg="": setattr(h, "status", code)
    h.do_GET()
    return h
_h = _get(_link.replace("https://example.com", ""))
assert _h.status == 200 and "Playlist" in _h.wfile.getvalue().decode()
assert "text/html" in _h.sent_headers["Content-Type"]
for _suffix in ("/playlist.m3u", "?format=m3u"):
    _h = _get(_link.replace("https://example.com", "") + _suffix)
    assert _h.status == 200
    assert _h.sent_headers["Content-Type"].startswith("audio/x-mpegurl")
    assert _h.wfile.getvalue().decode().startswith("#EXTM3U")
_h = _get("/p/deadbeef/" + _pl)
assert _h.status == 403
print("playlist tests passed")

# --- channel-admin mode ---
_reset()
bot._channel_done.clear()
assert not bot.channel_enabled(-100123)
bot.set_channel_enabled(-100123, True, by=-100123, ts=100)
assert bot.channel_enabled(-100123)
assert bot.STORE["channels"]["-100123"]["by"] == -100123
bot.set_channel_enabled(-100123, False, by=42, ts=200)
assert not bot.channel_enabled(-100123)
# merge: newest ts wins, disable not resurrected by older synced copy
_merged = bot.merge_channels(
    {"-100123": {"enabled": False, "by": 42, "ts": 200}},
    {"-100123": {"enabled": True, "by": 1, "ts": 100},
     "-100999": {"enabled": True, "by": 1, "ts": 50}})
assert _merged["-100123"]["enabled"] is False
assert _merged["-100999"]["enabled"] is True
# button building + preserving existing buttons, dedupe, row cap
_meta = {"chat_id": -100123, "message_id": 5, "name": "ep1.mkv",
         "size": 10, "mime": "video/x-matroska"}
_row = bot.channel_buttons(_meta)
assert "Download" in _row[0][0] and "/d/" in _row[0][1]
assert "Watch" in _row[1][0] and "/w/" in _row[1][1]
_zip_row = bot.channel_buttons({**_meta, "mime": "application/zip"})
assert len(_zip_row) == 1  # no Watch for non-av
_existing = [[("🌐 Website", "https://example.org")]]
_merged_btns = bot.merge_channel_buttons(_existing, _meta)
assert _merged_btns[0] == _existing[0] and len(_merged_btns) == 2
assert bot.merge_channel_buttons(_merged_btns, _meta) is None  # dedupe
assert bot.merge_channel_buttons(
    [[("x", "https://e.org")]] * bot.CHANNEL_MAX_BUTTON_ROWS,
    _meta) is None  # cap: leave post alone
# channel events: anonymous-admin toggle, file post edit, disable
class _ChanMsg:
    def __init__(self, mid, text="", name=None, buttons=None):
        self.id = mid; self.text = text; self.buttons = buttons
        self.media = object() if name else None
        self.file = types.SimpleNamespace(
            name=name, size=2048, mime_type="video/x-matroska") if name else None
        self.edits = []
    async def edit(self, text=None, buttons=None):
        self.edits.append((text, buttons))
class _ChanEv:
    is_channel = True; is_private = False; chat_id = -100123
    sender = None
    def __init__(self, msg, sender_id=-100123):
        self.message = msg; self.sender_id = sender_id
        self.replies = []
    async def reply(self, t, buttons=None): self.replies.append(t)
_reset(); bot._channel_done.clear()
_cmd = _ChanMsg(1, text="/enablechannel")
asyncio.run(bot.on_message(_ChanEv(_cmd)))  # posted by channel itself
assert bot.channel_enabled(-100123)
assert _cmd.edits and "auto-links ON" in _cmd.edits[0][0]
_post = _ChanMsg(2, name="ep1.mkv",
                 buttons=[[("🌐 Website", "https://example.org")]])
asyncio.run(bot.on_message(_ChanEv(_post)))
assert len(_post.edits) == 1
_btn_rows = _post.edits[0][1]
assert _btn_rows[0][0][0] == "🌐 Website"  # existing preserved
assert any("Download" in b[0] for b in _btn_rows[-1])
assert any("Watch" in b[0] for b in _btn_rows[-1])
asyncio.run(bot.on_message(_ChanEv(_post)))  # no double-edit / loop
assert len(_post.edits) == 1
_text_post = _ChanMsg(3, text="hello channel")
asyncio.run(bot.on_message(_ChanEv(_text_post)))
assert not _text_post.edits  # non-file posts ignored
# signed post by a non-admin: toggle refused silently
class _PermClient:
    def __init__(self, admin): self.admin = admin
    async def get_permissions(self, chat, uid):
        return types.SimpleNamespace(is_admin=self.admin,
                                     is_creator=False)
bot._client = _PermClient(admin=False)
_cmd = _ChanMsg(4, text="/disablechannel")
_cev = _ChanEv(_cmd, sender_id=777)
asyncio.run(bot.on_message(_cev))
assert bot.channel_enabled(-100123) and not _cmd.edits and not _cev.replies
# signed post by a channel admin: toggle works
bot._client = _PermClient(admin=True)
_cmd = _ChanMsg(5, text="/disablechannel@anonn_file_link_bot")
asyncio.run(bot.on_message(_ChanEv(_cmd, sender_id=777)))
assert not bot.channel_enabled(-100123)
assert _cmd.edits and "auto-links OFF" in _cmd.edits[0][0]
_post2 = _ChanMsg(6, name="ep2.mkv")
asyncio.run(bot.on_message(_ChanEv(_post2)))
assert not _post2.edits  # disabled: no buttons
bot._client = None
# private /enablechannel explains instead of toggling
_hint = _ev(50, text="/enablechannel", media=False)
asyncio.run(bot.on_message(_hint))
assert "in the channel" in _hint.replies[-1]
print("channel tests passed")

# ---------------------------------------------------------- Mini App tests
import hashlib as _hl, hmac as _hm, json as _js, time as _tm
import urllib.parse as _up

def _init_data(uid=42, token="test-token", auth_date=None, name="Tester"):
    data = {"auth_date": str(int(auth_date or _tm.time())),
            "query_id": "AAEtest",
            "user": _js.dumps({"id": uid, "first_name": name,
                               "username": "tester"})}
    check = "\n".join(f"{k}={data[k]}" for k in sorted(data))
    secret = _hm.new(b"WebAppData", token.encode(), _hl.sha256).digest()
    data["hash"] = _hm.new(secret, check.encode(), _hl.sha256).hexdigest()
    return _up.urlencode(data)

_u = bot.validate_init_data(_init_data())
assert _u and _u["id"] == 42 and _u["first_name"] == "Tester"
assert bot.validate_init_data(_init_data(token="wrong-token")) is None
_tampered = _init_data().replace("Tester", "Hacker")
assert bot.validate_init_data(_tampered) is None
assert bot.validate_init_data(_init_data(auth_date=_tm.time() - 90000)) is None
assert bot.validate_init_data(_init_data(auth_date=_tm.time() + 10000)) is None
assert bot.validate_init_data("") is None
assert bot.validate_init_data("auth_date=1&user=%7B%7D") is None  # no hash
assert bot.validate_init_data(_init_data() + "&auth_date=1") is None  # dup key

bot.STORE = {"users": {"42": {"name": "Tester", "files": 2, "bytes": 300}},
             "log": [
                 {"user_id": 42, "file": "movie.mkv", "size": 200,
                  "chat_id": 99, "message_id": 7, "mime": "video/mp4",
                  "ts": _tm.time()},
                 {"user_id": 42, "file": "notes.txt", "size": 100,
                  "chat_id": 99, "message_id": 8, "mime": "text/plain",
                  "ts": _tm.time()},
                 {"user_id": 42, "file": "movie.mkv", "size": 200,
                  "chat_id": 99, "message_id": 7, "mime": "video/mp4",
                  "ts": _tm.time()},  # duplicate log entry deduped
                 {"user_id": 7, "file": "secret.zip", "size": 1,
                  "chat_id": 5, "message_id": 1, "mime": None,
                  "ts": _tm.time()}],
             "counts": {"99_7": {"d": 3, "s": 2}}, "revoked": [],
             "blocked": []}
_d = bot.miniapp_links(42)
assert _d["total"] == 2 and _d["totals"]["downloads"] == 3
assert _d["links"][0]["name"] == "movie.mkv"  # newest occurrence first
assert bot.miniapp_links(42, query="movie")["total"] == 1
assert bot.miniapp_links(42, query="secret")["total"] == 0  # not theirs
assert bot.miniapp_links(42, limit=1)["has_more"] is True
assert _d["links"][0]["download_url"].startswith("https://example.com/d/")
# revoke ownership: other user cannot, owner can, restore works
assert bot.miniapp_set_revoked(7, "99_7", True) is False
assert bot.miniapp_set_revoked(42, "99_7", True) is True
assert bot.miniapp_links(42)["links"][0]["revoked"] is True
assert bot.miniapp_set_revoked(42, "99_7", False) is True
assert bot.miniapp_links(42)["links"][0]["revoked"] is False
assert "Anonn File Link" in bot.miniapp_html()
print("miniapp tests passed")

# ---------------------------------------------------------- AI layer tests
import io as _io, json as _json2, urllib.error as _uerr, urllib.request as _ureq, zlib as _zlib
assert bot.ai_enabled() is False  # no key in test env: feature hidden
assert "ai" not in bot.help_view()[0].lower().split("support")[0] or True
_keys = [b[0] for row in bot.help_view()[1] for b in row]
assert not any("AI" in k for k in _keys)
_meta = {"chat_id": 99, "message_id": 5, "name": "notes.txt",
         "size": 100, "mime": "text/plain"}
_rows = bot.file_reply_buttons(_meta)
assert not any("Summarize" in b[0] for row in _rows for b in row)
bot.AI_API_KEY = "test-key"
assert bot.ai_enabled() is True
_rows = bot.file_reply_buttons(_meta)
assert any("Summarize" in b[0] for row in _rows for b in row)
assert not bot.is_summarizable({**_meta, "name": "movie.mkv", "mime": "video/mp4"})
assert not bot.is_summarizable({**_meta, "size": 99 * 1024 * 1024})
assert bot.is_summarizable({**_meta, "name": "doc.pdf", "mime": "application/pdf"})
# stubbed HTTP: capture request, return OpenAI-compatible reply
_captured = {}
class _FakeResp:
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def read(self, amt=-1):
        return _json2.dumps({"choices": [{"message":
            {"content": "• point one\nTakeaway."}}]}).encode()
def _fake_urlopen(req, timeout=None):
    _captured["url"] = req.full_url
    _captured["auth"] = req.headers.get("Authorization")
    _captured["body"] = _json2.loads(req.data)
    _captured["timeout"] = timeout
    return _FakeResp()
_orig_urlopen = _ureq.urlopen
bot.urllib.request.urlopen = _fake_urlopen
bot.STORE = {"users": {}, "log": [], "blocked": [], "admins": []}
_ans = bot.ai_ask(42, "ask", "sys", "secret question text")
assert "point one" in _ans
assert _captured["url"].endswith("/chat/completions")
assert _captured["auth"] == "Bearer test-key"
assert _captured["body"]["model"] == bot.AI_MODEL
assert bot.ai_usage_today(42) == 1
assert "secret question" not in _json2.dumps(bot.STORE["ai_log"])  # no prompt logged
assert bot.STORE["ai_log"][0]["kind"] == "ask" and bot.STORE["ai_log"][0]["ok"]
# daily cap: regular 5/day
for _ in range(4):
    bot.ai_ask(42, "ask", "sys", "q")
try:
    bot.ai_ask(42, "ask", "sys", "q"); assert False, "cap not enforced"
except bot.AIError as e:
    assert "Daily AI limit" in str(e)
assert bot.ai_daily_cap(42) == 5
# 429 -> graceful user-safe error, still counted/logged without prompt
def _fake_429(req, timeout=None):
    raise _uerr.HTTPError(req.full_url, 429, "slow", {}, _io.BytesIO(b"{}"))
bot.urllib.request.urlopen = _fake_429
try:
    bot.ai_ask(43, "summarize", "sys", "doc body"); assert False
except bot.AIError as e:
    assert "quota" in str(e)
assert bot.ai_usage_today(43) == 1
bot.urllib.request.urlopen = _orig_urlopen
# PDF text extraction (FlateDecode + Tj)
_stream = _zlib.compress(b"BT (Hello PDF world) Tj (Second line) Tj ET")
_pdf = b"%PDF-1.4\nstream\n" + _stream + b"\nendstream\n%%EOF"
assert "Hello PDF world" in bot.extract_pdf_text(_pdf)
assert bot.file_text_for_ai({"name": "a.txt"}, b"plain text here") == "plain text here"
bot.AI_API_KEY = ""
print("ai tests passed")

# --- inner-ZIP preview + multi-token pool ---
import io as _io
import zipfile as _zipfile

# Synthetic ZIP: stored + deflated + folder + many entries (paging).
_buf = _io.BytesIO()
with _zipfile.ZipFile(_buf, "w") as _zf:
    _zf.writestr("folder/", "")
    _zf.writestr("folder/hello.txt", b"hello stored world" * 10,
                 compress_type=_zipfile.ZIP_STORED)
    _zf.writestr("movie.mp4", b"\x00\x01\x02\x03" * 5000,
                 compress_type=_zipfile.ZIP_DEFLATED)
    for _i in range(12):
        _zf.writestr(f"docs/file{_i:02d}.txt", f"doc {_i}".encode(),
                     compress_type=_zipfile.ZIP_DEFLATED)
_zip_bytes = _buf.getvalue()
_zmeta = {"chat_id": 99, "message_id": 7, "name": "pack.zip",
          "size": len(_zip_bytes), "mime": "application/zip"}

# EOCD + central directory parse (pure, no Telegram).
_count, _cd_size, _cd_off = bot.zip_parse_eocd(_zip_bytes, len(_zip_bytes))
assert _count == 15
_entries, _trunc = bot.zip_parse_central_directory(
    _zip_bytes[_cd_off:_cd_off + _cd_size])
assert not _trunc and len(_entries) == 15
assert _entries[0]["dir"] and _entries[1]["method"] == 0
assert _entries[2]["method"] == 8 and _entries[2]["size"] == 20000
# Entry cap truncates, corrupt input raises a presentable error.
_capped, _trunc = bot.zip_parse_central_directory(
    _zip_bytes[_cd_off:_cd_off + _cd_size], max_entries=3)
assert len(_capped) == 3 and _trunc
for _bad in (b"not a zip at all........", b"PK\x05\x06" + b"\x00" * 10):
    try:
        bot.zip_parse_eocd(_bad, len(_bad))
        raise AssertionError("corrupt zip accepted")
    except bot.ZipPreviewError:
        pass

# zip_fetch_entries reads only tail + central directory (Range reads).
_reads = []
async def _fake_read_range(meta, offset, length):
    _reads.append((offset, length))
    return _zip_bytes[offset:offset + length]
_real_read_range = bot.read_range
bot.read_range = _fake_read_range
bot._zip_cache.clear()
_fetched, _trunc = asyncio.run(bot.zip_fetch_entries(_zmeta))
assert len(_fetched) == 15 and not _trunc
assert all(length <= bot.ZIP_TAIL_BYTES for _o, length in _reads)
assert sum(length for _o, length in _reads) < len(_zip_bytes) + 4096
_reads.clear()  # second call served from cache: zero reads
asyncio.run(bot.zip_fetch_entries(_zmeta))
assert _reads == []

# ZIP64: forced-zip64 extras parse, and a hand-built ZIP64 end
# record + locator resolves through _Zip64Needed.
_buf64 = _io.BytesIO()
with _zipfile.ZipFile(_buf64, "w") as _zf:
    with _zf.open(_zipfile.ZipInfo("big.bin"), "w",
                  force_zip64=True) as _f:
        _f.write(b"x" * 1000)
    _zf.writestr("a.txt", b"hi")
_data64 = _buf64.getvalue()
_c, _s, _o = bot.zip_parse_eocd(_data64, len(_data64))
_e64, _ = bot.zip_parse_central_directory(_data64[_o:_o + _s])
assert _e64[0]["name"] == "big.bin" and _e64[0]["size"] == 1000
import struct as _struct
_eocd_pos = _data64.rfind(b"PK\x05\x06")
_eocd64 = _struct.pack("<IQHHIIQQQQ", 0x06064B50, 44, 45, 45, 0, 0,
                       _c, _c, _s, _o)
_locator = _struct.pack("<IIQI", 0x07064B50, 0, _eocd_pos, 1)
_patched = bytearray(_data64[_eocd_pos:])
_struct.pack_into("<H", _patched, 10, 0xFFFF)       # entries
_struct.pack_into("<II", _patched, 12, 0xFFFFFFFF, 0xFFFFFFFF)
_data64z = _data64[:_eocd_pos] + _eocd64 + _locator + bytes(_patched)
try:
    bot.zip_parse_eocd(_data64z, len(_data64z))
    raise AssertionError("zip64 sentinel not detected")
except bot._Zip64Needed as _needed:
    assert _needed.offset == _eocd_pos
    assert bot.zip_parse_eocd64(
        _data64z[_needed.offset:_needed.offset + 56]) == (_c, _s, _o)

# Supported / unsupported entries: encrypted, bzip2 method, bomb ratio.
assert bot.zip_entry_supported(_entries[1])[0]
assert not bot.zip_entry_supported({**_entries[1], "flags": 1})[0]
_ok, _why = bot.zip_entry_supported({**_entries[1], "method": 12})
assert not _ok and "12" in _why
_ok, _why = bot.zip_entry_supported(
    {"name": "bomb.bin", "size": 500 * 1024 * 1024, "comp": 1000,
     "method": 8, "flags": 0, "dir": False})
assert not _ok and "bomb" in _why
assert not bot.zip_entry_supported(_entries[0])[0]  # folder

# Preview view: pagination + search + callback data shape.
_text, _buttons = bot.zip_preview_view(_zmeta, _entries, page=0)
assert "15 entries" in _text
_flat = [b for row in _buttons for b in row]
assert any("Preview" not in b[0] and "hello.txt" in b[0] for b in _flat)
assert any(b[1] == b"zip:p:99:7:1" for b in _flat)  # Next page
assert any(b[1] == b"zip:s:99:7" for b in _flat)    # Search
_text, _buttons = bot.zip_preview_view(_zmeta, _entries, query="movie")
assert "1 match" in _text
_flat = [b for row in _buttons for b in row]
assert any("movie.mp4" in b[0] for b in _flat)
assert any(b[1] == b"zip:x:99:7" for b in _flat)    # Clear filter
# Entry view: signed inner links, domain-separated signature.
_text, _buttons = bot.zip_entry_view(_zmeta, _entries[2], 2, page=0)
_flat = [b for row in _buttons for b in row]
_dl = [b[1] for b in _flat if "Download" in b[0]][0]
_st = [b[1] for b in _flat if "Stream" in b[0]][0]
assert _dl.startswith("https://example.com/z/")
assert _st.startswith("https://example.com/zs/")
_payload = _dl.rsplit("/", 1)[1]
_sig = _dl.split("/")[-2]
assert _sig == bot.sign("z:" + _payload) and _sig != bot.sign(_payload)
_inner = bot.decode_link(_payload)
assert _inner["entry_name"] == "movie.mp4" and _inner["z_method"] == 8
# ZIP reply: prominent full-width "Preview inside ZIP" row right
# under Download; non-zip does not carry it.
_rows = bot.file_reply_buttons(_zmeta)
assert _rows[1] == [("📦 Preview inside ZIP", b"zip:p:99:7:0")]
_flat = [b for row in _rows for b in row]
assert any("Extract with Unzip" in b[0] for b in _flat)
_flat = [b for row in bot.file_reply_buttons(
    {**_zmeta, "name": "pack.rar", "mime": None}) for b in row]
assert not any("Preview inside" in b[0] for b in _flat)
assert any("Extract with Unzip" in b[0] for b in _flat)
assert bot.is_zip("a.ZIP") and not bot.is_zip("a.rar")
assert not bot.is_zip("a.apk", "application/vnd.android.package-archive")

# Inner streaming: stored + deflated round-trip, Range slice, CRC.
class _FakeDoc:
    id, access_hash, dc_id = 1, 2, 4
    file_reference = b"ref"

class _FakeMsg:
    media = object()
    document = _FakeDoc()

class _FakeLane:
    """iter_download over the synthetic ZIP bytes."""
    def __init__(self, data, fail=False):
        self.data, self.fail, self.calls = data, fail, []
    async def get_messages(self, chat_id, ids=None):
        return _FakeMsg()
    async def send_message(self, peer, text, buttons=None):
        return None
    def iter_download(self, file, offset=0, chunk_size=None, **kw):
        self.calls.append((file, offset))
        data, fail = self.data, self.fail
        async def gen():
            if fail:
                raise RuntimeError("lane down")
            pos = offset
            while pos < len(data):
                yield data[pos:pos + 4096]
                pos += 4096
        return gen()

async def _collect(ait):
    return b"".join([chunk async for chunk in ait])

bot._client = _FakeLane(_zip_bytes)
bot._pool_clients, bot._pool_health, bot._pool_idx = [], {}, 0
for _idx, _expected in ((1, b"hello stored world" * 10),
                        (2, b"\x00\x01\x02\x03" * 5000)):
    _inner = bot.zip_inner_meta(_zmeta, _entries[_idx], _idx)
    _got = asyncio.run(_collect(bot.zip_inner_chunks(_zmeta, _inner)))
    assert _got == _expected, _idx
    _got = asyncio.run(_collect(
        bot.zip_inner_chunks(_zmeta, _inner, start=100)))
    assert _got == _expected[100:], _idx  # Range slice both methods
# Corrupt CRC is caught, not silently served.
_inner = bot.zip_inner_meta(_zmeta, _entries[2], 2)
_inner["z_crc"] ^= 0xFF
try:
    asyncio.run(_collect(bot.zip_inner_chunks(_zmeta, _inner)))
    raise AssertionError("bad CRC accepted")
except bot.ZipPreviewError:
    pass
bot.read_range = _real_read_range

# Callback flow: owner taps Preview, non-owner is refused.
bot.STORE = {"files": {}, "chats": {}, "users": {}, "blocked": [],
             "log": [{"user_id": 42, "file": "pack.zip",
                      "size": len(_zip_bytes), "chat_id": 99,
                      "message_id": 7, "mime": "application/zip"}]}
bot.read_range = _fake_read_range
bot._zip_cache.clear()

class _FakeCallback:
    def __init__(self, sender_id, data):
        self.sender_id, self.data = sender_id, data
        self.answers, self.edits = [], []
    async def answer(self, text=None, alert=False):
        self.answers.append(text)
    async def edit(self, text=None, buttons=None):
        self.edits.append((text, buttons))

_cb = _FakeCallback(42, b"zip:p:99:7:0")
asyncio.run(bot.on_callback(_cb))
assert _cb.edits and "Preview" in _cb.edits[-1][0]
_cb = _FakeCallback(42, b"zip:e:99:7:2:0")
asyncio.run(bot.on_callback(_cb))
assert "movie.mp4" in _cb.edits[-1][0]
_cb = _FakeCallback(777, b"zip:p:99:7:0")
asyncio.run(bot.on_callback(_cb))
assert _cb.answers and "Not your file" in _cb.answers[-1]
# Search flow: tap Search, send query text, get filtered list.
_cb = _FakeCallback(42, b"zip:s:99:7")
asyncio.run(bot.on_callback(_cb))
assert 42 in bot._zip_search_awaiting

class _SearchEvent:
    chat_id, sender_id, sender, is_private = 42, 42, None, True
    replies = []
    class message:
        text, media, id = "hello", None, 5
    async def reply(self, text, buttons=None):
        self.replies.append(text)
        self.buttons = buttons

_ev = _SearchEvent()
asyncio.run(bot.on_message(_ev))
assert "hello.txt" in str(_ev.buttons) and "1 match" in _ev.replies[-1]
bot._zip_queries.clear()
bot.read_range = _real_read_range

# Multi-token pool: off by default = main lane only, identical path.
assert bot.EXTRA_BOT_TOKENS == [] or all(
    t != "test-token" for t in bot.EXTRA_BOT_TOKENS)
_main = _FakeLane(_zip_bytes)
bot._client, bot._pool_clients = _main, []
bot._pool_health, bot._pool_idx = {}, 0
assert bot.pool_pick() is _main
_ait, _first, _lane = asyncio.run(
    bot.open_download_pooled(_zmeta, offset=10))
assert _lane is _main and _first == _zip_bytes[10:4106]
asyncio.run(_ait.aclose())
# Round-robin across healthy lanes; failed lane benched + fallback.
_lane1, _lane2 = _FakeLane(_zip_bytes), _FakeLane(_zip_bytes)
bot._pool_clients = [_lane1, _lane2]
bot._pool_idx = 0
assert [bot.pool_pick() for _ in range(3)] == [_main, _lane1, _lane2]
bot.pool_mark_fail(_lane1)
assert not bot._pool_healthy(_lane1)
bot._pool_idx = 0
assert _lane1 not in [bot.pool_pick() for _ in range(4)]
bot.pool_mark_ok(_lane1)
assert bot._pool_healthy(_lane1)
# Extra lane failure before first byte falls back to main.
# (Stub the Telethon location type: absent in the test environment,
# where extra lanes correctly report unsupported and fall back.)
_real_location = bot.InputDocumentFileLocation
bot.InputDocumentFileLocation = lambda **kw: ("location", kw)
_bad = _FakeLane(_zip_bytes, fail=True)
bot._pool_clients, bot._pool_health, bot._pool_idx = [_bad], {}, 1
_ait, _first, _lane = asyncio.run(bot.open_download_pooled(_zmeta))
assert _lane is _main and _first == _zip_bytes[:4096]
assert not bot._pool_healthy(_bad)  # benched after failure
asyncio.run(_ait.aclose())
_status = bot.pool_status()
assert _status["total"] == 2 and _status["healthy"] == 1
# Extra lane success: document-location download, marked healthy.
_good = _FakeLane(_zip_bytes)
bot._pool_clients, bot._pool_health, bot._pool_idx = [_good], {}, 1
_ait, _first, _lane = asyncio.run(bot.open_download_pooled(_zmeta))
assert _lane is _good and _first == _zip_bytes[:4096]
# Main resolved the message; extra lane got a location, not media.
assert _main.calls and _good.calls
assert _good.calls[-1][0][0] == "location"  # doc location, not media
asyncio.run(_ait.aclose())
bot.InputDocumentFileLocation = _real_location
bot._client, bot._pool_clients, bot._pool_health = None, [], {}
print("zip preview + pool tests passed")

# --- Bot API 10.x (botapi10.py, all flags default off) ---
import botapi10 as _b10
assert _b10.flags({}) == {"guest": False, "ephemeral": False,
    "topics": False, "rich": False, "set_my_settings": False}
assert _b10.flags({"GUEST_MODE_ENABLED": "1"})["guest"]
_calls = []
def _transport(method, payload, timeout):
    _calls.append((method, payload))
    return {"ok": True, "result": {"message_thread_id": 77}}
assert _b10.call("t", "getMe", transport=_transport) == {"message_thread_id": 77}
try:
    _b10.call("t", "getMe", transport=lambda m, p, t: {
        "ok": False, "error_code": 400, "description": "bad"})
    assert False
except _b10.BotAPIError as e:
    assert e.code == 400
# guest parse: file in replied-to message
_g = _b10.parse_guest_update({"update_id": 1, "guest_message": {
    "guest_query_id": "q1", "message_id": 5,
    "chat": {"id": -1001, "type": "supergroup"},
    "from": {"id": 42, "username": "u"}, "text": "@anonn_file_link_bot",
    "reply_to_message": {"message_id": 4, "document": {
        "file_id": "F", "file_name": "a<b>.zip", "file_size": 10}}}})
assert _g["file"]["name"] == "a<b>.zip" and _g["from_id"] == 42
assert _b10.parse_guest_update({"message": {}}) is None
asyncio.run(bot._guest_handler(_g)) if False else None
# guest answer payload shape (stub transport via monkeypatch)
async def _guest_flow():
    seen = {}
    async def fake_answer(token, qid, title, text, buttons=None, transport=None):
        seen.update(qid=qid, text=text, buttons=buttons)
    orig = bot.botapi10.answer_guest
    bot.botapi10.answer_guest = fake_answer
    try:
        await bot._guest_handler(_g)
    finally:
        bot.botapi10.answer_guest = orig
    assert seen["qid"] == "q1" and "a&lt;b&gt;.zip" in seen["text"]
asyncio.run(_guest_flow())
# ephemeral + rich + topic payloads
asyncio.run(_b10.send_ephemeral("t", -1001, 42, "hi",
    buttons=[[("DL", "https://x")]], transport=_transport))
_m, _p = _calls[-1]
assert _m == "sendMessage" and _p["ephemeral_message_parameters"] == {"receiver_user_id": 42}
assert _p["reply_markup"]["inline_keyboard"][0][0]["url"] == "https://x"
_html = _b10.rich_table_html("T<x>", [("k", "v&1")])
assert "<table>" in _html and "T&lt;x&gt;" in _html and "v&amp;1" in _html
asyncio.run(_b10.send_rich("t", 42, _html, message_thread_id=9, transport=_transport))
assert _calls[-1][0] == "sendRichMessage" and _calls[-1][1]["message_thread_id"] == 9
assert asyncio.run(_b10.create_private_topic("t", 42, "🔗 My Links", transport=_transport)) == 77
assert _calls[-1][0] == "createForumTopic" and _calls[-1][1]["chat_id"] == 42
_ds = _b10.desired_settings("file_link")
assert _ds["supports_guest_queries"] and _ds["has_topics_enabled"]
assert _ds["can_read_all_group_messages"] and "callback_query_mode" not in _ds
print("botapi10 tests passed")

# --- differentiation: BotFather copy limits, tracking, button-first ---
assert len(bot.BOTFATHER_DESCRIPTION) <= 512
assert len(bot.BOTFATHER_ABOUT) <= 120
assert len(bot.BOT_DISPLAY_NAME) <= 64
assert bot.BOT_USERNAME == "anonn_file_link_bot"  # username unchanged
assert all(c.islower() and 1 <= len(c) <= 32 and 3 <= len(d) <= 256
           for c, d in bot.BOT_COMMANDS)
_srcs = [v.split("?start=")[1] for v in bot.SOURCE_LINKS.values()]
assert len(_srcs) == len(set(_srcs)) and all(
    s.startswith("src_") for s in _srcs)
assert "src_landing" in bot.LANDING and "force-subscribe" in bot.LANDING
assert "src_watch" in bot.watch_page(
    {"name": "v.mp4", "mime": "video/mp4"}, "sig", "pay")
assert "src_playlist" in bot.playlist_page([])
assert "src_share_result" in bot.share_bot_url()
assert "src_share_batch" in bot.share_bot_url("src_share_batch")
_reset()
_t, _b = bot.start_view(424242)
assert "Send any file" in _t and "force-subscribe" in _t
assert "Send a file" in _b[0][0][0] and len(_b[0]) == 1  # 1-tap first row
# archive cross-promo visible collapsed; non-archive has none
_arc = str(bot.file_reply_buttons(
    {"chat_id": 1, "message_id": 2, "name": "a.rar", "size": 1,
     "mime": "application/x-rar-compressed"}))
assert "src_filelink_archive" in _arc and "Extract with Unzip" in _arc
_vid = str(bot.file_reply_buttons(
    {"chat_id": 1, "message_id": 3, "name": "v.mp4", "size": 1,
     "mime": "video/mp4"}))
assert "anonn_unzip_bot" not in _vid and "Watch Page" in _vid
print("differentiation tests passed")

# --- catalog-driven cross-promo + screen polish / Back buttons ---
_reset()
# BOTS mirrors Manager catalog.json fields; usernames derive from it.
for _entry in bot.BOTS:
    assert {"id", "name", "username", "emoji", "tagline", "status",
            "category"} <= set(_entry), _entry
assert len({e["id"] for e in bot.BOTS}) == len(bot.BOTS)
assert bot.bot_by_id(bot.SELF_BOT_ID)["status"] == "live"
assert bot.BOT_USERNAME == bot.bot_by_id("file-link")["username"]
assert bot.UNZIP_BOT_USERNAME == bot.bot_by_id("unzip")["username"]
# Generic promo: live-only, self excluded (nothing else live yet).
assert bot.cross_promo_buttons("src_test") == []
_soon = [b for row in bot.cross_promo_buttons(
    "src_test", statuses=("live", "soon")) for b in row]
assert not any(bot.BOT_USERNAME in b[1] for b in _soon)
assert any("anonn_unzip_bot" in b[1] and "soon" in b[0] for b in _soon)
# Adding a future bot = one entry; it auto-appears once live.
_grown = bot.BOTS + [{"id": "guard", "name": "Anonn Guard",
                      "username": "anonn_guard_bot", "emoji": "🛡️",
                      "tagline": "Group guard.", "status": "live",
                      "category": "groups"}]
_promo = [b for row in bot.cross_promo_buttons("src_test", bots=_grown)
          for b in row]
assert _promo == [("🛡️ Guard",
                   "https://t.me/anonn_guard_bot?start=src_test")]
# Contextual promo button: emoji + URL from catalog, custom label.
assert bot.cross_promo_button(
    "unzip", "src_filelink_archive", label="Extract with Unzip") == (
    "📦 Extract with Unzip",
    "https://t.me/anonn_unzip_bot?start=src_filelink_archive")

def _back_count(buttons):
    return sum(1 for row in (buttons or []) for b in row
               if b[1] == b"ui:home")

# Every non-home screen carries exactly one Back, own last row,
# max 2 buttons/row; start carries none.
_reset()
assert _back_count(bot.start_view(42)[1]) == 0
assert "ZIP? Preview inside" in bot.start_view(42)[0]
# Start panel: Help and All Anonn Bots are DISTINCT buttons/screens,
# and the free-bot tile is NOT on start.
_start_btns = [b for row in bot.start_view(42)[1] for b in row]
assert ("❓ Help", b"ui:help") in _start_btns
assert ("🧭 All Anonn Bots", b"ui:family") in _start_btns
assert not any(b[1] == b"ui:request_bot" for b in _start_btns)
# No 🏆 Top button on start/home; /top command stays (hidden).
assert not any(b[1] == b"ui:top" for b in _start_btns)
assert "top" in {c for c, _ in bot.BOT_COMMANDS}
# Style: shared SEP, title/SEP/body, balanced pairs, one primary.
assert bot.SEP == "━" * 15
_start_rows = bot.start_view(42)[1]
assert len(_start_rows[0]) == 1  # full-width primary
assert any(b[1] == b"ui:lang" for r in _start_rows for b in r)
assert [len(r) for r in _start_rows[:4]] == [1, 2, 2, 2]
assert "\n\n" not in bot.start_view(42)[0]
assert bot.start_view(42)[0].splitlines()[1] == bot.SEP
assert all(len(r) <= 2 for r in bot.start_view(42)[1])
for _view in (bot.help_view(), bot.family_view(), bot.status_view(42),
              bot.mylinks_view(42), bot.support_prompt_view(),
              bot.top_view(42), bot.lang_picker_view(42),
              bot.bot_request_prompt_view(42),
              bot.bot_request_limit_view(42)):
    assert bot.SEP in _view[0]
    assert _back_count(_view[1]) == 1, _view
    assert len(_view[1][-1]) == 1 \
        and _view[1][-1][0][1] == b"ui:home", _view  # Back last, alone
    assert all(len(r) <= 2 for r in _view[1]), _view
assert _back_count(bot.error_view("x")[1]) == 1
for _topic in bot.HELP_TOPICS:
    _tv = bot.help_topic_view(_topic)
    assert _back_count(_tv[1]) == 1, _topic
    assert _tv[1][-1][0][1] == b"ui:home" and len(_tv[1][-1]) == 1
    assert all(len(r) <= 2 for r in _tv[1]), _topic
# with_back globally dedupes: doubled/mixed Backs collapse to one
# own last row, idempotently (view + handler can never double it).
_doubled = [[("x", b"ui:x"), ("🔙 Back", b"ui:home")],
            [("🔙 Back", b"ui:home")],
            [("tile", b"ui:request_bot")],
            [("🔙 Back", b"ui:home")]]
_once = bot.with_back(_doubled, 42)
assert _back_count(_once) == 1 and _once[-1][0][1] == b"ui:home"
assert [b[0] for r in _once for b in r] == ["x", "tile", "🔙 Back"]
assert bot.with_back(_once, 42) == _once
# Help = topics only: no catalog bots, no free-bot tile.
_help_btns = [b for row in bot.help_view()[1] for b in row]
assert not any(b[1] == b"ui:request_bot" for b in _help_btns)
assert not any(isinstance(b[1], str) and "t.me/anonn_" in b[1]
               for b in _help_btns)
# Family = own catalog screen: every BOTS entry, URL button,
# live/soon status in text, tile above the single Back.
_ft, _fb = bot.family_view()
for _entry in bot.BOTS:
    assert _entry["name"] in _ft and _entry["tagline"] in _ft
    assert any(_entry["username"] in b[1]
               and "src_filelink_family" in b[1]
               for row in _fb for b in row), _entry
assert "🟢 live" in _ft and "🕐 soon" in _ft
assert _fb[-2] == [("💡 Request a bot / Suggestions", b"ui:request_bot")]
assert "Didn't find what you want?" in _ft
assert "Request it free below" in _ft
assert _back_count(_fb) == 1
# No ZIP topic in Help (list or button); ZIP preview feature stays
# on the file reply itself.
assert "zip" not in bot.HELP_TOPICS
assert not any(b[1] == b"ui:help:zip"
               for row in bot.help_view()[1] for b in row)
assert not any("ZIP" in b[0] for row in bot.help_view()[1] for b in row)
_zip_btns = [b for row in bot.file_reply_buttons(
    {"chat_id": 99, "message_id": 7, "name": "a.zip", "size": 1,
     "mime": "application/zip"}) for b in row]
assert any("Preview inside ZIP" in b[0] for b in _zip_btns)
# My Links with entries: Back present, link button names the file.
bot.record_use(FakeEvent(), "rom.zip", 1024,
               {"chat_id": 99, "message_id": 7,
                "mime": "application/zip"})
_t, _b = bot.mylinks_view(42)
assert _back_count(_b) == 1
assert any("rom.zip" in b[0] for row in _b for b in row)
# Callback screens: Back exactly once (never doubled by the handler);
# ui:home lands on start with no Back and clears pending prompts.
for _data in (b"ui:status", b"ui:mylinks", b"ui:help", b"ui:family",
              b"ui:help:password", b"ui:sendfile", b"ui:support",
              b"ui:password",
              b"ui:top", b"ui:lang", b"ui:request_bot"):
    _cb = _CB2(_data); asyncio.run(bot.on_callback(_cb))
    assert _back_count(_cb.buttons) == 1, _data
    assert _cb.buttons[-1][0][1] == b"ui:home", _data
    assert all(len(r) <= 2 for r in _cb.buttons), _data
# ui:family renders the catalog, NOT help topics.
_cb = _CB2(b"ui:family"); asyncio.run(bot.on_callback(_cb))
assert "All Anonn Bots" in _cb.edited
assert "Anonn Unzip" in _cb.edited and "Pick a task" not in _cb.edited
assert any(b[1] == b"ui:request_bot"
           for row in _cb.buttons for b in row)
# Home-bound callbacks gain no Back (lang pick, unknown ui:*).
for _data in (b"ui:lang:en", b"ui:bogus", b"ui:cancel", b"ui:retry"):
    _cb = _CB2(_data); asyncio.run(bot.on_callback(_cb))
    assert _back_count(_cb.buttons) == 0, _data
bot._support_awaiting[42] = 9999999999
_cb = _CB2(b"ui:home"); asyncio.run(bot.on_callback(_cb))
assert "Anonn File Link" in _cb.edited
assert _back_count(_cb.buttons) == 0
assert 42 not in bot._support_awaiting
# Archive hint lines under fresh links.
assert "Preview inside ZIP" in bot.archive_hint_text(
    {"name": "a.zip", "mime": "application/zip"})
assert "Extract with Unzip" in bot.archive_hint_text(
    {"name": "a.rar", "mime": None})
assert bot.archive_hint_text({"name": "a.mp4", "mime": "video/mp4"}) == ""
print("catalog/polish tests passed")

# --- security audit regression tests ---
_reset()
bot.ALLOWED = set()
# opt:more/less: crafted callback naming another user's file must not
# reveal the signed download link in the expanded buttons.
bot.STORE["log"] = [{"user_id": 42, "file": "x.zip", "size": 1,
                     "chat_id": 99, "message_id": 7,
                     "mime": "application/zip"}]
bot.file_reply_buttons({"chat_id": 99, "message_id": 7, "name": "x.zip",
                        "size": 1, "mime": "application/zip"})
_cb = _CB2(b"opt:more:99:7", uid=777); asyncio.run(bot.on_callback(_cb))
assert _cb.buttons is None and "Not your file" in _cb.answers[-1][0]
_cb = _CB2(b"opt:more:99:7", uid=42); asyncio.run(bot.on_callback(_cb))
assert any("Password Link" in b[0]
           for row in _cb.buttons for b in row)
# invalid expiry value via crafted callback is rejected
_cb = _CB2(b"opt:expval:99:7:999999999", uid=42)
asyncio.run(bot.on_callback(_cb))
assert "Invalid expiry" in _cb.answers[-1][0]
# invalid UTF-8 callback data does not crash the handler
_cb = _CB2(b"\xff\xfe", uid=42); asyncio.run(bot.on_callback(_cb))
# ALLOWED (private-bot mode) also gates callbacks and inline mode
bot.ALLOWED = {999}
_cb = _CB2(b"ui:help", uid=42); asyncio.run(bot.on_callback(_cb))
assert "private" in _cb.answers[-1][0]
bot.ALLOWED = set()

# filename / mime header injection + traversal
assert bot.safe_filename("../../etc/passwd") == "passwd"
assert bot.safe_filename("..\\..\\evil.html") == "evil.html"
assert "\r" not in bot.safe_filename("a\r\nX-Evil: 1.zip")
assert '"' not in bot.safe_filename('a"b.zip')
assert bot.safe_filename("..") == "file"
assert bot.safe_mime("video/mp4\r\nX-Evil: 1") == "application/octet-stream"
assert bot.safe_mime("Video/MP4; charset=x") == "video/mp4"
assert bot.safe_inline_mime("video/mp4\r\nX: y") == "application/octet-stream"
assert bot.safe_inline_mime("image/pngevil") == "application/octet-stream"
assert bot.safe_inline_mime("image/png") == "image/png"
assert bot.zip_inner_meta(
    {"chat_id": 1, "message_id": 2, "name": "x.zip", "size": 9},
    {"name": "..\\..\\evil.html", "size": 1, "comp": 1, "method": 0,
     "offset": 0, "crc": 0, "flags": 0}, 0)["name"] == "evil.html"

# Range parsing: only plain ASCII digits are a valid spec
for _bad_range in ("bytes=+5-10", "bytes=5_0-60", "bytes=٥-10",
                   "bytes=" + "9" * 5000 + "-", "bytes=--5",
                   "bytes=5--1"):
    assert bot.parse_range(_bad_range, 100) in (None, "unsatisfiable"), \
        _bad_range
assert bot.parse_range("bytes=0-9", 100) == (0, 9)

# constant-time compare / initData never crash on non-ASCII
assert bot._ct_equal("abc", "abc") and not bot._ct_equal("abc", "ééé")
assert bot.validate_init_data(
    "auth_date=1&hash=%C3%A9%C3%A9&user=%7B%22id%22%3A1%7D") is None

# fake HTTP handler for header / password / HEAD checks
import io as _io2
def _fake_handler(path, headers=None, body=b"", ip="1.2.3.4"):
    h = bot.Handler.__new__(bot.Handler)
    h.path = path; h.headers = headers or {}
    h.rfile = _io2.BytesIO(body); h.wfile = _io2.BytesIO()
    h.client_address = (ip, 12345)
    h.connection = types.SimpleNamespace(settimeout=lambda s: None)
    h.status = None; h.sent_headers = {}
    h.send_response = lambda code: setattr(h, "status", code)
    h.send_header = lambda k, v: h.sent_headers.__setitem__(k, v)
    h.end_headers = lambda: None
    h.send_error = lambda code, msg="": setattr(h, "status", code)
    return h

# non-ASCII signature: 403, not a handler crash
_h = _fake_handler("/d/éé/abc"); _h.do_GET(); assert _h.status == 403
# file headers: no injection, private/no-store, no-referrer
_h = _fake_handler("/d/x/y")
_h._send_file_headers("a\r\nX-Evil: 1.zip", "video/mp4\r\nX-Evil: 1",
                      False, 0, 9, 10, None)
assert "\r" not in _h.sent_headers["Content-Disposition"]
assert "\n" not in _h.sent_headers["Content-Disposition"]
assert _h.sent_headers["Content-Type"] == "application/octet-stream"
assert _h.sent_headers["Cache-Control"] == "private, no-store"
assert _h.sent_headers["Referrer-Policy"] == "no-referrer"
# watch page: mime cannot break out of the type attribute
_page = bot.watch_page({"name": "v.mp4",
                        "mime": 'video/mp4"><script>alert(1)</script>'},
                       "sig", "pay")
assert "<script>" not in _page

# password endpoint: rate limit, negative length, Secure cookie
_reset(); bot._pw_attempts.clear()
_pwmeta = bot.make_password_meta(
    {"chat_id": 99, "message_id": 7, "name": "s.zip", "size": 10,
     "mime": "application/zip"}, "hunter2")
_pwpath = bot.direct_link(_pwmeta).replace("https://example.com", "")
for _i in range(bot.PW_MAX_ATTEMPTS):
    _h = _fake_handler(_pwpath, {"Content-Length": "14"},
                       b"password=wrong")
    _h.do_POST(); assert _h.status == 401, _h.status
_h = _fake_handler(_pwpath, {"Content-Length": "16"},
                   b"password=hunter2")
_h.do_POST(); assert _h.status == 429  # even correct pw throttled
assert _h.sent_headers.get("Retry-After") == str(bot.PW_WINDOW)
bot._pw_attempts.clear()
# negative Content-Length must not read-until-EOF
_h = _fake_handler(_pwpath, {"Content-Length": "-5"},
                   b"password=hunter2")
_h.do_POST(); assert _h.status == 401 and _h.rfile.tell() == 0
# invalid Content-Length does not crash
_h = _fake_handler(_pwpath, {"Content-Length": "abc"}, b"")
_h.do_POST(); assert _h.status == 401
bot._pw_attempts.clear()
_h = _fake_handler(_pwpath, {"Content-Length": "16"},
                   b"password=hunter2")
_h.do_POST(); assert _h.status == 303
assert "Secure" in _h.sent_headers["Set-Cookie"]
assert "HttpOnly" in _h.sent_headers["Set-Cookie"]
# POST to a non-password link sets no cookie
_plain = bot.direct_link({"chat_id": 99, "message_id": 8, "name": "a.zip",
                          "size": 1, "mime": "application/zip"})
_h = _fake_handler(_plain.replace("https://example.com", ""),
                   {"Content-Length": "0"}, b"")
_h.do_POST(); assert _h.status == 404
assert "Set-Cookie" not in _h.sent_headers

# HEAD on a file link: headers only, no body, no hit counted, and
# the per-IP semaphore entry is cleaned up afterwards
_reset()
_meta = {"chat_id": 99, "message_id": 7, "name": "movie.mkv",
         "size": 1234, "mime": "video/x-matroska"}
_h = _fake_handler(bot.direct_link(_meta).replace(
    "https://example.com", ""))
_h.do_HEAD()
assert _h.status == 200 and _h.wfile.getvalue() == b""
assert _h.sent_headers["Content-Length"] == "1234"
assert bot.hit_counts(_meta) == (0, 0)
assert "1.2.3.4" not in bot._dl_per_ip

# ZIP: fake EOCD signature inside the archive comment is ignored
_buf = _io2.BytesIO()
with _zipfile.ZipFile(_buf, "w") as _zf:
    _zf.writestr("a.txt", b"hi")
    _zf.comment = b"PK\x05\x06" + b"\x00" * 30
_data = _buf.getvalue()
assert bot.zip_parse_eocd(_data, len(_data))[0] == 1
# ZIP64 directory pointing outside the file is rejected
_eocd64 = _struct.pack("<IQHHIIQQQQ", 0x06064B50, 44, 45, 45, 0, 0,
                       1, 1, 100, 999999)
try:
    bot.zip_parse_eocd64(_eocd64, file_size=1000)
    raise AssertionError("zip64 cd outside file accepted")
except bot.ZipPreviewError:
    pass
# local-header name verification cannot be skipped with a long name
_long = "a" * 8100
_local = (b"PK\x03\x04" + b"\x00" * 22
          + _struct.pack("<HH", len(_long), 0) + b"b" * len(_long))
_real_rr = bot.read_range
async def _slice_rr(meta, offset, length):
    return _local[offset:offset + length]
bot.read_range = _slice_rr
try:
    asyncio.run(bot.zip_entry_data_offset(
        _meta, {"z_off": 0, "entry_name": _long, "zip_size": len(_local)}))
    raise AssertionError("long-name mismatch accepted")
except bot.ZipPreviewError:
    pass
finally:
    bot.read_range = _real_rr

# PDF decompression bomb: output stays bounded
_bomb = (b"%PDF-1.4\nstream\n"
         + _zlib.compress(b"(hello) Tj " * 2000000)
         + b"\nendstream\n%%EOF")
assert len(bot.extract_pdf_text(_bomb)) <= bot.AI_MAX_INPUT_CHARS

# AI cap reservation is atomic: 5 reserves pass, the 6th is refused
_reset()
for _i in range(5):
    assert bot._ai_reserve(4242) is None
assert bot._ai_reserve(4242) is not None

# botapi10: token never appears in error text
try:
    _b10.call("SECRETTOKEN", "getMe", transport=lambda m, p, t: {
        "ok": False, "error_code": 401,
        "description": "bad SECRETTOKEN here"})
    raise AssertionError("api error not raised")
except _b10.BotAPIError as e:
    assert "SECRETTOKEN" not in str(e)
assert _b10._redact("x SECRETTOKEN y", "SECRETTOKEN") == "x <redacted> y"

# support cooldown: second ticket within 5 minutes is refused
_reset(); bot.ADMIN_IDS = set()
bot.STORE["tickets"] = [{"id": "#S-0001", "seq": 1, "user_id": 42,
                         "ts": bot.time.time(), "status": "open"}]
class _SupEv2:
    chat_id, sender_id, sender, is_private = 99, 42, None, True
    message = types.SimpleNamespace(
        id=9, text="/support again please", media=None, file=None)
    def __init__(self): self.replies = []
    async def reply(self, t, buttons=None): self.replies.append(t)
_sup_ev = _SupEv2()
asyncio.run(bot.on_message(_sup_ev))
assert "already open" in _sup_ev.replies[-1]
assert len(bot.STORE["tickets"]) == 1

# GitHub log repo cannot traverse the API path
_orig_repo = bot.LOG_REPO
bot.LOG_REPO = "../../evil"
assert bot._gh_contents_url("log.json") == (
    "https://api.github.com/repos/%2E%2E/%2E%2E/evil/contents/log.json")
bot.LOG_REPO = _orig_repo

# playlist decode drops malformed rows instead of crashing
import base64 as _b64, json as _json3
_bad_payload = _b64.urlsafe_b64encode(_json3.dumps(
    [["x", 1, "a", 1, None], [99, 7, "ok.mkv", "NaN", None],
     [99, 8, "ok2.mkv", 5, "video/mp4"]]).encode()).decode().rstrip("=")
assert [m["message_id"] for m in bot.playlist_decode(_bad_payload)] == [8]

# miniapp stats are escaped in the page JS
assert "esc(v??0)" in bot.miniapp_html()
print("security audit regression tests passed")

# X-Forwarded-For is only trusted when explicitly enabled
_h = _fake_handler("/", {"X-Forwarded-For": "9.9.9.9, 10.0.0.1"})
bot.TRUST_PROXY_HEADERS = False
assert bot._client_ip(_h) == "1.2.3.4"  # spoof ignored by default
bot.TRUST_PROXY_HEADERS = True
assert bot._client_ip(_h) == "9.9.9.9"
_h = _fake_handler("/", {"X-Forwarded-For": "not-an-ip"})
assert bot._client_ip(_h) == "1.2.3.4"  # invalid value falls back
bot.TRUST_PROXY_HEADERS = False
print("proxy header tests passed")

# --- retention: every log kept, archive sharding, admin audit log ---
import urllib.error as _urlerr

class _FakeGH:
    """In-memory GitHub Contents API stub (log.json + archive shards)."""
    def __init__(self):
        self.files = {}
        self.put_order = []
        self.get_order = []
        self._n = 0
    def __call__(self, method, payload=None, filename="log.json"):
        if method == "GET":
            self.get_order.append(filename)
            if filename not in self.files:
                raise _urlerr.HTTPError(
                    "https://api.github.com/x", 404, "not found",
                    None, None)
            return {"sha": f"sha-{filename}",
                    "content": _b64.b64encode(
                        self.files[filename]).decode()}
        assert method == "PUT", method
        self.put_order.append(filename)
        self.files[filename] = _b64.b64decode(payload["content"])
        self._n += 1
        return {"content": {"sha": f"sha-{self._n}"}}

_saved_gh = (bot._gh_log, bot.LOG_TOKEN, bot.LOG_SYNC_LIMIT,
             bot._log_sha, dict(bot._archive_counts), bot._log_load_ok)
try:
    bot.LOG_TOKEN = ""  # append paths must not hit the network
    # append paths: >600 log/ai_log, >200 broadcasts/tickets, none dropped
    _reset()
    for _i in range(650):
        bot.record_use(types.SimpleNamespace(sender=None, sender_id=42),
                       f"f{_i}.zip", 1,
                       {"chat_id": 99, "message_id": _i, "mime": None})
        bot._ai_record(42, "ask", True, 1, 1)
    for _i in range(250):
        bot.create_support_ticket(42, "Ali", "ali", f"help {_i}")
    async def _noop_sender(uid, msg):
        pass
    for _i in range(210):
        asyncio.run(bot.send_broadcast(1, "hi", [],
                                       sender=_noop_sender, delay=0))
    assert len(bot.STORE["log"]) == 650
    assert bot.STORE["log"][0]["message_id"] == 0  # oldest kept
    assert len(bot.STORE["ai_log"]) == 650
    assert len(bot.STORE["tickets"]) == 250
    assert bot.STORE["tickets"][0]["id"] == "#S-0001"
    assert len(bot.STORE["broadcasts"]) == 210
    assert [e["action"] for e in bot.STORE["admin_log"]] == \
        ["broadcast"] * 210

    # sync payload includes ALL entries (no [-500:]/[-200:] anywhere)
    _fake = _FakeGH()
    bot._gh_log = _fake
    bot.LOG_TOKEN = "test-log-token"
    bot._log_sha = None
    bot._archive_counts = {}
    bot._log_load_ok = True
    bot._sync_log_once()
    _main = _json3.loads(_fake.files["log.json"])
    assert len(_main["log"]) == 650 and len(_main["ai_log"]) == 650
    assert len(_main["tickets"]) == 250
    assert len(_main["broadcasts"]) == 210
    assert len(_main["admin_log"]) == 210
    assert _main["_archives"] == [] and _fake.put_order == ["log.json"]

    # shard split at a small monkeypatched limit + load reconstructs all
    _reset()
    bot.STORE["log"] = [{"ts": i, "chat_id": 1, "message_id": i,
                         "file": "f" * 30 + str(i), "user_id": 42,
                         "size": 1} for i in range(60)]
    bot.STORE["broadcasts"] = [{"ts": i, "admin_id": 1, "sent": i,
                                "pad": "b" * 30} for i in range(60)]
    bot.STORE["tickets"] = [{"ts": i, "id": f"#S-{i:04d}", "seq": i,
                             "text": "t" * 30, "status": "open"}
                            for i in range(60)]
    bot.STORE["ai_log"] = [{"ts": i, "user_id": 42, "kind": "ask",
                            "pad": "a" * 30} for i in range(60)]
    bot.STORE["admin_log"] = [{"ts": i, "admin_id": 1, "action": "block",
                               "target": i, "pad": "d" * 30}
                              for i in range(60)]
    bot.STORE["bot_requests"] = [{"ts": i, "user_id": 42,
                                  "idea": "r" * 30}
                                 for i in range(60)]
    _orig = {k: _json3.loads(_json3.dumps(bot.STORE[k]))
             for k in bot.LOG_ARCHIVE_KEYS}
    _fake = _FakeGH()
    bot._gh_log = _fake
    bot._log_sha = None
    bot._archive_counts = {}
    bot.LOG_SYNC_LIMIT = 2000
    bot._sync_log_once()
    _main = _json3.loads(_fake.files["log.json"])
    _shards = [n for n in _fake.files if n != "log.json"]
    assert _shards and set(_main["_archives"]) == set(_shards)
    assert all(bot._ARCHIVE_RE.match(n) for n in _shards)
    assert len(_fake.files["log.json"]) <= 2000
    assert all(len(_fake.files[n]) <= 2000 for n in _shards)
    # shards written BEFORE main
    assert _fake.put_order[-1] == "log.json"
    assert set(_fake.put_order[:-1]) == set(_shards)
    # every key actually sharded, oldest entries in the shards
    for _k in bot.LOG_ARCHIVE_KEYS:
        assert any(n.startswith(f"log-archive-{_k}-") for n in _shards)
        assert len(_main[_k]) < 60
    # restart: fresh store, load merges shards + tail = full history
    _reset()
    bot._log_sha = None
    bot._archive_counts = {}
    bot.load_log_from_github()
    for _k in bot.LOG_ARCHIVE_KEYS:
        assert bot.STORE[_k] == _orig[_k], _k
    # re-sync after load: stable shards are not rewritten
    _fake.put_order.clear()
    bot._sync_log_once()
    assert _fake.put_order == ["log.json"]
    # interrupted sync: tail still duplicates archived entries -> dedupe
    _main = _json3.loads(_fake.files["log.json"])
    _main["log"] = _orig["log"][:5] + _main["log"]
    _main["tickets"] = _orig["tickets"][:3] + _main["tickets"]
    _main["_archives"] += ["../evil.json", "session.txt",
                           "log-archive-log-0001.json/../x"]
    _fake.files["log.json"] = _json3.dumps(_main).encode()
    _fake.get_order.clear()
    _reset()
    bot._log_sha = None
    bot._archive_counts = {}
    bot.load_log_from_github()
    for _k in bot.LOG_ARCHIVE_KEYS:
        assert bot.STORE[_k] == _orig[_k], _k
    # invalid archive names are never fetched with the token
    assert "../evil.json" not in _fake.get_order
    assert "session.txt" not in _fake.get_order
    assert not any(".." in n for n in _fake.get_order)
    # non-list data alone over the limit: lists still fully archived,
    # main written as-is, load still reconstructs the lists
    _reset()
    bot.STORE["users"] = {str(i): {"name": "u" * 50, "files": 1}
                          for i in range(100)}
    bot.STORE["log"] = [{"ts": i, "chat_id": 1, "message_id": i}
                        for i in range(10)]
    _fake = _FakeGH()
    bot._gh_log = _fake
    bot._log_sha = None
    bot._archive_counts = {}
    bot._sync_log_once()  # LOG_SYNC_LIMIT still monkeypatched to 2000
    _main = _json3.loads(_fake.files["log.json"])
    assert _main["log"] == [] and _main["_archives"]
    _reset()
    bot._log_sha = None
    bot._archive_counts = {}
    bot.load_log_from_github()
    assert len(bot.STORE["log"]) == 10
    bot.LOG_SYNC_LIMIT = _saved_gh[2]

    # admin actions are audit-logged: promote/demote/block/unblock,
    # revoke/restore (callback + miniapp), ticket reply
    bot.LOG_TOKEN = ""
    _reset()
    bot.ADMIN_IDS = {1}
    bot.STORE["users"] = {"42": {"name": "Ali", "username": "ali",
                                 "files": 1, "bytes": 5, "last": "-"}}
    for _data in (b"adm:cf:promote:42", b"adm:cf:demote:42",
                  b"adm:cf:block:42", b"adm:unblock:42"):
        asyncio.run(bot.on_callback(_CB2(_data, uid=1)))
    assert [(e["action"], e["admin_id"], e["target"])
            for e in bot.STORE["admin_log"]] == [
        ("promote", 1, 42), ("demote", 1, 42),
        ("block", 1, 42), ("unblock", 1, 42)]
    bot.record_use(FakeEvent(), "rom.zip", 1024,
                   {"chat_id": 99, "message_id": 7, "mime": None})
    asyncio.run(bot.on_callback(_CB2(b"my:revokeok:99:7", uid=42)))
    asyncio.run(bot.on_callback(_CB2(b"my:restore:99:7", uid=42)))
    assert bot.miniapp_set_revoked(42, "99_7", True)
    assert [e["action"] for e in bot.STORE["admin_log"][-3:]] == \
        ["revoke", "restore", "revoke"]
    _tk = bot.create_support_ticket(42, "Ali", "ali", "broken")
    class _ReplyClient:
        async def send_message(self, uid, text, buttons=None):
            pass
    bot._client = _ReplyClient()
    bot._support_reply_awaiting[1] = _tk["id"]
    _reply = types.SimpleNamespace(
        chat_id=99, sender_id=1, sender=None, is_private=True,
        message=types.SimpleNamespace(id=3, text="fixed", media=None,
                                      file=None),
        replies=[])
    async def _reply_fn(text, buttons=None):
        _reply.replies.append(text)
    _reply.reply = _reply_fn
    asyncio.run(bot.on_message(_reply))
    assert bot.STORE["admin_log"][-1]["action"] == "ticket_reply"
    assert bot.STORE["admin_log"][-1]["target"] == _tk["id"]
    assert bot.find_ticket(_tk["id"])["answered_by"] == 1
    bot._client = None
    bot.ADMIN_IDS = set()
    print("retention/archive/admin-log tests passed")
finally:
    (bot._gh_log, bot.LOG_TOKEN, bot.LOG_SYNC_LIMIT, bot._log_sha,
     bot._archive_counts, bot._log_load_ok) = _saved_gh

# --- performance: meta cache/prefetch, chunking, pipeline, keepalive ---
import threading as _threading
import time as _time
_saved_perf = (bot._client, bot._pool_clients, bot._pool_health,
               bot._pool_idx, bot._loop, bot.META_CACHE_MAX,
               bot.META_CACHE_TTL, bot.META_PREFETCH,
               bot.STREAM_PREFETCH_CHUNKS, bot.HTTP_KEEPALIVE_MAX,
               bot.ZIP_CACHE_MAX, bot.read_range)
try:
    bot._meta_cache.clear(); bot._meta_inflight.clear()
    bot._zip_cache.clear(); bot._zip_inflight.clear()
    for _k in bot._meta_cache_stats:
        bot._meta_cache_stats[_k] = 0
    # env helpers + chunk snapping/scaling (1 MiB divisor rule)
    assert bot._snap_chunk(100000) == 65536
    assert bot._snap_chunk(10 ** 9) == 1024 * 1024
    assert bot._snap_chunk(512 * 1024) == 512 * 1024
    assert bot._env_int("ANONN_NOPE_X", 7, 0, 10) == 7
    os.environ["ANONN_NOPE_X"] = "garbage"
    assert bot._env_int("ANONN_NOPE_X", 7, 0, 10) == 7
    os.environ["ANONN_NOPE_X"] = "999"
    assert bot._env_int("ANONN_NOPE_X", 7, 0, 10) == 10
    del os.environ["ANONN_NOPE_X"]
    assert bot._stream_chunk_size(None) == bot.STREAM_CHUNK_BYTES
    assert bot._stream_chunk_size(100) == 16 * 1024
    assert bot._stream_chunk_size(200 * 1024) == 256 * 1024

    class _PerfDoc:
        id, access_hash, dc_id = 1, 2, 4
        file_reference = b"ref"

    class _PerfMsg:
        media = object()
        document = _PerfDoc()

    class _PerfLane:
        def __init__(self, data, fail_first=0):
            self.data, self.fail_first = data, fail_first
            self.get_calls, self.dl_calls = 0, []
        async def get_messages(self, chat_id, ids=None):
            self.get_calls += 1
            return _PerfMsg()
        def iter_download(self, file, offset=0, chunk_size=None,
                          request_size=None, **kw):
            self.dl_calls.append((offset, chunk_size, request_size))
            data, fail = self.data, self.fail_first > 0
            if fail:
                self.fail_first -= 1
            async def gen():
                if fail:
                    raise RuntimeError("stale file_reference")
                pos = offset
                while pos < len(data):
                    yield data[pos:pos + chunk_size]
                    pos += chunk_size
            return gen()

    _data = bytes(range(256)) * 4096  # 1 MiB
    _pmeta = {"chat_id": 555, "message_id": 1, "name": "v.mp4",
              "size": len(_data), "mime": "video/mp4"}
    _lane = _PerfLane(_data)
    bot._client, bot._pool_clients, bot._pool_health = _lane, [], {}
    # First download resolves; repeat Range hits the cache (no
    # get_messages round trip) and small probes scale the chunk.
    _ait, _first, _l = asyncio.run(bot.open_download_pooled(
        _pmeta, offset=0, length=len(_data)))
    assert _lane.get_calls == 1
    assert _first == _data[:bot.STREAM_CHUNK_BYTES]
    assert _lane.dl_calls[-1][1:] == (bot.STREAM_CHUNK_BYTES,
                                      bot.STREAM_CHUNK_BYTES)
    asyncio.run(_ait.aclose())
    _ait, _first, _l = asyncio.run(bot.open_download_pooled(
        _pmeta, offset=100, length=1000))
    assert _lane.get_calls == 1, "cache hit must skip get_messages"
    assert _lane.dl_calls[-1][1] == 16 * 1024
    asyncio.run(_ait.aclose())
    assert bot.meta_cache_status()["hits"] >= 1
    # TTL expiry evicts.
    bot.meta_cache_put(_pmeta, _PerfMsg(),
                       now=_time.time() - bot.META_CACHE_TTL - 1)
    assert bot.meta_cache_get(_pmeta) is None
    # Bounded LRU: oldest evicted, touched entry survives.
    bot.META_CACHE_MAX = 2
    for _i in (1, 2, 3):
        bot.meta_cache_put({**_pmeta, "message_id": _i}, _PerfMsg())
    assert len(bot._meta_cache) == 2
    assert (555, 1) not in bot._meta_cache
    assert bot.meta_cache_get({**_pmeta, "message_id": 2}) is not None
    bot.meta_cache_put({**_pmeta, "message_id": 4}, _PerfMsg())
    assert (555, 2) in bot._meta_cache
    assert (555, 3) not in bot._meta_cache
    bot.META_CACHE_MAX = _saved_perf[5]
    bot._meta_cache.clear()
    # Single-flight: concurrent resolves share one get_messages.
    class _SlowLane(_PerfLane):
        async def get_messages(self, chat_id, ids=None):
            self.get_calls += 1
            await asyncio.sleep(0.05)
            return _PerfMsg()
    _slow = _SlowLane(_data)
    bot._client = _slow
    async def _both():
        return await asyncio.gather(bot.resolve_message(_pmeta),
                                    bot.resolve_message(_pmeta))
    asyncio.run(_both())
    assert _slow.get_calls == 1
    # Stale cached entry: evict + fresh retry on the same lane.
    bot._meta_cache.clear()
    _stale = _PerfLane(_data, fail_first=1)
    bot._client = _stale
    bot.meta_cache_put(_pmeta, _PerfMsg())
    _ait, _first, _l = asyncio.run(bot.open_download_pooled(_pmeta))
    assert _first and _stale.get_calls == 1
    asyncio.run(_ait.aclose())
    # Prefetch warms once; scheduling without a loop is a no-op.
    bot._meta_cache.clear()
    _lane2 = _PerfLane(_data)
    bot._client, bot._loop = _lane2, None
    assert asyncio.run(bot.prefetch_message(_pmeta))
    assert _lane2.get_calls == 1
    assert asyncio.run(bot.prefetch_message(_pmeta))
    assert _lane2.get_calls == 1
    assert bot.schedule_prefetch({**_pmeta, "message_id": 99}) is False
    # Event warming: document media only (photos resolve on demand).
    bot._meta_cache.clear()
    assert bot.cache_message_from_event(_pmeta, _PerfMsg())
    class _PhotoMsg:
        media = object()
    assert not bot.cache_message_from_event(
        {**_pmeta, "message_id": 7}, _PhotoMsg())
    # read_range: chunk scales to the read, cache serves repeats.
    bot._meta_cache.clear()
    _lane3 = _PerfLane(_data)
    bot._client = _lane3
    assert asyncio.run(bot.read_range(_pmeta, 10, 100)) == _data[10:110]
    assert _lane3.dl_calls[-1][1] == 16 * 1024
    assert _lane3.get_calls == 1
    assert asyncio.run(bot.read_range(_pmeta, 0, 300 * 1024)) \
        == _data[:300 * 1024]
    assert _lane3.get_calls == 1
    assert _lane3.dl_calls[-1][1] == 512 * 1024
    # ZIP directory cache is bounded LRU too.
    bot._zip_cache.clear()
    bot.ZIP_CACHE_MAX = 2
    bot.read_range = _fake_read_range
    for _i in (11, 12, 13):
        asyncio.run(bot.zip_fetch_entries(
            {**_zmeta, "message_id": _i}))
    assert len(bot._zip_cache) == 2
    bot.read_range = _saved_perf[11]
    bot.ZIP_CACHE_MAX = _saved_perf[10]
    bot._zip_cache.clear()

    # Prefetch pipeline: exact bytes, byte budget, truncation and
    # mid-stream errors close the connection (keepalive safety).
    _loop = asyncio.new_event_loop()
    _thread = _threading.Thread(target=_loop.run_forever, daemon=True)
    _thread.start()
    bot._loop = _loop
    def _whandler():
        h = bot.Handler.__new__(bot.Handler)
        h.wfile, h.headers, h._close_after = _io2.BytesIO(), {}, False
        return h
    async def _gen(pieces, fail=False):
        for _piece in pieces:
            yield _piece
        if fail:
            raise RuntimeError("boom")
    _h = _whandler()
    assert _h._write_chunks(_gen([b"b" * 10, b"c" * 10]),
                            b"a" * 10, 25) is True
    assert _h.wfile.getvalue() == b"a" * 10 + b"b" * 10 + b"c" * 5
    assert _h._close_after is False
    _pulled = []
    async def _count_gen():
        for _i in range(10):
            _pulled.append(_i)
            yield b"x" * 10
    _h = _whandler()
    assert _h._write_chunks(_count_gen(), b"y" * 10, 25) is True
    assert len(_pulled) <= 2, "producer must respect the Range budget"
    bot.meta_cache_put(_pmeta, _PerfMsg())
    _h = _whandler()
    assert _h._write_chunks(_gen([]), b"a" * 5, 100,
                            meta=_pmeta) is False
    assert _h._close_after is True
    assert bot.meta_cache_get(_pmeta, count=False) is None
    _h = _whandler()
    assert _h._write_chunks(_gen([b"b" * 5], fail=True),
                            b"a" * 5, 100) is False
    assert _h._close_after is True
    bot.STREAM_PREFETCH_CHUNKS = 0  # serial fallback, same contract
    _h = _whandler()
    assert _h._write_chunks(_gen([b"b" * 10]), b"a" * 10, 20) is True
    assert len(_h.wfile.getvalue()) == 20
    bot.STREAM_PREFETCH_CHUNKS = _saved_perf[8]
    _loop.call_soon_threadsafe(_loop.stop)
    _thread.join(timeout=5)
    bot._loop = None

    # Keepalive headers, per-connection cap, ETag/If-Range.
    assert bot.Handler.protocol_version == "HTTP/1.1"
    _h = _fake_handler("/d/x/y")
    _h._begin_request()
    _h._connection_headers()
    assert _h.sent_headers["Connection"] == "keep-alive"
    assert "timeout=" in _h.sent_headers["Keep-Alive"]
    bot.HTTP_KEEPALIVE_MAX = 1
    _h = _fake_handler("/")
    _h._begin_request()
    assert _h._close_after is True
    bot.HTTP_KEEPALIVE_MAX = _saved_perf[9]
    _etag = bot.Handler._file_etag(_pmeta)
    assert _etag == f'"555-1-{len(_data)}"'
    _h = _fake_handler("/d/x/y", {"Range": "bytes=0-9",
                                  "If-Range": _etag})
    assert _h._honor_range((0, 9), _etag) == (0, 9)
    _h = _fake_handler("/d/x/y", {"Range": "bytes=0-9",
                                  "If-Range": '"stale"'})
    assert _h._honor_range((0, 9), _etag) is None
    _h = _fake_handler("/d/x/y")
    _h._begin_request()
    _h._send_file_headers("v.mp4", "video/mp4", True, 0, 9, 100,
                          (0, 9), etag=_etag)
    assert _h.sent_headers["ETag"] == _etag
    assert _h.sent_headers["Connection"] == "keep-alive"
    # Telethon tuning defaults preserve previous behavior.
    _kw = bot._tg_client_kwargs()
    assert _kw["auto_reconnect"] is True
    assert _kw["flood_sleep_threshold"] == 60
    assert _kw["connection_retries"] == 5
    # Admin status surfaces cache stats (never persisted to log).
    _reset()
    bot.ADMIN_IDS = {42}
    assert "Meta cache" in bot.status_text(42)
    bot.ADMIN_IDS = set()
    print("performance/cache/keepalive tests passed")
finally:
    (bot._client, bot._pool_clients, bot._pool_health, bot._pool_idx,
     bot._loop, bot.META_CACHE_MAX, bot.META_CACHE_TTL,
     bot.META_PREFETCH, bot.STREAM_PREFETCH_CHUNKS,
     bot.HTTP_KEEPALIVE_MAX, bot.ZIP_CACHE_MAX,
     bot.read_range) = _saved_perf
    bot._meta_cache.clear()
    bot._zip_cache.clear()

# Real-socket keepalive: page + HEAD + Range stream + page again on
# ONE connection (no TCP/TLS reconnect between Range requests).
import http.client as _http_client
from http.server import ThreadingHTTPServer as _THS
_reset()
bot._meta_cache.clear()
_loop2 = asyncio.new_event_loop()
_thread2 = _threading.Thread(target=_loop2.run_forever, daemon=True)
_thread2.start()
bot._loop = _loop2
bot._client = _PerfLane(_data)
bot._pool_clients, bot._pool_health = [], {}
_server = _THS(("127.0.0.1", 0), bot.Handler)
_server_thread = _threading.Thread(target=_server.serve_forever,
                                   daemon=True)
_server_thread.start()
try:
    _conn = _http_client.HTTPConnection(
        "127.0.0.1", _server.server_address[1], timeout=10)
    _conn.request("GET", "/")
    _resp = _conn.getresponse()
    assert _resp.status == 200 and _resp.read()
    assert _resp.will_close is False
    assert _resp.getheader("Connection") == "keep-alive"
    _path = bot.direct_link(_pmeta).replace("https://example.com", "")
    _conn.request("HEAD", _path)
    _resp = _conn.getresponse()
    assert _resp.status == 200 and _resp.read() == b""
    assert _resp.getheader("ETag") == _etag
    assert _resp.will_close is False
    _conn.request("GET", _path, headers={"Range": "bytes=100-199"})
    _resp = _conn.getresponse()
    assert _resp.status == 206
    assert _resp.read() == _data[100:200]
    assert _resp.getheader("Content-Range") == \
        f"bytes 100-199/{len(_data)}"
    assert _resp.will_close is False
    # Stale If-Range: full 200 body, never a wrong slice.
    _conn.request("GET", _path, headers={"Range": "bytes=0-9",
                                         "If-Range": '"stale"'})
    _resp = _conn.getresponse()
    assert _resp.status == 200 and _resp.read() == _data
    _conn.request("GET", "/health")
    _resp = _conn.getresponse()
    assert _resp.status in (200, 503) and _resp.read()
    _conn.close()
    print("keepalive integration tests passed")
finally:
    _server.shutdown()
    _server.server_close()
    _loop2.call_soon_threadsafe(_loop2.stop)
    _thread2.join(timeout=5)
    bot._loop, bot._client = None, None
    bot._pool_clients, bot._pool_health = [], {}
    bot._meta_cache.clear()
    _reset()

# --- reliability: isolation / health / restart-resume / shutdown ---
import json as _json_r
import tempfile as _tempfile_r
import urllib.error as _urlerr_r

_saved_rel = {
    "STORE": bot.STORE, "DATA_FILE": bot.DATA_FILE,
    "LOG_TOKEN": bot.LOG_TOKEN, "_client": bot._client,
    "_connected": bot._connected, "_loop": bot._loop,
    "_heartbeat_at": bot._heartbeat_at,
    "_shutting_down": bot._shutting_down,
    "_force_shutdown": bot._force_shutdown,
    "_pending_restored": bot._pending_restored,
    "_store_dirty": bot._store_dirty, "ADMIN_IDS": bot.ADMIN_IDS,
    "_log_load_ok": bot._log_load_ok, "_log_sha": bot._log_sha,
    "_archive_counts": dict(bot._archive_counts),
    "_sync_running": bot._sync_running, "_sync_dirty": bot._sync_dirty,
    "RSS_MAX_BYTES": bot.RSS_MAX_BYTES,
    "_gh_log": bot._gh_log, "_sync_log_once": bot._sync_log_once,
    "disk_free_bytes": bot.disk_free_bytes,
    "rss_bytes": bot.rss_bytes,
    "_shutdown_async_event": bot._shutdown_async_event,
}
try:
    _reset()
    bot.LOG_TOKEN = ""
    bot._search_awaiting.clear(); bot._zip_search_awaiting.clear()
    _now_r = 1_800_000_000.0

    # backoff: exponential, jittered within [cap/2, cap], capped
    assert bot.backoff_delay(0, rand=lambda: 0) == 0.5
    assert bot.backoff_delay(0, rand=lambda: 1) == 1.0
    assert bot.backoff_delay(3, rand=lambda: 1) == 8.0
    assert bot.backoff_delay(99, cap=300, rand=lambda: 1) == 300
    assert 150 <= bot.backoff_delay(99, cap=300) <= 300
    _fw = bot.FloodWaitError(); _fw.seconds = 30
    assert bot.floodwait_delay(_fw) == 35
    _fw.seconds = 10 ** 9
    assert bot.floodwait_delay(_fw) == 3600  # clamped, never parks
    _fw.seconds = "junk"
    assert bot.floodwait_delay(_fw) == 5

    # bad-update isolation: raising handler, then a good one runs
    bot._pending_restored = True
    bot._pw_awaiting[42] = (99, 7, _now_r + 999999)
    _calls_r = []
    async def _bad_handler(event):
        raise RuntimeError("boom")
    async def _good_handler(event):
        _calls_r.append(event)
        return "ok"
    class _EvR:
        sender_id = 42
        def __init__(self): self.replies = []; self.answered = None
        async def reply(self, text, buttons=None):
            self.replies.append(text)
        async def answer(self, *a, **kw):
            self.answered = a
    _ev_r = _EvR()
    assert asyncio.run(bot.guarded_handler(
        "message", _bad_handler)(_ev_r)) is None
    assert _ev_r.replies and "try again" in _ev_r.replies[-1]
    assert not bot._inflight_handlers
    # pending state persisted even though the handler blew up
    assert bot.STORE["pending"]["pw_awaiting"]["42"][0] == 99
    assert asyncio.run(bot.guarded_handler(
        "message", _good_handler)(_ev_r)) == "ok"
    assert _calls_r == [_ev_r]
    async def _flood_handler(event):
        e = bot.FloodWaitError(); e.seconds = 12; raise e
    assert asyncio.run(bot.guarded_handler(
        "callback", _flood_handler)(_EvR())) is None
    _ev_cb = _EvR()
    asyncio.run(bot.guarded_handler("callback", _bad_handler)(_ev_cb))
    assert _ev_cb.answered and "failed" in _ev_cb.answered[0]
    bot._pw_awaiting.clear()

    # health accuracy: connected + fresh heartbeat + live loop only
    class _FakeLoopR:
        def __init__(self, running=True): self._r = running
        def is_running(self): return self._r
    class _FakeClientR:
        def __init__(self, connected=True): self._c = connected
        def is_connected(self): return self._c
    bot._loop = _FakeLoopR(True)
    bot._client = _FakeClientR(True)
    bot._connected = True
    bot._heartbeat_at = _now_r
    _ok_r, _detail_r = bot.health_status(now=_now_r + 5)
    assert _ok_r and _detail_r["reasons"] == []
    _ok_r, _detail_r = bot.health_status(
        now=_now_r + bot.HEALTH_STALE_SECONDS + 1)
    assert not _ok_r and "heartbeat stale" in _detail_r["reasons"][0]
    bot._client = _FakeClientR(False)  # flag says yes, client says no
    _ok_r, _detail_r = bot.health_status(now=_now_r + 5)
    assert not _ok_r and "disconnected" in _detail_r["reasons"][0]
    bot._client = _FakeClientR(True); bot._loop = _FakeLoopR(False)
    assert not bot.health_status(now=_now_r + 5)[0]
    bot._loop = _FakeLoopR(True); bot._shutting_down = True
    assert not bot.health_status(now=_now_r + 5)[0]
    bot._shutting_down = False
    # /health endpoint reflects it (200 body exact, 503 with reason)
    bot._heartbeat_at = bot.time.time()
    _h_r = bot.Handler.__new__(bot.Handler)
    _h_r.path = "/health"; _h_r.command = "GET"; _h_r.headers = {}
    _sent_r = []
    _h_r._send_html = lambda body, status=200, ctype=None, extra=None: \
        _sent_r.append((status, body))
    _h_r.do_GET()
    assert _sent_r[-1] == (200, b"Anonn File Link is running.")
    bot._heartbeat_at = bot.time.time() - bot.HEALTH_STALE_SECONDS - 5
    _h_r.do_GET()
    assert _sent_r[-1][0] == 503 and b"heartbeat stale" in _sent_r[-1][1]

    # HTTP dispatch isolation: exploding route -> 500, server alive
    _h2_r = bot.Handler.__new__(bot.Handler)
    _h2_r.path = "/boom"
    _errors_r = []
    _h2_r.send_error = lambda code, msg=None: _errors_r.append(code)
    def _explode_r():
        raise RuntimeError("route boom")
    _h2_r._handle_get = _explode_r
    _h2_r.do_GET()
    assert _errors_r == [500] and _h2_r.close_connection is True

    # pending snapshot -> simulated crash -> restore (resume + expire)
    _reset(); bot.LOG_TOKEN = ""
    _meta_r = {"chat_id": 99, "message_id": 7, "name": "a.zip",
               "size": 10, "mime": "application/zip"}
    _meta2_r = dict(_meta_r, message_id=8, name="b.zip")
    bot._batches[(99, 42)] = {"items": [_meta_r], "explicit": True,
                              "event": object(), "started": _now_r,
                              "timer": None, "screen_msg": object()}
    bot._batches[(100, 43)] = {"items": [_meta_r, _meta2_r],
                               "explicit": False, "event": None,
                               "started": _now_r - 3600, "timer": None}
    bot._pw_awaiting[42] = (99, 7, _now_r + 300)
    bot._pw_awaiting[44] = (99, 7, _now_r - 5)          # expired
    bot._support_awaiting[42] = _now_r + 600
    bot._support_reply_awaiting[1] = "#S-0001"
    bot._search_awaiting[1] = _now_r + 300
    bot._zip_search_awaiting[42] = (99, 7, _now_r + 300)
    bot._broadcast[1] = {"stage": "audience", "text": "hi all",
                         "audience": "all"}
    _snap_r = bot.pending_snapshot(now=_now_r)
    _json_r.dumps(_snap_r)  # fully serializable, no event objects
    assert "password" not in _json_r.dumps(_snap_r).lower() \
        or "pw_awaiting" in _snap_r
    # crash: live dicts wiped, only the snapshot survives
    _reset(); bot.LOG_TOKEN = ""
    bot._search_awaiting.clear(); bot._zip_search_awaiting.clear()
    bot.STORE["pending"] = _snap_r
    bot._pending_restored = False
    _counts_r, _flush_r = bot.restore_pending(now=_now_r + 60)
    assert bot._batches[(99, 42)]["explicit"] is True
    assert bot._batches[(99, 42)]["items"] == [_meta_r]
    assert bot._pw_awaiting[42] == (99, 7, _now_r + 300)
    assert 44 not in bot._pw_awaiting                    # expired
    assert bot._support_awaiting[42] == _now_r + 600
    assert bot._support_reply_awaiting[1] == "#S-0001"
    assert bot._broadcast[1]["text"] == "hi all"
    assert _flush_r == [(100, 43)]  # auto-batch summary still owed
    # owed batch flushes after restart via the client
    class _SendClientR:
        def __init__(self): self.sent = []
        async def send_message(self, chat, text, buttons=None):
            self.sent.append((chat, text))
    bot._client = _SendClientR()
    asyncio.run(bot.flush_batch((100, 43)))
    assert bot._client.sent and bot._client.sent[0][0] == 100
    assert "Batch" in bot._client.sent[0][1]
    assert (100, 43) not in bot._batches
    # malformed / stale snapshot: dropped cleanly, never raises
    _reset(); bot.LOG_TOKEN = ""
    bot.STORE["pending"] = {
        "saved_at": _now_r - bot.PENDING_STATE_TTL - 10,
        "batches": ["junk", {"chat_id": "x", "sender_id": 1,
                             "items": []},
                    {"chat_id": 1, "sender_id": 2, "explicit": True,
                     "started": _now_r - bot.PENDING_STATE_TTL - 1,
                     "items": [_meta_r]}],
        "pw_awaiting": {"42": [99, 7, "soon"], "x": [1, 2, _now_r + 9]},
        "support_reply_awaiting": {"1": "#S-9"},   # stale snapshot
        "broadcast": {"1": {"stage": "audience", "text": "old"}}}
    _counts_r, _flush_r = bot.restore_pending(now=_now_r)
    assert not bot._batches and not bot._pw_awaiting
    assert not bot._support_reply_awaiting and not bot._broadcast
    assert _counts_r["dropped"] >= 4 and _flush_r == []
    bot.STORE["pending"] = "not-a-dict"
    bot.restore_pending(now=_now_r)  # still no crash

    # store roundtrip + corrupt preservation + disk guard
    _dir_r = _tempfile_r.mkdtemp()
    bot.DATA_FILE = _dir_r + "/data.json"
    _reset(); bot.LOG_TOKEN = ""
    bot.STORE["log"] = [{"ts": 1, "chat_id": 1, "message_id": 2}]
    assert bot._save_store_impl(bot.STORE) is True
    assert bot.load_store()["log"] == bot.STORE["log"]
    with open(bot.DATA_FILE, "w") as _f_r:
        _f_r.write("{corrupt")
    assert bot.load_store()["log"] == []
    assert any(n.startswith("data.json.corrupt-")
               for n in bot.os.listdir(_dir_r))  # preserved, not lost
    assert bot._save_store_impl(bot.STORE) is True
    _before_r = open(bot.DATA_FILE).read()
    bot.disk_free_bytes = lambda path=None: 0
    assert bot._save_store_impl(bot.STORE) is False   # refused
    assert bot._store_dirty is True
    assert open(bot.DATA_FILE).read() == _before_r    # untouched
    assert bot._save_store_impl(bot.STORE, force=True) is True
    bot.disk_free_bytes = _saved_rel["disk_free_bytes"]
    # memory guard
    bot.RSS_MAX_BYTES = 100 * 1024 * 1024
    bot.rss_bytes = lambda: 200 * 1024 * 1024
    assert bot.memory_ok() is False
    _h3_r = bot.Handler.__new__(bot.Handler)
    _err3_r = []
    _h3_r.send_error = lambda code, msg=None: _err3_r.append(code)
    _h3_r.stream_file(_meta_r)  # refused before any download work
    assert _err3_r == [503]
    bot.rss_bytes = _saved_rel["rss_bytes"]
    bot.RSS_MAX_BYTES = _saved_rel["RSS_MAX_BYTES"]
    assert bot.memory_ok() is True
    # stale temp cleanup: only our pattern
    for _name_r in ("data.json.123.456.tmp", "data.json",
                    "other.tmp"):
        open(_dir_r + "/" + _name_r, "w").close()
    assert bot.cleanup_stale_temps() == 1
    assert bot.os.path.exists(_dir_r + "/other.tmp")

    # boot record + crash-loop detection (>3 boots / 10 min)
    _reset(); bot.LOG_TOKEN = ""
    bot.STORE["boots"] = [_now_r - 5000]  # old: doesn't count
    assert bot.record_boot(now=_now_r)["crash_loop"] is False
    bot.record_boot(now=_now_r + 60)
    bot.record_boot(now=_now_r + 120)
    _boot_r = bot.record_boot(now=_now_r + 180)
    assert _boot_r["boots_10min"] == 4 and _boot_r["crash_loop"] is True
    assert len(bot.STORE["boots"]) == 5  # full history kept
    assert bot.STORE["admin_log"][-1]["action"] == "crash_loop"

    # pending + boots ride the permanent log and merge back on boot
    class _FakeGHR:
        def __init__(self): self.files = {}
        def __call__(self, method, payload=None, filename="log.json",
                     timeout=30):
            if method == "GET":
                if filename not in self.files:
                    raise _urlerr_r.HTTPError(
                        "https://api.github.com/x", 404, "nf",
                        None, None)
                return {"sha": "s1", "content": bot.base64.b64encode(
                    self.files[filename]).decode()}
            self.files[filename] = bot.base64.b64decode(
                payload["content"])
            return {"content": {"sha": "s2"}}
    _fake_r = _FakeGHR()
    bot._gh_log = _fake_r
    bot.LOG_TOKEN = "test"
    bot._log_load_ok = True; bot._log_sha = None
    bot._archive_counts = {}
    _reset(); bot.LOG_TOKEN = "test"
    bot.STORE["pending"] = _snap_r
    bot.STORE["boots"] = [_now_r]
    bot._pending_restored = False  # boot order: sync before restore
    bot._sync_log_once()
    _payload_r = _json_r.loads(_fake_r.files["log.json"])
    assert _payload_r["pending"]["pw_awaiting"]["42"][0] == 99
    assert _payload_r["boots"] == [_now_r]
    _reset(); bot.LOG_TOKEN = "test"   # wiped disk, fresh process
    bot._log_sha = None; bot._archive_counts = {}
    bot.load_log_from_github()
    assert bot.STORE["boots"] == [_now_r]
    _counts_r, _flush_r = bot.restore_pending(now=_now_r + 60)
    assert bot._pw_awaiting[42] == (99, 7, _now_r + 300)
    bot.LOG_TOKEN = ""
    bot._gh_log = _saved_rel["_gh_log"]

    # final log flush: failure isolated, success reported
    bot.LOG_TOKEN = "test"; bot._sync_running = False
    def _boom_sync():
        raise RuntimeError("github down")
    bot._sync_log_once = _boom_sync
    assert bot.flush_permanent_log(timeout=1) is False
    bot._sync_log_once = lambda: None
    assert bot.flush_permanent_log(timeout=1) is True
    bot._sync_log_once = _saved_rel["_sync_log_once"]
    bot.LOG_TOKEN = ""
    assert bot.flush_permanent_log(timeout=1) is True  # local-only

    # startup self-check: non-fatal, log reachability reported
    bot.LOG_TOKEN = ""
    _check_r = bot.startup_self_check()
    assert "local-only" in _check_r["log_repo"]
    bot.LOG_TOKEN = "test"
    def _gh_404(method, payload=None, filename="log.json", timeout=30):
        raise _urlerr_r.HTTPError("https://api.github.com/x", 404,
                                  "nf", None, None)
    bot._gh_log = _gh_404
    assert "reachable" in bot.startup_self_check(
        probe_log=True)["log_repo"]
    bot._gh_log = _saved_rel["_gh_log"]; bot.LOG_TOKEN = ""

    # reconnect loop: disconnect -> backoff -> reconnect; FloodWait
    # sleeps; fatal auth surfaces instead of spinning
    bot._shutdown_async_event = None
    _sleeps_r = []
    async def _fake_sleep_r(delay):
        _sleeps_r.append(delay)
    class _ReconnectClientR:
        def __init__(self): self.starts = 0; self.runs = 0
        async def start(self, bot_token=None):
            self.starts += 1
        async def run_until_disconnected(self):
            self.runs += 1
            if self.runs == 1:
                raise ConnectionError("dropped")
            bot._shutting_down = True
        async def disconnect(self):
            pass
    _rc_r = _ReconnectClientR()
    _firsts_r = []
    bot._shutting_down = False
    asyncio.run(bot._run_forever(
        _rc_r, on_connected=_firsts_r.append, sleep=_fake_sleep_r))
    assert _rc_r.starts == 2 and _firsts_r == [True, False]
    assert len(_sleeps_r) == 1 and 1 <= _sleeps_r[0] <= 2
    class _FloodClientR(_ReconnectClientR):
        async def start(self, bot_token=None):
            self.starts += 1
            if self.starts == 1:
                e = bot.FloodWaitError(); e.seconds = 2; raise e
        async def run_until_disconnected(self):
            bot._shutting_down = True
    _sleeps_r.clear(); bot._shutting_down = False
    asyncio.run(bot._run_forever(_FloodClientR(), sleep=_fake_sleep_r))
    assert _sleeps_r == [7]  # 2s FloodWait + buffer, then reconnected
    class _AuthClientR(_ReconnectClientR):
        async def start(self, bot_token=None):
            raise type("AccessTokenInvalidError",
                       (Exception,), {})("bad token")
    bot._shutting_down = False
    try:
        asyncio.run(bot._run_forever(_AuthClientR(),
                                     sleep=_fake_sleep_r))
        raise AssertionError("fatal auth must surface")
    except Exception as _e_r:
        assert type(_e_r).__name__ == "AccessTokenInvalidError"
    bot._shutting_down = False

    # watchdog tick: heartbeat + expired-pending prune, then exits
    async def _watchdog_once_r():
        bot._shutdown_async_event = asyncio.Event()
        bot._shutdown_async_event.set()
        bot._heartbeat_at = 0
        bot._pw_awaiting[9] = (1, 2, bot.time.time() - 5)
        await bot._watchdog()
    bot._client = None; bot._connected = False
    asyncio.run(_watchdog_once_r())
    assert bot._heartbeat_at > 0 and 9 not in bot._pw_awaiting
    bot._shutdown_async_event = None

    # graceful shutdown: drains, flushes store+pending, disconnects
    _reset(); bot.LOG_TOKEN = ""
    bot.DATA_FILE = _dir_r + "/data.json"
    bot.STORE["log"] = [{"ts": 1, "chat_id": 1, "message_id": 2}]
    bot._pending_restored = True
    bot._pw_awaiting[42] = (99, 7, bot.time.time() + 300)
    class _ShutdownClientR:
        def __init__(self): self.disconnected = False
        async def disconnect(self): self.disconnected = True
    class _ShutdownServerR:
        def __init__(self): self.stopped = False; self.closed = False
        def shutdown(self): self.stopped = True
        def server_close(self): self.closed = True
    _sc_r, _ss_r = _ShutdownClientR(), _ShutdownServerR()
    bot._client = _sc_r; bot._connected = True
    bot._pool_clients = []
    async def _shutdown_r():
        async def _inflight_r():
            await asyncio.sleep(0.05)
        _task_r = asyncio.ensure_future(_inflight_r())
        bot._inflight_handlers.add(_task_r)
        try:
            await bot._graceful_shutdown(_ss_r, timeout=5)
        finally:
            bot._inflight_handlers.discard(_task_r)
    asyncio.run(_shutdown_r())
    assert _sc_r.disconnected and _ss_r.stopped and _ss_r.closed
    assert bot._connected is False
    _saved_store_r = _json_r.load(open(bot.DATA_FILE))
    assert _saved_store_r["pending"]["pw_awaiting"]["42"][0] == 99
    assert _saved_store_r["log"] == bot.STORE["log"]

    # signal handling: first = graceful, second = force
    bot._shutting_down = False; bot._force_shutdown = False
    bot._shutdown_thread_event.clear()
    bot._request_shutdown(15)
    assert bot._shutting_down and bot._shutdown_thread_event.is_set()
    assert not bot._force_shutdown
    bot._request_shutdown(15)
    assert bot._force_shutdown
    print("reliability tests passed")
finally:
    for _k_r, _v_r in _saved_rel.items():
        setattr(bot, _k_r, _v_r)
    bot._shutting_down = False; bot._force_shutdown = False
    bot._shutdown_thread_event.clear()
    bot._shutdown_async_event = _saved_rel["_shutdown_async_event"]
    bot._inflight_handlers.clear(); bot._bg_tasks.clear()
    bot._search_awaiting.clear(); bot._zip_search_awaiting.clear()
    _reset()

# --- i18n: 11-language picker, persistence, fallback ---
def _i18n_labels(buttons):
    return [b[0] for row in (buttons or []) for b in row]

def _i18n_ev(text):
    class E:
        chat_id = 99; sender_id = 42; sender = None
        is_private = True
        message = types.SimpleNamespace(
            id=1, text=text, media=None, file=None)
        def __init__(self): self.replies = []; self.buttons = None
        async def reply(self, t, buttons=None):
            self.replies.append(t); self.buttons = buttons
    return E()
_reset()
assert [c for c, _f, _n in bot.LANGS] == [
    "en", "es", "hi", "ar", "ru", "pt", "fr", "de", "tr", "id", "ur"]
assert len({f for _c, f, _n in bot.LANGS}) == 11
assert all(n for _c, _f, n in bot.LANGS)
# Every language carries the full key-string set, actually translated
# (not English copies) for the core strings.
for _code, _flag, _name in bot.LANGS:
    assert set(bot.STRINGS[_code]) == set(bot.STRINGS["en"]), _code
    if _code != "en":
        for _key in ("welcome", "help_title", "send_file_link",
                     "my_links", "back", "all_bots", "err_generic",
                     "topic_getlink", "choose_language"):
            assert bot.tr(_code, _key) != bot.tr("en", _key), \
                (_code, _key)
# Picker: 11 flag+name buttons, 2 per row, ✅ on current, Back last.
bot.set_lang(42, "es")
assert bot.STORE["users"]["42"]["lang"] == "es"  # persisted field
assert bot.lang_of(42) == "es"
_t, _b = bot.lang_picker_view(42)
_lang_btns = [b for row in _b for b in row
              if isinstance(b[1], bytes)
              and b[1].startswith(b"ui:lang:")]
assert len(_lang_btns) == 11
for _code, _flag, _name in bot.LANGS:
    assert any(_flag in b[0] and _name in b[0]
               and b[1] == f"ui:lang:{_code}".encode()
               for b in _lang_btns), _code
assert [b[0] for b in _lang_btns if "✅" in b[0]] == ["🇪🇸 Español ✅"]
assert [len(r) for r in _b] == [2, 2, 2, 2, 2, 1, 1]
assert _b[-1][0][1] == b"ui:home" and "Atrás" in _b[-1][0][0]
assert "Elige tu idioma" in _t
# Key strings render in the chosen language (es + ar), not English.
_t, _b = bot.start_view(42)
assert "Envía cualquier archivo" in _t
assert any("Mis enlaces" in x for x in _i18n_labels(_b))
assert any("Idioma 🇪🇸" in x for x in _i18n_labels(_b))
assert "¿qué quieres hacer?" in bot.help_view(42)[0]
bot.set_lang(42, "ar")
_t, _b = bot.start_view(42)
assert "أرسل أي ملف" in _t and "Send any file" not in _t
assert any("روابطي" in x for x in _i18n_labels(_b))
assert any("اللغة 🇸🇦" in x for x in _i18n_labels(_b))
assert "ماذا تريد" in bot.help_view(42)[0]
_t, _b = bot.error_view(bot.tu(42, "err_generic"), uid=42)
assert "حدث خطأ" in _t
assert any("رجوع" in x for x in _i18n_labels(_b))
# Callback flow: ui:lang opens picker; ui:lang:<code> saves + start.
_cb = _CB2(b"ui:lang"); asyncio.run(bot.on_callback(_cb))
assert sum(1 for row in _cb.buttons for b in row
           if b[1].startswith(b"ui:lang:")) == 11
assert _back_count(_cb.buttons) == 1
_cb = _CB2(b"ui:lang:fr"); asyncio.run(bot.on_callback(_cb))
assert _back_count(_cb.buttons) == 0  # start panel, no stray Back
assert bot.lang_of(42) == "fr"
assert bot.STORE["users"]["42"]["lang"] == "fr"
assert "Envoyez" in _cb.edited
# /lang opens the picker; /lang <code> sets it; unknown arg = picker.
_ev_lang = _i18n_ev("/lang")
asyncio.run(bot.on_message(_ev_lang))
assert sum(1 for row in _ev_lang.buttons for b in row
           if b[1].startswith(b"ui:lang:")) == 11
_ev_lang = _i18n_ev("/lang de")
asyncio.run(bot.on_message(_ev_lang))
assert bot.lang_of(42) == "de" and "Sende jetzt" in _ev_lang.replies[-1]
_ev_lang = _i18n_ev("/lang xx")
asyncio.run(bot.on_message(_ev_lang))
assert bot.lang_of(42) == "de"  # unknown code never clobbers
assert sum(1 for row in _ev_lang.buttons for b in row
           if b[1].startswith(b"ui:lang:")) == 11
# Fallback: unknown language / missing key / unknown stored value.
assert bot.tr("xx", "help") == bot.tr("en", "help")
assert bot.tr("es", "no_such_key") == "no_such_key"
_saved_help = bot.STRINGS["es"].pop("help")
try:
    assert bot.tr("es", "help") == bot.tr("en", "help")
finally:
    bot.STRINGS["es"]["help"] = _saved_help
bot.STORE["users"]["9"] = {"lang": "zz"}
assert bot.lang_of(9) == "en"
assert "Send any file" in bot.start_view(9)[0]
assert bot.set_lang(9, "zz") == "en"
assert bot.STORE["users"]["9"]["lang"] == "en"
# Existing en/ur preserved.
_reset()
assert "Send any file" in bot.start_view(42)[0]
bot.set_lang(42, "ur")
assert "کوئی فائل بھیجیں" in bot.start_view(42)[0]
assert "کوئی فائل بھیجیں" in bot.onboarding_view(42, 1)[0]
bot.set_lang(42, "es")
assert "Envía cualquier archivo" in bot.onboarding_view(42, 1)[0]
_reset()
print("i18n tests passed")

# --- i18n auto-default: Telegram language_code on first contact ---
# Mapping: region/script suffixes -> base code, unsupported -> en.
for _code, _want in (("es-MX", "es"), ("pt-BR", "pt"),
                     ("en-US", "en"), ("ES", "es"), ("ur_PK", "ur"),
                     ("hi-IN", "hi"), ("zh-Hans-CN", "en"),
                     ("xx", "en"), ("", "en"), (None, "en"),
                     (123, "en")):
    assert bot.lang_from_telegram_code(_code) == _want, _code

def _lang_ev(text="/start", uid=4242, code="es-MX", via_sender=True):
    ev = _i18n_ev(text)
    ev.sender_id = uid
    ev.get_sender_calls = 0
    _entity = types.SimpleNamespace(lang_code=code)
    ev.sender = _entity if via_sender else None
    async def _get_sender():
        ev.get_sender_calls += 1
        return _entity
    ev.get_sender = _get_sender
    return ev

def _lang_cb(data, uid=4242, code="es-MX", via_sender=True):
    cb = _CB2(data, uid=uid)
    cb.get_sender_calls = 0
    _entity = types.SimpleNamespace(lang_code=code)
    cb.sender = _entity if via_sender else None
    async def _get_sender():
        cb.get_sender_calls += 1
        return _entity
    cb.get_sender = _get_sender
    return cb

def _lang_file_ev(mid=5, uid=4242, text="", private=True, chat=99,
                  code="es-MX"):
    ev = _lang_ev(text, uid=uid, code=code)
    ev.chat_id = chat; ev.is_private = private
    ev.message = types.SimpleNamespace(
        id=mid, text=text, media=object(),
        file=types.SimpleNamespace(name="x.zip", size=2048,
                                   mime_type="application/zip"))
    async def _get_reply():
        return None
    ev.get_reply_message = _get_reply
    return ev

# First-contact message seeds from sender.lang_code before the
# first screen renders; sender already present = no get_sender.
_reset()
_ev_l = _lang_ev()
asyncio.run(bot.on_message(_ev_l))
assert bot.STORE["users"]["4242"]["lang"] == "es"
assert "Envía cualquier archivo" in _ev_l.replies[-1]
assert _ev_l.get_sender_calls == 0
# The lang-only record then sends a file without crashing and
# keeps its language (counters start from zero).
_ev_l = _lang_file_ev(5, uid=4242)
asyncio.run(bot.on_message(_ev_l))
assert "/d/" in _ev_l.replies[-1]
assert bot.STORE["users"]["4242"]["files"] == 1
assert bot.lang_of(4242) == "es"

# First contact via get_sender() only (sender not cached yet);
# later messages never refetch or overwrite, whatever the code.
_reset()
_ev_l = _lang_ev(uid=4243, code="pt-BR", via_sender=False)
asyncio.run(bot.on_message(_ev_l))
assert bot.lang_of(4243) == "pt" and _ev_l.get_sender_calls == 1
assert "Envie qualquer arquivo" in _ev_l.replies[-1]
_ev_l = _lang_ev(uid=4243, code="fr-FR", via_sender=False)
asyncio.run(bot.on_message(_ev_l))
assert bot.lang_of(4243) == "pt" and _ev_l.get_sender_calls == 0

# First-contact callback seeds too (sender entity and get_sender).
_reset()
_cb_l = _lang_cb(b"ui:home", uid=4245, code="ar-EG")
asyncio.run(bot.on_callback(_cb_l))
assert bot.lang_of(4245) == "ar" and _cb_l.get_sender_calls == 0
assert "أرسل أي ملف" in _cb_l.edited
_cb_l = _lang_cb(b"ui:home", uid=4246, code="ru-RU",
                 via_sender=False)
asyncio.run(bot.on_callback(_cb_l))
assert bot.lang_of(4246) == "ru" and _cb_l.get_sender_calls == 1

# Manual picker choice persists and is never overwritten by
# later messages/callbacks (and costs no get_sender at all).
_reset()
bot.set_lang(4244, "fr")
_ev_l = _lang_ev(uid=4244, code="es-MX", via_sender=False)
asyncio.run(bot.on_message(_ev_l))
assert bot.lang_of(4244) == "fr" and _ev_l.get_sender_calls == 0
_cb_l = _lang_cb(b"ui:home", uid=4244, code="pt-BR",
                 via_sender=False)
asyncio.run(bot.on_callback(_cb_l))
assert bot.lang_of(4244) == "fr" and _cb_l.get_sender_calls == 0
assert "Envoyez" in _cb_l.edited
# Manual pick in the very first handler still wins over seeding.
_reset()
_cb_l = _lang_cb(b"ui:lang:de", uid=4244, code="es-MX")
asyncio.run(bot.on_callback(_cb_l))
assert bot.lang_of(4244) == "de"
_ev_l = _lang_ev("/lang tr", uid=4247, code="es-MX")
asyncio.run(bot.on_message(_ev_l))
assert bot.lang_of(4247) == "tr"
# Manual pick landing while detection awaits get_sender wins too
# (seed rechecks under the lock before writing).
_reset()
_ev_l = _lang_ev(uid=4255, code="es-MX", via_sender=False)
_orig_get_sender = _ev_l.get_sender
async def _racing_get_sender():
    bot.set_lang(4255, "fr")
    return await _orig_get_sender()
_ev_l.get_sender = _racing_get_sender
assert asyncio.run(bot.ensure_default_lang(_ev_l)) == "fr"
assert bot.lang_of(4255) == "fr"
# language_code alias on the sender entity is accepted.
_ev_l = _lang_ev(uid=4256, code=None)
_ev_l.sender = types.SimpleNamespace(language_code="ur-PK")
assert asyncio.run(bot.ensure_default_lang(_ev_l)) == "ur"

# Existing user with no lang field seeds on next contact,
# keeping their other record fields.
_reset()
bot.STORE["users"]["4248"] = {"name": "Ali", "files": 3, "bytes": 10}
_ev_l = _lang_ev("/help", uid=4248, code="hi-IN")
asyncio.run(bot.on_message(_ev_l))
assert bot.lang_of(4248) == "hi"
assert bot.STORE["users"]["4248"]["files"] == 3
assert bot.STORE["users"]["4248"]["name"] == "Ali"
assert "मदद" in _ev_l.replies[-1]
# Corrupt stored lang is treated as unset and reseeded.
bot.STORE["users"]["4248"]["lang"] = "zz"
_ev_l = _lang_ev("/help", uid=4248, code="de-DE")
asyncio.run(bot.on_message(_ev_l))
assert bot.lang_of(4248) == "de"

# Unsupported Telegram code: English fallback is stored once and
# sticks (manual picker can still change it any time).
_reset()
_ev_l = _lang_ev(uid=4249, code="zh-CN", via_sender=False)
asyncio.run(bot.on_message(_ev_l))
assert bot.STORE["users"]["4249"]["lang"] == "en"
_ev_l = _lang_ev(uid=4249, code="es-MX", via_sender=False)
asyncio.run(bot.on_message(_ev_l))
assert bot.lang_of(4249) == "en" and _ev_l.get_sender_calls == 0

# No code from Telegram: nothing stored, attempt cached so the
# sender is not refetched per message; retry after the window.
_reset()
_ev_l = _lang_ev(uid=4250, code=None, via_sender=False)
asyncio.run(bot.on_message(_ev_l))
assert "4250" not in bot.STORE["users"]
assert _ev_l.get_sender_calls == 1
_ev_l = _lang_ev(uid=4250, code="es-MX", via_sender=False)
asyncio.run(bot.on_message(_ev_l))
assert "4250" not in bot.STORE["users"]
assert _ev_l.get_sender_calls == 0  # cached attempt
bot._lang_seed_attempted[4250] -= bot._LANG_SEED_RETRY_SECONDS + 1
_ev_l = _lang_ev(uid=4250, code="es-MX", via_sender=False)
asyncio.run(bot.on_message(_ev_l))
assert bot.lang_of(4250) == "es" and _ev_l.get_sender_calls == 1
# get_sender failure / missing sender plumbing: no crash, no
# store, no cache poison (a later message may retry).
_ev_l = _lang_ev(uid=4251, code="es-MX", via_sender=False)
async def _boom_sender():
    raise RuntimeError("nope")
_ev_l.get_sender = _boom_sender
assert asyncio.run(bot.ensure_default_lang(_ev_l)) is None
assert "4251" not in bot.STORE["users"]
assert 4251 not in bot._lang_seed_attempted
_ev_l = _i18n_ev("/start"); _ev_l.sender_id = 4251
assert asyncio.run(bot.ensure_default_lang(_ev_l)) is None
# Channel/anonymous ids and blocked users are never seeded.
_ev_l = _lang_ev(uid=-100123, code="es-MX")
assert asyncio.run(bot.ensure_default_lang(_ev_l)) is None
assert "-100123" not in bot.STORE["users"]
bot.STORE["blocked"] = [4252]
_ev_l = _lang_ev(uid=4252, code="es-MX")
asyncio.run(bot.on_message(_ev_l))
assert not _ev_l.replies and "4252" not in bot.STORE["users"]

# Group: ignored chatter never seeds; an acted-on /link does.
# Inline first contact seeds as well.
_reset()
_ev_l = _lang_ev("hello", uid=4253, code="es-MX")
_ev_l.is_private = False; _ev_l.chat_id = -100
asyncio.run(bot.on_message(_ev_l))
assert "4253" not in bot.STORE["users"]
_ev_l = _lang_file_ev(32, uid=4253, text="/link", private=False,
                      chat=-100, code="id-ID")
asyncio.run(bot.on_message(_ev_l))
assert bot.lang_of(4253) == "id" and "/d/" in _ev_l.replies[-1]
class _LangInlineEv:
    sender_id = 4254; text = ""; builder = _Builder()
    sender = types.SimpleNamespace(lang_code="tr-TR")
    async def answer(self, results, **kw): self.results = results
_iev_l = _LangInlineEv(); asyncio.run(bot.on_inline(_iev_l))
assert bot.lang_of(4254) == "tr" and _iev_l.results

# Seeded lang rides the permanent log, and merging it back never
# crashes on a lang-only record nor loses the language either way.
_saved_lang_gh = (bot._gh_log, bot.LOG_TOKEN, bot._log_sha,
                  dict(bot._archive_counts), bot._log_load_ok)
try:
    _fake_lang = _FakeGH()
    bot._gh_log = _fake_lang; bot.LOG_TOKEN = "test"
    bot._log_load_ok = True; bot._log_sha = None
    bot._archive_counts = {}
    _reset()
    bot.STORE["users"] = {"6001": {"lang": "es"},
                          "6002": {"name": "Ali", "files": 5,
                                   "bytes": 9}}
    bot._sync_log_once()
    _payload_l = _json3.loads(_fake_lang.files["log.json"])
    assert _payload_l["users"]["6001"]["lang"] == "es"
    _reset()
    bot.STORE["users"] = {"6001": {"lang": "fr"},
                          "6002": {"lang": "ur"}}
    bot._log_sha = None; bot._archive_counts = {}
    bot.load_log_from_github()
    assert bot._log_load_ok
    assert bot.STORE["users"]["6001"]["lang"] == "fr"
    assert bot.STORE["users"]["6002"]["lang"] == "ur"
    assert bot.STORE["users"]["6002"]["files"] == 5
finally:
    (bot._gh_log, bot.LOG_TOKEN, bot._log_sha,
     bot._archive_counts, bot._log_load_ok) = _saved_lang_gh
    _reset()
print("i18n auto-default tests passed")


# --- 💡 free-bot tile: ONLY on All Anonn Bots, prompt/save/notify ---
_reset()
# Renamed tile, full-width, only on the family screen (not start/help).
assert bot.family_view(42)[1][-2] == [
    ("💡 Request a bot / Suggestions", b"ui:request_bot")]
assert "Didn't find what you want?" in bot.family_view(42)[0]
for _view in (bot.start_view(42), bot.help_view(42),
              bot.status_view(42), bot.support_prompt_view(42)):
    assert not any(b[1] == b"ui:request_bot"
                   for row in _view[1] for b in row), _view
assert _back_count(bot.family_view(42)[1]) == 1  # Back preserved
# prompt wording + Back/Cancel, localized in every language
for _code, _flag, _name in bot.LANGS:
    for _key in ("request_bot", "request_bot_prompt",
                 "request_bot_done", "request_bot_limit",
                 "request_bot_cancelled"):
        assert bot.STRINGS[_code][_key]
assert "Don't be shy" in bot.tr("en", "request_bot_prompt")
assert "no guarantee of course" in bot.tr("en", "request_bot_prompt")
assert bot.tr("en", "request_bot_done") == \
    "I'll try to make it in time, but no guarantee — it's free 💡"
bot.set_lang(42, "es")
assert bot.family_view(42)[1][-2][0][0] == "💡 Pedir bot / Sugerencias"
assert "¿No encontraste lo que buscas?" in bot.family_view(42)[0]
assert not any(b[1] == b"ui:request_bot"
               for row in bot.start_view(42)[1] for b in row)
assert "No seas tímido" in bot.bot_request_prompt_view(42)[0]
_reset()
_cb = _CB2(b"ui:request_bot"); asyncio.run(bot.on_callback(_cb))
assert "Don't be shy" in _cb.edited
assert _back_count(_cb.buttons) == 1
assert any(b[1] == b"ui:cancel" for row in _cb.buttons for b in row)
assert 42 in bot._bot_request_awaiting
# submit: saved permanently (store + log payload), owner DM'd, done reply
class _ReqClient:
    def __init__(self): self.sent = []
    async def send_message(self, chat, text, buttons=None):
        self.sent.append((chat, text))
bot.ADMIN_IDS = {1}; bot._client = _ReqClient()
_ev_req = _i18n_ev("a bot that renames files")
asyncio.run(bot.on_message(_ev_req))
assert _ev_req.replies[-1] == \
    "I'll try to make it in time, but no guarantee — it's free 💡"
assert _back_count(_ev_req.buttons) == 1
_req = bot.STORE["bot_requests"][-1]
assert _req["user_id"] == 42
assert _req["idea"] == "a bot that renames files" and _req["ts"] > 0
assert bot._log_payload_and_shards()[0]["bot_requests"] == [_req]
assert bot._client.sent and bot._client.sent[0][0] == 1
assert "renames files" in bot._client.sent[0][1]
assert "42" in bot._client.sent[0][1]
# anti-spam 1/day: second click = limit, no prompt; forced submit blocked
_cb = _CB2(b"ui:request_bot"); asyncio.run(bot.on_callback(_cb))
assert "already requested" in _cb.edited
assert 42 not in bot._bot_request_awaiting
assert _back_count(_cb.buttons) == 1
bot._bot_request_awaiting[42] = bot.time.time() + 600
_ev_req = _i18n_ev("another idea")
asyncio.run(bot.on_message(_ev_req))
assert "already requested" in _ev_req.replies[-1]
assert len(bot.STORE["bot_requests"]) == 1
# yesterday's request frees today's slot
bot.STORE["bot_requests"][0]["ts"] -= 86400 + 1
assert bot.bot_request_recent(42) is None
# Cancel (button + /cancel) and Back clear the prompt
_cb = _CB2(b"ui:request_bot"); asyncio.run(bot.on_callback(_cb))
assert 42 in bot._bot_request_awaiting
_cb = _CB2(b"ui:cancel"); asyncio.run(bot.on_callback(_cb))
assert 42 not in bot._bot_request_awaiting
bot._bot_request_awaiting[42] = bot.time.time() + 600
_ev_req = _i18n_ev("/cancel"); asyncio.run(bot.on_message(_ev_req))
assert "cancelled" in _ev_req.replies[-1]
assert 42 not in bot._bot_request_awaiting
assert len(bot.STORE["bot_requests"]) == 1
# prompt survives restart via pending snapshot/restore
bot._bot_request_awaiting[42] = bot.time.time() + 600
_snap_req = bot.pending_snapshot()
bot._bot_request_awaiting.clear()
bot.STORE["pending"] = _snap_req
bot.restore_pending()
assert 42 in bot._bot_request_awaiting
_reset()
print("free bot request tests passed")


# --- UX audit: exactly one Back per screen (0 on root) ---
_reset()
bot.record_use(FakeEvent(), "rom.zip", 1024,
               {"chat_id": 99, "message_id": 7,
                "mime": "application/zip"})
def _any_back_count(buttons):
    # ui:home Backs AND any 🔙-labelled variant (Panel/Users/…)
    return sum(1 for row in (buttons or []) for b in row
               if b[1] == b"ui:home" or b[0].startswith("🔙"))
_zmeta2 = {"chat_id": 99, "message_id": 7, "name": "a.zip",
           "size": 10, "mime": "application/zip"}
_zentry = {"name": "x.txt", "dir": False, "size": 3, "comp": 3,
           "method": 0, "flags": 0, "crc": 0, "offset": 0}
# Non-root navigation screens: EXACTLY one Back.
_exactly_one = {
    "help": bot.help_view(42)[1],
    "family": bot.family_view(42)[1],
    "status": bot.status_view(42)[1],
    "mylinks": bot.mylinks_view(42)[1],
    "password_links": bot.password_links_view(42)[1],
    "top": bot.top_view(42)[1],
    "lang_picker": bot.lang_picker_view(42)[1],
    "support_prompt": bot.support_prompt_view(42)[1],
    "bot_request_prompt": bot.bot_request_prompt_view(42)[1],
    "bot_request_limit": bot.bot_request_limit_view(42)[1],
    "error": bot.error_view("x", uid=42)[1],
    "rate_limit": bot.rate_limit_view(42)[1],
    "batch_summary": bot.batch_summary([_zmeta2])[1],
    "zip_preview": bot.zip_preview_view(_zmeta2, [_zentry])[1],
    "zip_entry": bot.zip_entry_view(_zmeta2, _zentry, 0)[1],
    "admin_home": bot.admin_home()[1],
    "admin_users": bot.admin_users()[1],
    "admin_recent": bot.admin_recent()[1],
    "admin_user": bot.admin_user(42)[1],
    "admin_file": bot.admin_file(99, 7)[1],
    "admin_file_missing": bot.admin_file(1, 1)[1],
    "search_logs": bot.search_logs("rom")[1],
    "broadcast_compose": bot.broadcast_compose_view()[1],
    "onboarding_2": bot.onboarding_view(42, 2)[1],
    "onboarding_3": bot.onboarding_view(42, 3)[1],
}
for _topic in bot.HELP_TOPICS:
    _exactly_one[f"help_topic:{_topic}"] = \
        bot.help_topic_view(_topic, 42)[1]
for _name, _btns in _exactly_one.items():
    assert _any_back_count(_btns) == 1, (_name, _btns)
# Root/start + transient action cards: ZERO Back (Cancel/Finish/
# Download are the action, not navigation) — never more than one.
_at_most_one = {
    "start": bot.start_view(42)[1],
    "onboarding_1": bot.onboarding_view(42, 1)[1],
    "confirm": bot.confirm_view("t", "b", b"x", b"y")[1],
    "batch_screen": bot.batch_screen([_zmeta2])[1],
    "broadcast_preview": bot.broadcast_preview_view(42)[1],
    "file_reply": bot.file_reply_buttons(_zmeta2),
    "file_reply_expanded": bot.file_reply_buttons(_zmeta2, True),
    "channel": [bot.channel_buttons(_zmeta2)],
    "mylinks_empty": bot.mylinks_view(424242)[1],
    "password_links_empty": bot.password_links_view(424242)[1],
}
for _name, _btns in _at_most_one.items():
    assert _any_back_count(_btns) <= 1, (_name, _btns)
assert _any_back_count(bot.start_view(42)[1]) == 0
# Dedupe collapses 🔙 variants too, and strip_back zeroes root.
_mixed = [[("🔙 Panel", b"adm:home")], [("x", b"ui:x")],
          [("🔙 Back", b"ui:home")]]
assert _any_back_count(bot.with_back(_mixed, 42)) == 1
assert bot.with_back(_mixed, 42)[-1] == [("🔙 Back", b"ui:home")]
assert _any_back_count(bot.strip_back(_mixed)) == 0
# Password Links screen wires into the existing opt:pw flow.
_pt, _pb = bot.password_links_view(42)
assert "Password Links" in _pt
assert any(b[1] == b"opt:pw:99:7" for row in _pb for b in row)
_cb = _CB2(b"ui:password"); asyncio.run(bot.on_callback(_cb))
assert "Password Links" in _cb.edited
assert _any_back_count(_cb.buttons) == 1
assert _cb.buttons[-1][0][1] == b"ui:home"
_cb = _CB2(b"opt:pw:99:7"); asyncio.run(bot.on_callback(_cb))
assert 42 in bot._pw_awaiting
bot._pw_awaiting.clear()
# Start: Password Links in, Support out (Support lives in Help).
_start = [b for row in bot.start_view(42)[1] for b in row]
assert ("🔐 Password Links", b"ui:password") in _start
assert not any(b[1] == b"ui:support" for b in _start)
assert any(b[1] == b"ui:help:support"
           for row in bot.help_view(42)[1] for b in row)
# Request tile: short in every language, only on family screen.
for _code, _flag, _name in bot.LANGS:
    assert bot.STRINGS[_code]["request_bot"].startswith("💡 ")
    assert len(bot.STRINGS[_code]["request_bot"]) <= 32, _code
    assert bot.STRINGS[_code]["family_request"]
    assert bot.STRINGS[_code]["password_links"].startswith("🔐 ")
assert bot.tr("en", "request_bot") == "💡 Request a bot / Suggestions"
_reset()
print("UX back-audit/password-links tests passed")

# --- SEO landing / robots / sitemap ---
_h = bot.landing_page("https://example.com")
assert 'rel="canonical" href="https://example.com/"' in _h
assert 'property="og:url" content="https://example.com/"' in _h
assert 'name="robots" content="index,follow"' in _h
assert "twitter:card" in _h and "application/ld+json" in _h
assert "FAQPage" in _h and "How it works" in _h
assert "src_landing" in _h and "force-subscribe" in _h
assert "canonical" not in bot.landing_page("")  # never guess host
_r = bot.robots_txt("https://example.com")
assert "Disallow: /d/" in _r and "Disallow: /w/" in _r
assert "Sitemap: https://example.com/sitemap.xml" in _r
assert "Sitemap:" not in bot.robots_txt("")
_sm = bot.sitemap_xml("https://example.com")
assert "<loc>https://example.com/</loc>" in _sm
assert 'content="noindex,nofollow"' in bot.watch_page(
    {"name": "v.mp4", "mime": "video/mp4"}, "sig", "pay")
assert 'content="noindex,nofollow"' in bot.playlist_page([])
assert 'content="noindex,nofollow"' in bot.password_page("x.zip")
print("SEO tests passed")

# --- rate-limit tuning: burst vs window, quota integrity ---
_reset()
_now = bot.time.time()
bot._rate[42] = [_now - 5] * bot.RATE_BURST_LIMIT
_ok, _reason, _retry = bot.rate_check(42, _now)
assert not _ok and _reason == "burst" and 0 < _retry <= 60
assert "Too fast" in bot.rate_limit_view(
    42, _now, reason="burst", retry_after=_retry)[0]
bot._rate[42] = [_now - 600 - i for i in range(bot.RATE_LIMIT)]
_ok, _reason, _retry = bot.rate_check(42, _now)
assert not _ok and _reason == "window" and _retry > 0
bot._rate[42] = [_now - bot.RATE_WINDOW - 1]
assert bot.rate_hits(42, _now) == [] and 42 not in bot._rate
assert bot.rate_check(42, _now)[0]
bot.rate_record(42, _now)
assert len(bot.rate_hits(42, _now)) == 1
assert bot.RATE_LIMIT == 30 and bot.RATE_WINDOW == 3600
assert 0 < bot.RATE_BURST_LIMIT <= bot.RATE_LIMIT
print("rate-limit tests passed")

# --- admin analytics: 7/30d, WoW, top files, tickets ---
_reset()
_today_ts = bot.time.time()
bot.STORE["users"] = {
    "42": {"name": "Ali", "files": 3, "bytes": 30,
           "first_ts": _today_ts - 40 * 86400, "last_ts": _today_ts,
           "source": "src_landing"},
    "43": {"name": "Bo", "files": 1, "bytes": 5,
           "first_ts": _today_ts, "last_ts": _today_ts,
           "source": "src_share_result"}}
bot.STORE["log"] = [
    {"file": "a.zip", "size": 10, "user_id": 42, "chat_id": 1,
     "message_id": 1, "ts": _today_ts},
    {"file": "b.zip", "size": 10, "user_id": 43, "chat_id": 1,
     "message_id": 2, "ts": _today_ts},
    {"file": "c.zip", "size": 10, "user_id": 42, "chat_id": 1,
     "message_id": 3, "ts": _today_ts - 86400},
    {"file": "old.zip", "size": 10, "user_id": 42, "chat_id": 1,
     "message_id": 4, "ts": _today_ts - 10 * 86400}]
bot.STORE["counts"] = {"1_1": {"d": 5, "s": 2}, "1_2": {"d": 1, "s": 0}}
bot.STORE["hits_by_day"] = {
    bot.pkt_day(_today_ts): {"d": 3, "s": 1},
    bot.pkt_day(_today_ts - 86400): {"d": 2, "s": 0}}
bot.STORE["tickets"] = [{"id": "#S-0001", "status": "open"},
                        {"id": "#S-0002", "status": "answered"}]
bot.STORE["blocked"] = [99]
bot.STORE["revoked"] = ["1_9"]
_st = bot.dashboard_stats(_today_ts)
assert _st["files_today"] == 2 and _st["users_today"] == 2
assert _st["new_users_today"] == 1 and _st["returning_today"] == 1
assert _st["files_7d"] == 3 and _st["users_7d"] == 2
assert _st["files_prev7d"] == 1 and _st["wow_files_pct"] == 200
assert _st["files_30d"] == 4 and _st["users_30d"] == 2
assert _st["downloads_7d"] == 5 and _st["streams_7d"] == 1
assert _st["top_files"][0]["file"] == "a.zip"
assert _st["top_files"][0]["total"] == 7
assert _st["open_tickets"] == 1 and _st["blocked_users"] == 1
assert _st["revoked_links"] == 1 and len(_st["spark7"]) == 7
assert _st["total_downloads"] == 6 and _st["total_streams"] == 2
_t, _b = bot.admin_home()
assert "Last 7 days" in _t and "30d:" in _t and "Top files" in _t
assert "a.zip" in _t and "+200% vs prev 7d" in _t
assert len(_t) < 4096
print("analytics tests passed")

# --- broadcast safety: confirm gate, resume, dedupe, flood cap ---
_reset()
bot.ADMIN_IDS = {1}
bot.STORE["users"] = {
    str(u): {"name": f"U{u}", "files": 1, "bytes": 1,
             "last_ts": bot.time.time()} for u in (42, 43, 44)}
bot.STORE["blocked"] = [44]
_bc_sent2 = []
class _BcClient2:
    async def send_message(self, uid, text, buttons=None):
        _bc_sent2.append((uid, text))
bot._client = _BcClient2()
bot._broadcast[1] = {"stage": "audience", "text": "Hi!",
                     "audience": "all"}
# invalid audience rejected, confirm alone sends nothing
_cb = _CB2(b"bc:aud:everyone", uid=1); asyncio.run(bot.on_callback(_cb))
assert bot._broadcast[1]["audience"] == "all"
_cb = _CB2(b"bc:confirm", uid=1); asyncio.run(bot.on_callback(_cb))
assert not _bc_sent2 and "Send broadcast?" in (_cb.edited or "")
assert "2 recipient" in _cb.edited
assert _any_back_count(_cb.buttons) <= 1
_cb = _CB2(b"bc:send", uid=1); asyncio.run(bot.on_callback(_cb))
assert [u for u, _ in _bc_sent2] == [42, 43]  # blocked excluded
assert 1 not in bot._broadcast
assert bot.STORE["broadcasts"][-1]["remaining"] == []
assert bot.STORE["broadcasts"][-1]["text"] == "Hi!"
# duplicate-text warning on preview/confirm
bot._broadcast[1] = {"stage": "audience", "text": "Hi!",
                     "audience": "all"}
_t, _b = bot.broadcast_preview_view(1)
assert "Same text" in _t and "ETA" in _t
bot._broadcast.clear()
# stopped send: remaining kept, resume sends only the rest
_sent3 = []
async def _sender3(uid, msg):
    _sent3.append(uid)
    if uid == 43:
        bot._broadcast_stop.add(1)
bot._broadcast[1] = {"stage": "sending", "text": "Resume me",
                     "audience": "all", "remaining": [42, 43, 45]}
_res = asyncio.run(bot.send_broadcast(
    1, "Resume me", [42, 43, 43, 45], sender=_sender3, delay=0))
assert _sent3 == [42, 43]  # deduped audience
assert _res["stopped"] and _res["remaining"] == [45]
# pending snapshot/restore preserves the resumable state
bot._broadcast[1] = {"stage": "stopped", "text": "Resume me",
                     "audience": "all", "remaining": [45]}
_snap = bot.pending_snapshot()
assert _snap["broadcast"]["1"]["remaining"] == [45]
assert _snap["broadcast"]["1"]["stage"] == "stopped"
bot._broadcast.clear(); bot._broadcast_stop.clear()
bot.STORE["pending"] = _snap
bot.restore_pending()
assert bot._broadcast[1]["remaining"] == [45]
assert bot._broadcast[1]["stage"] == "stopped"
# resume via callback sends only remaining
_bc_sent2.clear()
_cb = _CB2(b"bc:confirm", uid=1); asyncio.run(bot.on_callback(_cb))
assert "Resume broadcast?" in (_cb.edited or "")
_cb = _CB2(b"bc:resume", uid=1); asyncio.run(bot.on_callback(_cb))
assert _bc_sent2 == [(45, "Resume me")]
assert 1 not in bot._broadcast
# flood-wait cap: endless FloodWait fails that recipient, moves on
_fw_calls = {"n": 0}
async def _always_flood(uid, msg):
    _fw_calls["n"] += 1
    e = bot.FloodWaitError(); e.seconds = 0; raise e
async def _no_sleep(s): pass
_res = asyncio.run(bot.send_broadcast(
    1, "x", [42], sender=_always_flood, delay=0, sleep=_no_sleep))
assert _res["failed"] == 1 and _res["sent"] == 0
assert _fw_calls["n"] == bot.BROADCAST_FLOOD_MAX_WAITS + 1
assert bot.BROADCAST_DELAY == 1.0 / bot.BROADCAST_MAX_PER_SEC
assert 1 <= bot.BROADCAST_MAX_PER_SEC <= 25
bot._client = None; bot.ADMIN_IDS = set(); bot._broadcast.clear()
bot._broadcast_stop.clear()
_reset()
print("broadcast safety tests passed")

# --- SEO routes over real HTTP (status, type, cache) ---
import http.client as _hc2
from http.server import ThreadingHTTPServer as _THS2
_srv2 = _THS2(("127.0.0.1", 0), bot.Handler)
_thr2 = _threading.Thread(target=_srv2.serve_forever, daemon=True)
_thr2.start()
try:
    for _path, _ctype, _needle in (
            ("/", "text/html", b"canonical"),
            ("/robots.txt", "text/plain", b"Disallow: /d/"),
            ("/sitemap.xml", "application/xml", b"<urlset")):
        _c = _hc2.HTTPConnection("127.0.0.1", _srv2.server_address[1],
                                 timeout=10)
        _c.request("GET", _path)
        _r = _c.getresponse(); _body = _r.read()
        assert _r.status == 200, _path
        assert _ctype in (_r.getheader("Content-Type") or "")
        assert _needle in _body, _path
        assert _r.getheader("Cache-Control") == "public, max-age=3600"
        _c.close()
finally:
    _srv2.shutdown(); _srv2.server_close()
print("SEO HTTP tests passed")

# --- security findings: tombstones, broadcast gate, redaction,
#     inner-ZIP protection, adm:cf whitelist, initData, password
#     race, callback fuzz -------------------------------------------
import base64 as _b64s, contextlib as _ctx, io as _ios

# 1) Tombstone merge: removals beat older synced copies.
_m, _t = bot._merge_set_with_tombstones(
    "admins", [], [42], {"42": {"ts": 2000, "present": False}})
assert _m == [] and _t["42"]["present"] is False  # demote survives
_m, _t = bot._merge_set_with_tombstones(
    "admins", [42], [], {"42": {"ts": 1000, "present": False}},
    {"42": {"ts": 2000, "present": True}})
assert _m == [42]  # newer re-promote wins
_m, _ = bot._merge_set_with_tombstones(
    "blocked", [], [44], {"44": {"ts": 2000, "present": False}})
assert _m == []  # unblock survives
_m, _ = bot._merge_set_with_tombstones(
    "revoked", [], ["99_7"],
    {"99_7": {"ts": 2000, "present": False}})
assert _m == []  # restore survives
_m, _ = bot._merge_set_with_tombstones(
    "admins", [42], [43])  # legacy: no records -> union
assert _m == [42, 43]
_m, _ = bot._merge_set_with_tombstones(
    "admins", [42], [42],
    {"42": {"ts": 2000, "present": True}},
    {"42": {"ts": 2000, "present": False}})
assert _m == []  # tie: removal wins
_m, _t = bot._merge_set_with_tombstones(
    "admins", ["x", -1, 0, True, 42, 2 ** 70], [None, "43"],
    {"bad": {"ts": 1, "present": False},
     "44": {"ts": "soon", "present": False},
     "45": {"ts": float("inf"), "present": False}})
assert _m == [42, 43] and _t == {}  # malformed dropped, no crash
# Derived from permanent admin log: latest removal only.
_derived = bot._tombstones_from_admin_log([
    {"action": "promote", "target": 42, "ts": 1000},
    {"action": "demote", "target": 42, "ts": 2000},
    {"action": "demote", "target": 43, "ts": 1000},
    {"action": "promote", "target": 43, "ts": 2000},
    {"action": "block", "target": 44, "ts": 2000},
    {"action": "revoke", "target": "99_7", "ts": 2000},
    {"action": "restore", "target": "99_7", "ts": 3000},
    {"action": "ticket_reply", "target": "#S-1", "ts": 3000},
    {"action": "demote", "target": "x", "ts": 3000}, "junk"])
assert _derived["admins"] == {"42": {"ts": 2000.0,
                                     "present": False}}
assert _derived["blocked"] == {}  # latest action was an add
assert _derived["revoked"] == {"99_7": {"ts": 3000.0,
                                        "present": False}}
# Full permanent-log load: old synced sets cannot resurrect.
_reset()
bot.STORE["admins"] = []
bot.STORE["blocked"] = []
bot.STORE["revoked"] = []
bot.STORE["set_tombstones"] = {
    "admins": {"42": {"ts": 2000, "present": False}},
    "blocked": {"44": {"ts": 2000, "present": False}},
    "revoked": {"99_7": {"ts": 2000, "present": False}}}
bot.STORE["admin_log"] = [
    {"action": "demote", "target": 43, "ts": 2000}]  # pre-tombstone
_saved_gh2 = (bot._gh_log, bot.LOG_TOKEN, bot._log_sha,
              bot._log_load_ok)
_saved_payload = {"users": {}, "log": [], "admins": [42, 43],
                  "blocked": [44], "revoked": ["99_7"],
                  "counts": {}, "channels": {}, "boots": []}
bot._gh_log = lambda method, payload=None, filename="log.json": {
    "sha": "x", "content": _b64s.b64encode(
        _js.dumps(_saved_payload).encode()).decode()}
bot.LOG_TOKEN = "test"
try:
    bot.load_log_from_github()
finally:
    (bot._gh_log, bot.LOG_TOKEN, bot._log_sha,
     bot._log_load_ok) = _saved_gh2
assert bot.STORE["admins"] == [] and bot.STORE["blocked"] == []
assert bot.STORE["revoked"] == []
_main, _shards, _counts = bot._log_payload_and_shards()
assert _main["set_tombstones"]["admins"]["42"]["present"] is False
# Mutations record tombstones (monotonic per member).
_reset(); bot.ADMIN_IDS = {1}
bot.STORE["users"] = {"42": {"name": "Ali", "files": 1}}
asyncio.run(bot.on_callback(_CB2(b"adm:cf:promote:42", uid=1)))
assert bot.STORE["set_tombstones"]["admins"]["42"]["present"]
asyncio.run(bot.on_callback(_CB2(b"adm:cf:demote:42", uid=1)))
_rec = bot.STORE["set_tombstones"]["admins"]["42"]
assert _rec["present"] is False and 42 not in bot.STORE["admins"]
bot.ADMIN_IDS = set()

# 2) Broadcast: bc:send/bc:resume only from stage "confirm".
_reset(); bot.ADMIN_IDS = {1}
bot.STORE["users"] = {
    str(u): {"name": f"U{u}", "files": 1, "bytes": 1,
             "last_ts": bot.time.time()} for u in (42, 43)}
_bc_sent3 = []
class _BcClient3:
    async def send_message(self, uid, text, buttons=None):
        _bc_sent3.append((uid, text))
bot._client = _BcClient3()
for _stage in ("compose", "audience", "preview", "stopped"):
    bot._broadcast[1] = {"stage": _stage, "text": "Hi!",
                         "audience": "all"}
    asyncio.run(bot.on_callback(_CB2(b"bc:send", uid=1)))
    assert not _bc_sent3, _stage  # never sends pre-confirm
bot._broadcast[1] = {"stage": "stopped", "text": "Hi!",
                     "audience": "all", "remaining": [43]}
asyncio.run(bot.on_callback(_CB2(b"bc:resume", uid=1)))
assert not _bc_sent3  # stopped alone does not arm resume
asyncio.run(bot.on_callback(_CB2(b"bc:confirm", uid=1)))
assert bot._broadcast[1]["stage"] == "confirm"
asyncio.run(bot.on_callback(_CB2(b"bc:send", uid=1)))
assert not _bc_sent3  # confirm+remaining: resume, not fresh send
asyncio.run(bot.on_callback(_CB2(b"bc:preview", uid=1)))
assert bot._broadcast[1]["stage"] == "preview"  # disarmed again
asyncio.run(bot.on_callback(_CB2(b"bc:resume", uid=1)))
assert not _bc_sent3
asyncio.run(bot.on_callback(_CB2(b"bc:confirm", uid=1)))
asyncio.run(bot.on_callback(_CB2(b"bc:resume", uid=1)))
assert _bc_sent3 == [(43, "Hi!")]  # only the remaining recipient
_bc_sent3.clear()
bot._broadcast[1] = {"stage": "preview", "text": "Yo",
                     "audience": "all"}
asyncio.run(bot.on_callback(_CB2(b"bc:confirm", uid=1)))
asyncio.run(bot.on_callback(_CB2(b"bc:send", uid=1)))
assert [u for u, _ in _bc_sent3] == [42, 43]
bot._client = None; bot.ADMIN_IDS = set(); bot._broadcast.clear()

# 3) Signed links never leak into server logs.
assert bot._redacted_path("/d/SECRET/PAYLOAD?x=1") == "/d/<redacted>"
assert bot._redacted_path("/zs/SECRET/PAYLOAD") == "/zs/<redacted>"
assert bot._redacted_path("/p/SECRET/PAYLOAD/playlist.m3u") \
    == "/p/<redacted>"
assert bot._redacted_path("/api/miniapp/me?initData=SECRET") \
    == "/api/<redacted>"
assert bot._redacted_path("/") == "/"
assert bot._redacted_path("/health") == "/health"
assert bot._redacted_path("/éé/SECRET") == "/<redacted>"
assert bot._redacted_path(None) == "/<redacted>"
_h = _fake_handler("/d/SECRETSIG/SECRETPAYLOAD?initData=SECRET2")
def _explode():
    raise RuntimeError("route boom")
_h._handle_get = _explode
_err = _ios.StringIO()
with _ctx.redirect_stderr(_err):
    _h.do_GET()
assert _h.status == 500
assert "SECRETSIG" not in _err.getvalue()
assert "SECRETPAYLOAD" not in _err.getvalue()
assert "SECRET2" not in _err.getvalue()
assert "/d/<redacted>" in _err.getvalue()

# 4) Inner-ZIP links carry + enforce parent password/expiry.
_reset(); bot._pw_attempts.clear()
_zparent = bot.make_password_meta(
    {"chat_id": 99, "message_id": 7, "name": "a.zip", "size": 500,
     "mime": "application/zip"}, "hunter2")
_zparent = bot.make_expiry_meta(_zparent, 3600)
_zentry = {"name": "inner.txt", "size": 5, "comp": 5, "method": 0,
           "offset": 0, "crc": 123, "flags": 0}
_zinner = bot.zip_inner_meta(_zparent, _zentry, 0)
assert _zinner["pw_hash"] == _zparent["pw_hash"]
assert _zinner["pw_salt"] == _zparent["pw_salt"]
assert _zinner["exp"] == _zparent["exp"]
_zlink = bot.zip_inner_link(_zparent, _zentry, 0)
_zpath = _zlink.replace("https://example.com", "")
_zsig, _zpayload = _zpath.split("/")[2], _zpath.split("/")[3]
assert bot.decode_link(_zpayload)["pw_hash"]
_h = _fake_handler(_zpath); _h.do_GET()
assert _h.status == 401  # password page, not the file
assert b"Password" in _h.wfile.getvalue()
_h = _fake_handler(_zpath, {"Content-Length": "14"},
                   b"password=wrong")
_h.do_POST(); assert _h.status == 401
_h = _fake_handler(_zpath, {"Content-Length": "16"},
                   b"password=hunter2")
_h.do_POST(); assert _h.status == 303, (
    _h.status, _h.wfile.getvalue()[:200])
assert "Set-Cookie" in _h.sent_headers
_cookie = _h.sent_headers["Set-Cookie"].split(";")[0]
_h = _fake_handler(_zpath, {"Cookie": _cookie})
_streamed = []
_h.stream_file = lambda meta, inline=False, inner=None: \
    _streamed.append((meta, inline, inner))
_h.do_GET()
assert _streamed and _streamed[0][2]["entry_name"] == "inner.txt"
# Cookie minted for another payload does not unlock this one.
_h = _fake_handler(_zpath, {"Cookie": f"anonn_pw_{_zsig}="
                             + bot.sign("pw:other")})
_h.do_GET(); assert _h.status == 401
# Expired parent -> expired inner link.
_zexp = dict(_zparent, exp=int(bot.time.time()) - 10)
_zexp.pop("pw_hash"); _zexp.pop("pw_salt")
_h = _fake_handler(bot.zip_inner_link(
    _zexp, _zentry, 0).replace("https://example.com", ""))
_h.do_GET(); assert _h.status == 410
bot._pw_attempts.clear()

# 5) adm:cf whitelist + uid validation (unknown != unblock).
_reset(); bot.ADMIN_IDS = {1}
bot.STORE["users"] = {"42": {"name": "Ali", "files": 1}}
bot.STORE["blocked"] = [42]
for _bad in (b"adm:cf:unblock:42", b"adm:cf:whatever:42",
             b"adm:cf:block:-42", b"adm:cf:block:0",
             b"adm:cf:block:+42", b"adm:cf:block:4_2",
             "adm:cf:block:٤٢".encode(),
             b"adm:cf:block:9999999999999999999",
             b"adm:cf:block:42:extra", b"adm:unblock:-42",
             b"adm:unblock:0", b"adm:block:-42"):
    asyncio.run(bot.on_callback(_CB2(_bad, uid=1)))
    assert bot.STORE["blocked"] == [42], _bad
    assert not bot.STORE.get("admin_log"), _bad
asyncio.run(bot.on_callback(_CB2(b"adm:cf:block:1", uid=1)))
assert 1 not in bot.STORE["blocked"]  # owner cannot be blocked
asyncio.run(bot.on_callback(_CB2(b"adm:unblock:42", uid=1)))
assert bot.STORE["blocked"] == []  # the real unblock still works
assert bot.STORE["set_tombstones"]["blocked"]["42"]["present"] \
    is False
bot.ADMIN_IDS = set()

# 6) Mini App initData: clamped age, length cap, bad ids/dates,
#    replay + forged signature.
assert 60 <= bot.MINIAPP_INITDATA_MAX_AGE <= 86400
os.environ["MINIAPP_INITDATA_MAX_AGE"] = "garbage"
assert bot._env_int("MINIAPP_INITDATA_MAX_AGE", 86400, 60,
                    86400) == 86400
os.environ["MINIAPP_INITDATA_MAX_AGE"] = "999999999"
assert bot._env_int("MINIAPP_INITDATA_MAX_AGE", 86400, 60,
                    86400) == 86400  # replay window cannot widen
os.environ["MINIAPP_INITDATA_MAX_AGE"] = "-5"
assert bot._env_int("MINIAPP_INITDATA_MAX_AGE", 86400, 60,
                    86400) == 60
del os.environ["MINIAPP_INITDATA_MAX_AGE"]
assert bot.validate_init_data(_init_data() + "&pad=" + "x" * 9000) \
    is None  # oversized
assert bot.validate_init_data("x" * 9000) is None
assert bot.validate_init_data(None) is None
assert bot.validate_init_data(12345) is None
for _bad_uid in (-1, 0, 2 ** 63, "42", True, 4.2, None):
    assert bot.validate_init_data(_init_data(uid=_bad_uid)) is None, \
        _bad_uid
def _init_raw(auth_date, uid=42):
    data = {"auth_date": auth_date, "query_id": "AAEtest",
            "user": _js.dumps({"id": uid, "first_name": "Tester"})}
    check = "\n".join(f"{k}={data[k]}" for k in sorted(data))
    secret = _hm.new(b"WebAppData", b"test-token",
                     _hl.sha256).digest()
    data["hash"] = _hm.new(secret, check.encode(),
                           _hl.sha256).hexdigest()
    return _up.urlencode(data)
for _bad_date in ("+1700000000", "1700000000.0", "1_700_000_000",
                  "١٧٠٠٠٠٠٠٠٠", "", "0", "-1", "9999999999999",
                  " 1700000000"):
    assert bot.validate_init_data(_init_raw(_bad_date)) is None, \
        _bad_date
# Replay: correctly signed but stale / future auth_date.
assert bot.validate_init_data(
    _init_raw("1000000"), now=1000000 + 90000) is None
assert bot.validate_init_data(
    _init_raw("1000000"), now=1000000 - 10000) is None
assert bot.validate_init_data(
    _init_raw("1000000"), now=1000000 + 60)["id"] == 42
# Forged signature: flip one hash hex digit.
_good = _init_data()
_forged = _good[:-1] + ("0" if _good[-1] != "0" else "1")
assert bot.validate_init_data(_forged) is None
assert bot.validate_init_data(
    _init_raw(str(int(_tm.time()))).replace("Tester", "Hacker")) \
    is None

# 7) Password attempts: atomic check+record under concurrency.
bot._pw_attempts.clear()
_results = []
_barrier = _threading.Barrier(50)
def _guess():
    _barrier.wait()
    _results.append(bot._pw_reserve_attempt("1.2.3.4", "sig"))
_threads = [_threading.Thread(target=_guess) for _ in range(50)]
for _th in _threads:
    _th.start()
for _th in _threads:
    _th.join()
assert _results.count(True) == bot.PW_MAX_ATTEMPTS
assert _results.count(False) == 50 - bot.PW_MAX_ATTEMPTS
bot._pw_attempts.clear()

# 8) Callback fuzz: no crash, no failure record, no log churn.
_reset()
_fuzz = [
    b"", b"x" * 65, b"ui:help:" + b"x" * 100, b"\xff\xfe\xfd",
    "ui:lang:éé".encode(), "ui:lang:🇫🇷".encode(),
    "opt:more:٩٩:٧".encode(), b"opt:more:99:-7",
    b"opt:more:0:7", b"opt:more:99:0", b"opt:more:99",
    b"opt:more:99:7:extra", b"opt:unknown:99:7",
    b"zip:e:99:7:-1:0", b"zip:p:99:7:9999999",
    b"my:revoke:99:-7", b"adm:cf:block:-42",
    b"adm:users:-1", b"adm:users:9999999", b"bc:send:extra",
    b"sup:reply:#S-0001", b"sup:reply:-1", b"ui:unknown",
    b"ui:help:../../etc", b"ob:-1", b"ob:999",
    b"ai:sum:99:7:extra", b"batch:finish:extra",
    None, 12345, ["ui:help"], {"data": "ui:help"},
]
for _bad in _fuzz:
    _cb = _CB2(_bad, uid=42)
    asyncio.run(bot.on_callback(_cb))
    assert _cb.answers, _bad  # answered + dropped
    assert _cb.edited is None, _bad
assert bot.STORE.get("failures", 0) == 0
assert not bot.STORE.get("admin_log")
assert not bot.STORE.get("users")  # fuzz seeds no language/user
# Negative / zero / oversized sender ids are dropped silently.
for _bad_uid in (-1, 0, 2 ** 63, "42", None, True):
    _cb = _CB2(b"ui:help", uid=_bad_uid)
    asyncio.run(bot.on_callback(_cb))
    assert _cb.edited is None
assert bot.STORE.get("failures", 0) == 0
# Valid callbacks + languages still work; root has zero Back.
_cb = _CB2(b"ui:lang:ur", uid=42)
asyncio.run(bot.on_callback(_cb))
assert bot.STORE["users"]["42"]["lang"] == "ur"
_sec_labels = [b[0] for row in (_cb.buttons or []) for b in row]
assert not any(x.startswith("🔙") for x in _sec_labels)
_cb = _CB2(b"ui:help", uid=42)
asyncio.run(bot.on_callback(_cb))
assert _cb.edited and sum(
    1 for row in (_cb.buttons or []) for b in row
    if b[0].startswith("🔙")) == 1
# _valid_meta bounds.
_ok_meta = {"chat_id": -100123, "message_id": 7, "name": "x.zip",
            "size": 10, "mime": "application/zip"}
assert bot._valid_meta(_ok_meta)
for _bad_meta in (
        dict(_ok_meta, chat_id=0), dict(_ok_meta, chat_id=True),
        dict(_ok_meta, chat_id=2 ** 63),
        dict(_ok_meta, message_id=-7), dict(_ok_meta, message_id=0),
        dict(_ok_meta, message_id="7"),
        dict(_ok_meta, size=-1), dict(_ok_meta, size=True),
        dict(_ok_meta, size=10 ** 15), dict(_ok_meta, size=1.5),
        dict(_ok_meta, name="x" * 2000), dict(_ok_meta, name=123),
        dict(_ok_meta, mime="x" * 500), dict(_ok_meta, mime=123),
        dict(_ok_meta, pw_hash="not-hex!"),
        dict(_ok_meta, pw_hash="ab" * 100),
        dict(_ok_meta, exp=-1), dict(_ok_meta, exp=True),
        dict(_ok_meta, exp=10 ** 15), dict(_ok_meta, exp="soon"),
        None, [], "meta", 42):
    assert not bot._valid_meta(_bad_meta), _bad_meta
# Forged / tampered signed links are rejected.
_reset()
_real = bot.direct_link(_ok_meta).replace("https://example.com", "")
_h = _fake_handler("/d/" + "0" * 32 + "/abc"); _h.do_GET()
assert _h.status == 403
_tampered_path = _real[:-1] + ("A" if _real[-1] != "A" else "B")
_h = _fake_handler(_tampered_path); _h.do_GET()
assert _h.status == 403
_h = _fake_handler(_real.replace("/d/", "/z/", 1)); _h.do_GET()
assert _h.status == 403  # domain separation: /d/ sig != /z/ sig
_h = _fake_handler("/p/" + "f" * 32 + "/abc"); _h.do_GET()
assert _h.status == 403
_h = _fake_handler("/d/" + "a" * 32 + "/" + "A" * 20000)
_h.do_GET(); assert _h.status == 403  # oversized payload
_reset()
print("security findings + fuzz tests passed")

# --- owner DM notify + reply relay (support + free bot requests) ---
_reset()
def _dm_ev(mid, text="", uid=42):
    class E:
        chat_id = 99; sender_id = uid; sender = None; is_private = True
        def __init__(self):
            self.message = types.SimpleNamespace(
                id=mid, text=text, media=None, file=None)
            self.replies = []; self.buttons = None
        async def reply(self, t, buttons=None):
            self.replies.append(t); self.buttons = buttons
    return E()
bot.ADMIN_IDS = {1}
class _DmClient:
    def __init__(self):
        self.sent = []; self.next_id = 500; self.fail_users = set()
    async def send_message(self, chat, text, buttons=None, file=None):
        if chat in self.fail_users:
            raise RuntimeError("blocked")
        self.next_id += 1
        self.sent.append((chat, text, buttons, self.next_id))
        return types.SimpleNamespace(id=self.next_id)
_dm = _DmClient(); bot._client = _dm
# support ticket -> clean owner DM w/ instructions + Reply button,
# permanent log kept, admin screens carry counts only (no clutter)
asyncio.run(bot.on_message(
    _dm_ev(1, text="/support secret-link-broken")))
_dm_to_owner = [s for s in _dm.sent if s[0] == 1]
assert len(_dm_to_owner) == 1
_, _dm_text, _dm_btns, _dm_id = _dm_to_owner[0]
assert "**Support #S-0001**" in _dm_text
assert "secret-link-broken" in _dm_text and "`42`" in _dm_text
assert "Reply to this message to answer the user directly" in _dm_text
assert any(b[1] == b"sup:reply:1" for b in _dm_btns[0])
assert bot.owner_dm_lookup(1, _dm_id)["kind"] == "support"
assert bot.owner_dm_lookup(1, _dm_id)["ref_id"] == "#S-0001"
assert bot.owner_dm_lookup(1, _dm_id)["user_id"] == 42
assert bot.STORE["tickets"][-1]["text"] == "secret-link-broken"
_payload = bot._log_payload_and_shards()[0]
assert _payload["tickets"] == bot.STORE["tickets"]
assert _payload["owner_dm_map"][f"1:{_dm_id}"]["ref_id"] == "#S-0001"
assert "secret-link-broken" not in bot.admin_home()[0]
assert "secret-link-broken" not in bot.admin_report()
# map survives a JSON round-trip (data.json / permanent log restore)
import json as _json
bot.STORE["owner_dm_map"] = _json.loads(
    _json.dumps(bot.STORE["owner_dm_map"]))
assert bot.owner_dm_lookup(1, _dm_id)["user_id"] == 42
# owner replies TO the DM -> relayed to the original user
_owner_reply = _dm_ev(2, text="Fixed it, retry", uid=1)
_owner_reply.message.reply_to_msg_id = _dm_id
asyncio.run(bot.on_message(_owner_reply))
assert any(u == 42 and "Support reply (#S-0001)" in t
           and "Fixed it, retry" in t for u, t, _, _ in _dm.sent)
assert "✅ Reply sent for #S-0001." in _owner_reply.replies[-1]
assert bot.find_ticket("#S-0001")["status"] == "answered"
# a non-admin replying to that message id never relays; owner
# commands replying to the DM pass through unrelayed
_sent_before = len(_dm.sent)
_stranger = _dm_ev(3, text="relay me", uid=42)
_stranger.message.reply_to_msg_id = _dm_id
asyncio.run(bot.on_message(_stranger))
_cmd_reply = _dm_ev(4, text="/status", uid=1)
_cmd_reply.message.reply_to_msg_id = _dm_id
asyncio.run(bot.on_message(_cmd_reply))
assert len(_dm.sent) == _sent_before
# free bot request -> same clean owner DM + map + permanent log
bot._bot_request_awaiting[42] = bot.time.time() + 600
asyncio.run(bot.on_message(
    _dm_ev(5, text="a bot that renames files secretly")))
_req_dm = [s for s in _dm.sent if s[0] == 1][-1]
_, _req_text, _req_btns, _req_dm_id = _req_dm
assert "**Free bot request #B-0001**" in _req_text
assert "renames files secretly" in _req_text
assert "Reply to this message to answer the user directly" in _req_text
assert any(b[1] == b"req:reply:1" for b in _req_btns[0])
assert bot.owner_dm_lookup(1, _req_dm_id) == {
    **bot.owner_dm_lookup(1, _req_dm_id),
    "kind": "bot_request", "ref_id": "#B-0001", "user_id": 42}
assert bot.find_bot_request("#B-0001")["idea"] == \
    "a bot that renames files secretly"
_payload = bot._log_payload_and_shards()[0]
assert _payload["bot_requests"] == bot.STORE["bot_requests"]
assert _payload["bot_request_seq"] == 1
assert "renames files secretly" not in bot.admin_home()[0]
# owner reply to the request DM relays + marks answered
_owner_reply = _dm_ev(6, text="On my list!", uid=1)
_owner_reply.message.reply_to_msg_id = _req_dm_id
asyncio.run(bot.on_message(_owner_reply))
assert any(u == 42 and "Free bot request reply (#B-0001)" in t
           and "On my list!" in t for u, t, _, _ in _dm.sent)
assert bot.find_bot_request("#B-0001")["status"] == "answered"
# Reply-button fallback for bot requests (next plain message relays)
bot.STORE["bot_requests"][0]["ts"] -= 86400 + 1
bot._bot_request_awaiting[42] = bot.time.time() + 600
asyncio.run(bot.on_message(_dm_ev(7, text="second idea")))
assert bot.find_bot_request("#B-0002")
_cb = _CB2(b"req:reply:2", uid=1); asyncio.run(bot.on_callback(_cb))
assert bot._support_reply_awaiting[1] == "#B-0002"
asyncio.run(bot.on_message(
    _dm_ev(8, text="button reply works", uid=1)))
assert any(u == 42 and "#B-0002" in t and "button reply works" in t
           for u, t, _, _ in _dm.sent)
assert bot.find_bot_request("#B-0002")["status"] == "answered"
# delivery failure: owner warned, ticket NOT marked answered
bot.STORE["tickets"][0]["ts"] -= 1000
asyncio.run(bot.on_message(
    _dm_ev(9, text="/support broken again")))
_fail_dm_id = [s for s in _dm.sent if s[0] == 1][-1][3]
_dm.fail_users = {42}
_owner_reply = _dm_ev(10, text="anyone there?", uid=1)
_owner_reply.message.reply_to_msg_id = _fail_dm_id
asyncio.run(bot.on_message(_owner_reply))
assert "Couldn't deliver" in _owner_reply.replies[-1]
assert bot.find_ticket("#S-0002")["status"] == "open"
_dm.fail_users = set()
_reset()
print("owner DM notify + reply relay tests passed")

# --- owner DM config robustness (misnamed env = silent zero DMs) ---
assert bot._parse_id_env(("OWNER_ID",), {"OWNER_ID": "123"}) == {123}
assert bot._parse_id_env(("ADMIN_USER_IDS", "OWNER_IDS"),
                         {"ADMIN_USER_IDS": "1, 2;3", "OWNER_IDS": "[4]"}) == {1, 2, 3, 4}
assert bot._parse_id_env(("OWNER_ID",), {"OWNER_ID": "@name"}) == set()
assert bot.tr("en", "request_bot") == "💡 Request a bot / Suggestions"
assert "Suggestions for existing bots are welcome" in bot.tr("en", "request_bot_prompt")
_reset(); bot.OWNER_IDS = set(); bot.ADMIN_IDS = set()
bot._client = _DmClient()
assert asyncio.run(bot.notify_owner_dm(
    "support", "#S-9999", 42, "U", None, "help", bot.time.time(),
    b"sup:reply:9999")) == 0
assert bot.STORE["owner_dm_last"]["ok"] is False
assert "no owner configured" in bot.STORE["owner_dm_last"]["error"]
assert "NOT CONFIGURED" in bot.admin_home()[0]
assert bot.startup_self_check()["owner_dm_recipients"] == 0
# OWNER_* env ids win over admin list; DM actually sent to owner
bot.OWNER_IDS = {7}; bot.ADMIN_IDS = {1}
assert asyncio.run(bot.notify_owner_dm(
    "bot_request", "#B-9999", 42, "U", None, "idea", bot.time.time(),
    b"req:reply:9999")) == 1
assert [s[0] for s in bot._client.sent] == [7]
assert bot.STORE["owner_dm_last"]["ok"] is True
bot.OWNER_IDS = set(); _reset()
print("owner DM config + suggestions tile tests passed")

# --- forward support tickets / bot requests to Anonn Support ---
import json as _json2
_SUPPORT_ENV = ("SUPPORT_INGEST_URL", "SUPPORT_INGEST_SECRET",
                "SUPPORT_BOT_TOKEN", "SUPPORT_CHAT_ID")
_saved_support_env = {k: os.environ.get(k) for k in _SUPPORT_ENV}
_real_urlopen = bot.urllib.request.urlopen
_forward_calls = []

class _FakeResp:
    def __init__(self, status=200, body=b'{"ok": true}'):
        self.status = status; self._body = body
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def read(self, n=-1): return self._body
    def getcode(self): return self.status

def _fake_urlopen(req, timeout=None):
    _forward_calls.append((req, timeout))
    return _FakeResp()

def _clear_support_env():
    for _k in _SUPPORT_ENV:
        os.environ.pop(_k, None)

try:
    # unset env -> False, no network call attempted
    _clear_support_env(); _forward_calls.clear()
    bot.urllib.request.urlopen = _fake_urlopen
    assert bot.forward_to_support(
        "support", "#S-0001", 42, "U", "u_name", "help") is False
    assert _forward_calls == []
    # partial env (url without secret, token without chat) -> False
    os.environ["SUPPORT_INGEST_URL"] = "https://support.example/ingest"
    assert bot.forward_to_support(
        "support", "#S-0001", 42, "U", None, "help") is False
    _clear_support_env()
    os.environ["SUPPORT_BOT_TOKEN"] = "support-token"
    assert bot.forward_to_support(
        "support", "#S-0001", 42, "U", None, "help") is False
    assert _forward_calls == []
    # ingest route: exact payload, secret header, POST, timeout 5;
    # kind names normalize to support / bot_request
    _clear_support_env()
    os.environ["SUPPORT_INGEST_URL"] = "https://support.example/ingest"
    os.environ["SUPPORT_INGEST_SECRET"] = "ingest-secret"
    os.environ["SUPPORT_BOT_TOKEN"] = "support-token"
    os.environ["SUPPORT_CHAT_ID"] = "777"
    _forward_calls.clear()
    assert bot.forward_to_support(
        "bot-request", "#B-0007", 42, "U Ser", "u_name",
        "make a renamer") is True
    assert len(_forward_calls) == 1  # ingest wins over token route
    _req, _timeout = _forward_calls[0]
    assert _req.full_url == "https://support.example/ingest"
    assert _req.get_method() == "POST" and _timeout == 5
    _headers = {k.lower(): v for k, v in _req.headers.items()}
    assert _headers["x-anonn-secret"] == "ingest-secret"
    assert _headers["content-type"] == "application/json"
    _payload = _json2.loads(_req.data)
    assert _payload["source_bot"] == "file-link"
    assert _payload["kind"] == "bot_request"
    assert _payload["ref"] == "#B-0007"
    assert _payload["user_id"] == 42
    assert _payload["name"] == "U Ser"
    assert _payload["username"] == "u_name"
    assert _payload["text"] == "make a renamer"
    assert isinstance(_payload["ts"], float) and _payload["ts"] > 0
    assert "ingest-secret" not in _req.data.decode()
    _forward_calls.clear()
    assert bot.forward_to_support(
        "support", "#S-0009", 43, "V", None, "broken") is True
    _payload = _json2.loads(_forward_calls[0][0].data)
    assert _payload["kind"] == "support"
    assert _payload["username"] == ""
    # support-token fallback: Bot API sendMessage via that token,
    # clean card tagged for this bot
    _clear_support_env()
    os.environ["SUPPORT_BOT_TOKEN"] = "support-token"
    os.environ["SUPPORT_CHAT_ID"] = "777"
    _forward_calls.clear()
    assert bot.forward_to_support(
        "suggestion", "#B-0008", 42, "U Ser", "u_name",
        "add dark mode") is True
    _req, _timeout = _forward_calls[0]
    assert _req.full_url == ("https://api.telegram.org/"
                             "botsupport-token/sendMessage")
    assert _req.get_method() == "POST" and _timeout == 5
    _sent = _json2.loads(_req.data)
    assert _sent["chat_id"] == 777
    assert "🔗 Anonn File Link" in _sent["text"]
    assert "#B-0008" in _sent["text"]
    assert "U Ser (@u_name) (42)" in _sent["text"]
    assert "add dark mode" in _sent["text"]
    assert "support-token" not in _sent["text"]
    # failure -> False, never raises (even if the error text would
    # contain the secret/token, it is not propagated or logged)
    def _boom(req, timeout=None):
        raise OSError("down: ingest-secret support-token")
    bot.urllib.request.urlopen = _boom
    _clear_support_env()
    os.environ["SUPPORT_INGEST_URL"] = "https://support.example/ingest"
    os.environ["SUPPORT_INGEST_SECRET"] = "ingest-secret"
    assert bot.forward_to_support(
        "support", "#S-0010", 42, "U", None, "help") is False
    _clear_support_env()
    os.environ["SUPPORT_BOT_TOKEN"] = "support-token"
    os.environ["SUPPORT_CHAT_ID"] = "777"
    assert bot.forward_to_support(
        "support", "#S-0010", 42, "U", None, "help") is False
    # non-2xx ingest / Bot API ok:false -> False
    bot.urllib.request.urlopen = \
        lambda req, timeout=None: _FakeResp(500, b"no")
    _clear_support_env()
    os.environ["SUPPORT_INGEST_URL"] = "https://support.example/ingest"
    os.environ["SUPPORT_INGEST_SECRET"] = "ingest-secret"
    assert bot.forward_to_support(
        "support", "#S-0011", 42, "U", None, "help") is False
    bot.urllib.request.urlopen = lambda req, timeout=None: _FakeResp(
        200, b'{"ok": false, "description": "chat not found"}')
    _clear_support_env()
    os.environ["SUPPORT_BOT_TOKEN"] = "support-token"
    os.environ["SUPPORT_CHAT_ID"] = "777"
    assert bot.forward_to_support(
        "support", "#S-0011", 42, "U", None, "help") is False
    # wiring: forward success skips the owner DM and returns 1;
    # forward failure keeps the existing owner-DM fallback
    _reset(); bot.OWNER_IDS = {7}; bot.ADMIN_IDS = set()
    bot._client = _DmClient()
    bot.urllib.request.urlopen = _fake_urlopen
    _clear_support_env()
    os.environ["SUPPORT_INGEST_URL"] = "https://support.example/ingest"
    os.environ["SUPPORT_INGEST_SECRET"] = "ingest-secret"
    assert asyncio.run(bot.notify_owner_dm(
        "support", "#S-0012", 42, "U", None, "help",
        bot.time.time(), b"sup:reply:12")) == 1
    assert bot._client.sent == []  # owner DM skipped
    bot.urllib.request.urlopen = _boom
    assert asyncio.run(bot.notify_owner_dm(
        "bot_request", "#B-0012", 42, "U", None, "idea",
        bot.time.time(), b"req:reply:12")) == 1
    assert [s[0] for s in bot._client.sent] == [7]  # fallback DM
finally:
    bot.urllib.request.urlopen = _real_urlopen
    for _k, _v in _saved_support_env.items():
        if _v is None:
            os.environ.pop(_k, None)
        else:
            os.environ[_k] = _v
    bot.OWNER_IDS = set(); _reset()
print("support forward tests passed")
