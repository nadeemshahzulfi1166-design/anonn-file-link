# Anonn File Link ⚡ File to Direct Link & Stream

**[@anonn_file_link_bot](https://t.me/anonn_file_link_bot?start=src_readme)** — send any
Telegram file (≤2 GB), get a **direct download + stream link** instantly.
Built to beat the dead / force-subscribe file-to-link bots:

- 🚫 **No force-subscribe wall**, no re-upload, **no expiry by default**
- 🎬 **Watch page** for video (VLC/MX) · 🎵 batch **playlist + .m3u**
- 🔐 Optional **password / expiry** links · 📊 **download counts** · 🚫 **revoke/restore**
- 📣 **Channels:** auto Download/Watch buttons on new file posts
- 📂 **Inner-ZIP preview:** link single files inside a ZIP, no extraction
- 👆 Button-first: just send a file — no commands to learn

Zero-storage, FileToLink-style: the file stays on Telegram's
servers, the bot stores only metadata, and this server streams the file
from Telegram on demand via **MTProto** (Telethon) when the link is
opened — with Range support for seeking/resume. No download-then-
reupload, and no 20 MB Bot API limit: files up to **2 GB** work.
Links are HMAC-signed; the bot token never appears in them.

Optional extra: Claude chat replies (`ANTHROPIC_API_KEY`).

## BotFather copy (apply manually — username unchanged)

Canonical strings live in `bot.py` (`BOT_DISPLAY_NAME`,
`BOTFATHER_DESCRIPTION`, `BOTFATHER_ABOUT`, `BOT_COMMANDS`,
`SOURCE_LINKS`); keep this section in sync. Nothing auto-applies on deploy.

- **Display name (suggestion):** `Anonn File Link ⚡ File to Direct Link & Stream`
- **Description (420/512):** Send any file up to 2 GB → instant direct download + stream link. No force-subscribe wall, no re-upload, no expiry by default. Watch videos on a watch page (VLC/MX), batch files into a playlist + .m3u, add a password or expiry, see download counts, revoke anytime. Channels: auto Download/Watch buttons on file posts. ZIP? Preview inside and link single files without extracting. Just send a file — no commands to learn.
- **About (114/120):** File → direct download + stream link (≤2 GB). No force-sub, no expiry. Watch page, playlist/.m3u, revoke & counts.
- **Commands** (`/setcommands`, paste as-is; add `ai - Ask AI / summarize` only if `AI_API_KEY` is set):

  ```
  start - Send a file, get a direct download + stream link
  help - Tasks by button: batch, ZIP preview, password, channels
  mylinks - Your links, download counts, revoke/restore
  batch - Collect many files → playlist page + .m3u
  status - Your links, downloads/streams, rate limit
  enablechannel - Channel owners: auto Download/Watch buttons
  support - Message the admin (you get a ticket ID)
  terms - Terms of use
  paysupport - Payment help (this bot is free)
  ```

- **Tracked source links** (unique `?start=src_*` per surface; recorded
  first-touch + last-touch): share result `src_share_result`, share batch
  `src_share_batch`, landing `src_landing`, watch footer `src_watch`,
  playlist footer `src_playlist`, inline `src_inline`, guest `src_guest`,
  README `src_readme`. Cross-promo to unzip (relevant only):
  archive result `src_filelink_archive`, ZIP preview
  `src_filelink_zip_preview`, unsupported ZIP entry
  `src_filelink_zip_entry`, help-ZIP `src_filelink_help_zip`.
  Directory placeholders — use **only when actually submitting** there:
  `https://t.me/anonn_file_link_bot?start=src_dir_botsarchive`,
  `?start=src_dir_botlist`, `?start=src_dir_tgbots` (same bot URL).

## Setup

1. **Create the bot:** [@BotFather](https://t.me/BotFather) → `/newbot`,
   name it for its function (e.g. *Anonn File Link*), copy the token.
2. **Get API ID/hash:** [my.telegram.org](https://my.telegram.org) →
   API development tools → create an app.
3. **Configure:**

   ```bash
   cp .env.example .env   # fill in token + public URL
   ```

4. **Run:**

   ```bash
   pip install -r requirements.txt
   export $(grep -v '^#' .env | xargs)
   python3 bot.py
   ```

## Deploy

Needs a public HTTPS URL for the download links, so deploy as a web
service (long polling for updates + HTTP server for links, one process).

- **Render:** push this repo, create the service from `render.yaml`,
  set `TELEGRAM_BOT_TOKEN` in the dashboard, then set `PUBLIC_BASE_URL`
  to the service URL Render gives you and redeploy.
- **Railway / Fly.io / VPS:** use the included `Dockerfile`, expose
  `PORT`, set the same env vars.

## Configuration

| Variable | Required | Default |
|---|---|---|
| `TELEGRAM_BOT_TOKEN` | yes | — |
| `TELEGRAM_API_ID` | yes | — |
| `TELEGRAM_API_HASH` | yes | — |
| `PUBLIC_BASE_URL` | yes | — |
| `PORT` | no | `8080` |
| `LINK_SECRET` | no | derived from token |
| `ADMIN_USER_IDS` | owner /admin + support/request DMs (alias `OWNER_ID`) | — |
| `SUPPORT_INGEST_URL` + `SUPPORT_INGEST_SECRET` | no | forward support tickets + bot requests/suggestions to Anonn Support ingest (preferred) |
| `SUPPORT_BOT_TOKEN` + `SUPPORT_CHAT_ID` | no | fallback forward via Support bot `sendMessage` card; owner DM used if forwarding unset/fails |
| `GITHUB_LOG_TOKEN` (alias `LOG_TOKEN`) | permanent log | local-only |
| `GITHUB_LOG_REPO` (alias `LOG_REPO`) | permanent log | anonn-file-link-log |
| `SESSION_FILE` | no | `anonn` |
| `ANTHROPIC_API_KEY` | no | chat disabled |
| `CLAUDE_MODEL` | no | `claude-sonnet-5-6` |
| `ALLOWED_USER_IDS` | no | everyone |
| `DATA_FILE` | no | `data.json` |
| `EXTRA_BOT_TOKENS` | no | pool off (single bot) |
| `STREAM_CHUNK_BYTES` | no | `1048576` (1 MiB MTProto requests) |
| `STREAM_PREFETCH_CHUNKS` | no | `4` (`0` = serial writes) |
| `META_CACHE_MAX` / `META_CACHE_TTL` | no | `256` files / `600` s |
| `META_PREFETCH` | no | `1` (warm cache on link/watch/HEAD) |
| `HTTP_KEEPALIVE` | no | `1` (HTTP/1.1 persistent connections) |
| `HTTP_KEEPALIVE_TIMEOUT` / `HTTP_KEEPALIVE_MAX` | no | `30` s / `100` |
| `HTTP_STREAM_TIMEOUT` / `HTTP_TCP_NODELAY` | no | `120` s / `1` |
| `DL_MAX_CONCURRENT` / `DL_MAX_PER_IP` | no | `8` / `3` |
| `TG_CONNECTION_RETRIES` etc. | no | Telethon defaults |
| `SHUTDOWN_TIMEOUT` | no | `25` s graceful-drain budget |
| `HEALTH_STALE_SECONDS` | no | `75` s loop-heartbeat limit for `/health` |
| `DISK_MIN_FREE_MB` | no | `8` MiB free-disk reserve for store writes |
| `RSS_WARN_MB` / `RSS_MAX_MB` | no | `450` warn / `0` = never refuse downloads |
| `RECONNECT_MAX_DELAY` | no | `300` s reconnect-backoff cap |
| `PENDING_STATE_TTL` | no | `21600` s resume window for pending states |
| `RATE_LIMIT_FILES` / `RATE_WINDOW_SECONDS` | no | `30` files / `3600` s per user (admins exempt) |
| `RATE_BURST_LIMIT` / `RATE_BURST_WINDOW_SECONDS` | no | `20` / `60` s anti-spam burst cap (explicit `/batch` exempt) |
| `BROADCAST_MAX_PER_SEC` | no | `20` (clamped 1–25) |
| `BROADCAST_FLOOD_MAX_WAITS` | no | `5` FloodWait retries per recipient |

**Landing SEO:** `GET /` is the only indexable page (canonical/OG/Twitter
+ JSON-LD derived from `PUBLIC_BASE_URL`; FAQ on-page). `/robots.txt`
and `/sitemap.xml` are served too; signed download/watch/playlist and
password pages carry `noindex,nofollow` and are disallowed in robots.

**Broadcast safety:** compose → audience → preview (count/ETA/duplicate
warning) → final confirm screen → send. One send per admin at a time
(double-taps can't double-send), blocked users always excluded,
FloodWait retries are capped per recipient, and Stop/crash keeps the
remaining recipients checkpointed — Resume continues exactly where it
stopped, even after a restart. Every broadcast (incl. text + remaining)
stays in the permanent log.

**Admin analytics:** the panel shows today (PKT), 7-day sparkline with
week-over-week %, 30-day actives, top files by downloads/streams, open
tickets, blocked/revoked counts, failure kinds and the last broadcast.

Never commit real tokens or keys — `.env` and `data.json` are gitignored.

## Permanent log & retention (every log kept)

Set `LOG_TOKEN` (alias `GITHUB_LOG_TOKEN`) and `LOG_REPO` (alias
`GITHUB_LOG_REPO`, default `nadeemshahzulfi1166-design/anonn-file-link-log`)
to sync the admin log to a **private** GitHub repo — free-host disks wipe
on restart, the repo doesn't. Use a fine-grained token scoped to that
repo only, Contents read/write. Without `LOG_TOKEN` the log is local-only
(`data.json`) and dies with the disk.

**Every log entry is kept forever — there are no truncation caps.**
That covers the file `log`, `broadcasts`, `tickets`, `ai_log`, and the
`admin_log` audit trail (promote/demote/block/unblock, revoke/restore,
broadcast, ticket replies, admin file fetches — who did what to whom,
never message/prompt content). Admin screens only *display* the newest
few (pagination); storage keeps all of it.

GitHub's Contents API only returns file content up to ~1 MB, so history
is **archive-sharded**: when the `log.json` payload would exceed
~850 KB, the oldest entries of the log lists move into shard files in
the same private repo — `log-archive-<key>-0001.json`, `-0002`, …
(`<key>` = `log`/`broadcasts`/`tickets`/`ai_log`/`admin_log`) — chunked
oldest-first so early shards stay byte-stable and are never rewritten.
`log.json` keeps the newest tail plus `"_archives": [shard filenames]`.
Shards are written **before** `log.json`, so an interrupted sync can't
point at a missing shard; on startup the shards are fetched (filenames
validated against a strict pattern first), prepended to the tail, and
deduped, reconstructing the full history. If the permanent log can't be
loaded, sync refuses to overwrite it rather than risk losing history.


## Mini App

A Telegram Mini App dashboard is served by the bot itself at
`GET /miniapp`: your links with search, download/stream counts, and
revoke/restore. API: `GET /api/miniapp/me`, `GET /api/miniapp/links?q=&limit=&offset=`,
`POST /api/miniapp/revoke`. Auth is Telegram `initData` HMAC validation
(`X-Telegram-Init-Data` header); blocked users get 403, and only the
owner of a link can revoke it. Optional env:
`MINIAPP_INITDATA_MAX_AGE` (seconds, default 86400, clamped
60–86400; invalid values fall back to the default).

Enable it in BotFather: `/mybots` → bot → Bot Settings → Menu Button →
set URL to `https://<public-domain>/miniapp`.

## Optional AI (free, off by default)

Set `AI_API_KEY` to enable 🤖 **Summarize** on small text/PDF files
(≤5 MB) and `/ai <question>`. No key = feature completely hidden.
Provider-agnostic OpenAI-compatible client (`AI_BASE_URL`/`AI_MODEL`),
30 s timeout, daily caps (users 5/day, admins 100/day), admin log
counts calls only — prompts/answers are never logged. AI output is
labelled as possibly wrong; terms warn users not to submit sensitive
text (free tiers may use submitted content to improve their products).

**Recommended free provider (Dec 2026): Google Gemini via AI Studio**
— free key, no card; Flash-Lite models had the largest free daily
quota (~500 req/day on one checked project; verify yours in AI Studio,
limits are per-project and change). Defaults already point there:
`AI_BASE_URL=https://generativelanguage.googleapis.com/v1beta/openai`,
`AI_MODEL=gemini-3.5-flash-lite` — just add the key.
Alternatives: Groq (`https://api.groq.com/openai/v1`,
`openai/gpt-oss-20b`; free tier cut to ~100 req/day Dec 2026),
OpenRouter `:free` models (50/day, 1,000/day after a one-time $10
credit purchase), Cloudflare Workers AI (10k Neurons/day, needs
account-id URL). Hugging Face Inference is no longer free; Pollinations
keyless is ~100/day per IP with 45 s spacing — demo only.

## Inner-ZIP preview

Send a `.zip` and tap **📂 Preview Contents**: the bot reads only the
ZIP tail (End Of Central Directory, incl. ZIP64) + central directory
from Telegram via MTProto Range reads — never the whole archive —
and lists entries paginated (8/page) with 🔍 search. Tapping an entry
gives signed `/z/` (download) and `/zs/` (stream) links that
Range-read just that entry's compressed bytes and inflate on the fly
(stored + deflate only; CRC/size verified). Encrypted or
other-method (bzip2/lzma/zstd…) entries get a graceful pointer to
@anonn_unzip_bot. Guards: ≤5,000 entries listed, ≤16 MB directory,
≤2 GB per inner file, zip-bomb ratio block. Range requests on
deflated entries decompress-and-skip from the start, so seeking
works but costs server CPU proportional to the seek point. Revoking
the parent ZIP link also kills its inner links.

## Multi-token streaming pool (optional, off by default)

Extra bots as extra download lanes, spreading FloodWait/bandwidth
load across tokens. Downloads (incl. inner-ZIP streams) round-robin
across healthy lanes; a lane that fails before the first byte is
benched (60 s × consecutive failures, max 300 s) and that download
falls back to the main bot. Extra bots never receive updates or send
messages — streaming only. With no `EXTRA_BOT_TOKENS`, behavior is
exactly single-token as before.

Setup:

1. [@BotFather](https://t.me/BotFather) → `/newbot` per extra lane
   (e.g. *Anonn File Link 2*). No commands, description, or privacy
   changes needed — users never talk to these bots.
2. Set `EXTRA_BOT_TOKENS=token2,token3` (comma-separated) in the
   host env, next to `TELEGRAM_BOT_TOKEN`. Same
   `TELEGRAM_API_ID`/`TELEGRAM_API_HASH` are reused.
3. Redeploy **once** (batch changes — rapid restarts re-login every
   lane and can trip Telegram FloodWait; lane sessions are persisted
   encrypted in the private log repo when configured, like the main
   session, to avoid that).

How it works / caveats: the main bot still resolves each message
(fresh `file_reference`); an extra lane then downloads by document
location, since it isn't in the user's chat with the main bot. If
Telegram refuses a lane for a given file, that download silently
falls back to the main bot and the lane is benched — worst case is
today's single-token speed. Admin `/status` shows lane health when
the pool is configured. Keep tokens secret like the main one; never
commit them.

## Performance & connection tuning

Defaults are tuned; every knob is optional env (see the table
above), and none of this changes links, logs or counts:

- **Hot-file metadata cache** — resolved Telegram messages
  (media + `file_reference`) live in a bounded LRU
  (`META_CACHE_MAX` entries, `META_CACHE_TTL` seconds), so repeat
  Range requests — video seeking fires many — skip the
  `get_messages` round trip. Concurrent resolves of the same file
  share one in-flight call (single-flight), and a failure on a
  cached entry (stale `file_reference`) evicts it and retries once
  with a fresh resolve before any pool-lane benching/fallback.
  The cache is warmed for free when a link is created (the message
  is already in hand) and prefetched in the background on the
  watch page, playlist page and `HEAD` requests
  (`META_PREFETCH=0` disables warming; `META_CACHE_MAX=0` or
  `META_CACHE_TTL=0` disables the cache). Admin `/status` shows
  size/hits/misses/prefetches. In-memory only — never persisted to
  the permanent log. The inner-ZIP directory cache is the same
  bounded-LRU + single-flight shape (`ZIP_CACHE_MAX` /
  `ZIP_CACHE_TTL`, default 50 / 3600 s).
- **Faster Range streaming** — MTProto requests are 1 MiB
  (`STREAM_CHUNK_BYTES`, Telegram's `upload.getFile` maximum;
  values snap down to a power-of-two divisor of 1 MiB as Telegram
  requires), scaled down automatically for small Range probes and
  ZIP metadata reads so a 64 KiB probe doesn't fetch 1 MiB. A
  bounded prefetch pipeline (`STREAM_PREFETCH_CHUNKS`, default 4)
  fetches the next chunks while the current one is written to the
  client, instead of alternating fetch/write; its byte budget is
  the Range length, so it never reads past a closed Range's end.
  Worst-case buffer ≈ `(STREAM_PREFETCH_CHUNKS + 1) ×
  STREAM_CHUNK_BYTES` per download, × `DL_MAX_CONCURRENT`.
  File responses carry a strong `ETag`, and `If-Range` is honored:
  a stale validator gets a full `200`, never a wrong slice.
- **Keepalive / connections** — HTTP/1.1 persistent connections
  (`HTTP_KEEPALIVE`) so browsers, players and the host proxy reuse
  one connection across Range requests instead of TCP+TLS per
  chunk, with `Keep-Alive: timeout/max` advertised, `TCP_NODELAY`
  on client sockets, and the idle timeout restored after each
  stream. Truncated/errored bodies, unread request bodies and the
  per-connection request cap all close cleanly rather than corrupt
  the next response. Telethon connection behavior is tunable via
  `TG_CONNECTION_RETRIES`, `TG_RETRY_DELAY`, `TG_REQUEST_RETRIES`,
  `TG_FLOOD_SLEEP_THRESHOLD`, `TG_TIMEOUT` and
  `TG_AUTO_RECONNECT` (applied to the main client and every pool
  lane; defaults match Telethon's own).

## Bot API 10.x features (all OFF by default)

Raw HTTP Bot API layer in `botapi10.py` (Telethon/MTProto doesn't
expose these). Verified against core.telegram.org/bots/api:
Guest Mode 10.0 (`guest_message` + `answerGuestQuery`), ephemeral
group messages 10.2/10.3 (`ephemeral_message_parameters`), rich
messages 10.1 (`sendRichMessage`), private-chat topics 9.3/9.4
(`createForumTopic`), `setMySettings` 10.5 (inline, privacy off,
guest queries, topics + sidebar, bot-to-bot). Every path falls back
to the normal Telethon flow on failure.

Enable per feature (test one at a time on the live bot):

    SET_MY_SETTINGS_ON_START=1   # apply desired settings at boot
    GUEST_MODE_ENABLED=1         # poll guest_message only; mention
                                 # @bot replying to a file in any chat
    EPHEMERAL_REPLIES_ENABLED=1  # group link reply visible only to
                                 # the requester (file-link bot)
    RICH_MESSAGES_ENABLED=1      # rich tables: admin / MediaInfo /
                                 # archive preview list
    PRIVATE_TOPICS_ENABLED=1     # 🔗 My Links topic / per-job topic

Guest-mode caveat: the bot can't stream/extract a file from a chat
it isn't a member of, so the guest reply is a one-tap path into the
bot. Guest polling uses `getUpdates` with
`allowed_updates=["guest_message"]` — don't enable it if anything
else consumes this bot's Bot API updates or a webhook is set.

## Reliability (crash / restart / wedge hardening)

- **Exception isolation:** every Telegram handler (message / callback /
  inline), every HTTP request, and every background task (pool lanes,
  admin alerts, batch flushes, guest poll, watchdog) runs wrapped: a
  failure logs with traceback, counts as a failure, best-effort replies
  to the user, and the bot keeps serving the next update. One bad
  update or request can never kill the process.
- **Accurate `/health`:** `200` only when Telegram is connected *and*
  the event-loop watchdog heartbeat is fresh (`HEALTH_STALE_SECONDS`)
  *and* the bot is not shutting down; otherwise `503` with the reason.
  `render.yaml` sets `healthCheckPath: /health`; the `Dockerfile` has a
  matching `HEALTHCHECK`. Pair Docker with `--restart unless-stopped`
  (or compose `restart: unless-stopped`) — a healthcheck alone never
  restarts a container. On Render there is no restart-policy knob:
  Render restarts the process if it exits and on deploy, sending
  SIGTERM first. Keep exactly one instance (one Telegram session).
- **Graceful shutdown:** SIGTERM/SIGINT drains in-flight handlers and
  HTTP streams (bounded by `SHUTDOWN_TIMEOUT`, default 25 s — give the
  host at least that much SIGKILL grace, e.g. `docker stop -t 30`),
  snapshots pending state, flushes `data.json` and the permanent
  GitHub log synchronously, then disconnects pool lanes + main client
  and stops HTTP. A second signal forces fast exit.
- **Reconnect + FloodWait:** disconnects and transient connect
  failures retry forever with exponential backoff + jitter capped at
  `RECONNECT_MAX_DELAY`; FloodWait sleeps its stated seconds (clamped)
  at connect, pool-lane start, message resolve, download open, and
  broadcast. Fatal auth/config errors (bad token/API id) exit loudly
  instead of spinning. Permanent-log sync failures keep the dirty flag
  and retry with backoff — a failed sync is never silently dropped,
  and sync never overwrites a log it failed to load.
- **Pending state survives restarts:** batch collecting, password-set,
  support compose/reply, admin search, ZIP search, and broadcast
  compose states are snapshotted (serializable parts only, never a
  password) into the store and the permanent log, and restored on
  boot. Auto-batches whose window passed while down flush their
  summary after reconnect; expired/malformed entries drop cleanly.
  States without their own expiry resume within `PENDING_STATE_TTL`.
- **Boot record + crash-loop alert:** every boot timestamp persists in
  the permanent log (full history, like every log here) and admins get
  a restart DM; more than 3 boots in 10 minutes sends a crash-loop
  alert and an audit-log entry. Startup also cleans stale store temp
  files and runs a non-fatal self-check (env, store shape, disk/RSS,
  log-repo status) logged as one line.
- **Disk / memory guards:** store writes are atomic (tmp + fsync +
  rename + dir fsync), owner-only, and never raise — a disk-full or
  serialization failure marks the store dirty for watchdog retry while
  in-memory state and GitHub sync carry on; a corrupt `data.json` is
  preserved aside as `data.json.corrupt-<ts>`, never overwritten.
  Writes refuse below `DISK_MIN_FREE_MB` free (shutdown flush forces).
  New downloads refuse at the `RSS_MAX_MB` ceiling (if set) or a
  critically full disk; RSS/disk warnings log throttled. Existing
  caps (download semaphores, chunk/prefetch buffers, caches) unchanged.
