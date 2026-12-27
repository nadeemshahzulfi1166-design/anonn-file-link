# Anonn File Link — scale plan: 1000 users, all start at once (no queue)

Local-only batch, NOT deployed. Ask before deploying; one batched deploy.

## What changed in code
- No-queue gate: EVERY download starts immediately. 109 active /
  per-IP 4 / per-owner 8 are soft overload thresholds only: past
  them the download still starts and carries the warning
  "⚠️ Servers overloaded — download started, but speed will be
  slow." (link reply, watch-page banner, `X-Anonn-Warning`
  header, `/status`). Nothing waits, nothing is rejected for load.
- Multi-token pool: least-loaded lane selection, per-token cap 8
  active, lane slot released exactly once (even on early close).
- Adaptive chunk/prefetch: <=8 active = 1 MiB x5 buffered (fast);
  109 = 256 KiB x2; 1000 = 32 KiB serial (~64 KiB/download,
  ~64 MiB total), so 1000 slow clients share bandwidth instead of
  OOM-killing a 512 MB host. Least-loaded token lane per download.
- First-byte timeout 25 s (was: headers held up to 300 s — the
  observed "0 bytes in 30 s while /health answers" hang). FloodWait
  sleep-before-retry capped at 10 s (was 60 s).
- Archive detection: extension wins over mime. `.img.xz` labelled
  `application/zip` no longer gets ZIP Preview; real `.zip` does.
- `/status` JSON + `/health` detail: active/overloaded downloads,
  warning state, token lanes configured/connected/healthy and
  per-lane loads. No secrets.

## Honest math
- 1000 registered users: fine anywhere. Users are cheap; bandwidth
  is the cost.
- 109 simultaneous BIG downloads: each Telegram bot token sustains
  roughly 10-15 MiB/s of MTProto fetch in good conditions, and the
  host must push the same bytes out. 109 x even 1 MiB/s each =
  ~109 MiB/s = ~870 Mbit/s sustained egress. At 5 MiB/s each it is
  ~4.4 Gbit/s. No free host gives that.
- Render free (512 MB, shared CPU, ~100 GB/mo bandwidth class):
  code now starts everything and degrades by speed, but realistically
  serves ~2-5 fast big downloads or ~10-30 slow ones before
  bandwidth/CPU saturate. It degrades gracefully (warning + slow),
  not hang/OOM. It cannot do true 109.
- True 109 needs, roughly: 14+ bot tokens (109 / 8 per token),
  a host with >=2-4 vCPU, >=2-4 GB RAM, and >=1 Gbit/s unmetered
  (or multi-TB) egress — e.g. Oracle A1 2/12 (10 TB/mo egress)
  gets closest for free IF capacity lands; otherwise a paid VPS
  in that class. Even then per-user speed = host egress / 109.

## Free worker-split option
Run N copies of this same code on N free hosts (Render/Koyeb/etc.),
each with its OWN main token + a few EXTRA_BOT_TOKENS, all sharing
the same LINK_SECRET so links verify everywhere. Point the public
domain at a round-robin/DNS or a tiny redirector that spreads
`/d/` requests across workers. Each worker adds its own bandwidth
+ token lanes; 5 workers x ~20-30 slow downloads each approaches
109 slow downloads. Caveats: free hosts sleep (keepalive needed),
bandwidth caps per host still apply, logs/store diverge per worker
(permanent log repo is shared, local store is not), and creating
many BotFather bots/host accounts must stay within each provider's
terms — do not multi-account to evade limits.

## Env vars to paste later (values only where non-secret)
Already live: TELEGRAM_BOT_TOKEN, TELEGRAM_API_ID,
TELEGRAM_API_HASH, PUBLIC_BASE_URL, ADMIN_USER_IDS,
GITHUB_LOG_TOKEN, SUPPORT_INGEST_URL, SUPPORT_INGEST_SECRET.
New/optional for scale:
- EXTRA_BOT_TOKENS=<comma-separated extra bot tokens> (secret)
- LINK_SECRET=<same value on every worker> (secret, recommended)
- DL_MAX_CONCURRENT=109
- DL_MAX_PER_IP=4
- DL_MAX_PER_USER=8
- DL_PER_TOKEN_CONCURRENT=8
- DL_FIRST_BYTE_TIMEOUT=25
- TRUST_PROXY_HEADERS=1 (only behind Render's trusted proxy)

## Deploy checklist (one batched deploy, after user approval)
1. Push bot.py + tests + .env.example + this file together.
2. Render: set env above (EXTRA_BOT_TOKENS only if extra bots exist).
3. Manual Deploy once; watch logs for pool lanes connecting.
4. Verify /health 200, /status shows downloads+tokens.
5. Test: small file link, big file link first-byte <25 s or clean
   overload warning past 109, Range seek, .zip preview yes.
6. Load smoke: ~20 parallel curl range downloads, watch /status.
