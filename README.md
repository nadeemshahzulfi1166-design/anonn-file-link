# Anonn File Link — Telegram File to Direct Link Bot

Send the bot a file on Telegram; it replies with a downloadable direct
link. **Zero-storage, FileToLink-style:** the file stays on Telegram's
servers, the bot stores only metadata, and this server streams the file
from Telegram on demand via **MTProto** (Telethon) when the link is
opened — with Range support for seeking/resume. No download-then-
reupload, and no 20 MB Bot API limit: files up to **2 GB** work.
Links are HMAC-signed; the bot token never appears in them.

Optional extras: Claude chat replies (`ANTHROPIC_API_KEY`), and URL
messages uploaded to GitHub Releases (`GITHUB_TOKEN` + `GITHUB_REPO`;
⚠️ public-repo assets are public to anyone with the link).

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
| `GITHUB_TOKEN` | for big files | — |
| `GITHUB_REPO` | for big files | — |
| `ANTHROPIC_API_KEY` | no | chat disabled |
| `CLAUDE_MODEL` | no | `claude-sonnet-5-6` |
| `ALLOWED_USER_IDS` | no | everyone |
| `DATA_FILE` | no | `data.json` |

Never commit real tokens or keys — `.env` and `data.json` are gitignored.
