# Quil File Link — Telegram File to Direct Link Bot

Send the bot a file on Telegram; it replies with a downloadable direct
link. The link is served by this same process with an HMAC signature —
the bot token never appears in it.

Zero third-party dependencies: Python 3.10+ standard library only.
Optional Claude chat replies to text messages if an Anthropic key is set.

> Limit: the standard Telegram Bot API only lets bots download Telegram
> attachments up to **20 MB**. For big files, send the bot a direct
> download URL instead: it downloads server-side and uploads to a
> **GitHub Release** (up to 2 GB per file), then replies with the
> GitHub direct link. Needs `GITHUB_TOKEN` (fine-grained PAT with
> Contents write on the repo) + `GITHUB_REPO=owner/repo`.
> ⚠️ Assets in a public repo are public to anyone with the link.

## Setup

1. **Create the bot:** [@BotFather](https://t.me/BotFather) → `/newbot`,
   name it for its function (e.g. *Quil File Link*), copy the token.
2. **Configure:**

   ```bash
   cp .env.example .env   # fill in token + public URL
   ```

3. **Run:**

   ```bash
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
