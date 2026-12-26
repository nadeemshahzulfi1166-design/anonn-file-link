# Quil — Claude Telegram Bot

A personal-assistant Telegram bot powered by the Claude API. Zero
third-party dependencies — Python 3.10+ standard library only.

Features: per-chat conversation memory, `/start`, `/reset`, `/help`,
typing indicator, long-reply splitting, optional user allowlist.

## Setup

1. **Create the bot:** message [@BotFather](https://t.me/BotFather) on
   Telegram → `/newbot` → copy the token.
2. **Get a Claude API key:** [console.anthropic.com](https://console.anthropic.com)
   → API Keys. Note: this is pay-per-token billing, separate from a
   claude.ai subscription.
3. **Configure:**

   ```bash
   cp .env.example .env   # then fill in both secrets
   ```

4. **Run:**

   ```bash
   export $(grep -v '^#' .env | xargs)
   python3 bot.py
   ```

## Deploy

The bot uses long polling, so it runs anywhere that stays online —
no public URL or webhook needed.

- **Render:** push this repo, create a *Background Worker* from
  `render.yaml`, set the two secret env vars in the dashboard.
- **Railway / Fly.io / a VPS:** use the included `Dockerfile`.
- **Your phone (Termux):** `pkg install python`, clone, set env vars,
  run. Works until Android kills it — enable wake lock and exempt
  Termux from battery optimization.

## Configuration

| Variable | Required | Default |
|---|---|---|
| `TELEGRAM_BOT_TOKEN` | yes | — |
| `ANTHROPIC_API_KEY` | yes | — |
| `CLAUDE_MODEL` | no | `claude-sonnet-5-6` |
| `MAX_TOKENS` | no | `1024` |
| `HISTORY_LIMIT` | no | `20` |
| `ALLOWED_USER_IDS` | no | everyone |
| `SYSTEM_PROMPT` | no | Quil persona |
| `DATA_FILE` | no | `data.json` |

Never commit real tokens or keys — `.env` and `data.json` are gitignored.
