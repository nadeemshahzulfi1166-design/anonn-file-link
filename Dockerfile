FROM python:3.12-slim
WORKDIR /app
# Unbuffered: logs (incl. crash traces) reach the host immediately,
# not in a buffer lost on SIGKILL/OOM.
ENV PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY bot.py botapi10.py miniapp.html ./
# Graceful shutdown: the bot handles SIGTERM (flush store + permanent
# log, disconnect cleanly). Give it time before SIGKILL, e.g.
# `docker stop -t 30` / compose `stop_grace_period: 30s`.
STOPSIGNAL SIGTERM
# /health is 200 only when Telegram is connected AND the event-loop
# heartbeat is fresh (503 otherwise), so this catches a wedged bot,
# not just a dead HTTP server. Pair with an auto-restart policy:
# `docker run --restart unless-stopped ...` (or compose
# `restart: unless-stopped`); HEALTHCHECK alone never restarts.
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
  CMD python3 -c "import os,urllib.request; urllib.request.urlopen('http://127.0.0.1:'+os.environ.get('PORT','8080')+'/health', timeout=4)" || exit 1
CMD ["python3", "bot.py"]
