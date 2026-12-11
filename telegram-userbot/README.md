# Telegram application — Railway deployment scaffold

## Files
- `main.py` — paste your application code here.
- `requirements.txt` — Python dependencies.
- `Dockerfile` — installs FFmpeg and launches the app on Railway.
- `.gitignore` — keeps secrets and local session files out of Git.

## Deploy
1. Paste your complete Python application into `main.py`.
2. Push this folder to a **private** GitHub repository.
3. In Railway, choose **New Project → Deploy from GitHub Repo**.
4. Add these Railway Variables:
   - `API_ID`
   - `API_HASH`
   - `BOT_TOKEN`
   - `MONGO_URI`
   - `MONGO_DB` (for example: `userbot_dashboard`)
   - `OWNER_ID`
5. Deploy and inspect the service logs.

Do not commit `.env`, Telegram session files, bot tokens, API hashes, or MongoDB credentials.
Use messaging automation only in groups where you have permission and where recipients have opted in.
