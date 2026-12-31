# AnonChat

A lightweight, open-source, anonymous group chat web app built with **FastAPI WebSockets** and vanilla HTML/CSS/JS. No logins, no databases, no DMs—just share a room link.

## Features
- Dynamic rooms via URL (`/room/your-room-name`)
- Optional disposable session nicknames or random aliases
- Real-time messaging with `@mention` highlighting
- Automatic 24-hour room expiration in memory
- Built-in rate limiting (5 messages / 3 seconds) and 500-user room cap

## Run Locally
```bash
python -m venv venv
# Windows (PowerShell):
.\venv\Scripts\activate
# macOS / Linux:
# source venv/bin/activate

python -m pip install -r requirements.txt
fastapi dev main.py