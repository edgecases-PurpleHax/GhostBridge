import os

# GhostBridge server config TEMPLATE.
# Copy this file to config.py in the same folder, then edit the values below.
#
#   cp config.example.py config.py
#
# Then run the bridge from the server/ folder:  python bridge.py
# and open the web client at the URL it prints.

# --- IRC server to connect to ---
SERVER = "irc.example.net"   # e.g. irc.libera.chat, irc.2600.net, your own ircd
PORT = 6697                  # 6667 is usually plaintext, 6697 is usually TLS
USE_TLS = True               # True for a 6697-style TLS port, False for plaintext 6667

# --- identity: the nick this bridge appears as on IRC ---
NICK = "yournick"
USERNAME = "yournick"        # ident / USER field
REALNAME = "yournick"

# --- channels to auto-join on connect (empty list = none; join on demand from the UI) ---
CHANNELS = []

# --- NickServ password if your nick is registered; else leave None.
#     Set it via an env var rather than committing a secret:
#       export GHOSTBRIDGE_NICKSERV_PASSWORD=...        (Linux/macOS)
#       $env:GHOSTBRIDGE_NICKSERV_PASSWORD="..."        (Windows PowerShell)
NICKSERV_PASSWORD = os.environ.get("GHOSTBRIDGE_NICKSERV_PASSWORD") or None

# --- web server: serves BOTH the client page (/) and the WebSocket (/ws) on one port ---
WEB_HOST = "127.0.0.1"       # local only. For a live box, keep 127.0.0.1 and put nginx (TLS)
                             # in front (see deploy/). Set "0.0.0.0" only behind a firewall.
WEB_PORT = 8766

# --- WebSocket auth: shared secret the browser must present before it can connect.
#     None disables auth (LOCAL DEV ONLY). REQUIRED before exposing to any network.
#     Generate one:  python -c "import secrets; print(secrets.token_urlsafe(32))"
#     Set it via env: export GHOSTBRIDGE_AUTH_TOKEN=...
AUTH_TOKEN = os.environ.get("GHOSTBRIDGE_AUTH_TOKEN") or None

# --- allowed WebSocket origins (blocks cross-site WebSocket hijacking).
#     Defaults to the local loopback origins so dev works out of the box.
#     For a public/proxied deploy, set the exact origin the browser loads from:
#       ALLOWED_ORIGINS = ["https://bridge.example.com"]
ALLOWED_ORIGINS = [f"http://127.0.0.1:{WEB_PORT}", f"http://localhost:{WEB_PORT}"]

# --- behavior ---
RECONNECT_DELAY = 5          # seconds between reconnect attempts
VERBOSE = True               # print raw inbound IRC lines to stdout
BACKLOG = 200                # recent events replayed to a browser when it connects
