import asyncio
import hmac
import json
import time
from collections import deque
from pathlib import Path

import websockets
from websockets.datastructures import Headers
from websockets.http11 import Response

import config

CLIENT_DIR = (Path(__file__).resolve().parent.parent / "client").resolve()
_LOCAL_HOSTS = ("127.0.0.1", "localhost", "::1")


# ---------------- IRC line protocol ----------------

def parse(line):
    if line.startswith("@"):
        _, _, line = line[1:].partition(" ")
    prefix = ""
    if line.startswith(":"):
        prefix, _, line = line[1:].partition(" ")
    if " :" in line:
        head, _, trailing = line.partition(" :")
        params = head.split()
        params.append(trailing)
    else:
        params = line.split()
    command = params[0].upper() if params else ""
    return prefix, command, params[1:]


def nick_of(prefix):
    return prefix.split("!", 1)[0]


def valid_target(s):
    # a nick or channel name: non-empty, no whitespace/comma/control/surrogate, no leading ':'
    return bool(s) and not s.startswith(":") and all(
        c not in " \r\n\0," and ord(c) >= 32 and not (0xD800 <= ord(c) <= 0xDFFF) for c in s)


def sanitize_line(line):
    # an IRC line is a single CRLF-terminated line; strip any embedded terminators
    return line.replace("\r", "").replace("\n", "").replace("\0", "")


def redact_outbound(line):
    # never log outbound message bodies (covers NickServ/ChanServ creds and DM privacy)
    up = line.upper()
    if up.startswith("PRIVMSG ") or up.startswith("NOTICE "):
        verb, _, rest = line.partition(" ")
        target, _, _body = rest.partition(" ")
        return f"{verb} {target} :<...>"
    return line


# ---------------- shared state ----------------

class Hub:
    def __init__(self):
        self.outbox = asyncio.Queue()          # raw IRC lines to send
        self.clients = set()                   # authenticated browser websockets
        self.backlog = deque(maxlen=config.BACKLOG)
        self.nick = config.NICK

    async def broadcast(self, event):
        self.backlog.append(event)
        if not self.clients:
            return
        data = json.dumps(event)
        dead = []
        for ws in self.clients:
            try:
                await ws.send(data)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.clients.discard(ws)


# ---------------- IRC side ----------------

async def irc_task(hub):
    while True:
        try:
            await irc_connect(hub)
        except (ConnectionError, OSError) as e:
            print(f"[conn] lost: {e}")
            await hub.broadcast({"type": "status", "text": f"disconnected: {e}"})
        print(f"[conn] reconnecting in {config.RECONNECT_DELAY}s")
        await asyncio.sleep(config.RECONNECT_DELAY)


async def irc_connect(hub):
    ssl_ctx = None
    if config.USE_TLS:
        import ssl
        ssl_ctx = ssl.create_default_context()

    reader, writer = await asyncio.open_connection(config.SERVER, config.PORT, ssl=ssl_ctx)
    print(f"[conn] connected to {config.SERVER}:{config.PORT}")
    await hub.broadcast({"type": "status", "text": f"connected to {config.SERVER}"})

    async def sender():
        while True:
            raw = await hub.outbox.get()
            try:
                line = sanitize_line(raw)
                data = f"{line}\r\n".encode("utf-8", "replace")
            except Exception as e:                      # a single bad line must not kill sending
                print(f"[send] dropped unencodable line: {e}")
                continue
            try:
                writer.write(data)
                await writer.drain()
            except (ConnectionError, OSError) as e:      # end sender; read loop forces reconnect
                print(f"[send] connection error: {e}")
                return
            if config.VERBOSE:
                print(f">> {redact_outbound(line)}")

    send_task = asyncio.create_task(sender())
    await hub.outbox.put(f"NICK {config.NICK}")
    await hub.outbox.put(f"USER {config.USERNAME} 0 * :{config.REALNAME}")

    try:
        while True:
            if send_task.done():                         # sender died (write error) -> reconnect
                raise ConnectionError("sender task ended")
            raw = await reader.readline()
            if not raw:
                raise ConnectionError("server closed the connection")
            line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
            if not line:
                continue
            if config.VERBOSE:
                print(f"<< {line}")
            await handle_irc(line, hub)
    finally:
        send_task.cancel()
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def handle_irc(line, hub):
    prefix, command, params = parse(line)

    if command == "PING":
        await hub.outbox.put(f"PONG :{params[-1] if params else ''}")
        return

    if command == "001":
        hub.nick = params[0] if params else config.NICK
        if config.NICKSERV_PASSWORD:
            await hub.outbox.put(f"PRIVMSG NickServ :IDENTIFY {config.NICKSERV_PASSWORD}")
        for ch in config.CHANNELS:
            await hub.outbox.put(f"JOIN {ch}")
        print(f"[ready] online as {hub.nick}")
        await hub.broadcast({"type": "status", "text": f"online as {hub.nick}"})
        return

    if command == "433":
        alt = f"{hub.nick}_"
        print(f"[warn] nick in use, retrying as {alt}")
        hub.nick = alt
        await hub.outbox.put(f"NICK {alt}")
        return

    if command == "PRIVMSG":
        target = params[0] if params else ""
        text = params[1] if len(params) > 1 else ""
        sender_nick = nick_of(prefix)
        is_dm = target == hub.nick
        print(f"[{'DM' if is_dm else target}] <{sender_nick}> {text}")
        await hub.broadcast({
            "type": "dm" if is_dm else "msg",
            "from": sender_nick,
            "target": target,
            "text": text,
            "ts": time.time(),
        })
        return

    if command in ("JOIN", "PART"):
        who = nick_of(prefix)
        chan = params[0] if params else ""
        if who == hub.nick:
            await hub.broadcast({
                "type": "joined" if command == "JOIN" else "parted",
                "channel": chan, "ts": time.time(),
            })
        else:
            await hub.broadcast({
                "type": "status", "channel": chan,
                "text": f"{who} {command.lower()} {chan}",
            })
        return

    if command == "INVITE":
        channel = params[-1] if params else ""
        print(f"[invite] {nick_of(prefix)} -> {channel}")
        await hub.broadcast({
            "type": "invite",
            "from": nick_of(prefix),
            "channel": channel,
            "ts": time.time(),
        })
        return

    if command == "NOTICE":
        print(f"[notice] {params[1] if len(params) > 1 else ''}")
        return


# ---------------- Web side (serves client page + WebSocket) ----------------

def serve_static(path):
    # Fixed map only: no user-controlled path ever reaches the filesystem.
    p = path.split("?", 1)[0]
    if p in ("/", "/index.html"):
        f = CLIENT_DIR / "index.html"
        if f.is_file():
            return 200, "OK", f.read_bytes(), "text/html; charset=utf-8"
    return 404, "Not Found", b"not found\n", "text/plain"


def process_request(connection, request):
    path = request.path
    if path == "/ws" or path.startswith("/ws?"):
        return None  # let the WebSocket handshake proceed
    status, reason, body, ctype = serve_static(path)
    headers = Headers()
    headers["Content-Type"] = ctype
    headers["Content-Length"] = str(len(body))
    headers["Connection"] = "close"
    return Response(status, reason, headers, body)


async def authenticate(ws):
    """Return True if the client passed the shared-token check (or auth is off)."""
    if not config.AUTH_TOKEN:
        return True
    try:
        await ws.send(json.dumps({"type": "auth_required"}))
        raw = await asyncio.wait_for(ws.recv(), timeout=30)
        data = json.loads(raw)
        return data.get("type") == "auth" and hmac.compare_digest(
            str(data.get("token", "")), config.AUTH_TOKEN)
    except Exception:
        return False


async def ws_handler(ws, hub):
    if not await authenticate(ws):
        try:
            await ws.close(code=4001, reason="auth failed")
        except Exception:
            pass
        print("[web] rejected a browser (bad/missing token)")
        return

    hub.clients.add(ws)
    print(f"[web] browser connected ({len(hub.clients)} total)")
    try:
        await ws.send(json.dumps({"type": "backlog_start"}))
        for evt in list(hub.backlog):
            await ws.send(json.dumps(evt))
        await ws.send(json.dumps({"type": "backlog_end"}))
    except Exception:
        pass
    await ws.send(json.dumps({"type": "status", "text": f"web client connected (nick: {hub.nick})"}))
    try:
        async for raw in ws:
            try:
                data = json.loads(raw)
            except Exception:
                continue
            kind = data.get("type")
            if kind == "send":
                target = str(data.get("target", "")).strip()
                text = str(data.get("text", ""))
                if valid_target(target) and text:
                    await hub.outbox.put(f"PRIVMSG {target} :{text}")
                    await hub.broadcast({
                        "type": "msg" if target.startswith("#") else "dm",
                        "from": hub.nick,
                        "target": target,
                        "text": text,
                        "ts": time.time(),
                    })
            elif kind == "join":
                ch = str(data.get("channel", "")).strip()
                if valid_target(ch):
                    await hub.outbox.put(f"JOIN {ch}")
            elif kind == "part":
                ch = str(data.get("channel", "")).strip()
                if valid_target(ch):
                    await hub.outbox.put(f"PART {ch}")
    finally:
        hub.clients.discard(ws)
        print(f"[web] browser disconnected ({len(hub.clients)} total)")


async def main():
    hub = Hub()

    if not config.AUTH_TOKEN and config.WEB_HOST not in _LOCAL_HOSTS:
        print(f"[FATAL] WEB_HOST is {config.WEB_HOST} (not local) but GHOSTBRIDGE_AUTH_TOKEN is "
              "not set. Refusing to expose an unauthenticated WebSocket. Set the token and retry.")
        return
    if config.AUTH_TOKEN:
        print("[info] WebSocket auth is ON (shared token required)")
    else:
        print(f"[info] AUTH_TOKEN not set (local dev); WebSocket is unauthenticated on {config.WEB_HOST}")

    origins = getattr(config, "ALLOWED_ORIGINS", None)
    if not origins:   # never fall back to allow-any; default to local loopback origins
        origins = [f"http://127.0.0.1:{config.WEB_PORT}", f"http://localhost:{config.WEB_PORT}"]
    print(f"[info] Origin allowlist: {origins}")

    handler = lambda *a: ws_handler(a[0], hub)
    async with websockets.serve(handler, config.WEB_HOST, config.WEB_PORT,
                                process_request=process_request, origins=origins):
        print(f"[web] serving client + ws on http://{config.WEB_HOST}:{config.WEB_PORT}  (ws at /ws)")
        await irc_task(hub)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[exit] bye")
