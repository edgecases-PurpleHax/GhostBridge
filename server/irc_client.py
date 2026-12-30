import asyncio

import config

state = {"nick": config.NICK, "stop": False}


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


async def connect_once(outbox):
    ssl_ctx = None
    if config.USE_TLS:
        import ssl
        ssl_ctx = ssl.create_default_context()

    reader, writer = await asyncio.open_connection(config.SERVER, config.PORT, ssl=ssl_ctx)
    print(f"[conn] connected to {config.SERVER}:{config.PORT}")

    async def sender():
        while True:
            line = (await outbox.get()).replace("\r", "").replace("\n", "").replace("\0", "")
            writer.write(f"{line}\r\n".encode("utf-8"))
            await writer.drain()
            if config.VERBOSE:
                shown = "PRIVMSG NickServ :IDENTIFY ****" \
                    if line.upper().startswith("PRIVMSG NICKSERV :IDENTIFY") else line
                print(f">> {shown}")

    send_task = asyncio.create_task(sender())
    await outbox.put(f"NICK {config.NICK}")
    await outbox.put(f"USER {config.USERNAME} 0 * :{config.REALNAME}")

    try:
        while True:
            raw = await reader.readline()
            if not raw:
                raise ConnectionError("server closed the connection")
            line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
            if not line:
                continue
            if config.VERBOSE:
                print(f"<< {line}")
            await handle(line, outbox)
    finally:
        send_task.cancel()
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def handle(line, outbox):
    prefix, command, params = parse(line)

    if command == "PING":
        await outbox.put(f"PONG :{params[-1] if params else ''}")
        return

    if command == "001":
        state["nick"] = params[0] if params else config.NICK
        if config.NICKSERV_PASSWORD:
            await outbox.put(f"PRIVMSG NickServ :IDENTIFY {config.NICKSERV_PASSWORD}")
        for ch in config.CHANNELS:
            await outbox.put(f"JOIN {ch}")
        print(f"[ready] online as {state['nick']} - waiting for DMs. "
              f"commands: msg <target> <text> | join #chan | part #chan | raw <line> | quit")
        return

    if command == "433":
        alt = f"{state['nick']}_"
        print(f"[warn] nick in use, retrying as {alt}")
        state["nick"] = alt
        await outbox.put(f"NICK {alt}")
        return

    if command == "PRIVMSG":
        target = params[0] if params else ""
        text = params[1] if len(params) > 1 else ""
        if target == state["nick"]:
            print(f"[DM] <{nick_of(prefix)}> {text}")
        else:
            print(f"[{target}] <{nick_of(prefix)}> {text}")
        return

    if command == "JOIN":
        print(f"[join] {nick_of(prefix)} -> {params[0] if params else ''}")
        return

    if command == "NOTICE":
        print(f"[notice] {params[1] if len(params) > 1 else ''}")
        return


async def console(outbox):
    while not state["stop"]:
        try:
            cmd = (await asyncio.to_thread(input, "")).strip()
        except (EOFError, RuntimeError):
            return
        if not cmd:
            continue
        low = cmd.lower()
        if low in ("quit", "exit"):
            state["stop"] = True
            await outbox.put("QUIT :bye")
        elif low.startswith("join "):
            await outbox.put(f"JOIN {cmd[5:].strip()}")
        elif low.startswith("part "):
            await outbox.put(f"PART {cmd[5:].strip()}")
        elif low.startswith("msg "):
            target, _, text = cmd[4:].strip().partition(" ")
            if target and text:
                await outbox.put(f"PRIVMSG {target} :{text}")
                print(f"[{target}] <{state['nick']}> {text}")
            else:
                print("usage: msg <target> <text>")
        elif low.startswith("raw "):
            await outbox.put(cmd[4:])
        else:
            print("commands: msg <target> <text> | join #chan | part #chan | raw <line> | quit")


async def run():
    outbox = asyncio.Queue()
    asyncio.create_task(console(outbox))
    while not state["stop"]:
        try:
            await connect_once(outbox)
        except (ConnectionError, OSError) as e:
            print(f"[conn] lost: {e}")
        if state["stop"]:
            break
        print(f"[conn] reconnecting in {config.RECONNECT_DELAY}s")
        await asyncio.sleep(config.RECONNECT_DELAY)
    print("[exit] stopped")


if __name__ == "__main__":
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        print("\n[exit] bye")
