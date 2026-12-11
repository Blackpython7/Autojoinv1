"""
TELEGRAM USERBOT + CONTROL BOT DASHBOARD  (single file, MongoDB version)

Kya karta hai:
  * Userbot (aapka number): interval par messages bhejta hai, tag par 4-5 reply,
    kai group VC me join + mic ON (silent audio), auto-rejoin
  * Control Bot (BotFather wala bot): button dashboard se sab kuch operate karo
  * Sab settings + sessions MongoDB me save hote hain (restart / redeploy ke baad bhi rahenge)

Setup:
  pip install -U telethon py-tgcalls motor python-dotenv
  sudo apt install ffmpeg -y
  1) my.telegram.org -> API_ID, API_HASH
  2) @BotFather -> /newbot -> BOT_TOKEN
  3) MongoDB Atlas (free) -> connection string -> MONGO_URI
  4) neeche CONFIG bharo (ya environment variables set karo), phir:  python main.py
  5) Number + OTP daalo (pehli baar), phir apne bot me jaake /start dabao

Notes:
  * Pehli baar run par agar data.json mili to apne aap MongoDB me migrate ho jayegi.
  * Telethon session strings bhi MongoDB me save hoti hain, to dobara OTP nahi maangega
    (Heroku/Railway jaisi ephemeral hosting par bhi chalega).
"""
import asyncio
import json
import os
import random
import subprocess
import time

from motor.motor_asyncio import AsyncIOMotorClient
from telethon import Button, TelegramClient, events, utils
from telethon.errors import (
    MessageNotModifiedError,
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    SessionPasswordNeededError,
)
from telethon.sessions import StringSession
from pytgcalls import PyTgCalls
from pytgcalls.types import MediaStream
from dotenv import load_dotenv

from pathlib import Path
ENV_PATH = Path(__file__).resolve().parent / ".env"
load_dotenv(ENV_PATH, override=True)   # main.py wale folder ki .env padhta hai
print(f".env path: {ENV_PATH} | found: {ENV_PATH.exists()}")

# ====================== CONFIG ======================
API_ID = int(os.getenv("API_ID", "123456"))                      # my.telegram.org se
API_HASH = os.getenv("API_HASH", "your_api_hash")                # my.telegram.org se
BOT_TOKEN = os.getenv("BOT_TOKEN", "123456:ABC-your-bot-token")  # @BotFather se
MONGO_URI = os.getenv("MONGO_URI", "mongodb+srv://user:pass@cluster.mongodb.net/")
MONGO_DB = os.getenv("MONGO_DB", "userbot_dashboard")
OWNER_ENV = int(os.getenv("OWNER_ID", "0") or 0)   # aapka Telegram numeric ID (@userinfobot se)
OLD_DATA_FILE = "data.json"     # purani file (sirf migration ke liye)
SILENCE_FILE = "silence.ogg"
REPLY_MIN, REPLY_MAX = 4, 5     # tag par kitne reply
JOIN_GAP = (3, 6)               # har VC join ke beech gap (sec)
PAGE_SIZE = 8
# ====================================================

DEFAULT_DATA = {
    "running": True,
    "interval": 60,
    "chats": {},        # {"-100123": "Group Title"}
    "messages": ["Hello everyone 👋", "Kya chal raha hai?", "Active hu yahin 😄"],
    "replies": ["Haan bolo 🙂", "Ji, sun raha hu", "Bilkul!", "Achha, theek hai", "Sahi baat 👍"],
    "vc": [],           # jin VC me join hona hai (chat ids)
}

client = None       # userbot
bot = None          # control bot
calls = None
OWNER_ID = None

mongo = None
settings_col = None   # collection: settings  (_id = "config")
sessions_col = None   # collection: sessions  (_id = "user" / "bot")
save_lock = None
_bg_tasks = set()

data = {}
pending = {}        # owner ka next-message action
login = {}          # bot ke through login ka state: phone -> code -> password
login_done = None   # asyncio.Event, login hote hi set hota hai
logged_in = False
runtime = {
    "mode": "scheduled",        # scheduled | replying | cooldown
    "reply_count": 0,
    "reply_limit": 0,
    "cooldown_until": 0.0,
    "msg_index": 0,
    "reply_index": 0,
}


# ---------------- Storage (MongoDB) ----------------
async def init_db():
    global mongo, settings_col, sessions_col, save_lock
    if "user:pass@cluster.mongodb.net" in MONGO_URI or "xxxxx" in MONGO_URI:
        raise SystemExit(
            "❌ MONGO_URI abhi placeholder hai. .env me apna real Atlas connection string daalo "
            "(main.py ke same folder me, file ka naam exactly .env)."
        )
    # --- debug: URI ka username/host dikhata hai (password chhupa ke) ---
    try:
        from urllib.parse import urlsplit, unquote
        u = urlsplit(MONGO_URI)
        pw = unquote(u.password or "")
        print(f"[mongo] user={unquote(u.username or '')!r} host={u.hostname} pass_len={len(pw)}")
        if "<" in MONGO_URI or ">" in MONGO_URI:
            print("[mongo] ⚠️ URI me < > bache hain, hata do")
        if any(c in (u.password or "") for c in "@:/?#[]"):
            print("[mongo] ⚠️ password me special char hai, URL-encode karo ya simple password rakho")
    except Exception as e:
        print(f"[mongo] URI parse problem: {e} -> URI ka format galat hai")
    mongo = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    await mongo.admin.command("ping")          # connection check
    db = mongo[MONGO_DB]
    settings_col = db["settings"]
    sessions_col = db["sessions"]
    save_lock = asyncio.Lock()
    print("MongoDB connected ✅")


async def load_data():
    global data
    data = json.loads(json.dumps(DEFAULT_DATA))
    try:
        doc = await settings_col.find_one({"_id": "config"})
        if doc:
            doc.pop("_id", None)
            data.update(doc)
            return
        # Mongo me kuch nahi -> purani data.json se migrate karo
        if os.path.exists(OLD_DATA_FILE):
            with open(OLD_DATA_FILE, "r", encoding="utf-8") as f:
                data.update(json.load(f))
            print("data.json -> MongoDB migrate ho gaya")
        await _write_data(json.loads(json.dumps(data)))
    except Exception as e:
        print(f"[data load error] {e}")


async def _write_data(snapshot):
    async with save_lock:                      # lock FIFO hai -> order safe rahega
        try:
            await settings_col.replace_one(
                {"_id": "config"}, {"_id": "config", **snapshot}, upsert=True
            )
        except Exception as e:
            print(f"[mongo save error] {e}")


def save_data():
    """Sync jaisa call karo (handlers me jaise pehle), background me Mongo me likhta hai."""
    snapshot = json.loads(json.dumps(data))
    task = asyncio.get_running_loop().create_task(_write_data(snapshot))
    _bg_tasks.add(task)
    task.add_done_callback(_bg_tasks.discard)


async def load_session(name):
    doc = await sessions_col.find_one({"_id": name})
    return doc["string"] if doc else ""


async def store_session(name, tg_client):
    await sessions_col.replace_one(
        {"_id": name}, {"_id": name, "string": tg_client.session.save()}, upsert=True
    )


def target_ids():
    return [int(k) for k in data["chats"]]


# ---------------- Userbot: scheduler ----------------
async def scheduler():
    while True:
        await asyncio.sleep(1)
        if not data["running"]:
            continue

        if runtime["mode"] == "cooldown" and time.time() >= runtime["cooldown_until"]:
            runtime["mode"] = "scheduled"

        if runtime["mode"] != "scheduled" or not data["messages"] or not data["chats"]:
            continue

        text = data["messages"][runtime["msg_index"] % len(data["messages"])]
        runtime["msg_index"] += 1
        for chat_id in target_ids():
            try:
                await client.send_message(chat_id, text)
                await asyncio.sleep(random.uniform(1, 3))
            except Exception as e:
                print(f"[send error] {chat_id}: {e}")

        waited = 0
        while waited < data["interval"] and runtime["mode"] == "scheduled" and data["running"]:
            await asyncio.sleep(1)
            waited += 1


# ---------------- Userbot: tag / reply ----------------
async def on_tag(event):
    if not data["running"] or not event.mentioned:
        return
    if event.chat_id not in target_ids():
        return
    if runtime["mode"] == "cooldown" or not data["replies"]:
        return

    if runtime["mode"] == "scheduled":
        runtime["mode"] = "replying"
        runtime["reply_count"] = 0
        runtime["reply_limit"] = random.randint(REPLY_MIN, REPLY_MAX)

    if runtime["mode"] == "replying":
        await asyncio.sleep(random.uniform(2, 5))
        text = data["replies"][runtime["reply_index"] % len(data["replies"])]
        runtime["reply_index"] += 1
        await event.reply(text)
        runtime["reply_count"] += 1

        if runtime["reply_count"] >= runtime["reply_limit"]:
            runtime["mode"] = "cooldown"
            runtime["cooldown_until"] = time.time() + data["interval"]
            print("Reply limit reached -> cooldown, interval ke baad scheduled resume")


# ---------------- VC helpers ----------------
def make_silence():
    if os.path.exists(SILENCE_FILE):
        return
    subprocess.run(
        ["ffmpeg", "-y", "-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo",
         "-t", "60", "-c:a", "libopus", SILENCE_FILE],
        check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )


def silent_stream():
    return MediaStream(
        SILENCE_FILE,
        video_flags=MediaStream.Flags.IGNORE,
        ffmpeg_parameters="-stream_loop -1",
    )


async def vc_join(chat_id):
    await calls.play(chat_id, silent_stream())
    if chat_id not in data["vc"]:
        data["vc"].append(chat_id)
        save_data()


async def vc_leave(chat_id):
    if chat_id in data["vc"]:
        data["vc"].remove(chat_id)   # pehle hatao taaki watchdog rejoin na kare
        save_data()
    try:
        await calls.leave_call(chat_id)
    except Exception as e:
        print(f"[leave error] {chat_id}: {e}")


async def vc_watchdog():
    """Agar bot kisi VC se gir jaye to 60 sec me wapas join kar dega."""
    while True:
        await asyncio.sleep(60)
        try:
            current = calls.calls
            if asyncio.iscoroutine(current):
                current = await current
            current = set(current.keys())
        except Exception:
            continue
        for chat_id in list(data["vc"]):
            if chat_id not in current:
                try:
                    await calls.play(chat_id, silent_stream())
                    print(f"Rejoined VC: {chat_id}")
                except Exception as e:
                    print(f"[rejoin error] {chat_id}: {e}")
                await asyncio.sleep(random.uniform(*JOIN_GAP))


# ---------------- Dashboard UI helpers ----------------
def btn(text, cb):
    return Button.inline(text, cb.encode())


def main_menu():
    run_label = "⏸ Stop Bot" if data["running"] else "▶️ Start Bot"
    return [
        [btn("📊 Status", "status"), btn(run_label, "toggle_run")],
        [btn("⏱ Interval", "interval"), btn("📂 My Groups", "grp:0")],
        [btn("➕ Add Chat ID", "add_chat"), btn("🎯 Targets", "targets")],
        [btn("💬 Messages", "msgs"), btn("↩️ Replies", "reps")],
        [btn("🎙 VC Control", "vc:0")],
        [btn("🔄 Refresh", "menu")],
    ]


def back_row():
    return [btn("⬅️ Menu", "menu")]


def menu_text():
    state = "🟢 ON" if data["running"] else "🔴 OFF"
    return (
        "🤖 **Userbot Dashboard**\n\n"
        f"Bot: {state}\n"
        f"Interval: {data['interval']} sec\n"
        f"Target chats: {len(data['chats'])}\n"
        f"VC joined: {len(data['vc'])}\n"
        "DB: 🍃 MongoDB"
    )


def status_text():
    state = "🟢 ON" if data["running"] else "🔴 OFF"
    left = ""
    if runtime["mode"] == "cooldown":
        left = f" ({max(0, int(runtime['cooldown_until'] - time.time()))}s baad resume)"
    vc_names = [data["chats"].get(str(i), str(i)) for i in data["vc"]]
    return (
        "📊 **Status**\n\n"
        f"Bot: {state}\n"
        f"Mode: {runtime['mode']}{left}\n"
        f"Interval: {data['interval']} sec\n"
        f"Messages: {len(data['messages'])} | Replies: {len(data['replies'])}\n"
        f"Targets: {len(data['chats'])}\n"
        f"VC joined ({len(vc_names)}): " + (", ".join(vc_names) if vc_names else "none")
    )


def paged_list(items, page, item_prefix, nav_prefix, mark_fn):
    """items: [(chat_id, title)]. Returns buttons with pagination."""
    total_pages = max(1, (len(items) + PAGE_SIZE - 1) // PAGE_SIZE)
    page = max(0, min(page, total_pages - 1))
    chunk = items[page * PAGE_SIZE:(page + 1) * PAGE_SIZE]
    rows = [
        [btn(f"{mark_fn(cid)} {title[:32]}", f"{item_prefix}:{cid}:{page}")]
        for cid, title in chunk
    ]
    nav = []
    if page > 0:
        nav.append(btn("◀️ Prev", f"{nav_prefix}:{page - 1}"))
    nav.append(btn(f"{page + 1}/{total_pages}", "noop"))
    if page < total_pages - 1:
        nav.append(btn("Next ▶️", f"{nav_prefix}:{page + 1}"))
    rows.append(nav)
    return rows


async def show(event, text, buttons):
    try:
        await event.edit(text, buttons=buttons)
    except MessageNotModifiedError:
        pass


async def resolve_and_add(token):
    """ID / @username / link se chat resolve karke targets me add."""
    token = token.strip()
    key = int(token) if token.lstrip("-").isdigit() else token
    ent = await client.get_entity(key)
    cid = utils.get_peer_id(ent)
    title = getattr(ent, "title", None) or getattr(ent, "first_name", None) or str(cid)
    data["chats"][str(cid)] = title
    save_data()
    return cid, title


# ---------------- Control bot handlers ----------------
async def bot_start(event):
    if event.sender_id != OWNER_ID:
        await event.reply("⛔ Ye bot private hai.")
        return
    pending.clear()
    if not logged_in:
        await bot.send_message(event.chat_id, LOGIN_HELP)
        return
    await bot.send_message(event.chat_id, menu_text(), buttons=main_menu())


async def bot_text(event):
    """Owner ka text input (interval, chat ids, messages...)."""
    if event.sender_id != OWNER_ID or event.raw_text.startswith("/"):
        return
    if login.get("state"):
        await handle_login_input(event)
        return
    action = pending.get("action")
    if not action:
        return
    text = event.raw_text.strip()

    if action == "iv_custom":
        if text.isdigit() and int(text) >= 5:
            data["interval"] = int(text)
            save_data()
            pending.clear()
            await event.reply(f"✅ Interval = {text} sec", buttons=[back_row()])
        else:
            await event.reply("Number bhejo (minimum 5 sec).")

    elif action == "add_chat":
        tokens = text.replace(",", " ").split()
        ok, fail = [], []
        for t in tokens:
            try:
                cid, title = await resolve_and_add(t)
                ok.append(f"{title} ({cid})")
            except Exception as e:
                fail.append(f"{t}: {e}")
        pending.clear()
        msg = f"✅ Added: {len(ok)}\n" + "\n".join(ok)
        if fail:
            msg += f"\n\n❌ Failed: {len(fail)}\n" + "\n".join(fail)
            msg += "\n\nTip: account us group ka member hona chahiye."
        await event.reply(msg, buttons=[back_row()])

    elif action == "msg_add":
        lines = [l.strip() for l in text.split("\n") if l.strip()]
        data["messages"].extend(lines)
        save_data()
        pending.clear()
        await event.reply(f"✅ {len(lines)} message add hue.", buttons=[back_row()])

    elif action == "rep_add":
        lines = [l.strip() for l in text.split("\n") if l.strip()]
        data["replies"].extend(lines)
        save_data()
        pending.clear()
        await event.reply(f"✅ {len(lines)} reply add hue.", buttons=[back_row()])


LOGIN_HELP = (
    "🔐 Userbot account abhi login nahi hai.\n\n"
    "/login dabao aur apna phone number bhejo (country code ke saath)."
)


async def bot_login(event):
    if event.sender_id != OWNER_ID:
        return
    if logged_in:
        await event.reply("✅ Userbot pehle se login hai. /start dabao.")
        return
    login.clear()
    login["state"] = "phone"
    await event.reply("📱 Phone number bhejo country code ke saath.\nExample: +919876543210")


async def finish_login(event):
    global logged_in
    login.clear()
    logged_in = True
    await store_session("user", client)
    await event.reply("✅ Login ho gaya! Setup ho raha hai, thodi der baad /start dabao.")
    login_done.set()


async def handle_login_input(event):
    state = login.get("state")
    text = event.raw_text.strip()
    try:
        if state == "phone":
            phone = text.replace(" ", "")
            sent = await client.send_code_request(phone)
            login.update(state="code", phone=phone, hash=sent.phone_code_hash)
            await event.reply(
                "📩 Telegram app me 'Telegram' chat me code aaya hoga.\n"
                "Code **space/dash ke saath** bhejo, jaise `1 2 3 4 5`.\n"
                "(Bina space ke bhejoge to Telegram aksar code cancel kar deta hai.)"
            )

        elif state == "code":
            try:
                await event.delete()
            except Exception:
                pass
            code = "".join(ch for ch in text if ch.isdigit())
            try:
                await client.sign_in(login["phone"], code, phone_code_hash=login["hash"])
            except SessionPasswordNeededError:
                login["state"] = "password"
                await bot.send_message(event.chat_id, "🔑 2-step verification password bhejo:")
                return
            await finish_login(event)

        elif state == "password":
            try:
                await event.delete()
            except Exception:
                pass
            await client.sign_in(password=text)
            await finish_login(event)

    except PhoneCodeInvalidError:
        await bot.send_message(event.chat_id, "❌ Code galat hai, dobara bhejo.")
    except PhoneCodeExpiredError:
        login.clear()
        await bot.send_message(event.chat_id, "⌛ Code expire ho gaya. /login se dobara try karo.")
    except PasswordHashInvalidError:
        await bot.send_message(event.chat_id, "❌ Password galat hai, dobara bhejo.")
    except Exception as e:
        login.clear()
        await bot.send_message(event.chat_id, f"❌ Login error: {e}\n/login se dobara try karo.")


async def bot_callback(event):
    if event.sender_id != OWNER_ID:
        await event.answer("Private bot", alert=True)
        return
    parts = event.data.decode().split(":")
    cmd = parts[0]

    if cmd == "noop":
        await event.answer()

    elif cmd == "menu":
        pending.clear()
        await event.answer()
        await show(event, menu_text(), main_menu())

    elif cmd == "status":
        await event.answer()
        await show(event, status_text(), [[btn("🔄 Refresh", "status")], back_row()])

    elif cmd == "toggle_run":
        data["running"] = not data["running"]
        if data["running"]:
            runtime["mode"] = "scheduled"
        save_data()
        await event.answer("ON" if data["running"] else "OFF")
        await show(event, menu_text(), main_menu())

    # ---- Interval ----
    elif cmd == "interval":
        await event.answer()
        rows = [
            [btn("30s", "iv:30"), btn("60s", "iv:60"), btn("2m", "iv:120")],
            [btn("5m", "iv:300"), btn("10m", "iv:600"), btn("30m", "iv:1800")],
            [btn("✏️ Custom", "iv_custom")],
            back_row(),
        ]
        await show(event, f"⏱ Current interval: {data['interval']} sec\nNaya choose karo:", rows)

    elif cmd == "iv":
        data["interval"] = int(parts[1])
        save_data()
        await event.answer(f"Interval = {parts[1]}s")
        await show(event, menu_text(), main_menu())

    elif cmd == "iv_custom":
        pending["action"] = "iv_custom"
        await event.answer()
        await show(event, "✏️ Seconds me interval bhejo (e.g. 90):", [back_row()])

    # ---- My Groups picker ----
    elif cmd in ("grp", "gt"):
        if cmd == "gt":
            cid = int(parts[1])
            if str(cid) in data["chats"]:
                del data["chats"][str(cid)]
                if cid in data["vc"]:
                    await vc_leave(cid)
            else:
                title = parts[3] if len(parts) > 3 else str(cid)
                dialogs = {d.id: d.name for d in await client.get_dialogs() if d.is_group}
                data["chats"][str(cid)] = dialogs.get(cid, title)
            save_data()
            page = int(parts[2])
        else:
            page = int(parts[1])
        await event.answer()
        dialogs = [(d.id, d.name or str(d.id)) for d in await client.get_dialogs() if d.is_group]
        rows = paged_list(
            dialogs, page, "gt", "grp",
            lambda cid: "✅" if str(cid) in data["chats"] else "⚪",
        )
        rows.append(back_row())
        await show(event, "📂 **My Groups**\nTap karke target add/remove karo:", rows)

    # ---- Add chat by ID ----
    elif cmd == "add_chat":
        pending["action"] = "add_chat"
        await event.answer()
        await show(
            event,
            "➕ Group ID / @username / invite-link bhejo.\n"
            "Kai ek saath bhej sakte ho (space ya new line se alag).\n\n"
            "Example:\n-1001234567890 -1009876543210 @mygroup",
            [back_row()],
        )

    # ---- Targets list ----
    elif cmd == "targets":
        await event.answer()
        if not data["chats"]:
            await show(event, "🎯 Koi target nahi. Add Chat ID ya My Groups use karo.", [back_row()])
            return
        rows = [[btn(f"🗑 {t[:32]}", f"rm:{cid}")] for cid, t in data["chats"].items()]
        rows.append(back_row())
        await show(event, f"🎯 **Targets ({len(data['chats'])})**\nTap = remove:", rows)

    elif cmd == "rm":
        cid = int(parts[1])
        data["chats"].pop(str(cid), None)
        if cid in data["vc"]:
            await vc_leave(cid)
        save_data()
        await event.answer("Removed")
        if not data["chats"]:
            await show(event, "🎯 Koi target nahi.", [back_row()])
        else:
            rows = [[btn(f"🗑 {t[:32]}", f"rm:{c}")] for c, t in data["chats"].items()]
            rows.append(back_row())
            await show(event, f"🎯 **Targets ({len(data['chats'])})**\nTap = remove:", rows)

    # ---- Messages ----
    elif cmd in ("msgs", "msg_del"):
        if cmd == "msg_del":
            i = int(parts[1])
            if 0 <= i < len(data["messages"]):
                data["messages"].pop(i)
                save_data()
        await event.answer()
        listing = "\n".join(f"{i + 1}. {m[:50]}" for i, m in enumerate(data["messages"])) or "(khali)"
        rows = [[btn(f"🗑 {i + 1}", f"msg_del:{i}") for i in range(j, min(j + 5, len(data['messages'])))]
                for j in range(0, min(len(data["messages"]), 30), 5)]
        rows.append([btn("➕ Add Message", "msg_add")])
        rows.append(back_row())
        await show(event, f"💬 **Scheduled Messages**\n\n{listing}", rows)

    elif cmd == "msg_add":
        pending["action"] = "msg_add"
        await event.answer()
        await show(event, "✏️ Message bhejo (kai ke liye har line alag):", [back_row()])

    # ---- Replies ----
    elif cmd in ("reps", "rep_del"):
        if cmd == "rep_del":
            i = int(parts[1])
            if 0 <= i < len(data["replies"]):
                data["replies"].pop(i)
                save_data()
        await event.answer()
        listing = "\n".join(f"{i + 1}. {m[:50]}" for i, m in enumerate(data["replies"])) or "(khali)"
        rows = [[btn(f"🗑 {i + 1}", f"rep_del:{i}") for i in range(j, min(j + 5, len(data['replies'])))]
                for j in range(0, min(len(data["replies"]), 30), 5)]
        rows.append([btn("➕ Add Reply", "rep_add")])
        rows.append(back_row())
        await show(event, f"↩️ **Tag Replies** (4-5 reply phir off)\n\n{listing}", rows)

    elif cmd == "rep_add":
        pending["action"] = "rep_add"
        await event.answer()
        await show(event, "✏️ Reply text bhejo (kai ke liye har line alag):", [back_row()])

    # ---- VC control ----
    elif cmd in ("vc", "vt"):
        if cmd == "vt":
            cid = int(parts[1])
            page = int(parts[2])
            await event.answer("⏳ Please wait...")
            try:
                if cid in data["vc"]:
                    await vc_leave(cid)
                else:
                    await vc_join(cid)
            except Exception as e:
                await bot.send_message(event.chat_id, f"❌ VC error ({data['chats'].get(str(cid), cid)}):\n{e}")
        else:
            page = int(parts[1])
            await event.answer()
        if not data["chats"]:
            await show(event, "🎙 Pehle targets add karo.", [back_row()])
            return
        items = [(int(c), t) for c, t in data["chats"].items()]
        rows = paged_list(items, page, "vt", "vc", lambda c: "🎙" if c in data["vc"] else "⚪")
        rows.append([btn("🎙 Join All", "vc_all"), btn("🚪 Leave All", "vc_leave_all")])
        rows.append(back_row())
        await show(
            event,
            f"🎙 **VC Control**\n🎙 = joined, ⚪ = not joined\nTap = join/leave\nJoined: {len(data['vc'])}",
            rows,
        )

    elif cmd == "vc_all":
        await event.answer("Joining all...")
        await show(event, "⏳ Sab VC me join ho raha hu, thoda wait karo...", None)
        ok, fail = 0, []
        for cid in target_ids():
            try:
                await vc_join(cid)
                ok += 1
            except Exception as e:
                fail.append(f"{data['chats'].get(str(cid), cid)}: {e}")
            await asyncio.sleep(random.uniform(*JOIN_GAP))
        msg = f"✅ Joined: {ok}\n❌ Failed: {len(fail)}"
        if fail:
            msg += "\n" + "\n".join(fail)
            msg += "\n\nTip: group me VC chalu hona chahiye."
        await show(event, msg, [[btn("🎙 VC Control", "vc:0")], back_row()])

    elif cmd == "vc_leave_all":
        await event.answer("Leaving all...")
        for cid in list(data["vc"]):
            await vc_leave(cid)
        await show(event, "🚪 Sab VC se leave ho gaya.", [[btn("🎙 VC Control", "vc:0")], back_row()])


# ---------------- Main ----------------
async def main():
    global client, bot, calls, OWNER_ID, login_done, logged_in

    await init_db()
    await load_data()
    make_silence()

    # Sessions MongoDB se load (pehli baar khali hogi -> OTP maangega)
    user_str = await load_session("user")
    bot_str = await load_session("bot")

    # Sab kuch ek hi running loop me banao (different-loop error se bachne ke liye)
    client = TelegramClient(StringSession(user_str), API_ID, API_HASH)
    bot = TelegramClient(StringSession(bot_str), API_ID, API_HASH)
    calls = PyTgCalls(client)

    client.add_event_handler(on_tag, events.NewMessage(incoming=True))

    bot.add_event_handler(bot_start, events.NewMessage(pattern=r"^/(start|menu)"))
    bot.add_event_handler(bot_login, events.NewMessage(pattern=r"^/login"))
    bot.add_event_handler(bot_text, events.NewMessage(incoming=True))
    bot.add_event_handler(bot_callback, events.CallbackQuery())

    await bot.start(bot_token=BOT_TOKEN)      # bot token: terminal me kuch nahi poochta
    await store_session("bot", bot)
    await client.connect()                    # client.start() nahi -> terminal prompt nahi aayega

    if await client.is_user_authorized():
        logged_in = True
    else:
        if not OWNER_ENV:
            raise SystemExit(
                "❌ Userbot login nahi hai. .env me OWNER_ID=<aapka Telegram numeric ID> daalo "
                "(@userinfobot se milta hai), phir dobara run karo."
            )
        OWNER_ID = OWNER_ENV
        login_done = asyncio.Event()
        print("🔐 Login chahiye -> apne control bot me jaake /start dabao, phir /login")
        try:
            await bot.send_message(OWNER_ID, LOGIN_HELP)
        except Exception as e:
            print(f"[bot msg error] pehle bot me /start dabao: {e}")
        await login_done.wait()               # login hone tak ruko (bot chat se)

    await store_session("user", client)       # session MongoDB me save
    await calls.start()

    me = await client.get_me()
    OWNER_ID = OWNER_ENV or me.id
    await client.get_dialogs()                # entity cache (private group IDs resolve ho paye)

    # Restart ke baad saved VC me wapas join
    for cid in list(data["vc"]):
        try:
            await calls.play(cid, silent_stream())
            print(f"Rejoined saved VC: {cid}")
        except Exception as e:
            print(f"[startup rejoin error] {cid}: {e}")
        await asyncio.sleep(random.uniform(*JOIN_GAP))

    bot_me = await bot.get_me()
    print(f"Logged in as {me.first_name}. Dashboard: @{bot_me.username} -> /start")

    asyncio.create_task(scheduler())
    asyncio.create_task(vc_watchdog())
    await asyncio.gather(
        client.run_until_disconnected(),
        bot.run_until_disconnected(),
    )


if __name__ == "__main__":
    asyncio.run(main())
