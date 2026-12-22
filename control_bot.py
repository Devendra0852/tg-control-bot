import asyncio
import base64
import io
import json
import os
import re
import secrets
import sqlite3
import threading
import requests
import nacl.public
from flask import Flask, request, jsonify
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application, CommandHandler, MessageHandler,
    CallbackQueryHandler, filters, ContextTypes
)
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.errors import SessionPasswordNeededError

# ================= ENV =================
BOT_TOKEN = os.environ["BOT_TOKEN"]
GITHUB_CLIENT_ID = os.environ["GITHUB_CLIENT_ID"]
TEMPLATE_OWNER = os.environ["TEMPLATE_OWNER"]
TEMPLATE_REPO = os.environ["TEMPLATE_REPO"]
PUBLIC_URL = os.environ["PUBLIC_URL"].rstrip("/")
DEFAULT_API_ID = os.environ.get("DEFAULT_API_ID", "")
DEFAULT_API_HASH = os.environ.get("DEFAULT_API_HASH", "")
PORT = int(os.environ.get("PORT", "10000"))
DB = "users.db"

# ================= DB =================
def db():
    conn = sqlite3.connect(DB)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = db()
    conn.execute("""
        CREATE TABLE IF NOT EXISTS users (
            user_id INTEGER PRIMARY KEY,
            github_token TEXT,
            repo_full_name TEXT,
            tg_session TEXT,
            tg_api_id INTEGER,
            tg_api_hash TEXT,
            source TEXT,
            target TEXT,
            playlist_json TEXT DEFAULT '[]',
            done_json TEXT DEFAULT '[]',
            next_start INTEGER DEFAULT 0
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS jobs (
            job_token TEXT PRIMARY KEY,
            user_id INTEGER,
            start_idx INTEGER,
            end_idx INTEGER,
            done INTEGER DEFAULT 0,
            total INTEGER DEFAULT 0,
            status TEXT DEFAULT 'running',
            done_ids_json TEXT DEFAULT '[]'
        )
    """)
    conn.commit()
    conn.close()

def get_user(uid):
    conn = db()
    row = conn.execute("SELECT * FROM users WHERE user_id=?", (uid,)).fetchone()
    conn.close()
    return dict(row) if row else None

def set_user(uid, **kw):
    u = get_user(uid) or {"user_id": uid}
    u.update(kw)
    conn = db()
    conn.execute("""
        INSERT INTO users (user_id, github_token, repo_full_name, tg_session,
            tg_api_id, tg_api_hash, source, target, playlist_json, done_json, next_start)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(user_id) DO UPDATE SET
            github_token=excluded.github_token,
            repo_full_name=excluded.repo_full_name,
            tg_session=excluded.tg_session,
            tg_api_id=excluded.tg_api_id,
            tg_api_hash=excluded.tg_api_hash,
            source=excluded.source,
            target=excluded.target,
            playlist_json=excluded.playlist_json,
            done_json=excluded.done_json,
            next_start=excluded.next_start
    """, (
        uid, u.get("github_token"), u.get("repo_full_name"), u.get("tg_session"),
        u.get("tg_api_id"), u.get("tg_api_hash"), u.get("source"), u.get("target"),
        u.get("playlist_json", "[]"), u.get("done_json", "[]"), u.get("next_start", 0)
    ))
    conn.commit()
    conn.close()

# ================= GitHub helpers =================
def gh(token):
    return {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"}

def set_secret(repo, token, key, value):
    pk = requests.get(
        f"https://api.github.com/repos/{repo}/actions/secrets/public-key",
        headers=gh(token), timeout=20
    ).json()
    pub = nacl.public.PublicKey(base64.b64decode(pk["key"]))
    enc = base64.b64encode(
        nacl.public.SealedBox(pub).encrypt(value.encode())
    ).decode()
    requests.put(
        f"https://api.github.com/repos/{repo}/actions/secrets/{key}",
        headers=gh(token),
        json={"encrypted_value": enc, "key_id": pk["key_id"]},
        timeout=20
    )

async def ensure_repo(uid):
    u = get_user(uid)
    token = u["github_token"]
    me = requests.get("https://api.github.com/user", headers=gh(token), timeout=20).json()
    owner = me["login"]
    name = f"tg-backup-{uid}"
    repo = f"{owner}/{name}"

    r = requests.get(f"https://api.github.com/repos/{repo}", headers=gh(token), timeout=20)
    if r.status_code == 404:
        requests.post(
            f"https://api.github.com/repos/{TEMPLATE_OWNER}/{TEMPLATE_REPO}/generate",
            headers=gh(token),
            json={"owner": owner, "name": name, "private": False},
            timeout=30
        )
        await asyncio.sleep(5)

    set_user(uid, repo_full_name=repo)

async def trigger_batch(uid, context):
    u = get_user(uid)
    playlist = json.loads(u["playlist_json"])
    start = u["next_start"]
    end = min(start + 50, len(playlist))
    if start >= len(playlist):
        await context.bot.send_message(uid, "🎉 Saare batches ho chuke hain.")
        return

    job_token = secrets.token_urlsafe(18)
    conn = db()
    conn.execute(
        "INSERT INTO jobs (job_token, user_id, start_idx, end_idx, total) VALUES (?, ?, ?, ?, ?)",
        (job_token, uid, start, end, end - start)
    )
    conn.commit()
    conn.close()

    repo = u["repo_full_name"]
    token = u["github_token"]

    set_secret(repo, token, "TG_API_ID", str(u["tg_api_id"]))
    set_secret(repo, token, "TG_API_HASH", u["tg_api_hash"])
    set_secret(repo, token, "TG_SESSION", u["tg_session"])
    set_secret(repo, token, "TG_SOURCE", str(u["source"]))
    set_secret(repo, token, "TG_TARGET", str(u["target"]))
    set_secret(
        repo, token, "TG_PLAYLIST",
        base64.b64encode(u["playlist_json"].encode()).decode()
    )

    inputs = {
        "start": str(start),
        "end": str(end),
        "skip_ids": base64.b64encode(u["done_json"].encode()).decode(),
        "webhook_url": f"{PUBLIC_URL}/progress",
        "job_token": job_token,
    }
    requests.post(
        f"https://api.github.com/repos/{repo}/actions/workflows/batch.yml/dispatches",
        headers=gh(token),
        json={"ref": "main", "inputs": inputs},
        timeout=20
    )

    await context.bot.send_message(
        uid,
        f"🚀 Batch shuru: {start+1}–{end}\n"
        f"Ab phone band kar sakte ho. Kaam GitHub cloud par chalega."
    )

# ================= Flask webhook =================
app_flask = Flask(__name__)
BOT_APP = None
BOT_LOOP = None

@app_flask.route("/health")
def health():
    return "OK", 200

@app_flask.route("/progress", methods=["POST"])
def progress():
    token = request.headers.get("X-Job-Token")
    data = request.json or {}
    conn = db()
    job = conn.execute("SELECT * FROM jobs WHERE job_token=?", (token,)).fetchone()
    if not job:
        conn.close()
        return jsonify({"ok": False}), 404

    conn.execute(
        "UPDATE jobs SET done=?, total=?, status=?, done_ids_json=? WHERE job_token=?",
        (
            data.get("done", 0),
            data.get("total", job["total"]),
            data.get("status", "running"),
            json.dumps(data.get("done_ids", [])),
            token
        )
    )
    conn.commit()
    conn.close()

    if data.get("status") in ("done", "done_with_errors"):
        uid = job["user_id"]
        done_ids = data.get("done_ids", [])
        set_user(
            uid,
            done_json=json.dumps(done_ids),
            next_start=job["end_idx"]
        )
        if BOT_APP and BOT_LOOP:
            asyncio.run_coroutine_threadsafe(
                BOT_APP.bot.send_message(
                    uid,
                    f"✅ Batch poora: {job['start_idx']+1}–{job['end_idx']}\n"
                    f"Done: {data.get('done')} | Fail: {data.get('total',0)-data.get('done',0)}\n"
                    f"Agla batch shuru karne ke liye /start dabao."
                ),
                BOT_LOOP
            )

    return jsonify({"ok": True})

def run_flask():
    app_flask.run(host="0.0.0.0", port=PORT)

# ================= GitHub Device Flow =================
async def github_start(update, context):
    r = requests.post(
        "https://github.com/login/device/code",
        data={"client_id": GITHUB_CLIENT_ID, "scope": "repo workflow"},
        headers={"Accept": "application/json"},
        timeout=20
    ).json()
    uid = update.effective_user.id
    context.user_data["gh_device"] = r
    await update.message.reply_text(
        f"🔗 GitHub kholo: {r['verification_uri']}\n"
        f"Code: `{r['user_code']}`\n\n"
        f"Gmail se GitHub account banao/login karo, code daalo, Authorize karo.\n"
        f"Main khud login pakad lunga.",
        parse_mode="Markdown"
    )
    asyncio.create_task(poll_github(uid, r, context))

async def poll_github(uid, r, context):
    interval = r.get("interval", 5)
    for _ in range(300):
        await asyncio.sleep(interval)
        tok = requests.post(
            "https://github.com/login/oauth/access_token",
            data={
                "client_id": GITHUB_CLIENT_ID,
                "device_code": r["device_code"],
                "grant_type": "urn:ietf:params:oauth:grant-type:device_code"
            },
            headers={"Accept": "application/json"},
            timeout=20
        ).json()

        if "access_token" in tok:
            set_user(uid, github_token=tok["access_token"])
            await ensure_repo(uid)
            await context.bot.send_message(
                uid,
                "✅ GitHub login ho gaya! Ab '🔐 Telegram account jodo' dabao."
            )
            return

        err = tok.get("error")
        if err == "authorization_pending":
            continue
        if err == "slow_down":
            interval += 5
            continue
        if err in ("expired_token", "access_denied"):
            await context.bot.send_message(uid, f"❌ GitHub login fail: {err}")
            return

    await context.bot.send_message(uid, "❌ GitHub login time out. Dobara try karo.")

# ================= Menu =================
def menu():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🔗 Gmail/GitHub jodo", callback_data="gh_login")],
        [InlineKeyboardButton("🔐 Telegram account jodo", callback_data="tg_login")],
        [InlineKeyboardButton("🎯 Source Channel", callback_data="set_source"),
         InlineKeyboardButton("📤 Target Channel", callback_data="set_target")],
        [InlineKeyboardButton("📂 Playlist upload", callback_data="upload_playlist")],
        [InlineKeyboardButton("🔄 Auto Scan", callback_data="auto_scan")],
        [InlineKeyboardButton("▶️ Batch shuru", callback_data="start_batch"),
         InlineKeyboardButton("📊 Status", callback_data="status")]
    ])

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "👋 **Backup Bot**\n\n"
        "1) Gmail/GitHub jodo\n"
        "2) Telegram account jodo\n"
        "3) Source/Target/Playlist\n"
        "4) Batch shuru karo → phone band karke so jao\n\n"
        "⚠️ Sirf apne hi content/channel recovery ke liye use karo.",
        reply_markup=menu(),
        parse_mode="Markdown"
    )

async def buttons(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    uid = q.from_user.id
    data = q.data

    if data == "gh_login":
        await github_start(q.message, context)

    elif data == "tg_login":
        context.user_data["tg_step"] = "api_id"
        await q.edit_message_text(
            "🔑 API ID bhejo (my.telegram.org se), ya `default` likho:",
            parse_mode="Markdown"
        )

    elif data == "set_source":
        await q.edit_message_text("🎯 Source channel ID ya link bhejo (jaise -1001234567890):")

    elif data == "set_target":
        await q.edit_message_text("📤 Target channel username ya ID bhejo (jaise @mera_channel):")

    elif data == "upload_playlist":
        await q.edit_message_text("📂 `playlist.json` ya `links.txt` bhejo:")

    elif data == "auto_scan":
        u = get_user(uid)
        if not u or not u.get("tg_session") or not u.get("source"):
            await q.edit_message_text("⚠️ Pehle Login aur Source set karo.")
            return
        await q.edit_message_text("🔄 Auto scan shuru... (purane → naye order me)")
        asyncio.create_task(auto_scan(uid, context))

    elif data == "start_batch":
        await q.edit_message_text("⏳ Batch taiyar ho raha hai...")
        asyncio.create_task(trigger_batch(uid, context))

    elif data == "status":
        u = get_user(uid) or {}
        pl = json.loads(u.get("playlist_json", "[]"))
        await q.edit_message_text(
            f"📊 Login: {'✅' if u.get('tg_session') else '❌'}\n"
            f"GitHub: {'✅' if u.get('github_token') else '❌'}\n"
            f"Playlist: {len(pl)} videos\n"
            f"Next batch start: {u.get('next_start', 0)+1}"
        )

def extract_ids(text):
    ids = []
    text = text.strip()
    if text.startswith("[") or text.startswith("{"):
        try:
            data = json.loads(text)
            if isinstance(data, dict):
                data = data.get("videos", [])
            for item in data:
                if isinstance(item, int):
                    ids.append(item)
                elif isinstance(item, str) and item.isdigit():
                    ids.append(int(item))
                elif isinstance(item, dict):
                    if "message_id" in item:
                        ids.append(int(item["message_id"]))
                    elif "link" in item:
                        m = re.search(r"t\.me/c/\d+/(\d+)", item["link"])
                        if m:
                            ids.append(int(m.group(1)))
            return ids
        except Exception:
            pass
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        m = re.search(r"t\.me/c/\d+/(\d+)", line)
        if m:
            ids.append(int(m.group(1)))
        elif line.isdigit():
            ids.append(int(line))
    return ids

async def file_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.message.from_user.id
    doc = update.message.document
    if not doc:
        return
    fname = (doc.file_name or "").lower()
    if not (fname.endswith(".json") or fname.endswith(".txt")):
        await update.message.reply_text("❌ Sirf .json ya .txt file bhejo.")
        return
    file = await doc.get_file()
    content = (await file.download_as_bytearray()).decode("utf-8", errors="ignore")
    ids = extract_ids(content)
    if not ids:
        await update.message.reply_text("❌ File me valid links/IDs nahi mile.")
        return
    set_user(uid, playlist_json=json.dumps(ids), done_json="[]", next_start=0)
    await update.message.reply_text(f"✅ {len(ids)} videos ki list mil gayi. Ab 'Start Batch' dabao.", reply_markup=menu())

async def auto_scan(uid, context):
    u = get_user(uid)
    client = TelegramClient(StringSession(u["tg_session"]), u["tg_api_id"], u["tg_api_hash"])
    await client.connect()
    if not await client.is_user_authorized():
        await context.bot.send_message(uid, "❌ Session expired. Dobara login karo.")
        await client.disconnect()
        return
    source = u["source"]
    try:
        entity = await client.get_entity(int(source) if str(source).lstrip("-").isdigit() else source)
    except Exception as e:
        await context.bot.send_message(uid, f"❌ Source error: {e}")
        await client.disconnect()
        return
    ids = []
    async for msg in client.iter_messages(entity, reverse=True):
        if msg.video or (msg.document and "video" in (msg.document.mime_type or "")):
            ids.append(msg.id)
    await client.disconnect()
    set_user(uid, playlist_json=json.dumps(ids), done_json="[]", next_start=0)
    await context.bot.send_message(uid, f"✅ Auto-scan complete: {len(ids)} videos (purane → naye order). Ab 'Batch shuru' dabao.")

async def text_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    text = update.message.text.strip()
    step = context.user_data.get("tg_step")

    if step == "api_id":
        context.user_data["api_id"] = int(DEFAULT_API_ID) if text == "default" else int(text)
        context.user_data["tg_step"] = "api_hash"
        await update.message.reply_text("🔑 API HASH bhejo, ya `default`:")
        return

    if step == "api_hash":
        context.user_data["api_hash"] = DEFAULT_API_HASH if text == "default" else text
        context.user_data["tg_step"] = "phone"
        await update.message.reply_text("📱 Phone number bhejo (+91...):")
        return

    if step == "phone":
        phone = text.replace(" ", "")
        client = TelegramClient(
            StringSession(),
            context.user_data["api_id"],
            context.user_data["api_hash"]
        )
        await client.connect()
        sent = await client.send_code_request(phone)
        context.user_data.update({
            "tg_client": client,
            "tg_phone": phone,
            "tg_hash": sent.phone_code_hash,
            "tg_step": "otp"
        })
        await update.message.reply_text("📨 OTP bhejo:")
        return

    if step == "otp":
        client = context.user_data["tg_client"]
        try:
            await client.sign_in(
                phone=context.user_data["tg_phone"],
                code=text.replace(" ", ""),
                phone_code_hash=context.user_data["tg_hash"]
            )
        except SessionPasswordNeededError:
            context.user_data["tg_step"] = "2fa"
            await update.message.reply_text("🔒 2FA password bhejo:")
            return

        set_user(
            uid,
            tg_session=client.session.save(),
            tg_api_id=context.user_data["api_id"],
            tg_api_hash=context.user_data["api_hash"]
        )
        await client.disconnect()
        context.user_data.pop("tg_step", None)
        await update.message.reply_text("✅ Telegram account jud gaya!")
        return

    if step == "2fa":
        client = context.user_data["tg_client"]
        await client.sign_in(password=text)
        set_user(
            uid,
            tg_session=client.session.save(),
            tg_api_id=context.user_data["api_id"],
            tg_api_hash=context.user_data["api_hash"]
        )
        await client.disconnect()
        context.user_data.pop("tg_step", None)
        await update.message.reply_text("✅ Telegram account jud gaya (2FA)!")
        return

    if text.startswith("-100") or "t.me/c/" in text:
        set_user(uid, source=text)
        await update.message.reply_text(f"✅ Source set: {text}")
        return

    if text.startswith("@") or text.startswith("-100"):
        set_user(uid, target=text)
        await update.message.reply_text(f"✅ Target set: {text}")
        return

    await update.message.reply_text("Samajh nahi aaya. /start dabao.")

def main():
    global BOT_APP, BOT_LOOP
    init_db()
    threading.Thread(target=run_flask, daemon=True).start()

    BOT_APP = Application.builder().token(BOT_TOKEN).build()
    BOT_APP.add_handler(CommandHandler("start", start))
    BOT_APP.add_handler(CallbackQueryHandler(buttons))
    BOT_APP.add_handler(MessageHandler(filters.Document.ALL, file_handler))
    BOT_APP.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, text_handler))

    BOT_LOOP = asyncio.get_event_loop()
    BOT_APP.run_polling()

if __name__ == "__main__":
    main()
