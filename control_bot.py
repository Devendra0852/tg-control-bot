import asyncio
import base64
import json
import os
import re
import secrets
import sqlite3
import threading
import time
import requests
import nacl.public
from flask import Flask, request, jsonify, Response
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application, CommandHandler, MessageHandler,
    CallbackQueryHandler, filters, ContextTypes
)
from telethon import TelegramClient, errors
from telethon.sessions import StringSession
from telethon.errors import SessionPasswordNeededError


def env_clean(key, default=""):
    return os.environ.get(key, default).strip().strip('"').strip("'")


BOT_TOKEN = env_clean("BOT_TOKEN")
GITHUB_CLIENT_ID = env_clean("GITHUB_CLIENT_ID")
TEMPLATE_OWNER = env_clean("TEMPLATE_OWNER")
TEMPLATE_REPO = env_clean("TEMPLATE_REPO")
PUBLIC_URL = env_clean("PUBLIC_URL").rstrip("/")
DEFAULT_API_ID = env_clean("DEFAULT_API_ID")
DEFAULT_API_HASH = env_clean("DEFAULT_API_HASH")
PORT = int(os.environ.get("PORT", "10000"))
DB = "users.db"

pending_web = {}
AUTH_LOOP = None


# ================= DATABASE =================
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
    if row:
        return dict(row)
    return {
        "user_id": uid, "github_token": None, "repo_full_name": None,
        "tg_session": None, "tg_api_id": None, "tg_api_hash": None,
        "source": None, "target": None, "playlist_json": "[]",
        "done_json": "[]", "next_start": 0
    }


def set_user(uid, **kw):
    u = get_user(uid)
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
        u.get("playlist_json") or "[]", u.get("done_json") or "[]",
        int(u.get("next_start") or 0)
    ))
    conn.commit()
    conn.close()


# ================= TELEGRAM HTTP HELPER =================
def send_tg_sync(chat_id, text):
    try:
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={"chat_id": chat_id, "text": text},
            timeout=15
        )
    except Exception as e:
        print("send_tg_sync error:", e)


# ================= GITHUB HELPERS =================
def gh(token):
    return {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"}


def set_secret_sync(repo, token, key, value):
    r1 = requests.get(
        f"https://api.github.com/repos/{repo}/actions/secrets/public-key",
        headers=gh(token), timeout=20
    )
    if r1.status_code != 200:
        raise Exception(f"Public key error {r1.status_code}: {r1.text[:120]}")
    pk = r1.json()
    pub = nacl.public.PublicKey(base64.b64decode(pk["key"]))
    enc = base64.b64encode(nacl.public.SealedBox(pub).encrypt(value.encode())).decode()
    r2 = requests.put(
        f"https://api.github.com/repos/{repo}/actions/secrets/{key}",
        headers=gh(token),
        json={"encrypted_value": enc, "key_id": pk["key_id"]},
        timeout=20
    )
    if r2.status_code not in (201, 204):
        raise Exception(f"Secret {key} error {r2.status_code}: {r2.text[:120]}")


def ensure_repo_sync(uid):
    u = get_user(uid)
    token = u["github_token"]
    me = requests.get("https://api.github.com/user", headers=gh(token), timeout=20).json()
    owner = me["login"]
    name = f"tg-backup-{uid}"
    repo = f"{owner}/{name}"

    r = requests.get(f"https://api.github.com/repos/{repo}", headers=gh(token), timeout=20)
    if r.status_code == 404:
        gen = requests.post(
            f"https://api.github.com/repos/{TEMPLATE_OWNER}/{TEMPLATE_REPO}/generate",
            headers=gh(token),
            json={"owner": owner, "name": name, "private": False},
            timeout=30
        )
        if gen.status_code not in (201, 202):
            raise Exception(f"Repo generate fail {gen.status_code}: {gen.text[:150]}")
    set_user(uid, repo_full_name=repo)
    return repo


async def ensure_repo(uid):
    return await asyncio.to_thread(ensure_repo_sync, uid)


async def trigger_batch(uid, context):
    u = get_user(uid)
    if not u.get("github_token"):
        await context.bot.send_message(uid, "⚠️ Pehle '🔗 Gmail/GitHub jodo' dabao.")
        return
    if not u.get("tg_session") or not u.get("source") or not u.get("target"):
        await context.bot.send_message(uid, "⚠️ Login, Source aur Target teeno set karo.")
        return

    playlist = json.loads(u.get("playlist_json") or "[]")
    if not playlist:
        await context.bot.send_message(uid, "⚠️ Playlist khali hai. File upload karo ya Auto Scan chalao.")
        return

    start = int(u.get("next_start") or 0)
    end = min(start + 50, len(playlist))
    if start >= len(playlist):
        await context.bot.send_message(uid, "🎉 Saare batches poore ho chuke hain.")
        return

    repo = u.get("repo_full_name")
    if not repo:
        try:
            repo = await ensure_repo(uid)
        except Exception as e:
            await context.bot.send_message(uid, f"❌ GitHub repo error: {e}")
            return

    job_token = secrets.token_urlsafe(18)
    conn = db()
    conn.execute(
        "INSERT INTO jobs (job_token, user_id, start_idx, end_idx, total) VALUES (?, ?, ?, ?, ?)",
        (job_token, uid, start, end, end - start)
    )
    conn.commit()
    conn.close()

    token = u["github_token"]

    def dispatch_sync():
        set_secret_sync(repo, token, "TG_API_ID", str(u["tg_api_id"]))
        set_secret_sync(repo, token, "TG_API_HASH", u["tg_api_hash"])
        set_secret_sync(repo, token, "TG_SESSION", u["tg_session"])
        set_secret_sync(repo, token, "TG_SOURCE", str(u["source"]))
        set_secret_sync(repo, token, "TG_TARGET", str(u["target"]))
        set_secret_sync(
            repo, token, "TG_PLAYLIST",
            base64.b64encode((u.get("playlist_json") or "[]").encode()).decode()
        )

        inputs = {
            "start": str(start),
            "end": str(end),
            "skip_ids": base64.b64encode((u.get("done_json") or "[]").encode()).decode(),
            "webhook_url": f"{PUBLIC_URL}/progress",
            "job_token": job_token,
        }
        r = requests.post(
            f"https://api.github.com/repos/{repo}/actions/workflows/batch.yml/dispatches",
            headers=gh(token),
            json={"ref": "main", "inputs": inputs},
            timeout=30
        )
        if r.status_code != 204:
            raise Exception(f"Workflow dispatch fail {r.status_code}: {r.text[:150]}")

    try:
        await asyncio.to_thread(dispatch_sync)
    except Exception as e:
        await context.bot.send_message(uid, f"❌ Batch trigger error: {e}")
        return

    await context.bot.send_message(
        uid,
        f"🚀 Batch shuru: {start + 1}–{end}\n"
        f"Ab phone/laptop band kar sakte ho. Kaam GitHub cloud par chalega."
    )


# ================= AUTH EVENT LOOP (Persistent Login Sessions) =================
async def cleanup_pending():
    while True:
        await asyncio.sleep(300)
        now = time.time()
        for token, info in list(pending_web.items()):
            if now - info.get("created_at", now) > 1800:
                client = info.get("client")
                if client:
                    try:
                        await client.disconnect()
                    except Exception:
                        pass
                pending_web.pop(token, None)


def run_auth_loop():
    global AUTH_LOOP
    AUTH_LOOP = asyncio.new_event_loop()
    asyncio.set_event_loop(AUTH_LOOP)
    AUTH_LOOP.create_task(cleanup_pending())
    AUTH_LOOP.run_forever()


def run_auth(coro, timeout=60):
    for _ in range(100):
        if AUTH_LOOP is not None:
            break
        time.sleep(0.05)
    if AUTH_LOOP is None:
        raise RuntimeError("Auth loop not started")
    fut = asyncio.run_coroutine_threadsafe(coro, AUTH_LOOP)
    return fut.result(timeout=timeout)


# ================= FLASK WEB SERVER =================
app_flask = Flask(__name__)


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
        set_user(
            uid,
            done_json=json.dumps(data.get("done_ids", [])),
            next_start=job["end_idx"]
        )
        done_cnt = data.get("done", 0)
        fail_cnt = data.get("total", 0) - done_cnt
        send_tg_sync(
            uid,
            f"✅ Batch poora: {job['start_idx'] + 1}–{job['end_idx']}\n"
            f"Done: {done_cnt} | Fail: {fail_cnt}\n"
            f"Agla batch shuru karne ke liye /start dabao."
        )
    return jsonify({"ok": True})


LOGIN_HTML = """<!doctype html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Safe Telegram Login</title>
<style>
body{font-family:sans-serif;background:#111;color:#fff;padding:20px;max-width:420px;margin:auto}
input,button{width:100%;padding:12px;margin:8px 0;border-radius:8px;border:1px solid #444;font-size:16px;box-sizing:border-box}
button{background:#2ea6ff;color:#fff;border:0;font-weight:bold}
button.secondary{background:#555}
.box{background:#1e1e1e;padding:20px;border-radius:12px}
#msg{margin-top:12px;font-weight:bold;color:#4caf50;word-break:break-word}
</style></head>
<body><div class="box">
<h2>🔐 Safe Telegram Login</h2>
<p style="color:#aaa;font-size:14px">OTP yahan browser me daalein, Telegram chat me nahi. Code aane ke turant baad daalein (1-2 min me expire hota hai).</p>
<input id="phone" placeholder="+91xxxxxxxxxx">
<button onclick="sendCode()">1. Send OTP</button>
<input id="code" placeholder="OTP Code (5 digits)">
<button onclick="verifyCode()">2. Verify OTP</button>
<input id="pwd" type="password" placeholder="2FA Password (agar ho)">
<button onclick="verify2FA()">3. Verify 2FA</button>
<button class="secondary" onclick="sendCode()">4. Resend OTP (agar expire ho gaya)</button>
<div id="msg"></div>
</div>
<script>
const token = new URLSearchParams(location.search).get("token");
async function post(url, body){
  try {
    const r = await fetch(url, {
      method:"POST",
      headers:{"Content-Type":"application/json"},
      body:JSON.stringify(body)
    });
    return await r.json();
  } catch(e) {
    return {ok:false, error:"Network error: " + e};
  }
}
function setMsg(text, color){
  const msg = document.getElementById("msg");
  msg.style.color = color;
  msg.innerText = text;
}
async function sendCode(){
  setMsg("OTP bhej raha hoon...", "#ffb300");
  const res = await post("/api/send_code", {token, phone: document.getElementById("phone").value});
  if(res.ok){
    setMsg("✅ OTP bhej diya! Ab OTP daal kar Verify karo.", "#4caf50");
  } else {
    setMsg("❌ " + (res.error || "Error"), "#f44336");
  }
}
async function verifyCode(){
  setMsg("Verify kar raha hoon...", "#ffb300");
  const res = await post("/api/verify_code", {token, code: document.getElementById("code").value});
  if(res.need_2fa){
    setMsg("🔒 2FA password daalo aur 'Verify 2FA' dabao.", "#ffb300");
  } else if(res.ok){
    setMsg("🎉 Login ho gaya! Telegram bot par wapas jao.", "#4caf50");
  } else {
    setMsg("❌ " + (res.error || "Error"), "#f44336");
  }
}
async function verify2FA(){
  setMsg("2FA verify kar raha hoon...", "#ffb300");
  const res = await post("/api/verify_2fa", {token, password: document.getElementById("pwd").value});
  if(res.ok){
    setMsg("🎉 2FA Login ho gaya! Telegram bot par wapas jao.", "#4caf50");
  } else {
    setMsg("❌ " + (res.error || "Error"), "#f44336");
  }
}
</script></body></html>"""


@app_flask.route("/login")
def login_page():
    return Response(LOGIN_HTML, mimetype="text/html")


@app_flask.route("/api/send_code", methods=["POST"])
def api_send_code():
    data = request.json or {}
    token = data.get("token")
    phone = (data.get("phone") or "").replace(" ", "")
    if not token or token not in pending_web:
        return jsonify({"ok": False, "error": "Session expired. Bot me dobara login button dabao."})
    if not phone.startswith("+"):
        return jsonify({"ok": False, "error": "Number +91 se shuru hona chahiye."})

    info = pending_web[token]

    async def _send():
        nonlocal info
        client = info.get("client")
        if client is not None:
            try:
                if client.is_connected():
                    await client.disconnect()
            except Exception:
                pass
            info["client"] = None

        client = TelegramClient(StringSession(), info["api_id"], info["api_hash"])
        await client.connect()
        info["client"] = client

        try:
            sent = await client.send_code_request(phone)
            info["phone"] = phone
            info["phone_code_hash"] = sent.phone_code_hash
            info["last_sent_at"] = time.time()
            info.pop("partial_session", None)
            return {"ok": True}
        except errors.PhoneCodeExpiredError:
            try:
                await client.disconnect()
            except Exception:
                pass
            info["client"] = None
            fresh = TelegramClient(StringSession(), info["api_id"], info["api_hash"])
            await fresh.connect()
            info["client"] = fresh
            sent = await fresh.send_code_request(phone)
            info["phone"] = phone
            info["phone_code_hash"] = sent.phone_code_hash
            info["last_sent_at"] = time.time()
            info.pop("partial_session", None)
            return {"ok": True}
        except errors.FloodWaitError as e:
            return {"ok": False, "error": f"Telegram ne roka hai. {e.seconds} second baad try karo."}
        except Exception as e:
            return {"ok": False, "error": str(e)}

    try:
        res = run_auth(_send())
        return jsonify(res)
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})


@app_flask.route("/api/verify_code", methods=["POST"])
def api_verify_code():
    data = request.json or {}
    token = data.get("token")
    code = (data.get("code") or "").replace(" ", "")
    info = pending_web.get(token)
    if not info or not info.get("phone_code_hash") or not info.get("client"):
        return jsonify({"ok": False, "error": "Pehle Send OTP dabao."})

    async def _verify():
        nonlocal info
        client = info.get("client")
        if client is None or not client.is_connected():
            return {"ok": False, "error": "Session khatam ho gaya. Send OTP dobara dabao."}

        try:
            await client.sign_in(
                phone=info["phone"],
                code=code,
                phone_code_hash=info["phone_code_hash"]
            )
            sess = client.session.save()
            try:
                await client.disconnect()
            except Exception:
                pass
            info["client"] = None
            return {"ok": True, "session": sess}
        except SessionPasswordNeededError:
            info["partial_session"] = client.session.save()
            return {"ok": False, "need_2fa": True}
        except errors.PhoneCodeExpiredError:
            try:
                await client.disconnect()
            except Exception:
                pass
            info["client"] = None
            info["phone_code_hash"] = None
            return {"ok": False, "error": "OTP expire ho gaya hai. 'Send OTP' dobara dabao."}
        except errors.PhoneCodeInvalidError:
            return {"ok": False, "error": "Galat code. Sahi code daalo ya 'Send OTP' dobara dabao."}
        except Exception as e:
            return {"ok": False, "error": str(e)}

    try:
        res = run_auth(_verify())
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})

    if res.get("need_2fa"):
        return jsonify({"ok": False, "need_2fa": True})

    if not res.get("ok"):
        return jsonify({"ok": False, "error": res.get("error", "Error")})

    uid = info["uid"]
    set_user(
        uid,
        tg_session=res["session"],
        tg_api_id=info["api_id"],
        tg_api_hash=info["api_hash"]
    )
    pending_web.pop(token, None)
    send_tg_sync(uid, "✅ Telegram account Safe Web se jud gaya! Ab /start dabao aur Source/Target set karo.")
    return jsonify({"ok": True})


@app_flask.route("/api/verify_2fa", methods=["POST"])
def api_verify_2fa():
    data = request.json or {}
    token = data.get("token")
    pwd = data.get("password") or ""
    info = pending_web.get(token)
    if not info or not info.get("partial_session"):
        return jsonify({"ok": False, "error": "Pehle OTP verify karo."})

    async def _verify_2fa():
        nonlocal info
        client = info.get("client")
        if client is None or not client.is_connected():
            client = TelegramClient(
                StringSession(info["partial_session"]),
                info["api_id"],
                info["api_hash"]
            )
            await client.connect()
            info["client"] = client

        try:
            await client.sign_in(password=pwd)
            sess = client.session.save()
            try:
                await client.disconnect()
            except Exception:
                pass
            info["client"] = None
            return {"ok": True, "session": sess}
        except Exception as e:
            return {"ok": False, "error": str(e)}

    try:
        res = run_auth(_verify_2fa())
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})

    if not res.get("ok"):
        return jsonify({"ok": False, "error": res.get("error", "Error")})

    uid = info["uid"]
    set_user(
        uid,
        tg_session=res["session"],
        tg_api_id=info["api_id"],
        tg_api_hash=info["api_hash"]
    )
    pending_web.pop(token, None)
    send_tg_sync(uid, "✅ Telegram account (2FA) Safe Web se jud gaya! Ab /start dabao.")
    return jsonify({"ok": True})


def run_flask():
    app_flask.run(host="0.0.0.0", port=PORT)


# ================= GITHUB DEVICE FLOW =================
async def github_start(update_or_query, context):
    uid = update_or_query.from_user.id

    def req_code():
        return requests.post(
            "https://github.com/login/device/code",
            data={"client_id": GITHUB_CLIENT_ID, "scope": "repo workflow"},
            headers={"Accept": "application/json"},
            timeout=20
        ).json()

    try:
        r = await asyncio.to_thread(req_code)
    except Exception as e:
        await context.bot.send_message(uid, f"❌ GitHub start error: {e}")
        return

    if "device_code" not in r:
        await context.bot.send_message(uid, f"❌ GitHub config error: {r}")
        return

    await context.bot.send_message(
        uid,
        f"🔗 GitHub kholo: {r['verification_uri']}\n"
        f"Code: `{r['user_code']}`\n\n"
        f"Gmail se login karo aur Authorize karo.\n"
        f"Main khud login pakad lunga.",
        parse_mode="Markdown"
    )
    asyncio.create_task(poll_github(uid, r, context))


async def poll_github(uid, r, context):
    interval = r.get("interval", 5)
    for _ in range(300):
        await asyncio.sleep(interval)

        def poll_once():
            return requests.post(
                "https://github.com/login/oauth/access_token",
                data={
                    "client_id": GITHUB_CLIENT_ID,
                    "device_code": r["device_code"],
                    "grant_type": "urn:ietf:params:oauth:grant-type:device_code"
                },
                headers={"Accept": "application/json"},
                timeout=20
            ).json()

        try:
            tok = await asyncio.to_thread(poll_once)
        except Exception:
            continue

        if "access_token" in tok:
            set_user(uid, github_token=tok["access_token"])
            try:
                await ensure_repo(uid)
                await context.bot.send_message(
                    uid,
                    "✅ GitHub login ho gaya aur repo ban gayi! Ab /start dabao."
                )
            except Exception as e:
                await context.bot.send_message(uid, f"❌ Repo error: {e}")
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


# ================= MENU & HANDLERS =================
def menu():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🔗 Gmail/GitHub jodo", callback_data="gh_login")],
        [InlineKeyboardButton("📱 Safe Web Login (Telegram)", callback_data="safe_web_login")],
        [InlineKeyboardButton("🎯 Source Channel", callback_data="set_source"),
         InlineKeyboardButton("📤 Target Channel", callback_data="set_target")],
        [InlineKeyboardButton("📂 Playlist upload", callback_data="upload_playlist")],
        [InlineKeyboardButton("🔄 Auto Scan", callback_data="auto_scan")],
        [InlineKeyboardButton("▶️ Batch shuru", callback_data="start_batch"),
         InlineKeyboardButton("📊 Status", callback_data="status")],
        [InlineKeyboardButton("🚪 Logout", callback_data="logout")]
    ])


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data.pop("awaiting", None)
    await update.message.reply_text(
        "👋 **Backup Bot (Safe Mode)**\n\n"
        "1) 🔗 Gmail/GitHub jodo\n"
        "2) 📱 Safe Web Login se Telegram account jodo\n"
        "3) 🎯 Source / 📤 Target set karo\n"
        "4) 📂 Playlist upload ya 🔄 Auto Scan\n"
        "5) ▶️ Batch shuru karo (50-50 videos)\n\n"
        "⚠️ Sirf apne hi content/recovery ke liye use karo.",
        reply_markup=menu(),
        parse_mode="Markdown"
    )


async def buttons(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    uid = q.from_user.id
    data = q.data

    if data == "gh_login":
        await q.edit_message_text("⏳ GitHub login link ban raha hai...")
        await github_start(q, context)

    elif data == "safe_web_login":
        api_id = int(DEFAULT_API_ID) if DEFAULT_API_ID.isdigit() else 0
        api_hash = DEFAULT_API_HASH
        if not api_id or not api_hash:
            await q.edit_message_text("❌ Render me DEFAULT_API_ID aur DEFAULT_API_HASH set karo.")
            return
        token = secrets.token_urlsafe(16)
        pending_web[token] = {
            "uid": uid,
            "api_id": api_id,
            "api_hash": api_hash,
            "client": None,
            "phone": None,
            "phone_code_hash": None,
            "created_at": time.time(),
            "last_sent_at": 0,
        }
        url = f"{PUBLIC_URL}/login?token={token}"
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("🌐 Open Safe Login Page", url=url)]])
        await q.edit_message_text(
            "📱 **Safe Web Login**\n\n"
            "Neeche button dabao, browser khulega. Wahan phone number aur OTP daalo.\n"
            "OTP Telegram chat me nahi jayega, isliye block nahi lagega!\n\n"
            "⚠️ Code aane ke 1-2 minute ke andar daal dena, warna expire ho jata hai.",
            reply_markup=kb,
            parse_mode="Markdown"
        )

    elif data == "set_source":
        context.user_data["awaiting"] = "source"
        await q.edit_message_text("🎯 Source channel ID ya link bhejo (jaise `-1001234567890`):", parse_mode="Markdown")

    elif data == "set_target":
        context.user_data["awaiting"] = "target"
        await q.edit_message_text("📤 Target channel username ya ID bhejo (jaise `@mera_channel`):", parse_mode="Markdown")

    elif data == "upload_playlist":
        context.user_data["awaiting"] = "playlist"
        await q.edit_message_text("📂 Ab `playlist.json` ya `links.txt` file bhejo:")

    elif data == "auto_scan":
        u = get_user(uid)
        if not u.get("tg_session") or not u.get("source"):
            await q.edit_message_text("⚠️ Pehle Safe Web Login aur Source set karo.", reply_markup=menu())
            return
        await q.edit_message_text("🔄 Auto scan shuru... (purane → naye order me)")
        asyncio.create_task(auto_scan(uid, context))

    elif data == "start_batch":
        await q.edit_message_text("⏳ Batch taiyar ho raha hai...")
        asyncio.create_task(trigger_batch(uid, context))

    elif data == "status":
        u = get_user(uid)
        pl = json.loads(u.get("playlist_json") or "[]")
        await q.edit_message_text(
            f"📊 **Status**\n"
            f"GitHub: {'✅' if u.get('github_token') else '❌'}\n"
            f"Telegram Login: {'✅' if u.get('tg_session') else '❌'}\n"
            f"Source: `{u.get('source') or '❌'}`\n"
            f"Target: `{u.get('target') or '❌'}`\n"
            f"Playlist: {len(pl)} videos\n"
            f"Next batch start: {int(u.get('next_start') or 0) + 1}",
            reply_markup=menu(),
            parse_mode="Markdown"
        )

    elif data == "logout":
        set_user(
            uid,
            tg_session=None,
            tg_api_id=None,
            tg_api_hash=None,
            playlist_json="[]",
            done_json="[]",
            next_start=0
        )
        await q.edit_message_text("🚪 Telegram session aur playlist clear ho gayi.", reply_markup=menu())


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
    context.user_data.pop("awaiting", None)
    await update.message.reply_text(
        f"✅ {len(ids)} videos ki list mil gayi. Ab '▶️ Batch shuru' dabao.",
        reply_markup=menu()
    )


async def auto_scan(uid, context):
    u = get_user(uid)
    if not u.get("tg_session"):
        await context.bot.send_message(uid, "❌ Pehle Safe Web Login karo.")
        return

    async def _scan():
        client = TelegramClient(
            StringSession(u["tg_session"]),
            u["tg_api_id"],
            u["tg_api_hash"]
        )
        await client.connect()
        try:
            if not await client.is_user_authorized():
                raise Exception("Session expired. Dobara Safe Web Login karo.")
            source = u["source"]
            entity = await client.get_entity(
                int(source) if str(source).lstrip("-").isdigit() else source
            )
            ids = []
            async for msg in client.iter_messages(entity, reverse=True):
                if msg.video or (msg.document and "video" in (msg.document.mime_type or "")):
                    ids.append(msg.id)
            return ids
        finally:
            await client.disconnect()

    try:
        ids = await asyncio.to_thread(lambda: asyncio.run(_scan()))
    except Exception as e:
        await context.bot.send_message(uid, f"❌ Auto-scan error: {e}")
        return

    set_user(uid, playlist_json=json.dumps(ids), done_json="[]", next_start=0)
    await context.bot.send_message(
        uid,
        f"✅ Auto-scan complete: {len(ids)} videos (purane → naye order). Ab '▶️ Batch shuru' dabao.",
        reply_markup=menu()
    )


async def text_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    text = update.message.text.strip()
    awaiting = context.user_data.get("awaiting")

    if awaiting == "source" or text.startswith("-100") or "t.me/c/" in text:
        if "t.me/c/" in text:
            m = re.search(r"t\.me/c/(\d+)", text)
            source = f"-100{m.group(1)}" if m else text
        else:
            source = text
        set_user(uid, source=source)
        context.user_data.pop("awaiting", None)
        await update.message.reply_text(
            f"✅ Source set: `{source}`",
            reply_markup=menu(),
            parse_mode="Markdown"
        )
        return

    if awaiting == "target" or text.startswith("@") or text.startswith("-100"):
        set_user(uid, target=text)
        context.user_data.pop("awaiting", None)
        await update.message.reply_text(
            f"✅ Target set: `{text}`",
            reply_markup=menu(),
            parse_mode="Markdown"
        )
        return

    await update.message.reply_text("Samajh nahi aaya. /start dabao.", reply_markup=menu())


def main():
    init_db()
    threading.Thread(target=run_flask, daemon=True).start()
    threading.Thread(target=run_auth_loop, daemon=True).start()

    # Python 3.14 + PTB v22 ke liye main thread me event loop set karna zaroori hai
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    bot_app = Application.builder().token(BOT_TOKEN).build()
    bot_app.add_handler(CommandHandler("start", start))
    bot_app.add_handler(CallbackQueryHandler(buttons))
    bot_app.add_handler(MessageHandler(filters.Document.ALL, file_handler))
    bot_app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, text_handler))

    print("Starting polling...", flush=True)
    bot_app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
