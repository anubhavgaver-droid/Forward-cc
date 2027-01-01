import os
import re
from datetime import datetime, timedelta, timezone
from typing import List, Optional, Tuple
from urllib.parse import parse_qs, unquote, urlparse

from pymongo import MongoClient, ReturnDocument
from telegram import Update
from telegram.ext import Application, CommandHandler, ContextTypes, MessageHandler, filters

BOT_TOKEN = os.environ["BOT_TOKEN"]
MONGO_URI = os.environ["MONGO_URI"]
DB_NAME = os.environ.get("MONGO_DB", "tg_batch_forwarder")
ADMIN_IDS = {int(x) for x in os.environ.get("ADMIN_IDS", "").split(",") if x.strip()}

mongo = MongoClient(MONGO_URI)
db = mongo[DB_NAME]
settings_col = db["settings"]
jobs_col = db["jobs"]

DEEP_LINK_PATTERNS = [
    re.compile(
        r"(?:https?://)?(?:www\.)?"
        r"(?:t\.me|tm\.me|telegram\.me|telegram\.dog|telegram\.space|tx\.me|telega\.one)"
        r"/([A-Za-z0-9_]{3,})/?\?[^\s]*start=([^&\s]+)",
        re.IGNORECASE,
    ),
    re.compile(
        r"tg://resolve\?[^\s]*domain=([A-Za-z0-9_]{3,})[^\s]*&?start=([^&\s]+)",
        re.IGNORECASE,
    ),
    re.compile(
        r"tg://msg_url\?[^\s]*url=([^\s]+)",
        re.IGNORECASE,
    ),
]


def is_admin(uid: Optional[int]) -> bool:
    return bool(uid) and (not ADMIN_IDS or uid in ADMIN_IDS)


def extract_all_links(text: str) -> List[Tuple[Optional[str], str]]:
    found: List[Tuple[Optional[str], str]] = []
    seen = set()

    for pattern in DEEP_LINK_PATTERNS[:2]:
        for match in pattern.finditer(text):
            bot_username = match.group(1)
            payload = unquote(match.group(2)).strip()
            key = (bot_username.lower(), payload)
            if payload and key not in seen:
                seen.add(key)
                found.append((bot_username, payload))

    for match in DEEP_LINK_PATTERNS[2].finditer(text):
        decoded_url = unquote(match.group(1))
        parsed = urlparse(decoded_url)
        qs = parse_qs(parsed.query)
        payload = (qs.get("start") or [None])[0]
        parts = [p for p in parsed.path.split("/") if p]
        bot_username = parts[0] if parts else None
        key = ((bot_username or "").lower(), (payload or "").strip())
        if payload and key not in seen:
            seen.add(key)
            found.append((bot_username, payload.strip()))

    for line in text.splitlines():
        line = line.strip()
        start_match = re.match(r"^/start(?:@[A-Za-z0-9_]+)?\s+(.+)$", line, re.IGNORECASE)
        if start_match:
            payload = start_match.group(1).strip()
            key = ("", payload)
            if payload and key not in seen:
                seen.add(key)
                found.append((None, payload))

    return found


def _next_batch_seq() -> int:
    doc = settings_col.find_one_and_update(
        {"_id": "batch_seq"},
        {"$inc": {"value": 1}},
        upsert=True,
        return_document=ReturnDocument.AFTER,
    )
    return int(doc["value"])


async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    await msg.reply_text(
        "Commands:\n"
        "/setbot @Links_123bot\n"
        "/settopic -1001234567890 42\n"
        "/setstring <session_string>\n"
        "/batch — multi-link queue ON\n"
        "/done — multi-link queue lock\n"
        "/clearqueue — pending links हटाएं\n"
        "/status\n"
        "या सीधे deep link भेजें।"
    )


async def setbot(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    if not context.args:
        await msg.reply_text("Usage: /setbot @Links_123bot")
        return
    bot_ref = context.args[0].lstrip("@")
    settings_col.update_one({"_id": "default_source_bot"}, {"$set": {"value": bot_ref}}, upsert=True)
    await msg.reply_text(f"✅ Default source bot: @{bot_ref}")


async def settopic(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    if len(context.args) < 2:
        await msg.reply_text("Usage: /settopic -1001234567890 42")
        return
    chat_id, topic_id = context.args[0], context.args[1]
    settings_col.update_one({"_id": "target_chat_id"}, {"$set": {"value": chat_id}}, upsert=True)
    settings_col.update_one({"_id": "target_topic_id"}, {"$set": {"value": topic_id}}, upsert=True)
    await msg.reply_text(f"✅ Target set: {chat_id} → topic {topic_id}")


async def setstring_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    if not context.args:
        await msg.reply_text("Usage: /setstring <session_string>")
        return
    session_str = " ".join(context.args).strip()
    chat_id = update.effective_chat.id if update.effective_chat else user.id
    jobs_col.insert_one({
        "type": "set_session",
        "session_string": session_str,
        "requester_chat_id": chat_id,
        "status": "pending",
        "created_at": datetime.now(timezone.utc),
    })
    await msg.reply_text("⏳ Session update job queued.")


async def batch_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    settings_col.update_one({"_id": "batch_collect_active"}, {"$set": {"value": "1"}}, upsert=True)
    settings_col.update_one({"_id": "batch_seq"}, {"$set": {"value": 0}}, upsert=True)
    await msg.reply_text(
        "📦 Multi-link batch mode ON!\n"
        "अब एक-एक करके या एक साथ 10 लिंक्स भेजें (1, 2, 3... क्रम में queue होंगे)।\n"
        "पूरा होने पर /done भेजें।"
    )


async def done_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    settings_col.update_one({"_id": "batch_collect_active"}, {"$set": {"value": "0"}}, upsert=True)
    pending = jobs_col.count_documents({"type": "batch_link", "status": "pending"})
    await msg.reply_text(f"✅ Queue तैयार: {pending} links (हर लिंक के बाद 20s gap)।")


async def clearqueue_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    res = jobs_col.delete_many({"type": "batch_link", "status": "pending"})
    await msg.reply_text(f"🗑 {res.deleted_count} pending jobs हटा दिए गए।")


async def status_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    src = (settings_col.find_one({"_id": "default_source_bot"}) or {}).get("value", "not set")
    tgt = (settings_col.find_one({"_id": "target_chat_id"}) or {}).get("value", "not set")
    top = (settings_col.find_one({"_id": "target_topic_id"}) or {}).get("value", "not set")
    has_sess = bool(settings_col.find_one({"_id": "session_string"}))
    pending = jobs_col.count_documents({"status": "pending"})
    await msg.reply_text(
        f"Session in DB: {has_sess}\nBot: @{src}\nTarget: {tgt}\nTopic: {top}\nPending jobs: {pending}"
    )


async def handle_link(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return

    text = (msg.text or msg.caption or "").strip()
    links = extract_all_links(text)
    if not links:
        return

    default_bot_doc = settings_col.find_one({"_id": "default_source_bot"})
    default_bot = default_bot_doc["value"] if default_bot_doc else None

    tgt_chat = settings_col.find_one({"_id": "target_chat_id"})
    tgt_topic = settings_col.find_one({"_id": "target_topic_id"})
    if not tgt_chat or not tgt_topic:
        await msg.reply_text("❌ पहले /settopic <chat_id> <topic_id> सेट करें।")
        return

    collect_active = (settings_col.find_one({"_id": "batch_collect_active"}) or {}).get("value") == "1"
    chat_id = update.effective_chat.id if update.effective_chat else user.id
    now = datetime.now(timezone.utc)

    queued_items = []
    skipped = 0

    for idx, (bot_username, payload) in enumerate(links):
        chosen_bot = bot_username or default_bot
        if not chosen_bot:
            skipped += 1
            continue

        seq = _next_batch_seq() if collect_active else 0
        jobs_col.insert_one({
            "type": "batch_link",
            "source_bot": chosen_bot,
            "payload": payload,
            "target_chat_id": int(tgt_chat["value"]),
            "target_topic_id": int(tgt_topic["value"]),
            "requester_chat_id": chat_id,
            "batch_seq": seq,
            "cooldown_after_sec": 20,
            "status": "pending",
            "created_at": now + timedelta(milliseconds=idx),
        })
        queued_items.append(f"{seq or '•'}. @{chosen_bot} → {payload}")

    if not queued_items:
        await msg.reply_text("❌ Link में bot नहीं मिला और /setbot भी सेट नहीं है।")
        return

    reply = f"📥 Queued ({len(queued_items)}):\n" + "\n".join(queued_items[:15])
    if len(queued_items) > 15:
        reply += f"\n...और {len(queued_items) - 15} links"
    if skipped:
        reply += f"\n⚠️ {skipped} links skipped (no bot username)"
    await msg.reply_text(reply)


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    print(f"Controller bot error: {context.error}")


def build_controller_app() -> Application:
    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", start_cmd))
    app.add_handler(CommandHandler("setbot", setbot))
    app.add_handler(CommandHandler("settopic", settopic))
    app.add_handler(CommandHandler("setstring", setstring_cmd))
    app.add_handler(CommandHandler("batch", batch_cmd))
    app.add_handler(CommandHandler("done", done_cmd))
    app.add_handler(CommandHandler("clearqueue", clearqueue_cmd))
    app.add_handler(CommandHandler("status", status_cmd))
    app.add_handler(
        MessageHandler(filters.ChatType.PRIVATE & filters.TEXT & ~filters.COMMAND, handle_link)
    )
    app.add_error_handler(error_handler)
    return app
