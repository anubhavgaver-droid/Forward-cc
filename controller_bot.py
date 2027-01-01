import os
import re
import uuid
from datetime import datetime, timedelta, timezone
from typing import List, Optional, Tuple
from urllib.parse import parse_qs, unquote, urlparse

from pymongo import MongoClient, ReturnDocument
from telegram import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

BOT_TOKEN = os.environ["BOT_TOKEN"]
MONGO_URI = os.environ["MONGO_URI"]
DB_NAME = os.environ.get("MONGO_DB", "tg_batch_forwarder")
ADMIN_IDS = {int(x) for x in os.environ.get("ADMIN_IDS", "").split(",") if x.strip()}

mongo = MongoClient(MONGO_URI)
db = mongo[DB_NAME]
settings_col = db["settings"]
jobs_col = db["jobs"]
presets_col = db["topic_presets"]

SMALL_CAPS_MAP = str.maketrans(
    "abcdefghijklmnopqrstuvwxyz",
    "ᴀʙᴄᴅᴇꜰɢʜɪᴊᴋʟᴍɴᴏᴘǫʀꜱᴛᴜᴠᴡxʏᴢ",
)


def sc(text: str) -> str:
    # /commands and @usernames must stay normal or Telegram cannot tap them
    parts = re.split(r"([/@][A-Za-z0-9_]+)", text)
    return "".join(p if i % 2 else p.translate(SMALL_CAPS_MAP) for i, p in enumerate(parts))


def change_topic_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(f"🔀 {sc('change topic')}", callback_data="chg_topic_prompt")]
    ])


DEEP_LINK_PATTERNS = [
    re.compile(
        r"(?:https?://)?(?:www\.)?"
        r"(?:t\.me|tm\.me|telegram\.me|telegram\.dog|telegram\.space|tx\.me|telega\.one)"
        r"/([A-Za-z0-9_]{3,})/?\?(?:[^\s]*&)?start=([^&\s]+)",
        re.IGNORECASE,
    ),
    re.compile(
        r"tg://resolve\?[^\s]*domain=([A-Za-z0-9_]{3,})[^\s]*&start=([^&\s]+)",
        re.IGNORECASE,
    ),
    re.compile(
        r"tg://msg_url\?[^\s]*url=([^\s]+)",
        re.IGNORECASE,
    ),
]

INLINE_TOPIC_RE = re.compile(r"@t(\d+)\b", re.IGNORECASE)


def is_admin(uid: Optional[int]) -> bool:
    return bool(uid) and uid in ADMIN_IDS


def find_urls(node) -> List[str]:
    """Walk raw JSON and return every link, in order."""
    if isinstance(node, str):
        return [node] if node.startswith(("http", "tg://", "t.me/")) else []
    if isinstance(node, dict):
        node = list(node.values())
    if isinstance(node, (list, tuple)):
        return [u for child in node for u in find_urls(child)]
    return []


RANGE_RE = re.compile(r"(\d+)\s*(?:-|–|—|to)\s*(\d+)", re.IGNORECASE)


def rich_buttons(node):
    """Yield (label, url) for every button-like object in rich message JSON."""
    if isinstance(node, dict):
        if isinstance(node.get("url"), str) and "text" in node:
            label = node["text"]
            yield (label if isinstance(label, str) else str(label)), node["url"]
        node = list(node.values())
    if isinstance(node, (list, tuple)):
        for child in node:
            yield from rich_buttons(child)


def button_ranges(msg) -> List[Tuple[str, int, int]]:
    """(url, first_episode, last_episode) for every button labelled like 'Ep 401-450'."""
    buttons = []
    if msg.reply_markup:
        buttons = [(b.text, b.url) for row in msg.reply_markup.inline_keyboard for b in row if b.url]
    buttons += list(rich_buttons((msg.api_kwargs or {}).get("rich_message")))
    matches = ((url, RANGE_RE.search(label)) for label, url in buttons)
    return [(url, int(m.group(1)), int(m.group(2))) for url, m in matches if m]


def range_urls(msg, first: int, last: Optional[int]) -> Tuple[List[str], int]:
    """URLs of range buttons overlapping first..last, plus how many range buttons exist."""
    found = button_ranges(msg)
    return [u for u, low, high in found if high >= first and (last is None or low <= last)], len(found)


async def from_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    key = f"from:{user.id}"
    args = context.args or []
    if args == ["off"]:
        settings_col.delete_one({"_id": key})
        await msg.reply_text(sc("range filter off"))
        return
    if not 1 <= len(args) <= 2 or not all(a.isdigit() for a in args):
        await msg.reply_text(sc("usage: /from 401  |  /from 401 600  |  /from off"))
        return
    first = int(args[0])
    last = int(args[1]) if len(args) == 2 else None
    if last is not None and last < first:
        await msg.reply_text(sc("end number must be bigger than start"))
        return
    # links already queued (before /done, or waiting their turn) are trimmed right away
    waiting = {"type": "batch_link", "status": {"$in": ["held", "pending"]}, "ep_high": {"$ne": None}}
    if jobs_col.count_documents(waiting):
        outside = [{"ep_high": {"$lt": first}}]
        if last is not None:
            outside.append({"ep_low": {"$gt": last}})
        removed = jobs_col.delete_many({**waiting, "$or": outside}).deleted_count
        jobs_col.update_many(
            {"type": "batch_link", "status": "running", "$or": outside}, {"$set": {"cancel": True}}
        )
        left = jobs_col.count_documents(waiting)
        settings_col.delete_one({"_id": key})
        await msg.reply_text(f"🎯 {sc('removed')}: {removed} | {sc('left')}: {left}. {sc('held links start on /done')}")
        return
    settings_col.update_one({"_id": key}, {"$set": {"first": first, "last": last}}, upsert=True)
    await msg.reply_text(f"🎯 {sc('from')} {first}{f' → {last}' if last else ''}. {sc('now forward the button message')}")


def message_text(msg) -> str:
    """Text/caption plus hidden hyperlinks and inline button URLs."""
    parts = [msg.text or msg.caption or ""]
    for e in list(msg.entities or []) + list(msg.caption_entities or []):
        if e.url:
            parts.append(e.url)
    if msg.reply_markup:
        parts += [b.url for row in msg.reply_markup.inline_keyboard for b in row if b.url]
    # PTB 21.7 predates rich messages, so the raw field lands in api_kwargs
    parts += find_urls((msg.api_kwargs or {}).get("rich_message"))
    return "\n".join(parts).strip()


def extract_all_links(text: str) -> List[Tuple[Optional[str], str, Optional[int]]]:
    found: List[Tuple[Optional[str], str, Optional[int]]] = []
    seen = set()

    inline_topic_match = INLINE_TOPIC_RE.search(text)
    msg_topic_override = int(inline_topic_match.group(1)) if inline_topic_match else None
    default_override = msg_topic_override

    for line in text.splitlines():
        own = INLINE_TOPIC_RE.search(line)
        topic = int(own.group(1)) if own else default_override
        for pattern in DEEP_LINK_PATTERNS[:2]:
            for match in pattern.finditer(line):
                bot_username = match.group(1)
                payload = INLINE_TOPIC_RE.sub("", unquote(match.group(2))).strip()
                key = (bot_username.lower(), payload)
                if payload and key not in seen:
                    seen.add(key)
                    found.append((bot_username, payload, topic))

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
            found.append((bot_username, payload.strip(), msg_topic_override))

    for line in text.splitlines():
        line = line.strip()
        start_match = re.match(r"^/start(?:@[A-Za-z0-9_]+)?\s+(.+)$", line, re.IGNORECASE)
        if start_match:
            raw_payload = start_match.group(1).strip()
            line_t = INLINE_TOPIC_RE.search(raw_payload)
            t_override = int(line_t.group(1)) if line_t else msg_topic_override
            payload = INLINE_TOPIC_RE.sub("", raw_payload).strip()
            key = ("", payload)
            if payload and key not in seen:
                seen.add(key)
                found.append((None, payload, t_override))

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
    if not user or not msg:
        return
    if not is_admin(user.id):
        if not ADMIN_IDS:
            await msg.reply_text(f"Set ADMIN_IDS={user.id} in your hosting env, then redeploy.")
        return
    await msg.reply_text(
        f"⚡ {sc('advance batch controller')}\n"
        f"• /setbot @Links_123bot\n"
        f"• /settopic <chat_id> <topic_id>\n"
        f"• /topic <topic_id>  |  /chtopic <topic_id>\n"
        f"• /savetopic <name> <topic_id>\n"
        f"• /usetopic <name>  |  /topics\n"
        f"• /setstring <session_string>\n"
        f"• /batch  |  /done  |  /clearqueue\n"
        f"• /from 401  |  /from 401 600  |  /from off\n"
        f"• /status  |  /cancel  |  /retry\n"
        f"• {sc('inline topic override')}: <link> @t105",
        reply_markup=change_topic_keyboard(),
    )


async def setbot(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    if not context.args:
        await msg.reply_text(sc("usage: /setbot @Links_123bot"))
        return
    bot_ref = context.args[0].lstrip("@")
    settings_col.update_one({"_id": "default_source_bot"}, {"$set": {"value": bot_ref}}, upsert=True)
    await msg.reply_text(f"✅ {sc('source bot set')}: @{bot_ref}")


async def settopic(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    if len(context.args) < 2:
        await msg.reply_text(sc("usage: /settopic -1001234567890 42"))
        return
    chat_id, topic_id = context.args[0], context.args[1]
    if not re.fullmatch(r"-?\d+", chat_id) or not topic_id.isdigit():
        await msg.reply_text(sc("usage: /settopic -1001234567890 42"))
        return
    settings_col.update_one({"_id": "target_chat_id"}, {"$set": {"value": chat_id}}, upsert=True)
    settings_col.update_one({"_id": "target_topic_id"}, {"$set": {"value": topic_id}}, upsert=True)
    await msg.reply_text(
        f"✅ {sc('target updated')}: {chat_id} → {sc('topic')} {topic_id}",
        reply_markup=change_topic_keyboard(),
    )


async def change_topic_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    if not context.args or not context.args[0].isdigit():
        await msg.reply_text(sc("usage: /topic <topic_id>"))
        return

    tgt_chat = settings_col.find_one({"_id": "target_chat_id"})
    if not tgt_chat:
        await msg.reply_text(f"❌ {sc('set group first using /settopic <chat_id> <topic_id>')}")
        return

    new_topic = int(context.args[0])
    old_topic = (settings_col.find_one({"_id": "target_topic_id"}) or {}).get("value", "none")
    settings_col.update_one({"_id": "target_topic_id"}, {"$set": {"value": str(new_topic)}}, upsert=True)
    await msg.reply_text(
        f"🔀 {sc('topic switched')}\n"
        f"• {sc('group')}: {tgt_chat['value']}\n"
        f"• {sc('previous')}: {old_topic} → {sc('current')}: {new_topic}",
        reply_markup=change_topic_keyboard(),
    )


async def savetopic_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    if len(context.args) < 2 or not context.args[1].isdigit():
        await msg.reply_text(sc("usage: /savetopic <name> <topic_id>"))
        return
    name = context.args[0].lower().strip()
    topic_id = int(context.args[1])
    presets_col.update_one({"_id": name}, {"$set": {"topic_id": topic_id}}, upsert=True)
    await msg.reply_text(f"💾 {sc('preset saved')}: {name} → {sc('topic')} {topic_id}")


async def usetopic_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    if not context.args:
        await msg.reply_text(sc("usage: /usetopic <name>"))
        return
    name = context.args[0].lower().strip()
    doc = presets_col.find_one({"_id": name})
    if not doc:
        await msg.reply_text(f"❌ {sc('preset not found')}: {name}")
        return
    tgt_chat = settings_col.find_one({"_id": "target_chat_id"})
    if not tgt_chat:
        await msg.reply_text(f"❌ {sc('set group first using /settopic')}")
        return
    settings_col.update_one(
        {"_id": "target_topic_id"},
        {"$set": {"value": str(doc["topic_id"])}},
        upsert=True,
    )
    await msg.reply_text(
        f"🔀 {sc('active topic')}: {name} ({doc['topic_id']})",
        reply_markup=change_topic_keyboard(),
    )


async def topics_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    rows = list(presets_col.find().sort("_id", 1))
    cur_chat = (settings_col.find_one({"_id": "target_chat_id"}) or {}).get("value", "none")
    cur_topic = (settings_col.find_one({"_id": "target_topic_id"}) or {}).get("value", "none")
    lines = [
        f"📌 {sc('current target')}: {cur_chat} | {sc('topic')} {cur_topic}",
        f"🗂 {sc('saved presets')}:",
    ]
    if not rows:
        lines.append(f"• {sc('no presets saved yet')}")
    else:
        for r in rows:
            lines.append(f"• {r['_id']} → {r['topic_id']}")
    await msg.reply_text("\n".join(lines), reply_markup=change_topic_keyboard())


async def setstring_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    if not context.args:
        await msg.reply_text(sc("usage: /setstring <session_string>"))
        return
    if update.effective_chat.type != "private":
        await msg.reply_text(sc("use this only in private chat"))
        return
    session_str = "".join(context.args)
    chat_id = update.effective_chat.id if update.effective_chat else user.id
    jobs_col.insert_one({
        "type": "set_session",
        "session_string": session_str,
        "requester_chat_id": chat_id,
        "status": "pending",
        "created_at": datetime.now(timezone.utc),
    })
    try:
        await msg.delete()
    except Exception:
        pass
    await context.bot.send_message(chat_id, f"⏳ {sc('session update job queued')}")


async def batch_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    settings_col.update_one({"_id": "batch_collect_active"}, {"$set": {"value": "1"}}, upsert=True)
    if not jobs_col.count_documents({"status": "held"}):
        settings_col.update_one({"_id": "batch_seq"}, {"$set": {"value": 0}}, upsert=True)
    await msg.reply_text(
        f"📦 {sc('multi link batch mode on')}\n"
        f"• {sc('send links one by one or together')}\n"
        f"• {sc('processing starts after /done')}"
    )


async def done_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    settings_col.update_one({"_id": "batch_collect_active"}, {"$set": {"value": "0"}}, upsert=True)
    res = jobs_col.update_many({"status": "held"}, {"$set": {"status": "pending", "run_id": uuid.uuid4().hex}})
    if not res.modified_count:
        await msg.reply_text(sc("no links in batch"))
        return
    await msg.reply_text(f"▶️ {sc('batch started')}: {res.modified_count} {sc('links')}")


async def clearqueue_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    settings_col.update_one({"_id": "batch_collect_active"}, {"$set": {"value": "0"}}, upsert=True)
    res = jobs_col.delete_many({"type": "batch_link", "status": {"$in": ["pending", "held"]}})
    await msg.reply_text(f"🗑 {sc('cleared pending jobs')}: {res.deleted_count}")


async def cancel_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    res = jobs_col.update_one({"type": "batch_link", "status": "running"}, {"$set": {"cancel": True}})
    await msg.reply_text(sc("cancelling current link" if res.modified_count else "nothing is running"))


async def retry_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    res = jobs_col.update_many(
        {"type": "batch_link", "status": "failed"},
        {"$set": {"status": "pending", "cancel": False, "run_id": uuid.uuid4().hex}},
    )
    await msg.reply_text(f"🔁 {sc('requeued failed links')}: {res.modified_count}")


async def status_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return
    src = (settings_col.find_one({"_id": "default_source_bot"}) or {}).get("value", "not set")
    tgt = (settings_col.find_one({"_id": "target_chat_id"}) or {}).get("value", "not set")
    top = (settings_col.find_one({"_id": "target_topic_id"}) or {}).get("value", "not set")
    has_sess = bool(settings_col.find_one({"_id": "session_string"}))
    count = {k: jobs_col.count_documents({"type": "batch_link", "status": k})
             for k in ("held", "pending", "running", "done", "failed")}
    await msg.reply_text(
        f"📊 {sc('system status')}\n"
        f"• {sc('session in db')}: {sc(str(has_sess))}\n"
        f"• {sc('source bot')}: @{src}\n"
        f"• {sc('target chat')}: {tgt}\n"
        f"• {sc('active topic')}: {top}\n"
        + "\n".join(f"• {sc(k)}: {v}" for k, v in count.items()),
        reply_markup=change_topic_keyboard(),
    )


async def callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    user = update.effective_user
    if not query or not user or not is_admin(user.id):
        return
    await query.answer()

    if query.data == "chg_topic_prompt":
        tgt_chat = settings_col.find_one({"_id": "target_chat_id"})
        if not tgt_chat:
            await query.message.reply_text(f"❌ {sc('set group first using /settopic <chat_id> <topic_id>')}")
            return

        settings_col.update_one(
            {"_id": f"awaiting_topic:{user.id}"},
            {"$set": {"value": "1"}},
            upsert=True,
        )
        rows = list(presets_col.find().sort("_id", 1))
        preset_line = ""
        if rows:
            preset_line = "\n" + sc("presets") + ": " + ", ".join(f"{r['_id']}({r['topic_id']})" for r in rows)

        await query.message.reply_text(
            f"🔀 {sc('now send your topic')} ({sc('id or preset name')})\n"
            f"• {sc('group')}: {tgt_chat['value']}{preset_line}"
        )


async def handle_link(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    msg = update.effective_message
    if not user or not msg or not is_admin(user.id):
        return

    text = message_text(msg)

    awaiting_doc = settings_col.find_one({"_id": f"awaiting_topic:{user.id}"})
    if awaiting_doc and extract_all_links(text):
        settings_col.delete_one({"_id": f"awaiting_topic:{user.id}"})
        awaiting_doc = None
    if awaiting_doc and awaiting_doc.get("value") == "1":
        raw_val = text.lower()
        topic_id: Optional[int] = None
        if raw_val.isdigit():
            topic_id = int(raw_val)
        else:
            preset = presets_col.find_one({"_id": raw_val})
            if preset:
                topic_id = int(preset["topic_id"])

        if topic_id is None:
            await msg.reply_text(f"❌ {sc('send valid topic id or preset name')}")
            return

        tgt_chat = settings_col.find_one({"_id": "target_chat_id"})
        if not tgt_chat:
            await msg.reply_text(f"❌ {sc('set group first using /settopic')}")
            return

        old_topic = (settings_col.find_one({"_id": "target_topic_id"}) or {}).get("value", "none")
        settings_col.update_one({"_id": "target_topic_id"}, {"$set": {"value": str(topic_id)}}, upsert=True)
        settings_col.delete_one({"_id": f"awaiting_topic:{user.id}"})

        try:
            await msg.delete()
        except Exception:
            pass

        await context.bot.send_message(
            msg.chat_id,
            f"✅ {sc('topic changed')}: {old_topic} → {topic_id}",
            reply_markup=change_topic_keyboard(),
        )
        return

    wanted = settings_col.find_one({"_id": f"from:{user.id}"})
    if wanted:
        urls, total = range_urls(msg, wanted["first"], wanted.get("last"))
        if not urls:
            why = "no button in that range" if total else "no range buttons in this message"
            await msg.reply_text(f"❌ {sc(why)}. /from off")
            return
        text = "\n".join(urls)

    links = extract_all_links(text)
    if not links:
        return

    default_bot_doc = settings_col.find_one({"_id": "default_source_bot"})
    default_bot = default_bot_doc["value"] if default_bot_doc else None

    tgt_chat = settings_col.find_one({"_id": "target_chat_id"})
    tgt_topic = settings_col.find_one({"_id": "target_topic_id"})
    if not tgt_chat or not tgt_topic:
        await msg.reply_text(f"❌ {sc('set target first using /settopic <chat_id> <topic_id>')}")
        return

    collect_active = (settings_col.find_one({"_id": "batch_collect_active"}) or {}).get("value") == "1"
    chat_id = update.effective_chat.id if update.effective_chat else user.id
    now = datetime.now(timezone.utc)

    ranges = {}
    for url, low, high in button_ranges(msg):
        for _, payload, _ in extract_all_links(url):
            ranges[payload] = (low, high)

    queued_items = []
    run_id = uuid.uuid4().hex
    skipped = 0

    for idx, (bot_username, payload, t_override) in enumerate(links):
        chosen_bot = bot_username or default_bot
        if not chosen_bot:
            skipped += 1
            continue

        seq = _next_batch_seq() if collect_active else 0
        final_topic = t_override if t_override is not None else int(tgt_topic["value"])

        jobs_col.insert_one({
            "type": "batch_link",
            "source_bot": chosen_bot,
            "payload": payload,
            "target_chat_id": int(tgt_chat["value"]),
            "target_topic_id": final_topic,
            "topic_override": t_override,
            "requester_chat_id": chat_id,
            "batch_seq": seq,
            "cooldown_after_sec": 20,
            "status": "held" if collect_active else "pending",
            "run_id": run_id,
            "ep_low": ranges.get(payload, (None, None))[0],
            "ep_high": ranges.get(payload, (None, None))[1],
            "created_at": now + timedelta(milliseconds=idx),
        })
        queued_items.append(f"{seq or '•'}. @{chosen_bot} → {sc('topic')} {final_topic}")

    if not queued_items:
        await msg.reply_text(f"❌ {sc('no bot found in link and /setbot not set')}")
        return

    if wanted:
        settings_col.delete_one({"_id": f"from:{user.id}"})  # one-time filter
    reply = f"📥 {sc('queued')} ({len(queued_items)}):\n" + "\n".join(queued_items[:15])
    if len(queued_items) > 15:
        reply += f"\n...+{len(queued_items) - 15} {sc('more')}"
    if skipped:
        reply += f"\n⚠️ {skipped} {sc('skipped')}"
    await msg.reply_text(reply, reply_markup=change_topic_keyboard())


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    print(f"Controller bot error: {context.error!r}")
    if isinstance(update, Update) and update.effective_chat and is_admin(getattr(update.effective_user, "id", None)):
        await context.bot.send_message(update.effective_chat.id, f"❌ {sc('error')}: {context.error}")


async def set_menu(app: Application) -> None:
    await app.bot.set_my_commands([BotCommand(c, d) for c, d in (
        ("start", "Help"), ("batch", "Start collecting links"), ("from", "Start from episode, e.g. /from 401"), ("done", "Run the batch"),
        ("status", "Show status"), ("cancel", "Cancel current link"), ("retry", "Retry failed links"),
        ("clearqueue", "Clear queue"), ("setbot", "Set source bot"), ("settopic", "Set group and topic"),
        ("topic", "Change topic"), ("savetopic", "Save topic preset"), ("usetopic", "Use preset"),
        ("topics", "List presets"), ("setstring", "Set session string"),
    )])


def build_controller_app() -> Application:
    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", start_cmd, filters=~filters.Regex(r"^/start(@\w+)?\s")))
    app.add_handler(CommandHandler("setbot", setbot))
    app.add_handler(CommandHandler("settopic", settopic))
    app.add_handler(CommandHandler("topic", change_topic_cmd))
    app.add_handler(CommandHandler("chtopic", change_topic_cmd))
    app.add_handler(CommandHandler("savetopic", savetopic_cmd))
    app.add_handler(CommandHandler("usetopic", usetopic_cmd))
    app.add_handler(CommandHandler("topics", topics_cmd))
    app.add_handler(CommandHandler("setstring", setstring_cmd))
    app.add_handler(CommandHandler("batch", batch_cmd))
    app.add_handler(CommandHandler("done", done_cmd))
    app.add_handler(CommandHandler("clearqueue", clearqueue_cmd))
    app.add_handler(CommandHandler("status", status_cmd))
    app.add_handler(CommandHandler("cancel", cancel_cmd))
    app.add_handler(CommandHandler("retry", retry_cmd))
    app.add_handler(CommandHandler("from", from_cmd))
    app.add_handler(CallbackQueryHandler(callback_handler))
    app.add_handler(
        MessageHandler(filters.ChatType.PRIVATE & filters.UpdateType.MESSAGE & (~filters.COMMAND | filters.Regex(r"^/start")), handle_link)
    )
    app.add_error_handler(error_handler)
    return app
