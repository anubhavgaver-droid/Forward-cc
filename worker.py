import asyncio
import inspect
import os
import re
import time
from typing import Dict, List, Optional

import aiohttp
from motor.motor_asyncio import AsyncIOMotorClient
from pyrogram import Client, filters
from pyrogram.errors import FloodWait
from pyrogram.types import Message

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
MONGO_URI = os.environ["MONGO_URI"]
DB_NAME = os.environ.get("MONGO_DB", "tg_batch_forwarder")

IDLE_TIMEOUT_SEC = float(os.environ.get("IDLE_TIMEOUT_SEC", "20"))
FIRST_FILE_TIMEOUT_SEC = float(os.environ.get("FIRST_FILE_TIMEOUT_SEC", "60"))
MAX_BATCH_WAIT_SEC = float(os.environ.get("MAX_BATCH_WAIT_SEC", "600"))
PROGRESS_EDIT_INTERVAL_SEC = float(os.environ.get("PROGRESS_EDIT_INTERVAL_SEC", "2.5"))

DELETE_NOTICE_RE = re.compile(
    r"(these\s+files?\s+will\s+be\s+deleted|deleted\s+in\s+(5|five)\s*min)",
    re.IGNORECASE,
)

SMALL_CAPS_MAP = str.maketrans(
    "abcdefghijklmnopqrstuvwxyz",
    "ᴀʙᴄᴅᴇꜰɢʜɪᴊᴋʟᴍɴᴏᴘǫʀꜱᴛᴜᴠᴡxʏᴢ",
)
SPINNER_FRAMES = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"]


def sc(text: str) -> str:
    # /commands and @usernames must stay normal or Telegram cannot tap them
    parts = re.split(r"([/@][A-Za-z0-9_]+)", text)
    return "".join(p if i % 2 else p.translate(SMALL_CAPS_MAP) for i, p in enumerate(parts))


def make_bar(current: int, total: int, width: int = 12) -> str:
    if total <= 0:
        return "░" * width
    ratio = max(0.0, min(1.0, current / total))
    filled = int(round(ratio * width))
    return ("█" * filled) + ("░" * (width - filled))


mongo = AsyncIOMotorClient(MONGO_URI)
db = mongo[DB_NAME]
settings_col = db["settings"]
jobs_col = db["jobs"]
forwarded_col = db["forwarded_msgs"]

CHANGE_TOPIC_MARKUP = {
    "inline_keyboard": [
        [{"text": f"🔀 {sc('change topic')}", "callback_data": "chg_topic_prompt"}]
    ]
}


async def tg_post(method: str, payload: dict, retries: int = 3) -> dict:
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    timeout = aiohttp.ClientTimeout(total=15.0, connect=8.0)
    last_exc = None

    for attempt in range(1, retries + 1):
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(url, json=payload) as resp:
                    return await resp.json()
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            last_exc = exc
            if attempt < retries:
                await asyncio.sleep(0.7 * attempt)
    return {"ok": False, "error": str(last_exc)}


async def delete_msg(chat_id: int, message_id: Optional[int]) -> None:
    if not message_id:
        return
    await tg_post("deleteMessage", {"chat_id": chat_id, "message_id": message_id})


async def upsert_live_status(
    chat_id: int,
    text: str,
    message_id: Optional[int] = None,
    with_button: bool = True,
    last_text: Optional[str] = None,
) -> Optional[int]:
    if message_id is not None and last_text == text:
        return message_id

    reply_markup = CHANGE_TOPIC_MARKUP if with_button else None
    if message_id is not None:
        payload = {"chat_id": chat_id, "message_id": message_id, "text": text}
        if reply_markup:
            payload["reply_markup"] = reply_markup
        res = await tg_post("editMessageText", payload)
        if res.get("ok"):
            return message_id
        desc = (res.get("description") or "").lower()
        if "message is not modified" in desc:
            return message_id
        if res.get("error_code") == 429 or "error" in res:
            return message_id  # temporary: keep the same progress message
        await delete_msg(chat_id, message_id)

    payload = {"chat_id": chat_id, "text": text}
    if reply_markup:
        payload["reply_markup"] = reply_markup
    res = await tg_post("sendMessage", payload)
    if res.get("ok"):
        return res["result"]["message_id"]
    return None


class BatchWorker:
    def __init__(self) -> None:
        self.client: Optional[Client] = None
        self.active_job: Optional[dict] = None
        self.batch_ids: List[int] = []
        self.last_file_at: float = 0.0
        self.batch_done_event = asyncio.Event()
        self.lock = asyncio.Lock()
        self.spin_idx = 0
        self.last_status_msg_id: Optional[int] = None

    def next_spinner(self) -> str:
        frame = SPINNER_FRAMES[self.spin_idx % len(SPINNER_FRAMES)]
        self.spin_idx += 1
        return frame

    async def build_client(self, session_string: str) -> Client:
        client = Client(
            name="worker_userbot",
            api_id=API_ID,
            api_hash=API_HASH,
            session_string=session_string.strip(),
            in_memory=True,
        )

        @client.on_message(filters.private & filters.incoming)
        async def on_private(_c: Client, msg: Message) -> None:
            if not self.active_job:
                return
            source_bot_id = self.active_job.get("source_bot_id")
            sender_id = msg.from_user.id if msg.from_user else 0
            if not source_bot_id or sender_id != source_bot_id:
                return

            text = (msg.text or msg.caption or "").strip()
            # a notice may come before or on the files, so only flag it
            if DELETE_NOTICE_RE.search(text):
                self.active_job["notice"] = True

            if msg.media and "WEB_PAGE" not in str(msg.media):
                self.batch_ids.append(msg.id)
                self.last_file_at = time.monotonic()

        return client

    async def start(self) -> None:
        doc = await settings_col.find_one({"_id": "session_string"})
        session_str = (doc["value"] if doc else os.environ.get("SESSION_STRING", "")).strip()
        if not session_str:
            print("Worker waiting for session_string via /setstring or env.")
            return
        await self.switch_session(session_str)

    async def switch_session(self, session_str: str) -> str:
        new_client = await self.build_client(session_str)
        await new_client.start()
        me = await new_client.get_me()

        if self.client is not None:
            try:
                await self.client.stop()
            except Exception:
                pass

        self.client = new_client
        exported = await self.client.export_session_string()
        await settings_col.update_one({"_id": "session_string"}, {"$set": {"value": exported}}, upsert=True)
        return f"{me.first_name} ({me.id})"

    async def run_loop(self) -> None:
        await forwarded_col.create_index([("chat_id", 1), ("msg_id", 1)], unique=True)
        await jobs_col.update_many(
            {"type": "batch_link", "status": "running"},
            {"$set": {"status": "failed", "error": "interrupted by restart"}},
        )
        await jobs_col.update_many({"type": "set_session", "status": "running"}, {"$set": {"status": "pending"}})
        try:
            await self.start()
        except Exception as exc:
            print(f"Session login failed, use /setstring: {exc}")

        while True:
            try:
                await self._run_one()
            except Exception as exc:
                print(f"Worker loop error: {exc!r}")
                await asyncio.sleep(5)

    async def _run_one(self) -> None:
        # without a login, leave links queued instead of failing them all
        query = {"status": "pending"}
        if self.client is None:
            query["type"] = "set_session"
        job = await jobs_col.find_one_and_update(query, {"$set": {"status": "running"}}, sort=[("created_at", 1)])
        if not job:
            await asyncio.sleep(2)
            return
        req_chat = job.get("requester_chat_id")
        try:
            if job["type"] == "set_session":
                info = await self.switch_session(job["session_string"])
                await jobs_col.update_one({"_id": job["_id"]}, {"$set": {"status": "done"}, "$unset": {"session_string": ""}})
                if req_chat:
                    await upsert_live_status(req_chat, f"✅ {sc('session active')}: {info}")
                return

            status = await self._process_batch_job(job)
            await jobs_col.update_one({"_id": job["_id"]}, {"$set": {"status": status}})
            if await jobs_col.find_one({"type": "batch_link", "status": "pending"}):
                gap = int(job.get("cooldown_after_sec", 20))
                for rem in range(gap, 0, -3):
                    if req_chat:
                        self.last_status_msg_id = await upsert_live_status(
                            req_chat,
                            f"{self.next_spinner()} {sc('cooldown next link')}\n"
                            f"[{make_bar(gap - rem, gap)}] {rem}s {sc('left')}\n"
                            f"{await self.overall(job)}",
                            self.last_status_msg_id,
                        )
                    await asyncio.sleep(min(3, rem))
            else:
                self.last_status_msg_id = None  # next run gets a fresh message
        except FloodWait as fw:
            await jobs_col.update_one({"_id": job["_id"]}, {"$set": {"status": "pending"}})
            await asyncio.sleep(fw.value + 2)
        except Exception as exc:
            await jobs_col.update_one(
                {"_id": job["_id"]},
                {"$set": {"status": "failed", "error": str(exc)}, "$unset": {"session_string": ""}},
            )
            self.active_job = None
            if req_chat:
                await upsert_live_status(req_chat, f"❌ {sc('job failed')}: {exc}\n• /retry", self.last_status_msg_id)
            self.last_status_msg_id = None

    async def overall(self, job: Dict) -> str:
        q = {"type": "batch_link", "run_id": job.get("run_id")}
        total = await jobs_col.count_documents(q)
        finished = await jobs_col.count_documents({**q, "status": {"$in": ["done", "failed", "cancelled"]}})
        files = 0
        async for j in jobs_col.find(q):
            files += j.get("sent", 0)
        return f"📦 [{make_bar(finished, total)}] {finished}/{total} {sc('links')} | {files} {sc('files')}"

    async def cancelled(self, job: Dict) -> bool:
        doc = await jobs_col.find_one({"_id": job["_id"]})
        return bool(doc and doc.get("cancel"))

    async def forward(self, chat_id: int, from_id: int, ids: List[int], topic_id: int) -> None:
        kwargs = {}
        if topic_id:
            params = inspect.signature(self.client.forward_messages).parameters
            if "message_thread_id" not in params:
                raise RuntimeError("Installed pyrofork cannot forward into topics")
            kwargs["message_thread_id"] = topic_id
        await self.client.forward_messages(chat_id=chat_id, from_chat_id=from_id, message_ids=ids, **kwargs)

    async def _process_batch_job(self, job: Dict) -> str:
        if self.client is None:
            raise RuntimeError("Session not logged in. Use /setstring first.")

        source_bot = job["source_bot"]
        payload = job["payload"]
        target_chat_id = int(job["target_chat_id"])
        latest_topic_doc = await settings_col.find_one({"_id": "target_topic_id"})
        topic_id = int(
            job.get("topic_override")
            or (latest_topic_doc or {}).get("value")
            or job.get("target_topic_id")
            or 0
        )
        req_chat = job.get("requester_chat_id")
        seq = job.get("batch_seq", 0)

        peer = await self.client.get_chat(source_bot)
        started_at = time.monotonic()
        self.batch_ids = []
        self.last_file_at = started_at
        self.batch_done_event.clear()
        self.active_job = {"source_bot_id": peer.id, "stop_reason": "timeout"}

        prefix = f"#{seq} " if seq else ""
        status_msg_id: Optional[int] = self.last_status_msg_id
        last_txt: Optional[str] = None

        if req_chat:
            txt = (
                f"{self.next_spinner()} {prefix}{sc('triggering')} @{source_bot}\n"
                f"[{make_bar(0, 1, 12)}] {sc('waiting for files')}\n"
                f"• {sc('topic')}: {topic_id} | {sc('idle')}: {int(IDLE_TIMEOUT_SEC)}s"
            )
            status_msg_id = await upsert_live_status(req_chat, txt, status_msg_id, True, last_txt)
            last_txt = txt

        await self.client.send_message(peer.id, f"/start {payload}")

        last_edit_at = 0.0
        while not self.batch_done_event.is_set():
            now = time.monotonic()
            count = len(self.batch_ids)
            idle_elapsed = now - self.last_file_at
            idle_left = max(0.0, IDLE_TIMEOUT_SEC - idle_elapsed)

            if await self.cancelled(job):
                self.active_job["stop_reason"] = "cancelled"
                break

            if count == 0 and (now - started_at) >= FIRST_FILE_TIMEOUT_SEC:
                self.active_job["stop_reason"] = "no_files"
                break

            limit = 3 if self.active_job.get("notice") else IDLE_TIMEOUT_SEC
            if count > 0 and idle_elapsed >= limit:
                self.active_job["stop_reason"] = f"idle_{int(IDLE_TIMEOUT_SEC)}s"
                break

            if (now - started_at) >= MAX_BATCH_WAIT_SEC:
                self.active_job["stop_reason"] = "max_wait"
                break

            if req_chat and (now - last_edit_at) >= PROGRESS_EDIT_INTERVAL_SEC:
                idle_bar = make_bar(int(IDLE_TIMEOUT_SEC - idle_left), int(IDLE_TIMEOUT_SEC), 12)
                txt = (
                    f"{self.next_spinner()} {prefix}{sc('counting')} @{source_bot}\n"
                    f"[{idle_bar}] {idle_left:.1f}s\n"
                    f"• {sc('files')}: {count}\n"
                    f"• {sc('topic')}: {topic_id}\n"
                    f"{await self.overall(job)}"
                )
                status_msg_id = await upsert_live_status(req_chat, txt, status_msg_id, True, last_txt)
                last_txt = txt
                last_edit_at = now

            await asyncio.sleep(0.5)

        stop_reason = (self.active_job or {}).get("stop_reason", "done")
        msg_ids = sorted(self.batch_ids)
        self.active_job = None
        self.batch_ids = []

        pending = []
        for mid in msg_ids:
            exists = await forwarded_col.find_one({"chat_id": peer.id, "msg_id": mid})
            if not exists:
                pending.append(mid)

        total_pending = len(pending)
        sent = 0
        failed_chunks = 0
        if stop_reason == "cancelled":
            pending = []
            total_pending = 0
        last_error = ""

        if req_chat:
            txt = (
                f"{self.next_spinner()} {prefix}{sc('forwarding')} → {sc('topic')} {topic_id}\n"
                f"[{make_bar(0, max(total_pending, 1), 12)}] 0/{total_pending}\n"
                f"• {sc('counted')}: {len(msg_ids)} | {sc('stop')}: {sc(stop_reason)}"
            )
            status_msg_id = await upsert_live_status(req_chat, txt, status_msg_id, True, last_txt)
            last_txt = txt

        async with self.lock:
            i = 0
            while i < total_pending:
                if await self.cancelled(job):
                    stop_reason = "cancelled"
                    break
                chunk = pending[i : i + 20]
                try:
                    await self.forward(target_chat_id, peer.id, chunk, topic_id)
                    for mid in chunk:
                        await forwarded_col.update_one(
                            {"chat_id": peer.id, "msg_id": mid},
                            {"$setOnInsert": {"chat_id": peer.id, "msg_id": mid, "topic_id": topic_id}},
                            upsert=True,
                        )
                    sent += len(chunk)
                    i += 20
                    await jobs_col.update_one({"_id": job["_id"]}, {"$set": {"sent": sent}})
                    if req_chat:
                        pct = int((sent / max(total_pending, 1)) * 100)
                        txt = (
                            f"{self.next_spinner()} {prefix}{sc('forwarding')} → {sc('topic')} {topic_id}\n"
                            f"[{make_bar(sent, max(total_pending, 1), 12)}] {pct}%\n"
                            f"• {sc('sent')}: {sent}/{total_pending}\n"
                            f"{await self.overall(job)}"
                        )
                        status_msg_id = await upsert_live_status(req_chat, txt, status_msg_id, True, last_txt)
                        last_txt = txt
                    await asyncio.sleep(2.5)
                except FloodWait as fw:
                    if req_chat:
                        txt = (
                            f"⏸ {sc('floodwait')} {fw.value}s\n"
                            f"[{make_bar(sent, max(total_pending, 1), 12)}] {sent}/{total_pending}"
                        )
                        status_msg_id = await upsert_live_status(req_chat, txt, status_msg_id, True, last_txt)
                        last_txt = txt
                    await asyncio.sleep(fw.value + 2)
                except Exception as exc:
                    failed_chunks += 1
                    last_error = str(exc)
                    print(f"Forward error ({chunk}): {exc}")
                    break

        if stop_reason == "cancelled":
            status = "cancelled"
        elif failed_chunks or stop_reason == "no_files":
            status = "failed"
        else:
            status = "done"
        await jobs_col.update_one({"_id": job["_id"]}, {"$set": {"status": status}})

        if req_chat:
            summary = (
                f"{'🏁' if status == 'done' else '⚠️'} {prefix}{sc(status)} → {sc('topic')} {topic_id}\n"
                f"[{make_bar(sent, max(total_pending, 1), 12)}] {sent}/{total_pending}\n"
                f"• {sc('counted')}: {len(msg_ids)}\n"
                f"• {sc('reason')}: {sc(stop_reason)}"
            )
            if failed_chunks:
                summary += f"\n• {sc('error')}: {last_error}"
            summary += "\n" + await self.overall(job)
            status_msg_id = await upsert_live_status(req_chat, summary, status_msg_id, True, last_txt)
            self.last_status_msg_id = status_msg_id
        return status
