import asyncio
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
    return text.translate(SMALL_CAPS_MAP)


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


async def send_status(chat_id: int, text: str, message_id: Optional[int] = None) -> Optional[int]:
    base = f"https://api.telegram.org/bot{BOT_TOKEN}"
    payload = {"chat_id": chat_id, "text": text}
    method = "editMessageText" if message_id is not None else "sendMessage"
    if message_id is not None:
        payload["message_id"] = message_id

    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(f"{base}/{method}", json=payload) as resp:
                data = await resp.json()
                if data.get("ok"):
                    return data["result"]["message_id"]
                if message_id is not None:
                    async with session.post(
                        f"{base}/sendMessage",
                        json={"chat_id": chat_id, "text": text},
                    ) as resp2:
                        data2 = await resp2.json()
                        if data2.get("ok"):
                            return data2["result"]["message_id"]
    except Exception as exc:
        print(f"Status update error: {exc}")
    return message_id


class BatchWorker:
    def __init__(self) -> None:
        self.client: Optional[Client] = None
        self.active_job: Optional[dict] = None
        self.batch_ids: List[int] = []
        self.last_file_at: float = 0.0
        self.batch_done_event = asyncio.Event()
        self.lock = asyncio.Lock()
        self.spin_idx = 0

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
            if DELETE_NOTICE_RE.search(text):
                self.active_job["stop_reason"] = "delete_notice"
                self.batch_done_event.set()
                return

            if msg.media:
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
        await self.start()

        while True:
            job = await jobs_col.find_one_and_update(
                {"status": "pending"},
                {"$set": {"status": "running"}},
                sort=[("created_at", 1)],
            )
            if not job:
                await asyncio.sleep(2)
                continue

            req_chat = job.get("requester_chat_id")
            try:
                if job["type"] == "set_session":
                    info = await self.switch_session(job["session_string"])
                    await jobs_col.update_one({"_id": job["_id"]}, {"$set": {"status": "done"}})
                    if req_chat:
                        await send_status(req_chat, f"✅ {sc('session active')}: {info}")

                elif job["type"] == "batch_link":
                    await self._process_batch_job(job)
                    await jobs_col.update_one({"_id": job["_id"]}, {"$set": {"status": "done"}})

                    next_pending = await jobs_col.find_one({"type": "batch_link", "status": "pending"})
                    if next_pending:
                        gap = int(job.get("cooldown_after_sec", 20))
                        for rem in range(gap, 0, -5):
                            bar = make_bar(gap - rem, gap, width=10)
                            if req_chat:
                                await send_status(
                                    req_chat,
                                    f"{self.next_spinner()} {sc('cooldown next link')}\n"
                                    f"[{bar}] {rem}s {sc('left')}",
                                )
                            await asyncio.sleep(min(5, rem))

            except Exception as exc:
                await jobs_col.update_one(
                    {"_id": job["_id"]},
                    {"$set": {"status": "failed", "error": str(exc)}},
                )
                if req_chat:
                    await send_status(req_chat, f"❌ {sc('job failed')}: {exc}")

    async def _process_batch_job(self, job: Dict) -> None:
        if self.client is None:
            raise RuntimeError("Session not logged in. Use /setstring first.")

        source_bot = job["source_bot"]
        payload = job["payload"]
        target_chat_id = int(job["target_chat_id"])
        topic_id = int(job["target_topic_id"])
        req_chat = job.get("requester_chat_id")
        seq = job.get("batch_seq", 0)

        peer = await self.client.get_chat(source_bot)
        started_at = time.monotonic()
        self.batch_ids = []
        self.last_file_at = started_at
        self.batch_done_event.clear()
        self.active_job = {"source_bot_id": peer.id, "stop_reason": "timeout"}

        prefix = f"#{seq} " if seq else ""
        status_msg_id: Optional[int] = None
        if req_chat:
            status_msg_id = await send_status(
                req_chat,
                f"{self.next_spinner()} {prefix}{sc('triggering')} @{source_bot}\n"
                f"[{make_bar(0, 1, 12)}] {sc('waiting for files')}\n"
                f"• {sc('topic')}: {topic_id} | {sc('idle')}: {int(IDLE_TIMEOUT_SEC)}s",
            )

        await self.client.send_message(peer.id, f"/start {payload}")

        last_edit_at = 0.0
        while not self.batch_done_event.is_set():
            now = time.monotonic()
            count = len(self.batch_ids)
            idle_elapsed = now - self.last_file_at
            idle_left = max(0.0, IDLE_TIMEOUT_SEC - idle_elapsed)

            if count > 0 and idle_elapsed >= IDLE_TIMEOUT_SEC:
                self.active_job["stop_reason"] = f"idle_{int(IDLE_TIMEOUT_SEC)}s"
                break

            if (now - started_at) >= MAX_BATCH_WAIT_SEC:
                self.active_job["stop_reason"] = "max_wait"
                break

            if req_chat and (now - last_edit_at) >= PROGRESS_EDIT_INTERVAL_SEC:
                idle_bar = make_bar(int(IDLE_TIMEOUT_SEC - idle_left), int(IDLE_TIMEOUT_SEC), 12)
                status_msg_id = await send_status(
                    req_chat,
                    f"{self.next_spinner()} {prefix}{sc('counting')} @{source_bot}\n"
                    f"[{idle_bar}] {idle_left:.1f}s\n"
                    f"• {sc('files')}: {count}\n"
                    f"• {sc('topic')}: {topic_id}",
                    status_msg_id,
                )
                last_edit_at = now

            await asyncio.sleep(0.5)

        stop_reason = (self.active_job or {}).get("stop_reason", "done")
        msg_ids = list(self.batch_ids)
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
        last_error = ""

        if req_chat:
            status_msg_id = await send_status(
                req_chat,
                f"{self.next_spinner()} {prefix}{sc('forwarding')} → {sc('topic')} {topic_id}\n"
                f"[{make_bar(0, max(total_pending, 1), 12)}] 0/{total_pending}\n"
                f"• {sc('counted')}: {len(msg_ids)} | {sc('stop')}: {sc(stop_reason)}",
                status_msg_id,
            )

        async with self.lock:
            for i in range(0, total_pending, 20):
                chunk = pending[i : i + 20]
                try:
                    await self.client.forward_messages(
                        chat_id=target_chat_id,
                        from_chat_id=peer.id,
                        message_ids=chunk,
                        message_thread_id=topic_id,
                    )
                    for mid in chunk:
                        await forwarded_col.update_one(
                            {"chat_id": peer.id, "msg_id": mid},
                            {"$setOnInsert": {"chat_id": peer.id, "msg_id": mid, "topic_id": topic_id}},
                            upsert=True,
                        )
                    sent += len(chunk)
                    if req_chat:
                        pct = int((sent / max(total_pending, 1)) * 100)
                        status_msg_id = await send_status(
                            req_chat,
                            f"{self.next_spinner()} {prefix}{sc('forwarding')} → {sc('topic')} {topic_id}\n"
                            f"[{make_bar(sent, max(total_pending, 1), 12)}] {pct}%\n"
                            f"• {sc('sent')}: {sent}/{total_pending}",
                            status_msg_id,
                        )
                    await asyncio.sleep(2.5)
                except FloodWait as fw:
                    if req_chat:
                        status_msg_id = await send_status(
                            req_chat,
                            f"⏸ {sc('floodwait')} {fw.value}s\n"
                            f"[{make_bar(sent, max(total_pending, 1), 12)}] {sent}/{total_pending}",
                            status_msg_id,
                        )
                    await asyncio.sleep(fw.value + 2)
                except Exception as exc:
                    failed_chunks += 1
                    last_error = str(exc)
                    print(f"Forward error ({chunk}): {exc}")
                    break

        if req_chat:
            summary = (
                f"🏁 {prefix}{sc('completed')} → {sc('topic')} {topic_id}\n"
                f"[{make_bar(sent, max(total_pending, 1), 12)}] {sent}/{total_pending}\n"
                f"• {sc('counted')}: {len(msg_ids)}\n"
                f"• {sc('reason')}: {sc(stop_reason)}"
            )
            if failed_chunks:
                summary += f"\n• {sc('error')}: {last_error}"
            await send_status(req_chat, summary, status_msg_id)
