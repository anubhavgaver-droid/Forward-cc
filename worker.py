import asyncio
import os
import re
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

DELETE_NOTICE_RE = re.compile(
    r"(these\s+files?\s+will\s+be\s+deleted|deleted\s+in\s+(5|five)\s*min)",
    re.IGNORECASE,
)

mongo = AsyncIOMotorClient(MONGO_URI)
db = mongo[DB_NAME]
settings_col = db["settings"]
jobs_col = db["jobs"]
forwarded_col = db["forwarded_msgs"]


async def notify_user(chat_id: int, text: str) -> None:
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    try:
        async with aiohttp.ClientSession() as session:
            await session.post(url, json={"chat_id": chat_id, "text": text})
    except Exception as exc:
        print(f"Notify error: {exc}")


class BatchWorker:
    def __init__(self) -> None:
        self.client: Optional[Client] = None
        self.active_job: Optional[dict] = None
        self.batch_ids: List[int] = []
        self.batch_done_event = asyncio.Event()
        self.lock = asyncio.Lock()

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
                self.batch_done_event.set()
                return

            if msg.media:
                self.batch_ids.append(msg.id)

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
                        await notify_user(req_chat, f"✅ Session active: {info}")

                elif job["type"] == "batch_link":
                    await self._process_batch_job(job)
                    await jobs_col.update_one({"_id": job["_id"]}, {"$set": {"status": "done"}})

            except Exception as exc:
                await jobs_col.update_one(
                    {"_id": job["_id"]},
                    {"$set": {"status": "failed", "error": str(exc)}},
                )
                if req_chat:
                    await notify_user(req_chat, f"❌ Job failed: {exc}")

    async def _process_batch_job(self, job: Dict) -> None:
        if self.client is None:
            raise RuntimeError("Session not logged in. Use /setstring first.")

        source_bot = job["source_bot"]
        payload = job["payload"]
        target_chat_id = int(job["target_chat_id"])
        topic_id = int(job["target_topic_id"])
        req_chat = job.get("requester_chat_id")

        peer = await self.client.get_chat(source_bot)
        self.batch_ids = []
        self.batch_done_event.clear()
        self.active_job = {"source_bot_id": peer.id}

        await self.client.send_message(peer.id, f"/start {payload}")

        try:
            await asyncio.wait_for(self.batch_done_event.wait(), timeout=240)
        except asyncio.TimeoutError:
            pass
        finally:
            msg_ids = list(self.batch_ids)
            self.active_job = None
            self.batch_ids = []

        pending = []
        for mid in msg_ids:
            exists = await forwarded_col.find_one({"chat_id": peer.id, "msg_id": mid})
            if not exists:
                pending.append(mid)

        sent = 0
        async with self.lock:
            for i in range(0, len(pending), 20):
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
                    await asyncio.sleep(2.5)
                except FloodWait as fw:
                    await asyncio.sleep(fw.value + 2)

        if req_chat:
            await notify_user(
                req_chat,
                f"✅ @{source_bot} batch done: counted={len(msg_ids)}, forwarded={sent} → topic {topic_id}",
            )
