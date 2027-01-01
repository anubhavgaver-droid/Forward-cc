import asyncio
import os

from aiohttp import web

from controller_bot import build_controller_app, set_menu
from worker import BatchWorker

PORT = int(os.environ.get("PORT", "10000"))


async def start_health_server() -> web.AppRunner:
    web_app = web.Application()
    web_app.router.add_get("/", lambda _r: web.Response(text="OK"))
    web_app.router.add_get("/health", lambda _r: web.Response(text="OK"))
    runner = web.AppRunner(web_app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    return runner


async def main() -> None:
    runner = await start_health_server()

    bot_app = build_controller_app()
    await bot_app.initialize()
    await bot_app.start()
    await set_menu(bot_app)
    await bot_app.updater.start_polling(drop_pending_updates=True)

    worker = BatchWorker()
    worker_task = asyncio.create_task(worker.run_loop())

    try:
        await worker_task  # if the worker dies, exit so the host restarts us
    finally:
        worker_task.cancel()
        await bot_app.updater.stop()
        await bot_app.stop()
        await bot_app.shutdown()
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
