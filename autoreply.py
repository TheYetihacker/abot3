import asyncio
import html
import logging
import time

from firebase_admin import db
from telethon import TelegramClient, events
from telethon.sessions import StringSession

# Reuse API configuration and Firebase initialization from bot.py
from bot import API_ID, API_HASH, _get_head_settings_ref


logging.basicConfig(
    format="%(asctime)s - autoreply - %(levelname)s - %(message)s",
    level=logging.INFO,
)


_worker_clients: list[TelegramClient] = []
_worker_client_tasks: list[asyncio.Task] = []
_refresh_task: asyncio.Task | None = None

# (head_id, user_id) -> list of reply unix timestamps
_reply_history: dict[tuple[str, int], list[float]] = {}

# Sliding window for limiting replies per user (per head).
_REPLY_WINDOW_SECONDS = 6 * 60 * 60  # 6 hours
_MAX_REPLIES_PER_WINDOW = 3  # first + at most 2 more within window


async def init_worker_auto_reply_listeners() -> None:
    """Initialise Telethon clients for all workers with sessions.

    This script is dedicated only to auto-reply. It reads all heads and
    workers from Firebase and starts one Telethon client per worker
    session, listening for incoming private messages.
    """

    global _worker_clients, _worker_client_tasks

    heads_ref = db.reference("heads")
    heads_data = heads_ref.get() or {}

    if not isinstance(heads_data, dict):
        return

    for head_id_key, head_data in heads_data.items():
        if not isinstance(head_data, dict):
            continue

        workers = head_data.get("workers") or {}
        if not isinstance(workers, dict):
            continue

        head_id_str = str(head_id_key)

        for worker_key, worker_info in workers.items():
            if not isinstance(worker_info, dict):
                continue

            session_str = worker_info.get("session")
            if not session_str:
                continue

            try:
                client = TelegramClient(StringSession(session_str), API_ID, API_HASH)
                await client.connect()

                if not await client.is_user_authorized():
                    logging.warning(
                        "Worker session not authorized; clearing session for head %s worker %s",
                        head_id_str,
                        worker_key,
                    )
                    try:
                        worker_ref = db.reference(f"heads/{head_id_str}/workers/{worker_key}")
                        worker_ref.update({"session": None})
                    except Exception as db_exc:  # pragma: no cover - best-effort logging
                        logging.exception(
                            "Failed to clear unauthorized session for head %s worker %s during auto-reply init: %s",
                            head_id_str,
                            worker_key,
                            db_exc,
                        )

                    try:
                        await client.disconnect()
                    except Exception:  # pragma: no cover
                        pass
                    continue

                @client.on(events.NewMessage(incoming=True))
                async def _auto_reply_handler(event, head_id=head_id_str):
                    # Only reply to personal chats, not groups or channels.
                    if not event.is_private:
                        return

                    try:
                        sender_id = event.sender_id
                        if sender_id is None:
                            return

                        key = (head_id, int(sender_id))
                        now_ts = time.time()

                        history = _reply_history.get(key, [])
                        cutoff = now_ts - _REPLY_WINDOW_SECONDS
                        recent_history = [ts for ts in history if ts >= cutoff]
                        if len(recent_history) >= _MAX_REPLIES_PER_WINDOW:
                            # Already replied maximum times in this window.
                            return

                        settings = _get_head_settings_ref(int(head_id)).get() or {}
                        if not settings.get("auto_reply_enabled", True):
                            return

                        auto_message = settings.get(
                            "auto_reply_message",
                            "Thank you for your message. We will get back to you soon.",
                        )

                        plain_text = str(auto_message)
                        html_text = f"<b>{html.escape(plain_text)}</b>"

                        await event.respond(html_text, parse_mode="html")

                        # Record this reply time for future rate limiting.
                        recent_history.append(now_ts)
                        _reply_history[key] = recent_history
                    except Exception as exc:  # pragma: no cover - best-effort logging
                        logging.exception(
                            "Failed to handle auto reply for head %s: %s",
                            head_id,
                            exc,
                        )

                _worker_clients.append(client)

                # Run each worker client in the background so it keeps
                # receiving events. Track the task so we can shut it down
                # cleanly on exit.
                task = asyncio.create_task(client.run_until_disconnected())
                _worker_client_tasks.append(task)
            except Exception as exc:  # pragma: no cover - best-effort logging
                logging.exception(
                    "Failed to start auto-reply client for head %s worker %s: %s",
                    head_id_str,
                    worker_key,
                    exc,
                )


async def _auto_reply_refresh_loop(interval_seconds: int = 60) -> None:
    """Periodically refresh Telethon auto-reply listeners.

    This picks up newly added worker sessions and restarts any stale
    connections. The interval is kept moderate to avoid excessive
    reconnects while still keeping coverage fresh.
    """

    global _worker_clients

    while True:
        await asyncio.sleep(interval_seconds)

        # Disconnect existing clients and rebuild from DB.
        for client in _worker_clients:
            try:
                await client.disconnect()
            except Exception as exc:  # pragma: no cover - best-effort logging
                logging.exception(
                    "Failed to disconnect worker client during refresh: %s",
                    exc,
                )

        _worker_clients = []
        await init_worker_auto_reply_listeners()


async def main() -> None:
    global _refresh_task

    # Initial load of all workers and start listeners.
    await init_worker_auto_reply_listeners()

    # Periodically refresh listeners so newly added workers are covered.
    _refresh_task = asyncio.create_task(_auto_reply_refresh_loop(60))

    # Keep the script alive. When the process is shutting down, asyncio.run
    # will cancel this main() coroutine with CancelledError; use that
    # opportunity to cancel/await background tasks so the loop can close
    # cleanly without pending-task warnings.
    try:
        while True:
            await asyncio.sleep(3600)
    except asyncio.CancelledError:
        # Graceful shutdown: stop the refresh loop first.
        if _refresh_task is not None and not _refresh_task.done():
            _refresh_task.cancel()
            try:
                await _refresh_task
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                logging.exception(
                    "Error while awaiting cancelled _auto_reply_refresh_loop task: %s",
                    exc,
                )

        # Disconnect all worker clients.
        for client in _worker_clients:
            try:
                await client.disconnect()
            except Exception as exc:
                logging.exception(
                    "Failed to disconnect worker client during shutdown: %s",
                    exc,
                )

        # Cancel and await all client run-until-disconnected tasks.
        for task in _worker_client_tasks:
            if task is not None and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                except Exception as exc:
                    logging.exception(
                        "Error while awaiting cancelled worker client task: %s",
                        exc,
                    )

        # Propagate cancellation back to asyncio.run so it can finish
        # shutting down the event loop.
        raise


if __name__ == "__main__":
    asyncio.run(main())
