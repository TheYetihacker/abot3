import asyncio
import io
import html
import logging
import os
import random
import time

from firebase_admin import credentials, db, initialize_app
from telethon import TelegramClient, events
from telethon.errors import (
    FloodWaitError,
    InviteRequestSentError,
    ChatWriteForbiddenError,
    ChatAdminRequiredError,
    ChatRestrictedError,
    AuthKeyDuplicatedError,
)
from telethon.sessions import StringSession
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import ImportChatInviteRequest
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.error import BadRequest, RetryAfter
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

BOT_TOKEN = "7675272299:AAGyeGPOYLzv1V65w2axBDkmNq5U-7yStto"
FIREBASE_DB_URL = os.getenv("FIREBASE_DB_URL", "https://adbot3-3481c-default-rtdb.firebaseio.com/")

FIREBASE_KEY_FILE = os.getenv("FIREBASE_KEY_FILE", "firebase_key.json")
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
FIREBASE_KEY_PATH = os.getenv("FIREBASE_KEY_PATH", os.path.join(BASE_DIR, FIREBASE_KEY_FILE))

API_ID = 24384486
API_HASH = "ea089ed3d3e4b093939fa3eab6d062df"

ADMIN_USER_IDS = {7906046347}
ADMIN_USERNAMES: set[str] = set()

# Record bot start time to display runtime (uptime) on the dashboard.
START_TIME = time.time()
# Last measured ping (in milliseconds) based on the delay between an
# incoming update's timestamp and the current server time. This is an
# approximate value and is updated when admins or heads open the
# dashboard via /start or /dashboard.
LAST_PING_MS: int | None = None

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)

cred = credentials.Certificate(FIREBASE_KEY_PATH)
initialize_app(cred, {"databaseURL": FIREBASE_DB_URL})


_bot_for_logs = None
_broadcast_task: asyncio.Task | None = None
_auto_reply_refresh_task: asyncio.Task | None = None


def _is_admin_user(user) -> bool:
    if user is None:
        return False
    if user.id in ADMIN_USER_IDS:
        return True
    username = (getattr(user, "username", None) or "").lower()
    if username in ADMIN_USERNAMES:
        return True

    if not username:
        return False

    # Also check Firebase-stored admin usernames so /add03 and /rem03 persist.
    try:
        admins_ref = db.reference("admins/usernames")
        admins_data = admins_ref.get() or {}
    except Exception:
        return False

    return bool(admins_data.get(username))


def _is_head_allowed(head_user_id: int) -> bool:
    ref = db.reference(f"head_approvals/{head_user_id}")
    data = ref.get()
    if not isinstance(data, dict):
        return False
    expires_at = data.get("expires_at")
    if expires_at is None:
        return True
    try:
        expires_ts = int(expires_at)
    except (TypeError, ValueError):
        return False
    now_ts = int(time.time())
    if now_ts > expires_ts:
        try:
            ref.delete()
        except Exception:
            pass
        return False
    return True


async def _send_head_log(
    head_id: int | str, text: str, *, pin: bool = False, important: bool = False
) -> None:
    """Send a log message to the per-head log channel if configured.

    The head must have settings.log_channel_username set to a channel
    username (with or without leading @). If no bot instance is
    available yet, or no channel is configured, this is a no-op.
    """

    global _bot_for_logs
    if _bot_for_logs is None:
        return

    # Only emit logs that are explicitly marked as important. All other calls
    # act as no-ops to avoid spamming the log channel and triggering Bot API
    # flood limits.
    if not important:
        return

    head_id_str = str(head_id)
    settings_ref = db.reference(f"heads/{head_id_str}/settings")
    try:
        settings = settings_ref.get() or {}
    except Exception as exc:
        logging.exception(
            "Failed to read settings for log channel for head %s: %s",
            head_id_str,
            exc,
        )
        return

    raw = (settings.get("log_channel_username") or "").strip()
    if not raw:
        return

    # Normalise common formats: @username, t.me/username, plain username.
    lower = raw.lower()
    if "t.me/" in lower:
        after = raw.split("t.me/", 1)[1]
        username = after.split("/", 1)[0]
    else:
        username = raw.lstrip("@")

    username = username.strip()
    if not username:
        return

    chat_id = "@" + username

    try:
        try:
            msg = await _bot_for_logs.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode="Markdown",
            )
        except BadRequest as bad_exc:
            # If Telegram cannot parse Markdown entities (e.g. due to
            # unexpected characters from dynamic text), fall back to a
            # plain-text send without formatting so logs still arrive.
            logging.warning(
                "Markdown log send failed for %s head %s: %s; retrying without formatting",
                chat_id,
                head_id_str,
                bad_exc,
            )
            plain = text.replace("`", "").replace("*", "").replace("_", "")
            msg = await _bot_for_logs.send_message(
                chat_id=chat_id,
                text=plain,
            )
    except RetryAfter as rate_exc:
        # Telegram Bot API is rate-limiting log messages. Do not raise a full
        # stack trace; instead, emit a concise warning so the main bot flow
        # continues unaffected.
        retry_in = getattr(rate_exc, "retry_after", None)
        logging.warning(
            "Log flood control for %s head %s: retry after %s seconds",
            chat_id,
            head_id_str,
            retry_in,
        )
        return
    except Exception as exc:
        logging.exception(
            "Failed to send log message to %s for head %s: %s",
            chat_id,
            head_id_str,
            exc,
        )
        return

    if pin:
        try:
            await _bot_for_logs.pin_chat_message(
                chat_id=chat_id,
                message_id=msg.message_id,
                disable_notification=True,
            )
        except RetryAfter as rate_exc:
            retry_in = getattr(rate_exc, "retry_after", None)
            logging.warning(
                "Pin flood control for %s head %s: retry after %s seconds",
                chat_id,
                head_id_str,
                retry_in,
            )
        except Exception as pin_exc:
            logging.exception(
                "Failed to pin log message in %s for head %s: %s",
                chat_id,
                head_id_str,
                pin_exc,
            )


def _safe_count_children_ref(ref) -> int:
    """Safely count children for a Firebase DB reference."""

    try:
        data = ref.get()
        if isinstance(data, dict):
            return len(data)
        if isinstance(data, list):
            return len([x for x in data if x is not None])
        if data is None:
            return 0
        try:
            return int(data)
        except (TypeError, ValueError):
            return 0
    except Exception:
        return 0


def get_dashboard_stats(head_user_id: int) -> dict:
    """Return per-head stats based on data stored under heads/<user_id>."""

    workers_ref = _get_head_workers_ref(head_user_id)
    messages_ref = _get_head_messages_ref(head_user_id)
    groups_ref = _get_head_groups_ref(head_user_id)

    total_workers = _safe_count_children_ref(workers_ref)
    total_messages = _safe_count_children_ref(messages_ref)
    total_groups = _safe_count_children_ref(groups_ref)

    send_state_ref = db.reference(f"heads/{head_user_id}/send_state")
    try:
        send_state = send_state_ref.get() or {}
    except Exception:
        send_state = {}

    raw_status = str(send_state.get("status", "stopped")).lower()
    total_sent = send_state.get("total_sent", 0)
    try:
        total_sent = int(total_sent)
    except (TypeError, ValueError):
        total_sent = 0

    return {
        "total_workers": total_workers,
        "total_messages": total_messages,
        "total_groups": total_groups,
        "status": raw_status,
        "total_sent": total_sent,
    }


def _format_duration(seconds: int) -> str:
    """Format a duration in seconds as a short human-friendly string.

    Examples: 65 -> "1m 5s", 3600 -> "1h", 90061 -> "1d 1h".
    """

    seconds = max(0, int(seconds))
    days, rem = divmod(seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, seconds = divmod(rem, 60)

    parts: list[str] = []
    if days:
        parts.append(f"{days}d")
    if hours:
        parts.append(f"{hours}h")
    if minutes:
        parts.append(f"{minutes}m")
    if not parts:
        parts.append(f"{seconds}s")
    return " ".join(parts)


def build_dashboard_ui(head_user_id: int) -> tuple[str, InlineKeyboardMarkup]:
    stats = get_dashboard_stats(head_user_id)
    lang = _get_head_language(head_user_id)

    raw_status = str(stats.get("status", "stopped")).lower()
    if lang == "chinese":
        if raw_status == "running":
            status_label = "运行中"
            status_icon = "🟢"
        elif raw_status == "paused":
            status_label = "已暂停"
            status_icon = "⏸"
        else:
            status_label = "已停止"
            status_icon = "🔴"
    else:
        if raw_status == "running":
            status_label = "Running"
            status_icon = "🟢"
        elif raw_status == "paused":
            status_label = "Paused"
            status_icon = "⏸"
        else:
            status_label = "Stopped"
            status_icon = "🔴"

    total_sent = stats.get("total_sent", 0)

    # Compute bot uptime and include the last measured ping (if available)
    # in the dashboard for all heads.
    now_ts = int(time.time())
    uptime_seconds = max(0, now_ts - int(START_TIME))
    uptime_str = _format_duration(uptime_seconds)

    if lang == "chinese":
        lines = [
            "📊 *仪表盘 — 主管控制面板*",
            "",
            f"👤 *主管 ID:* `{head_user_id}`",
            "",
            f"👷 *已绑定工人账号:* `{stats['total_workers']}`",
            f"💬 *消息模版数量:* `{stats['total_messages']}`",
            f"▶️ *发送状态:* {status_icon} `{status_label}`",
            f"📨 *累计已发消息:* `{total_sent}`",
            f"⏱ *机器人已运行时间:* `{uptime_str}`",
        ]
        if LAST_PING_MS is not None:
            lines.append(f"📡 *当前延迟 (约):* `{LAST_PING_MS} ms`")
        lines.append("")
        lines.append("_使用下面的按钮在各个模块之间切换和配置系统。_")
        text = "\n".join(lines)
    else:
        lines = [
            "📊 *Dashboard — Head Control Panel*",
            "",
            f"👤 *Head ID:* `{head_user_id}`",
            "",
            f"👷 *Workers linked:* `{stats['total_workers']}`",
            f"💬 *Message templates:* `{stats['total_messages']}`",
            f"▶️ *Sending status:* {status_icon} `{status_label}`",
            f"📨 *Total messages sent:* `{total_sent}`",
            f"⏱ *Bot uptime:* `{uptime_str}`",
        ]
        if LAST_PING_MS is not None:
            lines.append(f"📡 *Ping (approx):* `{LAST_PING_MS} ms`")
        lines.append("")
        lines.append("_Use the buttons below to navigate and configure your system._")
        text = "\n".join(lines)
    if lang == "chinese":
        keyboard = [
            [InlineKeyboardButton("🚀 开始", callback_data="section_start")],
            [InlineKeyboardButton("⚙️ 设置", callback_data="section_settings")],
            [InlineKeyboardButton("💬 消息配置", callback_data="section_message_config")],
            [InlineKeyboardButton("👥 群组管理", callback_data="section_groups")],
            [InlineKeyboardButton("👤 工人账号管理", callback_data="section_manage_account")],
        ]
    else:
        keyboard = [
            [InlineKeyboardButton("🚀 Start", callback_data="section_start")],
            [InlineKeyboardButton("⚙️ Settings", callback_data="section_settings")],
            [InlineKeyboardButton("💬 Message Config", callback_data="section_message_config")],
            [InlineKeyboardButton("👥 Groups", callback_data="section_groups")],
            [InlineKeyboardButton("👤 Manage Account", callback_data="section_manage_account")],
        ]

    return text, InlineKeyboardMarkup(keyboard)


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    head_user_id = user.id

    # Always record the head's username in settings so that the admin can
    # later approve access using /approve03 @username, even if the head is
    # currently not allowed to use the bot.
    global LAST_PING_MS

    try:
        settings_ref = _get_head_settings_ref(head_user_id)
        settings = settings_ref.get() or {}

        username = (getattr(user, "username", None) or "").lower()
        updates: dict[str, object] = {}

        if username:
            updates["telegram_username"] = username

        now_ts = int(time.time())
        if "first_seen_at" not in settings:
            updates["first_seen_at"] = now_ts
        updates["last_seen_at"] = now_ts

        if updates:
            settings_ref.update(updates)
    except Exception as exc:
        logging.exception("Failed to store head telegram_username: %s", exc)

    if not _is_admin_user(user) and not _is_head_allowed(user.id):
        await update.effective_message.reply_text(
            "❌ You currently do not have permission to use this bot. To enable access, please contact an administrator.",
            parse_mode="Markdown",
        )
        return

    # Measure an approximate ping based on the difference between the
    # incoming update timestamp and current server time. This is stored
    # globally and shown on the dashboard for all heads.
    msg = update.effective_message
    if msg is not None and getattr(msg, "date", None) is not None:
        try:
            LAST_PING_MS = max(0, int((time.time() - msg.date.timestamp()) * 1000))
        except Exception:
            pass

    text, keyboard = build_dashboard_ui(head_user_id)
    await update.effective_message.reply_text(
        text=text,
        reply_markup=keyboard,
        parse_mode="Markdown",
    )


async def dashboard(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if user is None:
        return

    global LAST_PING_MS

    if not _is_admin_user(user) and not _is_head_allowed(user.id):
        await update.effective_message.reply_text(
            "❌ You currently do not have permission to use this bot. To enable access, please contact an administrator.",
            parse_mode="Markdown",
        )
        return

    # Update approximate ping when /dashboard is used as an entry point.
    msg = update.effective_message
    if msg is not None and getattr(msg, "date", None) is not None:
        try:
            LAST_PING_MS = max(0, int((time.time() - msg.date.timestamp()) * 1000))
        except Exception:
            pass

    head_user_id = user.id
    text, keyboard = build_dashboard_ui(head_user_id)
    await update.effective_message.reply_text(
        text=text,
        reply_markup=keyboard,
        parse_mode="Markdown",
    )


def _section_body(section_key: str, head_user_id: int) -> str:
    lang = _get_head_language(head_user_id)

    if lang == "chinese":
        if section_key == "section_start":
            title = "开始"
            description = "用于启动和监控推广活动的主控制区域。"
        elif section_key == "section_settings":
            title = "设置"
            description = "配置机器人、工人账号以及安全相关的全局参数。"
        elif section_key == "section_message_config":
            title = "消息配置"
            description = "创建、编辑并管理用于推广的消息模版。"
        elif section_key == "section_groups":
            title = "群组管理"
            description = "管理目标群组、分配工人账号并跟踪活动。"
        elif section_key == "section_manage_account":
            title = "工人账号管理"
            description = "添加、删除以及控制用于发消息的工人账号。"
        else:
            title = "仪表盘"
            description = "查看当前配置和实时统计信息。"

        text = (
            f"⭐ *{title}*\n\n"
            f"_{description}_\n\n"
            "使用下面的内联按钮在各个板块之间切换。"
        )
    else:
        if section_key == "section_start":
            title = "Start"
            description = "Main control area for starting and monitoring campaigns."
        elif section_key == "section_settings":
            title = "Settings"
            description = "Configure global bot, worker, and safety settings."
        elif section_key == "section_message_config":
            title = "Message Config"
            description = "Design, edit, and manage your promotion message templates."
        elif section_key == "section_groups":
            title = "Groups"
            description = "Manage target groups, assign workers, and track activity."
        elif section_key == "section_manage_account":
            title = "Manage Account"
            description = "Add, remove, and control worker accounts used for sending messages."
        else:
            title = "Dashboard"
            description = "Overview of current configuration and live stats."

        text = (
            f"⭐ *{title}*\n\n"
            f"_{description}_\n\n"
            "Use the inline buttons to move between sections."
        )

    return text


def _section_keyboard(section_key: str, lang: str) -> InlineKeyboardMarkup:
    """Minimal navigation keyboard for general sections.

    When inside a main section like Settings or Groups, only show a
    simple way to go back to the Dashboard to keep the UI clean.
    """

    if lang == "chinese":
        home_label = "🏠 仪表盘"
    else:
        home_label = "🏠 Dashboard"

    buttons = [
        [InlineKeyboardButton(home_label, callback_data="section_dashboard")],
    ]

    return InlineKeyboardMarkup(buttons)


def _manage_account_keyboard(lang: str) -> InlineKeyboardMarkup:
    """Main Manage Account menu keyboard.

    Visible only on the Manage Account main screen.
    """

    if lang == "chinese":
        add_label = "➕ 添加工人账号"
        remove_label = "➖ 删除工人账号"
        total_label = "📋 所有工人账号"
        home_label = "🏠 仪表盘"
    else:
        add_label = "➕ Add worker"
        remove_label = "➖ Remove worker"
        total_label = "📋 Total workers"
        home_label = "🏠 Dashboard"

    buttons = [
        [InlineKeyboardButton(add_label, callback_data="ma_add")],
        [InlineKeyboardButton(remove_label, callback_data="ma_remove")],
        [InlineKeyboardButton(total_label, callback_data="ma_list")],
        [InlineKeyboardButton(home_label, callback_data="section_dashboard")],
    ]
    return InlineKeyboardMarkup(buttons)


def _premium_keyboard(lang: str) -> InlineKeyboardMarkup:
    """Keyboard for Premium sending configuration (on/off, worker selection)."""

    if lang == "chinese":
        on_label = "✅ 开启高级发送"
        off_label = "⛔ 关闭高级发送"
        select_label = "👷 选择高级工人账号"
        back_label = "⬅ 返回设置"
        home_label = "🏠 仪表盘"
    else:
        on_label = "✅ Enable Premium"
        off_label = "⛔ Disable Premium"
        select_label = "👷 Select premium workers"
        back_label = "⬅ Back to Settings"
        home_label = "🏠 Dashboard"

    buttons = [
        [
            InlineKeyboardButton(on_label, callback_data="st_premium_on"),
            InlineKeyboardButton(off_label, callback_data="st_premium_off"),
        ],
        [InlineKeyboardButton(select_label, callback_data="st_premium_workers")],
        [
            InlineKeyboardButton(back_label, callback_data="section_settings"),
            InlineKeyboardButton(home_label, callback_data="section_dashboard"),
        ],
    ]
    return InlineKeyboardMarkup(buttons)


def _manage_account_flow_keyboard(lang: str) -> InlineKeyboardMarkup:
    """Keyboard for Manage Account subflows (add/remove/list)."""

    if lang == "chinese":
        back_label = "🔙 返回"
        home_label = "🏠 仪表盘"
    else:
        back_label = "🔙 Back"
        home_label = "🏠 Dashboard"

    buttons = [
        [InlineKeyboardButton(back_label, callback_data="section_manage_account")],
        [InlineKeyboardButton(home_label, callback_data="section_dashboard")],
    ]
    return InlineKeyboardMarkup(buttons)


def _msg_config_keyboard(lang: str) -> InlineKeyboardMarkup:
    """Main Message Config menu keyboard.

    Visible only on the Message Config main screen.
    """

    if lang == "chinese":
        add_label = "➕ 添加消息模版"
        remove_label = "➖ 删除消息模版"
        all_label = "📋 所有消息模版"
        home_label = "🏠 仪表盘"
    else:
        add_label = "➕ Add message"
        remove_label = "➖ Remove message"
        all_label = "📋 All messages"
        home_label = "🏠 Dashboard"

    buttons = [
        [InlineKeyboardButton(add_label, callback_data="mc_add")],
        [InlineKeyboardButton(remove_label, callback_data="mc_remove")],
        [InlineKeyboardButton(all_label, callback_data="mc_list")],
        [InlineKeyboardButton(home_label, callback_data="section_dashboard")],
    ]
    return InlineKeyboardMarkup(buttons)


def _msg_config_flow_keyboard(lang: str) -> InlineKeyboardMarkup:
    """Keyboard for Message Config subflows (add/remove/list)."""

    if lang == "chinese":
        back_label = "🔙 返回"
        home_label = "🏠 仪表盘"
    else:
        back_label = "🔙 Back"
        home_label = "🏠 Dashboard"

    buttons = [
        [InlineKeyboardButton(back_label, callback_data="section_message_config")],
        [InlineKeyboardButton(home_label, callback_data="section_dashboard")],
    ]
    return InlineKeyboardMarkup(buttons)


def _start_keyboard(lang: str) -> InlineKeyboardMarkup:
    """Keyboard for Start section to control message sending flow."""

    if lang == "chinese":
        start_label = "▶️ 开始发送"
        pause_label = "⏸ 暂停发送"
        stop_label = "⏹ 停止发送"
        home_label = "🏠 仪表盘"
    else:
        start_label = "▶️ Start sending"
        pause_label = "⏸ Pause"
        stop_label = "⏹ Stop"
        home_label = "🏠 Dashboard"

    buttons = [
        [InlineKeyboardButton(start_label, callback_data="start_run")],
        [InlineKeyboardButton(pause_label, callback_data="start_pause")],
        [InlineKeyboardButton(stop_label, callback_data="start_stop")],
        [InlineKeyboardButton(home_label, callback_data="section_dashboard")],
    ]
    return InlineKeyboardMarkup(buttons)


def _groups_keyboard(lang: str) -> InlineKeyboardMarkup:
    """Keyboard for Groups main screen.

    Used on the Groups main screen to manage scanning and listing.
    """

    if lang == "chinese":
        join_label = "➕ 加入新群组"
        select_label = "📂 选择群组"
        home_label = "🏠 仪表盘"
    else:
        join_label = "➕ Join new groups"
        select_label = "📂 Select groups"
        home_label = "🏠 Dashboard"

    buttons = [
        [InlineKeyboardButton(join_label, callback_data="gr_join")],
        [InlineKeyboardButton(select_label, callback_data="gr_select")],
        [InlineKeyboardButton(home_label, callback_data="section_dashboard")],
    ]
    return InlineKeyboardMarkup(buttons)


def _groups_flow_keyboard(lang: str) -> InlineKeyboardMarkup:
    """Keyboard for Groups subflows (worker selection, etc.)."""

    if lang == "chinese":
        back_label = "🔙 返回"
        home_label = "🏠 仪表盘"
        start_label = "▶️ 开始加群"
        pause_label = "⏸ 暂停加群"
        stop_label = "⏹ 停止加群"
    else:
        back_label = "🔙 Back"
        home_label = "🏠 Dashboard"
        start_label = "▶️ Start join"
        pause_label = "⏸ Pause join"
        stop_label = "⏹ Stop join"

    buttons = [
        [
            InlineKeyboardButton(start_label, callback_data="grj_start"),
            InlineKeyboardButton(pause_label, callback_data="grj_pause"),
            InlineKeyboardButton(stop_label, callback_data="grj_stop"),
        ],
        [InlineKeyboardButton(back_label, callback_data="section_groups")],
        [InlineKeyboardButton(home_label, callback_data="section_dashboard")],
    ]
    return InlineKeyboardMarkup(buttons)


def _groups_select_keyboard(lang: str) -> InlineKeyboardMarkup:
    if lang == "chinese":
        back_label = "🔙 返回"
        home_label = "🏠 仪表盘"
    else:
        back_label = "🔙 Back"
        home_label = "🏠 Dashboard"

    buttons = [
        [InlineKeyboardButton(back_label, callback_data="section_groups")],
        [InlineKeyboardButton(home_label, callback_data="section_dashboard")],
    ]
    return InlineKeyboardMarkup(buttons)


def _settings_keyboard(lang: str) -> InlineKeyboardMarkup:
    """Main Settings menu keyboard."""

    if lang == "chinese":
        gap_label = "⏱ 时间间隔"
        lang_label = "🌐 语言"
        auto_label = "🤖 自动回复"
        premium_label = "💎 高级发送"
        logs_label = "📡 日志频道"
        home_label = "🏠 仪表盘"
    else:
        gap_label = "⏱ Time gap"
        lang_label = "🌐 Language"
        auto_label = "🤖 Auto reply"
        premium_label = "💎 Premium"
        logs_label = "📡 Logs channel"
        home_label = "🏠 Dashboard"

    buttons = [
        [InlineKeyboardButton(gap_label, callback_data="st_gap")],
        [InlineKeyboardButton(lang_label, callback_data="st_lang")],
        [InlineKeyboardButton(auto_label, callback_data="st_auto")],
        [InlineKeyboardButton(premium_label, callback_data="st_premium")],
        [InlineKeyboardButton(logs_label, callback_data="st_logs")],
        [InlineKeyboardButton(home_label, callback_data="section_dashboard")],
    ]
    return InlineKeyboardMarkup(buttons)


def _settings_flow_keyboard(lang: str) -> InlineKeyboardMarkup:
    """Keyboard for Settings subflows (time gap, language, auto reply)."""

    if lang == "chinese":
        back_label = "🔙 返回"
        home_label = "🏠 仪表盘"
    else:
        back_label = "🔙 Back"
        home_label = "🏠 Dashboard"

    buttons = [
        [InlineKeyboardButton(back_label, callback_data="section_settings")],
        [InlineKeyboardButton(home_label, callback_data="section_dashboard")],
    ]
    return InlineKeyboardMarkup(buttons)


def _language_keyboard(lang: str) -> InlineKeyboardMarkup:
    if lang == "chinese":
        en_label = "English"
        zh_label = "中文"
        back_label = "🔙 返回"
        home_label = "🏠 仪表盘"
    else:
        en_label = "English"
        zh_label = "中文"
        back_label = "🔙 Back"
        home_label = "🏠 Dashboard"

    buttons = [
        [
            InlineKeyboardButton(en_label, callback_data="st_lang_en"),
            InlineKeyboardButton(zh_label, callback_data="st_lang_zh"),
        ],
        [
            InlineKeyboardButton(back_label, callback_data="section_settings"),
            InlineKeyboardButton(home_label, callback_data="section_dashboard"),
        ],
    ]
    return InlineKeyboardMarkup(buttons)


def _auto_reply_keyboard(lang: str) -> InlineKeyboardMarkup:
    if lang == "chinese":
        change_label = "✏ 修改自动回复内容"
        on_label = "🟢 开启"
        off_label = "🔴 关闭"
        refresh_label = "🔄 刷新工人监听"
        back_label = "🔙 返回"
        home_label = "🏠 仪表盘"
    else:
        change_label = "✏ Change message"
        on_label = "🟢 Turn ON"
        off_label = "🔴 Turn OFF"
        refresh_label = "🔄 Refresh workers"
        back_label = "🔙 Back"
        home_label = "🏠 Dashboard"

    buttons = [
        [InlineKeyboardButton(change_label, callback_data="st_auto_change")],
        [
            InlineKeyboardButton(on_label, callback_data="st_auto_on"),
            InlineKeyboardButton(off_label, callback_data="st_auto_off"),
        ],
        [InlineKeyboardButton(refresh_label, callback_data="st_auto_refresh")],
        [
            InlineKeyboardButton(back_label, callback_data="section_settings"),
            InlineKeyboardButton(home_label, callback_data="section_dashboard"),
        ],
    ]
    return InlineKeyboardMarkup(buttons)


def _get_head_workers_ref(user_id: int):
    return db.reference(f"heads/{user_id}/workers")


def _get_head_messages_ref(user_id: int):
    return db.reference(f"heads/{user_id}/messages")


def _get_head_groups_ref(user_id: int):
    return db.reference(f"heads/{user_id}/groups")


def _get_head_settings_ref(user_id: int):
    return db.reference(f"heads/{user_id}/settings")


def _get_head_language(user_id: int) -> str:
    """Return normalized language code for the given head ("english" or "chinese")."""

    try:
        settings = _get_head_settings_ref(user_id).get() or {}
    except Exception:
        settings = {}

    raw = str(settings.get("language", "english")).lower()
    if raw in ("chinese", "zh", "cn"):
        return "chinese"
    return "english"


_worker_clients: dict[str, TelegramClient] = {}
_worker_client_tasks: dict[str, asyncio.Task] = {}


async def init_worker_auto_reply_listeners() -> None:
    global _worker_clients
    global _worker_client_tasks

    dead_keys: list[str] = []
    for key, task in list(_worker_client_tasks.items()):
        if task.done():
            dead_keys.append(key)

    for key in dead_keys:
        client = _worker_clients.pop(key, None)
        _worker_client_tasks.pop(key, None)
        if client is not None:
            try:
                if client.is_connected():
                    await client.disconnect()
            except Exception as exc:
                logging.exception("Failed to clean up stale auto-reply client %s: %s", key, exc)

    heads_ref = db.reference("heads")

    # Initialize at function scope so that even if future refactors
    # accidentally reorder assignments, references to head_any_sent will
    # never raise UnboundLocalError.
    head_any_sent: bool = False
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

            client_key = f"{head_id_str}:{worker_key}"
            if client_key in _worker_clients:
                # Client for this worker already running.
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
                    except Exception as db_exc:
                        logging.exception(
                            "Failed to clear unauthorized session for head %s worker %s during auto-reply init: %s",
                            head_id_str,
                            worker_key,
                            db_exc,
                        )

                    try:
                        lang_head = _get_head_language(int(head_id_str))
                        if lang_head == "chinese":
                            log_text = (
                                "⚠️ 该工人账号会话未授权或已过期。\n"
                                "⚠️ 请在控制面板中重新添加该工人账号以生成新的会话，自动回复将仅对有效会话生效。"
                            )
                        else:
                            log_text = (
                                "⚠️ This worker session is not authorized or has expired.\n"
                                "⚠️ Please re-add this worker in the control panel to generate a new session; "
                                "auto-reply will only work for workers with valid sessions."
                            )
                        await _send_head_log(head_id_str, log_text, important=True)
                    except Exception:
                        # Best-effort logging only.
                        pass

                    try:
                        await client.disconnect()
                    except Exception:
                        pass
                    continue

                @client.on(events.NewMessage(incoming=True))
                async def _auto_reply_handler(event, head_id=head_id_str):
                    if not event.is_private:
                        return

                    try:
                        settings = _get_head_settings_ref(head_id).get() or {}
                        if not settings.get("auto_reply_enabled", True):
                            return

                        auto_message = settings.get(
                            "auto_reply_message",
                            "Thank you for your message. We will get back to you soon.",
                        )

                        # Always render auto-reply in bold for the user using
                        # HTML formatting, independent of how it is stored.
                        plain_text = str(auto_message)
                        html_text = f"<b>{html.escape(plain_text)}</b>"

                        await event.respond(html_text, parse_mode="html")
                    except Exception as exc:
                        logging.exception(
                            "Failed to handle auto reply for head %s: %s",
                            head_id,
                            exc,
                        )

                _worker_clients[client_key] = client

                task = asyncio.create_task(client.run_until_disconnected())
                _worker_client_tasks[client_key] = task
            except AuthKeyDuplicatedError as exc:
                # Telegram has invalidated this worker's auth key because it
                # was used from multiple locations. Clear the stored session so
                # it is not retried endlessly, and log a clear explanation for
                # the head.
                logging.warning(
                    "AuthKeyDuplicatedError when starting auto-reply for head %s worker %s: %s",
                    head_id_str,
                    worker_key,
                    exc,
                )
                try:
                    worker_ref = db.reference(f"heads/{head_id_str}/workers/{worker_key}")
                    worker_ref.update({"session": None})
                except Exception as db_exc:
                    logging.exception(
                        "Failed to clear invalid session for head %s worker %s during auto-reply init: %s",
                        head_id_str,
                        worker_key,
                        db_exc,
                    )

                try:
                    lang_head = _get_head_language(int(head_id_str))
                    if lang_head == "chinese":
                        log_text = (
                            "⚠️ 该工人账号的会话已失效，因为该会话在多个位置同时使用。\n"
                            "⚠️ 请在控制面板中重新添加该工人账号以生成新的会话，自动回复将仅对有效会话生效。"
                        )
                    else:
                        log_text = (
                            "⚠️ This worker's session is no longer valid because it was used "
                            "from multiple locations at the same time.\n"
                            "⚠️ Please re-add this worker in the control panel to generate a new "
                            "session; auto-reply will only work for workers with valid sessions."
                        )
                    await _send_head_log(head_id_str, log_text, important=True)
                except Exception:
                    # Best-effort logging only.
                    pass
            except Exception as exc:
                logging.exception(
                    "Failed to start auto-reply client for head %s worker %s: %s",
                    head_id_str,
                    worker_key,
                    exc,
                )


async def refresh_worker_auto_reply_listeners() -> None:
    # Refresh listeners by ensuring any newly added worker sessions
    # receive a Telethon client. Existing clients are left running so
    # that auto-reply remains stable without frequent disconnects.
    await init_worker_auto_reply_listeners()


async def _auto_reply_refresh_loop(interval_seconds: int = 900) -> None:
    """Background loop to periodically refresh worker auto-reply listeners.

    This ensures that newly added worker sessions in the database are picked
    up automatically, and that any stale Telethon connections are restarted.
    """

    while True:
        try:
            await refresh_worker_auto_reply_listeners()
        except Exception as exc:
            logging.exception(
                "Failed to refresh worker auto-reply listeners in background: %s",
                exc,
            )

        await asyncio.sleep(interval_seconds)


def _build_message_preview(text: str, max_line_len: int = 40) -> str:
    """Create a short preview as "starting line ... ending line".

    This avoids dumping full messages in the UI but lets the user
    recognize them when listing or removing.
    """

    if not text:
        return ""

    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    if not lines:
        return ""

    start = lines[0]
    end = lines[-1]

    if len(start) > max_line_len:
        start = start[: max_line_len - 3] + "..."
    if len(end) > max_line_len:
        end = end[: max_line_len - 3] + "..."

    if start == end:
        return start
    return f"{start} ... {end}"


def _parse_group_link(raw: str) -> tuple[str | None, str | None]:
    """Parse a group link or username into (kind, value).

    kind is one of "invite" (joinchat / +hash) or "username" (public @username).
    Returns (None, None) if not parseable.
    """

    if not raw:
        return None, None

    link = raw.strip()
    if not link:
        return None, None

    # Accept plain @username or username (no URL)
    if link.startswith("@") and "t.me" not in link:
        return "username", link.lstrip("@")

    lower = link.lower()

    # Normalise to something like https://t.me/...
    if lower.startswith("t.me/"):
        link = "https://" + link
        lower = link.lower()

    # Invite links: t.me/joinchat/<hash> or t.me/+<hash>
    if "joinchat" in lower or "/+" in lower:
        if "joinchat/" in lower:
            hash_part = link.split("joinchat/")[-1]
        elif "/+" in lower:
            hash_part = link.split("/+", 1)[-1]
        else:
            hash_part = link.rsplit("/", 1)[-1]

        hash_part = hash_part.split("?")[0].strip()
        if not hash_part:
            return None, None
        return "invite", hash_part

    # t.me/c/... are internal private chat links that cannot be joined directly
    if "t.me/c/" in lower:
        return None, None

    # t.me/<username>/<message_id> or t.me/<username>
    if "t.me/" in lower:
        after = link.split("t.me/", 1)[1]
        after = after.split("?", 1)[0]
        if "/" in after:
            # Ignore trailing message IDs or extra path parts; keep only username
            username = after.split("/", 1)[0]
        else:
            username = after

        username = username.strip().lstrip("@")
        if not username:
            return None, None
        return "username", username

    # Otherwise treat last path segment as username for generic URLs
    if "/" in link:
        username = link.rsplit("/", 1)[-1]
    else:
        username = link

    username = username.strip().lstrip("@")
    if not username:
        return None, None
    return "username", username


async def handle_section_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    await query.answer()

    section_key = query.data or "section_dashboard"
    user = query.from_user
    if not _is_admin_user(user) and not _is_head_allowed(user.id):
        await query.message.reply_text(
            "❌ You currently do not have permission to use this bot. To enable access, please contact an administrator.",
            parse_mode="Markdown",
        )
        return

    lang = _get_head_language(user.id)

    # Provide safe defaults so that even if an unexpected error occurs in one
    # of the branches below, we still have valid values for text and keyboard
    # when attempting to edit the message. This avoids UnboundLocalError.
    text = _section_body("section_dashboard", user.id)
    keyboard = _section_keyboard("section_dashboard", lang)

    if section_key == "section_dashboard":
        text, keyboard = build_dashboard_ui(user.id)
    elif section_key == "section_start":
        # Start section: show current sending status and controls.
        send_state_ref = db.reference(f"heads/{user.id}/send_state")
        try:
            send_state = send_state_ref.get() or {}
        except Exception:
            send_state = {}

        raw_status = str(send_state.get("status", "stopped")).lower()
        if raw_status == "running":
            status_label = "Running" if lang != "chinese" else "运行中"
        elif raw_status == "paused":
            status_label = "Paused" if lang != "chinese" else "已暂停"
        else:
            status_label = "Stopped" if lang != "chinese" else "已停止"

        time_gap = (_get_head_settings_ref(user.id).get() or {}).get("time_gap_minutes")

        if lang == "chinese":
            text = (
                "🚀 *发送控制面板*\n\n"
                f"当前状态: `{status_label}`\n"
                f"时间间隔: `{time_gap if time_gap is not None else '未设置'}` 秒\n\n"
                "使用下面的按钮来 *开始*、*暂停* 或 *停止* 群发流程。\n\n"
                "提示: 请先在 *设置 → 时间间隔* 中配置每轮发送的间隔（单位：秒）。"
            )
        else:
            text = (
                "🚀 *Sending control panel*\n\n"
                f"Current status: `{status_label}`\n"
                f"Time gap: `{time_gap if time_gap is not None else 'not set'}` seconds\n\n"
                "Use the buttons below to *start*, *pause*, or *stop* the message sending flow.\n\n"
                "Hint: configure the per-cycle time gap under *Settings → Time gap* first (in seconds)."
            )

        keyboard = _start_keyboard(lang)
    elif section_key == "section_settings":
        # Reset any in-progress flows when entering the main Settings screen.
        context.user_data.pop("st_mode", None)
        context.user_data.pop("st_step", None)
        context.user_data.pop("ma_mode", None)
        context.user_data.pop("ma_step", None)
        context.user_data.pop("ma_worker_keys", None)
        context.user_data.pop("msg_mode", None)
        context.user_data.pop("msg_step", None)
        context.user_data.pop("msg_message_keys", None)
        context.user_data.pop("gr_mode", None)
        context.user_data.pop("gr_step", None)
        context.user_data.pop("gr_worker_keys", None)

        # Load current settings for a quick summary.
        settings_ref = _get_head_settings_ref(user.id)
        settings = settings_ref.get() or {}

        time_gap = settings.get("time_gap_minutes")
        lang = settings.get("language", "english").lower()
        auto_enabled = settings.get("auto_reply_enabled", True)
        premium_enabled = bool(settings.get("premium_enabled", False))

        if lang in ("zh", "chinese"):
            lang_label = "中文"
            gap_label = (
                f"`{time_gap}` 秒" if time_gap is not None else "未设置"
            )
            auto_status = "开启" if auto_enabled else "关闭"
            premium_status = "开启" if premium_enabled else "关闭"
            text = (
                "⚙️ *设置总览*\n\n"
                f"⏱ *时间间隔:* {gap_label}\n"
                f"🌐 *语言:* `{lang_label}`\n"
                f"🤖 *自动回复:* `{auto_status}`\n"
                f"💎 *高级发送:* `{premium_status}`\n\n"
                "_请从下面的按钮中选择要配置的项目。_"
            )
        else:
            lang_label = "Chinese" if lang in ("zh", "chinese") else "English"
            auto_status = "ON" if auto_enabled else "OFF"
            premium_status = "ON" if premium_enabled else "OFF"
            gap_label = (
                f"`{time_gap}` seconds" if time_gap is not None else "not set"
            )
            text = (
                "⚙️ *Settings overview*\n\n"
                f"⏱ *Time gap:* {gap_label}\n"
                f"🌐 *Language:* `{lang_label}`\n"
                f"🤖 *Auto reply:* `{auto_status}`\n"
                f"💎 *Premium:* `{premium_status}`\n\n"
                "_Choose what you want to configure from the buttons below._"
            )
        keyboard = _settings_keyboard(lang)
    elif section_key == "section_groups":
        # Reset any in-progress group flows when entering the main
        # Groups screen, and clear other flows to avoid overlap.
        context.user_data.pop("gr_mode", None)
        context.user_data.pop("gr_step", None)
        context.user_data.pop("gr_worker_keys", None)
        context.user_data.pop("ma_mode", None)
        context.user_data.pop("ma_step", None)
        context.user_data.pop("ma_worker_keys", None)
        context.user_data.pop("msg_mode", None)
        context.user_data.pop("msg_step", None)
        context.user_data.pop("msg_message_keys", None)
        context.user_data.pop("st_mode", None)
        context.user_data.pop("st_step", None)

        text = _section_body(section_key, user.id)
        keyboard = _groups_keyboard(lang)
    elif section_key == "section_message_config":
        # Reset any in-progress message-config flows when entering
        # the main Message Config screen, and clear other flows to
        # ensure only one text flow is active at a time.
        context.user_data.pop("msg_mode", None)
        context.user_data.pop("msg_step", None)
        context.user_data.pop("msg_message_keys", None)
        context.user_data.pop("ma_mode", None)
        context.user_data.pop("ma_step", None)
        context.user_data.pop("ma_worker_keys", None)
        context.user_data.pop("gr_mode", None)
        context.user_data.pop("gr_step", None)
        context.user_data.pop("gr_worker_keys", None)
        context.user_data.pop("st_mode", None)
        context.user_data.pop("st_step", None)

        text = _section_body(section_key, user.id)
        keyboard = _msg_config_keyboard(lang)
    elif section_key == "section_manage_account":
        # Entering Manage Account: clear any other in-progress flows so
        # that worker operations do not overlap with message/groups/settings.
        context.user_data.pop("ma_mode", None)
        context.user_data.pop("ma_step", None)
        context.user_data.pop("ma_worker_keys", None)
        context.user_data.pop("msg_mode", None)
        context.user_data.pop("msg_step", None)
        context.user_data.pop("msg_message_keys", None)
        context.user_data.pop("gr_mode", None)
        context.user_data.pop("gr_step", None)
        context.user_data.pop("gr_worker_keys", None)
        context.user_data.pop("st_mode", None)
        context.user_data.pop("st_step", None)

        text = _section_body(section_key, user.id)
        keyboard = _manage_account_keyboard(lang)
    elif section_key == "st_premium":
        settings_ref = _get_head_settings_ref(user.id)
        settings = settings_ref.get() or {}
        premium_enabled = bool(settings.get("premium_enabled", False))
        premium_worker_keys = settings.get("premium_worker_keys") or []
        if not isinstance(premium_worker_keys, list):
            premium_worker_keys = []

        workers_ref = _get_head_workers_ref(user.id)
        workers = workers_ref.get() or {}

        selected_lines: list[str] = []
        for key in premium_worker_keys:
            data = workers.get(str(key)) or {}
            phone = data.get("phone", str(key))
            username = data.get("username") or data.get("first_name") or "-"
            selected_lines.append(f"`{phone}` — _{username}_")

        if selected_lines:
            workers_block = "\n".join(f"• {ln}" for ln in selected_lines)
        else:
            workers_block = "(none)" if lang != "chinese" else "(未选择)"

        if lang == "chinese":
            status_label = "开启" if premium_enabled else "关闭"
            text = (
                "💎 *高级发送配置*\n\n"
                f"当前状态: `{status_label}`\n"
                f"已选择的高级工人账号:\n{workers_block}\n\n"
                "高级发送开启后，被选中的工人账号将在群发时使用它们自己的“已保存的消息”内容，"
                "并以隐藏转发的方式发送（如果有高级表情，将一并发送）。"
            )
        else:
            status_label = "ON" if premium_enabled else "OFF"
            text = (
                "💎 *Premium sending configuration*\n\n"
                f"Current status: `{status_label}`\n"
                f"Selected premium workers:\n{workers_block}\n\n"
                "When Premium is enabled, selected workers will use their own Saved Messages "
                "for group sends, sent as copy so it does not look forwarded (including premium emojis)."
            )
        keyboard = _premium_keyboard(lang)
    elif section_key == "st_premium_on":
        settings_ref = _get_head_settings_ref(user.id)
        try:
            settings_ref.update({"premium_enabled": True})
        except Exception as exc:
            logging.exception("Failed to enable premium sending: %s", exc)

        # After updating, show the premium status screen again.
        settings = settings_ref.get() or {}
        premium_enabled = bool(settings.get("premium_enabled", False))
        premium_worker_keys = settings.get("premium_worker_keys") or []
        if not isinstance(premium_worker_keys, list):
            premium_worker_keys = []

        workers_ref = _get_head_workers_ref(user.id)
        workers = workers_ref.get() or {}

        selected_lines: list[str] = []
        for key in premium_worker_keys:
            data = workers.get(str(key)) or {}
            phone = data.get("phone", str(key))
            username = data.get("username") or data.get("first_name") or "-"
            selected_lines.append(f"`{phone}` — _{username}_")

        if selected_lines:
            workers_block = "\n".join(f"• {ln}" for ln in selected_lines)
        else:
            workers_block = "(none)" if lang != "chinese" else "(未选择)"

        if lang == "chinese":
            status_label = "开启" if premium_enabled else "关闭"
            text = (
                "💎 *高级发送配置*\n\n"
                f"当前状态: `{status_label}`\n"
                f"已选择的高级工人账号:\n{workers_block}\n\n"
                "高级发送开启后，被选中的工人账号将在群发时使用它们自己的“已保存的消息”内容，"
                "并以隐藏转发的方式发送（如果有高级表情，将一并发送）。"
            )
        else:
            status_label = "ON" if premium_enabled else "OFF"
            text = (
                "💎 *Premium sending configuration*\n\n"
                f"Current status: `{status_label}`\n"
                f"Selected premium workers:\n{workers_block}\n\n"
                "When Premium is enabled, selected workers will use their own Saved Messages "
                "for group sends, sent as copy so it does not look forwarded (including premium emojis)."
            )

        keyboard = _premium_keyboard(lang)
    elif section_key == "st_premium_off":
        settings_ref = _get_head_settings_ref(user.id)
        try:
            settings_ref.update({"premium_enabled": False})
        except Exception as exc:
            logging.exception("Failed to disable premium sending: %s", exc)

        settings = settings_ref.get() or {}
        premium_enabled = bool(settings.get("premium_enabled", False))
        premium_worker_keys = settings.get("premium_worker_keys") or []
        if not isinstance(premium_worker_keys, list):
            premium_worker_keys = []

        workers_ref = _get_head_workers_ref(user.id)
        workers = workers_ref.get() or {}

        selected_lines: list[str] = []
        for key in premium_worker_keys:
            data = workers.get(str(key)) or {}
            phone = data.get("phone", str(key))
            username = data.get("username") or data.get("first_name") or "-"
            selected_lines.append(f"`{phone}` — _{username}_")

        if selected_lines:
            workers_block = "\n".join(f"• {ln}" for ln in selected_lines)
        else:
            workers_block = "(none)" if lang != "chinese" else "(未选择)"

        if lang == "chinese":
            status_label = "开启" if premium_enabled else "关闭"
            text = (
                "💎 *高级发送配置*");
            text += (
                "\n\n"
                f"当前状态: `{status_label}`\n"
                f"已选择的高级工人账号:\n{workers_block}\n\n"
                "高级发送开启后，被选中的工人账号将在群发时使用它们自己的“已保存的消息”内容，"
                "并以隐藏转发的方式发送（如果有高级表情，将一并发送）。"
            )
        else:
            status_label = "ON" if premium_enabled else "OFF"
            text = (
                "💎 *Premium sending configuration*\n\n"
                f"Current status: `{status_label}`\n"
                f"Selected premium workers:\n{workers_block}\n\n"
                "When Premium is enabled, selected workers will use their own Saved Messages "
                "for group sends, sent as copy so it does not look forwarded (including premium emojis)."
            )

        keyboard = _premium_keyboard(lang)
    elif section_key == "st_premium_workers":
        # Begin worker selection flow for premium sending.
        settings_ref = _get_head_settings_ref(user.id)
        settings = settings_ref.get() or {}
        premium_worker_keys = settings.get("premium_worker_keys") or []
        if not isinstance(premium_worker_keys, list):
            premium_worker_keys = []

        workers_ref = _get_head_workers_ref(user.id)
        workers = workers_ref.get() or {}

        if not workers or not isinstance(workers, dict):
            if lang == "chinese":
                text = "⚠️ _当前没有可用的工人账号，请先添加工人账号。_"
            else:
                text = "⚠️ _No worker accounts available. Please add workers first._"
            keyboard = _premium_keyboard(lang)
        else:
            items = sorted(
                workers.items(),
                key=lambda kv: kv[1].get("created_at", 0) if isinstance(kv[1], dict) else 0,
            )
            keys = [k for k, _ in items]
            context.user_data["st_mode"] = "premium_workers"
            context.user_data["st_step"] = "indices"
            context.user_data["st_premium_worker_keys"] = keys

            lines: list[str] = []
            for idx, (key, data) in enumerate(items, start=1):
                phone = data.get("phone", "unknown") if isinstance(data, dict) else str(key)
                username = (
                    data.get("username") or data.get("first_name") or "-"
                    if isinstance(data, dict)
                    else "-"
                )
                mark = " (⭐)" if key in premium_worker_keys or str(key) in premium_worker_keys else ""
                lines.append(f"*{idx}.* `{phone}` — _{username}_{mark}")

            workers_text = "\n".join(lines)
            if lang == "chinese":
                text = (
                    "👷 *选择高级工人账号*\n\n"
                    f"当前可用工人账号:\n{workers_text}\n\n"
                    "请发送要启用高级发送的工人账号*序号*，可以发送多个，例如 `1` 或 `1,2,4`。\n"
                    "发送 `0` 可清除所有已选高级工人账号。"
                )
            else:
                text = (
                    "👷 *Select premium workers*\n\n"
                    f"Available workers:\n{workers_text}\n\n"
                    "Send the *serial numbers* of workers to enable Premium for, e.g. `1` or `1,2,4`.\n"
                    "Send `0` to clear all selected premium workers."
                )

            keyboard = _settings_flow_keyboard(lang)
    elif section_key == "ma_add":
        context.user_data["ma_mode"] = "add"
        context.user_data["ma_step"] = "phone"
        if lang == "chinese":
            text = (
                "👤 *添加工人账号*\n\n"
                "请发送工人账号的*国际格式手机号*，例如：`+861234567890`。\n\n"
                "_之后我会要求您以 `1.2.3.4.5` 的格式发送验证码。_"
            )
        else:
            text = (
                "👤 *Add worker account*\n\n"
                "Send the worker's phone number in *international format* "
                "(for example: `+911234567890`).\n\n"
                "_After that, I'll ask you for the OTP in `1.2.3.4.5` format._"
            )
        keyboard = _manage_account_flow_keyboard(lang)
    elif section_key == "ma_list":
        ref = _get_head_workers_ref(user.id)
        workers = ref.get() or {}

        if not workers:
            if lang == "chinese":
                text = "📋 *工人账号总览*\n\n_当前还没有与此头账户关联的工人账号。_"
            else:
                text = "📋 *Total workers*\n\n_No workers linked to this head account yet._"
        else:
            items = sorted(
                workers.items(),
                key=lambda kv: kv[1].get("created_at", 0),
            )
            context.user_data["ma_worker_keys"] = [k for k, _ in items]

            lines = []
            for idx, (_, data) in enumerate(items, start=1):
                phone = data.get("phone", "unknown")
                username = data.get("username") or data.get("first_name") or "-"
                lines.append(f"*{idx}.* `{phone}` — _{username}_")

            workers_text = "\n".join(lines)
            if lang == "chinese":
                text = f"📋 *工人账号总览*\n\n{workers_text}"
            else:
                text = f"📋 *Total workers*\n\n{workers_text}"

        keyboard = _manage_account_flow_keyboard(lang)
    elif section_key == "ma_remove":
        ref = _get_head_workers_ref(user.id)
        workers = ref.get() or {}

        if not workers:
            if lang == "chinese":
                text = "➖ *移除工人账号*\n\n_当前没有可移除的工人账号。_"
            else:
                text = "➖ *Remove worker*\n\n_No workers found to remove._"
        else:
            items = sorted(
                workers.items(),
                key=lambda kv: kv[1].get("created_at", 0),
            )
            keys = [k for k, _ in items]
            context.user_data["ma_mode"] = "remove"
            context.user_data["ma_step"] = "index"
            context.user_data["ma_worker_keys"] = keys

            lines = []
            for idx, (_, data) in enumerate(items, start=1):
                phone = data.get("phone", "unknown")
                username = data.get("username") or data.get("first_name") or "-"
                lines.append(f"*{idx}.* `{phone}` — _{username}_")

            workers_text = "\n".join(lines)
            if lang == "chinese":
                text = (
                    "➖ *移除工人账号*\n\n" + workers_text +
                    "\n\n请发送要移除的工人账号的*序号*（例如：`1` 或 `2`）。"
                )
            else:
                text = (
                    "➖ *Remove worker*\n\n" + workers_text +
                    "\n\nSend the *serial number* (for example: `1` or `2`) of the worker to remove."
                )

        keyboard = _manage_account_flow_keyboard(lang)
    elif section_key == "start_run":
        # Start the sending flow for this head.
        send_state_ref = db.reference(f"heads/{user.id}/send_state")
        try:
            if _all_workers_currently_resting(user.id):
                # During automatic rest, do not allow forcing the flow back to
                # running. The broadcast loop will continue automatically once
                # the workers' rest periods end. Also emit a log in the head's
                # log channel so it is clear that the bot is resting rather
                # than stuck.
                if lang == "chinese":
                    text = (
                        "⏸ *当前所有工人账号都处于休息时间*\n\n"
                        "休息期间无法强制开始群发。休息结束后，系统会自动继续发送。"
                    )
                    log_text = (
                        "⏸ 从控制面板点击了开始，但当前所有工人账号都在休息中。"
                        "休息结束后将自动继续发送。"
                    )
                else:
                    text = (
                        "⏸ *All worker accounts are currently in a rest period.*\n\n"
                        "You cannot force-start the broadcast during this break. "
                        "It will continue automatically after the rest is over."
                    )
                    log_text = (
                        "⏸ Start pressed while all worker accounts are currently in a rest "
                        "period. Broadcast will automatically resume after their rest "
                        "finishes."
                    )

                try:
                    await _send_head_log(
                        user.id,
                        log_text,
                        important=True,
                    )
                except Exception as exc:
                    logging.exception(
                        "Failed to log start-during-rest event for head %s: %s",
                        user.id,
                        exc,
                    )
            else:
                # Record that a new sending session has started for this head.
                # last_sent_ts is reset so the first round can run immediately.
                # session_start_ts and session_start_total_sent are used later to
                # compute total run time and per-session message count when the
                # user presses Stop.
                current_state = send_state_ref.get() or {}
                current_total_raw = current_state.get("total_sent", 0)
                try:
                    current_total = int(current_total_raw)
                except (TypeError, ValueError):
                    current_total = 0

                send_state_ref.update(
                    {
                        "status": "running",
                        "last_sent_ts": 0,
                        "session_start_ts": int(time.time()),
                        "session_start_total_sent": current_total,
                    }
                )
                if lang == "chinese":
                    text = (
                        "▶️ *已开始群发流程*\n\n"
                        "机器人将在配置的时间间隔后按轮询方式向各个群组发送消息。"
                    )
                else:
                    text = (
                        "▶️ *Message sending started*\n\n"
                        "The bot will now send messages to your groups in round-robin "
                        "according to the configured time gap."
                    )

                # Log start event to the head's log channel.
                lang_for_log = lang
                if lang_for_log == "chinese":
                    log_text = "▶️ 已从控制面板开始发送。"
                else:
                    log_text = "▶️ Sending started from the control panel."
                await _send_head_log(
                    user.id,
                    log_text,
                    important=True,
                )
        except Exception as exc:
            logging.exception("Failed to start sending flow for head %s: %s", user.id, exc)
            text = (
                "⚠️ _Could not start the sending flow right now. Please try again later._"
            )
        keyboard = _start_keyboard(lang)
    elif section_key == "start_pause":
        # Pause the sending flow for this head.
        send_state_ref = db.reference(f"heads/{user.id}/send_state")
        try:
            send_state_ref.update({"status": "paused"})
            if lang == "chinese":
                text = (
                    "⏸ *已暂停群发流程*\n\n"
                    "在重新点击 *开始发送* 之前，不会再发送新的消息。"
                )
            else:
                text = (
                    "⏸ *Message sending paused*\n\n"
                    "No new messages will be sent until you press *Start sending* again."
                )

            lang_for_log = lang
            if lang_for_log == "chinese":
                log_text = "⏸ 已从控制面板暂停发送。"
            else:
                log_text = "⏸ Sending paused from the control panel."
            await _send_head_log(
                user.id,
                log_text,
                important=True,
            )
        except Exception as exc:
            logging.exception("Failed to pause sending flow for head %s: %s", user.id, exc)
            text = (
                "⚠️ _Could not pause the sending flow right now. Please try again later._"
            )
        keyboard = _start_keyboard(lang)
    elif section_key == "start_stop":
        # Stop the sending flow for this head.
        send_state_ref = db.reference(f"heads/{user.id}/send_state")
        try:
            send_state_ref.update({"status": "stopped", "last_sent_ts": None})
            if lang == "chinese":
                text = (
                    "⏹ *已停止群发流程*\n\n"
                    "要重新开始，请点击 *开始发送* 按钮。"
                )
            else:
                text = (
                    "⏹ *Message sending stopped*\n\n"
                    "Press *Start sending* again if you want to restart the flow."
                )

            lang_for_log = lang
            if lang_for_log == "chinese":
                log_text = "⏹ 已从控制面板停止发送。"
            else:
                log_text = "⏹ Sending stopped from the control panel."
            await _send_head_log(
                user.id,
                log_text,
                important=True,
            )

            # After stopping, send a pinned summary for this head to the
            # logs channel so the user has a snapshot of the current state.
            try:
                head_ref = db.reference(f"heads/{user.id}")
                head_data = head_ref.get() or {}
            except Exception:
                head_data = {}

            workers = head_data.get("workers") or {}
            total_workers = sum(1 for v in workers.values() if isinstance(v, dict))

            messages = head_data.get("messages") or {}
            total_messages = sum(1 for v in messages.values() if isinstance(v, dict))

            send_state = head_data.get("send_state") or {}
            total_sent_raw = send_state.get("total_sent", 0)
            try:
                total_sent = int(total_sent_raw)
            except (TypeError, ValueError):
                total_sent = 0

            # Compute how long the current sending session ran using
            # session_start_ts recorded when Start was pressed.
            session_start_raw = send_state.get("session_start_ts")
            try:
                session_start_ts = int(session_start_raw)
            except (TypeError, ValueError):
                session_start_ts = None

            now_utc_ts = int(time.time())
            if session_start_ts is not None and session_start_ts > 0:
                duration_sec = max(0, now_utc_ts - session_start_ts)
            else:
                duration_sec = 0

            # Build a human-friendly duration label in seconds.
            if duration_sec <= 0:
                duration_label = "0s"
            else:
                duration_label = f"{duration_sec}s"

            # Compute how many messages were sent in this session by
            # subtracting the counter at session start from the current
            # total_sent.
            session_start_total_raw = send_state.get("session_start_total_sent", 0)
            try:
                session_start_total = int(session_start_total_raw)
            except (TypeError, ValueError):
                session_start_total = 0

            session_sent = max(0, total_sent - session_start_total)

            # Count distinct skipped group ids across all workers.
            skipped_groups: set[int] = set()
            for w_info in workers.values():
                if not isinstance(w_info, dict):
                    continue
                st = w_info.get("send_state") or {}
                skip_raw = st.get("skip_chat_ids") or []
                if isinstance(skip_raw, list):
                    for val in skip_raw:
                        try:
                            skipped_groups.add(int(val))
                        except (TypeError, ValueError):
                            continue

            skipped_count = len(skipped_groups)

            # Use UTC timestamp for clarity.
            timestamp_utc = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(now_utc_ts))

            if lang == "chinese":
                summary_text = (
                    f"📊 *停止后摘要*，头账户 `{user.id}`\n"
                    f"🕒 *UTC 时间:* `{timestamp_utc}`\n\n"
                    f"👷 *已连接工人账号数:* `{total_workers}`\n"
                    f"💬 *消息模板数量:* `{total_messages}`\n"
                    f"📨 *本次会话发送消息数:* `{session_sent}`\n"
                    f"📨 _历史累计发送消息数:_ `{total_sent}`\n"
                    f"⚠️ *因错误被跳过的群数量（去重）:* `{skipped_count}`\n"
                    f"⏱ *本次会话持续时间:* `{duration_label}`\n"
                )
            else:
                summary_text = (
                    f"📊 *Summary after stop* for head `{user.id}`\n"
                    f"🕒 *UTC time:* `{timestamp_utc}`\n\n"
                    f"👷 *Workers linked:* `{total_workers}`\n"
                    f"💬 *Message templates:* `{total_messages}`\n"
                    f"📨 *Messages sent this session:* `{session_sent}`\n"
                    f"📨 _Messages sent (all time):_ `{total_sent}`\n"
                    f"⚠️ *Distinct groups currently skipped due to errors:* `{skipped_count}`\n"
                    f"⏱ *Session duration:* `{duration_label}`\n"
                )

            await _send_head_log(user.id, summary_text, pin=True, important=True)
        except Exception as exc:
            logging.exception("Failed to stop sending flow for head %s: %s", user.id, exc)
            text = (
                "⚠️ _Could not stop the sending flow right now. Please try again later._"
            )
        keyboard = _start_keyboard(lang)
    elif section_key == "gr_join":
        # User will choose one worker; then they will upload a txt file
        # with group links that this worker should join.
        ref = _get_head_workers_ref(user.id)
        workers = ref.get() or {}

        if not workers:
            if lang == "chinese":
                text = (
                    "➕ *加入新群组*\n\n"
                    "_当前没有可用的工人账号。请先在_ *工人账号管理* _中添加至少一个工人账号。_"
                )
            else:
                text = (
                    "➕ *Join new groups*\n\n"
                    "_No worker accounts found. Add at least one worker first from_ *Manage Account* _section._"
                )
        else:
            items = sorted(
                workers.items(),
                key=lambda kv: kv[1].get("created_at", 0),
            )
            keys = [k for k, _ in items]
            context.user_data["gr_mode"] = "join_new"
            context.user_data["gr_step"] = "select_worker"
            context.user_data["gr_worker_keys"] = keys

            lines = []
            for idx, (_, data) in enumerate(items, start=1):
                phone = data.get("phone", "unknown")
                username = data.get("username") or data.get("first_name") or "-"
                lines.append(f"*{idx}.* `{phone}` — _{username}_")

            workers_text = "\n".join(lines)
            if lang == "chinese":
                text = (
                    "➕ *加入新群组*\n\n" + workers_text +
                    "\n\n请发送需要加入新群组的工人账号的*序号*。"
                )
            else:
                text = (
                    "➕ *Join new groups*\n\n" + workers_text +
                    "\n\nSend the *serial number* of the worker account that should join the new groups."
                )

        keyboard = _groups_flow_keyboard(lang)
    elif section_key == "grj_start":
        # Resume or start the group-joining flow for this head.
        join_state_ref = db.reference(f"heads/{user.id}/group_join_state")
        try:
            join_state_ref.update({"status": "running"})
            if lang == "chinese":
                text = "▶️ *加群流程已设置为运行状态。*\n\n如果当前正在处理链接，将在下一次检查时继续加入。"
            else:
                text = (
                    "▶️ *Group-join process set to RUNNING.*\n\n"
                    "If a join batch is in progress, it will resume on the next check."
                )
        except Exception as exc:
            logging.exception("Failed to set group_join_state to running for head %s: %s", user.id, exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法更新加群状态，请稍后再试。_"
            else:
                text = "⚠️ _Could not update group-join state right now. Please try again later._"
        keyboard = _groups_flow_keyboard(lang)
    elif section_key == "grj_pause":
        # Pause the group-joining flow for this head.
        join_state_ref = db.reference(f"heads/{user.id}/group_join_state")
        try:
            join_state_ref.update({"status": "paused"})
            if lang == "chinese":
                text = "⏸ *加群流程已暂停。*\n\n当前轮结束前将不再加入新的群，直到您点击开始。"
            else:
                text = (
                    "⏸ *Group-join process paused.*\n\n"
                    "No further joins will be attempted until you press Start."
                )
        except Exception as exc:
            logging.exception("Failed to set group_join_state to paused for head %s: %s", user.id, exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法暂停加群流程，请稍后再试。_"
            else:
                text = "⚠️ _Could not pause the group-join process right now. Please try again later._"
        keyboard = _groups_flow_keyboard(lang)
    elif section_key == "grj_stop":
        # Stop the group-joining flow for this head.
        join_state_ref = db.reference(f"heads/{user.id}/group_join_state")
        try:
            join_state_ref.update({"status": "stopped"})
            if lang == "chinese":
                text = "⏹ *加群流程已停止。*\n\n正在进行的批次会在下一次检查时立刻终止。"
            else:
                text = (
                    "⏹ *Group-join process stopped.*\n\n"
                    "Any in-progress batch will terminate on the next check."
                )
        except Exception as exc:
            logging.exception("Failed to set group_join_state to stopped for head %s: %s", user.id, exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法停止加群流程，请稍后再试。_"
            else:
                text = "⚠️ _Could not stop the group-join process right now. Please try again later._"
        keyboard = _groups_flow_keyboard(lang)
    elif section_key == "gr_select":
        # User will choose one worker, then select groups/channels from
        # that worker's dialogs for sending.
        ref = _get_head_workers_ref(user.id)
        workers = ref.get() or {}

        if not workers:
            if lang == "chinese":
                text = (
                    "📂 *选择群组*\n\n"
                    "_当前没有可用的工人账号。请先在_ *工人账号管理* _中添加至少一个工人账号。_"
                )
            else:
                text = (
                    "📂 *Select groups*\n\n"
                    "_No worker accounts found. Add at least one worker first from_ *Manage Account* _section._"
                )
        else:
            items = sorted(
                workers.items(),
                key=lambda kv: kv[1].get("created_at", 0),
            )
            keys = [k for k, _ in items]
            context.user_data["gr_mode"] = "select_groups"
            context.user_data["gr_step"] = "select_worker"
            context.user_data["gr_worker_keys"] = keys

            lines = []
            for idx, (_, data) in enumerate(items, start=1):
                phone = data.get("phone", "unknown")
                username = data.get("username") or data.get("first_name") or "-"
                lines.append(f"*{idx}.* `{phone}` — _{username}_")

            workers_text = "\n".join(lines)
            if lang == "chinese":
                text = (
                    "📂 *选择群组*\n\n" + workers_text +
                    "\n\n请发送需要配置群组的工人账号的*序号*。"
                )
            else:
                text = (
                    "📂 *Select groups*\n\n" + workers_text +
                    "\n\nSend the *serial number* of the worker account whose groups/channels you want to select."
                )

        keyboard = _groups_select_keyboard(lang)
    elif section_key == "mc_add":
        context.user_data["msg_mode"] = "add"
        context.user_data["msg_step"] = "content"
        if lang == "chinese":
            text = (
                "💬 *添加消息模版*\n\n"
                "请先发送第 1 条工人账号在群组中要使用的完整消息内容。\n\n"
                "_可以包含多行文本、链接以及表情符号。稍后我会提示您继续发送下一条，或发送 `0` 结束添加。_"
            )
        else:
            text = (
                "💬 *Add message template*\n\n"
                "Send the first full message that workers will use in groups.\n\n"
                "_You can include multiple lines, links, and emojis as needed. "
                "After this, you can send more templates or type `0` when you are done._"
            )
        keyboard = _msg_config_flow_keyboard(lang)
    elif section_key == "st_gap":
        context.user_data["st_mode"] = "gap"
        context.user_data["st_step"] = "value"

        settings_ref = _get_head_settings_ref(user.id)
        settings = settings_ref.get() or {}
        current_gap = settings.get("time_gap_minutes")

        if lang == "chinese":
            gap_label = (
                f"`{current_gap}` 秒" if current_gap is not None else "未设置"
            )
            text = (
                "⏱ *时间间隔配置*\n\n"
                f"当前间隔: {gap_label}\n\n"
                "请发送新的*秒数*（例如：`1` 或 `5`）。"
            )
        else:
            text = (
                "⏱ *Time gap configuration*\n\n"
                f"Current gap: `{current_gap if current_gap is not None else 'not set'}` seconds.\n\n"
                "Send the new time gap in *seconds* (for example: `1` or `5`)."
            )
        keyboard = _settings_flow_keyboard(lang)
    elif section_key == "st_lang":
        settings_ref = _get_head_settings_ref(user.id)
        settings = settings_ref.get() or {}
        current_lang = settings.get("language", "english").lower()
        if current_lang in ("zh", "chinese"):
            current_label_en = "Chinese"
            current_label_zh = "中文"
        else:
            current_label_en = "English"
            current_label_zh = "英文"

        if lang == "chinese":
            text = (
                "🌐 *语言配置*\n\n"
                f"当前语言: *{current_label_zh}*\n\n"
                "请使用下面的按钮在 *英文* 和 *中文* 之间切换机器人语言。\n\n"
                "如果您愿意，也可以手动输入 `english` 或 `chinese`。"
            )
        else:
            text = (
                "🌐 *Language configuration*\n\n"
                f"Current language: *{current_label_en}*\n\n"
                "Use the buttons below to switch the bot language to *English* or *Chinese*.\n\n"
                "You can still type `english` or `chinese` manually if you prefer."
            )
        keyboard = _language_keyboard(lang)
    elif section_key == "st_lang_en":
        settings_ref = _get_head_settings_ref(user.id)
        try:
            settings_ref.update({"language": "english"})
            text = (
                "✅ *Language updated* to *English*.\n\n"
                "All future texts from the bot will be shown in English where supported."
            )
        except Exception as exc:
            logging.exception("Failed to update language via button: %s", exc)
            text = "⚠️ _Could not save the language setting right now. Please try again later._"

        keyboard = _language_keyboard(lang)
    elif section_key == "st_lang_zh":
        settings_ref = _get_head_settings_ref(user.id)
        try:
            settings_ref.update({"language": "chinese"})
            text = (
                "✅ *语言已切换为中文。*\n\n"
                "之后机器人会尽可能使用中文显示所有文本。"
            )
        except Exception as exc:
            logging.exception("Failed to update language via button: %s", exc)
            text = "⚠️ _暂时无法保存语言设置，请稍后再试。_"

        keyboard = _language_keyboard(lang)
    elif section_key == "st_auto":
        settings_ref = _get_head_settings_ref(user.id)
        settings = settings_ref.get() or {}
        auto_enabled = settings.get("auto_reply_enabled", True)
        auto_message = settings.get("auto_reply_message") or "Thank you for your message. We will get back to you soon."

        status = "ON" if auto_enabled else "OFF"
        preview = _build_message_preview(auto_message)

        if lang == "chinese":
            status_label = "开启" if auto_enabled else "关闭"
            text = (
                "🤖 *自动回复配置*\n\n"
                f"状态: `{status_label}`\n"
                f"当前回复预览: `{preview}`\n\n"
                "使用下面的按钮可以修改自动回复内容、开启/关闭自动回复，\n"
                "或刷新工人监听器以覆盖所有工人会话。\n\n"
                "也可以直接在这里发送一条新消息来更新自动回复；发送 `off` 可关闭自动回复，\n"
                "发送 `default` 可恢复默认自动回复内容。"
            )
        else:
            text = (
                "🤖 *Auto reply configuration*\n\n"
                f"Status: `{status}`\n"
                f"Current reply (preview): `{preview}`\n\n"
                "Use the buttons below to change the message, turn auto reply on/off,\n"
                "or refresh worker listeners so auto-reply covers all worker sessions.\n\n"
                "You can also send a new message here directly to update it; send `off` to disable,\n"
                "or `default` to restore the default message."
            )
        keyboard = _auto_reply_keyboard(lang)
    elif section_key == "st_emoji":
        # Configure an optional emoji/text prefix to prepend to all
        # broadcast messages sent to groups.
        context.user_data["st_mode"] = "emoji"
        context.user_data["st_step"] = "value"

        settings_ref = _get_head_settings_ref(user.id)
        settings = settings_ref.get() or {}
        current = settings.get("broadcast_emoji_prefix") or "(none)"

        if lang == "chinese":
            text = (
                "✨ *消息表情配置*\n\n"
                f"当前前缀: `{current}`\n\n"
                "请发送你想要添加在每条群发消息前面的表情或短文本，例如 `🔥` 或 `⭐️⭐️`。\n\n"
                "发送 `off` 可以清除前缀并仅发送原始消息内容。"
            )
        else:
            text = (
                "✨ *Message emoji configuration*\n\n"
                f"Current prefix: `{current}`\n\n"
                "Send the emoji or short text you want to prepend to every broadcast message, "
                "for example `🔥` or `⭐️⭐️`.\n\n"
                "Send `off` to clear the prefix and send only the original message text."
            )

        keyboard = _settings_flow_keyboard(lang)
    elif section_key == "st_auto_change":
        context.user_data["st_mode"] = "auto"
        context.user_data["st_step"] = "value"

        settings_ref = _get_head_settings_ref(user.id)
        settings = settings_ref.get() or {}
        auto_message = settings.get("auto_reply_message") or "Thank you for your message. We will get back to you soon."
        preview = _build_message_preview(auto_message)

        if lang == "chinese":
            text = (
                "✏ *修改自动回复内容*\n\n"
                f"当前回复预览: `{preview}`\n\n"
                "现在发送一条新的*自动回复消息*来更新内容。\n\n"
                "你也可以发送 `off` 来关闭自动回复，或发送 `default` 来恢复默认自动回复内容。"
            )
        else:
            text = (
                "✏ *Change auto reply message*\n\n"
                f"Current reply (preview): `{preview}`\n\n"
                "Send a new *auto-reply message* now to update it.\n\n"
                "You can still send `off` to disable auto-replies, or `default` to restore the default message."
            )
        keyboard = _settings_flow_keyboard(lang)
    elif section_key == "st_auto_on":
        settings_ref = _get_head_settings_ref(user.id)
        settings = settings_ref.get() or {}

        auto_message = settings.get("auto_reply_message") or "Thank you for your message. We will get back to you soon."
        try:
            settings_ref.update(
                {
                    "auto_reply_enabled": True,
                    "auto_reply_message": auto_message,
                }
            )
            status = "ON"
            preview = _build_message_preview(auto_message)
            if lang == "chinese":
                text = (
                    "✅ *自动回复已开启。*\n\n"
                    f"状态: `开启`\n"
                    f"当前回复预览: `{preview}`\n\n"
                    "可以使用下面的按钮来修改自动回复内容、关闭自动回复或刷新工人监听器。"
                )
            else:
                text = (
                    "✅ *Auto reply turned ON.*\n\n"
                    f"Status: `{status}`\n"
                    f"Current reply (preview): `{preview}`\n\n"
                    "Use the buttons below to change the message, turn auto reply off, or refresh workers."
                )
        except Exception as exc:
            logging.exception("Failed to enable auto reply: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法开启自动回复，请稍后再试。_"
            else:
                text = "⚠️ _Could not enable auto reply right now. Please try again later._"

        keyboard = _auto_reply_keyboard(lang)
    elif section_key == "st_auto_off":
        settings_ref = _get_head_settings_ref(user.id)
        try:
            settings_ref.update({"auto_reply_enabled": False})
            if lang == "chinese":
                text = "✅ *自动回复已关闭。*\n\n可以使用下面的按钮重新开启或修改自动回复内容。"
            else:
                text = "✅ *Auto reply disabled.*\n\nUse the buttons below to turn it back on or change the message."
        except Exception as exc:
            logging.exception("Failed to disable auto reply: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法关闭自动回复，请稍后再试。_"
            else:
                text = "⚠️ _Could not disable auto reply right now. Please try again later._"

        keyboard = _auto_reply_keyboard(lang)
    elif section_key == "st_logs":
        # Configure per-head logs channel where the bot will send
        # operational logs (sends, joins, errors, etc.).
        context.user_data["st_mode"] = "logs"
        context.user_data["st_step"] = "value"

        settings_ref = _get_head_settings_ref(user.id)
        settings = settings_ref.get() or {}
        current = settings.get("log_channel_username") or "(not set)"

        if lang == "chinese":
            text = (
                "📡 *日志频道配置*\n\n"
                f"当前日志频道: `{current}`\n\n"
                "发送你自己的 *日志频道用户名*，例如 `@mylogschannel` 或 `https://t.me/mylogschannel`。\n\n"
                "发送 `off` 可以关闭日志推送。确保机器人是该频道的成员，最好是管理员。"
            )
        else:
            text = (
                "📡 *Logs channel configuration*\n\n"
                f"Current logs channel: `{current}`\n\n"
                "Send your *personal logs channel username*, for example `@mylogschannel` "
                "or `https://t.me/mylogschannel`.\n\n"
                "Send `off` to disable logs. Make sure the bot is a member (ideally admin) "
                "of that channel so it can send messages."
            )

        keyboard = _settings_flow_keyboard(lang)
    elif section_key == "st_auto_refresh":
        try:
            await refresh_worker_auto_reply_listeners()

            settings_ref = _get_head_settings_ref(user.id)
            settings = settings_ref.get() or {}
            auto_enabled = settings.get("auto_reply_enabled", True)
            auto_message = settings.get("auto_reply_message") or "Thank you for your message. We will get back to you soon."
            status = "ON" if auto_enabled else "OFF"
            preview = _build_message_preview(auto_message)
            if lang == "chinese":
                status_label = "开启" if auto_enabled else "关闭"
                text = (
                    "🔄 *工人自动回复监听器已刷新。*\n\n"
                    f"状态: `{status_label}`\n"
                    f"当前回复预览: `{preview}`\n\n"
                    "所有在数据库中保存了会话的工人账号现在都已被自动回复覆盖。"
                )
            else:
                text = (
                    "🔄 *Worker auto-reply listeners refreshed.*\n\n"
                    f"Status: `{status}`\n"
                    f"Current reply (preview): `{preview}`\n\n"
                    "All workers with a saved session in DB are now covered by auto-reply."
                )
        except Exception as exc:
            logging.exception("Failed to refresh worker auto-reply listeners: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法刷新工人自动回复监听器，请稍后再试。_"
            else:
                text = "⚠️ _Could not refresh worker auto-reply listeners right now. Please try again later._"

        keyboard = _auto_reply_keyboard(lang)
    elif section_key == "mc_list":
        ref = _get_head_messages_ref(user.id)
        messages = ref.get() or {}

        if not messages:
            text = "📋 *All messages*\n\n_No message templates saved yet._"
        else:
            items = sorted(
                messages.items(),
                key=lambda kv: kv[1].get("created_at", 0),
            )
            context.user_data["msg_message_keys"] = [k for k, _ in items]

            lines = []
            for idx, (_, data) in enumerate(items, start=1):
                body = data.get("text", "")
                preview = _build_message_preview(body)
                lines.append(f"*{idx}.* `{preview}`")

            if lang == "chinese":
                text = "📋 *所有消息模版*\n\n" + "\n".join(lines)
            else:
                text = "📋 *All messages*\n\n" + "\n".join(lines)

        keyboard = _msg_config_flow_keyboard(lang)
    elif section_key == "mc_remove":
        ref = _get_head_messages_ref(user.id)
        messages = ref.get() or {}

        if not messages:
            if lang == "chinese":
                text = "➖ *移除消息模版*\n\n_当前没有可移除的消息模版。_"
            else:
                text = "➖ *Remove message*\n\n_No message templates found to remove._"
        else:
            items = sorted(
                messages.items(),
                key=lambda kv: kv[1].get("created_at", 0),
            )
            keys = [k for k, _ in items]
            context.user_data["msg_mode"] = "remove"
            context.user_data["msg_step"] = "index"
            context.user_data["msg_message_keys"] = keys

            lines = []
            for idx, (_, data) in enumerate(items, start=1):
                body = data.get("text", "")
                preview = _build_message_preview(body)
                lines.append(f"*{idx}.* `{preview}`")

            if lang == "chinese":
                text = (
                    "➖ *移除消息模版*\n\n" + "\n".join(lines) +
                    "\n\n请发送要移除的消息模版的*序号*（例如：`1` 或 `2`）。"
                )
            else:
                text = (
                    "➖ *Remove message*\n\n" + "\n".join(lines) +
                    "\n\nSend the *serial number* (for example: `1` or `2`) of the message to remove."
                )
    try:
        await query.edit_message_text(
            text=text,
            reply_markup=keyboard,
            parse_mode="Markdown",
        )
    except BadRequest as exc:
        # Ignore harmless "Message is not modified" errors when the content
        # and reply markup are identical.
        if "Message is not modified" in str(exc):
            return
        logging.exception(
            "Failed to edit message for section %s (head %s): %s",
            section_key,
            user.id,
            exc,
        )
 

async def handle_manage_account_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    # Some environments may initialise user_data as None; normalise to a
    # dict to avoid AttributeError when accessing it.
    if context.user_data is None:
        context.user_data = {}

    mode = context.user_data.get("ma_mode")
    step = context.user_data.get("ma_step")

    if not mode or not step:
        return

    message = update.effective_message
    user = update.effective_user
    lang = _get_head_language(user.id)

    if mode == "add" and step == "phone":
        phone = message.text.strip()
        context.user_data["ma_phone"] = phone

        if lang == "chinese":
            otp_sending_text = "📨 正在向您的工人账号发送验证码…… _请稍候。_"
        else:
            otp_sending_text = "📨 Sending OTP to your worker account... _please wait a moment._"

        await message.reply_text(otp_sending_text, parse_mode="Markdown")

        try:
            session = StringSession()
            client = TelegramClient(session, API_ID, API_HASH)
            await client.connect()
            sent = await client.send_code_request(phone)
            session_str = session.save()
            await client.disconnect()

            context.user_data["ma_session"] = session_str
            # Telethon requires the phone_code_hash returned in the
            # send_code_request result in order to complete sign_in.
            context.user_data["ma_phone_code_hash"] = getattr(sent, "phone_code_hash", None)
            context.user_data["ma_step"] = "otp"

            if lang == "chinese":
                otp_sent_text = (
                    "✅ *验证码已发送！*\n\n"
                    "请按照 `1.2.3.4.5` 的格式发送验证码。"
                )
            else:
                otp_sent_text = (
                    "✅ *OTP sent!*\n\nPlease send the OTP in `1.2.3.4.5` format."
                )

            await message.reply_text(otp_sent_text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to send OTP for worker add: %s", exc)
            if lang == "chinese":
                error_text = "⚠️ _无法发送验证码，请检查手机号格式后重试。_"
            else:
                error_text = "⚠️ _Could not send OTP. Please check the number format and try again._"

            await message.reply_text(error_text, parse_mode="Markdown")
            context.user_data.pop("ma_mode", None)
            context.user_data.pop("ma_step", None)
            context.user_data.pop("ma_phone", None)
            context.user_data.pop("ma_session", None)

    elif mode == "add" and step == "otp":
        raw_code = message.text.strip()
        code = raw_code.replace(".", "").replace(" ", "")
        phone = context.user_data.get("ma_phone")
        session_str = context.user_data.get("ma_session")
        phone_code_hash = context.user_data.get("ma_phone_code_hash")

        if not phone or not session_str or not phone_code_hash:
            if lang == "chinese":
                expired_text = "⚠️ _会话已过期，请重新开始添加工人账号。_"
            else:
                expired_text = "⚠️ _Session expired. Please start adding the worker again._"

            await message.reply_text(expired_text, parse_mode="Markdown")
            context.user_data.clear()
            return

        try:
            client = TelegramClient(StringSession(session_str), API_ID, API_HASH)
            await client.connect()
            await client.sign_in(phone=phone, code=code, phone_code_hash=phone_code_hash)

            me = await client.get_me()
            final_session = client.session.save()

            ref = _get_head_workers_ref(user.id)
            worker_data = {
                "session": final_session,
                "phone": phone,
                "user_id": me.id,
                "first_name": getattr(me, "first_name", None),
                "username": getattr(me, "username", None),
                "created_at": int(time.time()),
            }
            ref.push(worker_data)

            await client.disconnect()

            # Ensure auto-reply listeners are refreshed so this new worker
            # account is immediately covered without needing manual refresh.
            try:
                await refresh_worker_auto_reply_listeners()
            except Exception as exc:
                logging.exception(
                    "Failed to refresh auto-reply listeners after adding worker: %s",
                    exc,
                )

            if lang == "chinese":
                success_text = (
                    "✅ *工人账号添加成功！*\n\n"
                    "该账号已保存到您的主账号下，可以用于群发消息。"
                )
            else:
                success_text = (
                    "✅ *Worker added successfully!*\n\n"
                    "This account is now saved under your head account and can be used for group messaging."
                )

            await message.reply_text(success_text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to confirm OTP / add worker: %s", exc)
            if lang == "chinese":
                fail_text = "⚠️ _验证码验证失败，请确认验证码是否正确，然后再试一次。_"
            else:
                fail_text = "⚠️ _Failed to confirm OTP. Please make sure the code is correct and try again._"

            await message.reply_text(fail_text, parse_mode="Markdown")
        finally:
            context.user_data.pop("ma_mode", None)
            context.user_data.pop("ma_step", None)
            context.user_data.pop("ma_phone", None)
            context.user_data.pop("ma_session", None)
            context.user_data.pop("ma_phone_code_hash", None)

    elif mode == "remove" and step == "index":
        idx_text = message.text.strip()
        keys = context.user_data.get("ma_worker_keys") or []

        try:
            idx = int(idx_text)
        except ValueError:
            if lang == "chinese":
                text = "⚠️ _请输入有效的数字，例如 `1` 或 `2`。_"
            else:
                text = "⚠️ _Please send a valid number like `1` or `2`._"
            await message.reply_text(text, parse_mode="Markdown")
            return

        if idx < 1 or idx > len(keys):
            if lang == "chinese":
                text = "⚠️ _序号超出范围，请查看列表后重新输入。_"
            else:
                text = "⚠️ _Serial number out of range. Check the list and try again._"
            await message.reply_text(text, parse_mode="Markdown")
            return

        key_to_remove = keys[idx - 1]
        ref = _get_head_workers_ref(user.id)
        try:
            ref.child(key_to_remove).delete()
            if lang == "chinese":
                text = "✅ *工人账号已成功移除。*"
            else:
                text = "✅ *Worker removed successfully.*"
            await message.reply_text(text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to remove worker: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法移除工人账号，请稍后再试。_"
            else:
                text = "⚠️ _Could not remove worker. Please try again later._"
            await message.reply_text(text, parse_mode="Markdown")
        finally:
            context.user_data.pop("ma_mode", None)
            context.user_data.pop("ma_step", None)
            context.user_data.pop("ma_worker_keys", None)


async def handle_message_config_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    mode = context.user_data.get("msg_mode")
    step = context.user_data.get("msg_step")

    if not mode or not step:
        return

    message = update.effective_message
    user = update.effective_user
    lang = _get_head_language(user.id)

    if mode == "add" and step == "content":
        body_raw = message.text or ""
        body = body_raw.strip()

        # If the user types 0, finish the multi-add flow without saving this input.
        if body == "0":
            if lang == "chinese":
                text = (
                    "✅ *已结束添加消息模版。*\n\n"
                    "本次会话中已发送的消息模版都会用于后续的群发。"
                )
            else:
                text = (
                    "✅ *Finished adding message templates.*\n\n"
                    "All templates you sent in this session will be used for future broadcasts."
                )
            await message.reply_text(text, parse_mode="Markdown")
            context.user_data.pop("msg_mode", None)
            context.user_data.pop("msg_step", None)
            return

        # Otherwise, treat the message as a template to save and keep the flow active.
        ref = _get_head_messages_ref(user.id)
        try:
            ref.push(
                {
                    "text": body_raw,
                    "created_at": int(time.time()),
                }
            )

            if lang == "chinese":
                text = (
                    "✅ *消息模版已保存！*\n\n"
                    "所有工人账号在群发消息时都可以使用这条模版。\n\n"
                    "请继续发送下一条消息模版，或发送 `0` 结束添加。"
                )
            else:
                text = (
                    "✅ *Message template saved!*\n\n"
                    "All workers will be able to use this message when sending in groups.\n\n"
                    "Send the next template now, or type `0` if you are done adding messages."
                )
            await message.reply_text(text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to save message template: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法保存该消息，请稍后再试。_"
            else:
                text = "⚠️ _Could not save this message right now. Please try again later._"
            await message.reply_text(text, parse_mode="Markdown")
            # On error, end the add flow so the user can restart cleanly.
            context.user_data.pop("msg_mode", None)
            context.user_data.pop("msg_step", None)

    elif mode == "remove" and step == "index":
        idx_text = message.text.strip()
        keys = context.user_data.get("msg_message_keys") or []

        try:
            idx = int(idx_text)
        except ValueError:
            if lang == "chinese":
                text = "⚠️ _请输入有效的数字，例如 `1` 或 `2`。_"
            else:
                text = "⚠️ _Please send a valid number like `1` or `2`._"
            await message.reply_text(text, parse_mode="Markdown")
            return

        if idx < 1 or idx > len(keys):
            if lang == "chinese":
                text = "⚠️ _序号超出范围，请查看列表后重新输入。_"
            else:
                text = "⚠️ _Serial number out of range. Check the list and try again._"
            await message.reply_text(text, parse_mode="Markdown")
            return

        key_to_remove = keys[idx - 1]
        ref = _get_head_messages_ref(user.id)
        try:
            ref.child(key_to_remove).delete()
            if lang == "chinese":
                text = "✅ *消息模版已成功移除。*"
            else:
                text = "✅ *Message template removed successfully.*"
            await message.reply_text(text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to remove message template: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法移除该消息模版，请稍后再试。_"
            else:
                text = "⚠️ _Could not remove this message. Please try again later._"
            await message.reply_text(text, parse_mode="Markdown")
        finally:
            context.user_data.pop("msg_mode", None)
            context.user_data.pop("msg_step", None)
            context.user_data.pop("msg_message_keys", None)


async def handle_groups_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    mode = context.user_data.get("gr_mode")
    step = context.user_data.get("gr_step")

    if not mode or not step:
        return

    message = update.effective_message
    user = update.effective_user
    lang = _get_head_language(user.id)

    # Flow: manually select which groups/channels a worker will send to.
    if mode == "select_groups" and step == "select_worker":
        # Choose which worker account we will scan dialogs for.
        if not isinstance(message.text, str):
            if lang == "chinese":
                text = "⚠️ _请仅发送工人账号的序号，例如 `1` 或 `2`。_"
            else:
                text = "⚠️ _Please send the serial number as plain text, for example `1` or `2`._"
            await message.reply_text(text, parse_mode="Markdown")
            return

        idx_text = message.text.strip()
        keys = context.user_data.get("gr_worker_keys") or []

        try:
            idx = int(idx_text)
        except ValueError:
            if lang == "chinese":
                text = "⚠️ _请输入有效的数字，例如 `1` 或 `2`。_"
            else:
                text = "⚠️ _Please send a valid number like `1` or `2`._"
            await message.reply_text(text, parse_mode="Markdown")
            return

        if idx < 1 or idx > len(keys):
            if lang == "chinese":
                text = "⚠️ _序号超出范围，请查看列表后重新输入。_"
            else:
                text = "⚠️ _Serial number out of range. Check the list and try again._"
            await message.reply_text(text, parse_mode="Markdown")
            return

        worker_key = keys[idx - 1]
        workers_ref = _get_head_workers_ref(user.id)
        worker_data = workers_ref.child(worker_key).get() or {}
        session_str = worker_data.get("session")
        if not session_str:
            if lang == "chinese":
                text = "⚠️ _无法加载所选工人账号的会话，请重试或重新添加该工人账号。_"
            else:
                text = (
                    "⚠️ _Could not load the selected worker session. Try again or re-add the worker._"
                )
            await message.reply_text(text, parse_mode="Markdown")
            context.user_data.pop("gr_mode", None)
            context.user_data.pop("gr_step", None)
            context.user_data.pop("gr_worker_keys", None)
            return

        # Scan all dialogs (groups + channels) from this worker.
        try:
            client = TelegramClient(StringSession(session_str), API_ID, API_HASH)
            await client.connect()

            dialog_chat_ids: list[int] = []
            dialog_titles: list[str] = []

            async for dialog in client.iter_dialogs():
                entity = dialog.entity
                chat_id = getattr(entity, "id", None)
                if chat_id is None:
                    continue

                # Include both groups and channels.
                is_group = getattr(dialog, "is_group", False)
                is_channel = getattr(dialog, "is_channel", False)
                if not (is_group or is_channel):
                    continue

                title = getattr(entity, "title", None) or getattr(
                    entity, "first_name", None
                ) or "Chat"
                dialog_chat_ids.append(int(chat_id))
                dialog_titles.append(str(title))

            await client.disconnect()
        except AuthKeyDuplicatedError as exc:
            # Telegram has invalidated this worker's session because it was
            # used from multiple locations at the same time. Clear the
            # stored session and tell the head to re-add this worker.
            logging.warning(
                "AuthKeyDuplicatedError while loading dialogs for head %s worker %s: %s",
                user.id,
                worker_key,
                exc,
            )
            try:
                worker_ref = db.reference(f"heads/{user.id}/workers/{worker_key}")
                worker_ref.update({"session": None})
            except Exception as db_exc:
                logging.exception(
                    "Failed to clear invalid session for head %s worker %s: %s",
                    user.id,
                    worker_key,
                    db_exc,
                )

            if lang == "chinese":
                text = (
                    "⚠️ _该工人账号的会话已失效，因为该会话在多个位置同时使用。_\n"
                    "⚠️ _请在控制面板中重新添加该工人账号以生成新的会话，然后再选择群组。_"
                )
            else:
                text = (
                    "⚠️ _This worker's session is no longer valid because it was used "
                    "from multiple locations at the same time._\n"
                    "⚠️ _Please re-add this worker in the control panel to generate a new "
                    "session, then try selecting groups again._"
                )
            await message.reply_text(text, parse_mode="Markdown")
            context.user_data.pop("gr_mode", None)
            context.user_data.pop("gr_step", None)
            context.user_data.pop("gr_worker_keys", None)
            return
        except Exception as exc:
            logging.exception(
                "Failed to load dialogs for head %s worker %s: %s",
                user.id,
                worker_key,
                exc,
            )
            if lang == "chinese":
                text = "⚠️ _暂时无法读取该工人账号的群组/频道列表，请稍后再试。_"
            else:
                text = (
                    "⚠️ _Could not load the group/channel list for this worker right now. "
                    "Please try again later._"
                )
            await message.reply_text(text, parse_mode="Markdown")
            context.user_data.pop("gr_mode", None)
            context.user_data.pop("gr_step", None)
            context.user_data.pop("gr_worker_keys", None)
            return

        if not dialog_chat_ids:
            if lang == "chinese":
                text = (
                    "ℹ️ _该工人账号当前没有可见的群组或频道。请先用该账号加入一些群/频道后再试。_"
                )
            else:
                text = (
                    "ℹ️ _This worker account has no visible groups or channels. "
                    "Join some groups/channels with this account and try again._"
                )
            await message.reply_text(text, parse_mode="Markdown")
            context.user_data.pop("gr_mode", None)
            context.user_data.pop("gr_step", None)
            context.user_data.pop("gr_worker_keys", None)
            return

        # Build numbered list for the user.
        lines = []
        for idx, title in enumerate(dialog_titles, start=1):
            lines.append(f"*{idx}.* {title}")
        listing = "\n".join(lines)

        if lang == "chinese":
            text = (
                "📂 *选择群组/频道*\n\n"
                + listing
                + "\n\n请回复要选择的序号列表，例如：`1,2,3,5`。"
            )
        else:
            text = (
                "📂 *Select groups/channels*\n\n"
                + listing
                + "\n\nReply with the list of serial numbers to select, e.g. `1,2,3,5`."
            )

        context.user_data["gr_selected_worker_key"] = worker_key
        context.user_data["gr_dialog_chat_ids"] = dialog_chat_ids
        context.user_data["gr_step"] = "select_indices"

        await message.reply_text(text, parse_mode="Markdown")
        return

    if mode == "select_groups" and step == "select_indices":
        if not isinstance(message.text, str):
            if lang == "chinese":
                text = "⚠️ _请仅发送要选择的序号列表，例如 `1,2,3`。_"
            else:
                text = "⚠️ _Please send the list of numbers as text, for example `1,2,3`._"
            await message.reply_text(text, parse_mode="Markdown")
            return

        raw = (message.text or "").replace(",", " ")
        parts = [p for p in raw.split() if p]

        dialog_chat_ids = context.user_data.get("gr_dialog_chat_ids") or []
        if not dialog_chat_ids:
            if lang == "chinese":
                text = "⚠️ _会话已失效，请重新开始“选择群组”的流程。_"
            else:
                text = "⚠️ _Session expired. Please start the 'Select groups' flow again._"
            await message.reply_text(text, parse_mode="Markdown")
            context.user_data.pop("gr_mode", None)
            context.user_data.pop("gr_step", None)
            context.user_data.pop("gr_worker_keys", None)
            context.user_data.pop("gr_selected_worker_key", None)
            context.user_data.pop("gr_dialog_chat_ids", None)
            return

        indices: list[int] = []
        for p in parts:
            try:
                idx = int(p)
            except ValueError:
                if lang == "chinese":
                    text = "⚠️ _请输入有效的数字列表，例如 `1 2 3` 或 `1,2,3`。_"
                else:
                    text = "⚠️ _Please send a valid list of numbers like `1 2 3` or `1,2,3`._"
                await message.reply_text(text, parse_mode="Markdown")
                return
            if idx < 1 or idx > len(dialog_chat_ids):
                if lang == "chinese":
                    text = "⚠️ _某些序号超出范围，请查看列表后重新输入。_"
                else:
                    text = "⚠️ _Some indices are out of range. Check the list and try again._"
                await message.reply_text(text, parse_mode="Markdown")
                return
            indices.append(idx)

        unique_indices = sorted(set(indices))
        selected_chat_ids = [int(dialog_chat_ids[i - 1]) for i in unique_indices]

        worker_key = context.user_data.get("gr_selected_worker_key")
        if not worker_key:
            if lang == "chinese":
                text = "⚠️ _会话已失效，请重新开始“选择群组”的流程。_"
            else:
                text = "⚠️ _Session expired. Please start the 'Select groups' flow again._"
            await message.reply_text(text, parse_mode="Markdown")
            context.user_data.pop("gr_mode", None)
            context.user_data.pop("gr_step", None)
            context.user_data.pop("gr_worker_keys", None)
            context.user_data.pop("gr_selected_worker_key", None)
            context.user_data.pop("gr_dialog_chat_ids", None)
            return

        # Save selected chat IDs under the worker's send_state.
        workers_ref = _get_head_workers_ref(user.id)
        try:
            workers_ref.child(worker_key).child("send_state").update(
                {"selected_chat_ids": selected_chat_ids}
            )
            count = len(selected_chat_ids)
            if lang == "chinese":
                text = f"✅ *已为该工人账号保存 {count} 个群组/频道用于群发。*"
            else:
                text = f"✅ *Saved {count} selected groups/channels for this worker to send to.*"
            await message.reply_text(text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception(
                "Failed to save selected groups for head %s worker %s: %s",
                user.id,
                worker_key,
                exc,
            )
            if lang == "chinese":
                text = "⚠️ _暂时无法保存所选群组，请稍后再试。_"
            else:
                text = "⚠️ _Could not save selected groups right now. Please try again later._"
            await message.reply_text(text, parse_mode="Markdown")

        # Clear flow state.
        context.user_data.pop("gr_mode", None)
        context.user_data.pop("gr_step", None)
        context.user_data.pop("gr_worker_keys", None)
        context.user_data.pop("gr_selected_worker_key", None)
        context.user_data.pop("gr_dialog_chat_ids", None)
        return

    if mode == "join_new" and step == "select_worker":
        # Choose which worker account will join the new groups.
        if not isinstance(message.text, str):
            if lang == "chinese":
                text = "⚠️ _请仅发送工人账号的序号，例如 `1` 或 `2`。_"
            else:
                text = "⚠️ _Please send the serial number as plain text, for example `1` or `2`._"
            await message.reply_text(text, parse_mode="Markdown")
            return

        idx_text = message.text.strip()
        keys = context.user_data.get("gr_worker_keys") or []

        try:
            idx = int(idx_text)
        except ValueError:
            await message.reply_text(
                "⚠️ _Please send a valid number like `1` or `2`._",
                parse_mode="Markdown",
            )
            return

        if idx < 1 or idx > len(keys):
            await message.reply_text(
                "⚠️ _Serial number out of range. Check the list and try again._",
                parse_mode="Markdown",
            )
            return

        worker_key = keys[idx - 1]
        workers_ref = _get_head_workers_ref(user.id)

        worker_data = workers_ref.child(worker_key).get()
        if not worker_data or "session" not in worker_data:
            if lang == "chinese":
                text = "⚠️ _无法加载所选工人账号的会话，请重试或重新添加该工人账号。_"
            else:
                text = (
                    "⚠️ _Could not load the selected worker session. Try again or re-add the worker._"
                )
            await message.reply_text(text, parse_mode="Markdown")
            context.user_data.pop("gr_mode", None)
            context.user_data.pop("gr_step", None)
            context.user_data.pop("gr_worker_keys", None)
            return

        # Store selected worker and ask for group links.
        context.user_data["gr_selected_worker_key"] = worker_key
        context.user_data["gr_step"] = "upload_file"

        if lang == "chinese":
            text = (
                "📄 *上传群链接列表*\n\n"
                "现在请直接在聊天中发送群链接，每一行包含一个群链接 "
                "（例如：`https://t.me/yourgroup` 或邀请链接）。\n\n"
                "机器人会使用所选工人账号加入这些群组，每次加入之间会随机等待 15–40 秒。"
            )
        else:
            text = (
                "📄 *Upload group list*\n\n"
                "Now send the group links directly in the chat, one link per line "
                "(for example: `https://t.me/yourgroup` or an invite link).\n\n"
                "The bot will join these groups from the selected worker account with a random "
                "delay of 15–40 seconds between each join."
            )

        await message.reply_text(text, parse_mode="Markdown")

        # Log worker selection for group join.
        worker_phone = worker_data.get("phone") or worker_key
        gr_lang = _get_head_language(user.id)
        if gr_lang == "chinese":
            log_text = f"📡 正在为工人账号 `{worker_phone}` 启动加群流程。"
        else:
            log_text = f"📡 Starting group-join flow for worker `{worker_phone}`."
        await _send_head_log(
            user.id,
            log_text,
        )

    elif mode == "join_new" and step == "upload_file":
        # Handle the pasted group links (one per line) and join groups from
        # them using the previously selected worker account.
        raw_text = (message.text or "").strip()
        if not raw_text:
            if lang == "chinese":
                text = "⚠️ _请发送群链接文本，每行一个链接。_"
            else:
                text = "⚠️ _Please send the group links as text, one per line._"
            await message.reply_text(text, parse_mode="Markdown")
            return

        worker_key = context.user_data.get("gr_selected_worker_key")
        if not worker_key:
            if lang == "chinese":
                text = "⚠️ _会话已失效，请重新开始“加入新群组”的流程。_"
            else:
                text = (
                    "⚠️ _Session expired. Please start the 'Join new groups' flow again._"
                )
            await message.reply_text(text, parse_mode="Markdown")
            context.user_data.pop("gr_mode", None)
            context.user_data.pop("gr_step", None)
            context.user_data.pop("gr_worker_keys", None)
            return

        lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()]
        if not lines:
            if lang == "chinese":
                text = "⚠️ _未检测到有效的群链接，请确保每行包含一个群链接。_"
            else:
                text = (
                    "⚠️ _No valid group links were found. Please send links as text, one per line._"
                )
            await message.reply_text(text, parse_mode="Markdown")
            return

        workers_ref = _get_head_workers_ref(user.id)
        worker_data = workers_ref.child(worker_key).get() or {}
        session_str = worker_data.get("session")
        if not session_str:
            if lang == "chinese":
                text = "⚠️ _无法加载该工人账号的会话，请重新添加该工人账号后再试。_"
            else:
                text = (
                    "⚠️ _Could not load worker session. Please re-add the worker and try again._"
                )
            await message.reply_text(text, parse_mode="Markdown")
            context.user_data.pop("gr_mode", None)
            context.user_data.pop("gr_step", None)
            context.user_data.pop("gr_worker_keys", None)
            context.user_data.pop("gr_selected_worker_key", None)
            return

        gr_lang = _get_head_language(user.id)
        if gr_lang == "chinese":
            await message.reply_text(
                "🚀 *开始加入群组*... _这可能需要一些时间，具体取决于您发送的链接数量。_",
                parse_mode="Markdown",
            )
        else:
            await message.reply_text(
                "🚀 *Starting to join groups*... _this may take a while depending on how many links you sent._",
                parse_mode="Markdown",
            )

        worker_phone = worker_data.get("phone") or worker_key
        gr_lang = _get_head_language(user.id)
        if gr_lang == "chinese":
            log_text = (
                f"🚀 工人账号 `{worker_phone}` 将尝试加入 `{len(lines)}` 个群链接。"
            )
        else:
            log_text = (
                f"🚀 Joining groups for worker `{worker_phone}` with `{len(lines)}` link(s)."
            )
        await _send_head_log(
            user.id,
            log_text,
        )

        success_count = 0
        fail_count = 0

        # While this worker is busy joining groups, temporarily pause the
        # broadcast sending for this head if it was running, so that message
        # sending and group joining do not interfere.
        send_state_ref = db.reference(f"heads/{user.id}/send_state")
        original_status: str | None = None
        paused_for_join = False

        try:
            send_state = send_state_ref.get() or {}
            original_status = str(send_state.get("status", "stopped")).lower()
            if original_status == "running":
                try:
                    send_state_ref.update({"status": "paused"})
                    paused_for_join = True
                    gr_lang = _get_head_language(user.id)
                    if gr_lang == "chinese":
                        log_text = "⏸ 加群过程中已自动暂停群发。"
                    else:
                        log_text = (
                            "⏸ Sending paused automatically while joining groups."
                        )
                    await _send_head_log(
                        user.id,
                        log_text,
                    )
                except Exception as exc:
                    logging.exception(
                        "Failed to pause sending during group join for head %s: %s",
                        user.id,
                        exc,
                    )
        except Exception as exc:
            logging.exception(
                "Failed to read send_state before group join for head %s: %s",
                user.id,
                exc,
            )

        try:
            client = TelegramClient(StringSession(session_str), API_ID, API_HASH)
            await client.connect()

            for raw_link in lines:
                # Before processing each link, check the per-head
                # group_join_state so that the user can pause or stop an
                # in-progress join batch from the UI.
                try:
                    join_state_ref = db.reference(f"heads/{user.id}/group_join_state")
                    join_state = join_state_ref.get() or {}
                    status = str(join_state.get("status", "running")).lower()
                except Exception:
                    status = "running"

                if status == "paused":
                    # While paused, skip further joins in this batch. The
                    # user can press Start again to resume from remaining
                    # links by re-sending them if needed.
                    gr_lang = _get_head_language(user.id)
                    if gr_lang == "chinese":
                        pause_log = (
                            "⏸ 检测到加群流程已暂停，本次链接批次将停止在此处。"
                        )
                    else:
                        pause_log = (
                            "⏸ Group-join state is PAUSED; stopping current batch at this point."
                        )
                    await _send_head_log(user.id, pause_log)
                    break
                if status == "stopped":
                    # If stopped, immediately abort the rest of the links.
                    gr_lang = _get_head_language(user.id)
                    if gr_lang == "chinese":
                        stop_log = (
                            "⏹ 检测到加群流程已停止，本次链接批次将立即终止。"
                        )
                    else:
                        stop_log = (
                            "⏹ Group-join state is STOPPED; terminating current batch immediately."
                        )
                    await _send_head_log(user.id, stop_log)
                    break

                kind, value = _parse_group_link(raw_link)
                if not kind or not value:
                    fail_count += 1
                    # Log invalid or unsupported link format.
                    gr_lang = _get_head_language(user.id)
                    if gr_lang == "chinese":
                        log_text = (
                            f"⚠️ 跳过无效或不支持的群链接 `{raw_link}` ，工人账号 `{worker_phone}`。"
                        )
                    else:
                        log_text = (
                            f"⚠️ Skipping invalid or unsupported group link `{raw_link}` for worker `{worker_phone}`."
                        )
                    await _send_head_log(user.id, log_text)
                    continue

                try:
                    chat_id = None
                    title = "Group"

                    if kind == "invite":
                        try:
                            result = await client(ImportChatInviteRequest(value))
                            chats = getattr(result, "chats", None) or []
                            if chats:
                                chat = chats[0]
                                title = getattr(chat, "title", None) or "Group"
                                chat_id = getattr(chat, "id", None)
                        except InviteRequestSentError:
                            # Join request sent successfully; treat as success
                            entity = await client.get_entity(value)
                            title = getattr(entity, "title", None) or getattr(
                                entity,
                                "first_name",
                                None,
                            ) or "Group"
                            chat_id = getattr(entity, "id", None)
                    else:
                        try:
                            await client(JoinChannelRequest(value))
                        except InviteRequestSentError:
                            # Request to join sent; proceed to get entity
                            pass

                        entity = await client.get_entity(value)
                        title = getattr(entity, "title", None) or getattr(
                            entity,
                            "first_name",
                            None,
                        ) or "Group"
                        chat_id = getattr(entity, "id", None)

                    if chat_id is None:
                        raise ValueError("No chat_id after join")

                    # Do not persist joined groups to DB; sending will
                    # dynamically discover the worker's groups via Telethon
                    # dialogs at send time.
                    success_count += 1
                    gr_lang = _get_head_language(user.id)
                    if gr_lang == "chinese":
                        log_text = (
                            f"✅ 已加入群 `{title}` (id `{chat_id}`)，使用工人账号 `{worker_phone}`。"
                        )
                    else:
                        log_text = (
                            f"✅ Joined group `{title}` (id `{chat_id}`) with worker `{worker_phone}`."
                        )
                    await _send_head_log(user.id, log_text)
                except FloodWaitError as fw:
                    # Hit Telegram flood limit for this worker; wait, then resume.
                    logging.exception(
                        "FloodWait while joining group %s for head %s worker %s: %s",
                        raw_link,
                        user.id,
                        worker_phone,
                        fw,
                    )
                    gr_lang = _get_head_language(user.id)
                    if gr_lang == "chinese":
                        error_log = (
                            f"❌ 工人账号 `{worker_phone}` 加入群链接 `{raw_link}` 时触发 FloodWait: {fw}。"
                        )
                    else:
                        error_log = (
                            f"❌ Failed to join group link `{raw_link}` for worker `{worker_phone}`: {fw}"
                        )
                    await _send_head_log(user.id, error_log)

                    wait_seconds = getattr(fw, "seconds", None)
                    if wait_seconds is not None and wait_seconds > 0:
                        # Log planned rest duration.
                        if gr_lang == "chinese":
                            wait_log = (
                                f"⏳ 工人账号 `{worker_phone}` 因 FloodWait 将休息约 {wait_seconds} 秒，之后会继续加群。"
                            )
                        else:
                            wait_log = (
                                f"⏳ Worker `{worker_phone}` will rest about {wait_seconds} second(s) due to FloodWait, then resume joining groups."
                            )
                        await _send_head_log(user.id, wait_log)

                        await asyncio.sleep(wait_seconds)

                        # Log resume.
                        if gr_lang == "chinese":
                            resume_log = (
                                f"▶️ FloodWait 已结束，工人账号 `{worker_phone}` 继续加群。"
                            )
                        else:
                            resume_log = (
                                f"▶️ FloodWait is over, worker `{worker_phone}` is resuming group joins."
                            )
                        await _send_head_log(user.id, resume_log)

                    # Continue with the next link after waiting.
                    continue
                except Exception as exc:
                    # Unexpected error while joining this link. Log full
                    # traceback for debugging and send a concise message to
                    # the head's log channel.
                    logging.exception(
                        "Failed to join group %s for head %s worker %s: %s",
                        raw_link,
                        user.id,
                        worker_key,
                        exc,
                    )

                    gr_lang = _get_head_language(user.id)
                    if gr_lang == "chinese":
                        error_log = (
                            f"❌ 工人账号 `{worker_phone}` 加入群链接 `{raw_link}` 时发生未知错误: {exc}"
                        )
                    else:
                        error_log = (
                            f"❌ Failed to join group link `{raw_link}` for worker `{worker_phone}`: {exc}"
                        )
                    await _send_head_log(user.id, error_log)

        finally:
            # Restore sending status if we paused it specifically for this
            # join operation and it is still paused.
            if paused_for_join and original_status == "running":
                try:
                    current_state = send_state_ref.get() or {}
                    current_status = str(current_state.get("status", "")).lower()
                    if current_status == "paused":
                        send_state_ref.update({"status": "running"})
                        gr_lang = _get_head_language(user.id)
                        if gr_lang == "chinese":
                            log_text = "▶️ 加群完成后已自动恢复群发。"
                        else:
                            log_text = (
                                "▶️ Sending resumed automatically after group join finished."
                            )
                        await _send_head_log(user.id, log_text)
                except Exception as exc:
                    logging.exception(
                        "Failed to restore send_state after group join for head %s: %s",
                        user.id,
                        exc,
                    )

            context.user_data.pop("gr_mode", None)
            context.user_data.pop("gr_step", None)
            context.user_data.pop("gr_worker_keys", None)
            context.user_data.pop("gr_selected_worker_key", None)

        total = success_count + fail_count
        gr_lang = _get_head_language(user.id)
        if gr_lang == "chinese":
            summary = (
                "✅ *加群流程完成*\n\n"
                f"总链接数: `{total}`\n"
                f"成功/已发送加入请求: `{success_count}`\n"
                f"失败/无效: `{fail_count}`\n"
            )

        async def handle_settings_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
            mode = context.user_data.get("st_mode")
            step = context.user_data.get("st_step")

            if not mode or not step:
                return

            message = update.effective_message
            user = update.effective_user
            lang = _get_head_language(user.id)

            if mode == "gap" and step == "value":
                raw = message.text.strip()
                try:
                    gap = int(raw)
                    if gap < 0:
                        raise ValueError
                except ValueError:
                    if lang == "chinese":
                        text = "⚠️ _请发送一个大于等于 0 的有效秒数，例如 `1` 或 `5`。_"
                    else:
                        text = (
                            "⚠️ _Please send a valid non-negative number of seconds, like `1` or `5`._"
                        )
                    await message.reply_text(text, parse_mode="Markdown")
                    return

                settings_ref = _get_head_settings_ref(user.id)
                try:
                    settings_ref.update({"time_gap_minutes": gap})
                    if lang == "chinese":
                        text = f"✅ *时间间隔已更新* 为 `{gap}` 秒。"
                    else:
                        text = f"✅ *Time gap updated* to `{gap}` seconds."
                    await message.reply_text(text, parse_mode="Markdown")
                except Exception as exc:
                    logging.exception("Failed to update time gap: %s", exc)
                    if lang == "chinese":
                        text = "⚠️ _暂时无法保存时间间隔设置，请稍后再试。_"
                    else:
                        text = (
                            "⚠️ _Could not save the time gap right now. Please try again later._"
                        )
                    await message.reply_text(text, parse_mode="Markdown")
                finally:
                    context.user_data.pop("st_mode", None)
                    context.user_data.pop("st_step", None)

    message = update.effective_message
    user = update.effective_user
    lang = _get_head_language(user.id)

    if mode == "gap" and step == "value":
        raw = message.text.strip()
        try:
            gap = int(raw)
            if gap < 0:
                raise ValueError
        except ValueError:
            if lang == "chinese":
                text = "⚠️ _请发送一个大于等于 0 的有效秒数，例如 `1` 或 `5`。_"
            else:
                text = (
                    "⚠️ _Please send a valid non-negative number of seconds, like `1` or `5`._"
                )
            await message.reply_text(text, parse_mode="Markdown")
            return

        settings_ref = _get_head_settings_ref(user.id)
        try:
            settings_ref.update({"time_gap_minutes": gap})
            if lang == "chinese":
                text = f"✅ *时间间隔已更新* 为 `{gap}` 秒。"
            else:
                text = f"✅ *Time gap updated* to `{gap}` seconds."
            await message.reply_text(text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to update time gap: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法保存时间间隔设置，请稍后再试。_"
            else:
                text = (
                    "⚠️ _Could not save the time gap right now. Please try again later._"
                )
            await message.reply_text(text, parse_mode="Markdown")
        finally:
            context.user_data.pop("st_mode", None)
            context.user_data.pop("st_step", None)

    elif mode == "lang" and step == "value":
        raw = message.text.strip().lower()
        if raw in ("english", "en"):
            lang_value = "english"
            lang_label = "English"
        elif raw in ("chinese", "cn", "zh"):
            lang_value = "chinese"
            lang_label = "Chinese"
        else:
            if lang == "chinese":
                text = "⚠️ _请输入 `english` 或 `chinese` 之一。_"
            else:
                text = "⚠️ _Please send either `english` or `chinese`._"
            await message.reply_text(text, parse_mode="Markdown")
            return

        settings_ref = _get_head_settings_ref(user.id)
        try:
            settings_ref.update({"language": lang_value})
            if lang_value == "chinese":
                text = "✅ *语言已切换为中文。*\n\n之后机器人会尽可能使用中文显示所有文本。"
            else:
                text = f"✅ *Language updated* to *{lang_label}*."
            await message.reply_text(text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to update language: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法保存语言设置，请稍后再试。_"
            else:
                text = (
                    "⚠️ _Could not save the language setting right now. Please try again later._"
                )
            await message.reply_text(text, parse_mode="Markdown")
        finally:
            context.user_data.pop("st_mode", None)
            context.user_data.pop("st_step", None)

    elif mode == "auto" and step == "value":
        raw = message.text.strip()
        settings_ref = _get_head_settings_ref(user.id)

        try:
            if raw.lower() == "off":
                settings_ref.update({"auto_reply_enabled": False})
                if lang == "chinese":
                    text = "✅ *自动回复已关闭。*"
                else:
                    text = "✅ *Auto reply disabled.*"
                await message.reply_text(text, parse_mode="Markdown")
            else:
                if raw.lower() == "default":
                    auto_message = "Thank you for your message. We will get back to you soon."
                else:
                    auto_message = raw

                settings_ref.update(
                    {
                        "auto_reply_enabled": True,
                        "auto_reply_message": auto_message,
                    }
                )

                if lang == "chinese":
                    text = "✅ *自动回复内容已更新。*"
                else:
                    text = "✅ *Auto reply message updated.*"
                await message.reply_text(text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to update auto reply settings: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法更新自动回复设置，请稍后再试。_"
            else:
                text = (
                    "⚠️ _Could not update auto reply right now. Please try again later._"
                )
            await message.reply_text(text, parse_mode="Markdown")
        finally:
            context.user_data.pop("st_mode", None)
            context.user_data.pop("st_step", None)
            return
    elif mode == "premium_workers" and step == "indices":
        raw = (message.text or "").strip()
        if not raw:
            if lang == "chinese":
                text = "⚠️ _请输入要启用高级发送的工人账号序号，例如 `1` 或 `1,2,4`，或发送 `0` 清除。_"
            else:
                text = "⚠️ _Please send worker serial numbers like `1` or `1,2,4`, or `0` to clear._"
            await message.reply_text(text, parse_mode="Markdown")
            return

        parts = raw.replace(",", " ").split()
        indices: list[int] = []
        try:
            for p in parts:
                indices.append(int(p))
        except ValueError:
            if lang == "chinese":
                text = "⚠️ _请输入有效的数字序号，例如 `1` 或 `1,2,4`。_"
            else:
                text = "⚠️ _Please send valid numeric indices like `1` or `1,2,4`._"
            await message.reply_text(text, parse_mode="Markdown")
            return

        keys = context.user_data.get("st_premium_worker_keys") or []
        if not isinstance(keys, list):
            keys = []

        if len(indices) == 1 and indices[0] == 0:
            new_selected: list[str] = []
        else:
            new_selected: list[str] = []
            for idx_val in indices:
                if idx_val <= 0 or idx_val > len(keys):
                    if lang == "chinese":
                        text = "⚠️ _序号超出范围，请检查后重试。_"
                    else:
                        text = "⚠️ _One of the indices is out of range. Please check and try again._"
                    await message.reply_text(text, parse_mode="Markdown")
                    return
                key = keys[idx_val - 1]
                if key not in new_selected:
                    new_selected.append(key)

        settings_ref = _get_head_settings_ref(user.id)
        try:
            settings_ref.update({"premium_worker_keys": new_selected})
            if lang == "chinese":
                if new_selected:
                    text = "✅ *高级工人账号已更新。*"
                else:
                    text = "✅ *已清除所有高级工人账号。*"
            else:
                if new_selected:
                    text = "✅ *Premium workers updated.*"
                else:
                    text = "✅ *All premium workers cleared.*"
            await message.reply_text(text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to update premium workers: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法更新高级工人账号，请稍后再试。_"
            else:
                text = "⚠️ _Could not update premium workers right now. Please try again later._"
            await message.reply_text(text, parse_mode="Markdown")
        finally:
            context.user_data.pop("st_mode", None)
            context.user_data.pop("st_step", None)
            context.user_data.pop("st_premium_worker_keys", None)
            return

    elif mode == "logs" and step == "value":
        raw = message.text.strip()
        settings_ref = _get_head_settings_ref(user.id)

        try:
            lower = raw.lower()
            if lower in ("off", "none", "disable", "disabled", "no"):
                settings_ref.update({"log_channel_username": ""})
                if lang == "chinese":
                    text = "✅ *日志频道已关闭。*"
                else:
                    text = "✅ *Logs channel disabled.*"
                await message.reply_text(text, parse_mode="Markdown")
            else:
                # Store the raw value; normalisation happens when sending logs.
                settings_ref.update({"log_channel_username": raw})
                if lang == "chinese":
                    text = (
                        "✅ *日志频道已更新。*\n\n"
                        "请确保机器人已加入该频道（最好是管理员），以便正常发送日志消息。"
                    )
                else:
                    text = (
                        "✅ *Logs channel updated.*\n\n"
                        "Make sure the bot is a member (preferably admin) of that channel."
                    )
                await message.reply_text(text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to update logs channel: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法保存日志频道设置，请稍后再试。_"
            else:
                text = (
                    "⚠️ _Could not save the logs channel right now. Please try again later._"
                )
            await message.reply_text(text, parse_mode="Markdown")
        finally:
            context.user_data.pop("st_mode", None)
            context.user_data.pop("st_step", None)
            return
async def handle_settings_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    mode = context.user_data.get("st_mode")
    step = context.user_data.get("st_step")

    if not mode or not step:
        return

    message = update.effective_message
    user = update.effective_user
    lang = _get_head_language(user.id)

    if mode == "gap" and step == "value":
        raw = message.text.strip()
        try:
            gap = int(raw)
            if gap < 0:
                raise ValueError
        except ValueError:
            if lang == "chinese":
                text = "⚠️ _请发送一个大于等于 0 的有效秒数，例如 `1` 或 `5`。_"
            else:
                text = (
                    "⚠️ _Please send a valid non-negative number of seconds, like `1` or `5`._"
                )
            await message.reply_text(text, parse_mode="Markdown")
            return

        settings_ref = _get_head_settings_ref(user.id)
        try:
            settings_ref.update({"time_gap_minutes": gap})
            if lang == "chinese":
                text = f"✅ *时间间隔已更新* 为 `{gap}` 秒。"
            else:
                text = f"✅ *Time gap updated* to `{gap}` seconds."
            await message.reply_text(text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to update time gap: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法保存时间间隔设置，请稍后再试。_"
            else:
                text = (
                    "⚠️ _Could not save the time gap right now. Please try again later._"
                )
            await message.reply_text(text, parse_mode="Markdown")
        finally:
            context.user_data.pop("st_mode", None)
            context.user_data.pop("st_step", None)

    elif mode == "lang" and step == "value":
        raw = message.text.strip().lower()
        if raw in ("english", "en"):
            lang_value = "english"
            lang_label = "English"
        elif raw in ("chinese", "cn", "zh"):
            lang_value = "chinese"
            lang_label = "Chinese"
        else:
            if lang == "chinese":
                text = "⚠️ _请输入 `english` 或 `chinese` 之一。_"
            else:
                text = "⚠️ _Please send either `english` or `chinese`._"
            await message.reply_text(text, parse_mode="Markdown")
            return

        settings_ref = _get_head_settings_ref(user.id)
        try:
            settings_ref.update({"language": lang_value})
            if lang_value == "chinese":
                text = "✅ *语言已切换为中文。*\n\n之后机器人会尽可能使用中文显示所有文本。"
            else:
                text = f"✅ *Language updated* to *{lang_label}*."
            await message.reply_text(text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to update language: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法保存语言设置，请稍后再试。_"
            else:
                text = (
                    "⚠️ _Could not save the language setting right now. Please try again later._"
                )
            await message.reply_text(text, parse_mode="Markdown")
        finally:
            context.user_data.pop("st_mode", None)
            context.user_data.pop("st_step", None)

    elif mode == "auto" and step == "value":
        raw = message.text.strip()
        settings_ref = _get_head_settings_ref(user.id)

        try:
            if raw.lower() == "off":
                settings_ref.update({"auto_reply_enabled": False})
                if lang == "chinese":
                    text = "✅ *自动回复已关闭。*"
                else:
                    text = "✅ *Auto reply disabled.*"
                await message.reply_text(text, parse_mode="Markdown")
            else:
                if raw.lower() == "default":
                    auto_message = "Thank you for your message. We will get back to you soon."
                else:
                    auto_message = raw

                settings_ref.update(
                    {
                        "auto_reply_enabled": True,
                        "auto_reply_message": auto_message,
                    }
                )

                if lang == "chinese":
                    text = "✅ *自动回复内容已更新。*"
                else:
                    text = "✅ *Auto reply message updated.*"
                await message.reply_text(text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to update auto reply settings: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法更新自动回复设置，请稍后再试。_"
            else:
                text = (
                    "⚠️ _Could not update auto reply right now. Please try again later._"
                )
            await message.reply_text(text, parse_mode="Markdown")
        finally:
            context.user_data.pop("st_mode", None)
            context.user_data.pop("st_step", None)
            return

    elif mode == "emoji" and step == "value":
        raw = (message.text or "").strip()
        settings_ref = _get_head_settings_ref(user.id)

        try:
            lower = raw.lower()
            if not raw or lower in ("off", "none", "no", "clear"):
                settings_ref.update({"broadcast_emoji_prefix": ""})
                if lang == "chinese":
                    text = "✅ *消息表情前缀已清除。* 现在只会发送原始消息内容。"
                else:
                    text = "✅ *Message emoji prefix cleared.* Now only the original message text will be sent."
            else:
                settings_ref.update({"broadcast_emoji_prefix": raw})
                if lang == "chinese":
                    text = (
                        "✅ *消息表情前缀已更新。*\n\n"
                        f"之后每条群发消息都会以 `{raw}` 开头。"
                    )
                else:
                    text = (
                        "✅ *Message emoji prefix updated.*\n\n"
                        f"Each broadcast message will now start with `{raw}`."
                    )
            await message.reply_text(text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to update broadcast emoji prefix: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法更新消息表情前缀，请稍后再试。_"
            else:
                text = "⚠️ _Could not update the message emoji prefix right now. Please try again later._"
            await message.reply_text(text, parse_mode="Markdown")
        finally:
            context.user_data.pop("st_mode", None)
            context.user_data.pop("st_step", None)
            return

    elif mode == "logs" and step == "value":
        raw = message.text.strip()
        settings_ref = _get_head_settings_ref(user.id)

        try:
            lower = raw.lower()
            if lower in ("off", "none", "disable", "disabled", "no"):
                settings_ref.update({"log_channel_username": ""})
                if lang == "chinese":
                    text = "✅ *日志频道已关闭。*"
                else:
                    text = "✅ *Logs channel disabled.*"
                await message.reply_text(text, parse_mode="Markdown")
            else:
                # Store the raw value; normalisation happens when sending logs.
                settings_ref.update({"log_channel_username": raw})
                if lang == "chinese":
                    text = (
                        "✅ *日志频道已更新。*\n\n"
                        "请确保机器人已加入该频道（最好是管理员），以便正常发送日志消息。"
                    )
                else:
                    text = (
                        "✅ *Logs channel updated.*\n\n"
                        "Make sure the bot is a member (preferably admin) of that channel."
                    )
                await message.reply_text(text, parse_mode="Markdown")
        except Exception as exc:
            logging.exception("Failed to update logs channel: %s", exc)
            if lang == "chinese":
                text = "⚠️ _暂时无法保存日志频道设置，请稍后再试。_"
            else:
                text = (
                    "⚠️ _Could not save the logs channel right now. Please try again later._"
                )
            await message.reply_text(text, parse_mode="Markdown")
        finally:
            context.user_data.pop("st_mode", None)
            context.user_data.pop("st_step", None)
            return


async def handle_text_flows(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Route plain text messages into any active conversational flows.

    This ensures that only one MessageHandler is registered for text,
    and it will forward updates to manage-account, message-config,
    groups, and settings flows depending on the current user_data state.
    """

    user = update.effective_user
    # Some updates (e.g. certain channel posts or service messages) may not
    # have an associated Telegram user. In that case, ignore the text flow
    # routing entirely to avoid AttributeError on user.id.
    if user is None:
        return

    if not _is_admin_user(user) and not _is_head_allowed(user.id):
        await update.effective_message.reply_text(
            "❌ 您目前没有使用此机器人的权限。如需开通，请联系管理员。",
            parse_mode="Markdown",
        )
        return

    await handle_manage_account_message(update, context)
    await handle_message_config_message(update, context)
    await handle_groups_message(update, context)
    await handle_settings_message(update, context)


async def admin_approve_head(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if not _is_admin_user(user):
        return

    message = update.effective_message
    text = message.text or ""
    parts = text.strip().split()
    if len(parts) < 3:
        await message.reply_text(
            "Usage: /approve03 @username days\nExample: /approve03 @testhead 20",
            parse_mode="Markdown",
        )
        return

    identifier_part = parts[1]
    days_part = parts[2]
    try:
        days = int(days_part.lstrip("/"))
        if days <= 0:
            raise ValueError
    except ValueError:
        await message.reply_text(
            "Days must be an integer greater than 0, for example 7 or 30.",
            parse_mode="Markdown",
        )
        return

    # First, try to interpret the identifier as a numeric Telegram user ID.
    raw_identifier = identifier_part.lstrip("@")
    target_head_id: int | None = None
    approved_label: str

    if raw_identifier.isdigit():
        try:
            target_head_id = int(raw_identifier)
            approved_label = raw_identifier
        except (TypeError, ValueError):
            target_head_id = None
    else:
        # Fallback: treat as username and look it up from stored settings.
        username = raw_identifier.lower()

        heads_ref = db.reference("heads")
        heads_data = heads_ref.get() or {}
        for head_id_str, head_data in heads_data.items():
            if not isinstance(head_data, dict):
                continue
            settings = head_data.get("settings") or {}
            head_username = (settings.get("telegram_username") or "").lower()
            if head_username == username:
                try:
                    target_head_id = int(head_id_str)
                    approved_label = username
                except (TypeError, ValueError):
                    target_head_id = None
                break

    if target_head_id is None:
        await message.reply_text(
            "Head account not found. Please check that the @username is correct.\n\n"
            "Tip: you can also authorize by user ID, for example: `/approve03 123456789 20`.",
            parse_mode="Markdown",
        )
        return

    now_ts = int(time.time())
    expires_ts = now_ts + days * 24 * 60 * 60
    ref = db.reference(f"head_approvals/{target_head_id}")
    ref.set({"expires_at": expires_ts, "created_at": now_ts})

    await message.reply_text(
        f"✅ Head `{approved_label}` has been authorized to use the bot for {days} days.",
        parse_mode="Markdown",
    )


async def admin_remove_head(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if not _is_admin_user(user):
        return

    message = update.effective_message
    text = message.text or ""
    parts = text.strip().split()
    if len(parts) < 2:
        await message.reply_text(
            "Usage: /remove03 @username\nExample: /remove03 @testhead",
            parse_mode="Markdown",
        )
        return

    username_part = parts[1]
    username = username_part.lstrip("@").lower()

    heads_ref = db.reference("heads")
    heads_data = heads_ref.get() or {}
    target_head_id: int | None = None
    for head_id_str, head_data in heads_data.items():
        if not isinstance(head_data, dict):
            continue
        settings = head_data.get("settings") or {}
        head_username = (settings.get("telegram_username") or "").lower()
        if head_username == username:
            try:
                target_head_id = int(head_id_str)
            except (TypeError, ValueError):
                continue
            break

    if target_head_id is None:
        await message.reply_text(
            "Head account not found. Please check that the @username is correct and that the head has used the bot at least once.",
            parse_mode="Markdown",
        )
        return

    ref = db.reference(f"head_approvals/{target_head_id}")
    try:
        ref.delete()
    except Exception:
        pass

    await message.reply_text(
        f"✅ The head `{username}` has been revoked from using the bot.",
        parse_mode="Markdown",
    )


async def admin_stats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if not _is_admin_user(user):
        return

    heads_ref = db.reference("heads")
    heads_data = heads_ref.get() or {}
    total_heads = 0
    active_heads = 0
    now_ts = int(time.time())
    lines: list[str] = []

    if isinstance(heads_data, dict):
        for head_id_str, head_data in heads_data.items():
            if not isinstance(head_data, dict):
                continue
            try:
                head_id = int(head_id_str)
            except (TypeError, ValueError):
                continue

            total_heads += 1
            settings = head_data.get("settings") or {}
            username = (settings.get("telegram_username") or "").lower()
            if username:
                display_name = f"@{username}"
            else:
                display_name = "(no username)"

            appr_ref = db.reference(f"head_approvals/{head_id}")
            appr_data = appr_ref.get() or {}
            status = "not authorized"
            extra = ""
            if isinstance(appr_data, dict):
                expires_at = appr_data.get("expires_at")
                if expires_at is None:
                    status = "authorized (no expiry)"
                    active_heads += 1
                else:
                    try:
                        expires_ts = int(expires_at)
                        expires_date = time.strftime("%Y-%m-%d", time.gmtime(expires_ts))
                        if now_ts <= expires_ts:
                            status = "authorized"
                            active_heads += 1
                            extra = f"(expires: {expires_date})"
                        else:
                            status = "expired"
                            extra = f"(expired: {expires_date})"
                    except (TypeError, ValueError):
                        pass

            line = f"- {display_name} (ID: `{head_id}`): {status} {extra}".rstrip()
            lines.append(line)

    header = (
        f"📊 Head statistics:\n\nTotal heads: `{total_heads}`\nCurrently authorized heads: `{active_heads}`"
    )

    if not lines:
        text = header + "\n\nNo heads found in the database."
    else:
        text = header + "\n\n" + "\n".join(lines)

    # Send as plain text to avoid Telegram Markdown parsing issues with
    # arbitrary @usernames and characters. The content is the same, only
    # formatting is changed to be safer.
    await update.effective_message.reply_text(text)


async def admin_expire_soon(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin-only: list heads whose access expires within N days.

    Usage: /expire_soon03 [days]
    Default window is 7 days if not specified.
    """

    user = update.effective_user
    if not _is_admin_user(user):
        return

    message = update.effective_message
    text = message.text or ""
    parts = text.strip().split()

    days = 7
    if len(parts) >= 2:
        try:
            days = int(parts[1])
            if days <= 0:
                raise ValueError
        except ValueError:
            await message.reply_text(
                "Usage: /expire_soon03 [days]\nExample: /expire_soon03 7",
                parse_mode="Markdown",
            )
            return

    now_ts = int(time.time())
    window = days * 24 * 60 * 60

    approvals_ref = db.reference("head_approvals")
    approvals_data = approvals_ref.get() or {}
    heads_ref = db.reference("heads")
    heads_data = heads_ref.get() or {}

    results: list[str] = []

    if isinstance(approvals_data, dict):
        for head_id_str, appr_data in approvals_data.items():
            if not isinstance(appr_data, dict):
                continue
            expires_at = appr_data.get("expires_at")
            if expires_at is None:
                continue
            try:
                head_id = int(head_id_str)
                expires_ts = int(expires_at)
            except (TypeError, ValueError):
                continue

            if expires_ts < now_ts or expires_ts > now_ts + window:
                continue

            head_data = heads_data.get(str(head_id), {}) if isinstance(heads_data, dict) else {}
            settings = head_data.get("settings") or {}
            username = (settings.get("telegram_username") or "").lower()
            if username:
                display_name = f"@{username}"
            else:
                display_name = f"(ID {head_id})"

            expires_date = time.strftime("%Y-%m-%d", time.gmtime(expires_ts))
            results.append(
                f"- {display_name} (ID: `{head_id}`) expires on *{expires_date}*"
            )

    if not results:
        out_text = f"No heads are expiring within the next `{days}` days."
    else:
        out_text = (
            f"⏰ Heads expiring within the next `{days}` days:\n\n" + "\n".join(results)
        )

    await message.reply_text(out_text, parse_mode="Markdown")


async def admin_add_admin(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if not _is_admin_user(user):
        return

    message = update.effective_message
    text = message.text or ""
    parts = text.strip().split()
    if len(parts) < 2:
        await message.reply_text(
            "Usage: /add03 @username\nExample: /add03 @testadmin",
            parse_mode="Markdown",
        )
        return

    username_part = parts[1]
    username = username_part.lstrip("@").lower()
    if not username:
        await message.reply_text(
            "Username cannot be empty. Please use the format /add03 @username.",
            parse_mode="Markdown",
        )
        return

    try:
        admins_ref = db.reference("admins/usernames")
        admins_ref.child(username).set(True)
    except Exception:
        pass

    ADMIN_USERNAMES.add(username)

    await message.reply_text(
        f"✅ `{username}` has been added as an administrator.",
        parse_mode="Markdown",
    )


async def admin_remove_admin(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if not _is_admin_user(user):
        return

    message = update.effective_message
    text = message.text or ""
    parts = text.strip().split()
    if len(parts) < 2:
        await message.reply_text(
            "Usage: /rem03 @username\nExample: /rem03 @testadmin",
            parse_mode="Markdown",
        )
        return

    username_part = parts[1]
    username = username_part.lstrip("@").lower()
    if not username:
        await message.reply_text(
            "Username cannot be empty. Please use the format /rem03 @username.",
            parse_mode="Markdown",
        )
        return

    try:
        admins_ref = db.reference("admins/usernames")
        admins_ref.child(username).delete()
    except Exception:
        pass

    ADMIN_USERNAMES.discard(username)

    await message.reply_text(
        f"✅ Administrator privileges have been removed from `{username}`.",
        parse_mode="Markdown",
    )


async def admin_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    if not _is_admin_user(user):
        return

    text = (
        "📋 Admin command list:\n\n"
        "/stats03 - View total heads, currently authorized heads, and a per-head list with @username and status\n"
        "/approve03 @username days - Authorize a head to use the bot for the specified number of days\n"
        "/remove03 @username - Remove a head's access to the bot\n"
        "/add03 @username - Add a new administrator\n"
        "/rem03 @username - Remove administrator privileges\n"
        "/expire_soon03 [days] - List heads whose access expires within the next N days (default: 7)\n"
        "/broadcast <message> - Send a broadcast message to all heads at once\n"
        "/admincmds - Show this admin command help message\n"
    )

    await update.effective_message.reply_text(text, parse_mode="Markdown")


async def admin_broadcast(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin-only: broadcast a message to all heads at once.

    Usage: /broadcast <message text>
    """

    user = update.effective_user
    if not _is_admin_user(user):
        return

    message = update.effective_message
    text = message.text or ""
    parts = text.split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip():
        await message.reply_text(
            "用法: /broadcast <消息>\n例如: /broadcast 今天系统将进行维护。",
            parse_mode="Markdown",
        )
        return

    broadcast_text = parts[1].strip()

    heads_ref = db.reference("heads")
    try:
        heads_data = heads_ref.get() or {}
    except Exception as exc:
        logging.exception("Failed to load heads for admin broadcast: %s", exc)
        await message.reply_text(
            "⚠️ _暂时无法加载主管列表，请稍后再试。_",
            parse_mode="Markdown",
        )
        return

    if not isinstance(heads_data, dict) or not heads_data:
        await message.reply_text(
            "⚠️ _当前没有可用的主管账号，广播已取消。_",
            parse_mode="Markdown",
        )
        return

    sent_count = 0
    failed_count = 0

    for head_id_str in heads_data.keys():
        try:
            head_id = int(head_id_str)
        except (TypeError, ValueError):
            continue

        try:
            await context.bot.send_message(
                chat_id=head_id,
                text=broadcast_text,
            )
            sent_count += 1
        except BadRequest as exc:
            # Common case: user blocked the bot, etc. Count as failed but
            # continue with other heads.
            logging.warning(
                "Failed to send admin broadcast to head %s: %s",
                head_id_str,
                exc,
            )
            failed_count += 1
        except Exception as exc:
            logging.exception(
                "Unexpected error sending admin broadcast to head %s: %s",
                head_id_str,
                exc,
            )
            failed_count += 1

    await message.reply_text(
        f"✅ 广播完成。成功: `{sent_count}`，失败: `{failed_count}`。",
        parse_mode="Markdown",
    )


_WORKER_REST_STAGES = (
    # Worker rest schedule stages, in order. Each tuple is
    # (work_seconds, sleep_seconds), and the stages loop.
    # 1) Work 20 min  → Rest 5 min
    (20 * 60, 5 * 60),
    # 2) Work 60 min  → Rest 10 min
    (60 * 60, 10 * 60),
    # 3) Work 6 hours → Rest 2 hours
    (6 * 60 * 60, 2 * 60 * 60),
    # 4) Work 12 hours → Rest 6 hours
    (12 * 60 * 60, 6 * 60 * 60),
)


def _all_workers_currently_resting(head_user_id: int) -> bool:
    """Return True if this head has workers and all of them are in a rest period.

    A worker is considered "resting" when its pause_until_ts is set and in the
    future. If there are no workers with a valid session, this returns False so
    the Start button behaves as before.
    """

    try:
        head_ref = db.reference(f"heads/{head_user_id}")
        head_data = head_ref.get() or {}
    except Exception:
        return False

    workers = head_data.get("workers") or {}
    if not isinstance(workers, dict) or not workers:
        return False

    now_ts = int(time.time())
    any_worker = False
    for worker_key, worker_info in workers.items():
        if not isinstance(worker_info, dict):
            continue

        # Only consider workers that actually have a session configured.
        if not worker_info.get("session"):
            continue

        any_worker = True
        state = worker_info.get("send_state") or {}
        pause_until_ts = state.get("pause_until_ts")
        try:
            pause_until_ts = int(pause_until_ts) if pause_until_ts is not None else None
        except (TypeError, ValueError):
            pause_until_ts = None

        if pause_until_ts is None or now_ts >= pause_until_ts:
            # This worker is not currently in a rest period.
            return False

    return any_worker


async def _broadcast_loop() -> None:
    """Background loop to send messages from workers to their own groups.

    For each head, on each cycle (based on time_gap_minutes, stored as
    seconds), every worker sends one message to exactly one group that is
    saved under that worker's own groups list, in round-robin order. The
    message body is chosen at random from the common message templates for
    that head.

    This loop is designed to run 24/7. Any unexpected error in the main body
    is caught and logged so the loop does not silently stop.
    """

    heads_ref = db.reference("heads")

    while True:
        try:
            # Defaults for this iteration; will be updated per-head. Declaring
            # them here guarantees they are always defined, avoiding
            # UnboundLocalError even if future refactors change inner logic.
            head_any_sent: bool = False
            head_workers_with_session: int = 0
            head_resting_workers: int = 0
            head_workers_no_groups: int = 0
            try:
                heads_data = heads_ref.get() or {}
            except Exception as exc:
                logging.exception("Failed to load heads for broadcast loop: %s", exc)
                await asyncio.sleep(30)
                continue

            if not isinstance(heads_data, dict):
                await asyncio.sleep(30)
                continue

            now_global = int(time.time())

            for head_id_str, head_data in heads_data.items():
                if not isinstance(head_data, dict):
                    continue

                settings = head_data.get("settings") or {}
                time_gap = settings.get("time_gap_minutes")
                try:
                    time_gap = int(time_gap) if time_gap is not None else None
                except (TypeError, ValueError):
                    time_gap = None

                # time_gap is interpreted as seconds between sends.
                # None or negative disables sending for this head; 0 means
                # "no extra enforced delay" (no per-head cooldown).
                if time_gap is None or time_gap < 0:
                    continue

                send_state_ref = db.reference(f"heads/{head_id_str}/send_state")
                try:
                    send_state = send_state_ref.get() or {}
                except Exception:
                    send_state = {}

                raw_status = str(send_state.get("status", "stopped")).lower()
                if raw_status != "running":
                    continue

                last_sent_ts = send_state.get("last_sent_ts")
                try:
                    last_sent_ts = int(last_sent_ts) if last_sent_ts is not None else None
                except (TypeError, ValueError):
                    last_sent_ts = None

                now = int(time.time())
                # If we have sent recently and the elapsed time is less than the
                # configured gap (in seconds), skip this cycle for this head.
                # When time_gap == 0, there is no extra enforced delay.
                if (
                    last_sent_ts is not None
                    and time_gap is not None
                    and time_gap > 0
                    and now - last_sent_ts < time_gap
                ):
                    continue

                messages = head_data.get("messages") or {}
                if not isinstance(messages, dict) or not messages:
                    continue

                message_bodies = [
                    str(m.get("text", "")).strip()
                    for m in messages.values()
                    if isinstance(m, dict) and m.get("text")
                ]
                if not message_bodies:
                    continue

                # Premium sending configuration: when enabled, selected workers
                # will use their own Saved Messages instead of head templates.
                premium_enabled = bool(settings.get("premium_enabled", False))
                raw_premium_workers = settings.get("premium_worker_keys") or []
                if isinstance(raw_premium_workers, list):
                    premium_worker_keys_set = {str(k) for k in raw_premium_workers}
                else:
                    premium_worker_keys_set = set()

                workers = head_data.get("workers") or {}
                if not isinstance(workers, dict) or not workers:
                    continue

                sorted_workers = sorted(
                    workers.items(),
                    key=lambda kv: kv[1].get("created_at", 0)
                    if isinstance(kv[1], dict)
                    else 0,
                )

                head_any_sent = False
                round_logged = False

                # Track simple per-head statistics so we can explain to the
                # head why no messages were sent in a given cycle.
                head_total_workers = len(sorted_workers)
                head_workers_with_session = 0
                head_resting_workers = 0
                head_workers_no_groups = 0

                for idx, (worker_key, worker_info) in enumerate(sorted_workers):
                    if not isinstance(worker_info, dict):
                        continue

                    session_str = worker_info.get("session")
                    if not session_str:
                        continue

                    head_workers_with_session += 1

                    worker_state = worker_info.get("send_state") or {}
                    # Human-friendly label for logs: prefer phone over internal key.
                    worker_label = worker_info.get("phone") or worker_key

                    pause_until_ts = worker_state.get("pause_until_ts")
                    try:
                        pause_until_ts = (
                            int(pause_until_ts) if pause_until_ts is not None else None
                        )
                    except (TypeError, ValueError):
                        pause_until_ts = None

                    last_rest_log_ts = worker_state.get("last_rest_log_ts")
                    try:
                        last_rest_log_ts = (
                            int(last_rest_log_ts)
                            if last_rest_log_ts is not None
                            else None
                        )
                    except (TypeError, ValueError):
                        last_rest_log_ts = None

                    now = int(time.time())

                    if pause_until_ts is not None and now < pause_until_ts:
                        # Worker is currently resting; send periodic logs so the head
                        # can see that this worker is still in its rest window.
                        head_resting_workers += 1
                        try:
                            should_log_rest = (
                                last_rest_log_ts is None or now - last_rest_log_ts >= 60
                            )
                            if should_log_rest:
                                remaining = max(0, pause_until_ts - now)
                                seconds_remaining = remaining
                                lang_head = _get_head_language(int(head_id_str))
                                if lang_head == "chinese":
                                    if seconds_remaining > 0:
                                        log_text = (
                                            f"😴 工人账号 `{worker_label}` 正在休息中，剩余 {seconds_remaining} 秒（约）。"
                                        )
                                    else:
                                        log_text = (
                                            f"😴 工人账号 `{worker_label}` 正在休息中，即将恢复发送。"
                                        )
                                else:
                                    if seconds_remaining > 0:
                                        log_text = (
                                            f"😴 Worker `{worker_label}` is currently resting, "
                                            f"about {seconds_remaining} second(s) remaining."
                                        )
                                    else:
                                        log_text = (
                                            f"😴 Worker `{worker_label}` is currently resting "
                                            f"and will resume sending shortly."
                                        )

                                await _send_head_log(head_id_str, log_text)
                                # Persist last_rest_log_ts so we throttle logs to
                                # roughly once per minute per worker.
                                db.reference(
                                    f"heads/{head_id_str}/workers/{worker_key}/send_state"
                                ).update({"last_rest_log_ts": now})
                        except Exception as exc:
                            logging.exception(
                                "Failed to log ongoing rest state for head %s worker %s: %s",
                                head_id_str,
                                worker_key,
                                exc,
                            )
                        continue

                    cycle_stage = worker_state.get("cycle_stage", 0)
                    try:
                        cycle_stage = int(cycle_stage)
                    except (TypeError, ValueError):
                        cycle_stage = 0

                    if cycle_stage < 0 or cycle_stage >= len(_WORKER_REST_STAGES):
                        cycle_stage = 0

                    stage_work_start_ts = worker_state.get("stage_work_start_ts")
                    try:
                        stage_work_start_ts = (
                            int(stage_work_start_ts)
                            if stage_work_start_ts is not None
                            else None
                        )
                    except (TypeError, ValueError):
                        stage_work_start_ts = None

                    if pause_until_ts is not None and now >= pause_until_ts:
                        # Rest period finished: clear pause and mark the start of
                        # a new work window for this worker so it can resume
                        # sending automatically.
                        pause_until_ts = None
                        if stage_work_start_ts is None:
                            stage_work_start_ts = now

                        try:
                            worker_ref = db.reference(
                                f"heads/{head_id_str}/workers/{worker_key}/send_state"
                            )
                            worker_ref.update(
                                {
                                    "pause_until_ts": None,
                                    "stage_work_start_ts": stage_work_start_ts,
                                }
                            )

                            lang_head = _get_head_language(int(head_id_str))
                            if lang_head == "chinese":
                                log_text = (
                                    f"▶️ 工人账号 `{worker_label}` 休息结束，已自动恢复发送。\n"
                                    f"▶️ Worker `{worker_label}` has finished resting and automatically resumed sending."
                                )
                            else:
                                log_text = (
                                    f"▶️ Worker `{worker_label}` has finished resting and "
                                    f"automatically resumed sending."
                                )
                            await _send_head_log(head_id_str, log_text, important=True)
                        except Exception as exc:
                            logging.exception(
                                "Failed to clear rest state for head %s worker %s: %s",
                                head_id_str,
                                worker_key,
                                exc,
                            )

                    if stage_work_start_ts is None:
                        # Stagger initial work start per worker so their
                        # rest windows are spread out and do not all align.
                        total_workers = len(sorted_workers) or 1
                        work_seconds, _ = _WORKER_REST_STAGES[cycle_stage]
                        # Offset each worker proportionally across the
                        # current work window.
                        offset = int((idx / total_workers) * work_seconds)
                        stage_work_start_ts = now - offset

                        # Persist the initial work start timestamp so that
                        # rest timing survives bot restarts.
                        try:
                            worker_ref = db.reference(
                                f"heads/{head_id_str}/workers/{worker_key}/send_state"
                            )
                            worker_ref.update(
                                {
                                    "stage_work_start_ts": stage_work_start_ts,
                                    "cycle_stage": cycle_stage,
                                }
                            )
                        except Exception as exc:
                            logging.exception(
                                "Failed to persist initial work window for head %s worker %s: %s",
                                head_id_str,
                                worker_key,
                                exc,
                            )

                    elapsed = now - stage_work_start_ts
                    if elapsed < 0:
                        elapsed = 0

                    work_seconds, pause_seconds = _WORKER_REST_STAGES[cycle_stage]

                    worker_state_updates: dict[str, int] = {}

                    if elapsed >= work_seconds:
                        next_stage = (cycle_stage + 1) % len(_WORKER_REST_STAGES)
                        new_pause_until = now + pause_seconds
                        new_stage_start = new_pause_until

                        worker_state_updates["pause_until_ts"] = new_pause_until
                        worker_state_updates["cycle_stage"] = next_stage
                        worker_state_updates["stage_work_start_ts"] = new_stage_start

                        try:
                            db.reference(
                                f"heads/{head_id_str}/workers/{worker_key}/send_state"
                            ).update(worker_state_updates)
                            # Log that this worker entered a rest period.
                            seconds_rest = pause_seconds
                            lang_head = _get_head_language(int(head_id_str))
                            if lang_head == "chinese":
                                log_text = (
                                    f"😴 工人账号 `{worker_label}` 进入休息，时长 {seconds_rest} 秒。\n"
                                    f"😴 Worker `{worker_label}` entering rest for {seconds_rest} second(s)."
                                )
                            else:
                                log_text = (
                                    f"😴 Worker `{worker_label}` entering rest for {seconds_rest} second(s)."
                                )
                            await _send_head_log(head_id_str, log_text, important=True)
                        except Exception as exc:
                            logging.exception(
                                "Failed to update rest state for head %s worker %s: %s",
                                head_id_str,
                                worker_key,
                                exc,
                            )
                        continue

                    # Build the list of current groups for this worker dynamically
                    # from its dialogs instead of relying on groups stored in DB.
                    last_index = worker_state.get("last_index", -1)
                    try:
                        last_index = int(last_index)
                    except (TypeError, ValueError):
                        last_index = -1

                    skip_chat_ids_raw = worker_state.get("skip_chat_ids") or []
                    if isinstance(skip_chat_ids_raw, list):
                        skip_chat_ids = set()
                        for val in skip_chat_ids_raw:
                            try:
                                skip_chat_ids.add(int(val))
                            except (TypeError, ValueError):
                                continue
                    else:
                        skip_chat_ids = set()

                    # Optional: a manually selected allow-list of chat IDs that
                    # this worker is allowed to send to. From now on, if this
                    # list is empty, the worker will NOT send to any groups at
                    # all (the head must explicitly select groups first).
                    selected_chat_ids_raw = worker_state.get("selected_chat_ids") or []
                    if isinstance(selected_chat_ids_raw, list):
                        selected_chat_ids = set()
                        for val in selected_chat_ids_raw:
                            try:
                                selected_chat_ids.add(int(val))
                            except (TypeError, ValueError):
                                continue
                    else:
                        selected_chat_ids = set()

                    # If no groups have been selected for this worker, do not
                    # fall back to all dialogs automatically. Instead, treat
                    # this as "no available groups" for this round and ask the
                    # head (via logs) to select groups explicitly.
                    if not selected_chat_ids:
                        head_workers_no_groups += 1
                        try:
                            lang_head = _get_head_language(int(head_id_str))
                            if lang_head == "chinese":
                                log_text = (
                                    f"ℹ️ 工人账号 `{worker_label}` 当前没有选择任何用于发送的群。\n"
                                    "ℹ️ 请先在群组选择界面为该工人选择要发送的群，然后再开始广播。"
                                )
                            else:
                                log_text = (
                                    f"ℹ️ Worker `{worker_label}` has no selected groups for sending.\n"
                                    "ℹ️ Please select groups for this worker in the group selection panel before starting the broadcast."
                                )
                            await _send_head_log(head_id_str, log_text, important=True)
                        except Exception:
                            pass
                        continue

                    # Track the last message template index used per chat so that
                    # a worker does not send the same template twice in a row to
                    # the same group when multiple templates exist.
                    last_msg_by_chat = worker_state.get("last_msg_by_chat") or {}
                    if not isinstance(last_msg_by_chat, dict):
                        last_msg_by_chat = {}

                    # Separately track the last premium Saved Message index used
                    # per chat so Premium workers also avoid sending the same
                    # Saved Message twice in a row to the same group.
                    premium_last_msg_by_chat = (
                        worker_state.get("premium_last_msg_by_chat") or {}
                    )
                    if not isinstance(premium_last_msg_by_chat, dict):
                        premium_last_msg_by_chat = {}

                    # Log the beginning of a new sending round only when at least
                    # one worker is actually ready to attempt a send. This avoids
                    # logging new rounds when all workers are resting or have no
                    # available groups.
                    if not round_logged:
                        try:
                            lang_head = _get_head_language(int(head_id_str))
                            if lang_head == "chinese":
                                log_text = (
                                    "🔁 开始新的发送轮次。 "
                                    f"当前可参与的工人账号: {len(sorted_workers)} 个，"
                                    f"时间间隔: {time_gap} 秒。\n"
                                    "🔁 Starting a new sending round. "
                                    f"Active workers to consider: {len(sorted_workers)}. "
                                    f"Time gap: {time_gap} second(s)."
                                )
                            else:
                                log_text = (
                                    "🔁 Starting a new sending round. "
                                    f"Active workers to consider: {len(sorted_workers)}. "
                                    f"Time gap: {time_gap} second(s)."
                                )
                            await _send_head_log(head_id_str, log_text)
                        except Exception:
                            pass
                        round_logged = True

                    client = TelegramClient(StringSession(session_str), API_ID, API_HASH)
                    await client.connect()

                    # Collect all eligible dialogs (groups and channels) for
                    # this worker, excluding any chat_ids that previously
                    # failed (skip_chat_ids). If an allow-list of
                    # selected_chat_ids is configured, restrict sending only
                    # to those chats. While iterating, also remember a
                    # human-friendly title and public username (if any) for
                    # each dialog so logs can show clear names and message
                    # URLs instead of only numeric IDs.
                    dialog_chat_ids: list[int] = []
                    dialog_meta: dict[int, dict[str, str]] = {}
                    async for dialog in client.iter_dialogs():
                        entity = dialog.entity
                        chat_id = getattr(entity, "id", None)
                        if chat_id is None:
                            continue

                        chat_id_int = int(chat_id)

                        is_group = getattr(dialog, "is_group", False)
                        is_channel = getattr(dialog, "is_channel", False)
                        if not (is_group or is_channel):
                            continue

                        if chat_id_int in skip_chat_ids:
                            continue

                        if selected_chat_ids and chat_id_int not in selected_chat_ids:
                            continue

                        title = getattr(entity, "title", None) or getattr(
                            entity,
                            "first_name",
                            None,
                        ) or "Group"
                        username = getattr(entity, "username", None) or ""

                        dialog_chat_ids.append(chat_id_int)
                        dialog_meta[chat_id_int] = {
                            "title": str(title),
                            "username": str(username),
                        }

                    # Use a stable, de-duplicated ordering of chat IDs so
                    # that each worker cycles through all eligible groups in
                    # strict round-robin fashion. This guarantees that the
                    # same worker will not send twice to the same group until
                    # it has attempted all other currently eligible groups.
                    if dialog_chat_ids:
                        dialog_chat_ids = sorted(set(dialog_chat_ids))

                    if not dialog_chat_ids:
                        # No groups currently available for this worker in this round.
                        await client.disconnect()
                        head_workers_no_groups += 1
                        try:
                            lang_head = _get_head_language(int(head_id_str))
                            if lang_head == "chinese":
                                log_text = (
                                    f"ℹ️ 工人账号 `{worker_label}` 在本轮没有可用的群可以发送消息。\n"
                                    f"ℹ️ Worker `{worker_label}` has no group dialogs available for sending in this round."
                                )
                            else:
                                log_text = (
                                    f"ℹ️ Worker `{worker_label}` has no group dialogs available for sending in this round."
                                )
                            await _send_head_log(head_id_str, log_text, important=True)
                        except Exception:
                            pass
                        continue

                    next_index = (last_index + 1) % len(dialog_chat_ids)
                    chat_id = dialog_chat_ids[next_index]

                    # Determine whether this worker should use Premium
                    # (Saved Messages) or the head's message templates.
                    is_premium_worker = (
                        premium_enabled and str(worker_key) in premium_worker_keys_set
                    )

                    send_attempted = False
                    sent_msg = None
                    message_text = ""
                    used_template_index: int | None = None
                    used_premium_index: int | None = None

                    try:
                        if is_premium_worker:
                            # Try to pick a random Saved Message from this
                            # worker's own "Saved Messages" chat and send it
                            # as copy (hidden forward).
                            saved_messages: list = []
                            async for m in client.iter_messages("me", limit=50):
                                body = getattr(m, "message", None) or ""
                                if isinstance(body, str) and body.strip():
                                    saved_messages.append(m)

                            if saved_messages:
                                last_premium_idx_for_chat = None
                                try:
                                    last_premium_idx_for_chat = int(
                                        premium_last_msg_by_chat.get(str(chat_id))
                                    )
                                except (TypeError, ValueError):
                                    last_premium_idx_for_chat = None

                                num_saved = len(saved_messages)
                                if (
                                    num_saved <= 1
                                    or last_premium_idx_for_chat is None
                                    or not (0 <= last_premium_idx_for_chat < num_saved)
                                ):
                                    premium_index = random.randrange(num_saved)
                                else:
                                    premium_candidates = [
                                        i
                                        for i in range(num_saved)
                                        if i != last_premium_idx_for_chat
                                    ]
                                    premium_index = (
                                        random.choice(premium_candidates)
                                        if premium_candidates
                                        else 0
                                    )

                                chosen = saved_messages[premium_index]
                                message_text = chosen.message or ""

                                # Optionally prepend a per-head emoji/text
                                # prefix if configured in settings.
                                settings_for_head = (
                                    _get_head_settings_ref(int(head_id_str)).get() or {}
                                )
                                prefix = settings_for_head.get("broadcast_emoji_prefix") or ""
                                if isinstance(prefix, str) and prefix.strip():
                                    message_text = f"{prefix} {message_text}"

                                sent_msg = await client.send_message(
                                    chat_id,
                                    message_text,
                                    entities=getattr(chosen, "entities", None),
                                )
                                send_attempted = True
                                used_premium_index = premium_index
                            else:
                                # Fallback to templates if no Saved Messages
                                # available.
                                is_premium_worker = False

                        if not is_premium_worker:
                            # Choose a message template for this
                            # worker+group, avoiding repeating the same
                            # template twice in a row for the same chat when
                            # multiple templates are available.
                            last_idx_for_chat = None
                            try:
                                last_idx_for_chat = int(
                                    last_msg_by_chat.get(str(chat_id))
                                )
                            except (TypeError, ValueError):
                                last_idx_for_chat = None

                            num_templates = len(message_bodies)
                            if (
                                num_templates <= 1
                                or last_idx_for_chat is None
                                or not (0 <= last_idx_for_chat < num_templates)
                            ):
                                message_index = random.randrange(num_templates)
                            else:
                                # Build a list of candidate indices excluding
                                # the last one used for this chat.
                                candidates = [
                                    i
                                    for i in range(num_templates)
                                    if i != last_idx_for_chat
                                ]
                                message_index = (
                                    random.choice(candidates) if candidates else 0
                                )

                            message_text = message_bodies[message_index]

                            # Optionally prepend a per-head emoji/text prefix
                            # to all broadcast messages if configured.
                            settings_for_head = (
                                _get_head_settings_ref(int(head_id_str)).get() or {}
                            )
                            prefix = settings_for_head.get("broadcast_emoji_prefix") or ""
                            if isinstance(prefix, str) and prefix.strip():
                                message_text = f"{prefix} {message_text}"

                            sent_msg = await client.send_message(chat_id, message_text)
                            send_attempted = True
                            used_template_index = message_index
                    except (
                        ChatAdminRequiredError,
                        ChatRestrictedError,
                        ChatWriteForbiddenError,
                    ) as exc:
                        # This worker cannot send to this chat because it
                        # lacks admin privileges, the chat is restricted, or
                        # the permissions do not allow sending. Record this
                        # chat in skip_chat_ids for this worker so we do not
                        # keep retrying it, and log a clear reason for the
                        # head.
                        logging.warning(
                            "Chat send permission error (%s) for head %s worker %s chat %s: %s",
                            type(exc).__name__,
                            head_id_str,
                            worker_key,
                            chat_id,
                            exc,
                        )

                        try:
                            worker_ref = db.reference(
                                f"heads/{head_id_str}/workers/{worker_key}/send_state"
                            )
                            cur_state = worker_ref.get() or {}
                            cur_skip = cur_state.get("skip_chat_ids") or []
                            if not isinstance(cur_skip, list):
                                cur_skip = []

                            if chat_id is not None:
                                try:
                                    chat_int = int(chat_id)
                                except (TypeError, ValueError):
                                    chat_int = None

                                if chat_int is not None and chat_int not in cur_skip:
                                    cur_skip.append(chat_int)
                                    worker_ref.update({"skip_chat_ids": cur_skip})

                            # Log to the head's log channel which chat will
                            # be skipped and why.
                            meta = dialog_meta.get(chat_id) or {}
                            chat_title = meta.get("title") or str(chat_id)

                            lang_head = _get_head_language(int(head_id_str))
                            if lang_head == "chinese":
                                log_text = (
                                    "⏭️ 将跳过群 "
                                    f"`{chat_title}` (id `{chat_id}`)，工人账号 `{worker_label}` 无法发送消息：需要管理员权限或当前权限不足。\n"
                                    "⏭️ Skipping chat "
                                    f"`{chat_title}` (id `{chat_id}`) for worker `{worker_label}` "
                                    "due to missing admin privileges or insufficient send permissions."
                                )
                            else:
                                log_text = (
                                    "⏭️ Skipping chat "
                                    f"`{chat_title}` (id `{chat_id}`) for worker `{worker_label}` "
                                    "due to missing admin privileges or insufficient send permissions."
                                )
                            await _send_head_log(head_id_str, log_text, important=True)
                        except Exception as cleanup_exc:
                            logging.exception(
                                "Failed to update skip_chat_ids for head %s worker %s chat %s: %s",
                                head_id_str,
                                worker_key,
                                chat_id,
                                cleanup_exc,
                            )

                        # Skip the rest of the processing for this chat and
                        # move on to the next worker/chat.
                        continue
                    finally:
                        await client.disconnect()

                    worker_state_updates["last_index"] = next_index
                    worker_state_updates["cycle_stage"] = cycle_stage
                    worker_state_updates["stage_work_start_ts"] = stage_work_start_ts
                    # Remember which template index was last used for this
                    # chat so that next time we can avoid repeating it when
                    # using templates, and likewise for Premium Saved
                    # Messages when applicable.
                    if used_template_index is not None:
                        last_msg_by_chat[str(chat_id)] = used_template_index
                        worker_state_updates["last_msg_by_chat"] = last_msg_by_chat
                    if used_premium_index is not None:
                        premium_last_msg_by_chat[str(chat_id)] = used_premium_index
                        worker_state_updates["premium_last_msg_by_chat"] = (
                            premium_last_msg_by_chat
                        )

                    if send_attempted:
                        head_any_sent = True

                        # Persist worker send_state updates and increment
                        # total_sent counter for this head.
                        try:
                            worker_ref = db.reference(
                                f"heads/{head_id_str}/workers/{worker_key}/send_state"
                            )
                            if worker_state_updates:
                                worker_ref.update(worker_state_updates)

                            send_state_ref = db.reference(
                                f"heads/{head_id_str}/send_state"
                            )
                            cur_state = send_state_ref.get() or {}
                            cur_total = cur_state.get("total_sent", 0)
                            try:
                                cur_total = int(cur_total)
                            except (TypeError, ValueError):
                                cur_total = 0
                            send_state_ref.update({"total_sent": cur_total + 1})

                            # Log successful send. Prefer using the dialog's
                            # human-readable title and, when possible, a
                            # direct t.me URL to the sent message instead of
                            # only the numeric chat ID.
                            base_preview = _build_message_preview(str(message_text))
                            if is_premium_worker:
                                # Tag premium-origin messages in logs so
                                # heads can distinguish them from normal
                                # template-based sends.
                                if _get_head_language(int(head_id_str)) == "chinese":
                                    preview = f"【高级】{base_preview}"
                                else:
                                    preview = f"[Premium] {base_preview}"
                            else:
                                preview = base_preview

                            lang_head = _get_head_language(int(head_id_str))

                            meta = dialog_meta.get(chat_id) or {}
                            chat_title = meta.get("title") or str(chat_id)
                            public_username = meta.get("username") or ""

                            # Try to obtain a permalink for the sent message.
                            # Priority:
                            #   1) sent_msg.link (Telethon built-in, works for
                            #      public and many private supergroups)
                            #   2) https://t.me/{username}/{msg_id} when a
                            #      public username exists
                            #   3) https://t.me/c/<internal_id>/<msg_id> for
                            #      many private supergroups (id "-100...")
                            # If none of these work, we will emit a separate
                            # error log explaining why no link is available.
                            message_url: str | None = None
                            link_error_reason: str | None = None

                            # 1) Telethon's own link helper, when available.
                            try:
                                message_url = getattr(sent_msg, "link", None)
                            except Exception as link_exc:
                                link_error_reason = (
                                    f"exception while accessing message.link: {link_exc}"
                                )

                            # 2) Fall back to username-based t.me URL when
                            # no link yet and a public username is known.
                            if not message_url:
                                try:
                                    msg_id = getattr(sent_msg, "id", None)
                                except Exception:
                                    msg_id = None

                                if public_username:
                                    try:
                                        if msg_id:
                                            message_url = (
                                                f"https://t.me/{public_username}/{msg_id}"
                                            )
                                        else:
                                            link_error_reason = (
                                                "missing message id from sent message"
                                            )
                                    except Exception as build_exc:
                                        link_error_reason = (
                                            f"exception while building message link: {build_exc}"
                                        )
                                        message_url = None

                            # 3) For many private supergroups/channels, build
                            # a t.me/c/... style link when there is no
                            # username but the id has the -100 prefix pattern.
                            if not message_url and not public_username:
                                try:
                                    msg_id = getattr(sent_msg, "id", None)
                                except Exception:
                                    msg_id = None

                                if msg_id and isinstance(chat_id, int):
                                    chat_id_str = str(chat_id)
                                    if chat_id_str.startswith("-100") and len(chat_id_str) > 4:
                                        internal_id = chat_id_str[4:]
                                        try:
                                            int(internal_id)
                                            message_url = (
                                                f"https://t.me/c/{internal_id}/{msg_id}"
                                            )
                                        except ValueError:
                                            # Not a standard -100... supergroup
                                            # id; leave message_url as None.
                                            pass

                                if not message_url and not link_error_reason:
                                    link_error_reason = (
                                        "no public message URL available for this chat type"
                                    )

                            if lang_head == "chinese":
                                if message_url:
                                    log_text = (
                                        f"✅ 工人账号 `{worker_label}` 向群 `{chat_title}` 成功发送消息: `{preview}`\n"
                                        f"🔗 {message_url}\n"
                                        f"✅ Sent message from worker `{worker_label}` to `{chat_title}`: `{preview}`\n"
                                        f"🔗 {message_url}"
                                    )
                                else:
                                    log_text = (
                                        f"✅ 工人账号 `{worker_label}` 向群 `{chat_title}` (id `{chat_id}`) 成功发送消息: `{preview}`\n"
                                        f"✅ Sent message from worker `{worker_label}` to chat `{chat_title}` (id `{chat_id}`): `{preview}`"
                                    )
                            else:
                                if message_url:
                                    log_text = (
                                        f"✅ Sent message from worker `{worker_label}` to `{chat_title}`: `{preview}`\n"
                                        f"🔗 {message_url}"
                                    )
                                else:
                                    log_text = (
                                        f"✅ Sent message from worker `{worker_label}` to chat `{chat_title}` (id `{chat_id}`): `{preview}`"
                                    )

                            await _send_head_log(head_id_str, log_text)

                            # If we could not build a public message URL, also
                            # send an explicit error log explaining why, so the
                            # head can see the reason together with the group
                            # title and worker identifier.
                            if not message_url and link_error_reason:
                                if lang_head == "chinese":
                                    error_log = (
                                        "⚠️ 无法为成功发送的消息生成链接。\n"
                                        f"工人账号 `{worker_label}`，群 `{chat_title}` (id `{chat_id}`)。\n"
                                        f"原因: {link_error_reason}\n"
                                        "⚠️ Could not build message link for successful send.\n"
                                        f"Worker `{worker_label}`, chat `{chat_title}` (id `{chat_id}`).\n"
                                        f"Reason: {link_error_reason}"
                                    )
                                else:
                                    error_log = (
                                        "⚠️ Could not build message link for successful send.\n"
                                        f"Worker `{worker_label}`, chat `{chat_title}` (id `{chat_id}`).\n"
                                        f"Reason: {link_error_reason}"
                                    )
                                await _send_head_log(head_id_str, error_log)

                            # Short per-send delay to avoid sending bursts too fast.
                            await asyncio.sleep(0)
                        except Exception as exc:
                            logging.exception(
                                "Failed to update send_state/total_sent for head %s worker %s: %s",
                                head_id_str,
                                worker_key,
                                exc,
                            )

                # Note: any unexpected exceptions raised during sending will
                # surface to the outer broadcast loop's try/except, which logs
                # and continues. Per-chat skip logic is handled in earlier
                # branches where possible.

            # Only advance the head-level last_sent_ts when at least one
            # message was actually sent in this cycle. This keeps the
            # per-head time_gap aligned with real send rounds.
            if head_any_sent:
                try:
                    send_state_ref.update({"last_sent_ts": int(time.time())})
                except Exception as exc:
                    logging.exception(
                        "Failed to update last_sent_ts for head %s: %s",
                        head_id_str,
                        exc,
                    )
            else:
                # No worker managed to send a message this cycle while the
                # head is marked as running. Emit a concise explanation so
                # the head can understand what is happening. To avoid log
                # spam, throttle this summary to at most once per minute.
                try:
                    reason_text: str | None = None
                    lang_head = _get_head_language(int(head_id_str))

                    if head_workers_with_session == 0:
                        if lang_head == "chinese":
                            reason_text = (
                                "⚠️ 当前没有配置任何拥有会话的工人账号，因此本轮无法发送消息。"
                            )
                        else:
                            reason_text = (
                                "⚠️ No workers with valid sessions are configured for this head, "
                                "so no messages can be sent."
                            )
                    elif (
                        head_workers_with_session > 0
                        and head_resting_workers == head_workers_with_session
                    ):
                        if lang_head == "chinese":
                            reason_text = (
                                "😴 所有拥有会话的工人账号当前都处于休息状态，本轮不会发送消息，"
                                "休息结束后会自动恢复发送。"
                            )
                        else:
                            reason_text = (
                                "😴 All workers with sessions are currently resting; "
                                "no messages will be sent this round. Sending will resume "
                                "automatically after their rest windows end."
                            )
                    elif (
                        head_workers_with_session > 0
                        and head_workers_no_groups == head_workers_with_session
                    ):
                        if lang_head == "chinese":
                            reason_text = (
                                "ℹ️ 当前所有工人账号在本轮都没有可用的群可以发送消息，"
                                "请检查群列表或已跳过的群配置。"
                            )
                        else:
                            reason_text = (
                                "ℹ️ None of the workers have any eligible groups to send to "
                                "in this round. Please check group selection and skipped "
                                "chats configuration."
                            )

                    if reason_text:
                        last_no_send_ts = send_state.get("last_no_send_log_ts")
                        try:
                            last_no_send_ts = (
                                int(last_no_send_ts)
                                if last_no_send_ts is not None
                                else None
                            )
                        except (TypeError, ValueError):
                            last_no_send_ts = None

                        now_ts = int(time.time())
                        if last_no_send_ts is None or now_ts - last_no_send_ts >= 60:
                            await _send_head_log(head_id_str, reason_text, important=True)
                            try:
                                send_state_ref.update(
                                    {"last_no_send_log_ts": now_ts}
                                )
                            except Exception as exc:
                                logging.exception(
                                    "Failed to persist last_no_send_log_ts for head %s: %s",
                                    head_id_str,
                                    exc,
                                )
                except Exception as exc:
                    logging.exception(
                        "Failed to log no-send reason for head %s: %s",
                        head_id_str,
                        exc,
                    )

            # End for each head

            await asyncio.sleep(1)
        except asyncio.CancelledError:
            # Allow the application to shut down cleanly if the task is
            # cancelled by the main event loop.
            logging.info("Broadcast loop task was cancelled; stopping loop.")
            raise
        except Exception as exc:
            # Catch any unexpected error so the loop does not die silently.
            logging.exception("Unhandled error in broadcast loop main loop: %s", exc)
            # Back off briefly before retrying the main cycle.
            await asyncio.sleep(10)


async def _daily_summary_loop() -> None:
    """Send a pinned daily summary per head to its configured logs channel.

    The summary is sent at most once per UTC day per head. We track the last
    summary date under heads/<head_id>/stats/last_daily_summary_date.
    """

    heads_ref = db.reference("heads")

    while True:
        try:
            heads_data = heads_ref.get() or {}
        except Exception as exc:
            logging.exception("Failed to load heads for daily summary loop: %s", exc)
            await asyncio.sleep(3600)
            continue

        if not isinstance(heads_data, dict):
            await asyncio.sleep(3600)
            continue

        today = time.strftime("%Y-%m-%d", time.gmtime())

        for head_id_str, head_data in heads_data.items():
            if not isinstance(head_data, dict):
                continue

            settings = head_data.get("settings") or {}
            log_username = (settings.get("log_channel_username") or "").strip()
            if not log_username:
                continue

            stats_ref = db.reference(f"heads/{head_id_str}/stats")
            try:
                stats = stats_ref.get() or {}
            except Exception:
                stats = {}

            last_date = str(stats.get("last_daily_summary_date") or "").strip()
            if last_date == today:
                # Already sent for this head today.
                continue

            # Compute simple summary metrics from current data.
            workers = head_data.get("workers") or {}
            total_workers = sum(1 for v in workers.values() if isinstance(v, dict))

            messages = head_data.get("messages") or {}
            total_messages = sum(1 for v in messages.values() if isinstance(v, dict))

            send_state = head_data.get("send_state") or {}
            total_sent_raw = send_state.get("total_sent", 0)
            try:
                total_sent = int(total_sent_raw)
            except (TypeError, ValueError):
                total_sent = 0

            # Count distinct skipped group ids across all workers.
            skipped_groups: set[int] = set()
            for w_info in workers.values():
                if not isinstance(w_info, dict):
                    continue
                st = w_info.get("send_state") or {}
                skip_raw = st.get("skip_chat_ids") or []
                if isinstance(skip_raw, list):
                    for val in skip_raw:
                        try:
                            skipped_groups.add(int(val))
                        except (TypeError, ValueError):
                            continue

            skipped_count = len(skipped_groups)

            summary_text = (
                f"📊 Daily summary for head `{head_id_str}` ({today} UTC)\n\n"
                f"• Workers linked: `{total_workers}`\n"
                f"• Message templates: `{total_messages}`\n"
                f"• Total messages sent (all time): `{total_sent}`\n"
                f"• Distinct groups currently skipped due to errors: `{skipped_count}`\n"
            )

            try:
                await _send_head_log(head_id_str, summary_text, pin=True)
                stats_ref.update({"last_daily_summary_date": today})
            except Exception as exc:
                logging.exception(
                    "Failed to send or record daily summary for head %s: %s",
                    head_id_str,
                    exc,
                )

        # Check once per hour.
        await asyncio.sleep(3600)


async def _post_init(application: Application) -> None:
    """Hook run by python-telegram-bot after initialization.

    We use this to start Telethon worker auto-reply listeners inside the
    same event loop that the Application is using.
    """

    global _bot_for_logs, _broadcast_task, _auto_reply_refresh_task
    _bot_for_logs = application.bot

    await init_worker_auto_reply_listeners()
    # Start background broadcast loop for group messaging and remember the
    # task so we can cancel it cleanly on shutdown.
    _broadcast_task = asyncio.create_task(_broadcast_loop())
    # Periodically refresh Telethon auto-reply listeners so newly added
    # workers with sessions are included without manual refresh.
    _auto_reply_refresh_task = asyncio.create_task(_auto_reply_refresh_loop(5))


async def _post_shutdown(application: Application) -> None:
    """Hook run by python-telegram-bot when the application is shutting down.

    We use this to cancel long-running background tasks so the asyncio event
    loop can close without leaving pending tasks, which would otherwise cause
    noisy "Task was destroyed but it is pending" warnings. This does not
    change normal broadcast logic; it only affects graceful shutdown.
    """

    global _broadcast_task, _auto_reply_refresh_task

    # Cancel and await the broadcast loop task if it is still running.
    if _broadcast_task is not None and not _broadcast_task.done():
        _broadcast_task.cancel()
        try:
            await _broadcast_task
        except asyncio.CancelledError:
            pass
        except Exception:
            logging.exception("Error while awaiting cancelled _broadcast_loop task")

    # Cancel and await the auto-reply refresh loop task if it is still running.
    if _auto_reply_refresh_task is not None and not _auto_reply_refresh_task.done():
        _auto_reply_refresh_task.cancel()
        try:
            await _auto_reply_refresh_task
        except asyncio.CancelledError:
            pass
        except Exception:
            logging.exception(
                "Error while awaiting cancelled _auto_reply_refresh_loop task"
            )


def main() -> None:
    application = (
        ApplicationBuilder()
        .token(BOT_TOKEN)
        .post_init(_post_init)
        .post_shutdown(_post_shutdown)
        .build()
    )

    application.add_handler(CommandHandler(["start", "dashboard"], start))
    application.add_handler(CommandHandler("approve03", admin_approve_head))
    application.add_handler(CommandHandler("remove03", admin_remove_head))
    application.add_handler(CommandHandler("stats03", admin_stats))
    application.add_handler(CommandHandler("expire_soon03", admin_expire_soon))
    application.add_handler(CommandHandler("add03", admin_add_admin))
    application.add_handler(CommandHandler("rem03", admin_remove_admin))
    application.add_handler(CommandHandler("admin03", admin_help))
    application.add_handler(CommandHandler("admincmds", admin_help))
    application.add_handler(CommandHandler("broadcast", admin_broadcast))
    application.add_handler(CallbackQueryHandler(handle_section_callback))
    # Single handler that routes into the active flow based on
    # context.user_data flags (manage account / message config / groups / settings).
    # It must receive both plain text (for serial numbers etc.) and documents
    # (for group link uploads via .txt files).
    application.add_handler(
        MessageHandler(
            (filters.TEXT | filters.Document.ALL) & ~filters.COMMAND,
            handle_text_flows,
        )
    )

    # This will start polling and block until the bot is stopped, keeping
    # the event loop alive for Telethon clients started in _post_init.
    application.run_polling()


if __name__ == "__main__":
    main()
