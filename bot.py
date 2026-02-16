import asyncio
import logging
import os
import time
import hashlib
from typing import Optional, List, Tuple

import aiosqlite
from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart, Command
from aiogram.types import (
    Message,
    CallbackQuery,
    InlineKeyboardMarkup,
)
from aiogram.utils.keyboard import InlineKeyboardBuilder


DB_PATH = "questions.db"

TOKEN = (os.getenv("TOKEN") or "").strip()
ADMIN_IDS_RAW = (os.getenv("ADMIN_IDS") or "").strip()

# Anti-spam
COOLDOWN_SECONDS = 8          # minimum time between sends
MAX_PER_MINUTE = 6            # max questions per minute

# How long to keep qmap records (for reply mapping) in seconds
QMAP_TTL = 60 * 60 * 24 * 7   # 7 days


def parse_admin_ids(raw: str) -> List[int]:
    if not raw:
        return []
    out = []
    for x in raw.split(","):
        x = x.strip()
        if x.isdigit():
            out.append(int(x))
    return out


ADMIN_IDS = parse_admin_ids(ADMIN_IDS_RAW)


# --------- DB helpers ---------

async def init_db() -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
        CREATE TABLE IF NOT EXISTS pending (
            sender_id INTEGER PRIMARY KEY,
            owner_id  INTEGER NOT NULL,
            created_at INTEGER NOT NULL
        )
        """)

        await db.execute("""
        CREATE TABLE IF NOT EXISTS qmap (
            owner_id INTEGER NOT NULL,
            owner_msg_id INTEGER NOT NULL,
            sender_id INTEGER NOT NULL,
            created_at INTEGER NOT NULL,
            PRIMARY KEY (owner_id, owner_msg_id)
        )
        """)

        await db.execute("""
        CREATE TABLE IF NOT EXISTS blocked (
            owner_id INTEGER NOT NULL,
            sender_id INTEGER NOT NULL,
            created_at INTEGER NOT NULL,
            PRIMARY KEY (owner_id, sender_id)
        )
        """)

        await db.execute("""
        CREATE TABLE IF NOT EXISTS sender_limits (
            sender_id INTEGER PRIMARY KEY,
            last_sent_at INTEGER NOT NULL,
            window_start INTEGER NOT NULL,
            window_count INTEGER NOT NULL
        )
        """)

        await db.execute("""
        CREATE TABLE IF NOT EXISTS stats (
            user_id INTEGER PRIMARY KEY,
            received_count INTEGER NOT NULL,
            sent_count INTEGER NOT NULL
        )
        """)

        await db.commit()


async def cleanup_old_qmap() -> None:
    cutoff = int(time.time()) - QMAP_TTL
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM qmap WHERE created_at < ?", (cutoff,))
        await db.commit()


def parse_start_payload(text: str) -> Optional[int]:
    parts = (text or "").split(maxsplit=1)
    if len(parts) < 2:
        return None
    payload = parts[1].strip()
    return int(payload) if payload.isdigit() else None


async def set_pending(sender_id: int, owner_id: int) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR REPLACE INTO pending(sender_id, owner_id, created_at) VALUES(?, ?, ?)",
            (sender_id, owner_id, int(time.time())),
        )
        await db.commit()


async def pop_pending(sender_id: int) -> Optional[int]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT owner_id FROM pending WHERE sender_id = ?",
            (sender_id,),
        )
        row = await cur.fetchone()
        await db.execute("DELETE FROM pending WHERE sender_id = ?", (sender_id,))
        await db.commit()
    return int(row[0]) if row else None


async def clear_pending(sender_id: int) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM pending WHERE sender_id = ?", (sender_id,))
        await db.commit()


async def save_qmap(owner_id: int, owner_msg_id: int, sender_id: int) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            INSERT OR REPLACE INTO qmap(owner_id, owner_msg_id, sender_id, created_at)
            VALUES(?, ?, ?, ?)
            """,
            (owner_id, owner_msg_id, sender_id, int(time.time())),
        )
        await db.commit()


async def get_sender_by_owner_msg(owner_id: int, owner_msg_id: int) -> Optional[int]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT sender_id FROM qmap WHERE owner_id = ? AND owner_msg_id = ?",
            (owner_id, owner_msg_id),
        )
        row = await cur.fetchone()
    return int(row[0]) if row else None


async def is_blocked(owner_id: int, sender_id: int) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT 1 FROM blocked WHERE owner_id = ? AND sender_id = ?",
            (owner_id, sender_id),
        )
        row = await cur.fetchone()
    return row is not None


async def block_sender(owner_id: int, sender_id: int) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR REPLACE INTO blocked(owner_id, sender_id, created_at) VALUES(?, ?, ?)",
            (owner_id, sender_id, int(time.time())),
        )
        await db.commit()


async def inc_stat(user_id: int, field: str) -> None:
    # field: received_count or sent_count
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            INSERT INTO stats(user_id, received_count, sent_count)
            VALUES(?, 0, 0)
            ON CONFLICT(user_id) DO NOTHING
            """,
            (user_id,),
        )
        await db.execute(
            f"UPDATE stats SET {field} = {field} + 1 WHERE user_id = ?",
            (user_id,),
        )
        await db.commit()


async def get_stats(user_id: int) -> Tuple[int, int]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT received_count, sent_count FROM stats WHERE user_id = ?",
            (user_id,),
        )
        row = await cur.fetchone()
    if not row:
        return (0, 0)
    return int(row[0]), int(row[1])


async def check_rate_limit(sender_id: int) -> Tuple[bool, str]:
    """
    Returns (ok, message_if_not_ok)
    """
    now = int(time.time())
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT last_sent_at, window_start, window_count FROM sender_limits WHERE sender_id = ?",
            (sender_id,),
        )
        row = await cur.fetchone()

        if row is None:
            await db.execute(
                "INSERT INTO sender_limits(sender_id, last_sent_at, window_start, window_count) VALUES(?, ?, ?, ?)",
                (sender_id, 0, now, 0),
            )
            await db.commit()
            return True, ""

        last_sent_at, window_start, window_count = map(int, row)

        # cooldown
        if now - last_sent_at < COOLDOWN_SECONDS:
            wait = COOLDOWN_SECONDS - (now - last_sent_at)
            return False, f"⏳ Please wait {wait}s and send again."

        # per-minute window
        if now - window_start >= 60:
            window_start = now
            window_count = 0

        if window_count >= MAX_PER_MINUTE:
            return False, "🚫 Too many messages. Please wait 1 minute and try again."

        # update
        window_count += 1
        await db.execute(
            """
            UPDATE sender_limits
            SET last_sent_at = ?, window_start = ?, window_count = ?
            WHERE sender_id = ?
            """,
            (now, window_start, window_count, sender_id),
        )
        await db.commit()

    return True, ""


# --------- UX helpers ---------

def anon_code(sender_id: int) -> str:
    # stable anonymous code for owner (doesn't reveal identity)
    digest = hashlib.sha256(str(sender_id).encode()).hexdigest()
    return digest[:6].upper()  # e.g. "A1B2C3"


async def my_link(bot: Bot, user_id: int) -> str:
    me = await bot.get_me()
    return f"https://t.me/{me.username}?start={user_id}"


def owner_question_keyboard(owner_id: int, owner_msg_id: int) -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    kb.button(text="✅ How to answer", callback_data=f"how:{owner_msg_id}")
    kb.button(text="⛔ Block sender", callback_data=f"block:{owner_msg_id}")
    kb.button(text="🚩 Report", callback_data=f"report:{owner_msg_id}")
    kb.adjust(2, 1)
    return kb.as_markup()


SENDER_HELP = (
    "✍️ Send a question (text or media).\n"
    "Use /cancel to stop.\n\n"
    "⚠️ Don’t share passwords, codes, or personal banking info."
)

OWNER_HELP = (
    "To answer a question:\n"
    "↩️ Reply to the *question message* in this chat.\n\n"
    "You can also use the buttons under a question to Block / Report."
)


# --------- Main ---------

async def main() -> None:
    logging.basicConfig(level=logging.INFO)

    if not TOKEN or ":" not in TOKEN:
        raise RuntimeError("TOKEN env var is missing/invalid. Set Render ENV: TOKEN=123:ABC...")

    bot = Bot(token=TOKEN)
    dp = Dispatcher()

    # ----- /start -----
    @dp.message(CommandStart())
    async def start(message: Message) -> None:
        await cleanup_old_qmap()

        owner_id = parse_start_payload(message.text or "")

        if owner_id is None:
            link = await my_link(bot, message.from_user.id)
            received, sent = await get_stats(message.from_user.id)

            await message.answer(
                "🤖 Anonymous Question Bot\n\n"
                f"🔗 Your link:\n{link}\n\n"
                f"📊 Stats: received {received} | sent {sent}\n\n"
                "Commands:\n"
                "/link - get link\n"
                "/stats - stats\n"
                "/help - help\n"
            )
            return

        # sender opened someone's link
        if owner_id == message.from_user.id:
            await message.answer("🙂 This is your own link. Use /link to copy it.")
            return

        if await is_blocked(owner_id, message.from_user.id):
            await message.answer("⛔ You are blocked by this user.")
            return

        await set_pending(message.from_user.id, owner_id)
        await message.answer("✅ OK! Now send your anonymous question.\n\n" + SENDER_HELP)

    # ----- Commands -----
    @dp.message(Command("help"))
    async def help_cmd(message: Message) -> None:
        await message.answer("👤 For sender:\n" + SENDER_HELP + "\n\n👑 For owner:\n" + OWNER_HELP)

    @dp.message(Command("link"))
    async def link_cmd(message: Message) -> None:
        link = await my_link(bot, message.from_user.id)
        await message.answer(f"🔗 Your anonymous link:\n{link}")

    @dp.message(Command("stats"))
    async def stats_cmd(message: Message) -> None:
        received, sent = await get_stats(message.from_user.id)
        await message.answer(f"📊 Your stats:\n• Received: {received}\n• Sent: {sent}")

    @dp.message(Command("cancel"))
    async def cancel_cmd(message: Message) -> None:
        await clear_pending(message.from_user.id)
        await message.answer("✅ Cancelled. You can open a link again to send a question.")

    # ----- Owner replies to question -----
    @dp.message(F.reply_to_message)
    async def owner_reply(message: Message) -> None:
        # Only forward answers if reply matches a known question message
        if not message.reply_to_message:
            return

        owner_id = message.from_user.id
        replied_id = message.reply_to_message.message_id

        sender_id = await get_sender_by_owner_msg(owner_id, replied_id)
        if sender_id is None:
            return

        if await is_blocked(owner_id, sender_id):
            await message.answer("⛔ This sender is blocked. Unblock is not implemented in this build.")
            return

        # Send back the owner's reply (text/media supported)
        try:
            if message.text:
                await bot.send_message(sender_id, f"💬 Answer:\n{message.text}")
            elif message.photo:
                await bot.send_photo(sender_id, message.photo[-1].file_id, caption="💬 Answer")
            elif message.video:
                await bot.send_video(sender_id, message.video.file_id, caption="💬 Answer")
            elif message.document:
                await bot.send_document(sender_id, message.document.file_id, caption="💬 Answer")
            elif message.voice:
                await bot.send_voice(sender_id, message.voice.file_id, caption="💬 Answer")
            else:
                await bot.send_message(sender_id, "💬 Answer received.")
            await message.answer("✅ Answer sent.")
        except Exception:
            await message.answer("⚠️ Could not deliver (user may have blocked the bot).")

    # ----- Sender sends question (text/media) -----
    @dp.message(
        F.text | F.photo | F.video | F.document | F.voice
    )
    async def sender_question(message: Message) -> None:
        owner_id = await pop_pending(message.from_user.id)
        if owner_id is None:
            return  # not in "question writing" mode

        if await is_blocked(owner_id, message.from_user.id):
            await message.answer("⛔ You are blocked by this user.")
            return

        ok, reason = await check_rate_limit(message.from_user.id)
        if not ok:
            await message.answer(reason)
            return

        code = anon_code(message.from_user.id)

        # Send to owner with inline buttons
        kb = owner_question_keyboard(owner_id, owner_msg_id=0)  # placeholder, replaced after sending

        # Compose and send actual content
        sent_msg: Optional[Message] = None
        header = f"📩 New anonymous question (ID: {code})\n\n"

        try:
            if message.text:
                sent_msg = await bot.send_message(
                    owner_id,
                    header + message.text + "\n\n↩️ Reply to answer.",
                )
            elif message.photo:
                caption = (message.caption or "").strip()
                sent_msg = await bot.send_photo(
                    owner_id,
                    message.photo[-1].file_id,
                    caption=header + (caption if caption else "(photo)") + "\n\n↩️ Reply to answer.",
                )
            elif message.video:
                caption = (message.caption or "").strip()
                sent_msg = await bot.send_video(
                    owner_id,
                    message.video.file_id,
                    caption=header + (caption if caption else "(video)") + "\n\n↩️ Reply to answer.",
                )
            elif message.document:
                caption = (message.caption or "").strip()
                sent_msg = await bot.send_document(
                    owner_id,
                    message.document.file_id,
                    caption=header + (caption if caption else "(document)") + "\n\n↩️ Reply to answer.",
                )
            elif message.voice:
                sent_msg = await bot.send_voice(
                    owner_id,
                    message.voice.file_id,
                    caption=header + "(voice)\n\n↩️ Reply to answer.",
                )
            else:
                sent_msg = await bot.send_message(owner_id, header + "(message)\n\n↩️ Reply to answer.")

        except Exception:
            await message.answer("⚠️ Could not deliver to the user (they may not have started the bot).")
            return

        # Now attach inline buttons by editing reply markup (needs message id)
        if sent_msg:
            await save_qmap(owner_id, sent_msg.message_id, message.from_user.id)
            kb2 = owner_question_keyboard(owner_id, sent_msg.message_id)
            try:
                await bot.edit_message_reply_markup(
                    chat_id=owner_id,
                    message_id=sent_msg.message_id,
                    reply_markup=kb2,
                )
            except Exception:
                pass

        await inc_stat(owner_id, "received_count")
        await inc_stat(message.from_user.id, "sent_count")
        await message.answer("✅ Sent anonymously!")

    # ----- Inline button handlers -----
    @dp.callback_query(F.data.startswith("how:"))
    async def cb_how(call: CallbackQuery) -> None:
        await call.answer()
        await call.message.reply("✅ To answer: just *Reply* to the question message and send your answer.", parse_mode="Markdown")

    @dp.callback_query(F.data.startswith("block:"))
    async def cb_block(call: CallbackQuery) -> None:
        await call.answer()
        owner_id = call.from_user.id
        owner_msg_id = int(call.data.split(":", 1)[1])

        sender_id = await get_sender_by_owner_msg(owner_id, owner_msg_id)
        if sender_id is None:
            await call.message.reply("⚠️ Can't find sender mapping for this question.")
            return

        await block_sender(owner_id, sender_id)
        await call.message.reply("⛔ Sender blocked. They can’t send you more questions.")
        # Optional: notify sender
        try:
            await bot.send_message(sender_id, "⛔ You have been blocked by this user.")
        except Exception:
            pass

    @dp.callback_query(F.data.startswith("report:"))
    async def cb_report(call: CallbackQuery) -> None:
        await call.answer("Reported ✅", show_alert=False)
        owner_id = call.from_user.id
        owner_msg_id = int(call.data.split(":", 1)[1])

        sender_id = await get_sender_by_owner_msg(owner_id, owner_msg_id)
        code = anon_code(sender_id) if sender_id else "UNKNOWN"

        # Notify admins
        if ADMIN_IDS:
            text = (
                "🚩 REPORT\n"
                f"Owner: {owner_id}\n"
                f"Question msg id: {owner_msg_id}\n"
                f"Sender anon ID: {code}\n"
            )
            for admin_id in ADMIN_IDS:
                try:
                    await bot.send_message(admin_id, text)
                except Exception:
                    pass

        await call.message.reply("🚩 Report sent to admins (if configured).")

    await init_db()
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
