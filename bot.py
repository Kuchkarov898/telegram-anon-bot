import asyncio
import logging
from typing import Optional

import aiosqlite
from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart
from aiogram.types import Message

DB_PATH = "questions.db"
TOKEN = "7759333575:AAE--SYx_48uJy2eXb8_T5Zh3t9T_yKnFr0"  # <-- put your token here


async def init_db() -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS pending (
                sender_id INTEGER PRIMARY KEY,
                owner_id  INTEGER NOT NULL
            )
            """
        )
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS qmap (
                owner_id         INTEGER NOT NULL,
                question_msg_id  INTEGER NOT NULL,
                sender_id        INTEGER NOT NULL,
                PRIMARY KEY (owner_id, question_msg_id)
            )
            """
        )
        await db.commit()


def parse_start_payload(text: str) -> Optional[int]:
    # "/start 123456789"
    parts = (text or "").split(maxsplit=1)
    if len(parts) < 2:
        return None
    payload = parts[1].strip()
    return int(payload) if payload.isdigit() else None


async def set_pending(sender_id: int, owner_id: int) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR REPLACE INTO pending(sender_id, owner_id) VALUES(?, ?)",
            (sender_id, owner_id),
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


async def save_map(owner_id: int, question_msg_id: int, sender_id: int) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR REPLACE INTO qmap(owner_id, question_msg_id, sender_id) VALUES(?, ?, ?)",
            (owner_id, question_msg_id, sender_id),
        )
        await db.commit()


async def get_sender(owner_id: int, question_msg_id: int) -> Optional[int]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT sender_id FROM qmap WHERE owner_id = ? AND question_msg_id = ?",
            (owner_id, question_msg_id),
        )
        row = await cur.fetchone()
    return int(row[0]) if row else None


async def main() -> None:
    logging.basicConfig(level=logging.INFO)

    bot = Bot(token=TOKEN)
    dp = Dispatcher()

    @dp.message(CommandStart())
    async def start(message: Message):
        owner_id = parse_start_payload(message.text or "")

        # Normal /start (owner opens bot)
        if owner_id is None:
            me = await bot.get_me()
            link = f"https://t.me/{me.username}?start={message.from_user.id}"
            await message.answer(
                "🤖 Anonymous Question Bot\n\n"
                "Here is your anonymous link:\n"
                f"{link}\n\n"
                "Send it to friends — they can send you anonymous questions."
            )
            return

        # If someone opens with payload
        if owner_id == message.from_user.id:
            await message.answer("This is your own link 🙂")
            return

        await set_pending(message.from_user.id, owner_id)
        await message.answer("Write your anonymous question 👇")

    # Owner replies to a received question
    @dp.message(F.reply_to_message, F.text)
    async def owner_reply(message: Message):
        owner_id = message.from_user.id
        replied_id = message.reply_to_message.message_id
        sender_id = await get_sender(owner_id, replied_id)
        if sender_id is None:
            return

        await bot.send_message(sender_id, f"💬 Answer:\n{message.text}")
        await message.answer("✅ Answer sent.")

    # Sender sends the anonymous question text
    @dp.message(F.text)
    async def sender_text(message: Message):
        owner_id = await pop_pending(message.from_user.id)
        if owner_id is None:
            await message.answer("To send a question, open the bot using someone’s anonymous link 🙂")
            return

        sent = await bot.send_message(
            owner_id,
            "📩 New anonymous question:\n"
            f"{message.text}\n\n"
            "Reply to this message to answer.",
        )
        await save_map(owner_id, sent.message_id, message.from_user.id)
        await message.answer("✅ Question sent anonymously!")

    await init_db()
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
