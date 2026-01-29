import os
import asyncio
from dotenv import load_dotenv
from aiogram import Bot, Dispatcher


load_dotenv()

bot = Bot(token=os.getenv("TELEGRAM_API_TOKEN"))


dp = Dispatcher(bot=bot)


async def run_bot():
    await dp.start_polling(bot)


async def main():
    bot_task = asyncio.create_task(run_bot())
    await asyncio.gather(bot_task)


if __name__ == "__main__":
    asyncio.run(main())
