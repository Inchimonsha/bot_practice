import json
import asyncio
from aiogram import Dispatcher, types, F
import aio_pika
import logging

from src.config import bot, connect_to_rabbitmq, rmq_conf

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

dp = Dispatcher(bot=bot)


async def send_message_to_router(message_data):
    connection = await connect_to_rabbitmq()
    async with connection:
        channel = await connection.channel()
        exchange = await channel.declare_exchange(
            name=rmq_conf['exchange'],
            type=aio_pika.ExchangeType.TOPIC,
            durable=True
        )
        await exchange.publish(
            aio_pika.Message(
                body=json.dumps(message_data).encode()
            ),
            routing_key=rmq_conf['routing_key']
        )
    logger.info(f"send_message_to_router: {message_data}")


async def consume_responses():
    connection = await connect_to_rabbitmq()
    channel = await connection.channel()
    exchange = await channel.declare_exchange(
        name=rmq_conf['response_exchange'],
        type=aio_pika.ExchangeType.TOPIC,
        durable=True
    )
    queue = await channel.declare_queue(rmq_conf['response_queue'], durable=True)
    await queue.bind(exchange, routing_key=rmq_conf['response_routing_key'])

    async def on_response(message: aio_pika.IncomingMessage):
        async with message.process():
            body = json.loads(message.body.decode())
            user_id = body.get("user_id")
            text = body.get("text")
            await bot.send_message(chat_id=int(user_id), text=text)

    await queue.consume(on_response)
    await asyncio.Future()


@dp.message(F.text & ~F.text.startswith("/"))
async def message_handler(message: types.Message):
    message_data = {
        "user_id": message.from_user.id,
        "text": message.text,
        "source": "telegram"
    }
    await send_message_to_router(message_data)


async def main():
    bot_task = asyncio.create_task(dp.start_polling(bot))
    consume_task = asyncio.create_task(consume_responses())
    await asyncio.gather(consume_task, bot_task)


if __name__ == "__main__":
    asyncio.run(main())
