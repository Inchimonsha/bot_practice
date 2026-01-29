import json
import asyncio
import threading
from vkbottle.bot import Bot, Message
from vkbottle import LoopWrapper
import aio_pika
import logging

from src.config import bot, connect_to_rabbitmq, rmq_conf

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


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


async def consume_responses():
    connection = await connect_to_rabbitmq()
    async with connection:
        channel = await connection.channel()
        exchange = await channel.declare_exchange(
            name=rmq_conf['response_exchange'],
            type=aio_pika.ExchangeType.TOPIC,
            durable=True
        )
        queue = await channel.declare_queue(rmq_conf['response_queue'])
        await queue.bind(exchange, routing_key=rmq_conf['response_routing_key'])

        async def on_response(message: aio_pika.IncomingMessage):
            async with message.process():
                body = json.loads(message.body.decode())
                peer_id = body.get("user_id")
                text = body.get("text")
                await bot.api.messages.send(peer_id=peer_id, message=text, random_id=0)

        await queue.consume(on_response)
        await asyncio.Future()


@bot.on.message()
async def message_handler(message: Message):
    if message.text and not message.text.startswith("/"):
        message_data = {
            "user_id": message.peer_id,
            "text": message.text,
            "source": "vk"
        }
        await send_message_to_router(message_data)


async def main():
    asyncio.create_task(consume_responses())


if __name__ == "__main__":
    bot.loop_wrapper.on_startup.append(main())
    print('Бот запущен!')
    bot.run_forever()
