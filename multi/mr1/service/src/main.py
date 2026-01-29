import json
import asyncio
import aio_pika
import logging

from src.config import connect_to_rabbitmq, rmq_conf

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


async def process_message(message: aio_pika.IncomingMessage):
    async with message.process():
        body = json.loads(message.body.decode())

        id = body.get("user_id")
        text = body.get("text", "")
        source = body.get("source", "unknown")

        response = {
            "user_id": id,
            "text": f"Что ты хотел этим сказать? {text}",
            "source": source
        }

        connection = await connect_to_rabbitmq()
        async with connection:
            channel = await connection.channel()
            response_exchange = await channel.declare_exchange(
                name=rmq_conf['response_exchange'],
                type=aio_pika.ExchangeType.TOPIC,
                durable=True
            )
            await response_exchange.publish(
                aio_pika.Message(
                    body=json.dumps(response).encode()
                ),
                routing_key=f"{source}.response"
            )
        logger.info(f"process_message: {response}")


async def main():
    connection = await connect_to_rabbitmq()
    async with connection:
        channel = await connection.channel()

        await channel.declare_exchange(
            rmq_conf['exchange'],
            aio_pika.ExchangeType.TOPIC,
            durable=True
        )

        queue = await channel.declare_queue(rmq_conf['queue'], durable=True)
        await queue.bind(rmq_conf['exchange'], routing_key=rmq_conf['routing_key'])
        await queue.consume(process_message)

        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
