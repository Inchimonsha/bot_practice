import json
import asyncio
import aio_pika
import logging

from src.config import connect_to_rabbitmq, rmq_conf

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


async def route_message(message: aio_pika.IncomingMessage):
    async with message.process():
        body = json.loads(message.body.decode())

        await service_exchange.publish(
            aio_pika.Message(
                body=json.dumps(body).encode()
            ),
            routing_key=rmq_conf['service_routing_key']
        )
        logger.info(f"route_message: {body}")


async def route_response(message: aio_pika.IncomingMessage):
    async with message.process():
        body = json.loads(message.body.decode())
        await gateway_exchange.publish(
            aio_pika.Message(
                body=json.dumps(body).encode()
            ),
            routing_key=f"{body.get('source', 'unknown')}"
        )
        logger.info(f"route_response: {body}")


async def main():
    global channel, service_exchange, gateway_exchange
    connection = await connect_to_rabbitmq()

    async with connection:
        channel = await connection.channel()

        gateway_exchange = await channel.declare_exchange(
            rmq_conf['exchange'],
            aio_pika.ExchangeType.TOPIC,
            durable=True
        )
        service_exchange = await channel.declare_exchange(
            rmq_conf['service_exchange'],
            aio_pika.ExchangeType.TOPIC,
            durable=True
        )
        response_exchange = await channel.declare_exchange(
            rmq_conf['response_exchange'],
            aio_pika.ExchangeType.TOPIC,
            durable=True
        )

        queue = await channel.declare_queue(rmq_conf['queue'], durable=True)

        for routing_key in rmq_conf['routing_keys']:
            await queue.bind(gateway_exchange, routing_key=routing_key)

        response_queue = await channel.declare_queue(rmq_conf['response_queue'], durable=True)
        await response_queue.bind(response_exchange, routing_key="#")

        await queue.consume(route_message, no_ack=False)
        await response_queue.consume(route_response, no_ack=False)

        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
