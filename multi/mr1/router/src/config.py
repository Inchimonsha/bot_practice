import os
from dotenv import load_dotenv
import aio_pika

load_dotenv()

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST")
RABBITMQ_AMQP_PORT = os.getenv("RABBITMQ_AMQP_PORT")
RABBITMQ_MANAGEMENT_PORT = os.getenv("RABBITMQ_MANAGEMENT_PORT")
RABBITMQ_DEFAULT_USER = os.getenv("RABBITMQ_DEFAULT_USER")
RABBITMQ_DEFAULT_PASS = os.getenv("RABBITMQ_DEFAULT_PASS")

RABBITMQ_URL = (
    f"amqp://{RABBITMQ_DEFAULT_USER}"
    f":{RABBITMQ_DEFAULT_PASS}"
    f"@{RABBITMQ_HOST}"
    f":{RABBITMQ_AMQP_PORT}"
)

rmq_conf = {
    "exchange": "gateway.exchange",
    "queue": "router.queue",
    "routing_keys": ["vk.message", "telegram.message"],
    "service_exchange": "service.exchange",
    "service_routing_key": "service.message",
    "response_exchange": "response.exchange",
    "response_queue": "router.response_queue"
}


async def connect_to_rabbitmq():
    return await aio_pika.connect_robust(RABBITMQ_URL)
