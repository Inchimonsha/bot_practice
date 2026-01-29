import os
from dotenv import load_dotenv
from aiogram import Bot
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

bot = Bot(token=os.getenv("TELEGRAM_API_TOKEN"))

rmq_conf = {
    "exchange": "gateway.exchange",
    "routing_key": "telegram.message",
    "queue": "telegram.queue",
    "response_routing_key": "telegram.response",
    "response_exchange": "response.exchange",
    "response_queue": "telegram.response.queue"
}


async def connect_to_rabbitmq():
    return await aio_pika.connect_robust(RABBITMQ_URL)
