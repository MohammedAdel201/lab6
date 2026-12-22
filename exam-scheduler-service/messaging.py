
import os
import json
import uuid
import asyncio
import logging
import aio_pika

RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    "amqp://guest:guest@localhost/"
)

logger = logging.getLogger("messaging")


async def send_event(exam_data, message_id):
    connection = await aio_pika.connect(
        RABBITMQ_URL,
        timeout=3
    )

    async with connection:
        channel = await connection.channel(
            publisher_confirms=True,
            on_return_raises=True
        )

        exchange = await channel.declare_exchange(
            "exam_events",
            aio_pika.ExchangeType.TOPIC,
            durable=True
        )

        # Prepare durable queues
        for queue_name in (
            "notifier_queue",
            "timetable_queue"
        ):
            queue = await channel.declare_queue(
                queue_name,
                durable=True
            )

            await queue.bind(
                exchange,
                routing_key="exam.scheduled"
            )

        # Prepare dead-letter queues
        for queue_name in (
            "notifier_dlq",
            "timetable_dlq"
        ):
            await channel.declare_queue(
                queue_name,
                durable=True
            )

        # Create persistent message
        message = aio_pika.Message(
            body=json.dumps(exam_data).encode("utf-8"),
            message_id=message_id,
            content_type="application/json",
            delivery_mode=(
                aio_pika.DeliveryMode.PERSISTENT
            )
        )

        # Publish exam event
        await exchange.publish(
            message,
            routing_key="exam.scheduled",
            mandatory=True
        )

        logger.info(
            "Event published | exam.scheduled | %s",
            message_id
        )


async def publish_exam_event(exam_data):
    message_id = str(uuid.uuid4())

    try:
        await asyncio.wait_for(
            send_event(exam_data, message_id),
            timeout=5
        )

    except Exception:
        logger.exception(
            "Failed to publish event | %s | %s",
            exam_data.get("exam_id"),
            message_id
        )
