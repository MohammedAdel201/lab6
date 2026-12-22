
import asyncio
import json
import os
import logging
import aio_pika

from pathlib import Path
from datetime import date

# Configuration
RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    "amqp://guest:guest@localhost/"
)

MAX_ATTEMPTS = 3

BASE_DIR = Path(__file__).parent
TIMETABLE_FILE = BASE_DIR / "timetable.json"
ATTEMPTS_FILE = BASE_DIR / "attempts.json"

# Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(
            BASE_DIR / "timetable.log",
            encoding="utf-8"
        )
    ]
)

logger = logging.getLogger("timetable")


# Read JSON file
def load_json(path):
    if not path.exists():
        return {}

    with path.open("r", encoding="utf-8") as file:
        return json.load(file)


# Save JSON safely
def save_json(path, data):
    temp_file = path.with_suffix(".tmp")

    with temp_file.open(
        "w", encoding="utf-8"
    ) as file:
        json.dump(data, file, indent=2)
        file.flush()
        os.fsync(file.fileno())

    temp_file.replace(path)


# Validate message
def validate_message(message):
    if not message.message_id:
        raise ValueError("Missing message_id")

    exam = json.loads(message.body)

    if not isinstance(exam, dict):
        raise ValueError("Invalid exam data")

    for field in ("exam_id", "course_code", "day"):
        if not isinstance(exam.get(field), str):
            raise ValueError(f"Invalid field: {field}")

        if not exam[field].strip():
            raise ValueError(f"Empty field: {field}")

    date.fromisoformat(exam["day"])

    start = exam.get("start_hour")
    end = exam.get("end_hour")

    if type(start) is not int or type(end) is not int:
        raise ValueError("Invalid exam hours")

    if not 8 <= start < end <= 20:
        raise ValueError("Invalid exam time")

    return exam


# Check for duplicate message
def already_processed(message_id):
    timetable = load_json(TIMETABLE_FILE)

    for exams in timetable.values():
        for exam in exams:
            if exam.get("message_id") == message_id:
                return True

    return False


# Save exam without duplicates
def save_exam(message_id, exam):
    timetable = load_json(TIMETABLE_FILE)

    for exams in timetable.values():
        for existing in exams:
            if existing.get("message_id") == message_id:
                return False

    day = exam["day"]

    if day not in timetable:
        timetable[day] = []

    record = dict(exam)
    record["message_id"] = message_id

    timetable[day].append(record)

    save_json(TIMETABLE_FILE, timetable)

    return True


# Read previous failed attempts
def get_attempts(message_id):
    attempts = load_json(ATTEMPTS_FILE)
    return attempts.get(message_id, 0)


# Save failed attempt
def add_failure(message_id):
    attempts = load_json(ATTEMPTS_FILE)

    attempts[message_id] = (
        attempts.get(message_id, 0) + 1
    )

    save_json(ATTEMPTS_FILE, attempts)

    return attempts[message_id]


# Main consumer
async def main():
    connection = await aio_pika.connect_robust(
        RABBITMQ_URL
    )

    async with connection:
        channel = await connection.channel(
            publisher_confirms=True,
            on_return_raises=True
        )

        await channel.set_qos(prefetch_count=1)

        exchange = await channel.declare_exchange(
            "exam_events",
            aio_pika.ExchangeType.TOPIC,
            durable=True
        )

        await channel.declare_queue(
            "timetable_dlq",
            durable=True
        )

        queue = await channel.declare_queue(
            "timetable_queue",
            durable=True
        )

        await queue.bind(
            exchange,
            routing_key="exam.scheduled"
        )

        logger.info("Timetable is waiting for exams")

        # Send failed message to DLQ
        async def send_to_dlq(message, reason):
            await channel.default_exchange.publish(
                aio_pika.Message(
                    body=message.body,
                    message_id=message.message_id,
                    content_type="application/json",
                    headers={"reason": reason},
                    delivery_mode=(
                        aio_pika.DeliveryMode.PERSISTENT
                    )
                ),
                routing_key="timetable_dlq",
                mandatory=True
            )

            logger.error(
                "DLQ | %s | %s",
                message.message_id,
                reason
            )

        # Process incoming message
        async def process(message):
            async with message.process(requeue=True):
                mid = message.message_id

                try:
                    exam = validate_message(message)

                except (ValueError, TypeError, KeyError):
                    await send_to_dlq(
                        message,
                        "Malformed message"
                    )
                    return

                if already_processed(mid):
                    logger.info(
                        "Duplicate skipped | %s", mid
                    )
                    return

                failures = get_attempts(mid)

                while failures < MAX_ATTEMPTS:
                    try:
                        inserted = save_exam(mid, exam)

                        if inserted:
                            logger.info(
                                "Exam saved | %s | %s",
                                exam["exam_id"],
                                mid
                            )
                        else:
                            logger.info(
                                "Duplicate skipped | %s",
                                mid
                            )

                        return

                    except (OSError, ValueError) as error:
                        failures = add_failure(mid)

                        logger.warning(
                            "Failed attempt %s | %s | %s",
                            failures,
                            mid,
                            error
                        )

                        if failures < MAX_ATTEMPTS:
                            delay = 2 ** (failures - 1)

                            logger.info(
                                "Retry in %s seconds | %s",
                                delay,
                                mid
                            )

                            await asyncio.sleep(delay)

                await send_to_dlq(
                    message,
                    "Three failed attempts"
                )

        await queue.consume(process)
        await asyncio.Future()


if __name__ == "__main__":
    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        logger.info("Timetable stopped")
