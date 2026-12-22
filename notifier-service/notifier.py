
import asyncio
import json
import random
import os
import sqlite3
import logging
import aio_pika

from pathlib import Path
from datetime import date

# Configuration
WORKER = os.getenv("WORKER_NAME", "worker-1")
FAILURE_RATE = float(os.getenv("FAILURE_RATE", "0.30"))
MAX_ATTEMPTS = 3

RABBITMQ_URL = os.getenv(
    "RABBITMQ_URL",
    "amqp://guest:guest@localhost/"
)

BASE_DIR = Path(__file__).parent
OUTBOX_FILE = BASE_DIR / "outbox.txt"
DB_FILE = BASE_DIR / "notifier.db"

# Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(
            BASE_DIR / f"{WORKER}.log",
            encoding="utf-8"
        )
    ]
)

logger = logging.getLogger("notifier")


# Initialize database
def init_db():
    with sqlite3.connect(DB_FILE, timeout=30) as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS emails (
                message_id TEXT PRIMARY KEY,
                worker TEXT NOT NULL,
                exam_id TEXT NOT NULL,
                course_code TEXT NOT NULL
            )
        """)

        db.execute("""
            CREATE TABLE IF NOT EXISTS attempts (
                message_id TEXT PRIMARY KEY,
                count INTEGER NOT NULL
            )
        """)


# Generate outbox without duplicate emails
def export_outbox():
    with sqlite3.connect(DB_FILE, timeout=30) as db:
        db.execute("BEGIN IMMEDIATE")

        rows = db.execute("""
            SELECT worker, message_id,
                   exam_id, course_code
            FROM emails
            ORDER BY rowid
        """).fetchall()

        temp_file = OUTBOX_FILE.with_suffix(".tmp")

        with temp_file.open(
            "w", encoding="utf-8"
        ) as file:
            for worker, mid, exam_id, course in rows:
                file.write(
                    f"{worker} | {mid} | {exam_id} | "
                    f"Email sent to students of {course}\n"
                )

            file.flush()
            os.fsync(file.fileno())

        temp_file.replace(OUTBOX_FILE)


# Check whether message was handled
def already_processed(message_id):
    with sqlite3.connect(DB_FILE, timeout=30) as db:
        row = db.execute(
            "SELECT 1 FROM emails WHERE message_id = ?",
            (message_id,)
        ).fetchone()

        return row is not None


# Save email safely
def save_email(message_id, exam):
    with sqlite3.connect(DB_FILE, timeout=30) as db:
        result = db.execute(
            """
            INSERT OR IGNORE INTO emails
            VALUES (?, ?, ?, ?)
            """,
            (
                message_id,
                WORKER,
                exam["exam_id"],
                exam["course_code"]
            )
        )

        inserted = result.rowcount == 1

    export_outbox()
    return inserted


# Get previous failed attempts
def get_attempts(message_id):
    with sqlite3.connect(DB_FILE, timeout=30) as db:
        row = db.execute(
            "SELECT count FROM attempts WHERE message_id = ?",
            (message_id,)
        ).fetchone()

        return row[0] if row else 0


# Save failed attempt
def add_failure(message_id):
    with sqlite3.connect(DB_FILE, timeout=30) as db:
        db.execute("BEGIN IMMEDIATE")

        db.execute("""
            INSERT INTO attempts VALUES (?, 1)
            ON CONFLICT(message_id)
            DO UPDATE SET count = count + 1
        """, (message_id,))

        row = db.execute(
            "SELECT count FROM attempts WHERE message_id = ?",
            (message_id,)
        ).fetchone()

        return row[0]


# Validate incoming message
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


# Main consumer
async def main():
    init_db()
    export_outbox()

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
            "notifier_dlq",
            durable=True
        )

        queue = await channel.declare_queue(
            "notifier_queue",
            durable=True
        )

        await queue.bind(
            exchange,
            routing_key="exam.scheduled"
        )

        logger.info(
            "%s is waiting for exams", WORKER
        )

        # Send failed message to DLQ
        async def send_to_dlq(message, reason):
            await channel.default_exchange.publish(
                aio_pika.Message(
                    body=message.body,
                    message_id=message.message_id,
                    content_type="application/json",
                    headers={
                        "reason": reason,
                        "worker": WORKER
                    },
                    delivery_mode=(
                        aio_pika.DeliveryMode.PERSISTENT
                    )
                ),
                routing_key="notifier_dlq",
                mandatory=True
            )

            logger.error(
                "%s | DLQ | %s | %s",
                WORKER,
                message.message_id,
                reason
            )

        # Process incoming message
        async def process(message):
            async with message.process(requeue=True):
                mid = message.message_id

                # Reject malformed messages
                try:
                    exam = validate_message(message)

                except (ValueError, TypeError, KeyError):
                    await send_to_dlq(
                        message,
                        "Malformed message"
                    )
                    return

                # Prevent duplicate emails
                if already_processed(mid):
                    export_outbox()

                    logger.info(
                        "%s | Duplicate skipped | %s",
                        WORKER, mid
                    )
                    return

                failures = get_attempts(mid)

                # Retry temporary failures
                while failures < MAX_ATTEMPTS:
                    try:
                        # Simulate processing time
                        await asyncio.sleep(0.5)

                        # Simulate 30% failure
                        if random.random() < FAILURE_RATE:
                            raise RuntimeError(
                                "Temporary failure"
                            )

                        inserted = save_email(mid, exam)

                        if inserted:
                            logger.info(
                                "%s | Email sent | %s | %s",
                                WORKER,
                                exam["exam_id"],
                                mid
                            )
                        else:
                            logger.info(
                                "%s | Duplicate skipped | %s",
                                WORKER, mid
                            )

                        return

                    except (
                        RuntimeError,
                        OSError,
                        sqlite3.Error
                    ) as error:

                        # Recover if email was already saved
                        if already_processed(mid):
                            export_outbox()
                            return

                        failures = add_failure(mid)

                        logger.warning(
                            "%s | Failed attempt %s | %s | %s",
                            WORKER,
                            failures,
                            mid,
                            error
                        )

                        if failures < MAX_ATTEMPTS:
                            delay = 2 ** (failures - 1)

                            logger.info(
                                "%s | Retry in %s seconds | %s",
                                WORKER,
                                delay,
                                mid
                            )

                            await asyncio.sleep(delay)

                # Three failed attempts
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
        logger.info("%s stopped", WORKER)
