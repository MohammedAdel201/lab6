import os
import asyncio
import hashlib
import json
from pathlib import Path
from datetime import date as Date
import httpx
from messaging import publish_exam_event
from fastapi import FastAPI, HTTPException, Response, Header
from pydantic import BaseModel, Field
app = FastAPI(title="Exam Scheduler Service")
# Environment variables
ROOM_BOOKING_URL = os.getenv(
    "ROOM_BOOKING_URL",
    "http://127.0.0.1:8000"
).rstrip("/")
REQUEST_TIMEOUT = float(
    os.getenv("REQUEST_TIMEOUT", "2")
)
MAX_RETRIES = int(
    os.getenv("MAX_RETRIES", "3")
)
# Prevent simultaneous scheduling of the same exam
schedule_lock = asyncio.Lock()

# File used to save idempotency keys and their results
IDEMPOTENCY_FILE = Path(__file__).with_name(
    "idempotency_store.json"
)
# Load previously saved requests
def load_idempotency_store():

    if not IDEMPOTENCY_FILE.exists():
        return {}

    with IDEMPOTENCY_FILE.open(
        "r", encoding="utf-8"
    ) as file:
        return json.load(file)


# Save requests and results
def save_idempotency_store(store):

    temp_file = IDEMPOTENCY_FILE.with_suffix(".tmp")

    with temp_file.open(
        "w", encoding="utf-8"
    ) as file:
        json.dump(store, file, indent=2)

    temp_file.replace(IDEMPOTENCY_FILE)
    # Load saved idempotency requests
idempotency_store = load_idempotency_store()

class Exam(BaseModel):
    exam_id: str = Field(min_length=1)
    course_code: str = Field(min_length=1)
    day: Date
    start_hour: int = Field(ge=8, le=20)
    end_hour: int = Field(ge=8, le=20)
    students: int = Field(gt=0)
# Retry requests with exponential backoff
async def room_request(method, path, json_data=None):

    url = ROOM_BOOKING_URL + path

    async with httpx.AsyncClient() as client:

        for attempt in range(MAX_RETRIES + 1):

            try:
                result = await client.request(
                    method,
                    url,
                    json=json_data,
                    timeout=REQUEST_TIMEOUT
                )

            except httpx.RequestError:

                if attempt < MAX_RETRIES:
                    await asyncio.sleep(0.5 * (2 ** attempt))
                    continue

                raise HTTPException(
                    status_code=503,
                    detail="Room Booking Service is unavailable"
                )

            # Retry only server errors (5xx)
            if 500 <= result.status_code <= 599:

                if attempt < MAX_RETRIES:
                    await asyncio.sleep(0.5 * (2 ** attempt))
                    continue

                raise HTTPException(
                    status_code=503,
                    detail="Room Booking Service failed"
                )

            # 404 and 409 are never retried
            return result


# Show current configuration
@app.get("/config")
def get_config():

    return {
        "room_booking_url": ROOM_BOOKING_URL,
        "request_timeout": REQUEST_TIMEOUT,
        "max_retries": MAX_RETRIES,
        "retry_delays": [
            0.5 * (2 ** i)
            for i in range(MAX_RETRIES)
        ]
    }


# Schedule an exam
@app.post("/exams", status_code=201)
async def schedule_exam(exam: Exam,response: Response,idempotency_key:
                         str = Header(..., alias="Idempotency-Key")):
    if exam.end_hour <= exam.start_hour:
        raise HTTPException(
            status_code=422,
            detail="End hour must be after start hour"
        )

    request_body = json.dumps(
        exam.dict(),
        sort_keys=True,
        default=str
    )

    request_hash = hashlib.sha256(
        request_body.encode("utf-8")
    ).hexdigest()

    async with schedule_lock:
        saved_request = idempotency_store.get(idempotency_key)

        if saved_request is not None:

            if saved_request["request_hash"] != request_hash:
                raise HTTPException(
                    status_code=422,
                    detail="Idempotency-Key used with different data"
                )

            response.status_code = saved_request["status_code"]
            response.headers["Idempotency-Replayed"] = "true"

            return saved_request["response"]

        response.headers["Idempotency-Replayed"] = "false"
        # Stable booking ID for safe retries
        booking_id = "exam-" + hashlib.sha256(
            exam.exam_id.encode()
        ).hexdigest()[:24]

        # Get rooms
        rooms_response = await room_request(
            "GET", "/rooms"
        )

        if rooms_response.status_code != 200:
            raise HTTPException(
                status_code=503,
                detail="Could not retrieve rooms"
            )

        rooms = rooms_response.json()

        # Get existing bookings
        bookings_response = await room_request(
            "GET", "/bookings"
        )

        if bookings_response.status_code != 200:
            raise HTTPException(
                status_code=503,
                detail="Could not retrieve bookings"
            )

        bookings = bookings_response.json()

        # Check whether this exam was already booked
        existing = bookings.get(booking_id)

        if existing:

            same_exam = (
                existing["date"] == exam.day.isoformat()
                and existing["start_hour"] == exam.start_hour
                and existing["end_hour"] == exam.end_hour
                and existing["purpose"] == exam.course_code
            )

            if not same_exam:
                raise HTTPException(
                    status_code=409,
                    detail="Exam ID already used"
                )

            existing_room = next(
                (
                    room for room in rooms
                    if room["room_id"] == existing["room_id"]
                ),
                {"room_id": existing["room_id"]}
            )

            response.status_code = 200

            result = {
                "exam_id": exam.exam_id,
                "course_code": exam.course_code,
                "room": existing_room,
                "booking": existing,
                "already_booked": True
            }

            idempotency_store[idempotency_key] = {
                "request_hash": request_hash,
                "status_code": response.status_code,
                "response": result
            }

            save_idempotency_store(idempotency_store)

            return result

        # Find rooms with enough capacity and free time
        available_rooms = []

        for room in rooms:

            if room["capacity"] < exam.students:
                continue

            is_busy = False

            for booking in bookings.values():

                if (
                    booking["room_id"] == room["room_id"]
                    and booking["date"] == exam.day.isoformat()
                ):

                    if (
                        exam.start_hour < booking["end_hour"]
                        and booking["start_hour"] < exam.end_hour
                    ):
                        is_busy = True
                        break

            if not is_busy:
                available_rooms.append(room)

        # No suitable room
        if not available_rooms:
            raise HTTPException(
                status_code=409,
                detail="No free room with enough capacity"
            )

        # Select the smallest suitable room
        selected_room = min(
            available_rooms,
            key=lambda room: (
                room["capacity"],
                room["room_id"]
            )
        )

        # Create booking
        booking_data = {
            "room_id": selected_room["room_id"],
            "date": exam.day.isoformat(),
            "start_hour": exam.start_hour,
            "end_hour": exam.end_hour,
            "purpose": exam.course_code
        }

        booking_response = await room_request(
            "PUT",
            f"/bookings/{booking_id}",
            booking_data
        )

        if booking_response.status_code == 409:
            raise HTTPException(
                status_code=409,
                detail="Room is no longer available"
            )

        if booking_response.status_code == 404:
            raise HTTPException(
                status_code=409,
                detail="Selected room no longer exists"
            )

        if booking_response.status_code not in (200, 201):
            raise HTTPException(
                status_code=503,
                detail="Booking could not be completed"
            )

        result = {
            "exam_id": exam.exam_id,
            "course_code": exam.course_code,
            "room": selected_room,
            "booking": booking_response.json(),
            "already_booked": False
        }

        # Save the successful response
        idempotency_store[idempotency_key] = {
            "request_hash": request_hash,
            "status_code": response.status_code,
            "response": result
        }

        save_idempotency_store(idempotency_store)
        await publish_exam_event(exam.model_dump(mode="json"))

        return result