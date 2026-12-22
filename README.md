# Lab 6 – Exam Events

## Description

I used RabbitMQ to send exam events to two notifier workers and a timetable service. I added retries, DLQ and duplicate detection.

## How to Run

Install libraries:

```powershell
pip install fastapi uvicorn httpx aio-pika
```

Start RabbitMQ and run each service in a separate terminal.

Room Booking:

```powershell
cd room-booking-service
python -m uvicorn main:app --port 8000
```

Exam Scheduler:

```powershell
cd exam-scheduler-service
python -m uvicorn main:app --port 8001
```

Worker 1:

```powershell
$env:WORKER_NAME="worker-1"
python notifier-service/notifier.py
```

Worker 2:

```powershell
$env:WORKER_NAME="worker-2"
python notifier-service/notifier.py
```

Timetable:

```powershell
python timetable-service/timetable.py
```

Create a room:

```powershell
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8000/rooms" -ContentType "application/json" -Body '{"room_id":"LAB6-R1","building":"Main Building","capacity":30}'
```

Run the test:

```powershell
python test_lab6.py
```

Stop Worker 1 after exam 15 and continue.

## Results

- Total exams: 30
- Duplicate exams: 0
- Worker 1 emails: 12
- Worker 2 emails: 17
- Retries: 12
- Messages sent to DLQ: 1 (from logs)

## Retry Log

```text
Failed attempt 2 | Temporary failure
Retry in 2 seconds
Failed attempt 3 | Temporary failure
DLQ | Three failed attempts
```

Message ID: `e44c5fe9-509b-4d38-9cc5-ad9098854fa7`

## Check DLQ

```powershell
python check_dlq.py
```

## Conclusion

I learned how to use RabbitMQ, consumers, retries and DLQ. All 30 exams were saved without duplicates.