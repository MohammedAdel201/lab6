import httpx
import uuid
from datetime import date, timedelta

BASE_URL = "http://127.0.0.1:8001"

run_id = uuid.uuid4().hex[:8]
success = 0

with httpx.Client(timeout=30) as client:
    for i in range(1, 31):

        exam_id = f"LAB6-{run_id}-{i}"

        exam = {
            "exam_id": exam_id,
            "course_code": f"BSWE{i:03}",
            "day": str(date.today() + timedelta(days=i)),
            "start_hour": 10,
            "end_hour": 12,
            "students": 10
        }

        response = client.post(
            f"{BASE_URL}/exams",
            json=exam,
            headers={"Idempotency-Key": exam_id}
        )

        print(f"Exam {i}: {response.status_code}")

        if response.status_code == 201:
            success += 1
        else:
            print(response.text)

        if i == 15:
            input("Stop worker-1, then press Enter...")

print(f"Successfully scheduled: {success}/30")