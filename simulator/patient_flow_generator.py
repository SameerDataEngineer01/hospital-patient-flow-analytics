import json
import random
import uuid
import time
from datetime import datetime, timedelta
from kafka import KafkaProducer

# ---- Config (TIP: store secrets in env vars, not code) ----
EVENTHUBS_NAMESPACE = ""
EVENT_HUB_NAME = ""
CONNECTION_STRING = ""

NUM_RECORDS = 5000        # <— generate exactly 5,000 messages
SLEEP_SECONDS = 0.0       # set to 1.0 if you still want a 1s delay between sends

producer = KafkaProducer(
    bootstrap_servers=[f"{EVENTHUBS_NAMESPACE}:9093"],
    security_protocol="SASL_SSL",
    sasl_mechanism="PLAIN",
    sasl_plain_username="$ConnectionString",
    sasl_plain_password=CONNECTION_STRING,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

departments = ["Emergency","Surgery","ICU","Pediatrics","Maternity","Oncology","Cardiology"]
genders = ["Male","Female"]

def ingest_dirty_data(record):
    if random.random() < 0.05:
        record["age"] = random.randint(101, 150)
    if random.random() < 0.05:
        record["admission_time"] = (datetime.utcnow() + timedelta(hours=random.randint(1, 72))).isoformat()
    return record

def generate_patient_event():
    admission_time = datetime.utcnow() - timedelta(hours=random.randint(0, 72))
    discharge_time = admission_time + timedelta(hours=random.randint(1, 72))
    event = {
        "patient_id": str(uuid.uuid4()),
        "gender": random.choice(genders),
        "age": random.randint(1, 100),
        "department": random.choice(departments),
        "admission_time": admission_time.isoformat(),
        "discharge_time": discharge_time.isoformat(),
        "bed_id": random.randint(1, 500),
        "hospital_id": random.randint(1, 7),
    }
    return ingest_dirty_data(event)

if __name__ == "__main__":
    for _ in range(NUM_RECORDS):
        event = generate_patient_event()
        producer.send(EVENT_HUB_NAME, event)
        print(f"Sent to Event Hub: {event}")
        if SLEEP_SECONDS:
            time.sleep(SLEEP_SECONDS)

    # Ensure all messages are delivered before exit
    producer.flush()
    producer.close()
    print(f"Done. Sent {NUM_RECORDS} records.")
