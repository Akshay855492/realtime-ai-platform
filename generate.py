import json
import random
import uuid
from datetime import datetime, timezone

# Make 20 fake orders and save them, one per line.
with open("orders.jsonl", "w") as file:
    for _ in range(20):
        order = {
            "order_id": str(uuid.uuid4()),
            "customer_id": random.randint(1, 5),
            "amount": round(random.uniform(100, 5000), 2),
            "status": "CREATED",
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        file.write(json.dumps(order) + "\n")

print("Saved 20 orders to orders.jsonl")
