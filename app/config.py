# app/config.py

# --- MongoDB Config ---
MONGODB_URI = "mongodb://localhost:27017"
DATABASE_NAME = "globalconnect"

# --- Kafka Config ---
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC_SHIPMENTS_CREATED = "globalconnect.shipments.created"
KAFKA_TOPIC_ARRIVED_AT_PORT = "globalconnect.shipments.arrived_at_port"
KAFKA_TOPIC_CLEARED_CUSTOMS = "globalconnect.shipments.cleared_customs"
KAFKA_TOPIC_DELIVERED = "globalconnect.shipments.delivered" # Final topic