# app/main.py
from fastapi import FastAPI, Depends, status, HTTPException
from pymongo.collection import Collection
from datetime import datetime
import uuid
import asyncio
import requests
from functools import partial

from app.models import NewShipmentRequest, ShipmentDocument
from app.database import get_shipments_collection
from app.kafka_utils import create_kafka_producer, create_kafka_consumer
from app.config import (
    KAFKA_TOPIC_SHIPMENTS_CREATED,
    KAFKA_TOPIC_ARRIVED_AT_PORT,
    KAFKA_TOPIC_CLEARED_CUSTOMS,
    KAFKA_TOPIC_DELIVERED,
)
from kafka import KafkaProducer

app = FastAPI(title="Project Compass - Shipment Tracking (Event-Driven)")


# === KAFKA CONSUMER LOGIC ===

def blocking_consumer_task(consumer, topic, endpoint_url_template):
    """This function runs in a background thread to listen for Kafka messages."""
    print(f"INFO: Consumer for topic '{topic}' started listening.")
    for message in consumer:
        try:
            message_data = message.value
            shipment_id = message_data.get("shipment_id")
            print(f"CONSUMER ({topic}): Received event for shipment '{shipment_id}'")
            
            # Format the URL with the specific shipment_id
            endpoint_url = f"http://localhost:8000{endpoint_url_template.format(shipment_id=shipment_id)}"
            
            # Call the next API endpoint in the chain
            response = requests.post(endpoint_url)
            response.raise_for_status() # Raise an exception for errors (like 4xx or 5xx)
            print(f"CONSUMER ({topic}): Successfully processed shipment '{shipment_id}'")
        except Exception as e:
            print(f"ERROR in consumer for topic {topic}: {e}")

async def run_consumer_in_background(topic, endpoint_template):
    """Sets up and runs the blocking consumer in a separate thread."""
    loop = asyncio.get_running_loop()
    consumer = create_kafka_consumer(topic)
    # Use functools.partial to pass arguments to the target function
    await loop.run_in_executor(None, partial(blocking_consumer_task, consumer, topic, endpoint_template))

# This code runs when the FastAPI application starts up
@app.on_event("startup")
async def startup_event():
    print("INFO: Launching Kafka consumers in background...")
    # Consumer for Stage 2: Listens for "created" shipments and calls the "arrive-at-port" API
    asyncio.create_task(run_consumer_in_background(KAFKA_TOPIC_SHIPMENTS_CREATED, "/shipments/{shipment_id}/arrive-at-port"))
    # Consumer for Stage 3: Listens for "arrived" shipments and calls the "clear-customs" API
    asyncio.create_task(run_consumer_in_background(KAFKA_TOPIC_ARRIVED_AT_PORT, "/shipments/{shipment_id}/clear-customs"))
    # Consumer for Stage 4: Listens for "cleared" shipments and calls the "deliver" API
    asyncio.create_task(run_consumer_in_background(KAFKA_TOPIC_CLEARED_CUSTOMS, "/shipments/{shipment_id}/deliver"))
    print("INFO: Consumer setup complete.")


# === API ENDPOINTS (NOW WITH KAFKA PRODUCERS) ===

@app.post("/shipments", status_code=status.HTTP_201_CREATED)
async def create_shipment(
    shipment_request: NewShipmentRequest,
    shipments_collection: Collection = Depends(get_shipments_collection),
    kafka_producer: KafkaProducer = Depends(create_kafka_producer) # Add Kafka producer
):
    # ... (code to generate IDs and create the document is the same)
    timestamp = datetime.utcnow().strftime('%Y%m')
    unique_id = str(uuid.uuid4().hex)[:8].upper()
    shipment_id = f"SHIP-{timestamp}-{unique_id}"
    master_tracking_number = f"GCL-{str(uuid.uuid4().hex).upper()}"
    shipment_document = ShipmentDocument(**shipment_request.model_dump(), _id=shipment_id, master_tracking_number=master_tracking_number, status="IN_TRANSIT_TO_PORT")
    await shipments_collection.insert_one(shipment_document.model_dump(by_alias=True))
    
    # --- KAFKA ---
    # Produce an event to the first topic to kickstart the automated chain
    kafka_producer.send(KAFKA_TOPIC_SHIPMENTS_CREATED, value={"shipment_id": shipment_id})
    kafka_producer.flush()
    print(f"PRODUCER: Sent event for new shipment '{shipment_id}' to topic '{KAFKA_TOPIC_SHIPMENTS_CREATED}'")
    
    return {"shipment_id": shipment_id, "master_tracking_number": master_tracking_number, "status": "IN_TRANSIT_TO_PORT"}

@app.post("/shipments/{shipment_id}/arrive-at-port", status_code=status.HTTP_200_OK)
async def arrive_at_port(
    shipment_id: str,
    shipments_collection: Collection = Depends(get_shipments_collection),
    kafka_producer: KafkaProducer = Depends(create_kafka_producer)
):
    result = await shipments_collection.find_one_and_update(
        {"_id": shipment_id, "status": "IN_TRANSIT_TO_PORT"},
        {"$set": {"status": "AWAITING_CUSTOMS", "port_arrival_date": datetime.utcnow(), "last_updated": datetime.utcnow()}}
    )
    if not result:
        raise HTTPException(status_code=404, detail=f"Shipment '{shipment_id}' not found or not in 'IN_TRANSIT_TO_PORT' state.")
    
    # --- KAFKA ---
    # Produce an event to the next topic
    kafka_producer.send(KAFKA_TOPIC_ARRIVED_AT_PORT, value={"shipment_id": shipment_id})
    kafka_producer.flush()
    print(f"PRODUCER: Sent event for arrival of shipment '{shipment_id}' to topic '{KAFKA_TOPIC_ARRIVED_AT_PORT}'")
    
    return {"shipment_id": shipment_id, "status": "AWAITING_CUSTOMS"}

@app.post("/shipments/{shipment_id}/clear-customs", status_code=status.HTTP_200_OK)
async def clear_customs(
    shipment_id: str,
    shipments_collection: Collection = Depends(get_shipments_collection),
    kafka_producer: KafkaProducer = Depends(create_kafka_producer)
):
    result = await shipments_collection.find_one_and_update(
        {"_id": shipment_id, "status": "AWAITING_CUSTOMS"},
        {"$set": {"status": "CLEARED_CUSTOMS", "customs_clearance_date": datetime.utcnow(), "last_updated": datetime.utcnow()}}
    )
    if not result:
        raise HTTPException(status_code=404, detail=f"Shipment '{shipment_id}' not found or not in 'AWAITING_CUSTOMS' state.")
    
    # --- KAFKA ---
    # Produce an event to the next topic
    kafka_producer.send(KAFKA_TOPIC_CLEARED_CUSTOMS, value={"shipment_id": shipment_id})
    kafka_producer.flush()
    print(f"PRODUCER: Sent event for customs clearance of '{shipment_id}' to topic '{KAFKA_TOPIC_CLEARED_CUSTOMS}'")
    
    return {"shipment_id": shipment_id, "status": "CLEARED_CUSTOMS"}

@app.post("/shipments/{shipment_id}/deliver", status_code=status.HTTP_200_OK)
async def deliver_shipment(
    shipment_id: str,
    shipments_collection: Collection = Depends(get_shipments_collection),
    kafka_producer: KafkaProducer = Depends(create_kafka_producer) # Even the last step can produce a final event
):
    result = await shipments_collection.find_one_and_update(
        {"_id": shipment_id, "status": "CLEARED_CUSTOMS"},
        {"$set": {"status": "DELIVERED", "delivery_date": datetime.utcnow(), "last_updated": datetime.utcnow()}}
    )
    if not result:
        raise HTTPException(status_code=404, detail=f"Shipment '{shipment_id}' not found or not in 'CLEARED_CUSTOMS' state.")
    
    # --- KAFKA ---
    # Produce a final "delivered" event. Another system could listen to this.
    kafka_producer.send(KAFKA_TOPIC_DELIVERED, value={"shipment_id": shipment_id})
    kafka_producer.flush()
    print(f"FINAL STAGE: Shipment '{shipment_id}' delivered. Sent final event to topic '{KAFKA_TOPIC_DELIVERED}'.")
    
    return {"shipment_id": shipment_id, "status": "DELIVERED"}