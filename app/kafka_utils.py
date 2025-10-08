# app/kafka_utils.py
import json
from kafka import KafkaProducer, KafkaConsumer
from .config import KAFKA_BOOTSTRAP_SERVERS

def create_kafka_producer():
    """
    Creates and returns a Kafka Producer instance.
    """
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

def create_kafka_consumer(topic_id, group_id="compass-workers"):
    """
    Creates and returns a Kafka Consumer for a given topic.
    """
    return KafkaConsumer(
        topic_id,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='earliest',
        group_id=group_id,
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )