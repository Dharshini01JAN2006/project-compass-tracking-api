# app/database.py
import motor.motor_asyncio
from .config import MONGODB_URI, DATABASE_NAME

client = motor.motor_asyncio.AsyncIOMotorClient(MONGODB_URI)
database = client[DATABASE_NAME]

def get_shipments_collection():
    return database.get_collection("shipments")