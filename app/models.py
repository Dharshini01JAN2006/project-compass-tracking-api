from pydantic import BaseModel, Field
from datetime import datetime

class NewShipmentRequest(BaseModel):
    client_id: str
    origin_factory_address: str
    destination_port: str
    final_destination_address: str

class ShipmentDocument(BaseModel):
    shipment_id: str = Field(alias="_id")
    master_tracking_number: str
    client_id: str
    status: str
    origin_factory_address: str
    destination_port: str
    final_destination_address: str
    creation_date: datetime = Field(default_factory=datetime.utcnow)
    last_updated: datetime = Field(default_factory=datetime.utcnow)

    model_config = {
        "populate_by_name": True,
        "json_schema_extra": {
            "example": {
                "_id": "SHIP-202510-ABC12345",
                "master_tracking_number": "GCL-XYZ987",
                "client_id": "CLIENT-456",
                "status": "IN_TRANSIT_TO_PORT",
            }
        }
    }