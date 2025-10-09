# project-compass-tracking-api
Backend for an international shipment tracking system using FastAPI, MongoDB, and Kafka.
# Project Compass - International Shipment Tracking API

**Project Compass** is a complete backend platform built for GlobalConnect Logistics, a fictional freight-forwarding company. It is designed to provide real-time visibility into complex international shipments by automating the tracking of key milestones.

This system is an event-driven, asynchronous application using Python, FastAPI, MongoDB, and Apache Kafka. It demonstrates key microservice principles including maintaining a "Digital Thread" for data, ensuring stateful awareness, and orchestrating a business workflow through events.

## Core Features & Workflow

The platform automates the four critical stages of an international shipment's journey:

1.  **Stage 1: Shipment In-Transit from Origin**
    *   The workflow is initiated by a `POST` request to the `/shipments` endpoint.
    *   The system generates a unique `shipment_id` and a `master_tracking_number`.
    *   The initial status is set to `IN_TRANSIT_TO_PORT` and saved to the MongoDB database.
    *   A Kafka event is produced to the `globalconnect.shipments.created` topic to kickstart the automated tracking process.

2.  **Stage 2: Arrived at Destination Port**
    *   A background Kafka consumer listens for messages on the `created` topic.
    *   Upon receiving an event, it automatically calls the `POST /shipments/{shipment_id}/arrive-at-port` endpoint.
    *   The shipment's status is updated to `AWAITING_CUSTOMS`, and the arrival date is logged.
    *   A new Kafka event is produced to the `globalconnect.shipments.arrived_at_port` topic.

3.  **Stage 3: Customs Clearance Completed**
    *   A second Kafka consumer listens for messages on the `arrived_at_port` topic.
    *   It automatically calls the `POST /shipments/{shipment_id}/clear-customs` endpoint.
    *   The status is updated to `CLEARED_CUSTOMS`, and the clearance date is logged.
    *   Another Kafka event is produced to the `globalconnect.shipments.cleared_customs` topic.

4.  **Stage 4: Delivered to Final Destination**
    *   A third Kafka consumer listens for `cleared_customs` messages.
    *   It automatically calls the final `POST /shipments/{shipment_id}/deliver` endpoint.
    *   The shipment's status is updated to `DELIVERED`, and the delivery date is logged, completing the journey.
    *   A final event is produced to the `globalconnect.shipments.delivered` topic, which other systems could subscribe to.

## Technical Architecture & Design

### Technologies Used
*   **Backend Framework:** FastAPI (Python)
*   **Database:** MongoDB
*   **Message Broker:** Apache Kafka
*   **Containerization:** Docker & Docker Compose
*   **Key Python Libraries:** `uvicorn`, `motor`, `kafka-python`, `requests`

### Core Architectural Principles
*   **The Digital Thread:** A single, evolving document in the `shipments` collection in MongoDB serves as the single source of truth for every shipment's journey.
*   **Traceability and Unique Identification:** Every shipment is assigned a unique, system-generated `shipment_id` which is used for all tracking and API interactions.
*   **Real-Time Stateful Awareness:** The platform operates as a state machine. Each API endpoint validates the current status of the shipment before applying an update, preventing actions from occurring out of order.
*   **Event-Driven Orchestration:** The stages are asynchronously chained together using Kafka topics. This decouples the processing of each stage, making the system resilient and scalable.

## How to Set Up and Run the Project

### Prerequisites
*   Docker Desktop installed and running.
*   Python 3.10+ installed.

### Step-by-Step Instructions
1.  **Clone the Repository:**
    ```bash
    git clone <your-github-repo-url>
    cd project_compass
    ```
2.  **Set up the Python Virtual Environment:**
    ```bash
    # Create the virtual environment
    python -m venv venv
    
    # Activate the environment (on Windows PowerShell)
    .\venv\Scripts\Activate.ps1
    ```
3.  **Install Dependencies:**
    *Create a `requirements.txt` file by running `pip freeze > requirements.txt` in your activated environment. Then, future users can just run:*
    ```bash
    pip install -r requirements.txt
    ```
4.  **Start the Backend Infrastructure:**
    *   This single command will start MongoDB, Kafka, and Zookeeper containers in the background.
    ```bash
    docker-compose up -d
    ```
5.  **Run the FastAPI Application:**
    *   Ensure your virtual environment is still active.
    ```bash
    uvicorn app.main:app --reload
    ```
    *   The server will be running at `http://127.0.0.1:8000`. You will see log messages confirming that the Kafka consumers have started.

## How to Test the Automated Workflow

1.  **Access the API Documentation:**
    *   Open your web browser and navigate to the interactive Swagger UI at **`http://127.0.0.1:8000/docs`**.

2.  **Trigger the Workflow:**
    *   Expand the `POST /shipments` endpoint.
    *   Click "Try it out" and provide a JSON body with new shipment details.
        ```json
        {
          "client_id": "CLIENT-ABC-123",
          "origin_factory_address": "123 Manufacturing Lane, Tokyo, Japan",
          "destination_port": "Port of San Francisco, USA",
          "final_destination_address": "456 Warehouse Way, Reno, NV, USA"
        }
        ```
    *   Click "Execute". You will receive an immediate `201 Created` response containing the new `shipment_id`.

3.  **Observe the Automation:**
    *   Switch to the terminal where your `uvicorn` server is running.
    *   You will see a rapid sequence of log messages from the **PRODUCER**s and **CONSUMER**s as the shipment automatically progresses through every stage in just a few seconds.

4.  **Verify the Final Result:**
    *   Use a tool like MongoDB Compass to connect to your database at `mongodb://localhost:27017`.
    *   Navigate to the `globalconnect` database and the `shipments` collection.
    *   Find the document corresponding to the `shipment_id` you created.
    *   Observe that the final **`status` is `"DELIVERED"`** and all the timestamp fields (`port_arrival_date`, `customs_clearance_date`, etc.) are correctly populated.
    *   Alternatively, use the `GET /shipments/{shipment_id}` endpoint in the Swagger UI to fetch the final document.
