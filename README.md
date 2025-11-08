# Distributed Event Deduplication System

Built in Python using FastAPI, Redis, and PostgreSQL, all orchestrated with Docker.

## Architecture

The system uses a decoupled architecture to ensure resilience and scalability.


### Core Concepts

-   **Stateless Listeners**: WebSocket listeners are lightweight and simply forward events to a message queue. They can be scaled horizontally without limit.
-   **Redis for Speed**: Redis serves two critical roles:
    1.  **Message Queue**: A Pub/Sub channel decouples listeners from processors.
    2.  **Deduplication Store**: The atomic `SETNX` command is used to "claim" an event. This is the heart of the high-speed deduplication.
-   **Idempotent Workers**: Workers are designed to be idempotent. They perform the core logic:
    1.  **Claim**: Attempt to acquire a distributed lock on an event hash in Redis.
    2.  **Process**: If the claim is successful, perform the business logic.
    3.  **Persist**: Save the result to a persistent store (PostgreSQL).
-   **PostgreSQL for Integrity**: PostgreSQL acts as the system of record. A `UNIQUE` constraint on the event hash column provides a final, absolute guarantee against duplicates, protecting against rare race conditions.
-   **Robustness**:
    -   **Claim Heartbeat**: Workers that claim an event periodically "heartbeat" to extend the lock's TTL. If a worker crashes, the lock expires, and another worker can safely re-process the event.
    -   **Dead Letter Queue (DLQ)**: Events that fail processing repeatedly are moved to a DLQ in Redis for manual inspection, preventing them from blocking the main pipeline.

## Features

-   **Exactly-Once Processing**: A combination of Redis `SETNX` and a database `UNIQUE` constraint ensures events are never processed more than once.
-   **High Concurrency**: The system is designed to handle thousands of events from many concurrent clients.
-   **Scalability**: Both WebSocket listeners and Event Processing workers can be scaled independently by simply running more containers.
-   **Fault Tolerance**: The system is resilient to worker crashes thanks to lock TTLs and heartbeats.
-   **Dockerized**: The entire stack is containerized for easy setup, deployment, and testing.

## Getting Started

### Prerequisites

-   Docker
-   Docker Compose

### Running the System

1.  **Clone the repository:**
    ```bash
    git clone 
    cd distributed-deduplication-system
    ```

2.  **Build and start the services:**
    This command will start PostgreSQL, Redis, one WebSocket listener, and a container with 4 event processing workers.
    ```bash
    docker-compose up --build
    ```

    You will see logs from all the services, including the workers as they start up and listen for events.

### Running the Concurrent Test

To see the deduplication system in action, run the client simulator. This will bombard the WebSocket listener with hundreds of identical events from 20 concurrent simulated clients.

1.  **Open a new terminal.**

2.  **Run the client simulator:**
    ```bash
    python3 tests/client_simulator.py
    ```

3.  **Observe the Logs**:
    -   In the `docker-compose` logs, you will see one worker "claim" the event, while all other workers log it as a "duplicate" and ignore it.
    -   You will see the successful worker persist the event to the database.

4.  **Verify the Database**:
    You can connect to the PostgreSQL database to verify that the event was stored exactly once.
    ```bash
    # Find the container ID for postgres
    docker ps

    # Connect to psql inside the container
    docker exec -it <postgres_container_id> psql -U user -d events_db

    # Run the query
    SELECT event_hash, worker_id, processed_at FROM processed_events;
    ```
    You should see only one entry for the duplicated event.

### Scaling the System

-   **More Workers**: To increase processing throughput, scale the worker service:
    ```bash
    docker-compose up --build --scale worker=3
    ```
    This will start 3 separate worker containers, each running 4 internal worker tasks (for a total of 12 workers).

-   **More Listeners**: To handle more incoming connections, scale the listener service (you would typically have a load balancer like Nginx in front of them):
    ```bash
    docker-compose up --build --scale listener=3
    ```