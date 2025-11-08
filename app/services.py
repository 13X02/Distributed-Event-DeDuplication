import asyncio
import json
import uuid
import redis.asyncio as redis
from sqlalchemy.orm import Session
from .config import settings
from .database import SessionLocal
from .deduplicator import EventDeduplicator
from .event_processor import EventProcessor
from .models import ProcessedEvent, Base
from .database import engine

async def worker_task():
    """The main task for an event processing worker."""
    worker_id = f"worker-{uuid.uuid4().hex[:6]}"
    print(f"Starting {worker_id}...")
    
    db: Session = SessionLocal()
    redis_client = redis.from_url(f"redis://{settings.REDIS_HOST}:{settings.REDIS_PORT}")
    deduplicator = EventDeduplicator(redis_client, worker_id)
    processor = EventProcessor(db, deduplicator)
    
    pubsub = redis_client.pubsub()
    await pubsub.subscribe(settings.EVENT_CHANNEL)
    
    try:
        while True:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message and message.get("type") == "message":
                try:
                    event_data = json.loads(message['data'])
                    await processor.process_event(event_data)
                except (json.JSONDecodeError, TypeError) as e:
                    print(f"[{worker_id}] Could not decode message: {message['data']}. Error: {e}")
            await asyncio.sleep(0.01)
    except asyncio.CancelledError:
        print(f"Shutting down {worker_id}...")
    finally:
        await pubsub.close()
        await redis_client.close()
        db.close()
        print(f"{worker_id} shut down.")

def init_db():
    """Initializes the database and creates tables."""
    print("Initializing database...")
    Base.metadata.create_all(bind=engine)
    print("Database initialized.")

async def run_workers(num_workers: int):
    """Starts and manages multiple worker tasks."""
    print(f"Starting {num_workers} workers...")
    tasks = [asyncio.create_task(worker_task()) for _ in range(num_workers)]
    await asyncio.gather(*tasks)