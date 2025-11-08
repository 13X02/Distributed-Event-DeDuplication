import json
import asyncio
import uuid
from sqlalchemy.orm import Session
from sqlalchemy.exc import IntegrityError
from .deduplicator import EventDeduplicator
from .models import ProcessedEvent
from .config import settings

class EventProcessor:
    def __init__(self, db_session: Session, deduplicator: EventDeduplicator):
        self.db = db_session
        self.deduplicator = deduplicator
        self.worker_id = deduplicator.worker_id

    async def process_event(self, event_data: dict):
        """Full processing pipeline for a single event."""
        event_hash = self.deduplicator.generate_hash(event_data)
        
        # 1. Attempt to claim the event
        is_claimed = await self.deduplicator.claim_event(event_hash)
        
        if not is_claimed:
            print(f"[{self.worker_id}] Duplicate event ignored: {event_hash[:10]}...")
            return

        print(f"[{self.worker_id}] Claimed event: {event_hash[:10]}...")
        
        try:
            # 2. Start heartbeat to keep the lock alive during processing
            self.deduplicator.start_heartbeat(event_hash)

            # 3. Simulate processing work
            await asyncio.sleep(2) 
            # 4. Persist to PostgreSQL in a transaction
            self._persist_event(event_hash, event_data)
            
            print(f"[{self.worker_id}] Successfully processed and persisted event {event_hash[:10]}")

        except IntegrityError:
            self.db.rollback()
            print(f"[{self.worker_id}] CRITICAL: DB prevented duplicate for claimed event {event_hash[:10]}. Race condition averted.")
        
        except Exception as e:
            # 5. Handle processing failures
            self.db.rollback()
            print(f"[{self.worker_id}] Error processing event {event_hash[:10]}: {e}")
            # Move to Dead Letter Queue
            await self.deduplicator.redis.lpush(
                settings.DEAD_LETTER_QUEUE, json.dumps(event_data)
            )
        finally:
            # 6. Always release the claim
            await self.deduplicator.release_claim(event_hash)

    def _persist_event(self, event_hash: str, event_data: dict):
        """Saves the event to the database."""
        processed_event = ProcessedEvent(
            event_hash=event_hash,
            payload=event_data,
            worker_id=self.worker_id
        )
        self.db.add(processed_event)
        self.db.commit()