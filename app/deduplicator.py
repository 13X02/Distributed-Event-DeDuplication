import hashlib
import json
import redis.asyncio as redis
import uuid
import asyncio
from .config import settings

class EventDeduplicator:
    def __init__(self, redis_client: redis.Redis, worker_id: str):
        self.redis = redis_client
        self.worker_id = worker_id
        self.heartbeat_tasks = {}

    @staticmethod
    def generate_hash(event_data: dict) -> str:
        """Generates a stable SHA-256 hash for an event payload."""
        canonical_event = json.dumps(event_data, sort_keys=True, separators=(',', ':'))
        return hashlib.sha256(canonical_event.encode('utf-8')).hexdigest()

    async def claim_event(self, event_hash: str) -> bool:
        """Atomically claims an event using SETNX. Returns True if claim is successful."""
        lock_key = f"lock:{event_hash}"
      
        return await self.redis.set(
            lock_key, 
            self.worker_id, 
            nx=True, 
            ex=settings.EVENT_LOCK_TTL_SECONDS
        )

    async def _send_heartbeat(self, event_hash: str):
        """Coroutine that periodically extends the lock's TTL."""
        lock_key = f"lock:{event_hash}"
        while True:
            try:
                await asyncio.sleep(settings.HEARTBEAT_INTERVAL_SECONDS)
          
                async with self.redis.pipeline(transaction=True) as pipe:
                    await pipe.watch(lock_key)
                    lock_holder = await pipe.get(lock_key)
                    if lock_holder and lock_holder.decode('utf-8') == self.worker_id:
                        pipe.multi()
                        pipe.expire(lock_key, settings.EVENT_LOCK_TTL_SECONDS)
                        await pipe.execute()
                        print(f"[{self.worker_id}] Heartbeat sent for {event_hash[:10]}")
                    else:
                        print(f"[{self.worker_id}] Lost lock for {event_hash[:10]}. Stopping heartbeat.")
                        break
            except asyncio.CancelledError:
                break 
            except Exception as e:
                print(f"[{self.worker_id}] Heartbeat failed for {event_hash[:10]}: {e}")
                break
    
    def start_heartbeat(self, event_hash: str):
        """Starts the heartbeat background task for a claimed event."""
        if event_hash in self.heartbeat_tasks:
            return
        task = asyncio.create_task(self._send_heartbeat(event_hash))
        self.heartbeat_tasks[event_hash] = task
        print(f"[{self.worker_id}] Heartbeat started for {event_hash[:10]}")

    async def release_claim(self, event_hash: str):
        """Releases the claim on an event and stops its heartbeat."""
        if event_hash in self.heartbeat_tasks:
            self.heartbeat_tasks[event_hash].cancel()
            del self.heartbeat_tasks[event_hash]
            
        lock_key = f"lock:{event_hash}"
        async with self.redis.pipeline(transaction=True) as pipe:
            await pipe.watch(lock_key)
            lock_holder = await pipe.get(lock_key)
            if lock_holder and lock_holder.decode('utf-8') == self.worker_id:
                pipe.multi()
                pipe.delete(lock_key)
                await pipe.execute()
                print(f"[{self.worker_id}] Released lock for {event_hash[:10]}")