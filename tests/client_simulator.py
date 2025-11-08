import asyncio
import websockets
import json
import uuid
import random

# The event that will be sent multiple times by concurrent clients
DUPLICATE_EVENT = {
    "event_id": "evt_duplicate_test_123",
    "user_id": "user_456",
    "action": "login",
    "timestamp": "2023-10-27T10:00:00Z"
}

async def send_event(uri, event):
    try:
        async with websockets.connect(uri) as websocket:
            await websocket.send(json.dumps(event))
            response = await websocket.recv()
            print(f"Sent: {event['event_id']}, Received: {response}")
    except Exception as e:
        print(f"Error connecting or sending event: {e}")

async def main():
    uri = "ws://localhost:8000/ws"
    num_clients = 20
    num_duplicates = 10 # Each client sends the same event 10 times
    
    print(f"Simulating {num_clients} concurrent clients sending the SAME event {num_duplicates} times...")
    
    tasks = []
    for _ in range(num_clients):
        # Create a unique event to show they are also processed
        unique_event = {"event_id": str(uuid.uuid4()), "data": "unique"}
        
        # Send the duplicate event multiple times with slight variations
        for i in range(num_duplicates):
            event_to_send = DUPLICATE_EVENT.copy()
            event_to_send['nonce'] = i 
            tasks.append(asyncio.create_task(send_event(uri, DUPLICATE_EVENT)))

        tasks.append(asyncio.create_task(send_event(uri, unique_event)))

    await asyncio.gather(*tasks)
    print("\nSimulation finished.")
    print(f"Total events sent: {len(tasks)}")
    print(f"Expected unique events in DB: 1 (for the duplicate) + {num_clients} (for the unique ones)")
    print("Check the worker logs and the PostgreSQL database to verify.")

if __name__ == "__main__":
    asyncio.run(main())