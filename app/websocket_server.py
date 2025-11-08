import json
import redis.asyncio as redis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from .config import settings

app = FastAPI()

@app.on_event("startup")
async def startup_event():
    app.state.redis = redis.from_url(f"redis://{settings.REDIS_HOST}:{settings.REDIS_PORT}")

@app.on_event("shutdown")
async def shutdown_event():
    await app.state.redis.close()

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            data = await websocket.receive_text()
            
            await app.state.redis.publish(settings.EVENT_CHANNEL, data)
            await websocket.send_text(f"Event received and dispatched.")
    except WebSocketDisconnect:
        print("Client disconnected")