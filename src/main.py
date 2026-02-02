#!/usr/bin/env python3

import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from logging import basicConfig, getLogger, DEBUG
from .models import Event
from .nats_client import Gateway
from json import loads as json_loads

basicConfig(
    level=DEBUG,
    format='%(asctime)s [%(name)s] %(levelname)s: %(message)s',
    datefmt='%H:%M:%S'
)

logger = getLogger("debugger")
gateway = Gateway()

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage NATS KV consumer lifecycle."""
    global consumer

    async def message_handler(msg):
        """KV consumer: store only if newer timestamp."""
        try:
            event = json_loads(msg.data.decode())
            await gateway.update(event)
            logger.info(f"Processed event {event}")
        except Exception as e:
            logger.error(f"KV consumer error: {e}")

    consumer = await gateway.subscribe("events.charger.>", cb=message_handler)
    logger.info("KV consumer subscribed to events.charger.*")

    yield  # consumer running;

    # shutdown steps;
    if consumer:
        await consumer.unsubscribe()

    await gateway.close()
    logger.info("NATS shutdown complete")

app = FastAPI(
    title="Telemetry Service (HTTP -> NATS)",
    description="HTTP ingest -> NATS JetStream -> NATS KV.",
    version="0.0.1",
    lifespan=lifespan
)

@app.post("/events", status_code=202)
async def ingest_event(event: Event):
    """Accept events asynchronously."""
    try:
        await gateway.publish(event.model_dump())
        logger.info(f"Published event for charger: {event.chargerId}")
    except Exception as e:
        logger.error(f"Publish error for {event.chargerId}: {e}")
        raise HTTPException(status_code=503, detail=f"Publish error: {e}")

    return event

@app.get("/events/{charger_id}/latest")
async def get_latest_event(charger_id: str):
    latest = await gateway.get_from_kv(charger_id)

    if not latest:
        raise HTTPException(status_code=404, detail="Charger not found")

    return latest

@app.get("/events/{charger_id}")
async def get_all_events(charger_id: str, batch_size: int = 10, max_iterations: int = 10):
    # fail early by checking if the chargerId is registered in KV.
    latest = await get_latest_event(charger_id)
    logger.debug(f"Latest event for {charger_id}: {latest['eventId']}")

    return await gateway.get_from_js(charger_id, batch_size, max_iterations)

@app.get("/health")
async def health_check():
    """Health check."""
    try:
        await gateway.connect()
        return {"status": "healthy"}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Service unhealthy: {e}")

if __name__ == "__main__":
    from os import getenv
    from uvicorn import run
    run(app, host=getenv("GATEWAY_ADDRESS", "0.0.0.0"), port=int(getenv("GATEWAY_PORT", 8080)))
