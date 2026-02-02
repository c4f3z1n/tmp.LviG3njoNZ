import asyncio
from os import getenv
from logging import getLogger
from datetime import datetime
from nats.aio.client import Client as NATS
from nats.js import JetStreamContext
from nats.js.errors import BucketNotFoundError, KeyNotFoundError, NotFoundError
from nats.js.kv import KeyValue
from json import JSONDecodeError, dumps as json_dumps, loads as json_loads


URL = getenv("NATS_URL", "nats://host.docker.internal:4222")
STREAM = getenv("NATS_STREAM_NAME", "CHARGER_EVENTS")

logger = getLogger("debugger")

class Gateway:
    def __init__(self):
        self._nc: NATS | None = None
        self._js: JetStreamContext | None = None
        self._kv: KeyValue | None = None
        self._lock = asyncio.Lock()

    async def connect(self):
        async with self._lock:
            if self._nc is None or self._nc.is_closed:
                self._nc = NATS()
                await self._nc.connect(servers=[URL])
                self._js = self._nc.jetstream()

            await self._js.add_stream(name=STREAM, subjects=["events.charger.*"])

            if self._kv is None:
                try:
                    self._kv = await self._js.key_value(STREAM)
                except BucketNotFoundError:
                    self._kv = await self._js.create_key_value(bucket=STREAM)
                    logger.debug(f"Created KV bucket {STREAM}.")

    async def subscribe(self, *args, **kwargs):
        """Direct delegate to _nc.subscribe()."""
        if self._nc is None:
            await self.connect()

        return await self._nc.subscribe(*args, **kwargs)

    async def publish(self, event: dict):
        subject = f"events.charger.{event['chargerId']}"
        payload = json_dumps(event).encode("utf-8")
        # make sure the stream exists before every write;
        await self._js.add_stream(name=STREAM, subjects=["events.charger.*"])
        await self._js.publish(subject, payload)
        logger.info(f"Event {event['eventId']} published to {subject}.")

    async def update(self, event: dict):
        """Store in KV only if the timestamp is newer."""
        charger_id = event['chargerId']
        event_id = event['eventId']

        try:
            await self.connect()
            entry = await self._kv.get(charger_id)
            current_event = json_loads(entry.value)
            current_ts = datetime.fromisoformat(current_event['timestamp'])
            new_ts = datetime.fromisoformat(event['timestamp'])

            if new_ts > current_ts:
                await self._kv.put(charger_id, json_dumps(event).encode())
                logger.debug(f"Updated KV {charger_id} (eventId: {event_id}): {new_ts}")
            else:
                logger.debug(f"Skipped KV {charger_id}: {new_ts} <= {current_ts}")
        except (JSONDecodeError, KeyError, NotFoundError) as e:
            logger.debug(type(e))
            logger.warning(e)
            await self._kv.put(charger_id, json_dumps(event).encode())

    async def get_from_kv(self, charger_id: str) -> dict | None:
        try:
            await self.connect()
            entry = await self._kv.get(charger_id)
            return json_loads(entry.value)
        except KeyNotFoundError:
            pass

    async def get_from_js(self, charger_id: str, batch_size: int = 10, max_iterations: int = 10) -> list[dict] | None:
        events = []

        consumer = await self._js.pull_subscribe(
            stream=STREAM,
            subject=f"events.charger.{charger_id}",
        )

        for _ in range(max_iterations):
            try:
                # fetch returns coroutine -> await it -> get list of msgs;
                fetching = await consumer.fetch(batch_size, timeout=3.0)

                if not fetching:  # empty batch == done;
                    break

                for msg in fetching:
                    event = json_loads(msg.data.decode('utf-8'))
                    events.append(event)
                    logger.debug(f"Got event {event['eventId']} for {charger_id}.")

            except asyncio.TimeoutError:
                # fetch timed out == done;
                break

        return sorted(events, key=lambda e: e['timestamp'], reverse=True)

    async def close(self):
        """graceful shutdown."""
        if self._nc and not self._nc.is_closed:
            try:
                await asyncio.wait_for(self._nc.drain(), timeout=5.0)
            except asyncio.TimeoutError:
                await self._nc.close()
