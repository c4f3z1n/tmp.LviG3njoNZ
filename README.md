# Telemetry Service - HTTP → NATS JetStream → NATS KV

An **Event Sourcing** service for charger telemetry using **FastAPI + NATS JetStream + NATS KV**.

## Architecture Overview

```
POST /events → JetStream
    ↓
KV Consumer (events.charger.>) → KV (latest event only)
    ↓
GET /events/{chargerId}/latest → KV (O(1) fast)
GET /events/{chargerId} → JetStream (complete history)
```

| Storage | Purpose | Access Pattern |
|---------|---------|----------------|
| **JetStream** (`CHARGER_EVENTS`) | **Complete event history** | `GET /events/{charger}` |
| **KV Store** (`CHARGER_EVENTS`) | **Latest event per charger** | `GET /events/{charger}/latest` |

## File Structure

```
src/
├── main.py          # FastAPI app + KV consumer
├── models.py        # Pydantic Event model
└── nats_client.py   # NATS Gateway
```

## Key Implementation Details

### **1. Event Model** (`models.py`)
```python
class Event(BaseModel):
    eventId: UUID          # Unique event ID
    chargerId: str         # "charger-123"
    timestamp: datetime    # ISO timestamp
    data: Dict             # Arbitrary payload
```

### **2. Gateway Class** (`nats_client.py`)
**Lazy initialization** + **idempotent setup**:
```python
await gateway.connect()  # Auto-creates Stream + KV if missing
```

**Dual storage strategy**:
- `publish()` → **JetStream** (append-only history)
- `update()` → **KV** (latest only, timestamp-checked)

### **3. KV Consumer Logic** (`main.py`)
```python
async def message_handler(msg):
    event = json_loads(msg.data)
    if event.timestamp > current_kv_timestamp:
        kv.put(chargerId, event)  # Update
    else:
        logger.debug("Skipped older event")
```

### **4. API Endpoints**

| Endpoint | Returns | Storage | Latency |
|----------|---------|---------|---------|
| `POST /events` | `202` | JetStream | **1ms** |
| `GET /events/{chargetId}/latest` | Latest event | **KV** | **O(1)** |
| `GET /events/{chargetId}` | All events | **JetStream** | **O(N)** |
| `GET /health` | `{"status": "healthy"}` | Connection check | **<100ms** |

## Environment Variables

```bash
NATS_URL=nats://host.docker.internal:4222     # NATS server
NATS_STREAM_NAME=CHARGER_EVENTS              # Stream + KV name
GATEWAY_ADDRESS=0.0.0.0
GATEWAY_PORT=8080
```

## Quick Start

```bash
# 1. Start NATS + Gateway (docker)
docker compose up

# 3. Test endpoints
curl -X POST "http://localhost:8080/events" \
  -H "Content-Type: application/json" \
  -d '{"chargerId":"charger-123","timestamp":"2026-02-02T01:00:00Z"}'

curl "http://localhost:8080/events/charger-123/latest"
curl "http://localhost:8080/events/charger-123"
```

## Data Flow Example

```
1. POST /events {"chargerId": "c123", "timestamp": "10:00"}
   ↓
2. JetStream: [msg1@10:00]  ← COMPLETE HISTORY
   ↓ (events.charger.> consumer)
3. KV: c123 → msg1        ← LATEST ONLY

4. POST /events {"chargerId": "c123", "timestamp": "09:59"}
   ↓
5. JetStream: [msg1@10:00, msg2@09:59]
6. KV consumer: 09:59 < 10:00 → SKIP

7. GET /events/c123/latest → msg1 (KV, 1ms)
8. GET /events/c123 → [msg2, msg1] (JetStream, complete)
```

## Why NATS?
Because of its flexibility to act both as the async message broker AND persistent storage solution in a single system. JetStream provides event streaming while KV offers O(1) latest-event lookups - eliminating the need for separate databases while maintaining durability and performance. NATS also has clustering capabilities that allow for a robust and highly available setup.
