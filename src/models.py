from datetime import datetime
from pydantic import BaseModel, Field, PlainSerializer
from typing import Annotated, Any, Dict
from uuid import uuid4, UUID

class Event(BaseModel):
    chargerId: str = Field(..., min_length=3)
    timestamp: Annotated[datetime, PlainSerializer(lambda t: t.isoformat())]
    data: Dict[str, Any] = Field(default_factory=dict)
    eventId: Annotated[UUID, PlainSerializer(lambda u: str(u))] = Field(default_factory=uuid4, frozen=True)
