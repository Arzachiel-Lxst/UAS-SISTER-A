from pydantic import BaseModel, Field
from datetime import datetime
from typing import Dict, Any, List, Optional
from uuid import uuid4


class EventPayload(BaseModel):
    data: Dict[str, Any] = Field(default_factory=dict)


class Event(BaseModel):
    topic: str = Field(..., description="Event topic/category")
    event_id: str = Field(..., description="Unique event identifier")
    timestamp: str = Field(default_factory=lambda: datetime.utcnow().isoformat())
    source: str = Field(default="publisher")
    payload: Dict[str, Any] = Field(default_factory=dict)


class BatchEvents(BaseModel):
    events: List[Event]


class StatsResponse(BaseModel):
    received: int
    unique_processed: int
    duplicate_dropped: int
    topics: List[str]
    uptime_seconds: float


class EventResponse(BaseModel):
    topic: str
    event_id: str
    timestamp: str
    source: str
    payload: Dict[str, Any]
    processed_at: str
