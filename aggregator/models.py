"""
models.py — Pydantic models untuk validasi skema event.

Event JSON format yang diterima:
{
    "topic":     "string",
    "event_id":  "string (UUID atau identifier unik)",
    "timestamp": "ISO 8601",
    "source":    "string",
    "payload":   { ... }
}
"""

from pydantic import BaseModel, Field, field_validator
from typing import Dict, Any, List, Union
from datetime import datetime


class Event(BaseModel):
    topic:     str              = Field(..., min_length=1, max_length=255)
    event_id:  str              = Field(..., min_length=1, max_length=255)
    timestamp: datetime
    source:    str              = Field(..., min_length=1, max_length=255)
    payload:   Dict[str, Any]  = Field(default_factory=dict)

    @field_validator("topic", "event_id", "source")
    @classmethod
    def no_whitespace_only(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("Tidak boleh hanya whitespace")
        return v


class PublishRequest(BaseModel):
    """Wrapper untuk single atau batch event."""
    # FastAPI akan resolve via Union di endpoint
    pass


class StatsResponse(BaseModel):
    received:           int
    unique_processed:   int
    duplicate_dropped:  int
    topics:             List[str]
    uptime:             float


class HealthResponse(BaseModel):
    status:  str
    db:      str
    broker:  str
    uptime:  float
