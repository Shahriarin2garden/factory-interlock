from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

Direction = str


class TelemetryEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")
    junction_id: str = Field(min_length=1, max_length=32)
    event_id: str = Field(min_length=1, max_length=128)
    event_type: Literal["VEHICLE_ARRIVED", "VEHICLE_CLEARED"]
    vehicle_id: str = Field(min_length=1, max_length=128)
    vehicle_type: Literal["EMERGENCY", "TRUCK", "FORKLIFT", "EMPLOYEE_VEHICLE"]
    direction: str = Field(min_length=1, max_length=32)
    sequence_no: int = Field(ge=0)
    timestamp: datetime


class CommandIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    type: Literal["MANUAL_GREEN_REQUEST", "RETURN_TO_AUTOMATIC", "RESET_FAULT"]
    direction: Optional[str] = None
    axis: Optional[str] = None
    duration_s: Optional[float] = Field(default=None, gt=0)
    operator_id: Optional[str] = Field(default=None, max_length=64)
    idempotency_key: Optional[str] = Field(default=None, max_length=128)


class AckIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    junction_id: str
    result: Literal["ACK", "NACK", "OFFLINE", "ONLINE", "DELAYED_ACK"]
    command_id: Optional[str] = None
    delay_ms: int = Field(default=0, ge=0, le=60000)
    reported_signals: Optional[dict[str, Literal["RED", "YELLOW", "GREEN"]]] = None
    auto_ack: Optional[bool] = None


class JunctionCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,32}$")
    name: str = Field(min_length=1, max_length=80)
    config: dict = Field(default_factory=dict)
