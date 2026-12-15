from datetime import datetime
from pydantic import BaseModel, Field, ConfigDict


class JobCreate(BaseModel):
    task: str
    payload: dict = {}
    delayed_seconds: float = Field(default=0, ge=0)
    max_retries: int = Field(default=3, ge=0)

class JobResponse(BaseModel):
    id: int
    task: str
    payload: dict
    delayed_seconds: float
    attempts: int
    max_retries: int
    status: str
    result: dict | None
    error: str | None
    created_at: datetime
    updated_at: datetime

    model_config = ConfigDict(from_attributes=True)


