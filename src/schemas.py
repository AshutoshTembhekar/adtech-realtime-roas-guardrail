from __future__ import annotations

from datetime import datetime
from typing import Literal, Optional
from pydantic import BaseModel, Field, field_validator


class AdClickEvent(BaseModel):
    event_type: Literal["click"] = "click"
    event_id: str = Field(..., min_length=4)
    event_ts: datetime
    campaign_id: str
    ad_group_id: str
    match_type: Literal["Exact", "Phrase", "Broad"]
    device: Literal["Mobile", "Desktop", "Tablet"]
    geo_region: str
    ip_hash: str = Field(..., min_length=6)
    user_agent_hash: str = Field(..., min_length=6)
    cpc_usd: float = Field(..., gt=0.0, le=500.0)


class AdConversionEvent(BaseModel):
    event_type: Literal["conversion"] = "conversion"
    conversion_id: str = Field(..., min_length=4)
    click_id: str = Field(..., min_length=4)
    campaign_id: str
    event_ts: datetime
    conversion_value_usd: float = Field(..., gt=0.0)

    @field_validator("conversion_value_usd")
    @classmethod
    def check_reasonable_value(cls, v: float) -> float:
        if v > 100_000:
            raise ValueError("conversion_value_usd exceeds sanity cap")
        return round(v, 2)