from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class ClickWindowMetrics:
    campaign_id: str
    ip_hash: str
    clicks_in_1m: int
    baseline_mean_clicks: float
    baseline_std_clicks: float


@dataclass(frozen=True)
class CampaignPacingMetrics:
    campaign_id: str
    raw_spend_usd: float
    clean_spend_usd: float
    conversion_value_usd: float
    target_roas: float
    hourly_budget_usd: float


def evaluate_click_fraud(
    metrics: ClickWindowMetrics,
    hard_click_cap: int = 15,
    z_threshold: float = 3.5,
) -> dict:
    """Flags Invalid Traffic (IVT) bursts per (campaign_id, ip_hash) in 1-minute windows."""
    std = max(metrics.baseline_std_clicks, 0.5)
    z_score = (metrics.clicks_in_1m - metrics.baseline_mean_clicks) / std
    is_fraud = (metrics.clicks_in_1m >= hard_click_cap) or (z_score > z_threshold)

    return {
        "campaign_id": metrics.campaign_id,
        "ip_hash": metrics.ip_hash,
        "clicks_in_1m": metrics.clicks_in_1m,
        "z_score": round(z_score, 2),
        "is_ivt": is_fraud,
        "action": "EXCLUDE_IP_SIGNATURE" if is_fraud else "ALLOW",
    }


def evaluate_campaign_roas_pacing(
    metrics: CampaignPacingMetrics,
    overspend_ratio_threshold: float = 1.35,
) -> dict:
    """Computes clean ROAS (excluding IVT spend) and emits budget-throttle / bid-cap actions."""
    clean_roas = (
        metrics.conversion_value_usd / metrics.clean_spend_usd
        if metrics.clean_spend_usd > 0
        else 0.0
    )
    pacing_ratio = (
        metrics.clean_spend_usd / metrics.hourly_budget_usd
        if metrics.hourly_budget_usd > 0
        else 0.0
    )

    action: Literal["HOLD", "THROTTLE_BUDGET", "LOWER_BROAD_BIDS", "SCALE_BUDGET"] = "HOLD"
    if pacing_ratio > overspend_ratio_threshold and clean_roas < metrics.target_roas:
        action = "THROTTLE_BUDGET"
    elif clean_roas < (0.8 * metrics.target_roas) and metrics.clean_spend_usd > 0:
        action = "LOWER_BROAD_BIDS"
    elif clean_roas >= (1.25 * metrics.target_roas) and pacing_ratio <= 1.0:
        action = "SCALE_BUDGET"

    return {
        "campaign_id": metrics.campaign_id,
        "raw_spend_usd": round(metrics.raw_spend_usd, 2),
        "clean_spend_usd": round(metrics.clean_spend_usd, 2),
        "ivt_savings_usd": round(max(metrics.raw_spend_usd - metrics.clean_spend_usd, 0.0), 2),
        "clean_roas": round(clean_roas, 2),
        "pacing_ratio": round(pacing_ratio, 2),
        "action": action,
    }