from __future__ import annotations

import pytest
from src.decision_engine import (
    CampaignPacingMetrics,
    ClickWindowMetrics,
    evaluate_campaign_roas_pacing,
    evaluate_click_fraud,
)


class TestEvaluateClickFraud:
    def test_normal_traffic_allowed(self):
        metrics = ClickWindowMetrics(
            campaign_id="camp_brand_exact",
            ip_hash="ip_a1b2c3",
            clicks_in_1m=3,
            baseline_mean_clicks=2.5,
            baseline_std_clicks=1.0,
        )
        res = evaluate_click_fraud(metrics)
        assert res["is_ivt"] is False
        assert res["action"] == "ALLOW"
        assert res["z_score"] == 0.5

    def test_hard_click_cap_triggers_ivt(self):
        metrics = ClickWindowMetrics(
            campaign_id="camp_generic_broad",
            ip_hash="ip_bot999",
            clicks_in_1m=15,
            baseline_mean_clicks=12.0,
            baseline_std_clicks=5.0,  # z_score = 0.6 (< 3.5), but hits hard_click_cap=15
        )
        res = evaluate_click_fraud(metrics)
        assert res["is_ivt"] is True
        assert res["action"] == "EXCLUDE_IP_SIGNATURE"

    def test_z_score_spike_triggers_ivt_below_hard_cap(self):
        metrics = ClickWindowMetrics(
            campaign_id="camp_brand_exact",
            ip_hash="ip_spike77",
            clicks_in_1m=9,
            baseline_mean_clicks=2.0,
            baseline_std_clicks=1.5,  # z_score = (9 - 2) / 1.5 = 4.67 (> 3.5)
        )
        res = evaluate_click_fraud(metrics)
        assert res["is_ivt"] is True
        assert res["z_score"] == pytest.approx(4.67, rel=1e-2)
        assert res["action"] == "EXCLUDE_IP_SIGNATURE"

    def test_zero_std_dev_uses_floor_safely(self):
        metrics = ClickWindowMetrics(
            campaign_id="camp_retargeting",
            ip_hash="ip_flat01",
            clicks_in_1m=4,
            baseline_mean_clicks=1.0,
            baseline_std_clicks=0.0,  # Floors to 0.5 -> z_score = 6.0
        )
        res = evaluate_click_fraud(metrics)
        assert res["z_score"] == 6.0
        assert res["is_ivt"] is True


class TestEvaluateCampaignRoasPacing:
    def test_overspending_below_target_roas_throttles_budget(self):
        metrics = CampaignPacingMetrics(
            campaign_id="camp_generic_broad",
            raw_spend_usd=180.0,
            clean_spend_usd=150.0,
            conversion_value_usd=210.0,  # clean_roas = 1.40 (< 2.50 target)
            target_roas=2.50,
            hourly_budget_usd=100.0,  # pacing_ratio = 1.50 (> 1.35)
        )
        res = evaluate_campaign_roas_pacing(metrics)
        assert res["action"] == "THROTTLE_BUDGET"
        assert res["clean_roas"] == 1.4
        assert res["pacing_ratio"] == 1.5
        assert res["ivt_savings_usd"] == 30.0

    def test_poor_roas_normal_pacing_lowers_broad_bids(self):
        metrics = CampaignPacingMetrics(
            campaign_id="camp_generic_broad",
            raw_spend_usd=95.0,
            clean_spend_usd=90.0,
            conversion_value_usd=135.0,  # clean_roas = 1.50 (< 0.8 * 2.50 = 2.00)
            target_roas=2.50,
            hourly_budget_usd=100.0,  # pacing_ratio = 0.90 (<= 1.35)
        )
        res = evaluate_campaign_roas_pacing(metrics)
        assert res["action"] == "LOWER_BROAD_BIDS"

    def test_strong_roas_within_budget_scales_budget(self):
        metrics = CampaignPacingMetrics(
            campaign_id="camp_brand_exact",
            raw_spend_usd=80.0,
            clean_spend_usd=80.0,
            conversion_value_usd=360.0,  # clean_roas = 4.50 (>= 1.25 * 3.00 = 3.75)
            target_roas=3.00,
            hourly_budget_usd=100.0,
        )
        res = evaluate_campaign_roas_pacing(metrics)
        assert res["action"] == "SCALE_BUDGET"
        assert res["ivt_savings_usd"] == 0.0

    def test_zero_clean_spend_handles_division_safely(self):
        metrics = CampaignPacingMetrics(
            campaign_id="camp_paused",
            raw_spend_usd=25.0,
            clean_spend_usd=0.0,
            conversion_value_usd=0.0,
            target_roas=2.50,
            hourly_budget_usd=100.0,
        )
        res = evaluate_campaign_roas_pacing(metrics)
        assert res["clean_roas"] == 0.0
        assert res["action"] == "HOLD"