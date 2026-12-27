"""Frozen 8D boundaries and allowed feature names; no test evaluation here."""
from datetime import datetime

TRAIN_MONTHS = (1, 4)
VALIDATION_START = datetime(2026, 7, 8, 0)
TEST_START = datetime(2026, 7, 20, 0)
TEST_END = datetime(2026, 8, 1, 0)
TARGET_COLUMNS = frozenset({"pickup_count", "label"})
FORBIDDEN_FEATURE_COLUMNS = TARGET_COLUMNS | frozenset({
    "total_revenue_clean", "avg_total_amount_clean", "avg_distance_clean",
    "avg_duration_min_clean", "ehail_trip_count", "negative_amount_count"})
BASE_NUMERIC = ("area_km2", "zone_cum_mean", "hour_num", "dow_num", "hour_sin", "hour_cos",
                "dow_sin", "dow_cos", "is_weekend_num", "lag_1h", "lag_2h", "lag_24h",
                "lag_168h", "rolling_mean_3h", "rolling_mean_24h")
CATEGORICAL = ("Borough", "service_zone")


def split_for(year, month, hour):
    if year != 2026:
        return "excluded"
    if month in TRAIN_MONTHS:
        return "train"
    if month == 7 and VALIDATION_START <= hour < TEST_START:
        return "validation"
    if month == 7 and TEST_START <= hour < TEST_END:
        return "reserved_test_8e"
    return "excluded"  # October and July warm-up are never train/test here.


def assert_allowed_features(names):
    overlap = set(names) & FORBIDDEN_FEATURE_COLUMNS
    if overlap:
        raise ValueError(f"Features contemporaines interdites: {sorted(overlap)}")
