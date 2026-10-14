```python
from prometheus_client import Counter, Gauge, Histogram


# Total pipeline runs, grouped by status.
pipeline_runs_total = Counter(
    "weather_pipeline_runs_total",
    "Total number of weather pipeline runs",
    ["status"],
)

# Time taken by a pipeline run, in seconds.
pipeline_duration_seconds = Histogram(
    "weather_pipeline_duration_seconds",
    "Duration of weather pipeline runs in seconds",
)

# Number of records processed.
records_ingested_total = Counter(
    "weather_records_ingested_total",
    "Total number of weather records ingested",
)

records_rejected_total = Counter(
    "weather_records_rejected_total",
    "Total number of weather records rejected",
)

# Latest observed data freshness, measured in seconds.
data_freshness_seconds = Gauge(
    "weather_data_freshness_seconds",
    "Age of the latest weather data in seconds",
)

# Forecast-match coverage, represented as a ratio between 0 and 1.
forecast_match_coverage = Gauge(
    "weather_forecast_match_coverage_ratio",
    "Ratio of eligible forecasts matched with valid observations",
)


def record_pipeline_run(
    status: str,
    duration_seconds: float,
    ingested: int,
    rejected: int,
    freshness_seconds: float,
    match_coverage: float,
) -> None:
    """Record metrics for one completed pipeline run."""

    if status not in {"success", "failure"}:
        raise ValueError("status must be 'success' or 'failure'")

    if duration_seconds < 0:
        raise ValueError("duration_seconds cannot be negative")

    if ingested < 0 or rejected < 0:
        raise ValueError("Record counts cannot be negative")

    if freshness_seconds < 0:
        raise ValueError("freshness_seconds cannot be negative")

    if not 0 <= match_coverage <= 1:
        raise ValueError("match_coverage must be between 0 and 1")

    pipeline_runs_total.labels(status=status).inc()

    pipeline_duration_seconds.observe(duration_seconds)
    records_ingested_total.inc(ingested)
    records_rejected_total.inc(rejected)
    data_freshness_seconds.set(freshness_seconds)
    forecast_match_coverage.set(match_coverage)
```
