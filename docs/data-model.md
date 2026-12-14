# Data Model

The Gold layer (`weather_dwh`, Azure Synapse Dedicated SQL Pool) is a star schema: three dimensions, three facts and one audit table. Power BI imports these tables.

## Star schema

```mermaid
erDiagram
    dim_governorate ||--o{ fact_forecast_vs_actual : "governorate_id"
    dim_model       ||--o{ fact_forecast_vs_actual : "model_id"
    dim_date        ||--o{ fact_forecast_vs_actual : "forecast_date_key"
    dim_date        ||--o{ fact_forecast_vs_actual : "run_date_key"
    dim_governorate ||--o{ fact_actual_daily : "governorate_id"
    dim_date        ||--o{ fact_actual_daily : "actual_date_key"
    dim_model       ||--|| fact_model_accuracy : "model_id"

    dim_governorate {
        int governorate_id PK
        nvarchar governorate
        nvarchar governorate_ar
        nvarchar capital
        float lat
        float lon
    }
    dim_model {
        int model_id PK
        nvarchar model_name
        nvarchar description
    }
    dim_date {
        int date_key PK "YYYYMMDD"
        date full_date
        smallint year_num
        tinyint month_num
        tinyint day_num
    }
    fact_forecast_vs_actual {
        bigint forecast_fact_id PK
        int governorate_id FK
        int model_id FK
        int run_date_key FK
        int forecast_date_key FK
        float temp_max_fc
        float temp_min_fc
        float temp_max_act
        float temp_min_act
        float abs_err_max
        float abs_err_min
    }
    fact_actual_daily {
        bigint actual_fact_id PK
        int governorate_id FK
        int actual_date_key FK
        float temp_max
        float temp_min
    }
    fact_model_accuracy {
        bigint accuracy_id PK
        int model_id FK
        float mae_temp_max
        float mae_temp_min
        int samples_count
    }
```

PK and FK are logical: the tables declare no constraints, and the load procedure keeps the keys consistent.

## Tables

| Table | One row per | Distribution |
|---|---|---|
| `dim_governorate` | governorate (27) | REPLICATE |
| `dim_model` | forecast model (3) | REPLICATE |
| `dim_date` | calendar day present in the data | REPLICATE |
| `fact_forecast_vs_actual` | governorate, model, run date, forecast date | HASH(`governorate_id`) |
| `fact_actual_daily` | governorate, day | HASH(`governorate_id`) |
| `fact_model_accuracy` | model | REPLICATE |
| `etl_load_log` | table load in a pipeline run | ROUND_ROBIN, heap |

The dimensions and facts use a clustered columnstore index.

## Design choices

- **REPLICATE for small tables:** every compute node has a full copy, so joins need no data movement.
- **HASH on `governorate_id` for the daily facts:** rows of one governorate stay together, and these are the tables that grow.
- **Two date roles:** `run_date_key` is the day the forecast was issued and `forecast_date_key` is the day it predicts. The difference is the lead time.
- **Latest version wins:** `ROW_NUMBER()` ordered by ingestion time keeps one row per grain.
- **Full refresh:** each run truncates and reloads the tables.

## Power BI model

![Power BI model view](images/power-bi-model.jpeg)

- The active date relationship uses `forecast_date_key`, so the date filter selects the target day. The `run_date_key` relationship is inactive.
- `Run Date` and `Lead` (D-1 to D-10) are calculated columns on `fact_forecast_vs_actual`.
- All DAX measures are in the `_Measures` table.
