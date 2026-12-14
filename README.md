# Egypt Weather Forecast Accuracy

An end-to-end data pipeline on Azure that answers one question: **which weather model predicts daily temperatures in Egypt most accurately?**

Every day it collects 10-day forecasts from three models for the 27 governorates, compares them with the actual temperatures from ERA5, and shows the result in Power BI.

![Forecast comparison dashboard](docs/images/dashboard-comparison.jpeg)

## Results

Mean Absolute Error (MAE) over 12 target days, 25 November to 6 December 2026. Lower is better.

| Model | MAE max (°C) | MAE min (°C) | Forecasts compared |
|---|---|---|---|
| **ECMWF AIFS** (AI model) | **2.02** | **1.77** | 2,508 |
| NOAA GFS | 2.03 | 1.84 | 3,694 |
| ECMWF IFS | 2.23 | 2.48 | 3,768 |

AIFS has the lowest error, but its lead over GFS is very small (0.01 °C for maximum temperature). This is a 12-day period, so it is not a general ranking of the models.

## Architecture

```mermaid
flowchart LR
    A["Open-Meteo<br/>GFS, IFS, AIFS forecasts<br/>ERA5 actuals"] --> B["Bronze<br/>raw JSON<br/>ADLS Gen2"]
    B --> C["Silver<br/>cleaned Parquet<br/>ADLS Gen2"]
    C --> D["Staging<br/>weather_stage<br/>Synapse SQL pool"]
    D --> E["Gold<br/>weather_dwh<br/>star schema"]
    E --> F["Power BI<br/>dashboard"]
```

| Layer | What happens |
|---|---|
| Bronze | API responses are saved exactly as received and never overwritten |
| Silver | JSON becomes typed rows; invalid values are flagged, not deleted |
| Staging | Parquet files are bulk loaded with `COPY INTO`, then row counts are checked |
| Gold | A stored procedure builds the star schema and calculates the errors |
| Power BI | Import mode with manual refresh, so the SQL pool runs only when needed |

**Tools:** Python, pandas, Azure Data Lake Storage Gen2, Azure Synapse Analytics, T-SQL, Power BI.

## Data model

Three dimensions, three facts and one audit table. See [the data model](docs/data-model.md) for the diagram, columns and design choices.

## Repository structure

```text
bronze/         Forecast and actuals ingestion scripts, governorates reference file
silver/         Bronze to Silver transform, staging tables, staging load
gold/           Star schema and load procedure
powerbi/        Power BI report (.pbix)
docs/           Data model, technical documentation (PDF), images
presentation/   Project slides
src/            Monitoring metrics (design phase)
```

## How to run

### 1. Set up

```bash
pip install -r requirements.txt
```

You need an ADLS Gen2 account and a Synapse Dedicated SQL Pool. Account, server and database names have defaults in the scripts; change them with the command-line options or these environment variables:

| Variable | Used for |
|---|---|
| `AZURE_STORAGE_ACCOUNT` | Storage account name |
| `ADLS_CONTAINER` | Container name (default `weather-data`) |
| `SYNAPSE_SQL_USER` | SQL login for the staging load |
| `SYNAPSE_SQL_PASSWORD` | SQL password, if Key Vault is not used |

Never write passwords in the code. In Synapse, read the password from Azure Key Vault with `--keyvault` and `--secret`.

### 2. Create the tables (once)

Run these in the SQL pool:

1. `silver/02_create_stage_tables.sql`
2. `gold/01_create_star_schema.sql`
3. `gold/02_create_usp_load_gold.sql`

The staging load also writes to `weather_stage.etl_load_log`, which these scripts do not create. Without it, the load prints a warning when it tries to write the log.

### 3. Run the pipeline (daily)

```bash
python bronze/fetch_forecasts_daily.py
python bronze/fetch_actuals_daily.py
python silver/01_transform_bronze_to_silver.py
```

Then run `silver/03_load_silver_to_stage.py` as a Synapse notebook (it needs the Spark runtime), and build Gold:

```sql
EXEC weather_dwh.usp_load_gold @run_id = N'run_2026_12_12';
```

Finally, refresh the Power BI report.

### Try it without Azure

This runs Bronze and Silver on your machine, in a `lake/` folder. The Open-Meteo API needs no key.

```bash
mkdir -p lake/reference/governorates
cp bronze/governorates.csv lake/reference/governorates/
python bronze/fetch_forecasts_daily.py --local-only --out lake/output
python bronze/fetch_actuals_daily.py --local-only --out lake/output
python silver/01_transform_bronze_to_silver.py --local-root lake
```

## Dashboard

![Temperature trends dashboard](docs/images/dashboard-trends.jpeg)

Choose a governorate and a day to see the actual temperature, every forecast made for it in the previous 10 days, and the most accurate model.

## Known limits

- ERA5 is published about 5 days late, so recent forecasts cannot be evaluated yet.
- AIFS has fewer stored forecasts than the other two models.
- Each load is a full refresh. If a load fails after a table is emptied, that table stays empty until the next successful run.

## Documentation

1. [Data sources and Bronze](docs/1-data-sources-and-bronze.pdf)
2. [Silver and Staging](docs/2-silver-and-staging.pdf)
3. [Gold layer](docs/3-gold-layer.pdf)
4. [Power BI dashboard](docs/4-power-bi-dashboard.pdf)
5. [Presentation](presentation/Egypt-Weather-Forecast-Accuracy.pptx)
6. [Monitoring design](monitoring-design.md): an early plan, not implemented in this pipeline

## Team

- Fares Youssef Ali (فارس يوسف على)
- Mahmoud Abdelsabour Bayoumi (محمود عبدالصبور بيومى)
- Mohamed Ramadan Fathy (محمد رمضان فتحى)
- Sameh Mohamed Elaraby (سامح محمد العربى)
