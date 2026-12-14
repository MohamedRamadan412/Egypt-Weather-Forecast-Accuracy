/* =========================================================
   WEATHER DATA WAREHOUSE
   STEP 01 - CREATE STAGE LAYER (CORE TABLES ONLY)

   Source: ADLS Gen2 Silver Parquet
   Target: Azure Synapse Dedicated SQL Pool (Weather)
   ========================================================= */


/* 1. Create Stage Schema */
IF NOT EXISTS (
    SELECT 1
    FROM sys.schemas
    WHERE name = 'weather_stage'
)
BEGIN
    EXEC('CREATE SCHEMA weather_stage');
END;


/* =========================================================
   2. GOVERNORATE TABLE
   ========================================================= */
IF OBJECT_ID('weather_stage.stg_governorate', 'U') IS NULL
CREATE TABLE weather_stage.stg_governorate
(
    governorate       NVARCHAR(100),
    governorate_ar    NVARCHAR(100),
    capital           NVARCHAR(100),
    lat               FLOAT,
    lon               FLOAT
)
WITH
(
    DISTRIBUTION = ROUND_ROBIN,
    HEAP
);


/* =========================================================
   3. FORECAST TABLE
   ========================================================= */
IF OBJECT_ID('weather_stage.stg_forecast', 'U') IS NULL
CREATE TABLE weather_stage.stg_forecast
(
    model               VARCHAR(100),
    run_date            DATE,
    target_date         DATE,
    lead_days           SMALLINT,

    governorate         NVARCHAR(100),
    governorate_ar      NVARCHAR(100),
    capital             NVARCHAR(100),

    tmax_c              FLOAT,
    tmin_c              FLOAT,

    is_valid            BIT,
    quality_issue       VARCHAR(100),

    grid_lat            FLOAT,
    grid_lon            FLOAT,
    elevation_m         FLOAT,
    cell_offset_km      FLOAT,

    far_cell            BIT,

    ingested_at         DATETIME2(3),

    batch_no            BIGINT,
    position_in_batch   BIGINT,

    mapping             VARCHAR(100),
    source_file         VARCHAR(1000)
)
WITH
(
    DISTRIBUTION = ROUND_ROBIN,
    HEAP
);


/* =========================================================
   4. ACTUAL TABLE
   ========================================================= */
IF OBJECT_ID('weather_stage.stg_actual', 'U') IS NULL
CREATE TABLE weather_stage.stg_actual
(
    [date]              DATE,

    governorate         NVARCHAR(100),
    governorate_ar      NVARCHAR(100),
    capital             NVARCHAR(100),

    tmax_c              FLOAT,
    tmin_c              FLOAT,

    is_valid            BIT,
    quality_issue       VARCHAR(100),

    grid_lat            FLOAT,
    grid_lon            FLOAT,
    elevation_m         FLOAT,
    cell_offset_km      FLOAT,

    far_cell            BIT,

    run_date            DATE,
    ingested_at         DATETIME2(3),

    batch_no            BIGINT,
    position_in_batch   BIGINT,

    mapping             VARCHAR(100),
    source_file         VARCHAR(1000)
)
WITH
(
    DISTRIBUTION = ROUND_ROBIN,
    HEAP
);


/* =========================================================
   5. VERIFY TABLES
   ========================================================= */
SELECT
    SCHEMA_NAME(schema_id) AS schema_name,
    name AS table_name
FROM sys.tables
WHERE schema_id = SCHEMA_ID('weather_stage')
ORDER BY name;

SELECT
    TABLE_NAME,
    ORDINAL_POSITION,
    COLUMN_NAME,
    DATA_TYPE,
    CHARACTER_MAXIMUM_LENGTH,
    IS_NULLABLE
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = 'weather_stage'
ORDER BY TABLE_NAME, ORDINAL_POSITION;

SELECT
    TABLE_NAME,
    COUNT(*) AS column_count
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = 'weather_stage'
GROUP BY TABLE_NAME
ORDER BY TABLE_NAME;

SELECT DB_NAME() AS database_name;