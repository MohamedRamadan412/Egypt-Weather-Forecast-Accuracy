
CREATE PROCEDURE weather_dwh.usp_load_gold
    @run_id NVARCHAR(64)
AS
BEGIN

    SET NOCOUNT ON;


    DECLARE @t_start DATETIME;
    DECLARE @t_end   DATETIME;

    -- 1. dim_governorate
    SET @t_start = GETDATE();
    TRUNCATE TABLE weather_dwh.dim_governorate;

    INSERT INTO weather_dwh.dim_governorate
    (
        governorate_id,
        governorate,
        governorate_ar,
        capital,
        lat,
        lon
    )
    SELECT
        CAST(ROW_NUMBER() OVER (ORDER BY s.governorate) AS INT) AS governorate_id,
        s.governorate,
        s.governorate_ar,
        s.capital,
        s.lat,
        s.lon
    FROM
    (
        SELECT DISTINCT
            LTRIM(RTRIM(governorate))    AS governorate,
            LTRIM(RTRIM(governorate_ar)) AS governorate_ar,
            LTRIM(RTRIM(capital))        AS capital,
            CAST(lat AS FLOAT)           AS lat,
            CAST(lon AS FLOAT)           AS lon
        FROM weather_stage.stg_governorate
        WHERE governorate IS NOT NULL
          AND LTRIM(RTRIM(governorate)) <> ''
    ) AS s;

    SET @t_end = GETDATE();

    INSERT INTO weather_dwh.etl_load_log
    (pipeline_run_id, target_schema, table_name, rows_loaded, status, message, started_at, finished_at)
    SELECT
        @run_id,
        'weather_dwh',
        'dim_governorate',
        COUNT(*),
        'OK',
        NULL,
        @t_start,
        @t_end
    FROM weather_dwh.dim_governorate;

    -- 2. dim_date
    SET @t_start = GETDATE();
    TRUNCATE TABLE weather_dwh.dim_date;

    INSERT INTO weather_dwh.dim_date
    (
        date_key,
        full_date,
        year_num,
        month_num,
        day_num
    )
    SELECT
        CAST(CONVERT(VARCHAR(8), d.dt, 112) AS INT) AS date_key,
        CAST(d.dt AS DATE)                          AS full_date,
        CAST(YEAR(d.dt) AS SMALLINT)                AS year_num,
        CAST(MONTH(d.dt) AS TINYINT)                AS month_num,
        CAST(DAY(d.dt) AS TINYINT)                  AS day_num
    FROM
    (
        SELECT run_date AS dt FROM weather_stage.stg_forecast WHERE run_date IS NOT NULL
        UNION
        SELECT target_date AS dt FROM weather_stage.stg_forecast WHERE target_date IS NOT NULL
        UNION
        SELECT [date] AS dt FROM weather_stage.stg_actual WHERE [date] IS NOT NULL
        UNION
        SELECT run_date AS dt FROM weather_stage.stg_actual WHERE run_date IS NOT NULL
    ) AS d;

    SET @t_end = GETDATE();

    INSERT INTO weather_dwh.etl_load_log
    (pipeline_run_id, target_schema, table_name, rows_loaded, status, message, started_at, finished_at)
    SELECT
        @run_id,
        'weather_dwh',
        'dim_date',
        COUNT(*),
        'OK',
        NULL,
        @t_start,
        @t_end
    FROM weather_dwh.dim_date;

    -- 3. dim_model
    SET @t_start = GETDATE();
    TRUNCATE TABLE weather_dwh.dim_model;

    INSERT INTO weather_dwh.dim_model
    (
        model_name,
        description
    )
    SELECT DISTINCT
        LTRIM(RTRIM(model)) AS model_name,
        CAST(NULL AS NVARCHAR(255)) AS description
    FROM weather_stage.stg_forecast
    WHERE model IS NOT NULL
      AND LTRIM(RTRIM(model)) <> '';

    SET @t_end = GETDATE();

    INSERT INTO weather_dwh.etl_load_log
    (pipeline_run_id, target_schema, table_name, rows_loaded, status, message, started_at, finished_at)
    SELECT
        @run_id,
        'weather_dwh',
        'dim_model',
        COUNT(*),
        'OK',
        NULL,
        @t_start,
        @t_end
    FROM weather_dwh.dim_model;

    -- 4. fact_actual_daily
    SET @t_start = GETDATE();
    TRUNCATE TABLE weather_dwh.fact_actual_daily;

    INSERT INTO weather_dwh.fact_actual_daily
    (
        governorate_id,
        actual_date_key,
        temp_max,
        temp_min
    )
    SELECT
        x.governorate_id,
        x.actual_date_key,
        x.temp_max,
        x.temp_min
    FROM
    (
        SELECT
            g.governorate_id,
            d.date_key AS actual_date_key,
            CAST(a.tmax_c AS FLOAT) AS temp_max,
            CAST(a.tmin_c AS FLOAT) AS temp_min,
            ROW_NUMBER() OVER (
                PARTITION BY g.governorate_id, d.date_key
                ORDER BY a.ingested_at DESC, a.batch_no DESC, a.position_in_batch DESC
            ) AS rn
        FROM weather_stage.stg_actual AS a
        INNER JOIN weather_dwh.dim_governorate AS g
            ON LTRIM(RTRIM(a.governorate)) = g.governorate
        INNER JOIN weather_dwh.dim_date AS d
            ON a.[date] = d.full_date
        WHERE a.[date] IS NOT NULL
          AND (a.is_valid = 1 OR a.is_valid IS NULL)
    ) AS x
    WHERE x.rn = 1;

    SET @t_end = GETDATE();

    INSERT INTO weather_dwh.etl_load_log
    (pipeline_run_id, target_schema, table_name, rows_loaded, status, message, started_at, finished_at)
    SELECT
        @run_id,
        'weather_dwh',
        'fact_actual_daily',
        COUNT(*),
        'OK',
        NULL,
        @t_start,
        @t_end
    FROM weather_dwh.fact_actual_daily;

    -- 5. fact_forecast_vs_actual
    SET @t_start = GETDATE();
    TRUNCATE TABLE weather_dwh.fact_forecast_vs_actual;

    INSERT INTO weather_dwh.fact_forecast_vs_actual
    (
        governorate_id,
        model_id,
        run_date_key,
        forecast_date_key,
        temp_max_fc,
        temp_min_fc,
        temp_max_act,
        temp_min_act,
        abs_err_max,
        abs_err_min
    )
    SELECT
        x.governorate_id,
        x.model_id,
        x.run_date_key,
        x.forecast_date_key,
        x.temp_max_fc,
        x.temp_min_fc,
        x.temp_max_act,
        x.temp_min_act,
        x.abs_err_max,
        x.abs_err_min
    FROM
    (
        SELECT
            g.governorate_id,
            m.model_id,
            dr.date_key AS run_date_key,
            dt.date_key AS forecast_date_key,
            CAST(f.tmax_c AS FLOAT) AS temp_max_fc,
            CAST(f.tmin_c AS FLOAT) AS temp_min_fc,
            CAST(a.tmax_c AS FLOAT) AS temp_max_act,
            CAST(a.tmin_c AS FLOAT) AS temp_min_act,
            CAST(ABS(CAST(f.tmax_c AS FLOAT) - CAST(a.tmax_c AS FLOAT)) AS FLOAT) AS abs_err_max,
            CAST(ABS(CAST(f.tmin_c AS FLOAT) - CAST(a.tmin_c AS FLOAT)) AS FLOAT) AS abs_err_min,
            ROW_NUMBER() OVER (
                PARTITION BY g.governorate_id, m.model_id, dr.date_key, dt.date_key
                ORDER BY f.ingested_at DESC, f.batch_no DESC, f.position_in_batch DESC
            ) AS rn
        FROM weather_stage.stg_forecast AS f
        INNER JOIN weather_stage.stg_actual AS a
            ON LTRIM(RTRIM(f.governorate)) = LTRIM(RTRIM(a.governorate))
           AND f.target_date = a.[date]
        INNER JOIN weather_dwh.dim_governorate AS g
            ON LTRIM(RTRIM(f.governorate)) = g.governorate
        INNER JOIN weather_dwh.dim_model AS m
            ON LTRIM(RTRIM(f.model)) = m.model_name
        INNER JOIN weather_dwh.dim_date AS dr
            ON f.run_date = dr.full_date
        INNER JOIN weather_dwh.dim_date AS dt
            ON f.target_date = dt.full_date
        WHERE (f.is_valid = 1 OR f.is_valid IS NULL)
          AND (a.is_valid = 1 OR a.is_valid IS NULL)
          AND f.tmax_c IS NOT NULL AND f.tmin_c IS NOT NULL
          AND a.tmax_c IS NOT NULL AND a.tmin_c IS NOT NULL
    ) AS x
    WHERE x.rn = 1;

    SET @t_end = GETDATE();

    INSERT INTO weather_dwh.etl_load_log
    (pipeline_run_id, target_schema, table_name, rows_loaded, status, message, started_at, finished_at)
    SELECT
        @run_id,
        'weather_dwh',
        'fact_forecast_vs_actual',
        COUNT(*),
        'OK',
        NULL,
        @t_start,
        @t_end
    FROM weather_dwh.fact_forecast_vs_actual;

    -- 6. fact_model_accuracy
    SET @t_start = GETDATE();
    TRUNCATE TABLE weather_dwh.fact_model_accuracy;

    INSERT INTO weather_dwh.fact_model_accuracy
    (
        model_id,
        mae_temp_max,
        mae_temp_min,
        samples_count
    )
    SELECT
        acc.model_id,
        acc.mae_temp_max,
        acc.mae_temp_min,
        acc.samples_count
    FROM
    (
        SELECT
            model_id,
            CAST(AVG(abs_err_max) AS FLOAT) AS mae_temp_max,
            CAST(AVG(abs_err_min) AS FLOAT) AS mae_temp_min,
            CAST(COUNT(*) AS INT)           AS samples_count
        FROM weather_dwh.fact_forecast_vs_actual
        GROUP BY model_id
    ) AS acc;

    SET @t_end = GETDATE();

    INSERT INTO weather_dwh.etl_load_log
    (pipeline_run_id, target_schema, table_name, rows_loaded, status, message, started_at, finished_at)
    SELECT
        @run_id,
        'weather_dwh',
        'fact_model_accuracy',
        COUNT(*),
        'OK',
        NULL,
        @t_start,
        @t_end
    FROM weather_dwh.fact_model_accuracy;
END;
GO