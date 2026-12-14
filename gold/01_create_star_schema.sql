-- =====================================================================
-- 1) إنشاء Schema لطبقة Gold DWH في Azure Synapse Analytics (T-SQL)
-- =====================================================================
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = N'weather_dwh')
BEGIN
    EXEC(N'CREATE SCHEMA [weather_dwh]');
END;
GO

-- =====================================================================
-- 2) جداول الأبعاد (Dimensions)
-- =====================================================================

-- بُعد النماذج المناخية
IF OBJECT_ID(N'weather_dwh.dim_model', N'U') IS NULL
BEGIN
    CREATE TABLE weather_dwh.dim_model (
        model_id         INT IDENTITY(1,1) NOT NULL,
        model_name       NVARCHAR(100) NOT NULL,
        description      NVARCHAR(255) NULL
    )
    WITH (
        DISTRIBUTION = REPLICATE,
        CLUSTERED COLUMNSTORE INDEX
    );
END;
GO

IF NOT EXISTS (SELECT 1 FROM weather_dwh.dim_model WHERE model_name = N'gfs_seamless')
    INSERT INTO weather_dwh.dim_model (model_name, description) VALUES (N'gfs_seamless', N'NOAA GFS Global');

IF NOT EXISTS (SELECT 1 FROM weather_dwh.dim_model WHERE model_name = N'ecmwf_ifs')
    INSERT INTO weather_dwh.dim_model (model_name, description) VALUES (N'ecmwf_ifs', N'ECMWF IFS HRES');

IF NOT EXISTS (SELECT 1 FROM weather_dwh.dim_model WHERE model_name = N'ecmwf_aifs025_single')
    INSERT INTO weather_dwh.dim_model (model_name, description) VALUES (N'ecmwf_aifs025_single', N'ECMWF AIFS 0.25 Single');
GO

-- بُعد التواريخ
IF OBJECT_ID(N'weather_dwh.dim_date', N'U') IS NULL
BEGIN
    CREATE TABLE weather_dwh.dim_date (
        date_key         INT NOT NULL,           -- مثال: 20261210
        full_date        DATE NOT NULL,
        year_num         SMALLINT NOT NULL,
        month_num        TINYINT NOT NULL,
        day_num          TINYINT NOT NULL
    )
    WITH (
        DISTRIBUTION = REPLICATE,
        CLUSTERED COLUMNSTORE INDEX
    );
END;
GO

-- بُعد المحافظات
IF OBJECT_ID(N'weather_dwh.dim_governorate', N'U') IS NULL
BEGIN
    CREATE TABLE weather_dwh.dim_governorate (
        governorate_id   INT NOT NULL,
        governorate      NVARCHAR(100) NOT NULL,
        governorate_ar   NVARCHAR(100) NOT NULL,
        capital          NVARCHAR(100) NOT NULL,
        lat              FLOAT NOT NULL,
        lon              FLOAT NOT NULL
    )
    WITH (
        DISTRIBUTION = REPLICATE,
        CLUSTERED COLUMNSTORE INDEX
    );
END;
GO

-- =====================================================================
-- 3) جداول الحقائق (Gold Facts - Star Schema)
-- ملاحظة: العلاقات والـ Keys تُدار عبر خط أنابيب التحميل (ETL)
-- =====================================================================

-- جدول الحقيقة الرئيسي: مقارنة التنبؤ بالفعلي
IF OBJECT_ID(N'weather_dwh.fact_forecast_vs_actual', N'U') IS NULL
BEGIN
    CREATE TABLE weather_dwh.fact_forecast_vs_actual (
        forecast_fact_id  BIGINT IDENTITY(1,1) NOT NULL,
        governorate_id    INT NOT NULL,
        model_id          INT NOT NULL,
        run_date_key      INT NOT NULL,
        forecast_date_key INT NOT NULL,
        temp_max_fc       FLOAT NULL,
        temp_min_fc       FLOAT NULL,
        temp_max_act      FLOAT NULL,
        temp_min_act      FLOAT NULL,
        abs_err_max       FLOAT NULL,
        abs_err_min       FLOAT NULL
    )
    WITH (
        DISTRIBUTION = HASH(governorate_id),
        CLUSTERED COLUMNSTORE INDEX
    );
END;
GO

-- جدول الحقيقة اليومي للدرجات الفعلية
IF OBJECT_ID(N'weather_dwh.fact_actual_daily', N'U') IS NULL
BEGIN
    CREATE TABLE weather_dwh.fact_actual_daily (
        actual_fact_id    BIGINT IDENTITY(1,1) NOT NULL,
        governorate_id    INT NOT NULL,
        actual_date_key   INT NOT NULL,
        temp_max          FLOAT NULL,
        temp_min          FLOAT NULL
    )
    WITH (
        DISTRIBUTION = HASH(governorate_id),
        CLUSTERED COLUMNSTORE INDEX
    );
END;
GO

-- جدول حقيقة مجمّع لدقة النماذج
IF OBJECT_ID(N'weather_dwh.fact_model_accuracy', N'U') IS NULL
BEGIN
    CREATE TABLE weather_dwh.fact_model_accuracy (
        accuracy_id       BIGINT IDENTITY(1,1) NOT NULL,
        model_id          INT NOT NULL,
        mae_temp_max      FLOAT NULL,
        mae_temp_min      FLOAT NULL,
        samples_count     INT NULL
    )
    WITH (
        DISTRIBUTION = REPLICATE,
        CLUSTERED COLUMNSTORE INDEX
    );
END;
GO

-- =====================================================================
-- 4) جدول سجل التحميل (ETL Log)
-- =====================================================================
IF OBJECT_ID(N'weather_dwh.etl_load_log', N'U') IS NULL
BEGIN
    CREATE TABLE weather_dwh.etl_load_log (
        log_id           BIGINT IDENTITY(1,1) NOT NULL,
        pipeline_run_id  NVARCHAR(64) NOT NULL,
        target_schema    NVARCHAR(64) NOT NULL,
        table_name       NVARCHAR(128) NOT NULL,
        rows_loaded      INT NULL,
        status           NVARCHAR(16) NOT NULL,
        message          NVARCHAR(500) NULL,
        started_at       DATETIME2 NOT NULL,
        finished_at      DATETIME2 NOT NULL
    )
    WITH (
        DISTRIBUTION = ROUND_ROBIN,
        HEAP
    );
END;
GO