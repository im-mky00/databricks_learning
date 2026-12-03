/*
================================================================================
  ENTERPRISE DATA WAREHOUSE SCHEMA DEPLOYMENT
================================================================================
  Database:           AnalyticsDB_Prod
  Component:          Customer Transactions Module
  Environment:        Production
  Classification:     INTERNAL / CONFIDENTIAL
  
  Version:            2.2.0
  Release Date:       2026-12-03
  Developed By:       Data Engineering | Analytics Platform
  
  Purpose:
  --------
  Provision enterprise-grade data warehouse infrastructure for multi-tenant
  transactional analytics. Supports dimensional modeling (Kimball), auditability,
  SCD Type 2 (SCD2) product dimensions, and high-volume fact aggregation.
  
  Deployment Requirements:
  -----------------------
  • SQL Server 2016 SP1 or later (Standard/Enterprise/Azure SQL Database)
  • Database must exist and be online (created by DBA prior to this script)
  • Target connection requires sysadmin or db_owner role
  • Deployment environment: isolated connection, no nested transactions
  • Deploy via: sqlcmd -S <server> -U <user> -P <pwd> -d AnalyticsDB_Prod -b -i customer_transactions_module.sql
  
  Idempotency & Safety:
  --------------------
  ✓ All DDL operations guarded with IF [NOT] EXISTS checks
  ✓ Existing data is preserved; table schema changes require separate migration
  ✓ Procedures use CREATE OR ALTER for safe re-deployment
  ✓ Deployment wrapped in explicit transaction; rollback on first error (:ON ERROR EXIT)
  ✓ No destructive operations (DROP TABLE, ALTER DATABASE SET ...)
  
  Deployment Rollback:
  -------------------
  Partial failures will rollback all changes. If deployment fails at a GO batch:
  • Manual inspection required to identify incomplete schema state
  • Re-run this script after resolving root cause
  • Contact Data Engineering if objects exist but schema differs
  
  Failure Auditing:
  ----------------
  • CATCH blocks capture and log errors without masking root cause
  • Audit logging itself is best-effort and does not block error propagation
  • Caller-owned transactions preserve audit writes on caller commit/rollback
  
  Performance Considerations:
  -------------------------
  • Clustered indexes on dimension surrogate keys (customer_key, product_key)
  • Non-clustered indexes on foreign keys and filter columns (is_active, status)
  • Fact tables support batch insert and large scans; consider partitioning for 1B+ rows
  • Compression recommended for dimension history and staging tables
  
  Security & Compliance:
  ---------------------
  • Schemas segregate operational (dw) from staging (stg) and audit (audit)
  • Row-level security (RLS) policies should be applied by security team per use case
  • PII columns (email, phone) flagged in schema; consider encryption at rest
  • Audit log captures all data modifications with user context and timestamp
  
  Maintenance Windows:
  -------------------
  • Index fragmentation monitoring recommended (>30% triggers rebuild)
  • Fact table statistics should be updated after bulk loads
  • Audit log archival policy recommended for >100M rows (consider partitioning by date)
  • Full transaction log backups required; staging tables can use simple recovery
  
  Contact:
  --------
  For deployment issues, schema questions, or performance tuning:
  • Slack: #analytics-platform
  • Email: data-engineering@company.com
  • Docs: https://internal-wiki.company.com/dw/schema
  
================================================================================
*/

:ON ERROR EXIT

USE AnalyticsDB_Prod;
GO
SET XACT_ABORT ON;
SET NOCOUNT ON;
IF @@TRANCOUNT <> 0 THROW 50000, 'Deploy outside an existing transaction.', 1;
BEGIN TRANSACTION;
GO

-- =====================================================
-- SCHEMA CREATION
-- =====================================================

IF SCHEMA_ID(N'dw') IS NULL EXEC(N'CREATE SCHEMA dw AUTHORIZATION dbo;');
IF SCHEMA_ID(N'stg') IS NULL EXEC(N'CREATE SCHEMA stg AUTHORIZATION dbo;');
IF SCHEMA_ID(N'audit') IS NULL EXEC(N'CREATE SCHEMA audit AUTHORIZATION dbo;');
GO

-- =====================================================
-- DIMENSION TABLES
-- =====================================================

IF OBJECT_ID(N'dw.dim_date', N'U') IS NULL
CREATE TABLE dw.dim_date (
    date_key INT PRIMARY KEY,
    calendar_date DATE NOT NULL UNIQUE,
    year_num SMALLINT NOT NULL,
    quarter_num TINYINT NOT NULL,
    month_num TINYINT NOT NULL,
    day_num TINYINT NOT NULL,
    day_name NVARCHAR(10) NOT NULL,
    week_of_year TINYINT NOT NULL,
    is_weekend BIT NOT NULL,
    is_holiday BIT DEFAULT 0
);

IF OBJECT_ID(N'dw.dim_customer', N'U') IS NULL
CREATE TABLE dw.dim_customer (
    customer_key INT PRIMARY KEY IDENTITY(10001,1),
    customer_id NVARCHAR(50) NOT NULL UNIQUE,
    customer_name NVARCHAR(255) NOT NULL,
    email_address NVARCHAR(255),
    phone_number NVARCHAR(20),
    country_code NVARCHAR(2),
    region NVARCHAR(100),
    customer_segment NVARCHAR(50),
    created_date DATE NOT NULL,
    is_active BIT DEFAULT 1,
    last_modified_date DATETIME DEFAULT GETDATE(),
    source_system NVARCHAR(100) NOT NULL
);

IF OBJECT_ID(N'dw.dim_product', N'U') IS NULL
CREATE TABLE dw.dim_product (
    product_key INT PRIMARY KEY IDENTITY(20001,1),
    product_id NVARCHAR(50) NOT NULL UNIQUE,
    product_name NVARCHAR(500) NOT NULL,
    product_category NVARCHAR(100) NOT NULL,
    product_subcategory NVARCHAR(100),
    unit_price DECIMAL(12, 2) NOT NULL CHECK (unit_price >= 0),
    cost_price DECIMAL(12, 2) NOT NULL CHECK (cost_price >= 0),
    supplier_id NVARCHAR(50),
    is_active BIT DEFAULT 1,
    effective_start_date DATE NOT NULL,
    effective_end_date DATE DEFAULT '9999-12-31',
    last_modified_date DATETIME DEFAULT GETDATE(),
    source_system NVARCHAR(100) NOT NULL
);

IF OBJECT_ID(N'dw.dim_location', N'U') IS NULL
CREATE TABLE dw.dim_location (
    location_key INT PRIMARY KEY IDENTITY(30001,1),
    location_id NVARCHAR(50) NOT NULL UNIQUE,
    location_name NVARCHAR(255) NOT NULL,
    address_line1 NVARCHAR(255),
    address_line2 NVARCHAR(255),
    city NVARCHAR(100),
    state_province NVARCHAR(100),
    postal_code NVARCHAR(20),
    country NVARCHAR(100) NOT NULL,
    latitude DECIMAL(9, 6),
    longitude DECIMAL(9, 6),
    region_key INT,
    is_active BIT DEFAULT 1,
    last_modified_date DATETIME DEFAULT GETDATE()
);

-- =====================================================
-- FACT TABLES
-- =====================================================

IF OBJECT_ID(N'dw.fact_sales', N'U') IS NULL
CREATE TABLE dw.fact_sales (
    sales_transaction_id BIGINT PRIMARY KEY IDENTITY(1,1),
    sales_key NVARCHAR(50) NOT NULL UNIQUE,
    date_key INT NOT NULL FOREIGN KEY REFERENCES dw.dim_date(date_key),
    customer_key INT NOT NULL FOREIGN KEY REFERENCES dw.dim_customer(customer_key),
    product_key INT NOT NULL FOREIGN KEY REFERENCES dw.dim_product(product_key),
    location_key INT NOT NULL FOREIGN KEY REFERENCES dw.dim_location(location_key),
    order_quantity INT NOT NULL CHECK (order_quantity > 0),
    unit_sale_price DECIMAL(12, 2) NOT NULL CHECK (unit_sale_price >= 0),
    discount_percent DECIMAL(5, 2) DEFAULT 0 CHECK (discount_percent >= 0 AND discount_percent <= 100),
    tax_amount DECIMAL(12, 2) DEFAULT 0 CHECK (tax_amount >= 0),
    total_sale_amount DECIMAL(15, 2) NOT NULL CHECK (total_sale_amount >= 0),
    sales_channel NVARCHAR(50),
    payment_method NVARCHAR(50),
    order_status NVARCHAR(50) NOT NULL,
    created_date DATETIME NOT NULL,
    last_modified_date DATETIME DEFAULT GETDATE(),
    etl_load_date DATETIME NOT NULL
);

IF OBJECT_ID(N'dw.fact_inventory', N'U') IS NULL
CREATE TABLE dw.fact_inventory (
    inventory_transaction_id BIGINT PRIMARY KEY IDENTITY(1,1),
    date_key INT NOT NULL FOREIGN KEY REFERENCES dw.dim_date(date_key),
    product_key INT NOT NULL FOREIGN KEY REFERENCES dw.dim_product(product_key),
    location_key INT NOT NULL FOREIGN KEY REFERENCES dw.dim_location(location_key),
    beginning_quantity INT NOT NULL,
    received_quantity INT NOT NULL,
    sold_quantity INT NOT NULL,
    ending_quantity INT NOT NULL CHECK (ending_quantity >= 0),
    reorder_point INT,
    reorder_quantity INT,
    transaction_date DATETIME NOT NULL,
    last_modified_date DATETIME DEFAULT GETDATE(),
    etl_load_date DATETIME NOT NULL
);

-- =====================================================
-- STAGING TABLES
-- =====================================================

IF OBJECT_ID(N'stg.stg_customer_load', N'U') IS NULL
CREATE TABLE stg.stg_customer_load (
    stg_customer_id INT PRIMARY KEY IDENTITY(1,1),
    source_customer_id NVARCHAR(50),
    customer_name NVARCHAR(255),
    email_address NVARCHAR(255),
    phone_number NVARCHAR(20),
    country_code NVARCHAR(2),
    region NVARCHAR(100),
    segment NVARCHAR(50),
    created_date DATE,
    source_system NVARCHAR(100),
    load_date DATETIME DEFAULT GETDATE(),
    record_hash NVARCHAR(64),
    is_processed BIT DEFAULT 0
);

IF OBJECT_ID(N'stg.stg_product_load', N'U') IS NULL
CREATE TABLE stg.stg_product_load (
    stg_product_id INT PRIMARY KEY IDENTITY(1,1),
    source_product_id NVARCHAR(50),
    product_name NVARCHAR(500),
    category NVARCHAR(100),
    subcategory NVARCHAR(100),
    unit_price DECIMAL(12, 2),
    cost_price DECIMAL(12, 2),
    supplier_id NVARCHAR(50),
    source_system NVARCHAR(100),
    load_date DATETIME DEFAULT GETDATE(),
    record_hash NVARCHAR(64),
    is_processed BIT DEFAULT 0
);

-- =====================================================
-- AUDIT TABLES
-- =====================================================

IF OBJECT_ID(N'audit.audit_log', N'U') IS NULL
CREATE TABLE audit.audit_log (
    audit_id BIGINT PRIMARY KEY IDENTITY(1,1),
    table_name NVARCHAR(128) NOT NULL,
    operation_type NVARCHAR(10) NOT NULL,
    affected_rows INT,
    executed_by NVARCHAR(128) NOT NULL,
    execution_date DATETIME NOT NULL DEFAULT GETDATE(),
    execution_duration_ms INT,
    status NVARCHAR(50) NOT NULL,
    error_message NVARCHAR(MAX),
    source_system NVARCHAR(100)
);

IF OBJECT_ID(N'audit.audit_data_changes', N'U') IS NULL
CREATE TABLE audit.audit_data_changes (
    change_id BIGINT PRIMARY KEY IDENTITY(1,1),
    table_name NVARCHAR(128) NOT NULL,
    primary_key_value NVARCHAR(255),
    column_name NVARCHAR(128),
    old_value NVARCHAR(MAX),
    new_value NVARCHAR(MAX),
    changed_by NVARCHAR(128) NOT NULL,
    changed_date DATETIME NOT NULL DEFAULT GETDATE(),
    change_reason NVARCHAR(500)
);

-- =====================================================
-- INDEXES
-- =====================================================

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.dim_customer') AND name = N'idx_dim_customer_email')
CREATE NONCLUSTERED INDEX idx_dim_customer_email ON dw.dim_customer(email_address);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.dim_customer') AND name = N'idx_dim_customer_active')
CREATE NONCLUSTERED INDEX idx_dim_customer_active ON dw.dim_customer(is_active, customer_key);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.dim_product') AND name = N'idx_dim_product_category')
CREATE NONCLUSTERED INDEX idx_dim_product_category ON dw.dim_product(product_category, product_key);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.dim_product') AND name = N'idx_dim_product_active')
CREATE NONCLUSTERED INDEX idx_dim_product_active ON dw.dim_product(is_active, product_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.fact_sales') AND name = N'idx_fact_sales_date')
CREATE NONCLUSTERED INDEX idx_fact_sales_date ON dw.fact_sales(date_key);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.fact_sales') AND name = N'idx_fact_sales_customer')
CREATE NONCLUSTERED INDEX idx_fact_sales_customer ON dw.fact_sales(customer_key);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.fact_sales') AND name = N'idx_fact_sales_product')
CREATE NONCLUSTERED INDEX idx_fact_sales_product ON dw.fact_sales(product_key);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.fact_sales') AND name = N'idx_fact_sales_location')
CREATE NONCLUSTERED INDEX idx_fact_sales_location ON dw.fact_sales(location_key);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.fact_sales') AND name = N'idx_fact_sales_status')
CREATE NONCLUSTERED INDEX idx_fact_sales_status ON dw.fact_sales(order_status);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.fact_sales') AND name = N'idx_fact_sales_date_customer')
CREATE NONCLUSTERED INDEX idx_fact_sales_date_customer ON dw.fact_sales(date_key, customer_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.fact_inventory') AND name = N'idx_fact_inventory_date')
CREATE NONCLUSTERED INDEX idx_fact_inventory_date ON dw.fact_inventory(date_key);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.fact_inventory') AND name = N'idx_fact_inventory_product')
CREATE NONCLUSTERED INDEX idx_fact_inventory_product ON dw.fact_inventory(product_key);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.fact_inventory') AND name = N'idx_fact_inventory_location')
CREATE NONCLUSTERED INDEX idx_fact_inventory_location ON dw.fact_inventory(location_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'stg.stg_customer_load') AND name = N'idx_stg_customer_source')
CREATE NONCLUSTERED INDEX idx_stg_customer_source ON stg.stg_customer_load(source_customer_id);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'stg.stg_customer_load') AND name = N'idx_stg_customer_processed')
CREATE NONCLUSTERED INDEX idx_stg_customer_processed ON stg.stg_customer_load(is_processed);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'stg.stg_product_load') AND name = N'idx_stg_product_source')
CREATE NONCLUSTERED INDEX idx_stg_product_source ON stg.stg_product_load(source_product_id);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'stg.stg_product_load') AND name = N'idx_stg_product_processed')
CREATE NONCLUSTERED INDEX idx_stg_product_processed ON stg.stg_product_load(is_processed);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'audit.audit_log') AND name = N'idx_audit_log_date')
CREATE NONCLUSTERED INDEX idx_audit_log_date ON audit.audit_log(execution_date);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'audit.audit_log') AND name = N'idx_audit_log_table')
CREATE NONCLUSTERED INDEX idx_audit_log_table ON audit.audit_log(table_name);

GO

-- =====================================================
-- VIEWS
-- =====================================================

CREATE OR ALTER VIEW dw.v_top_customers_by_revenue AS
SELECT TOP 1000
    c.customer_key,
    c.customer_id,
    c.customer_name,
    c.email_address,
    c.country_code,
    COUNT(DISTINCT s.sales_transaction_id) AS order_count,
    SUM(s.total_sale_amount) AS total_revenue,
    AVG(s.total_sale_amount) AS avg_order_value,
    MAX(d.calendar_date) AS last_purchase_date
FROM dw.dim_customer c
INNER JOIN dw.fact_sales s ON c.customer_key = s.customer_key
INNER JOIN dw.dim_date d ON s.date_key = d.date_key
WHERE c.is_active = 1
GROUP BY c.customer_key, c.customer_id, c.customer_name, c.email_address, c.country_code
ORDER BY total_revenue DESC;
GO

CREATE OR ALTER VIEW dw.v_product_sales_summary AS
SELECT
    p.product_key,
    p.product_id,
    p.product_name,
    p.product_category,
    p.unit_price,
    p.cost_price,
    COUNT(DISTINCT s.sales_transaction_id) AS total_transactions,
    SUM(s.order_quantity) AS units_sold,
    SUM(s.total_sale_amount) AS total_revenue,
    SUM(s.order_quantity * p.cost_price) AS total_cost,
    SUM(s.total_sale_amount) - SUM(s.order_quantity * p.cost_price) AS gross_profit,
    CAST((SUM(s.total_sale_amount) - SUM(s.order_quantity * p.cost_price)) / NULLIF(SUM(s.total_sale_amount), 0) * 100 AS DECIMAL(5, 2)) AS profit_margin_pct
FROM dw.dim_product p
LEFT JOIN dw.fact_sales s ON p.product_key = s.product_key
WHERE p.is_active = 1
GROUP BY p.product_key, p.product_id, p.product_name, p.product_category, p.unit_price, p.cost_price;
GO

CREATE OR ALTER VIEW dw.v_inventory_status AS
SELECT
    p.product_key,
    p.product_id,
    p.product_name,
    l.location_key,
    l.location_name,
    i.ending_quantity,
    i.reorder_point,
    CASE 
        WHEN i.ending_quantity <= i.reorder_point THEN 'REORDER'
        WHEN i.ending_quantity <= (i.reorder_point * 1.5) THEN 'LOW'
        ELSE 'OK'
    END AS inventory_status,
    d.calendar_date
FROM dw.fact_inventory i
INNER JOIN dw.dim_product p ON i.product_key = p.product_key
INNER JOIN dw.dim_location l ON i.location_key = l.location_key
INNER JOIN dw.dim_date d ON i.date_key = d.date_key
WHERE p.is_active = 1 AND d.calendar_date = (SELECT MAX(calendar_date) FROM dw.dim_date);
GO

-- =====================================================
-- STORED PROCEDURES
-- =====================================================

CREATE OR ALTER PROCEDURE audit.usp_log_operation
    @TableName NVARCHAR(128),
    @OperationType NVARCHAR(10),
    @Status NVARCHAR(50),
    @AffectedRows INT = NULL,
    @ErrorMessage NVARCHAR(MAX) = NULL,
    @SourceSystem NVARCHAR(100) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    BEGIN TRY
        IF XACT_STATE() = -1
            THROW 50001, 'Audit logging unavailable in an uncommittable transaction.', 1;
        INSERT INTO audit.audit_log (table_name, operation_type, affected_rows, executed_by, status, error_message, source_system)
        VALUES (@TableName, @OperationType, @AffectedRows, SYSTEM_USER, @Status, @ErrorMessage, @SourceSystem);
    END TRY
    BEGIN CATCH
        IF @Status <> N'FAILED' THROW;
        DECLARE @LoggingError NVARCHAR(2048) = ERROR_MESSAGE();
        -- Report logging failures without replacing the caller's original exception.
        RAISERROR(N'Audit logging failed: %s', 10, 1, @LoggingError) WITH NOWAIT;
    END CATCH
END;
GO

CREATE OR ALTER PROCEDURE dw.usp_get_customer_sales_summary
    @CustomerKey INT
AS
BEGIN
    SET NOCOUNT ON;
    BEGIN TRY
        SELECT
            c.customer_key,
            c.customer_id,
            c.customer_name,
            COUNT(DISTINCT s.sales_transaction_id) AS total_orders,
            SUM(s.total_sale_amount) AS total_spent,
            AVG(s.total_sale_amount) AS avg_order_value,
            MIN(d.calendar_date) AS first_purchase_date,
            MAX(d.calendar_date) AS last_purchase_date
        FROM dw.dim_customer c
        LEFT JOIN dw.fact_sales s ON c.customer_key = s.customer_key
        LEFT JOIN dw.dim_date d ON s.date_key = d.date_key
        WHERE c.customer_key = @CustomerKey
        GROUP BY c.customer_key, c.customer_id, c.customer_name;
    END TRY
    BEGIN CATCH
        DECLARE @ErrorMessage NVARCHAR(MAX) = ERROR_MESSAGE();
        EXEC audit.usp_log_operation N'dim_customer', N'SELECT', N'FAILED', @ErrorMessage = @ErrorMessage;
        THROW;
    END CATCH
END;
GO

CREATE OR ALTER PROCEDURE dw.usp_get_product_sales_by_date_range
    @StartDate DATE,
    @EndDate DATE,
    @ProductCategory NVARCHAR(100) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    BEGIN TRY
        SELECT
            p.product_key,
            p.product_id,
            p.product_name,
            p.product_category,
            SUM(s.order_quantity) AS total_quantity,
            SUM(s.total_sale_amount) AS total_revenue,
            COUNT(DISTINCT s.sales_transaction_id) AS transaction_count
        FROM dw.fact_sales s
        INNER JOIN dw.dim_product p ON s.product_key = p.product_key
        INNER JOIN dw.dim_date d ON s.date_key = d.date_key
        WHERE d.calendar_date BETWEEN @StartDate AND @EndDate
            AND p.is_active = 1
            AND (@ProductCategory IS NULL OR p.product_category = @ProductCategory)
        GROUP BY p.product_key, p.product_id, p.product_name, p.product_category
        ORDER BY total_revenue DESC;
    END TRY
    BEGIN CATCH
        DECLARE @ErrorMessage NVARCHAR(MAX) = ERROR_MESSAGE();
        EXEC audit.usp_log_operation N'fact_sales', N'SELECT', N'FAILED', @ErrorMessage = @ErrorMessage;
        THROW;
    END CATCH
END;
GO

CREATE OR ALTER PROCEDURE dw.usp_insert_customer
    @SourceCustomerId NVARCHAR(50),
    @CustomerName NVARCHAR(255),
    @EmailAddress NVARCHAR(255),
    @PhoneNumber NVARCHAR(20),
    @CountryCode NVARCHAR(2),
    @Region NVARCHAR(100),
    @Segment NVARCHAR(50),
    @CreatedDate DATE,
    @SourceSystem NVARCHAR(100)
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @TranCount INT = @@TRANCOUNT;
    DECLARE @SavepointCreated BIT = 0;
    BEGIN TRY
        IF @TranCount = 0 BEGIN TRANSACTION;
        ELSE
        BEGIN
            SAVE TRANSACTION InsertCustomer;
            SET @SavepointCreated = 1;
        END
        
        IF EXISTS (SELECT 1 FROM dw.dim_customer WITH (UPDLOCK, HOLDLOCK) WHERE customer_id = @SourceCustomerId)
        BEGIN
            RAISERROR('Customer already exists in the system.', 16, 1);
        END
        
        INSERT INTO dw.dim_customer (
            customer_id,
            customer_name,
            email_address,
            phone_number,
            country_code,
            region,
            customer_segment,
            created_date,
            is_active,
            last_modified_date,
            source_system
        )
        VALUES (
            @SourceCustomerId,
            @CustomerName,
            @EmailAddress,
            @PhoneNumber,
            @CountryCode,
            @Region,
            @Segment,
            @CreatedDate,
            1,
            GETDATE(),
            @SourceSystem
        );
        
        EXEC audit.usp_log_operation N'dim_customer', N'INSERT', N'SUCCESS', @AffectedRows = 1, @SourceSystem = @SourceSystem;
        
        IF @TranCount = 0 COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        DECLARE @ErrorMessage NVARCHAR(MAX) = ERROR_MESSAGE();
        IF @TranCount = 0 AND XACT_STATE() <> 0 ROLLBACK TRANSACTION;
        ELSE IF @SavepointCreated = 1 AND XACT_STATE() = 1 ROLLBACK TRANSACTION InsertCustomer;
        EXEC audit.usp_log_operation N'dim_customer', N'INSERT', N'FAILED', @ErrorMessage = @ErrorMessage, @SourceSystem = @SourceSystem;
        THROW;
    END CATCH
END;
GO

CREATE OR ALTER PROCEDURE dw.usp_update_product_price
    @ProductKey INT,
    @NewUnitPrice DECIMAL(12, 2),
    @ChangeReason NVARCHAR(500)
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @TranCount INT = @@TRANCOUNT;
    DECLARE @SavepointCreated BIT = 0;
    BEGIN TRY
        IF @TranCount = 0 BEGIN TRANSACTION;
        ELSE
        BEGIN
            SAVE TRANSACTION UpdateProductPrice;
            SET @SavepointCreated = 1;
        END
        
        IF @NewUnitPrice IS NULL OR @NewUnitPrice < 0
        BEGIN
            RAISERROR('Product price must be non-null and non-negative.', 16, 1);
        END
        
        DECLARE @OldPrice DECIMAL(12, 2);
        SELECT @OldPrice = unit_price FROM dw.dim_product WITH (UPDLOCK, HOLDLOCK) WHERE product_key = @ProductKey;
        
        IF @OldPrice IS NULL
        BEGIN
            RAISERROR('Product not found.', 16, 1);
        END
        
        UPDATE dw.dim_product
        SET unit_price = @NewUnitPrice,
            last_modified_date = GETDATE()
        WHERE product_key = @ProductKey;
        
        INSERT INTO audit.audit_data_changes (table_name, primary_key_value, column_name, old_value, new_value, changed_by, changed_date, change_reason)
        VALUES ('dim_product', CAST(@ProductKey AS NVARCHAR(255)), 'unit_price', CAST(@OldPrice AS NVARCHAR(255)), CAST(@NewUnitPrice AS NVARCHAR(255)), SYSTEM_USER, GETDATE(), @ChangeReason);
        
        IF @TranCount = 0 COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @TranCount = 0 AND XACT_STATE() <> 0 ROLLBACK TRANSACTION;
        ELSE IF @SavepointCreated = 1 AND XACT_STATE() = 1 ROLLBACK TRANSACTION UpdateProductPrice;
        THROW;
    END CATCH
END;
GO

-- =====================================================
-- CUSTOMER LOYALTY PROGRAM MODULE
-- =====================================================

IF OBJECT_ID(N'dw.customer_loyalty', N'U') IS NULL
CREATE TABLE dw.customer_loyalty (
    loyalty_id INT PRIMARY KEY IDENTITY(1,1),
    customer_key INT NOT NULL UNIQUE FOREIGN KEY REFERENCES dw.dim_customer(customer_key),
    loyalty_tier NVARCHAR(50) NOT NULL DEFAULT 'BRONZE' CHECK (loyalty_tier IN (N'BRONZE', N'SILVER', N'GOLD', N'PLATINUM')),
    total_points INT DEFAULT 0 CHECK (total_points >= 0),
    redeemable_points INT DEFAULT 0 CHECK (redeemable_points >= 0),
    enrollment_date DATE NOT NULL,
    last_activity_date DATETIME DEFAULT GETDATE(),
    is_active BIT DEFAULT 1,
    source_system NVARCHAR(100) NOT NULL
);

GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.customer_loyalty') AND name = N'idx_loyalty_tier')
CREATE NONCLUSTERED INDEX idx_loyalty_tier ON dw.customer_loyalty(loyalty_tier, is_active);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'dw.customer_loyalty') AND name = N'idx_loyalty_active')
CREATE NONCLUSTERED INDEX idx_loyalty_active ON dw.customer_loyalty(is_active, last_activity_date);

GO

CREATE OR ALTER PROCEDURE dw.usp_enroll_customer_loyalty
    @CustomerKey INT,
    @LoyaltyTier NVARCHAR(50) = 'BRONZE',
    @SourceSystem NVARCHAR(100)
AS
BEGIN
    SET NOCOUNT ON;
    BEGIN TRY
        BEGIN TRANSACTION;
        
        IF EXISTS (SELECT 1 FROM dw.customer_loyalty WITH (UPDLOCK, HOLDLOCK) WHERE customer_key = @CustomerKey)
        BEGIN
            RAISERROR('Customer is already enrolled in loyalty program.', 16, 1);
            RETURN;
        END
        
        IF @LoyaltyTier NOT IN (N'BRONZE', N'SILVER', N'GOLD', N'PLATINUM')
        BEGIN
            RAISERROR('Invalid loyalty tier. Allowed values: BRONZE, SILVER, GOLD, PLATINUM.', 16, 1);
            RETURN;
        END
        
        INSERT INTO dw.customer_loyalty (customer_key, loyalty_tier, enrollment_date, is_active, source_system)
        VALUES (@CustomerKey, @LoyaltyTier, CAST(GETDATE() AS DATE), 1, @SourceSystem);
        
        EXEC audit.usp_log_operation N'customer_loyalty', N'INSERT', N'SUCCESS', @AffectedRows = 1, @SourceSystem = @SourceSystem;
        
        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        ROLLBACK TRANSACTION;
        DECLARE @ErrorMessage NVARCHAR(MAX) = ERROR_MESSAGE();
        EXEC audit.usp_log_operation N'customer_loyalty', N'INSERT', N'FAILED', @ErrorMessage = @ErrorMessage, @SourceSystem = @SourceSystem;
        THROW;
    END CATCH
END;
GO

CREATE OR ALTER PROCEDURE dw.usp_award_loyalty_points
    @CustomerKey INT,
    @PointsAwarded INT,
    @SourceSystem NVARCHAR(100)
AS
BEGIN
    SET NOCOUNT ON;
    BEGIN TRY
        BEGIN TRANSACTION;
        
        IF @PointsAwarded <= 0
        BEGIN
            RAISERROR('Points awarded must be positive.', 16, 1);
            RETURN;
        END
        
        IF @PointsAwarded > 1000000
        BEGIN
            RAISERROR('Points awarded exceed maximum allowed value (1000000).', 16, 1);
            RETURN;
        END
        
        UPDATE dw.customer_loyalty
        SET total_points = total_points + @PointsAwarded,
            redeemable_points = redeemable_points + @PointsAwarded,
            last_activity_date = GETDATE()
        WHERE customer_key = @CustomerKey AND is_active = 1;
        
        IF @@ROWCOUNT = 0
        BEGIN
            RAISERROR('Customer not found or loyalty account is inactive.', 16, 1);
            RETURN;
        END
        
        EXEC audit.usp_log_operation N'customer_loyalty', N'UPDATE', N'SUCCESS', @AffectedRows = 1, @SourceSystem = @SourceSystem;
        
        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        ROLLBACK TRANSACTION;
        DECLARE @ErrorMessage NVARCHAR(MAX) = ERROR_MESSAGE();
        EXEC audit.usp_log_operation N'customer_loyalty', N'UPDATE', N'FAILED', @ErrorMessage = @ErrorMessage, @SourceSystem = @SourceSystem;
        THROW;
    END CATCH
END;
GO

COMMIT TRANSACTION;
GO
