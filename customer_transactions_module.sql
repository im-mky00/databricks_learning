-- Enterprise Data Warehouse Schema
-- Database: AnalyticsDB_Prod
-- Environment: Production
-- Version: 2.1.0
-- Last Modified: 2026-12-03

USE AnalyticsDB_Prod;
GO

-- =====================================================
-- SCHEMA CREATION
-- =====================================================

CREATE SCHEMA dw AUTHORIZATION dbo;
CREATE SCHEMA stg AUTHORIZATION dbo;
CREATE SCHEMA audit AUTHORIZATION dbo;
GO

-- =====================================================
-- DIMENSION TABLES
-- =====================================================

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

CREATE NONCLUSTERED INDEX idx_dim_customer_email ON dw.dim_customer(email_address);
CREATE NONCLUSTERED INDEX idx_dim_customer_active ON dw.dim_customer(is_active, customer_key);
CREATE NONCLUSTERED INDEX idx_dim_product_category ON dw.dim_product(product_category, product_key);
CREATE NONCLUSTERED INDEX idx_dim_product_active ON dw.dim_product(is_active, product_key);

CREATE NONCLUSTERED INDEX idx_fact_sales_date ON dw.fact_sales(date_key);
CREATE NONCLUSTERED INDEX idx_fact_sales_customer ON dw.fact_sales(customer_key);
CREATE NONCLUSTERED INDEX idx_fact_sales_product ON dw.fact_sales(product_key);
CREATE NONCLUSTERED INDEX idx_fact_sales_location ON dw.fact_sales(location_key);
CREATE NONCLUSTERED INDEX idx_fact_sales_status ON dw.fact_sales(order_status);
CREATE NONCLUSTERED INDEX idx_fact_sales_date_customer ON dw.fact_sales(date_key, customer_key);

CREATE NONCLUSTERED INDEX idx_fact_inventory_date ON dw.fact_inventory(date_key);
CREATE NONCLUSTERED INDEX idx_fact_inventory_product ON dw.fact_inventory(product_key);
CREATE NONCLUSTERED INDEX idx_fact_inventory_location ON dw.fact_inventory(location_key);

CREATE NONCLUSTERED INDEX idx_stg_customer_source ON stg.stg_customer_load(source_customer_id);
CREATE NONCLUSTERED INDEX idx_stg_customer_processed ON stg.stg_customer_load(is_processed);
CREATE NONCLUSTERED INDEX idx_stg_product_source ON stg.stg_product_load(source_product_id);
CREATE NONCLUSTERED INDEX idx_stg_product_processed ON stg.stg_product_load(is_processed);

CREATE NONCLUSTERED INDEX idx_audit_log_date ON audit.audit_log(execution_date);
CREATE NONCLUSTERED INDEX idx_audit_log_table ON audit.audit_log(table_name);

GO

-- =====================================================
-- VIEWS
-- =====================================================

CREATE VIEW dw.v_top_customers_by_revenue AS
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

CREATE VIEW dw.v_product_sales_summary AS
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

CREATE VIEW dw.v_inventory_status AS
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

CREATE PROCEDURE dw.usp_get_customer_sales_summary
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
        INSERT INTO audit.audit_log (table_name, operation_type, executed_by, execution_date, status, error_message)
        VALUES ('dim_customer', 'SELECT', SYSTEM_USER, GETDATE(), 'FAILED', ERROR_MESSAGE());
        THROW;
    END CATCH
END;
GO

CREATE PROCEDURE dw.usp_get_product_sales_by_date_range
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
        INSERT INTO audit.audit_log (table_name, operation_type, executed_by, execution_date, status, error_message)
        VALUES ('fact_sales', 'SELECT', SYSTEM_USER, GETDATE(), 'FAILED', ERROR_MESSAGE());
        THROW;
    END CATCH
END;
GO

CREATE PROCEDURE dw.usp_insert_customer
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
    BEGIN TRY
        BEGIN TRANSACTION;
        
        IF EXISTS (SELECT 1 FROM dw.dim_customer WHERE customer_id = @SourceCustomerId AND source_system = @SourceSystem)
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
        
        INSERT INTO audit.audit_log (table_name, operation_type, affected_rows, executed_by, execution_date, status, source_system)
        VALUES ('dim_customer', 'INSERT', 1, SYSTEM_USER, GETDATE(), 'SUCCESS', @SourceSystem);
        
        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        ROLLBACK TRANSACTION;
        INSERT INTO audit.audit_log (table_name, operation_type, executed_by, execution_date, status, error_message, source_system)
        VALUES ('dim_customer', 'INSERT', SYSTEM_USER, GETDATE(), 'FAILED', ERROR_MESSAGE(), @SourceSystem);
        THROW;
    END CATCH
END;
GO

CREATE PROCEDURE dw.usp_update_product_price
    @ProductKey INT,
    @NewUnitPrice DECIMAL(12, 2),
    @ChangeReason NVARCHAR(500)
AS
BEGIN
    SET NOCOUNT ON;
    BEGIN TRY
        BEGIN TRANSACTION;
        
        IF @NewUnitPrice < 0
        BEGIN
            RAISERROR('Product price cannot be negative.', 16, 1);
        END
        
        DECLARE @OldPrice DECIMAL(12, 2);
        SELECT @OldPrice = unit_price FROM dw.dim_product WHERE product_key = @ProductKey;
        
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
        
        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        ROLLBACK TRANSACTION;
        THROW;
    END CATCH
END;
GO

-- =====================================================
-- DATABASE CONFIGURATION
-- =====================================================

ALTER DATABASE AnalyticsDB_Prod SET RECOVERY FULL;
ALTER DATABASE AnalyticsDB_Prod SET MULTI_USER;

GO
