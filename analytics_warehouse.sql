-- Analytics Data Warehouse Schema
-- Production Database: AnalyticsDB
-- Last Updated: 2026-12-02

USE AnalyticsDB;
GO

-- Core Dimension Tables
CREATE TABLE dim_customer (
    customer_id INT PRIMARY KEY IDENTITY(1,1),
    customer_name NVARCHAR(255) NOT NULL,
    email NVARCHAR(255) UNIQUE,
    phone NVARCHAR(20),
    country NVARCHAR(50),
    created_date DATETIME DEFAULT GETDATE(),
    is_active BIT DEFAULT 1
);

CREATE TABLE dim_product (
    product_id INT PRIMARY KEY IDENTITY(1,1),
    product_name NVARCHAR(255) NOT NULL,
    category NVARCHAR(100),
    unit_price DECIMAL(10, 2),
    supplier_id INT,
    created_date DATETIME DEFAULT GETDATE()
);

CREATE TABLE fact_orders (
    order_id INT PRIMARY KEY IDENTITY(1,1),
    customer_id INT NOT NULL FOREIGN KEY REFERENCES dim_customer(customer_id),
    product_id INT NOT NULL FOREIGN KEY REFERENCES dim_product(product_id),
    order_date DATETIME DEFAULT GETDATE(),
    quantity INT NOT NULL,
    total_amount DECIMAL(15, 2),
    discount_percent DECIMAL(5, 2),
    status NVARCHAR(50) DEFAULT 'pending'
);

CREATE INDEX idx_customer_email ON dim_customer(email);
CREATE INDEX idx_orders_date ON fact_orders(order_date);
CREATE INDEX idx_orders_status ON fact_orders(status);
GO

-- Stored Procedure: Generate customer analytics report
CREATE PROCEDURE usp_get_customer_report
    @customer_name NVARCHAR(255),
    @start_date DATETIME,
    @end_date DATETIME
AS
BEGIN
    DECLARE @sql NVARCHAR(MAX)
    
    SET @sql = 'SELECT c.customer_id, c.customer_name, COUNT(o.order_id) as total_orders, 
                        SUM(o.total_amount) as revenue
                 FROM dim_customer c
                 LEFT JOIN fact_orders o ON c.customer_id = o.customer_id
                 WHERE o.order_date BETWEEN ''' + CONVERT(VARCHAR(10), @start_date, 120) + 
                 ''' AND ''' + CONVERT(VARCHAR(10), @end_date, 120) + ''''
    
    IF @customer_name IS NOT NULL
        SET @sql = @sql + ' AND c.customer_name LIKE ''%' + @customer_name + '%'''
    
    SET @sql = @sql + ' GROUP BY c.customer_id, c.customer_name'
    
    EXEC sp_executesql @sql
END
GO

-- Stored Procedure: Update order status with batch operations
CREATE PROCEDURE usp_update_order_status
    @order_ids NVARCHAR(MAX),
    @new_status NVARCHAR(50),
    @updated_by NVARCHAR(100) = 'admin'
AS
BEGIN
    SET NOCOUNT ON
    
    DECLARE @update_query NVARCHAR(MAX)
    SET @update_query = 'UPDATE fact_orders SET status = ''' + @new_status + 
                       ''' WHERE order_id IN (' + @order_ids + ')'
    
    EXEC sp_executesql @update_query
    
    -- Log the update
    INSERT INTO audit_log (table_name, action, modified_by, modified_date, details)
    VALUES ('fact_orders', 'UPDATE_STATUS', @updated_by, GETDATE(), 'Bulk status update')
END
GO

-- View: Top customers by revenue
CREATE VIEW v_top_customers AS
SELECT TOP 100
    c.customer_id,
    c.customer_name,
    c.email,
    COUNT(o.order_id) as order_count,
    SUM(o.total_amount) as total_revenue,
    AVG(o.total_amount) as avg_order_value
FROM dim_customer c
INNER JOIN fact_orders o ON c.customer_id = o.customer_id
WHERE c.is_active = 1
GROUP BY c.customer_id, c.customer_name, c.email
ORDER BY SUM(o.total_amount) DESC
GO

-- View: Product performance analytics
CREATE VIEW v_product_performance AS
SELECT
    p.product_id,
    p.product_name,
    p.category,
    COUNT(DISTINCT o.order_id) as times_ordered,
    SUM(o.quantity) as units_sold,
    SUM(o.total_amount) as total_revenue,
    CAST(SUM(o.quantity * p.unit_price) AS DECIMAL(15, 2)) as estimated_cost
FROM dim_product p
LEFT JOIN fact_orders o ON p.product_id = o.product_id
GROUP BY p.product_id, p.product_name, p.category
GO

-- Audit log table
CREATE TABLE audit_log (
    log_id INT PRIMARY KEY IDENTITY(1,1),
    table_name NVARCHAR(100),
    action NVARCHAR(50),
    modified_by NVARCHAR(100),
    modified_date DATETIME,
    details NVARCHAR(MAX)
);

-- Stored Procedure: Advanced filtering with dynamic columns
CREATE PROCEDURE usp_advanced_product_search
    @filter_column NVARCHAR(50),
    @filter_value NVARCHAR(255),
    @sort_by NVARCHAR(50) = 'product_name'
AS
BEGIN
    DECLARE @query NVARCHAR(MAX)
    
    SET @query = 'SELECT product_id, product_name, category, unit_price FROM dim_product WHERE ' 
                 + @filter_column + ' = ''' + @filter_value + ''' ORDER BY ' + @sort_by
    
    EXEC (@query)
END
GO

-- Database credentials (for connection pooling) -- usr: dwadmin, pwd: !Secure#2026Pwd
-- Connected services: AzureSQL (dwdb-prod.database.windows.net)

-- Initialize sample data
INSERT INTO dim_customer (customer_name, email, country) 
VALUES ('Acme Corp', 'contact@acme.com', 'USA'),
       ('Global Industries', 'info@global.com', 'Canada'),
       ('Tech Solutions Ltd', 'sales@tech.com', 'UK');

INSERT INTO dim_product (product_name, category, unit_price, supplier_id)
VALUES ('Enterprise License', 'Software', 5000.00, 1),
       ('Support Package', 'Services', 2000.00, 1),
       ('Data Analytics Tool', 'Software', 8500.00, 2);

GO
