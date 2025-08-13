-- Sample Data Setup for Prefect Demo
-- Creates sample tables with realistic data for transformation demos

-- Create demo schema
CREATE SCHEMA IF NOT EXISTS demo;

-- Source table: Raw sales data
DROP TABLE IF EXISTS demo.raw_sales;
CREATE TABLE demo.raw_sales (
    id SERIAL PRIMARY KEY,
    transaction_date DATE,
    customer_name VARCHAR(100),
    customer_email VARCHAR(100),
    product_name VARCHAR(100),
    product_category VARCHAR(50),
    quantity INTEGER,
    unit_price DECIMAL(10,2),
    sales_region VARCHAR(50),
    sales_rep VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Insert sample sales data
INSERT INTO demo.raw_sales (transaction_date, customer_name, customer_email, product_name, product_category, quantity, unit_price, sales_region, sales_rep) VALUES
('2024-01-15', 'John Smith', 'john.smith@email.com', 'Laptop Pro 15', 'Electronics', 1, 1299.99, 'North', 'Alice Johnson'),
('2024-01-16', 'Sarah Davis', 'sarah.davis@email.com', 'Wireless Mouse', 'Electronics', 2, 29.99, 'North', 'Alice Johnson'),
('2024-01-17', 'Mike Wilson', 'mike.wilson@email.com', 'Office Chair', 'Furniture', 1, 249.99, 'South', 'Bob Miller'),
('2024-01-18', 'Emily Brown', 'emily.brown@email.com', 'Standing Desk', 'Furniture', 1, 399.99, 'West', 'Carol White'),
('2024-01-19', 'David Lee', 'david.lee@email.com', 'Tablet Air', 'Electronics', 1, 599.99, 'East', 'Dan Black'),
('2024-01-20', 'Lisa Garcia', 'lisa.garcia@email.com', 'Bluetooth Headphones', 'Electronics', 1, 149.99, 'North', 'Alice Johnson'),
('2024-01-21', 'Tom Anderson', 'tom.anderson@email.com', 'Monitor 27"', 'Electronics', 2, 299.99, 'South', 'Bob Miller'),
('2024-01-22', 'Amy Taylor', 'amy.taylor@email.com', 'Ergonomic Keyboard', 'Electronics', 1, 89.99, 'West', 'Carol White'),
('2024-01-23', 'Chris Johnson', 'chris.johnson@email.com', 'Bookshelf', 'Furniture', 1, 179.99, 'East', 'Dan Black'),
('2024-01-24', 'Jessica Martinez', 'jessica.martinez@email.com', 'Desk Lamp', 'Furniture', 3, 39.99, 'North', 'Alice Johnson'),
('2024-01-25', 'Kevin Brown', 'kevin.brown@email.com', 'Smartphone Pro', 'Electronics', 1, 899.99, 'South', 'Bob Miller'),
('2024-01-26', 'Maria Rodriguez', 'maria.rodriguez@email.com', 'Coffee Table', 'Furniture', 1, 199.99, 'West', 'Carol White'),
('2024-01-27', 'Steve Davis', 'steve.davis@email.com', 'Webcam HD', 'Electronics', 1, 79.99, 'East', 'Dan Black'),
('2024-01-28', 'Rachel Wilson', 'rachel.wilson@email.com', 'Office Plant', 'Furniture', 2, 24.99, 'North', 'Alice Johnson'),
('2024-01-29', 'Mark Thompson', 'mark.thompson@email.com', 'External Drive', 'Electronics', 1, 119.99, 'South', 'Bob Miller'),
('2024-02-01', 'Jennifer Lee', 'jennifer.lee@email.com', 'Laptop Stand', 'Electronics', 1, 59.99, 'West', 'Carol White'),
('2024-02-02', 'Paul Garcia', 'paul.garcia@email.com', 'File Cabinet', 'Furniture', 1, 129.99, 'East', 'Dan Black'),
('2024-02-03', 'Laura Smith', 'laura.smith@email.com', 'Wireless Charger', 'Electronics', 2, 34.99, 'North', 'Alice Johnson'),
('2024-02-04', 'Robert Johnson', 'robert.johnson@email.com', 'Desk Organizer', 'Furniture', 1, 19.99, 'South', 'Bob Miller'),
('2024-02-05', 'Michelle Davis', 'michelle.davis@email.com', 'Printer All-in-One', 'Electronics', 1, 199.99, 'West', 'Carol White');

-- Source table: Customer information
DROP TABLE IF EXISTS demo.customers;
CREATE TABLE demo.customers (
    customer_id SERIAL PRIMARY KEY,
    customer_name VARCHAR(100),
    email VARCHAR(100) UNIQUE,
    phone VARCHAR(20),
    address VARCHAR(200),
    city VARCHAR(50),
    state VARCHAR(50),
    zip_code VARCHAR(10),
    customer_since DATE,
    customer_tier VARCHAR(20) DEFAULT 'Standard',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Insert customer data
INSERT INTO demo.customers (customer_name, email, phone, address, city, state, zip_code, customer_since, customer_tier) VALUES
('John Smith', 'john.smith@email.com', '555-0101', '123 Main St', 'New York', 'NY', '10001', '2023-06-15', 'Gold'),
('Sarah Davis', 'sarah.davis@email.com', '555-0102', '456 Oak Ave', 'Chicago', 'IL', '60601', '2023-08-20', 'Standard'),
('Mike Wilson', 'mike.wilson@email.com', '555-0103', '789 Pine Rd', 'Houston', 'TX', '77001', '2023-05-10', 'Silver'),
('Emily Brown', 'emily.brown@email.com', '555-0104', '321 Elm St', 'Phoenix', 'AZ', '85001', '2023-09-05', 'Gold'),
('David Lee', 'david.lee@email.com', '555-0105', '654 Cedar Ave', 'Philadelphia', 'PA', '19101', '2023-07-12', 'Standard'),
('Lisa Garcia', 'lisa.garcia@email.com', '555-0106', '987 Birch Ln', 'San Antonio', 'TX', '78201', '2023-04-18', 'Silver'),
('Tom Anderson', 'tom.anderson@email.com', '555-0107', '147 Maple Dr', 'San Diego', 'CA', '92101', '2023-10-22', 'Gold'),
('Amy Taylor', 'amy.taylor@email.com', '555-0108', '258 Willow Way', 'Dallas', 'TX', '75201', '2023-03-30', 'Standard'),
('Chris Johnson', 'chris.johnson@email.com', '555-0109', '369 Poplar St', 'San Jose', 'CA', '95101', '2023-11-14', 'Silver'),
('Jessica Martinez', 'jessica.martinez@email.com', '555-0110', '741 Spruce Ave', 'Austin', 'TX', '73301', '2023-02-28', 'Gold');

-- Destination table: Processed sales analytics
DROP TABLE IF EXISTS demo.sales_analytics;
CREATE TABLE demo.sales_analytics (
    id SERIAL PRIMARY KEY,
    transaction_date DATE,
    customer_id INTEGER,
    customer_name VARCHAR(100),
    customer_tier VARCHAR(20),
    product_category VARCHAR(50),
    total_amount DECIMAL(12,2),
    quantity_sold INTEGER,
    sales_region VARCHAR(50),
    sales_rep VARCHAR(100),
    is_high_value BOOLEAN,
    profit_margin DECIMAL(5,2),
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Destination table: Regional summary
DROP TABLE IF EXISTS demo.regional_summary;
CREATE TABLE demo.regional_summary (
    id SERIAL PRIMARY KEY,
    region VARCHAR(50),
    total_sales DECIMAL(15,2),
    total_transactions INTEGER,
    avg_transaction_value DECIMAL(10,2),
    top_category VARCHAR(50),
    top_sales_rep VARCHAR(100),
    report_date DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Destination table: Product performance
DROP TABLE IF EXISTS demo.product_performance;
CREATE TABLE demo.product_performance (
    id SERIAL PRIMARY KEY,
    product_category VARCHAR(50),
    total_revenue DECIMAL(15,2),
    total_units_sold INTEGER,
    avg_unit_price DECIMAL(10,2),
    unique_customers INTEGER,
    performance_score DECIMAL(5,2),
    report_date DATE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes for better performance
CREATE INDEX idx_raw_sales_date ON demo.raw_sales(transaction_date);
CREATE INDEX idx_raw_sales_category ON demo.raw_sales(product_category);
CREATE INDEX idx_raw_sales_region ON demo.raw_sales(sales_region);
CREATE INDEX idx_customers_email ON demo.customers(email);
CREATE INDEX idx_sales_analytics_date ON demo.sales_analytics(transaction_date);
CREATE INDEX idx_sales_analytics_customer ON demo.sales_analytics(customer_id);

-- Grant permissions
GRANT ALL PRIVILEGES ON SCHEMA demo TO prefect;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA demo TO prefect;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA demo TO prefect;

-- Show sample data
SELECT 'Raw Sales Data' as table_name, count(*) as record_count FROM demo.raw_sales
UNION ALL
SELECT 'Customer Data' as table_name, count(*) as record_count FROM demo.customers;

COMMENT ON SCHEMA demo IS 'Demo schema for Prefect data transformation examples';
COMMENT ON TABLE demo.raw_sales IS 'Source table with raw sales transaction data';
COMMENT ON TABLE demo.customers IS 'Customer master data for enrichment';
COMMENT ON TABLE demo.sales_analytics IS 'Processed sales data with analytics';
COMMENT ON TABLE demo.regional_summary IS 'Regional performance summary';
COMMENT ON TABLE demo.product_performance IS 'Product category performance metrics';