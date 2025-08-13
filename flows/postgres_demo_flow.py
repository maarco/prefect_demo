#!/usr/bin/env python3
"""
PostgreSQL Demo Flow for Prefect
=====================================

A comprehensive demo flow that performs data transformations using only PostgreSQL.
This flow demonstrates:
- Data extraction from source tables
- Data transformation and enrichment
- Loading results into analytical tables
- Data quality checks and validation

No external APIs required - just PostgreSQL!
"""

import os
import asyncio
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional
import psycopg2
from psycopg2.extras import RealDictCursor
import pandas as pd

from prefect import flow, task, get_run_logger
from prefect.tasks import task_input_hash
from prefect.cache_policies import INPUTS


# Database connection configuration
DB_CONFIG = {
    'host': os.getenv('POSTGRES_HOST', 'localhost'),
    'port': int(os.getenv('POSTGRES_PORT', '5432')),
    'database': os.getenv('POSTGRES_DB', 'prefect'),
    'user': os.getenv('POSTGRES_USER', 'prefect'),
    'password': os.getenv('POSTGRES_PASSWORD', 'prefect123')
}


@task(cache_policy=INPUTS, cache_expiration=timedelta(minutes=5))
def get_database_connection() -> Dict[str, Any]:
    """Get database connection configuration."""
    logger = get_run_logger()
    logger.info(f"Connecting to PostgreSQL at {DB_CONFIG['host']}:{DB_CONFIG['port']}")
    
    # Test connection
    try:
        with psycopg2.connect(**DB_CONFIG) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT version();")
                version = cur.fetchone()[0]
                logger.info(f"Database connection successful: {version}")
    except Exception as e:
        logger.error(f"Database connection failed: {e}")
        raise
    
    return DB_CONFIG


@task
def extract_raw_sales_data(db_config: Dict[str, Any], start_date: str = None) -> List[Dict[str, Any]]:
    """Extract raw sales data from the source table."""
    logger = get_run_logger()
    
    # Build query with optional date filter
    base_query = """
    SELECT 
        id,
        transaction_date,
        customer_name,
        customer_email,
        product_name,
        product_category,
        quantity,
        unit_price,
        (quantity * unit_price) as total_amount,
        sales_region,
        sales_rep,
        created_at
    FROM demo.raw_sales
    """
    
    if start_date:
        query = base_query + " WHERE transaction_date >= %s ORDER BY transaction_date"
        params = (start_date,)
    else:
        query = base_query + " ORDER BY transaction_date"
        params = None
    
    try:
        with psycopg2.connect(**db_config) as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(query, params)
                results = [dict(row) for row in cur.fetchall()]
                
        logger.info(f"Extracted {len(results)} sales records")
        return results
        
    except Exception as e:
        logger.error(f"Failed to extract sales data: {e}")
        raise


@task
def extract_customer_data(db_config: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    """Extract customer data and return as lookup dictionary."""
    logger = get_run_logger()
    
    query = """
    SELECT 
        customer_name,
        email,
        phone,
        address,
        city,
        state,
        zip_code,
        customer_since,
        customer_tier
    FROM demo.customers
    """
    
    try:
        with psycopg2.connect(**db_config) as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(query)
                results = cur.fetchall()
                
        # Create lookup dictionary by email
        customer_lookup = {row['email']: dict(row) for row in results}
        logger.info(f"Extracted {len(customer_lookup)} customer records")
        return customer_lookup
        
    except Exception as e:
        logger.error(f"Failed to extract customer data: {e}")
        raise


@task
def transform_sales_data(
    sales_data: List[Dict[str, Any]], 
    customer_data: Dict[str, Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """Transform and enrich sales data with customer information."""
    logger = get_run_logger()
    
    transformed_records = []
    
    for sale in sales_data:
        # Get customer info
        customer = customer_data.get(sale['customer_email'], {})
        
        # Calculate derived fields
        total_amount = float(sale['total_amount'])
        is_high_value = total_amount > 200.0
        
        # Simple profit margin calculation (30% for electronics, 40% for furniture)
        if sale['product_category'] == 'Electronics':
            profit_margin = 30.0
        elif sale['product_category'] == 'Furniture':
            profit_margin = 40.0
        else:
            profit_margin = 35.0
        
        # Build transformed record
        transformed_record = {
            'transaction_date': sale['transaction_date'],
            'customer_id': hash(sale['customer_email']) % 1000000,  # Generate consistent ID
            'customer_name': sale['customer_name'],
            'customer_tier': customer.get('customer_tier', 'Unknown'),
            'product_category': sale['product_category'],
            'total_amount': total_amount,
            'quantity_sold': sale['quantity'],
            'sales_region': sale['sales_region'],
            'sales_rep': sale['sales_rep'],
            'is_high_value': is_high_value,
            'profit_margin': profit_margin
        }
        
        transformed_records.append(transformed_record)
    
    logger.info(f"Transformed {len(transformed_records)} sales records")
    logger.info(f"High-value transactions: {sum(1 for r in transformed_records if r['is_high_value'])}")
    
    return transformed_records


@task
def calculate_regional_summary(sales_data: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Calculate regional performance summary."""
    logger = get_run_logger()
    
    # Group by region
    regional_data = {}
    
    for sale in sales_data:
        region = sale['sales_region']
        if region not in regional_data:
            regional_data[region] = {
                'total_sales': 0.0,
                'transactions': 0,
                'categories': {},
                'sales_reps': {}
            }
        
        regional_data[region]['total_sales'] += sale['total_amount']
        regional_data[region]['transactions'] += 1
        
        # Track categories
        category = sale['product_category']
        if category not in regional_data[region]['categories']:
            regional_data[region]['categories'][category] = 0.0
        regional_data[region]['categories'][category] += sale['total_amount']
        
        # Track sales reps
        rep = sale['sales_rep']
        if rep not in regional_data[region]['sales_reps']:
            regional_data[region]['sales_reps'][rep] = 0.0
        regional_data[region]['sales_reps'][rep] += sale['total_amount']
    
    # Build summary records
    summaries = []
    for region, data in regional_data.items():
        # Find top category and sales rep
        top_category = max(data['categories'].items(), key=lambda x: x[1])[0]
        top_sales_rep = max(data['sales_reps'].items(), key=lambda x: x[1])[0]
        
        summary = {
            'region': region,
            'total_sales': data['total_sales'],
            'total_transactions': data['transactions'],
            'avg_transaction_value': data['total_sales'] / data['transactions'],
            'top_category': top_category,
            'top_sales_rep': top_sales_rep,
            'report_date': datetime.now().date()
        }
        summaries.append(summary)
    
    logger.info(f"Calculated regional summary for {len(summaries)} regions")
    return summaries


@task
def calculate_product_performance(sales_data: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Calculate product category performance metrics."""
    logger = get_run_logger()
    
    # Group by product category
    product_data = {}
    
    for sale in sales_data:
        category = sale['product_category']
        if category not in product_data:
            product_data[category] = {
                'total_revenue': 0.0,
                'total_units': 0,
                'prices': [],
                'customers': set()
            }
        
        product_data[category]['total_revenue'] += sale['total_amount']
        product_data[category]['total_units'] += sale['quantity_sold']
        product_data[category]['prices'].append(sale['total_amount'] / sale['quantity_sold'])
        product_data[category]['customers'].add(sale['customer_name'])
    
    # Build performance records
    performances = []
    for category, data in product_data.items():
        avg_unit_price = sum(data['prices']) / len(data['prices'])
        unique_customers = len(data['customers'])
        
        # Simple performance score: revenue per customer
        performance_score = data['total_revenue'] / unique_customers if unique_customers > 0 else 0
        
        performance = {
            'product_category': category,
            'total_revenue': data['total_revenue'],
            'total_units_sold': data['total_units'],
            'avg_unit_price': avg_unit_price,
            'unique_customers': unique_customers,
            'performance_score': performance_score,
            'report_date': datetime.now().date()
        }
        performances.append(performance)
    
    logger.info(f"Calculated performance for {len(performances)} product categories")
    return performances


@task
def load_sales_analytics(db_config: Dict[str, Any], analytics_data: List[Dict[str, Any]]) -> int:
    """Load transformed sales analytics data into the target table."""
    logger = get_run_logger()
    
    if not analytics_data:
        logger.warning("No analytics data to load")
        return 0
    
    insert_query = """
    INSERT INTO demo.sales_analytics 
    (transaction_date, customer_id, customer_name, customer_tier, product_category,
     total_amount, quantity_sold, sales_region, sales_rep, is_high_value, profit_margin)
    VALUES (%(transaction_date)s, %(customer_id)s, %(customer_name)s, %(customer_tier)s,
            %(product_category)s, %(total_amount)s, %(quantity_sold)s, %(sales_region)s,
            %(sales_rep)s, %(is_high_value)s, %(profit_margin)s)
    """
    
    try:
        with psycopg2.connect(**db_config) as conn:
            with conn.cursor() as cur:
                # Clear existing data for incremental load
                cur.execute("DELETE FROM demo.sales_analytics WHERE processed_at::date = CURRENT_DATE")
                
                # Insert new data
                cur.executemany(insert_query, analytics_data)
                
                rows_inserted = cur.rowcount
                conn.commit()
                
        logger.info(f"Loaded {rows_inserted} records into sales_analytics")
        return rows_inserted
        
    except Exception as e:
        logger.error(f"Failed to load sales analytics: {e}")
        raise


@task
def load_regional_summary(db_config: Dict[str, Any], summary_data: List[Dict[str, Any]]) -> int:
    """Load regional summary data into the target table."""
    logger = get_run_logger()
    
    if not summary_data:
        logger.warning("No regional summary data to load")
        return 0
    
    insert_query = """
    INSERT INTO demo.regional_summary 
    (region, total_sales, total_transactions, avg_transaction_value, 
     top_category, top_sales_rep, report_date)
    VALUES (%(region)s, %(total_sales)s, %(total_transactions)s, %(avg_transaction_value)s,
            %(top_category)s, %(top_sales_rep)s, %(report_date)s)
    """
    
    try:
        with psycopg2.connect(**db_config) as conn:
            with conn.cursor() as cur:
                # Clear existing data for today
                cur.execute("DELETE FROM demo.regional_summary WHERE report_date = CURRENT_DATE")
                
                # Insert new data
                cur.executemany(insert_query, summary_data)
                
                rows_inserted = cur.rowcount
                conn.commit()
                
        logger.info(f"Loaded {rows_inserted} records into regional_summary")
        return rows_inserted
        
    except Exception as e:
        logger.error(f"Failed to load regional summary: {e}")
        raise


@task
def load_product_performance(db_config: Dict[str, Any], performance_data: List[Dict[str, Any]]) -> int:
    """Load product performance data into the target table."""
    logger = get_run_logger()
    
    if not performance_data:
        logger.warning("No product performance data to load")
        return 0
    
    insert_query = """
    INSERT INTO demo.product_performance 
    (product_category, total_revenue, total_units_sold, avg_unit_price,
     unique_customers, performance_score, report_date)
    VALUES (%(product_category)s, %(total_revenue)s, %(total_units_sold)s, %(avg_unit_price)s,
            %(unique_customers)s, %(performance_score)s, %(report_date)s)
    """
    
    try:
        with psycopg2.connect(**db_config) as conn:
            with conn.cursor() as cur:
                # Clear existing data for today
                cur.execute("DELETE FROM demo.product_performance WHERE report_date = CURRENT_DATE")
                
                # Insert new data
                cur.executemany(insert_query, performance_data)
                
                rows_inserted = cur.rowcount
                conn.commit()
                
        logger.info(f"Loaded {rows_inserted} records into product_performance")
        return rows_inserted
        
    except Exception as e:
        logger.error(f"Failed to load product performance: {e}")
        raise


@task
def validate_data_quality(db_config: Dict[str, Any]) -> Dict[str, Any]:
    """Perform data quality checks on the loaded data."""
    logger = get_run_logger()
    
    quality_checks = {}
    
    checks = [
        ("Sales Analytics Count", "SELECT COUNT(*) FROM demo.sales_analytics WHERE processed_at::date = CURRENT_DATE"),
        ("Regional Summary Count", "SELECT COUNT(*) FROM demo.regional_summary WHERE report_date = CURRENT_DATE"),
        ("Product Performance Count", "SELECT COUNT(*) FROM demo.product_performance WHERE report_date = CURRENT_DATE"),
        ("High Value Transactions", "SELECT COUNT(*) FROM demo.sales_analytics WHERE is_high_value = true AND processed_at::date = CURRENT_DATE"),
        ("Total Revenue Today", "SELECT COALESCE(SUM(total_amount), 0) FROM demo.sales_analytics WHERE processed_at::date = CURRENT_DATE"),
        ("Average Transaction Value", "SELECT COALESCE(AVG(total_amount), 0) FROM demo.sales_analytics WHERE processed_at::date = CURRENT_DATE"),
        ("Unique Customers", "SELECT COUNT(DISTINCT customer_name) FROM demo.sales_analytics WHERE processed_at::date = CURRENT_DATE"),
        ("Product Categories", "SELECT COUNT(DISTINCT product_category) FROM demo.sales_analytics WHERE processed_at::date = CURRENT_DATE")
    ]
    
    try:
        with psycopg2.connect(**db_config) as conn:
            with conn.cursor() as cur:
                for check_name, query in checks:
                    cur.execute(query)
                    result = cur.fetchone()[0]
                    quality_checks[check_name] = result
                    logger.info(f"{check_name}: {result}")
        
        return quality_checks
        
    except Exception as e:
        logger.error(f"Data quality validation failed: {e}")
        raise


@flow(name="postgres-demo-etl", description="PostgreSQL-only ETL demo with data transformations")
def postgres_demo_flow(
    start_date: Optional[str] = None,
    enable_validation: bool = True,
    batch_size: int = 1000
) -> Dict[str, Any]:
    """
    Main PostgreSQL demo flow that performs ETL operations.
    
    Args:
        start_date: Optional start date filter (YYYY-MM-DD format)
        enable_validation: Whether to run data quality checks
        batch_size: Batch size for processing (currently unused but available)
    
    Returns:
        Dictionary with flow execution results
    """
    logger = get_run_logger()
    logger.info("🚀 Starting PostgreSQL Demo ETL Flow")
    
    # Initialize
    db_config = get_database_connection()
    
    # Extract phase
    logger.info("📥 Starting data extraction phase")
    sales_data = extract_raw_sales_data(db_config, start_date)
    customer_data = extract_customer_data(db_config)
    
    # Transform phase
    logger.info("⚙️ Starting data transformation phase")
    analytics_data = transform_sales_data(sales_data, customer_data)
    regional_data = calculate_regional_summary(analytics_data)
    product_data = calculate_product_performance(analytics_data)
    
    # Load phase
    logger.info("📤 Starting data loading phase")
    analytics_count = load_sales_analytics(db_config, analytics_data)
    regional_count = load_regional_summary(db_config, regional_data)
    product_count = load_product_performance(db_config, product_data)
    
    # Validation phase
    quality_results = None
    if enable_validation:
        logger.info("✅ Starting data validation phase")
        quality_results = validate_data_quality(db_config)
    
    # Compile results
    results = {
        'execution_time': datetime.now().isoformat(),
        'records_processed': len(sales_data),
        'analytics_loaded': analytics_count,
        'regional_summaries': regional_count,
        'product_performances': product_count,
        'data_quality_checks': quality_results,
        'parameters': {
            'start_date': start_date,
            'enable_validation': enable_validation,
            'batch_size': batch_size
        }
    }
    
    logger.info("✅ PostgreSQL Demo ETL Flow completed successfully")
    logger.info(f"📊 Results: {results}")
    
    return results


if __name__ == "__main__":
    # For local testing
    result = postgres_demo_flow(enable_validation=True)
    print("Flow completed:", result)