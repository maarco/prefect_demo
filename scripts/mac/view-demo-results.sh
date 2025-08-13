#!/bin/bash

# Prefect PostgreSQL Demo Results Viewer for macOS
# This script shows the results of the PostgreSQL demo transformations

set -e  # Exit on any error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
BOLD='\033[1m'
NC='\033[0m' # No Color

echo -e "${BLUE}${BOLD}📊 PostgreSQL Demo Results${NC}"
echo "=========================="

# Check if PostgreSQL is running
if ! docker compose exec -T postgres pg_isready -U prefect -d prefect > /dev/null 2>&1; then
    echo -e "${RED}❌ PostgreSQL is not running. Please run ./demo.sh start first.${NC}"
    exit 1
fi

# Function to run SQL query and display results
run_query() {
    local title="$1"
    local query="$2"
    
    echo ""
    echo -e "${BLUE}${BOLD}$title${NC}"
    echo "$(printf '%.s-' $(seq 1 ${#title}))"
    
    docker compose exec -T postgres psql -U prefect -d prefect -c "$query"
}

# Function to show table with formatting
show_table() {
    local title="$1"
    local query="$2"
    
    echo ""
    echo -e "${BLUE}${BOLD}$title${NC}"
    echo "$(printf '%.s-' $(seq 1 ${#title}))"
    
    # Use psql with better formatting
    docker compose exec -T postgres psql -U prefect -d prefect \
        -c "\pset border 2" \
        -c "\pset format wrapped" \
        -c "$query"
}

# Check if demo schema exists
echo "🔍 Checking demo schema..."
schema_exists=$(docker compose exec -T postgres psql -U prefect -d prefect -t -c "SELECT count(*) FROM information_schema.schemata WHERE schema_name = 'demo';" | tr -d ' ')

if [ "$schema_exists" -eq 0 ]; then
    echo -e "${RED}❌ Demo schema not found. Please run ./scripts/mac/setup-postgres-demo.sh first.${NC}"
    exit 1
fi

echo -e "${GREEN}✅ Demo schema found${NC}"

# Show source data overview
run_query "📈 Source Data Overview" "
SELECT 
    'Raw Sales' as table_name,
    count(*) as records,
    min(transaction_date) as earliest_date,
    max(transaction_date) as latest_date
FROM demo.raw_sales
UNION ALL
SELECT 
    'Customers' as table_name,
    count(*) as records,
    min(customer_since) as earliest_date,
    max(customer_since) as latest_date
FROM demo.customers;
"

# Show recent transformations
echo ""
echo -e "${YELLOW}🔍 Checking for recent transformations...${NC}"

analytics_count=$(docker compose exec -T postgres psql -U prefect -d prefect -t -c "SELECT count(*) FROM demo.sales_analytics WHERE processed_at::date = CURRENT_DATE;" | tr -d ' ')

if [ "$analytics_count" -eq 0 ]; then
    echo -e "${YELLOW}⚠️  No transformations found for today. Run the demo flow first:${NC}"
    echo "   ./demo.sh run postgres"
    echo ""
    echo -e "${BLUE}Showing sample source data instead:${NC}"
    
    show_table "📊 Sample Raw Sales Data" "
    SELECT 
        transaction_date,
        customer_name,
        product_name,
        product_category,
        quantity,
        unit_price,
        (quantity * unit_price) as total_amount,
        sales_region
    FROM demo.raw_sales 
    ORDER BY transaction_date DESC 
    LIMIT 10;
    "
    
    show_table "👥 Sample Customer Data" "
    SELECT 
        customer_name,
        email,
        city,
        state,
        customer_tier,
        customer_since
    FROM demo.customers 
    ORDER BY customer_since DESC 
    LIMIT 5;
    "
    
else
    echo -e "${GREEN}✅ Found $analytics_count transformed records for today${NC}"
    
    # Show transformed data
    show_table "🎯 Sales Analytics (Transformed Data)" "
    SELECT 
        transaction_date,
        customer_name,
        customer_tier,
        product_category,
        total_amount,
        quantity_sold,
        sales_region,
        CASE WHEN is_high_value THEN 'Yes' ELSE 'No' END as high_value,
        profit_margin || '%' as margin
    FROM demo.sales_analytics 
    WHERE processed_at::date = CURRENT_DATE
    ORDER BY total_amount DESC 
    LIMIT 10;
    "
    
    # Show regional summary
    show_table "🌍 Regional Performance Summary" "
    SELECT 
        region,
        '$' || round(total_sales, 2) as total_sales,
        total_transactions,
        '$' || round(avg_transaction_value, 2) as avg_transaction,
        top_category,
        top_sales_rep
    FROM demo.regional_summary 
    WHERE report_date = CURRENT_DATE
    ORDER BY total_sales DESC;
    "
    
    # Show product performance
    show_table "📦 Product Category Performance" "
    SELECT 
        product_category,
        '$' || round(total_revenue, 2) as revenue,
        total_units_sold as units,
        '$' || round(avg_unit_price, 2) as avg_price,
        unique_customers as customers,
        round(performance_score, 2) as score
    FROM demo.product_performance 
    WHERE report_date = CURRENT_DATE
    ORDER BY total_revenue DESC;
    "
    
    # Show summary statistics
    run_query "📊 Transformation Summary Statistics" "
    SELECT 
        'Total Revenue' as metric,
        '$' || round(sum(total_amount), 2) as value
    FROM demo.sales_analytics 
    WHERE processed_at::date = CURRENT_DATE
    UNION ALL
    SELECT 
        'High-Value Transactions' as metric,
        count(*)::text as value
    FROM demo.sales_analytics 
    WHERE is_high_value = true AND processed_at::date = CURRENT_DATE
    UNION ALL
    SELECT 
        'Average Transaction' as metric,
        '$' || round(avg(total_amount), 2) as value
    FROM demo.sales_analytics 
    WHERE processed_at::date = CURRENT_DATE
    UNION ALL
    SELECT 
        'Unique Customers' as metric,
        count(DISTINCT customer_name)::text as value
    FROM demo.sales_analytics 
    WHERE processed_at::date = CURRENT_DATE;
    "
    
    # Show data quality metrics
    run_query "✅ Data Quality Checks" "
    SELECT 
        'Sales Analytics Records' as check_name,
        count(*)::text as result
    FROM demo.sales_analytics 
    WHERE processed_at::date = CURRENT_DATE
    UNION ALL
    SELECT 
        'Records with Customer Tier' as check_name,
        count(*)::text as result
    FROM demo.sales_analytics 
    WHERE customer_tier != 'Unknown' AND processed_at::date = CURRENT_DATE
    UNION ALL
    SELECT 
        'Complete Records (no nulls)' as check_name,
        count(*)::text as result
    FROM demo.sales_analytics 
    WHERE customer_name IS NOT NULL 
        AND product_category IS NOT NULL 
        AND total_amount IS NOT NULL
        AND processed_at::date = CURRENT_DATE;
    "
fi

echo ""
echo -e "${BLUE}${BOLD}🛠️  Available Commands${NC}"
echo "==================="
echo "   🚀 Run demo flow: ./demo.sh run postgres"
echo "   🔄 Reset data: ./scripts/mac/setup-postgres-demo.sh"
echo "   🌐 View in UI: ./demo.sh ui"
echo "   💾 Database shell: docker compose exec postgres psql -U prefect -d prefect"
echo ""
echo -e "${BLUE}${BOLD}📝 Sample Queries to Try${NC}"
echo "========================"
echo "   # Connect to database:"
echo "   docker compose exec postgres psql -U prefect -d prefect"
echo ""
echo "   # View all transformations:"
echo "   SELECT * FROM demo.sales_analytics ORDER BY processed_at DESC LIMIT 5;"
echo ""
echo "   # Regional breakdown:"
echo "   SELECT sales_region, count(*), sum(total_amount) FROM demo.sales_analytics GROUP BY sales_region;"
echo ""
echo "   # Customer tier analysis:"
echo "   SELECT customer_tier, count(*), avg(total_amount) FROM demo.sales_analytics GROUP BY customer_tier;"