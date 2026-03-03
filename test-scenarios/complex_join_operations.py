#!/usr/bin/env python3
"""
Test scenario: Complex join operations
This job performs multiple types of joins to test different operation types
"""

import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.sql.types import *

# Get job parameters
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'INPUT_PATH', 'OUTPUT_PATH'])

# Initialize Spark and Glue contexts
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

try:
    print("Starting complex join operations test...")
    
    # Read main sales data
    sales_df = spark.read.option("header", "true").csv(args['INPUT_PATH'])
    print(f"Read {sales_df.count()} sales records")
    
    # Create customer master data (simulated)
    customer_data = [
        (1, "John Doe", "Premium", "US"),
        (2, "Jane Smith", "Standard", "CA"),
        (3, "Bob Johnson", "Premium", "UK"),
        (4, "Alice Brown", "Standard", "US"),
        (5, "Charlie Wilson", "Premium", "AU")
    ]
    customer_schema = StructType([
        StructField("customer_id", IntegerType(), True),
        StructField("customer_name", StringType(), True),
        StructField("tier", StringType(), True),
        StructField("country", StringType(), True)
    ])
    customer_df = spark.createDataFrame(customer_data, customer_schema)
    
    # Create product master data (simulated)
    product_data = [
        ("Widget A", "Electronics", 99.99),
        ("Widget B", "Electronics", 149.99),
        ("Gadget X", "Home", 79.99),
        ("Gadget Y", "Home", 199.99),
        ("Tool Z", "Industrial", 299.99)
    ]
    product_schema = StructType([
        StructField("product", StringType(), True),
        StructField("category", StringType(), True),
        StructField("list_price", DoubleType(), True)
    ])
    product_df = spark.createDataFrame(product_data, product_schema)
    
    print("Performing INNER JOIN with customer data...")
    # Inner join with customer data
    sales_with_customer = sales_df.join(
        customer_df, 
        sales_df.customer_id == customer_df.customer_id, 
        "inner"
    ).select(
        sales_df["*"],
        customer_df.customer_name,
        customer_df.tier,
        customer_df.country
    )
    
    print("Performing LEFT JOIN with product data...")
    # Left join with product data
    enriched_sales = sales_with_customer.join(
        product_df,
        sales_with_customer.product == product_df.product,
        "left"
    ).select(
        sales_with_customer["*"],
        product_df.category,
        product_df.list_price
    )
    
    print("Performing complex aggregations...")
    # Complex aggregation with multiple grouping
    summary_df = enriched_sales.groupBy("country", "tier", "category").agg(
        F.sum("amount").alias("total_revenue"),
        F.avg("amount").alias("avg_order_value"),
        F.count("*").alias("order_count"),
        F.max("amount").alias("max_order"),
        F.min("amount").alias("min_order")
    )
    
    print("Performing window functions...")
    # Window function for ranking
    from pyspark.sql.window import Window
    window_spec = Window.partitionBy("country").orderBy(F.desc("total_revenue"))
    ranked_summary = summary_df.withColumn(
        "revenue_rank", 
        F.row_number().over(window_spec)
    )
    
    print("Performing BROADCAST JOIN for final enrichment...")
    # Broadcast join for small lookup table
    country_mapping = spark.createDataFrame([
        ("US", "North America", "USD"),
        ("CA", "North America", "CAD"),
        ("UK", "Europe", "GBP"),
        ("AU", "Asia Pacific", "AUD")
    ], ["country", "region", "currency"])
    
    final_result = ranked_summary.join(
        F.broadcast(country_mapping),
        "country",
        "left"
    )
    
    print("Writing final results...")
    final_result.write.mode("overwrite").parquet(args['OUTPUT_PATH'])
    
    print("Complex join operations completed successfully!")
    
except Exception as e:
    print(f"Error in complex join operations: {e}")
    raise e

finally:
    job.commit()