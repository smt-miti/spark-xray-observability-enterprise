#!/usr/bin/env python3
"""
Test scenario: Stuck/stalled job simulation
This job creates a long-running operation that appears stuck
"""

import sys
import time
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

# Get job parameters
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'INPUT_PATH', 'OUTPUT_PATH'])

# Initialize Spark and Glue contexts
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

try:
    print("Starting stuck job simulation...")
    
    # Read input data
    df = spark.read.option("header", "true").csv(args['INPUT_PATH'])
    print(f"Read {df.count()} records")
    
    # Create a computationally expensive operation that will take a long time
    # This simulates a stuck job scenario
    print("Starting expensive computation (simulating stuck job)...")
    
    # Create multiple expensive operations
    for i in range(10):
        print(f"Processing batch {i+1}/10...")
        
        # Expensive cross join that creates cartesian product
        expensive_df = df.crossJoin(df.limit(1000))
        
        # Add expensive computations
        result_df = expensive_df.select(
            F.col("*"),
            F.rand().alias(f"random_{i}"),
            F.when(F.rand() > 0.5, F.lit("A")).otherwise(F.lit("B")).alias(f"category_{i}")
        )
        
        # Force computation with count
        count = result_df.count()
        print(f"Batch {i+1} processed {count} records")
        
        # Add artificial delay to simulate stuck behavior
        print(f"Simulating processing delay for batch {i+1}...")
        time.sleep(30)  # 30 second delay per batch = 5 minutes total
    
    # Final write (if we get here)
    print("Writing final results...")
    df.write.mode("overwrite").parquet(args['OUTPUT_PATH'])
    
except Exception as e:
    print(f"Error occurred: {e}")
    raise e

finally:
    job.commit()