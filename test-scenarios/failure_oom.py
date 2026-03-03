#!/usr/bin/env python3
"""
Test scenario: Out of Memory failure
This job intentionally causes OOM by creating large datasets
"""

import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

# Get job parameters
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'OUTPUT_PATH'])

# Initialize Spark and Glue contexts
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

try:
    print("Starting OOM failure test...")
    
    # Create a large dataset that will cause OOM
    # Generate 100 million rows to exhaust memory
    large_df = spark.range(0, 100000000).select(
        F.col("id"),
        F.rand().alias("value1"),
        F.rand().alias("value2"),
        F.rand().alias("value3"),
        F.rand().alias("value4"),
        F.rand().alias("value5")
    )
    
    # Force materialization with collect() to trigger OOM
    print("Attempting to collect large dataset (this should fail)...")
    result = large_df.collect()  # This will cause OOM
    
    # This should never execute
    large_df.write.mode("overwrite").parquet(args['OUTPUT_PATH'])
    
except Exception as e:
    print(f"Expected failure occurred: {e}")
    # Re-raise to ensure job fails
    raise e

finally:
    job.commit()