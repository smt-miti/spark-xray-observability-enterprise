#!/usr/bin/env python3
"""
Test scenario: File not found error
This job tries to read from a non-existent S3 path
"""

import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# Get job parameters
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'OUTPUT_PATH'])

# Initialize Spark and Glue contexts
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

try:
    print("Starting file not found test...")
    
    # Try to read from non-existent path
    non_existent_path = "s3://spark-xray-enterprise-403579070712-us-east-1/input/non-existent-file.csv"
    
    print(f"Attempting to read from: {non_existent_path}")
    df = spark.read.option("header", "true").csv(non_existent_path)
    
    # This will fail when we try to access the data
    count = df.count()
    print(f"Record count: {count}")
    
    # This should never execute
    df.write.mode("overwrite").parquet(args['OUTPUT_PATH'])
    
except Exception as e:
    print(f"Expected failure occurred: {e}")
    # Re-raise to ensure job fails
    raise e

finally:
    job.commit()