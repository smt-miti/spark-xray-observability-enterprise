"""
Sample Glue ETL job for testing X-Ray observability.
Performs simple read -> filter -> aggregate -> write operations.
"""
import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.sql.functions import col, sum as _sum, count

# Get job parameters
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'INPUT_PATH', 'OUTPUT_PATH'])

# Initialize contexts
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

print(f"Starting job: {args['JOB_NAME']}")
print(f"Input: {args['INPUT_PATH']}")
print(f"Output: {args['OUTPUT_PATH']}")

# Step 1: Read sample data
print("Step 1: Reading sales data...")
df = spark.read.option("header", "true").csv(args['INPUT_PATH'])

print(f"Read {df.count()} records")

# Step 2: Filter invalid records
print("Step 2: Filtering invalid records...")
df_filtered = df.filter(col("amount").isNotNull())

# Step 3: Aggregate by category
print("Step 3: Aggregating by category...")
df_aggregated = df_filtered.groupBy("category").agg(
    _sum("amount").alias("total_amount"),
    count("*").alias("record_count")
)

# Step 4: Write output
print("Step 4: Writing results...")
df_aggregated.write.mode("overwrite").parquet(args['OUTPUT_PATH'])

print("Job completed successfully")
job.commit()
