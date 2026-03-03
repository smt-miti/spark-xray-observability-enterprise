#!/bin/bash
set -e

PROJECT_NAME="spark-xray-poc"
REGION="us-east-1"
STACK_NAME="${PROJECT_NAME}-stack"

echo "=== Running Test Glue Job ==="

# Get bucket name
BUCKET_NAME=$(aws cloudformation describe-stacks \
  --stack-name $STACK_NAME \
  --query 'Stacks[0].Outputs[?OutputKey==`ProjectBucket`].OutputValue' \
  --output text \
  --region $REGION)

JOB_NAME="${PROJECT_NAME}-sample-etl"

echo "Job: $JOB_NAME"
echo "Bucket: $BUCKET_NAME"
echo ""

# Start Glue job
echo "Starting Glue job..."
JOB_RUN_ID=$(aws glue start-job-run \
  --job-name $JOB_NAME \
  --arguments '{
    "--INPUT_PATH":"s3://'$BUCKET_NAME'/input/sample_sales.csv",
    "--OUTPUT_PATH":"s3://'$BUCKET_NAME'/output/"
  }' \
  --query 'JobRunId' \
  --output text \
  --region $REGION)

echo "Job Run ID: $JOB_RUN_ID"
echo ""
echo "Monitoring job status..."
echo "(This will take 3-5 minutes for Glue to provision resources and run)"
echo ""

# Poll job status
while true; do
  STATUS=$(aws glue get-job-run \
    --job-name $JOB_NAME \
    --run-id $JOB_RUN_ID \
    --query 'JobRun.JobRunState' \
    --output text \
    --region $REGION)
  
  echo "Status: $STATUS ($(date +%H:%M:%S))"
  
  if [[ "$STATUS" == "SUCCEEDED" ]]; then
    echo ""
    echo "✓ Job completed successfully!"
    break
  elif [[ "$STATUS" == "FAILED" ]] || [[ "$STATUS" == "STOPPED" ]]; then
    echo ""
    echo "✗ Job failed or stopped"
    exit 1
  fi
  
  sleep 15
done

echo ""
echo "Waiting for Lambda to process event log (30 seconds)..."
sleep 30

echo ""
echo "=== Test Complete ==="
echo ""
echo "View X-Ray traces:"
echo "https://console.aws.amazon.com/xray/home?region=$REGION#/traces"
echo ""
echo "Check Lambda logs:"
echo "aws logs tail /aws/lambda/${PROJECT_NAME}-trace-builder --follow --region $REGION"
