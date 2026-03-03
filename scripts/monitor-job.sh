#!/bin/bash

JOB_NAME="spark-xray-poc-sample-etl"
RUN_ID="$1"
REGION="us-east-1"

if [ -z "$RUN_ID" ]; then
    echo "Usage: $0 <job-run-id>"
    exit 1
fi

echo "Monitoring Glue job: $JOB_NAME"
echo "Run ID: $RUN_ID"
echo ""

while true; do
    STATUS=$(aws glue get-job-run \
        --job-name $JOB_NAME \
        --run-id $RUN_ID \
        --region $REGION \
        --query 'JobRun.{State:JobRunState,ExecutionTime:ExecutionTime,ErrorMessage:ErrorMessage}' \
        --output json)
    
    STATE=$(echo $STATUS | jq -r '.State')
    EXEC_TIME=$(echo $STATUS | jq -r '.ExecutionTime')
    ERROR=$(echo $STATUS | jq -r '.ErrorMessage')
    
    echo "[$(date '+%H:%M:%S')] State: $STATE | Execution Time: ${EXEC_TIME}s"
    
    if [ "$STATE" == "SUCCEEDED" ]; then
        echo ""
        echo "✓ Job completed successfully!"
        echo ""
        echo "Checking for X-Ray trace..."
        sleep 5
        
        # Check Lambda logs
        echo "Recent Lambda invocations:"
        aws logs tail /aws/lambda/spark-xray-poc-trace-builder --since 5m --region $REGION
        
        exit 0
    elif [ "$STATE" == "FAILED" ] || [ "$STATE" == "STOPPED" ]; then
        echo ""
        echo "✗ Job failed or stopped"
        if [ "$ERROR" != "null" ]; then
            echo "Error: $ERROR"
        fi
        exit 1
    fi
    
    sleep 10
done
