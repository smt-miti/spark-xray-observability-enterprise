#!/bin/bash
set -e

PROJECT_NAME="spark-xray-poc"
REGION="us-east-1"
STACK_NAME="${PROJECT_NAME}-stack"

echo "=== Cleaning Up Spark X-Ray PoC ==="

# Get bucket name
BUCKET_NAME=$(aws cloudformation describe-stacks \
  --stack-name $STACK_NAME \
  --query 'Stacks[0].Outputs[?OutputKey==`ProjectBucket`].OutputValue' \
  --output text \
  --region $REGION 2>/dev/null || echo "")

if [ -n "$BUCKET_NAME" ]; then
  echo "Emptying S3 bucket: $BUCKET_NAME"
  aws s3 rm s3://$BUCKET_NAME --recursive --region $REGION
fi

echo "Deleting CloudFormation stack: $STACK_NAME"
aws cloudformation delete-stack \
  --stack-name $STACK_NAME \
  --region $REGION

echo ""
echo "Stack deletion initiated. This will take a few minutes."
echo "Monitor progress:"
echo "aws cloudformation describe-stacks --stack-name $STACK_NAME --region $REGION"
