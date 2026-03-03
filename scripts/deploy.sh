#!/bin/bash
set -e

PROJECT_NAME="spark-xray-poc"
REGION="us-east-1"
STACK_NAME="${PROJECT_NAME}-stack"

echo "=== Deploying Spark X-Ray Observability PoC ==="
echo "Project: $PROJECT_NAME"
echo "Region: $REGION"
echo ""

# Deploy CloudFormation stack
echo "Step 1: Deploying CloudFormation stack..."
aws cloudformation deploy \
  --template-file infrastructure/cloudformation.yaml \
  --stack-name $STACK_NAME \
  --parameter-overrides ProjectName=$PROJECT_NAME \
  --capabilities CAPABILITY_NAMED_IAM \
  --region $REGION

echo ""
echo "Step 2: Getting stack outputs..."
BUCKET_NAME=$(aws cloudformation describe-stacks \
  --stack-name $STACK_NAME \
  --query 'Stacks[0].Outputs[?OutputKey==`ProjectBucket`].OutputValue' \
  --output text \
  --region $REGION)

LAMBDA_ARN=$(aws cloudformation describe-stacks \
  --stack-name $STACK_NAME \
  --query 'Stacks[0].Outputs[?OutputKey==`LambdaFunctionArn`].OutputValue' \
  --output text \
  --region $REGION)

echo "Bucket: $BUCKET_NAME"
echo "Lambda: $LAMBDA_ARN"

# Create sample data
echo ""
echo "Step 3: Creating sample data..."
cat > /tmp/sample_sales.csv << EOF
category,amount,date
Electronics,1500,2024-01-15
Clothing,750,2024-01-16
Electronics,2200,2024-01-17
Furniture,3100,2024-01-18
Clothing,890,2024-01-19
Electronics,1750,2024-01-20
Furniture,2800,2024-01-21
Clothing,650,2024-01-22
Electronics,1900,2024-01-23
Furniture,3500,2024-01-24
EOF

aws s3 cp /tmp/sample_sales.csv s3://$BUCKET_NAME/input/sample_sales.csv --region $REGION
echo "Sample data uploaded to s3://$BUCKET_NAME/input/"

# Upload Glue job script
echo ""
echo "Step 4: Uploading Glue job script..."
aws s3 cp test-job/sample_etl.py s3://$BUCKET_NAME/scripts/sample_etl.py --region $REGION

# Package and upload Lambda function
echo ""
echo "Step 5: Packaging Lambda function..."
cd lambda
mkdir -p package
pip install -r requirements.txt -t package/ --quiet --no-warn-script-location
cp trace_builder.py package/

echo "Uploading Lambda function..."
cd package
powershell.exe -Command "Compress-Archive -Path * -DestinationPath ../trace_builder.zip -Force"
cd ..

aws lambda update-function-code \
  --function-name ${PROJECT_NAME}-trace-builder \
  --zip-file fileb://trace_builder.zip \
  --region $REGION > /dev/null

rm -rf package trace_builder.zip
cd ..

echo ""
echo "=== Deployment Complete ==="
echo ""
echo "Bucket: $BUCKET_NAME"
echo "Lambda: $LAMBDA_ARN"
echo ""
echo "Next steps:"
echo "  1. Run: ./scripts/run-test.sh"
echo "  2. Wait for job to complete (~3-5 minutes)"
echo "  3. View traces in X-Ray console"
