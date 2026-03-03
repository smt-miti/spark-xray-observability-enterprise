#!/bin/bash

# AWS Glue Spark X-Ray Observability - Enterprise Deployment Script
# Version: 2.0 (v2 Schema)
# 
# This script deploys the enterprise version with v2 schema support

set -e

# Configuration
STACK_NAME="spark-xray-enterprise-stack"
REGION="us-east-1"
ENVIRONMENT="dev"
ENABLE_ENCRYPTION="false"
VPC_ENDPOINTS="false"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Function to show usage
show_usage() {
    cat << EOF
Usage: $0 [OPTIONS]

Deploy AWS Glue Spark X-Ray Observability Enterprise Solution (v2 Schema)

OPTIONS:
    --environment ENV       Environment (dev|staging|prod) [default: dev]
    --region REGION         AWS region [default: us-east-1]
    --stack-name NAME       CloudFormation stack name [default: spark-xray-enterprise-stack]
    --enable-encryption     Enable KMS encryption for traces and logs
    --vpc-endpoints         Deploy VPC endpoints for enhanced security
    --help                  Show this help message

EXAMPLES:
    # Deploy to development
    $0 --environment dev

    # Deploy to production with security features
    $0 --environment prod --enable-encryption --vpc-endpoints

    # Deploy to custom region
    $0 --region eu-west-1 --environment staging

EOF
}

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --environment)
            ENVIRONMENT="$2"
            shift 2
            ;;
        --region)
            REGION="$2"
            shift 2
            ;;
        --stack-name)
            STACK_NAME="$2"
            shift 2
            ;;
        --enable-encryption)
            ENABLE_ENCRYPTION="true"
            shift
            ;;
        --vpc-endpoints)
            VPC_ENDPOINTS="true"
            shift
            ;;
        --help)
            show_usage
            exit 0
            ;;
        *)
            print_error "Unknown option: $1"
            show_usage
            exit 1
            ;;
    esac
done

# Validate environment
if [[ ! "$ENVIRONMENT" =~ ^(dev|staging|prod)$ ]]; then
    print_error "Invalid environment: $ENVIRONMENT. Must be dev, staging, or prod."
    exit 1
fi

print_status "Starting Enterprise Deployment (v2 Schema)"
echo "=========================================="
echo "Environment: $ENVIRONMENT"
echo "Region: $REGION"
echo "Stack Name: $STACK_NAME"
echo "Encryption: $ENABLE_ENCRYPTION"
echo "VPC Endpoints: $VPC_ENDPOINTS"
echo "=========================================="

# Check prerequisites
print_status "Checking prerequisites..."

# Check AWS CLI
if ! command -v aws &> /dev/null; then
    print_error "AWS CLI is not installed or not in PATH"
    exit 1
fi

# Check AWS credentials
if ! aws sts get-caller-identity &> /dev/null; then
    print_error "AWS credentials not configured or invalid"
    exit 1
fi

# Get account ID
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
print_status "Deploying to AWS Account: $ACCOUNT_ID"

# Create unique bucket name
BUCKET_NAME="spark-xray-enterprise-${ACCOUNT_ID}-${REGION}"

print_success "Prerequisites check completed"

# Step 1: Create S3 bucket for deployment artifacts
print_status "Creating S3 bucket for deployment artifacts..."

if aws s3 ls "s3://$BUCKET_NAME" 2>&1 | grep -q 'NoSuchBucket'; then
    if [[ "$REGION" == "us-east-1" ]]; then
        aws s3 mb "s3://$BUCKET_NAME"
    else
        aws s3 mb "s3://$BUCKET_NAME" --region "$REGION"
    fi
    print_success "Created S3 bucket: $BUCKET_NAME"
else
    print_warning "S3 bucket already exists: $BUCKET_NAME"
fi

# Step 2: Package Lambda function
print_status "Packaging Lambda function (v2 schema)..."

cd lambda
zip -r ../lambda-deployment.zip . -x "*.pyc" "__pycache__/*"
cd ..

# Upload Lambda package
aws s3 cp lambda-deployment.zip "s3://$BUCKET_NAME/lambda-deployment.zip"
print_success "Lambda package uploaded to S3"

# Step 3: Prepare CloudFormation parameters
print_status "Preparing CloudFormation parameters..."

PARAMETERS="ParameterKey=Environment,ParameterValue=$ENVIRONMENT"
PARAMETERS="$PARAMETERS ParameterKey=ProjectBucket,ParameterValue=$BUCKET_NAME"
PARAMETERS="$PARAMETERS ParameterKey=LambdaCodeKey,ParameterValue=lambda-deployment.zip"

if [[ "$ENABLE_ENCRYPTION" == "true" ]]; then
    PARAMETERS="$PARAMETERS ParameterKey=EnableEncryption,ParameterValue=true"
fi

if [[ "$VPC_ENDPOINTS" == "true" ]]; then
    PARAMETERS="$PARAMETERS ParameterKey=EnableVpcEndpoints,ParameterValue=true"
fi

# Step 4: Deploy CloudFormation stack
print_status "Deploying CloudFormation stack..."

# Check if stack exists
if aws cloudformation describe-stacks --stack-name "$STACK_NAME" --region "$REGION" &> /dev/null; then
    print_status "Updating existing stack..."
    aws cloudformation update-stack \
        --stack-name "$STACK_NAME" \
        --template-body file://infrastructure/cloudformation.yaml \
        --parameters $PARAMETERS \
        --capabilities CAPABILITY_IAM \
        --region "$REGION"
    
    print_status "Waiting for stack update to complete..."
    aws cloudformation wait stack-update-complete \
        --stack-name "$STACK_NAME" \
        --region "$REGION"
else
    print_status "Creating new stack..."
    aws cloudformation create-stack \
        --stack-name "$STACK_NAME" \
        --template-body file://infrastructure/cloudformation.yaml \
        --parameters $PARAMETERS \
        --capabilities CAPABILITY_IAM \
        --region "$REGION"
    
    print_status "Waiting for stack creation to complete..."
    aws cloudformation wait stack-create-complete \
        --stack-name "$STACK_NAME" \
        --region "$REGION"
fi

print_success "CloudFormation stack deployed successfully"

# Step 5: Create sample data
print_status "Creating sample data..."

# Create sample CSV data
cat > sample_sales.csv << EOF
category,amount,date
Electronics,1200.50,2026-02-01
Clothing,450.75,2026-02-01
Electronics,890.25,2026-02-02
Books,125.00,2026-02-02
Clothing,675.80,2026-02-03
Electronics,2100.00,2026-02-03
Books,89.99,2026-02-04
Clothing,320.45,2026-02-04
Electronics,1550.75,2026-02-05
Books,67.50,2026-02-05
EOF

# Upload sample data
aws s3 cp sample_sales.csv "s3://$BUCKET_NAME/input/sample_sales.csv"
rm sample_sales.csv

print_success "Sample data uploaded"

# Step 6: Get stack outputs
print_status "Retrieving deployment information..."

OUTPUTS=$(aws cloudformation describe-stacks \
    --stack-name "$STACK_NAME" \
    --region "$REGION" \
    --query 'Stacks[0].Outputs')

LAMBDA_FUNCTION=$(echo "$OUTPUTS" | jq -r '.[] | select(.OutputKey=="LambdaFunctionName") | .OutputValue')
GLUE_JOB=$(echo "$OUTPUTS" | jq -r '.[] | select(.OutputKey=="GlueJobName") | .OutputValue')
EVENTBRIDGE_RULE=$(echo "$OUTPUTS" | jq -r '.[] | select(.OutputKey=="EventBridgeRuleName") | .OutputValue')

# Step 7: Create CloudWatch Dashboard
print_status "Creating CloudWatch Dashboard..."

DASHBOARD_BODY=$(cat fixed-logs-dashboard.json | sed "s/spark-xray-poc-trace-builder/$LAMBDA_FUNCTION/g")

aws cloudwatch put-dashboard \
    --dashboard-name "SparkXRayEnterprise-$ENVIRONMENT" \
    --dashboard-body "$DASHBOARD_BODY" \
    --region "$REGION"

print_success "CloudWatch Dashboard created"

# Step 8: Test deployment
print_status "Testing deployment..."

# Run a test Glue job
JOB_RUN_ID=$(aws glue start-job-run \
    --job-name "$GLUE_JOB" \
    --arguments "{\"--INPUT_PATH\":\"s3://$BUCKET_NAME/input/sample_sales.csv\",\"--OUTPUT_PATH\":\"s3://$BUCKET_NAME/output/test-results/\"}" \
    --region "$REGION" \
    --query 'JobRunId' \
    --output text)

print_status "Started test job run: $JOB_RUN_ID"
print_status "Waiting for job completion..."

# Wait for job completion (with timeout)
TIMEOUT=300  # 5 minutes
ELAPSED=0
INTERVAL=10

while [ $ELAPSED -lt $TIMEOUT ]; do
    JOB_STATE=$(aws glue get-job-run \
        --job-name "$GLUE_JOB" \
        --run-id "$JOB_RUN_ID" \
        --region "$REGION" \
        --query 'JobRun.JobRunState' \
        --output text)
    
    if [[ "$JOB_STATE" == "SUCCEEDED" ]]; then
        print_success "Test job completed successfully"
        break
    elif [[ "$JOB_STATE" == "FAILED" ]]; then
        print_error "Test job failed"
        exit 1
    fi
    
    sleep $INTERVAL
    ELAPSED=$((ELAPSED + INTERVAL))
    print_status "Job state: $JOB_STATE (elapsed: ${ELAPSED}s)"
done

if [ $ELAPSED -ge $TIMEOUT ]; then
    print_warning "Test job timeout - check job status manually"
fi

# Step 9: Generate deployment summary
print_success "Deployment completed successfully!"
echo ""
echo "🚀 Enterprise Deployment Summary (v2 Schema)"
echo "=============================================="
echo "Environment: $ENVIRONMENT"
echo "Region: $REGION"
echo "Account: $ACCOUNT_ID"
echo "Stack: $STACK_NAME"
echo ""
echo "📋 Resources Created:"
echo "• Lambda Function: $LAMBDA_FUNCTION"
echo "• Glue Job: $GLUE_JOB"
echo "• EventBridge Rule: $EVENTBRIDGE_RULE"
echo "• S3 Bucket: $BUCKET_NAME"
echo "• CloudWatch Dashboard: SparkXRayEnterprise-$ENVIRONMENT"
echo ""
echo "🔗 Access URLs:"
echo "• X-Ray Console: https://$REGION.console.aws.amazon.com/xray/home?region=$REGION#/traces"
echo "• CloudWatch Dashboard: https://$REGION.console.aws.amazon.com/cloudwatch/home?region=$REGION#dashboards:name=SparkXRayEnterprise-$ENVIRONMENT"
echo "• Glue Console: https://$REGION.console.aws.amazon.com/glue/home?region=$REGION#etl:tab=jobs"
echo ""
echo "🧪 Test Commands:"
echo "# Run test job"
echo "aws glue start-job-run --job-name '$GLUE_JOB' --arguments '{\"--INPUT_PATH\":\"s3://$BUCKET_NAME/input/sample_sales.csv\",\"--OUTPUT_PATH\":\"s3://$BUCKET_NAME/output/test-results/\"}' --region '$REGION'"
echo ""
echo "# Check recent traces"
echo "aws xray get-trace-summaries --start-time \$(date -u -d '1 hour ago' +%Y-%m-%dT%H:%M:%SZ) --end-time \$(date -u +%Y-%m-%dT%H:%M:%SZ) --region '$REGION'"
echo ""
echo "✨ Features Enabled:"
echo "• v2 Schema with SQLExecution boundary"
echo "• Business-readable trace summaries"
echo "• Structured metadata (business/technical/diagnostics)"
echo "• Physical plan signatures"
echo "• Operation category classification"
echo "• Stage association"
if [[ "$ENABLE_ENCRYPTION" == "true" ]]; then
    echo "• KMS encryption for traces and logs"
fi
if [[ "$VPC_ENDPOINTS" == "true" ]]; then
    echo "• VPC endpoints for enhanced security"
fi
echo ""
echo "🎯 Next Steps:"
echo "1. View traces in X-Ray console"
echo "2. Monitor dashboard for metrics"
echo "3. Run additional test jobs"
echo "4. Configure alerts and notifications"
echo ""
print_success "Enterprise observability solution is ready!"

# Cleanup
rm -f lambda-deployment.zip