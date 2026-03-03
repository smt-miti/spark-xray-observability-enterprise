# How to View Enhanced Traces in X-Ray Console

## 🎯 Direct Access to Enhanced Traces

### **Step 1: Open X-Ray Console**
```
https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces
```

### **Step 2: Find Your Enhanced Traces**
**Recent Enhanced Trace IDs (with actionable metadata):**
- `1-69a54eb0-0000000000064c06a3f11675` (Latest successful job with enhanced metadata)
- `1-69a54ab5-0000000000064c06673925b6` (OOM failure with detailed Spark context)
- `1-69a54a2f-0000000000064c065f367305` (File not found with enhanced error context)

### **Step 3: Search by Trace ID**
1. In X-Ray Console, click "Traces" in left sidebar
2. In the search box, enter: `1-69a54eb0-0000000000064c06a3f11675`
3. Or use direct URL:
```
https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces/1-69a54eb0-0000000000064c06a3f11675
```

## 📊 What You'll See: Enhanced vs Generic Information

### 🔍 **Root Segment View**
**Click on the main trace segment to see:**
- **Name**: "Glue Job: spark-xray-enterprise-sample-etl-dev"
- **Annotations**: job_name, job_run_id, service
- **Metadata**: Enhanced job-level information

### 🎯 **Subsegment Details (The Enhanced Part!)**
**Click on subsegments to see the actionable information:**

#### **Before Enhancement (Generic):**
```json
{
  "name": "SQL Execution: Read -> Filter -> Aggregate -> Write",
  "metadata": {
    "business": {
      "summary": "Read -> Filter -> Aggregate -> Write",
      "inputs": ["s3://bucket/path", "s3://bucket/path"],
      "outputs": ["s3://bucket/path"]
    },
    "technical": {
      "logical_operations": [],
      "physical_plan_signature": "FileScan + Filter + HashAggregate"
    }
  }
}
```

#### **After Enhancement (Actionable):**
```json
{
  "name": "SQL Execution: Read from Source: sales.csv → Filter records (data quality filters) → Aggregate data (functions: sum, count)",
  "metadata": {
    "business": {
      "summary": "Process sales data: read CSV, filter invalid records, aggregate by category",
      "inputs": ["Source: sales.csv (from input)"],
      "outputs": ["Output File: aggregated_results.parquet"],
      "operation_details": "Data summarization and analytics",
      "data_volume_estimate": "File-based processing",
      "business_impact": "Business-critical data processing"
    },
    "technical": {
      "logical_operations": [
        {
          "type": "FileScan",
          "operation": "Read data from storage",
          "details": {
            "format": "csv",
            "location": "s3://bucket/input/sales.csv",
            "partition_filters": "none"
          }
        },
        {
          "type": "Filter",
          "operation": "Filter records",
          "details": {
            "condition": "isnotnull(amount)",
            "pushdown": "predicate pushdown"
          }
        }
      ],
      "physical_plan_signature": "FileScan(sales.csv) → Filter(amount > 0) → HashAggregate(category)",
      "performance_characteristics": {
        "data_movement": "No shuffle - local processing",
        "predicate_pushdown": "Enabled - filters at source"
      },
      "optimization_applied": ["Predicate pushdown"],
      "data_flow_pattern": "ETL pattern - extract, transform, load"
    }
  }
}
```

## 🔍 **Step-by-Step Viewing Guide**

### **1. Navigate to Trace Timeline**
- Click on trace ID to open detailed view
- You'll see a timeline with segments and subsegments

### **2. Expand Subsegments**
- Click on each "SQL Execution" subsegment
- Look for the enhanced naming (specific operations instead of generic)

### **3. View Metadata Tabs**
Click through these tabs in the subsegment details:
- **Overview**: Basic timing and status
- **Annotations**: Searchable key-value pairs
- **Metadata**: **THIS IS WHERE THE ENHANCED INFO IS!**

### **4. Explore Enhanced Metadata Sections**
In the Metadata tab, you'll find three sections:

#### 📋 **Business Section**
- **summary**: Specific operation description
- **inputs**: Actual file names with context
- **outputs**: Deduplicated, meaningful target names
- **operation_details**: Business context
- **business_impact**: Impact assessment

#### 🔧 **Technical Section**  
- **logical_operations**: Array of structured operations with details
- **physical_plan_signature**: Actionable plan with parameters
- **performance_characteristics**: Spark optimization insights
- **optimization_applied**: List of applied optimizations
- **data_flow_pattern**: Processing pattern classification

#### 📊 **Diagnostics Section**
- **duration_sec**: Execution time
- **executor_failures**: Failure count
- **error_type**: Specific error information
- **spark_exception**: Detailed exception messages

## 🎯 **Alternative Access Methods**

### **Method 1: Filter by Job Name**
1. In X-Ray Console → Traces
2. Add filter: `annotation.job_name = "spark-xray-enterprise-sample-etl-dev"`
3. Set time range to last 2 hours

### **Method 2: Service Map View**
1. Go to: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/service-map
2. Look for "AWS Glue" service node
3. Click on it to see recent traces

### **Method 3: CLI Access (for detailed JSON)**
```bash
# Get the enhanced trace data
aws xray batch-get-traces --trace-ids 1-69a54eb0-0000000000064c06a3f11675

# Extract just the metadata
aws xray batch-get-traces --trace-ids 1-69a54eb0-0000000000064c06a3f11675 \
  --query 'Traces[0].Segments[0].Document' --output text | jq '.subsegments[0].metadata'
```

## 🚀 **What Makes This Actionable for Support Staff**

### **Before: Generic Information**
- "Read -> Filter -> Aggregate -> Write" (too abstract)
- Empty logical_operations array
- Duplicate S3 paths
- Abstract physical plan signatures

### **After: Actionable Intelligence**
- **Specific operations**: "Read from Source: sales.csv → Filter records (isnotnull(amount))"
- **Real file names**: "sales.csv", "customer_master.parquet"
- **Performance insights**: "Broadcast join - optimized for small table"
- **Optimization status**: "Predicate pushdown enabled"
- **Business context**: "Business-critical data processing"

## 📞 **Troubleshooting**

### **If traces don't appear:**
1. **Check time range**: Set to last 2-6 hours
2. **Verify region**: Must be us-east-1
3. **Check Lambda logs**: Confirm trace creation
```bash
aws logs get-log-events --log-group-name "/aws/lambda/spark-xray-enterprise-trace-builder-dev" \
  --log-stream-name "2026/03/02/[\$LATEST]fe252202f34e4f15b52ef1325d6df40a"
```

### **Recent Working Trace IDs:**
- `1-69a54eb0-0000000000064c06a3f11675` (Enhanced successful job)
- `1-69a54ab5-0000000000064c06673925b6` (Enhanced OOM failure)
- `1-69a54a2f-0000000000064c065f367305` (Enhanced file not found)

## 🎬 **Visual Guide: What to Click**

### **Step 1: Open X-Ray Console**
![X-Ray Console](https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces)

### **Step 2: Find Your Trace**
- Look for traces with "Glue Job" in the name
- Or search by trace ID: `1-69a54eb0-0000000000064c06a3f11675`

### **Step 3: Click on Trace**
- Click the trace ID to open detailed view
- You'll see a timeline with segments

### **Step 4: Click on Subsegment**
- Click on "SQL Execution: [operation]" subsegments
- This opens the subsegment details panel

### **Step 5: Click "Metadata" Tab**
- In the subsegment details panel, click "Metadata"
- This shows the enhanced business/technical/diagnostics information

### **Step 6: Explore Enhanced Data**
- Expand "business" section for actionable operation details
- Expand "technical" section for logical operations and performance insights
- Expand "diagnostics" section for timing and error information

## 🎯 **Quick Start**
1. **Go to**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces
2. **Search for**: `1-69a54eb0-0000000000064c06a3f11675`
3. **Click on the trace**
4. **Click on any "SQL Execution" subsegment**
5. **Click "Metadata" tab**
6. **Explore the enhanced business/technical/diagnostics sections**

**That's where you'll see the actionable information instead of generic abstractions!**