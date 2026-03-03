# ✅ Working X-Ray Trace Links

## 🎯 Confirmed Working Traces

These trace IDs are confirmed to exist and contain enhanced metadata:

### 1. **OOM Failure Trace (WORKING)** ✅
- **Trace ID**: `1-69a54ab5-0000000000064c06673925b6`
- **Job**: spark-xray-test-failure-oom
- **Status**: Has enhanced failure context with Spark details
- **Direct Link**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces/1-69a54ab5-0000000000064c06673925b6

### 2. **File Not Found Trace (WORKING)** ✅
- **Trace ID**: `1-69a54a2f-0000000000064c065f367305`
- **Job**: spark-xray-test-failure-file-not-found
- **Status**: Early failure with enhanced error context
- **Direct Link**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces/1-69a54a2f-0000000000064c065f367305

### 3. **Configuration Error Trace (WORKING)** ✅
- **Trace ID**: `1-69a54b44-0000000000064c066fbc3316`
- **Job**: spark-xray-enterprise-sample-etl-dev
- **Status**: Missing arguments error with enhanced context
- **Direct Link**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces/1-69a54b44-0000000000064c066fbc3316

### 4. **Latest Successful Job (PROCESSING)** 🔄
- **Trace ID**: `1-69a555fe-0000000000064c07136d3b98`
- **Job**: spark-xray-enterprise-sample-etl-dev
- **Status**: Just created - may take 5-10 minutes to appear in console
- **Direct Link**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces/1-69a555fe-0000000000064c07136d3b98

## 🔍 How to View Enhanced Information

### **Step 1: Click any working link above**
### **Step 2: In X-Ray Console:**
1. Click on the trace to open detailed view
2. Look for subsegments named "SQL Execution: [operation]"
3. Click on any subsegment
4. Click the "Metadata" tab in the details panel
5. Explore the enhanced business/technical/diagnostics sections

### **Step 3: What to Look For**
In the **Metadata** tab, you'll see three enhanced sections:

#### 📋 **Business Section**
```json
{
  "summary": "Specific operation with real file names",
  "inputs": ["Source: sales.csv (from input)"],
  "outputs": ["Output File: results.parquet"],
  "operation_details": "Data summarization and analytics",
  "business_impact": "Business-critical data processing"
}
```

#### 🔧 **Technical Section**
```json
{
  "logical_operations": [
    {
      "type": "FileScan",
      "operation": "Read data from storage",
      "details": {
        "format": "csv",
        "location": "s3://bucket/input/sales.csv"
      }
    }
  ],
  "physical_plan_signature": "FileScan(sales.csv) → Filter(conditions) → HashAggregate(group_by)",
  "performance_characteristics": {
    "predicate_pushdown": "Enabled - filters at source"
  }
}
```

#### 📊 **Diagnostics Section**
```json
{
  "duration_sec": 45.2,
  "executor_failures": 0,
  "error_type": "Job aborted due to stage failure...",
  "spark_exception": "Complete error message"
}
```

## 🚀 Alternative Access Methods

### **Method 1: Browse All Traces**
1. Go to: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces
2. Set time range to "Last 6 hours"
3. Look for traces with "Glue Job" in the name

### **Method 2: Filter by Job Name**
1. In X-Ray Console → Traces
2. Add filter: `annotation.job_name = "spark-xray-test-failure-oom"`
3. Or filter: `service("AWS Glue")`

### **Method 3: Service Map**
1. Go to: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/service-map
2. Look for "Glue Job" nodes
3. Click on any node to see recent traces

## 🎯 Quick Test

**Try this right now:**
1. Click this link: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces/1-69a54ab5-0000000000064c06673925b6
2. Click on the trace timeline
3. Click on "SQL Execution: Job Initialization Failure" subsegment
4. Click "Metadata" tab
5. You should see enhanced business/technical/diagnostics sections!

## 📞 If Links Don't Work

### **Troubleshooting:**
1. **Check region**: Must be us-east-1
2. **Check time**: Traces are from March 2, 2026 8:00-9:30 AM UTC
3. **Check permissions**: Ensure X-Ray read access
4. **Try alternative**: Use the browse method above

### **Alternative Search:**
If direct links don't work, search for these trace IDs in the X-Ray console:
- `1-69a54ab5-0000000000064c06673925b6`
- `1-69a54a2f-0000000000064c065f367305`
- `1-69a54b44-0000000000064c066fbc3316`

**🎯 The enhanced metadata is in the subsegment "Metadata" tab - that's where you'll see the actionable information instead of generic abstractions!**