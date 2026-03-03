# AWS X-Ray Access Guide - View Your Spark Job Traces

## 🎯 Quick Access Links

### **X-Ray Console Main Pages**
- **Service Map**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/service-map
- **Traces**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces
- **Analytics**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/analytics

---

## 📊 Your Created Traces

### **1. ✅ Success Scenario**
- **Trace ID**: `1-69a50eb3-0000000000064c02d39a120d`
- **Job**: `spark-xray-enterprise-sample-etl-dev`
- **What to See**: 3 SQL executions with business operations
- **Direct Link**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces/1-69a50eb3-0000000000064c02d39a120d

### **2. ✅ OOM Failure Scenario**  
- **Trace ID**: `1-69a517d6-0000000000064c035ef781cd`
- **Job**: `spark-xray-test-failure-oom`
- **What to See**: Failure trace with fault=true, OOM error details
- **Direct Link**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces/1-69a517d6-0000000000064c035ef781cd

### **3. ✅ Early Failure Scenario (File Not Found)**
- **Trace ID**: `1-69a51b29-0000000000064c0391aeeee9`
- **Job**: `spark-xray-test-failure-file-not-found`
- **What to See**: Early failure trace created from EventBridge data
- **Direct Link**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces/1-69a51b29-0000000000064c0391aeeee9

---

## 🔍 How to Navigate X-Ray Console

### **Service Map View**
1. Go to: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/service-map
2. **What you'll see**:
   - Glue Job nodes for each job type
   - Response time and error rate metrics
   - Visual connections between services

### **Traces View**
1. Go to: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces
2. **Filter by time**: Set time range to "Last 6 hours" or "Last day"
3. **Filter by service**: Type "Glue Job" in the service filter
4. **What you'll see**:
   - List of all traces with duration and status
   - Red traces = failures, Green traces = success
   - Click any trace to see detailed timeline

### **Individual Trace Details**
When you click on a trace, you'll see:

#### **Timeline View**:
- **Root Segment**: "Glue Job: [job-name]" 
- **Subsegments**: "SQL Execution: [business-operation]"
- **Duration bars**: Visual representation of timing
- **Fault indicators**: Red highlights for failures

#### **Raw Data View**:
- **Annotations**: Searchable metadata (job_name, operation_category, etc.)
- **Metadata**: Complete business/technical/diagnostics information
- **Exception details**: Full error messages for failures

---

## 🎯 What to Look For in Each Trace Type

### **Success Trace Features**:
```
✅ Root Segment: "Glue Job: spark-xray-enterprise-sample-etl-dev"
✅ Subsegments: 
   - "SQL Execution: Read -> Filter"
   - "SQL Execution: Read -> Filter -> Aggregate" 
   - "SQL Execution: Read -> Filter -> Aggregate -> Write"
✅ Metadata: Complete business/technical/diagnostics sections
✅ Schema Version: "2.0"
```

### **Failure Trace Features**:
```
❌ Root Segment: Marked with fault=true (red in UI)
❌ Exception Details: Full error messages in cause section
❌ Business Names: "File Access Failure", "Memory Failure", etc.
❌ Diagnostics: executor_failures > 0, error_type populated
```

### **Early Failure Trace Features**:
```
⚠️ Source: Created from EventBridge data (no Spark logs)
⚠️ Business Name: "SQL Execution: File Access Failure"
⚠️ Operation Category: "Failure"
⚠️ Complete Error Context: Full exception message preserved
```

---

## 🔧 Filtering and Searching

### **Useful Filters in Traces View**:

1. **By Job Name**:
   ```
   annotation.job_name = "spark-xray-enterprise-sample-etl-dev"
   ```

2. **By Operation Type**:
   ```
   annotation.operation_category = "Failure"
   annotation.operation_category = "Aggregation"
   ```

3. **By Service**:
   ```
   service("Glue Job: spark-xray-enterprise-sample-etl-dev")
   ```

4. **Failures Only**:
   ```
   error = true OR fault = true
   ```

5. **By Duration**:
   ```
   duration > 30s
   ```

### **Time Range Selection**:
- **Last hour**: See most recent traces
- **Last 6 hours**: See all test traces from today
- **Custom range**: March 2, 2026 from 04:00 to 06:00 UTC

---

## 📱 Mobile/Quick Access

### **Bookmarks to Save**:
1. **Main Traces**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces
2. **Service Map**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/service-map
3. **Glue Job Filter**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces?filter=service(%22Glue%20Job%22)

---

## 🚨 Troubleshooting

### **If you don't see traces**:
1. **Check time range**: Expand to "Last 24 hours"
2. **Check region**: Ensure you're in us-east-1
3. **Check filters**: Clear all filters and search again
4. **Refresh**: Click refresh button in console

### **If traces appear empty**:
1. **Click on the trace**: Individual trace details show full information
2. **Check Raw Data tab**: Complete metadata is in raw data view
3. **Expand subsegments**: Click on subsegment names to see details

---

## 🎉 What Success Looks Like

When everything is working correctly, you should see:

### **In Service Map**:
- Multiple "Glue Job" nodes
- Some with error indicators (red)
- Response time metrics populated

### **In Traces List**:
- Green traces for successful jobs
- Red traces for failed jobs  
- Business-readable names in trace details
- Complete timing information

### **In Individual Traces**:
- Clear business operation names
- Complete metadata structure
- Proper fault marking for failures
- Full error context for debugging

---

**🔗 Start Here**: https://us-east-1.console.aws.amazon.com/xray/home?region=us-east-1#/traces

**Set time range to "Last 6 hours" and look for traces with "Glue Job" in the name!**