# V2 Schema Evolution - Enterprise Implementation

## Overview

This document describes the evolution from v1 to v2 schema in the enterprise version, implementing the enterprise-grade SQLExecution boundary approach as specified in `section_8_v2_execution_trace_schema.md`.

## Key Changes: v1 → v2

### 🏗️ Structural Changes

| Aspect | v1 (PoC) | v2 (Enterprise) |
|--------|----------|-----------------|
| **Subsegment Boundary** | Business operations | SQL executions |
| **Subsegment Count** | 3 per job (Read, Filter+Aggregate, Write) | 3 per job (SQL Exec 0, 1, 2) |
| **Naming Convention** | "Read Sales Data", "Filter and Aggregate" | "SQL Execution: Read → Filter → Aggregate" |
| **Schema Versioning** | None | `"schema_version": "2.0"` |
| **Metadata Structure** | Flat technical metadata | Structured business/technical/diagnostics |

### 📋 Schema Comparison

#### v1 Subsegment Structure
```json
{
  "name": "Filter and Aggregate",
  "annotations": {
    "operation_type": "Aggregate",
    "sql_execution_id": 1
  },
  "metadata": {
    "business": {
      "description": "Filter invalid records and aggregate by category"
    },
    "technical": {
      "source_path": "s3://bucket/input.csv",
      "format": "csv",
      "shuffle": true
    },
    "diagnostics": {
      "duration_sec": 1.26
    }
  }
}
```

#### v2 Subsegment Structure
```json
{
  "name": "SQL Execution: Read → Filter → Aggregate",
  "annotations": {
    "operation_category": "Aggregation",
    "sql_execution_id": 1,
    "spark_stage_ids": [13],
    "job_name": "spark-xray-poc-sample-etl"
  },
  "metadata": {
    "business": {
      "summary": "Read → Filter → Aggregate",
      "inputs": ["s3://bucket/input/sales.csv"],
      "outputs": ["Not detected"]
    },
    "technical": {
      "physical_plan_signature": "FileScan + Filter + HashAggregate + Exchange",
      "logical_operations": []
    },
    "diagnostics": {
      "duration_sec": 1.26,
      "input_rows": null,
      "output_rows": null,
      "executor_failures": 0,
      "task_retries": 0,
      "error_type": null,
      "spark_exception": null
    }
  }
}
```

## Implementation Phases

### ✅ Phase 1: Schema Restructure (COMPLETED)

**Implemented Features:**
- ✅ Schema versioning (`"schema_version": "2.0"`)
- ✅ SQLExecution boundary (one subsegment per SQL execution)
- ✅ v2 naming convention (`"SQL Execution: <business_summary>"`)
- ✅ Structured metadata sections (business/technical/diagnostics)
- ✅ Physical plan signature generation
- ✅ Business summary generation (deterministic rule-based)
- ✅ Operation category classification
- ✅ Stage ID association

**Key Functions:**
- `generate_xray_segments_v2()` - Main v2 segment generator
- `generate_sql_execution_subsegment_v2()` - v2 subsegment structure
- `generate_business_summary_v2()` - Rule-based summary generation
- `classify_operation_category_v2()` - Operation categorization
- `generate_physical_plan_signature()` - Compact plan representation

### 🚧 Phase 2: Logical Operation Structuring (PLANNED)

**Planned Features:**
- Parse physical plan into structured logical operations
- Populate `logical_operations[]` array with:
  ```json
  {
    "type": "Read|Filter|Aggregate|Write",
    "source_type": "S3|Catalog",
    "format": "csv|parquet|json",
    "path": "s3://bucket/path"
  }
  ```
- Enhanced business summary with source/target information
- Deterministic node-to-operation mapping

### 🔮 Phase 3: Diagnostic Enrichment (PLANNED)

**Planned Features:**
- Extract shuffle metrics (`shuffle_read_mb`, `shuffle_write_mb`)
- Extract memory metrics (`max_executor_memory_mb`)
- Extract row counts (`input_rows`, `output_rows`)
- Enhanced failure classification
- Task-level retry counting

### 🎯 Phase 4: Optimization (PLANNED)

**Planned Features:**
- Metadata size optimization
- X-Ray 64KB limit protection
- Performance improvements
- Advanced error handling

## Business Summary Generation

### Rule-Based Algorithm

The v2 implementation uses deterministic rules to generate business summaries:

```python
def generate_business_summary_v2(sql_exec, physical_plan):
    # Detect operations in physical plan
    has_read = 'filescan' in physical_plan.lower()
    has_filter = 'filter' in physical_plan.lower()
    has_aggregate = 'aggregate' in physical_plan.lower()
    has_write = 'insertintohadoop' in physical_plan.lower()
    
    # Build component chain
    components = []
    if has_read: components.append('Read')
    if has_filter: components.append('Filter')
    if has_aggregate: components.append('Aggregate')
    if has_write: components.append('Write')
    
    # Generate summary
    return ' → '.join(components) if len(components) > 1 else components[0]
```

### Example Outputs

| Physical Plan Content | Generated Summary |
|----------------------|-------------------|
| `FileScan + Filter + HashAggregate + Exchange + InsertIntoHadoop` | `Read → Filter → Aggregate → Write` |
| `FileScan csv [columns]` | `Read` |
| `HashAggregate + Exchange` | `Aggregate` |
| `InsertIntoHadoopFsRelation` | `Write` |

## Operation Category Classification

### Categories

- **ETL**: File scanning and basic transformations
- **Aggregation**: GroupBy and aggregate operations
- **Transformation**: Joins and complex transformations
- **Write**: Output operations

### Classification Logic

```python
def classify_operation_category_v2(physical_plan):
    if 'insertintohadoop' in plan_lower:
        return 'Write'
    elif 'aggregate' in plan_lower:
        return 'Aggregation'
    elif 'join' in plan_lower:
        return 'Transformation'
    elif 'filescan' in plan_lower:
        return 'ETL'
    else:
        return 'Transformation'
```

## Physical Plan Signature

### Purpose
Compact representation of the physical plan for quick identification and debugging.

### Generation Algorithm
```python
def generate_physical_plan_signature(physical_plan):
    # Extract key Spark nodes in order
    spark_nodes = [
        'FileScan', 'Filter', 'Project', 'HashAggregate', 
        'Exchange', 'BroadcastHashJoin', 'SortMergeJoin',
        'InsertIntoHadoopFsRelation'
    ]
    
    node_types = []
    for node in spark_nodes:
        if node in physical_plan:
            node_types.append(node)
    
    return ' + '.join(node_types)
```

### Example Signatures
- `FileScan + Filter + HashAggregate + Exchange + InsertIntoHadoopFsRelation`
- `FileScan + Project`
- `HashAggregate + Exchange`

## Stage Association

### Algorithm
Associates Spark stages with SQL executions based on temporal overlap:

```python
def get_associated_stage_ids(sql_exec, tree):
    sql_start = sql_exec.get('start_time')
    sql_end = sql_exec.get('end_time')
    
    associated_stages = []
    for stage_id, stage_info in tree.get('stages', {}).items():
        stage_start = stage_info.get('start_time')
        stage_end = stage_info.get('end_time')
        
        # Check temporal overlap
        if stages_overlap(sql_start, sql_end, stage_start, stage_end):
            associated_stages.append(stage_id)
    
    return associated_stages
```

## Testing

### Validation Script
Run the comprehensive test suite:

```bash
cd spark-xray-observability-enterprise
python test-v2-schema.py
```

### Test Coverage
- ✅ v2 segment structure validation
- ✅ Subsegment naming convention
- ✅ Metadata structure compliance
- ✅ Business summary generation
- ✅ Operation category classification
- ✅ Physical plan signature generation

## Migration Strategy

### Deployment Approach
1. **Parallel Deployment**: Deploy enterprise version alongside PoC
2. **Gradual Migration**: Route new jobs to enterprise version
3. **Validation Period**: Compare v1 and v2 outputs
4. **Full Cutover**: Switch all traffic to v2

### Backward Compatibility
- v1 traces remain intact in X-Ray
- v2 traces are clearly versioned
- No structural compatibility maintained (by design)
- Observability tooling can handle both versions

## Benefits of v2 Schema

### Enterprise Advantages
- **Stable Boundary**: SQLExecution is Spark-native and version-stable
- **Compact Structure**: Reduces X-Ray payload size
- **Maintainable**: Rule-based generation is predictable
- **Scalable**: Handles high-volume job environments
- **Debuggable**: Physical plan signatures aid troubleshooting

### Operational Benefits
- **Consistent Naming**: Deterministic business summaries
- **Rich Context**: Structured metadata for analysis
- **Failure Isolation**: Clear error attribution
- **Performance Insights**: Stage-level timing correlation

## Next Steps

1. **Deploy Phase 1**: Current v2 implementation to enterprise environment
2. **Validate Output**: Compare with PoC traces for accuracy
3. **Implement Phase 2**: Logical operations structuring
4. **Enhance Diagnostics**: Add Phase 3 metrics
5. **Optimize Performance**: Phase 4 improvements

---

**Schema Version**: 2.0  
**Implementation Status**: Phase 1 Complete  
**Next Phase**: Logical Operations Structuring  
**Target**: Production-Ready Enterprise Observability