import json
import boto3
import gzip
import time
from datetime import datetime
from typing import Dict, List, Any
from urllib.parse import urlparse

s3_client = boto3.client('s3')
xray_client = boto3.client('xray')

# Mapping Spark physical plan nodes to business operations
SPARK_NODE_MAPPING = {
    'FileScan': {'type': 'FileScan', 'label': 'Read Dataset'},
    'Filter': {'type': 'Filter', 'label': 'Filter Records'},
    'BroadcastHashJoin': {'type': 'Join', 'label': 'Join Dataset'},
    'SortMergeJoin': {'type': 'Join', 'label': 'Join Dataset'},
    'HashAggregate': {'type': 'Aggregate', 'label': 'Aggregate'},
    'Exchange': {'type': 'Shuffle', 'label': 'Shuffle Data'},
    'InsertIntoHadoopFsRelation': {'type': 'Write', 'label': 'Write Dataset'},
    'InsertIntoHadoopFsRelationCommand': {'type': 'Write', 'label': 'Write Dataset'},
    'Project': {'type': 'Transform', 'label': 'Transform Columns'},
}


def lambda_handler(event, context):
    """
    Main Lambda handler triggered by EventBridge on Glue job completion.
    Enhanced to handle early failures without Spark event logs.
    """
    print(f"Received event: {json.dumps(event)}")
    
    # Extract job details from EventBridge event
    detail = event.get('detail', {})
    job_name = detail.get('jobName')
    job_run_id = detail.get('jobRunId')
    state = detail.get('state')
    error_message = detail.get('message', '')
    
    if not job_name or not job_run_id:
        print("Missing job name or run ID")
        return {'statusCode': 400, 'body': 'Invalid event'}
    
    print(f"Processing job: {job_name}, run: {job_run_id}, state: {state}")
    
    # Try to get event log location from Glue job run
    event_log_path = get_event_log_path(job_name, job_run_id)
    
    # Download and parse event log if available
    events = []
    execution_tree = None
    
    if event_log_path:
        print(f"Event log path: {event_log_path}")
        events = download_and_parse_event_log(event_log_path)
        
        if events:
            print(f"Parsed {len(events)} events")
            # Build execution tree from Spark events
            execution_tree = build_execution_tree(events, job_name, job_run_id)
        else:
            print("No events parsed from event log")
    else:
        print("No event log path found")
    
    # If no Spark events available, create trace from EventBridge data
    if not events:
        print("Creating trace from EventBridge event data (early failure scenario)")
        execution_tree = build_execution_tree_from_eventbridge(event, job_name, job_run_id)
    
    # Generate X-Ray trace segments using v2 schema
    trace_id = generate_trace_id()
    segments = generate_xray_segments_v2(execution_tree, trace_id, job_name)
    
    # Submit to X-Ray
    submit_to_xray(segments)
    
    print(f"Successfully created X-Ray trace: {trace_id}")
    return {
        'statusCode': 200,
        'body': json.dumps({
            'trace_id': trace_id,
            'segments_created': len(segments),
            'source': 'spark_events' if events else 'eventbridge_data'
        })
    }


def get_event_log_path(job_name: str, job_run_id: str) -> str:
    """
    Get Spark event log path from Glue job run metadata.
    """
    glue_client = boto3.client('glue')
    
    try:
        # Get job definition to find event log path
        job_response = glue_client.get_job(JobName=job_name)
        job_args = job_response['Job'].get('DefaultArguments', {})
        
        # Get the spark event logs path from job configuration
        event_log_base = job_args.get('--spark-event-logs-path', '')
        
        if not event_log_base:
            print("No spark-event-logs-path in job configuration")
            return None
        
        # Construct full path with job run ID
        # Glue stores event logs as: {base_path}{job_run_id} (file, not directory)
        event_log_path = f"{event_log_base.rstrip('/')}/{job_run_id}"
        
        print(f"Constructed event log path: {event_log_path}")
        return event_log_path
    except Exception as e:
        print(f"Error getting job configuration: {e}")
        import traceback
        traceback.print_exc()
        return None


def download_and_parse_event_log(s3_path: str) -> List[Dict]:
    """
    Download Spark event log from S3 and parse JSON events.
    """
    parsed_url = urlparse(s3_path)
    bucket = parsed_url.netloc
    key = parsed_url.path.lstrip('/')
    
    try:
        print(f"Downloading event log from s3://{bucket}/{key}")
        
        # Try to get the file directly first
        try:
            response = s3_client.get_object(Bucket=bucket, Key=key)
            content = response['Body'].read()
            
            # Handle gzip compression
            if key.endswith('.gz'):
                content = gzip.decompress(content)
            
            # Parse line-delimited JSON
            events = []
            for line in content.decode('utf-8').splitlines():
                if line.strip():
                    try:
                        events.append(json.loads(line))
                    except json.JSONDecodeError as e:
                        print(f"Failed to parse line: {e}")
                        continue
            
            print(f"Successfully parsed {len(events)} events from file")
            return events
            
        except s3_client.exceptions.NoSuchKey:
            print(f"File not found at {key}, trying as prefix...")
            
            # If direct file doesn't exist, try listing with prefix
            response = s3_client.list_objects_v2(Bucket=bucket, Prefix=key)
            
            if 'Contents' not in response:
                print(f"No files found at {s3_path}")
                return []
            
            events = []
            
            # Process each event log file (skip .inprogress files)
            for obj in response['Contents']:
                file_key = obj['Key']
                
                # Skip in-progress files
                if file_key.endswith('.inprogress'):
                    print(f"Skipping in-progress file: {file_key}")
                    continue
                
                print(f"Processing file: {file_key}")
                
                # Download file
                response = s3_client.get_object(Bucket=bucket, Key=file_key)
                content = response['Body'].read()
                
                # Handle gzip compression
                if file_key.endswith('.gz'):
                    content = gzip.decompress(content)
                
                # Parse line-delimited JSON
                for line in content.decode('utf-8').splitlines():
                    if line.strip():
                        try:
                            events.append(json.loads(line))
                        except json.JSONDecodeError as e:
                            print(f"Failed to parse line: {e}")
                            continue
            
            print(f"Successfully parsed {len(events)} events from {len(response['Contents'])} files")
            return events
            
    except Exception as e:
        print(f"Error downloading event log: {e}")
        import traceback
        traceback.print_exc()
        return []


def build_execution_tree(events: List[Dict], job_name: str, job_run_id: str) -> Dict:
    """
    Build execution tree from Spark events.
    """
    tree = {
        'job_name': job_name,
        'job_run_id': job_run_id,
        'start_time': None,
        'end_time': None,
        'sql_executions': {},
        'stages': {},
        'failures': []
    }
    
    for event in events:
        event_type = event.get('Event', '')
        
        # Track application start/end
        if event_type == 'SparkListenerApplicationStart':
            tree['start_time'] = event.get('Timestamp', 0) / 1000.0
        elif event_type == 'SparkListenerApplicationEnd':
            tree['end_time'] = event.get('Timestamp', 0) / 1000.0
        
        # Track SQL executions
        elif event_type == 'org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart':
            sql_id = event.get('executionId')
            tree['sql_executions'][sql_id] = {
                'id': sql_id,
                'description': event.get('description', ''),
                'physical_plan': event.get('physicalPlanDescription', ''),
                'start_time': event.get('time', 0) / 1000.0,
                'end_time': None,
                'stages': []
            }
        
        elif event_type == 'org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd':
            sql_id = event.get('executionId')
            if sql_id in tree['sql_executions']:
                tree['sql_executions'][sql_id]['end_time'] = event.get('time', 0) / 1000.0
        
        # Track stages
        elif event_type == 'SparkListenerStageSubmitted':
            stage_info = event.get('Stage Info', {})
            stage_id = stage_info.get('Stage ID')
            tree['stages'][stage_id] = {
                'id': stage_id,
                'name': stage_info.get('Stage Name', ''),
                'num_tasks': stage_info.get('Number of Tasks', 0),
                'start_time': event.get('Stage Info', {}).get('Submission Time', 0) / 1000.0,
                'end_time': None,
                'failed': False
            }
        
        elif event_type == 'SparkListenerStageCompleted':
            stage_info = event.get('Stage Info', {})
            stage_id = stage_info.get('Stage ID')
            if stage_id in tree['stages']:
                tree['stages'][stage_id]['end_time'] = stage_info.get('Completion Time', 0) / 1000.0
                tree['stages'][stage_id]['failed'] = stage_info.get('Failure Reason') is not None
                
                if tree['stages'][stage_id]['failed']:
                    tree['failures'].append({
                        'stage_id': stage_id,
                        'reason': stage_info.get('Failure Reason', 'Unknown')
                    })
    
    return tree


def build_execution_tree_from_eventbridge(event, job_name: str, job_run_id: str) -> Dict:
    """
    Build execution tree from EventBridge event data when no Spark event logs are available.
    This handles early failures that occur before Spark can write event logs.
    """
    detail = event.get('detail', {})
    state = detail.get('state', 'UNKNOWN')
    error_message = detail.get('message', '')
    severity = detail.get('severity', 'INFO')
    
    # Get job timing from Glue API if possible
    start_time = time.time()
    end_time = time.time()
    
    try:
        # Try to get actual job timing from Glue API
        glue_client = boto3.client('glue')
        job_run = glue_client.get_job_run(JobName=job_name, RunId=job_run_id)
        
        job_run_data = job_run['JobRun']
        if 'StartedOn' in job_run_data:
            start_time = job_run_data['StartedOn'].timestamp()
        if 'CompletedOn' in job_run_data:
            end_time = job_run_data['CompletedOn'].timestamp()
        elif 'LastModifiedOn' in job_run_data:
            end_time = job_run_data['LastModifiedOn'].timestamp()
            
    except Exception as e:
        print(f"Could not get job timing from Glue API: {e}")
        # Use current time as fallback
        pass
    
    # Create a synthetic execution tree for early failure
    execution_tree = {
        'job_name': job_name,
        'job_run_id': job_run_id,
        'start_time': start_time,
        'end_time': end_time,
        'state': state,
        'sql_executions': {},
        'failures': [],
        'source': 'eventbridge_early_failure'
    }
    
    # Add failure information if job failed
    if state == 'FAILED' and error_message:
        execution_tree['failures'] = [{
            'reason': error_message,
            'severity': severity,
            'stage': 'job_initialization',
            'timestamp': end_time
        }]
        
        # Create a synthetic SQL execution representing the failure point
        failure_execution = {
            'id': 0,
            'description': f'Job Initialization Failure: {error_message}',
            'start_time': start_time,
            'end_time': end_time,
            'physical_plan': 'Early failure - no physical plan available',
            'failure_reason': error_message,
            'failure_type': classify_failure_type(error_message),
            'stage_ids': [],
            'metrics': {}
        }
        
        execution_tree['sql_executions'][0] = failure_execution
    
    return execution_tree


def classify_failure_type(error_message: str) -> str:
    """
    Classify the type of failure based on error message.
    """
    error_lower = error_message.lower()
    
    if 'path does not exist' in error_lower or 'file not found' in error_lower:
        return 'FileNotFound'
    elif 'access denied' in error_lower or 'permission' in error_lower:
        return 'PermissionDenied'
    elif 'out of memory' in error_lower or 'memory' in error_lower:
        return 'OutOfMemory'
    elif 'timeout' in error_lower:
        return 'Timeout'
    elif 'connection' in error_lower:
        return 'ConnectionError'
    elif 'analysis' in error_lower or 'schema' in error_lower:
        return 'SchemaError'
    else:
        return 'UnknownError'
    """
    Build execution tree from Spark events.
    """
    tree = {
        'job_name': job_name,
        'job_run_id': job_run_id,
        'start_time': None,
        'end_time': None,
        'sql_executions': {},
        'stages': {},
        'failures': []
    }
    
    for event in events:
        event_type = event.get('Event', '')
        
        # Track application start/end
        if event_type == 'SparkListenerApplicationStart':
            tree['start_time'] = event.get('Timestamp', 0) / 1000.0
        elif event_type == 'SparkListenerApplicationEnd':
            tree['end_time'] = event.get('Timestamp', 0) / 1000.0
        
        # Track SQL executions
        elif event_type == 'org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart':
            sql_id = event.get('executionId')
            tree['sql_executions'][sql_id] = {
                'id': sql_id,
                'description': event.get('description', ''),
                'physical_plan': event.get('physicalPlanDescription', ''),
                'start_time': event.get('time', 0) / 1000.0,
                'end_time': None,
                'stages': []
            }
        
        elif event_type == 'org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd':
            sql_id = event.get('executionId')
            if sql_id in tree['sql_executions']:
                tree['sql_executions'][sql_id]['end_time'] = event.get('time', 0) / 1000.0
        
        # Track stages
        elif event_type == 'SparkListenerStageSubmitted':
            stage_info = event.get('Stage Info', {})
            stage_id = stage_info.get('Stage ID')
            tree['stages'][stage_id] = {
                'id': stage_id,
                'name': stage_info.get('Stage Name', ''),
                'num_tasks': stage_info.get('Number of Tasks', 0),
                'start_time': event.get('Stage Info', {}).get('Submission Time', 0) / 1000.0,
                'end_time': None,
                'failed': False
            }
        
        elif event_type == 'SparkListenerStageCompleted':
            stage_info = event.get('Stage Info', {})
            stage_id = stage_info.get('Stage ID')
            if stage_id in tree['stages']:
                tree['stages'][stage_id]['end_time'] = stage_info.get('Completion Time', 0) / 1000.0
                tree['stages'][stage_id]['failed'] = stage_info.get('Failure Reason') is not None
                
                if tree['stages'][stage_id]['failed']:
                    tree['failures'].append({
                        'stage_id': stage_id,
                        'reason': stage_info.get('Failure Reason', 'Unknown')
                    })
    
    return tree


def generate_xray_segments_v2(tree: Dict, trace_id: str, job_name: str) -> List[Dict]:
    """
    Generate X-Ray segment documents using v2 schema (SQLExecution boundary).
    Phase 1: Schema restructure with versioning.
    """
    segments = []
    
    # Create root segment for the job
    segment_id = generate_segment_id()
    start_time = tree.get('start_time') or time.time()
    end_time = tree.get('end_time') or time.time()
    
    root_segment = {
        'trace_id': trace_id,
        'id': segment_id,
        'name': f"Glue Job: {job_name}",
        'start_time': start_time,
        'end_time': end_time,
        'schema_version': '2.0',  # v2 Schema versioning
        'annotations': {
            'job_name': job_name,
            'job_run_id': tree.get('job_run_id', ''),
            'service': 'AWS Glue'
        },
        'metadata': {
            'glue': {
                'job_name': job_name,
                'run_id': tree.get('job_run_id', ''),
                'sql_executions': len(tree.get('sql_executions', {})),
                'schema_version': '2.0'
            }
        }
    }
    
    # Generate subsegments for SQL executions (v2 approach)
    subsegments = []
    for sql_id, sql_exec in tree.get('sql_executions', {}).items():
        subsegment = generate_sql_execution_subsegment_v2(sql_exec, segment_id, tree)
        if subsegment:
            subsegments.append(subsegment)
    
    root_segment['subsegments'] = subsegments
    
    # Mark as fault if there were failures
    if tree.get('failures'):
        root_segment['fault'] = True
        root_segment['cause'] = {
            'exceptions': [
                {
                    'message': f['reason']
                } for f in tree['failures'][:5]  # Limit to 5
            ]
        }
    
    segments.append(root_segment)
    return segments


def generate_sql_execution_subsegment_v2(sql_exec: Dict, parent_id: str, tree: Dict) -> Dict:
    """
    Generate v2 subsegment for SQL execution with structured metadata.
    Phase 1: Basic v2 structure with business summary generation.
    """
    physical_plan = sql_exec.get('physical_plan', '')
    description = sql_exec.get('description', '')
    
    # Generate business summary from SQL execution
    business_summary = generate_business_summary_v2(sql_exec, physical_plan)
    
    # Extract operation category
    operation_category = classify_operation_category_v2(physical_plan)
    
    # Get stage IDs associated with this SQL execution
    stage_ids = get_associated_stage_ids(sql_exec, tree)
    
    # Create subsegment with v2 schema
    subsegment_id = generate_segment_id()
    start_time = sql_exec.get('start_time', time.time())
    end_time = sql_exec.get('end_time', time.time())
    
    subsegment = {
        'id': subsegment_id,
        'name': f"SQL Execution: {business_summary}",  # v2 naming convention
        'start_time': start_time,
        'end_time': end_time,
        'fault': False,
        'error': False,
        'annotations': {
            'operation_category': operation_category,
            'sql_execution_id': sql_exec.get('id'),
            'spark_stage_ids': stage_ids,
            'job_name': tree.get('job_name', '')
        },
        'metadata': {
            'business': generate_business_metadata_v2(sql_exec, physical_plan),
            'technical': generate_technical_metadata_v2(physical_plan),
            'diagnostics': generate_diagnostics_metadata_v2(sql_exec, tree, stage_ids)
        }
    }
    
    return subsegment


def generate_business_summary_v2(sql_exec: Dict, physical_plan: str) -> str:
    """
    Generate deterministic business summary for SQL execution.
    Rule-based string builder as per enterprise guidance.
    Enhanced to handle early failure scenarios.
    """
    description = sql_exec.get('description', '').lower()
    
    # Handle early failure scenarios
    if 'failure' in description or sql_exec.get('failure_reason'):
        failure_type = sql_exec.get('failure_type', 'Unknown')
        if failure_type == 'FileNotFound':
            return 'File Access Failure'
        elif failure_type == 'PermissionDenied':
            return 'Permission Failure'
        elif failure_type == 'OutOfMemory':
            return 'Memory Failure'
        elif failure_type == 'SchemaError':
            return 'Schema Validation Failure'
        else:
            return 'Job Initialization Failure'
    
    # Detect primary operation patterns
    has_read = 'filescan' in physical_plan.lower() or 'relation' in physical_plan.lower()
    has_filter = 'filter' in physical_plan.lower()
    has_aggregate = 'aggregate' in physical_plan.lower()
    has_write = 'insertintohadoop' in physical_plan.lower()
    
    # Build summary components
    components = []
    
    if has_read:
        components.append('Read')
    if has_filter:
        components.append('Filter')
    if has_aggregate:
        components.append('Aggregate')
    if has_write:
        components.append('Write')
    
    # Generate summary (using ASCII arrow instead of Unicode)
    if len(components) > 1:
        return ' -> '.join(components)  # Changed from → to ->
    elif components:
        return components[0]
    else:
        # Fallback based on description
        if 'count' in description:
            return 'Count Records'
        elif 'parquet' in description:
            return 'Write Parquet'
        elif 'csv' in description:
            return 'Read CSV'
        else:
            return 'Data Processing'


def classify_operation_category_v2(physical_plan: str) -> str:
    """
    Classify SQL execution into operation category.
    Enhanced to handle early failure scenarios.
    """
    plan_lower = physical_plan.lower()
    
    # Handle early failure scenarios
    if 'early failure' in plan_lower or 'no physical plan' in plan_lower:
        return 'Failure'
    
    if 'insertintohadoop' in plan_lower:
        return 'Write'
    elif 'aggregate' in plan_lower or 'groupby' in plan_lower:
        return 'Aggregation'
    elif 'join' in plan_lower:
        return 'Transformation'
    elif 'filter' in plan_lower and 'filescan' in plan_lower:
        return 'ETL'
    elif 'filescan' in plan_lower:
        return 'ETL'
    else:
        return 'Transformation'


def generate_business_metadata_v2(sql_exec: Dict, physical_plan: str) -> Dict:
    """
    Generate business metadata section for v2 schema.
    Enhanced to provide specific, actionable information for support staff.
    """
    import re
    
    # Extract specific data sources and targets
    inputs = extract_specific_data_sources(physical_plan, sql_exec.get('description', ''))
    outputs = extract_specific_data_targets(physical_plan, sql_exec.get('description', ''))
    
    # Generate detailed business summary with specifics
    business_summary = generate_detailed_business_summary(sql_exec, physical_plan, inputs, outputs)
    
    # Extract business context
    business_context = extract_business_context(sql_exec, physical_plan)
    
    return {
        'summary': business_summary,
        'inputs': inputs if inputs else ['No data sources detected'],
        'outputs': outputs if outputs else ['No data targets detected'],
        'operation_details': business_context.get('operation_details', 'Standard data processing'),
        'data_volume_estimate': business_context.get('data_volume', 'Unknown'),
        'business_impact': business_context.get('impact', 'Data pipeline operation')
    }


def extract_specific_data_sources(physical_plan: str, description: str) -> List[str]:
    """
    Extract specific data sources with meaningful names and context.
    """
    import re
    sources = []
    
    # Extract S3 paths with context
    s3_paths = re.findall(r's3://[^\s,\]"\']+', physical_plan + ' ' + description)
    
    for path in s3_paths:
        # Clean up path
        path = path.rstrip(',)]}"\'')
        
        # Categorize and add context
        if any(keyword in path.lower() for keyword in ['/input/', 'source', 'raw', 'landing']):
            # Extract meaningful name
            filename = path.split('/')[-1] if '/' in path else path
            folder = path.split('/')[-2] if path.count('/') > 2 else 'root'
            sources.append(f"Source: {filename} (from {folder})")
        elif path.endswith(('.csv', '.parquet', '.json', '.avro')):
            filename = path.split('/')[-1]
            sources.append(f"Data File: {filename}")
    
    # Extract table references
    table_refs = re.findall(r'(?:FROM|JOIN)\s+([a-zA-Z_][a-zA-Z0-9_]*(?:\.[a-zA-Z_][a-zA-Z0-9_]*)?)', 
                           description, re.IGNORECASE)
    for table in table_refs:
        sources.append(f"Table: {table}")
    
    # Remove duplicates while preserving order
    seen = set()
    unique_sources = []
    for source in sources:
        if source not in seen:
            seen.add(source)
            unique_sources.append(source)
    
    return unique_sources


def extract_specific_data_targets(physical_plan: str, description: str) -> List[str]:
    """
    Extract specific data targets with meaningful names and context.
    """
    import re
    targets = []
    
    # Extract S3 output paths with context
    s3_paths = re.findall(r's3://[^\s,\]"\']+', physical_plan + ' ' + description)
    
    seen_paths = set()
    for path in s3_paths:
        # Clean up path
        path = path.rstrip(',)]}"\'')
        
        # Skip if already seen (deduplication)
        if path in seen_paths:
            continue
        seen_paths.add(path)
        
        # Categorize output paths
        if any(keyword in path.lower() for keyword in ['/output/', 'result', 'target', 'processed']):
            # Extract meaningful name
            if path.endswith('/'):
                folder_name = path.rstrip('/').split('/')[-1]
                targets.append(f"Output Folder: {folder_name}")
            else:
                filename = path.split('/')[-1] if '/' in path else path
                targets.append(f"Output File: {filename}")
    
    # Extract INSERT INTO targets
    insert_refs = re.findall(r'INSERT\s+INTO\s+([a-zA-Z_][a-zA-Z0-9_]*(?:\.[a-zA-Z_][a-zA-Z0-9_]*)?)', 
                            description, re.IGNORECASE)
    for table in insert_refs:
        targets.append(f"Target Table: {table}")
    
    return targets


def generate_detailed_business_summary(sql_exec: Dict, physical_plan: str, inputs: List[str], outputs: List[str]) -> str:
    """
    Generate detailed business summary with specific operations and data context.
    """
    description = sql_exec.get('description', '').lower()
    
    # Handle early failure scenarios first
    if 'failure' in description or sql_exec.get('failure_reason'):
        failure_type = sql_exec.get('failure_type', 'Unknown')
        if failure_type == 'FileNotFound':
            return 'File Access Failure: Source data not found'
        elif failure_type == 'PermissionDenied':
            return 'Permission Failure: Access denied to data source'
        elif failure_type == 'OutOfMemory':
            return 'Memory Failure: Insufficient resources for data processing'
        elif failure_type == 'SchemaError':
            return 'Schema Validation Failure: Data format mismatch'
        else:
            return 'Job Initialization Failure: Pre-processing error'
    
    # Extract specific operations from physical plan
    operations = []
    plan_lower = physical_plan.lower()
    
    # Detect specific operations with context
    if 'filescan' in plan_lower:
        source_info = inputs[0] if inputs else 'unknown source'
        operations.append(f"Read from {source_info}")
    
    if 'filter' in plan_lower:
        # Try to extract filter conditions
        filter_info = extract_filter_conditions(physical_plan)
        operations.append(f"Filter records ({filter_info})")
    
    if 'join' in plan_lower:
        join_type = extract_join_type(physical_plan)
        operations.append(f"Join datasets ({join_type})")
    
    if 'aggregate' in plan_lower or 'groupby' in plan_lower:
        agg_info = extract_aggregation_info(physical_plan)
        operations.append(f"Aggregate data ({agg_info})")
    
    if 'exchange' in plan_lower:
        operations.append("Shuffle data across partitions")
    
    if 'insertintohadoop' in plan_lower or 'write' in plan_lower:
        target_info = outputs[0] if outputs else 'unknown target'
        operations.append(f"Write to {target_info}")
    
    # Build comprehensive summary
    if operations:
        return ' → '.join(operations)
    else:
        # Fallback with context
        if inputs and outputs:
            return f"Process data from {inputs[0]} to {outputs[0]}"
        elif 'count' in description:
            return 'Count records in dataset'
        else:
            return 'Data transformation operation'


def extract_filter_conditions(physical_plan: str) -> str:
    """
    Extract filter conditions from physical plan.
    """
    import re
    
    # Look for filter conditions
    filter_matches = re.findall(r'Filter\s*\(([^)]+)\)', physical_plan, re.IGNORECASE)
    if filter_matches:
        condition = filter_matches[0]
        # Simplify condition for readability
        if len(condition) > 50:
            return "complex conditions"
        return condition
    
    return "data quality filters"


def extract_join_type(physical_plan: str) -> str:
    """
    Extract join type and context from physical plan.
    """
    plan_lower = physical_plan.lower()
    
    if 'broadcasthashjoin' in plan_lower:
        return "broadcast join - small table optimization"
    elif 'sortmergejoin' in plan_lower:
        return "sort-merge join - large tables"
    elif 'inner' in plan_lower:
        return "inner join"
    elif 'left' in plan_lower:
        return "left join"
    elif 'right' in plan_lower:
        return "right join"
    else:
        return "table join"


def extract_aggregation_info(physical_plan: str) -> str:
    """
    Extract aggregation information from physical plan.
    """
    import re
    
    # Look for aggregation functions
    agg_functions = re.findall(r'(sum|count|avg|max|min|collect_list)\s*\([^)]*\)', 
                              physical_plan, re.IGNORECASE)
    
    if agg_functions:
        functions = [func.split('(')[0].lower() for func in agg_functions[:3]]  # Limit to 3
        return f"functions: {', '.join(functions)}"
    
    # Look for group by
    if 'groupby' in physical_plan.lower():
        return "group by operations"
    
    return "summary calculations"


def extract_business_context(sql_exec: Dict, physical_plan: str) -> Dict:
    """
    Extract business context and operational details.
    """
    description = sql_exec.get('description', '')
    
    # Estimate data volume based on plan complexity
    data_volume = "Unknown"
    if 'exchange' in physical_plan.lower():
        data_volume = "Large dataset (requires shuffling)"
    elif 'broadcast' in physical_plan.lower():
        data_volume = "Mixed: large + small datasets"
    elif 'filescan' in physical_plan.lower():
        data_volume = "File-based processing"
    
    # Determine operation details
    operation_details = "Standard data processing"
    if 'join' in physical_plan.lower():
        operation_details = "Data integration and enrichment"
    elif 'aggregate' in physical_plan.lower():
        operation_details = "Data summarization and analytics"
    elif 'filter' in physical_plan.lower():
        operation_details = "Data filtering and selection"
    
    # Assess business impact
    business_impact = "Data pipeline operation"
    if any(keyword in description.lower() for keyword in ['sales', 'revenue', 'customer']):
        business_impact = "Business-critical data processing"
    elif any(keyword in description.lower() for keyword in ['etl', 'transform', 'load']):
        business_impact = "Data warehouse ETL operation"
    elif any(keyword in description.lower() for keyword in ['report', 'analytics', 'summary']):
        business_impact = "Reporting and analytics operation"
    
    return {
        'operation_details': operation_details,
        'data_volume': data_volume,
        'impact': business_impact
    }


def generate_technical_metadata_v2(physical_plan: str) -> Dict:
    """
    Generate technical metadata with actual logical operations and detailed plan analysis.
    """
    # Extract logical operations from physical plan
    logical_operations = parse_logical_operations_from_plan(physical_plan)
    
    # Generate detailed physical plan signature
    detailed_signature = generate_detailed_physical_signature(physical_plan)
    
    # Extract performance characteristics
    performance_hints = extract_performance_characteristics(physical_plan)
    
    return {
        'physical_plan_signature': detailed_signature,
        'logical_operations': logical_operations,
        'performance_characteristics': performance_hints,
        'optimization_applied': extract_spark_optimizations(physical_plan),
        'data_flow_pattern': extract_data_flow_pattern(physical_plan)
    }


def parse_logical_operations_from_plan(physical_plan: str) -> List[Dict]:
    """
    Parse physical plan to extract structured logical operations.
    """
    import re
    operations = []
    
    # Split plan into lines and parse each operation
    lines = physical_plan.split('\n')
    
    for line in lines:
        line = line.strip()
        if not line or line.startswith('==') or line.startswith('--'):
            continue
            
        # Parse different operation types
        operation = None
        
        # FileScan operations
        if 'FileScan' in line:
            operation = parse_filescan_operation(line)
        
        # Filter operations
        elif 'Filter' in line:
            operation = parse_filter_operation(line)
        
        # Join operations
        elif any(join_type in line for join_type in ['Join', 'BroadcastHashJoin', 'SortMergeJoin']):
            operation = parse_join_operation(line)
        
        # Aggregation operations
        elif any(agg_type in line for agg_type in ['HashAggregate', 'Aggregate']):
            operation = parse_aggregate_operation(line)
        
        # Exchange/Shuffle operations
        elif 'Exchange' in line:
            operation = parse_exchange_operation(line)
        
        # Write operations
        elif 'InsertIntoHadoopFsRelation' in line:
            operation = parse_write_operation(line)
        
        # Project operations
        elif 'Project' in line:
            operation = parse_project_operation(line)
        
        if operation:
            operations.append(operation)
    
    return operations


def parse_filescan_operation(line: str) -> Dict:
    """Parse FileScan operation details."""
    import re
    
    # Extract file format
    format_match = re.search(r'format=(\w+)', line)
    file_format = format_match.group(1) if format_match else 'unknown'
    
    # Extract location
    location_match = re.search(r'Location:\s*([^,\]]+)', line)
    location = location_match.group(1).strip() if location_match else 'unknown'
    
    # Extract partition info
    partition_filters = 'none'
    if 'PartitionFilters' in line:
        partition_filters = 'applied'
    
    return {
        'type': 'FileScan',
        'operation': 'Read data from storage',
        'details': {
            'format': file_format,
            'location': location,
            'partition_filters': partition_filters
        }
    }


def parse_filter_operation(line: str) -> Dict:
    """Parse Filter operation details."""
    import re
    
    # Extract filter condition
    condition_match = re.search(r'Filter\s*\(([^)]+)\)', line)
    condition = condition_match.group(1) if condition_match else 'complex condition'
    
    # Simplify condition for readability
    if len(condition) > 100:
        condition = condition[:97] + '...'
    
    return {
        'type': 'Filter',
        'operation': 'Filter records',
        'details': {
            'condition': condition,
            'pushdown': 'predicate pushdown' if 'PushedFilters' in line else 'post-scan filter'
        }
    }


def parse_join_operation(line: str) -> Dict:
    """Parse Join operation details."""
    join_type = 'inner'
    if 'BroadcastHashJoin' in line:
        join_type = 'broadcast hash join'
    elif 'SortMergeJoin' in line:
        join_type = 'sort-merge join'
    
    # Extract join condition if available
    condition = 'key-based join'
    if '=' in line:
        condition = 'equality join'
    
    return {
        'type': 'Join',
        'operation': 'Join datasets',
        'details': {
            'join_type': join_type,
            'condition': condition,
            'optimization': 'broadcast' if 'Broadcast' in line else 'shuffle-based'
        }
    }


def parse_aggregate_operation(line: str) -> Dict:
    """Parse Aggregation operation details."""
    import re
    
    # Extract aggregation functions
    functions = []
    for func in ['sum', 'count', 'avg', 'max', 'min', 'collect_list']:
        if func in line.lower():
            functions.append(func)
    
    # Extract grouping info
    grouping = 'no grouping'
    if 'keys=' in line:
        grouping = 'grouped aggregation'
    
    return {
        'type': 'Aggregate',
        'operation': 'Aggregate data',
        'details': {
            'functions': functions if functions else ['summary functions'],
            'grouping': grouping,
            'partial': 'partial' if 'partial' in line.lower() else 'final'
        }
    }


def parse_exchange_operation(line: str) -> Dict:
    """Parse Exchange/Shuffle operation details."""
    import re
    
    # Extract partitioning strategy
    partitioning = 'hash partitioning'
    if 'SinglePartition' in line:
        partitioning = 'single partition'
    elif 'RoundRobin' in line:
        partitioning = 'round-robin'
    
    return {
        'type': 'Exchange',
        'operation': 'Shuffle data',
        'details': {
            'partitioning': partitioning,
            'purpose': 'data redistribution for next operation'
        }
    }


def parse_write_operation(line: str) -> Dict:
    """Parse Write operation details."""
    import re
    
    # Extract output format
    format_match = re.search(r'format=(\w+)', line)
    output_format = format_match.group(1) if format_match else 'unknown'
    
    # Extract location
    location_match = re.search(r'Location:\s*([^,\]]+)', line)
    location = location_match.group(1).strip() if location_match else 'unknown'
    
    return {
        'type': 'Write',
        'operation': 'Write data to storage',
        'details': {
            'format': output_format,
            'location': location,
            'mode': 'overwrite' if 'overwrite' in line.lower() else 'append'
        }
    }


def parse_project_operation(line: str) -> Dict:
    """Parse Project operation details."""
    return {
        'type': 'Project',
        'operation': 'Select and transform columns',
        'details': {
            'purpose': 'column selection and expression evaluation'
        }
    }


def generate_detailed_physical_signature(physical_plan: str) -> str:
    """
    Generate detailed physical plan signature with actual operation details.
    """
    operations = []
    
    # Extract main operations in order
    if 'FileScan' in physical_plan:
        operations.append('FileScan(data_source)')
    if 'Filter' in physical_plan:
        operations.append('Filter(conditions)')
    if 'Project' in physical_plan:
        operations.append('Project(columns)')
    if 'BroadcastHashJoin' in physical_plan:
        operations.append('BroadcastJoin(small_table)')
    elif 'SortMergeJoin' in physical_plan:
        operations.append('SortMergeJoin(large_tables)')
    if 'HashAggregate' in physical_plan:
        operations.append('HashAggregate(group_by)')
    if 'Exchange' in physical_plan:
        operations.append('Exchange(shuffle)')
    if 'InsertIntoHadoopFsRelation' in physical_plan:
        operations.append('Write(output_target)')
    
    return ' → '.join(operations) if operations else 'Simple operation'


def extract_performance_characteristics(physical_plan: str) -> Dict:
    """
    Extract performance characteristics from physical plan.
    """
    characteristics = {}
    
    # Detect performance patterns
    if 'BroadcastHashJoin' in physical_plan:
        characteristics['join_optimization'] = 'Broadcast join - optimized for small table'
    elif 'SortMergeJoin' in physical_plan:
        characteristics['join_optimization'] = 'Sort-merge join - suitable for large tables'
    
    if 'Exchange' in physical_plan:
        characteristics['data_movement'] = 'Shuffle required - network intensive'
    else:
        characteristics['data_movement'] = 'No shuffle - local processing'
    
    if 'PartitionFilters' in physical_plan:
        characteristics['partition_pruning'] = 'Enabled - reduces data scan'
    
    if 'PushedFilters' in physical_plan:
        characteristics['predicate_pushdown'] = 'Enabled - filters at source'
    
    return characteristics


def extract_spark_optimizations(physical_plan: str) -> List[str]:
    """
    Extract Spark optimizations applied to the plan.
    """
    optimizations = []
    
    if 'BroadcastHashJoin' in physical_plan:
        optimizations.append('Broadcast join optimization')
    
    if 'PushedFilters' in physical_plan:
        optimizations.append('Predicate pushdown')
    
    if 'PartitionFilters' in physical_plan:
        optimizations.append('Partition pruning')
    
    if 'ColumnarToRow' in physical_plan:
        optimizations.append('Columnar processing')
    
    if not optimizations:
        optimizations.append('Standard processing - no special optimizations')
    
    return optimizations


def extract_data_flow_pattern(physical_plan: str) -> str:
    """
    Extract data flow pattern from physical plan.
    """
    if 'BroadcastHashJoin' in physical_plan:
        return 'Star schema pattern - fact table with dimension lookups'
    elif 'SortMergeJoin' in physical_plan:
        return 'Large table join pattern - distributed processing'
    elif 'HashAggregate' in physical_plan and 'Exchange' in physical_plan:
        return 'Aggregation pattern - group-by with shuffle'
    elif 'FileScan' in physical_plan and 'InsertIntoHadoopFsRelation' in physical_plan:
        return 'ETL pattern - extract, transform, load'
    else:
        return 'Simple processing pattern - linear data flow'


def generate_physical_plan_signature(physical_plan: str) -> str:
    """
    Generate compact physical plan signature.
    """
    # Extract key node types in order
    node_types = []
    
    # Common Spark nodes in typical order
    spark_nodes = [
        'FileScan', 'Filter', 'Project', 'HashAggregate', 
        'Exchange', 'BroadcastHashJoin', 'SortMergeJoin',
        'InsertIntoHadoopFsRelation'
    ]
    
    for node in spark_nodes:
        if node in physical_plan:
            node_types.append(node)
    
    return ' + '.join(node_types) if node_types else 'Unknown Plan'


def generate_diagnostics_metadata_v2(sql_exec: Dict, tree: Dict, stage_ids: List[int]) -> Dict:
    """
    Generate diagnostics metadata for v2 schema.
    Phase 1: Basic metrics, Phase 2: Enhanced metrics.
    Enhanced to handle early failure scenarios.
    """
    # Calculate duration
    start_time = sql_exec.get('start_time', 0)
    end_time = sql_exec.get('end_time', 0)
    duration_sec = round(end_time - start_time, 2) if start_time and end_time else 0
    
    # Count failures and retries from associated stages
    executor_failures = 0
    task_retries = 0
    
    for stage_id in stage_ids:
        stage_info = tree.get('stages', {}).get(stage_id, {})
        if stage_info.get('failed'):
            executor_failures += 1
    
    # Get failure information - prioritize SQL execution level failures
    error_type = sql_exec.get('failure_reason')
    spark_exception = sql_exec.get('failure_reason')
    
    # If no SQL-level failure, check tree-level failures
    if not error_type:
        failures = tree.get('failures', [])
        if failures:
            first_failure = failures[0]
            error_type = first_failure.get('reason', 'Unknown')
            spark_exception = first_failure.get('reason', 'Unknown')
    
    # For early failures, mark as executor failure
    if sql_exec.get('failure_type'):
        executor_failures = max(1, executor_failures)  # Ensure at least 1 failure is recorded
    
    return {
        'duration_sec': duration_sec,
        'input_rows': None,  # Phase 2: Extract from task metrics
        'output_rows': None,  # Phase 2: Extract from task metrics
        'executor_failures': executor_failures,
        'task_retries': task_retries,
        'error_type': error_type,
        'spark_exception': spark_exception
        # Phase 2: Add shuffle_read_mb, shuffle_write_mb, max_executor_memory_mb
    }


def get_associated_stage_ids(sql_exec: Dict, tree: Dict) -> List[int]:
    """
    Get stage IDs associated with this SQL execution.
    Heuristic: stages that overlap with SQL execution timeframe.
    """
    sql_start = sql_exec.get('start_time', 0)
    sql_end = sql_exec.get('end_time', 0)
    
    if not sql_start or not sql_end:
        return []
    
    associated_stages = []
    
    for stage_id, stage_info in tree.get('stages', {}).items():
        stage_start = stage_info.get('start_time', 0)
        stage_end = stage_info.get('end_time', 0)
        
        if not stage_start:
            continue
            
        # Check if stage overlaps with SQL execution
        if (stage_start >= sql_start and stage_start <= sql_end) or \
           (stage_end and stage_end >= sql_start and stage_end <= sql_end) or \
           (stage_start <= sql_start and stage_end and stage_end >= sql_end):
            associated_stages.append(stage_id)
    
    return associated_stages


def generate_business_operation_subsegment(business_op: Dict, parent_id: str, tree: Dict) -> Dict:
    """
    Generate subsegment for a business operation with enhanced metadata.
    """
    sql_exec = business_op['sql_execution']
    physical_plan = sql_exec.get('physical_plan', '')
    
    # Extract comprehensive technical metadata
    technical_metadata = extract_technical_metadata(physical_plan, sql_exec.get('description', ''))
    
    # Extract diagnostic metadata
    diagnostic_metadata = extract_diagnostics_metadata(sql_exec, tree)
    
    # Create subsegment
    subsegment_id = generate_segment_id()
    start_time = sql_exec.get('start_time', time.time())
    end_time = sql_exec.get('end_time', time.time())
    
    subsegment = {
        'id': subsegment_id,
        'name': business_op['name'],
        'start_time': start_time,
        'end_time': end_time,
        'annotations': {
            'operation_type': business_op['operation_type'],
            'sql_execution_id': sql_exec.get('id'),
            'has_input': bool(technical_metadata.get('source_path')),
            'has_output': bool(technical_metadata.get('target_path'))
        },
        'metadata': {
            'business': {
                'description': business_op['business_description'],
                'input': technical_metadata.get('source_path') or 'Not detected',
                'output': technical_metadata.get('target_path') or 'Not detected'
            },
            'technical': technical_metadata,
            'diagnostics': diagnostic_metadata
        }
    }
    
    return subsegment


def generate_sql_execution_subsegment(sql_exec: Dict, parent_id: str, tree: Dict) -> Dict:
    """
    Generate subsegment for a SQL execution with business-readable operations.
    """
    physical_plan = sql_exec.get('physical_plan', '')
    description = sql_exec.get('description', 'SQL Execution')
    
    # Parse physical plan to extract operations
    operations = parse_physical_plan(physical_plan)
    
    # Extract comprehensive technical metadata
    technical_metadata = extract_technical_metadata(physical_plan, description)
    
    # Extract diagnostic metadata
    diagnostic_metadata = extract_diagnostics_metadata(sql_exec, tree)
    
    # Extract input/output information for business metadata
    input_info = extract_io_info(physical_plan, 'input')
    output_info = extract_io_info(physical_plan, 'output')
    
    # Create subsegment
    subsegment_id = generate_segment_id()
    start_time = sql_exec.get('start_time', time.time())
    end_time = sql_exec.get('end_time', time.time())
    
    subsegment = {
        'id': subsegment_id,
        'name': extract_business_name(description, operations),
        'start_time': start_time,
        'end_time': end_time,
        'annotations': {
            'operation_type': operations[0]['type'] if operations else 'Unknown',
            'sql_execution_id': sql_exec.get('id'),
            'has_input': bool(technical_metadata.get('source_path') or input_info),
            'has_output': bool(technical_metadata.get('target_path') or output_info)
        },
        'metadata': {
            'business': {
                'description': description,
                'input': technical_metadata.get('source_path') or input_info or 'Not detected',
                'output': technical_metadata.get('target_path') or output_info or 'Not detected'
            },
            'technical': technical_metadata,
            'diagnostics': diagnostic_metadata
        }
    }
    
    return subsegment


def extract_io_info(plan: str, io_type: str) -> str:
    """
    Extract input/output information from physical plan (legacy function for business metadata).
    """
    if not plan:
        return ''
    
    if io_type == 'input':
        # Look for file scan patterns
        if 'FileScan' in plan:
            # Try to extract path from FileScan
            import re
            # Pattern: Location: InMemoryFileIndex[s3://bucket/path]
            match = re.search(r'Location:.*?\[(s3://[^\]]+)\]', plan)
            if match:
                return match.group(1)
            # Pattern: path=s3://bucket/path
            match = re.search(r'path=(s3://[^\s,\]]+)', plan)
            if match:
                return match.group(1)
        return 'File input detected'
    
    elif io_type == 'output':
        # Look for write patterns
        if 'InsertIntoHadoop' in plan:
            import re
            # Pattern: path=s3://bucket/path
            match = re.search(r'path=(s3://[^\s,\]]+)', plan)
            if match:
                return match.group(1)
        return 'File output detected'
    
    return ''


def parse_physical_plan(plan: str) -> List[Dict]:
    """
    Parse Spark physical plan to extract operations.
    """
    operations = []
    
    for node_name, mapping in SPARK_NODE_MAPPING.items():
        if node_name in plan:
            operations.append(mapping)
    
    return operations


def extract_technical_metadata(plan: str, description: str) -> Dict:
    """
    Extract comprehensive technical metadata according to design specification.
    """
    import re
    
    metadata = {
        'source_path': None,
        'target_path': None,
        'table_name': None,
        'format': None,
        'join_type': None,
        'shuffle': False,
        'partition_by': []
    }
    
    if not plan:
        return metadata
    
    # Extract target path from InsertIntoHadoopFsRelationCommand (Write operations)
    insert_match = re.search(r'InsertIntoHadoopFsRelationCommand\s+(s3://[^\s,]+)', plan)
    if insert_match:
        metadata['target_path'] = insert_match.group(1)
        metadata['format'] = 'parquet'  # Default for InsertIntoHadoop
        
        # Also look for format specification
        if 'Parquet' in plan:
            metadata['format'] = 'parquet'
        elif 'CSV' in plan:
            metadata['format'] = 'csv'
    
    # Extract source path from Relation (Read operations)
    # Look for input paths in Relation statements
    relation_matches = re.findall(r'Relation\s+\[[^\]]+\]\s+(\w+)', plan)
    if relation_matches:
        metadata['format'] = relation_matches[0].lower()
    
    # Extract paths from various patterns
    path_matches = re.findall(r'(s3://[^\s,\]]+)', plan)
    
    if path_matches:
        # Filter paths to distinguish input vs output
        input_paths = []
        output_paths = []
        
        for path in path_matches:
            if '/input/' in path or path.endswith('.csv'):
                input_paths.append(path)
            elif '/output/' in path or 'results' in path:
                output_paths.append(path)
            else:
                # Default: first path is input, last is output
                if not input_paths:
                    input_paths.append(path)
                else:
                    output_paths.append(path)
        
        if input_paths and not metadata.get('source_path'):
            metadata['source_path'] = input_paths[0]
        if output_paths and not metadata.get('target_path'):
            metadata['target_path'] = output_paths[0]
    
    # Extract format from description if not found
    if not metadata['format']:
        if 'csv' in description.lower():
            metadata['format'] = 'csv'
        elif 'parquet' in description.lower():
            metadata['format'] = 'parquet'
        elif 'json' in description.lower():
            metadata['format'] = 'json'
    
    # Extract join type
    if 'BroadcastHashJoin' in plan:
        metadata['join_type'] = 'broadcast_hash'
        if 'Inner' in plan:
            metadata['join_type'] = 'inner'
        elif 'LeftOuter' in plan:
            metadata['join_type'] = 'left'
        elif 'RightOuter' in plan:
            metadata['join_type'] = 'right'
    elif 'SortMergeJoin' in plan:
        metadata['join_type'] = 'sort_merge'
    
    # Detect shuffle operations
    if 'Exchange' in plan or 'Shuffle' in plan:
        metadata['shuffle'] = True
    
    # Extract partition information
    partition_match = re.search(r'partition_by\s*=\s*\[([^\]]+)\]', plan)
    if partition_match:
        partitions = [p.strip().strip('"\'') for p in partition_match.group(1).split(',')]
        metadata['partition_by'] = partitions
    
    # Extract table name from catalog operations
    table_match = re.search(r'CatalogTableScan\s+\[([^\]]+)\]', plan)
    if table_match:
        metadata['table_name'] = table_match.group(1)
    
    return metadata


def extract_diagnostics_metadata(sql_exec: Dict, tree: Dict) -> Dict:
    """
    Extract diagnostic metadata according to design specification.
    """
    diagnostics = {
        'input_rows': None,
        'output_rows': None,
        'duration_sec': 0,
        'executor_failures': 0,
        'task_retries': 0,
        'error_type': None,
        'spark_exception': None
    }
    
    # Calculate duration
    start_time = sql_exec.get('start_time', 0)
    end_time = sql_exec.get('end_time', 0)
    if start_time and end_time:
        diagnostics['duration_sec'] = round(end_time - start_time, 2)
    
    # Check for failures in associated stages
    sql_id = sql_exec.get('id')
    for stage_id, stage_info in tree.get('stages', {}).items():
        if stage_info.get('failed'):
            diagnostics['executor_failures'] += 1
    
    # Count failures from tree
    failures = tree.get('failures', [])
    diagnostics['executor_failures'] = len(failures)
    
    if failures:
        # Get first failure reason
        first_failure = failures[0]
        diagnostics['error_type'] = first_failure.get('reason', 'Unknown')
        diagnostics['spark_exception'] = first_failure.get('reason', 'Unknown')
    
    return diagnostics


def extract_business_name(description: str, operations: List[Dict], physical_plan: str) -> str:
    """
    Extract business-readable name from SQL description, operations, and physical plan.
    """
    description_lower = description.lower()
    
    # Analyze the description to determine the business operation
    if 'count at' in description_lower:
        # This is usually a count() operation triggered by reading data
        if any(op['type'] == 'Aggregate' for op in operations):
            return 'Aggregate by Category'
        else:
            return 'Count Records'
    
    elif 'csv at' in description_lower or 'parquet at' in description_lower:
        # Check if this is a write operation
        if 'InsertIntoHadoop' in physical_plan:
            return 'Write Results'
        # Check if this involves filtering
        elif 'Filter' in physical_plan and 'isnotnull' in physical_plan.lower():
            return 'Filter Invalid Records'
        # Otherwise it's a read operation
        else:
            return 'Read Sales Data'
    
    elif 'parquet at' in description_lower:
        return 'Write Results'
    
    # Fallback to operation-based naming
    if operations:
        op_type = operations[0]['type']
        if op_type == 'FileScan':
            return 'Read Sales Data'
        elif op_type == 'Filter':
            return 'Filter Invalid Records'
        elif op_type == 'Aggregate':
            return 'Aggregate by Category'
        elif op_type == 'Write':
            return 'Write Results'
        else:
            return operations[0]['label']
    
    return 'SQL Execution'


def map_sql_executions_to_business_operations(sql_executions: Dict) -> List[Dict]:
    """
    Map SQL executions to business operations based on the actual Glue job logic.
    Expected sequence: Read -> Filter -> Aggregate -> Write
    """
    business_operations = []
    
    # Sort SQL executions by ID to get chronological order
    sorted_executions = sorted(sql_executions.items(), key=lambda x: x[1].get('start_time', 0))
    
    for i, (sql_id, sql_exec) in enumerate(sorted_executions):
        description = sql_exec.get('description', '')
        physical_plan = sql_exec.get('physical_plan', '')
        
        # Determine business operation based on execution order and content
        if i == 0:
            # First execution is usually the initial read + count
            business_op = {
                'name': 'Read Sales Data',
                'operation_type': 'FileScan',
                'sql_execution': sql_exec,
                'business_description': 'Read CSV data from S3 and count records'
            }
        elif i == 1:
            # Second execution often involves filtering and aggregation setup
            if 'Aggregate' in physical_plan:
                business_op = {
                    'name': 'Filter and Aggregate',
                    'operation_type': 'Aggregate', 
                    'sql_execution': sql_exec,
                    'business_description': 'Filter invalid records and aggregate by category'
                }
            else:
                business_op = {
                    'name': 'Filter Invalid Records',
                    'operation_type': 'Filter',
                    'sql_execution': sql_exec,
                    'business_description': 'Remove records with null amounts'
                }
        elif 'InsertIntoHadoop' in physical_plan:
            # Write operation
            business_op = {
                'name': 'Write Results',
                'operation_type': 'Write',
                'sql_execution': sql_exec,
                'business_description': 'Write aggregated results to Parquet format'
            }
        else:
            # Fallback
            business_op = {
                'name': f'Process Data (Step {i+1})',
                'operation_type': 'Transform',
                'sql_execution': sql_exec,
                'business_description': description
            }
        
        business_operations.append(business_op)
    
    return business_operations


def generate_trace_id() -> str:
    """
    Generate X-Ray trace ID format: 1-{8_hex_timestamp}-{24_hex_random}
    Total length must be exactly 35 characters: 1- (2) + 8 + - (1) + 24 = 35
    """
    timestamp = hex(int(time.time()))[2:].zfill(8)[:8]  # Ensure exactly 8 hex chars
    random_part = hex(int(time.time() * 1000000) % 0xFFFFFFFFFFFFFFFFFFFFFFFF)[2:].zfill(24)[:24]  # Ensure exactly 24 hex chars
    return f"1-{timestamp}-{random_part}"


def generate_segment_id() -> str:
    """
    Generate X-Ray segment ID (16 hex characters).
    """
    return hex(int(time.time() * 1000000) % 0xFFFFFFFFFFFFFFFF)[2:].zfill(16)


def submit_to_xray(segments: List[Dict]) -> None:
    """
    Submit trace segments to AWS X-Ray.
    """
    for segment in segments:
        try:
            segment_document = json.dumps(segment)
            print(f"Submitting segment: {segment_document[:500]}...")
            
            response = xray_client.put_trace_segments(
                TraceSegmentDocuments=[segment_document]
            )
            
            print(f"X-Ray response: {response}")
            
            if response.get('UnprocessedTraceSegments'):
                print(f"Unprocessed segments: {response['UnprocessedTraceSegments']}")
        except Exception as e:
            print(f"Error submitting to X-Ray: {e}")
            raise
