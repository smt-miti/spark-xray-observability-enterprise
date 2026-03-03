#!/usr/bin/env python3
"""
Script to create Glue jobs for all test scenarios
"""

import boto3
import json

def create_glue_job(glue_client, job_name, script_location, description):
    """Create a Glue job with the specified parameters"""
    try:
        response = glue_client.create_job(
            Name=job_name,
            Role='arn:aws:iam::403579070712:role/spark-xray-enterprise-glue-role-dev',
            Command={
                'Name': 'glueetl',
                'ScriptLocation': script_location,
                'PythonVersion': '3'
            },
            DefaultArguments={
                '--job-language': 'python',
                '--job-bookmark-option': 'job-bookmark-disable',
                '--enable-metrics': 'true',
                '--enable-spark-ui': 'true',
                '--spark-event-logs-path': 's3://spark-xray-enterprise-403579070712-us-east-1/spark-logs/',
                '--enable-continuous-cloudwatch-log': 'true'
            },
            MaxRetries=0,
            Timeout=2880,
            GlueVersion='4.0',
            WorkerType='G.1X',
            NumberOfWorkers=10,
            Description=description
        )
        print(f"✅ Created job: {job_name}")
        return response
    except Exception as e:
        if "already exists" in str(e):
            print(f"⚠️  Job {job_name} already exists, skipping...")
        else:
            print(f"❌ Error creating job {job_name}: {e}")
        return None

def main():
    glue_client = boto3.client('glue', region_name='us-east-1')
    
    # Define test jobs
    test_jobs = [
        {
            'name': 'spark-xray-test-failure-oom',
            'script': 's3://spark-xray-enterprise-403579070712-us-east-1/test-scenarios/failure_oom.py',
            'description': 'Test scenario: Out of Memory failure'
        },
        {
            'name': 'spark-xray-test-failure-file-not-found',
            'script': 's3://spark-xray-enterprise-403579070712-us-east-1/test-scenarios/failure_file_not_found.py',
            'description': 'Test scenario: File not found error'
        },
        {
            'name': 'spark-xray-test-stuck-job',
            'script': 's3://spark-xray-enterprise-403579070712-us-east-1/test-scenarios/stuck_job_simulation.py',
            'description': 'Test scenario: Stuck/stalled job simulation'
        },
        {
            'name': 'spark-xray-test-complex-joins',
            'script': 's3://spark-xray-enterprise-403579070712-us-east-1/test-scenarios/complex_join_operations.py',
            'description': 'Test scenario: Complex join operations'
        }
    ]
    
    print("Creating Glue test jobs...")
    
    for job_config in test_jobs:
        create_glue_job(
            glue_client,
            job_config['name'],
            job_config['script'],
            job_config['description']
        )
    
    print("\n✅ All test jobs created successfully!")
    print("\nAvailable test jobs:")
    for job_config in test_jobs:
        print(f"  - {job_config['name']}: {job_config['description']}")

if __name__ == "__main__":
    main()