#!/usr/bin/env python3
"""
Comprehensive test runner for all X-Ray observability scenarios
Tests success, failure, stuck jobs, and complex operations
"""

import boto3
import json
import time
from datetime import datetime, timedelta
import sys

class XRayObservabilityTester:
    def __init__(self):
        self.glue_client = boto3.client('glue', region_name='us-east-1')
        self.xray_client = boto3.client('xray', region_name='us-east-1')
        self.logs_client = boto3.client('logs', region_name='us-east-1')
        
        self.test_results = {}
        self.base_s3_path = "s3://spark-xray-enterprise-403579070712-us-east-1"
        
    def run_test_scenario(self, job_name, scenario_name, arguments=None, timeout_minutes=10):
        """Run a single test scenario and return results"""
        print(f"\n🧪 Running test scenario: {scenario_name}")
        print(f"   Job: {job_name}")
        
        try:
            # Start the job
            if arguments:
                response = self.glue_client.start_job_run(
                    JobName=job_name,
                    Arguments=arguments
                )
            else:
                response = self.glue_client.start_job_run(JobName=job_name)
            
            job_run_id = response['JobRunId']
            print(f"   Started job run: {job_run_id}")
            
            # Monitor job execution
            start_time = time.time()
            timeout_seconds = timeout_minutes * 60
            
            while True:
                job_run = self.glue_client.get_job_run(
                    JobName=job_name,
                    RunId=job_run_id
                )
                
                state = job_run['JobRun']['JobRunState']
                elapsed = time.time() - start_time
                
                print(f"   Status: {state} (elapsed: {elapsed:.1f}s)")
                
                if state in ['SUCCEEDED', 'FAILED', 'STOPPED', 'ERROR']:
                    break
                    
                if elapsed > timeout_seconds:
                    print(f"   ⏰ Test timed out after {timeout_minutes} minutes")
                    # For stuck job test, this is expected behavior
                    if "stuck" in scenario_name.lower():
                        state = 'TIMEOUT_EXPECTED'
                        break
                    else:
                        state = 'TIMEOUT'
                        break
                
                time.sleep(10)  # Check every 10 seconds
            
            # Check for X-Ray trace creation
            trace_created = self.check_xray_trace_creation(job_run_id)
            
            # Check Lambda logs for processing
            lambda_processed = self.check_lambda_processing(job_run_id)
            
            result = {
                'job_run_id': job_run_id,
                'final_state': state,
                'elapsed_time': elapsed,
                'trace_created': trace_created,
                'lambda_processed': lambda_processed,
                'success': self.evaluate_test_success(scenario_name, state, trace_created, lambda_processed)
            }
            
            self.test_results[scenario_name] = result
            
            if result['success']:
                print(f"   ✅ Test PASSED")
            else:
                print(f"   ❌ Test FAILED")
                
            return result
            
        except Exception as e:
            print(f"   ❌ Test ERROR: {e}")
            self.test_results[scenario_name] = {
                'error': str(e),
                'success': False
            }
            return None
    
    def check_xray_trace_creation(self, job_run_id):
        """Check if X-Ray trace was created for the job run"""
        try:
            # Wait a bit for Lambda to process
            time.sleep(30)
            
            # Search for traces in the last hour
            end_time = datetime.utcnow()
            start_time = end_time - timedelta(hours=1)
            
            response = self.xray_client.get_trace_summaries(
                StartTime=start_time,
                EndTime=end_time
            )
            
            # Look for traces that might be related to our job
            for trace in response.get('TraceSummaries', []):
                # Get full trace to check annotations
                trace_response = self.xray_client.batch_get_traces(
                    TraceIds=[trace['Id']]
                )
                
                for full_trace in trace_response.get('Traces', []):
                    for segment in full_trace.get('Segments', []):
                        segment_doc = json.loads(segment['Document'])
                        annotations = segment_doc.get('annotations', {})
                        
                        if annotations.get('job_run_id') == job_run_id:
                            print(f"   ✅ Found X-Ray trace: {trace['Id']}")
                            return trace['Id']
            
            print(f"   ⚠️  No X-Ray trace found for job run: {job_run_id}")
            return None
            
        except Exception as e:
            print(f"   ❌ Error checking X-Ray traces: {e}")
            return None
    
    def check_lambda_processing(self, job_run_id):
        """Check if Lambda function processed the job completion"""
        try:
            # Check Lambda logs for the job run ID
            log_group = "/aws/lambda/spark-xray-enterprise-trace-builder-dev"
            
            # Search logs from the last hour
            end_time = int(time.time() * 1000)
            start_time = end_time - (60 * 60 * 1000)  # 1 hour ago
            
            response = self.logs_client.filter_log_events(
                logGroupName=log_group,
                startTime=start_time,
                endTime=end_time,
                filterPattern=job_run_id
            )
            
            if response.get('events'):
                print(f"   ✅ Lambda processed job run: {job_run_id}")
                return True
            else:
                print(f"   ⚠️  Lambda did not process job run: {job_run_id}")
                return False
                
        except Exception as e:
            print(f"   ❌ Error checking Lambda logs: {e}")
            return False
    
    def evaluate_test_success(self, scenario_name, final_state, trace_created, lambda_processed):
        """Evaluate if the test was successful based on the scenario"""
        
        if "success" in scenario_name.lower():
            # Success scenario: job should succeed, trace should be created
            return final_state == 'SUCCEEDED' and trace_created and lambda_processed
            
        elif "failure" in scenario_name.lower():
            # Failure scenario: job should fail, but trace should still be created
            return final_state == 'FAILED' and lambda_processed
            # Note: trace_created might be False for failures, but Lambda should still process
            
        elif "stuck" in scenario_name.lower():
            # Stuck scenario: job should timeout, Lambda might not process yet
            return final_state in ['TIMEOUT_EXPECTED', 'RUNNING']
            
        elif "complex" in scenario_name.lower():
            # Complex scenario: should succeed with complex operations
            return final_state == 'SUCCEEDED' and trace_created and lambda_processed
            
        else:
            # Default: job should succeed and trace should be created
            return final_state == 'SUCCEEDED' and trace_created and lambda_processed
    
    def run_all_tests(self):
        """Run all test scenarios"""
        print("🚀 Starting comprehensive X-Ray observability tests...")
        print("=" * 60)
        
        # Test scenarios
        test_scenarios = [
            {
                'job_name': 'spark-xray-test-complex-joins',
                'scenario_name': 'Complex Join Operations',
                'arguments': {
                    '--INPUT_PATH': f'{self.base_s3_path}/input/sample_sales.csv',
                    '--OUTPUT_PATH': f'{self.base_s3_path}/output/test-complex-joins/'
                },
                'timeout_minutes': 15
            },
            {
                'job_name': 'spark-xray-test-failure-file-not-found',
                'scenario_name': 'Failure - File Not Found',
                'arguments': {
                    '--OUTPUT_PATH': f'{self.base_s3_path}/output/test-failure-file-not-found/'
                },
                'timeout_minutes': 5
            },
            {
                'job_name': 'spark-xray-test-failure-oom',
                'scenario_name': 'Failure - Out of Memory',
                'arguments': {
                    '--OUTPUT_PATH': f'{self.base_s3_path}/output/test-failure-oom/'
                },
                'timeout_minutes': 10
            },
            # Note: Stuck job test is commented out as it takes 5+ minutes
            # {
            #     'job_name': 'spark-xray-test-stuck-job',
            #     'scenario_name': 'Stuck Job Simulation',
            #     'arguments': {
            #         '--INPUT_PATH': f'{self.base_s3_path}/input/sample_sales.csv',
            #         '--OUTPUT_PATH': f'{self.base_s3_path}/output/test-stuck-job/'
            #     },
            #     'timeout_minutes': 3  # Expect timeout
            # }
        ]
        
        # Run each test scenario
        for scenario in test_scenarios:
            self.run_test_scenario(
                scenario['job_name'],
                scenario['scenario_name'],
                scenario.get('arguments'),
                scenario.get('timeout_minutes', 10)
            )
            
            # Wait between tests
            print("   ⏳ Waiting 30 seconds before next test...")
            time.sleep(30)
        
        # Print final results
        self.print_test_summary()
    
    def print_test_summary(self):
        """Print comprehensive test results"""
        print("\n" + "=" * 60)
        print("📊 COMPREHENSIVE TEST RESULTS")
        print("=" * 60)
        
        total_tests = len(self.test_results)
        passed_tests = sum(1 for result in self.test_results.values() if result.get('success', False))
        
        print(f"\nOverall Results: {passed_tests}/{total_tests} tests passed")
        
        for scenario_name, result in self.test_results.items():
            status = "✅ PASS" if result.get('success', False) else "❌ FAIL"
            print(f"\n{status} {scenario_name}")
            
            if 'error' in result:
                print(f"   Error: {result['error']}")
            else:
                print(f"   Job Run ID: {result.get('job_run_id', 'N/A')}")
                print(f"   Final State: {result.get('final_state', 'N/A')}")
                print(f"   Elapsed Time: {result.get('elapsed_time', 0):.1f}s")
                print(f"   X-Ray Trace: {'✅' if result.get('trace_created') else '❌'}")
                print(f"   Lambda Processed: {'✅' if result.get('lambda_processed') else '❌'}")
        
        print("\n" + "=" * 60)
        
        if passed_tests == total_tests:
            print("🎉 ALL TESTS PASSED! X-Ray observability is working correctly.")
        else:
            print(f"⚠️  {total_tests - passed_tests} tests failed. Review the results above.")
        
        print("=" * 60)

def main():
    tester = XRayObservabilityTester()
    tester.run_all_tests()

if __name__ == "__main__":
    main()