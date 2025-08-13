"""
Complex Informatica ETL pipeline - Prefect 3.0 compatible.

This flow demonstrates a multi-step ETL pipeline that orchestrates multiple
Informatica Cloud jobs with dependencies and comprehensive monitoring.
"""

import time
import os
import logging
from datetime import datetime, timedelta
from typing import Dict, Any, List
import requests

from prefect import flow, task, get_run_logger
from prefect.tasks import task_input_hash
from prefect.exceptions import PrefectException
from prefect.states import Completed, Failed


@task(retries=3, retry_delay_seconds=120, cache_key_fn=task_input_hash, cache_expiration=timedelta(minutes=10))
def authenticate_iics() -> Dict[str, str]:
    """Authenticate with IICS and return session token.
    
    Establishes a session with Informatica Intelligent Cloud Services
    by sending login credentials via REST API. Includes comprehensive
    error handling and session validation.
    
    Returns:
        Dict[str, str]: Session ID and base URL for authenticated IICS session.
    
    Raises:
        PrefectException: If network error or authentication fails.
    """
    logger = get_run_logger()
    
    # Get credentials from environment variables
    username = os.getenv('IICS_USERNAME')
    password = os.getenv('IICS_PASSWORD')
    pod_url = os.getenv('IICS_POD_URL', 'https://dm-us.informaticacloud.com')
    
    if not username or not password:
        raise PrefectException("IICS credentials not found in environment variables")
    
    login_url = f"{pod_url}/saas/public/core/v3/login"
    
    payload = {
        "username": username,
        "password": password
    }
    
    try:
        logger.info(f"Authenticating with IICS at {login_url}")
        response = requests.post(login_url, json=payload, timeout=30)
        response.raise_for_status()
        
        session_data = response.json()
        session_id = session_data.get('INFA-SESSION-ID')
        base_url = session_data.get('base_url', pod_url)
        
        if not session_id:
            raise ValueError("No session ID returned from IICS authentication")
        
        logger.info("IICS authentication successful")
        return {
            'session_id': session_id,
            'base_url': base_url
        }
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Network error during IICS authentication: {e}")
        raise PrefectException(f"IICS authentication failed: {str(e)}")
    except Exception as e:
        logger.error(f"Authentication failed: {e}")
        raise PrefectException(f"Authentication error: {str(e)}")


def _trigger_job(session_data: Dict[str, str], job_name: str, job_id: str) -> Dict[str, Any]:
    """Helper function to trigger IICS job execution.
    
    Args:
        session_data: Authentication data.
        job_name: Human-readable name of the job for logging.
        job_id: Unique identifier of the IICS job to execute.
        
    Returns:
        Dict[str, Any]: Job execution response with run ID.
    
    Raises:
        PrefectException: If job triggering fails.
    """
    logger = get_run_logger()
    
    try:
        headers = {
            'INFA-SESSION-ID': session_data['session_id'],
            'Content-Type': 'application/json'
        }
        
        job_url = f"{session_data['base_url']}/saas/public/core/v3/jobs/{job_id}"
        logger.info(f"Triggering IICS job '{job_name}' (ID: {job_id})")
        
        response = requests.post(job_url, headers=headers, timeout=30)
        response.raise_for_status()
        
        job_run = response.json()
        run_id = job_run.get('id')
        
        if not run_id:
            raise ValueError(f"No run ID returned for job {job_name}")
        
        logger.info(f"Job '{job_name}' triggered successfully. Run ID: {run_id}")
        return {
            'run_id': run_id,
            'job_name': job_name,
            'job_id': job_id,
            'response': job_run
        }
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Network error triggering job '{job_name}': {e}")
        raise PrefectException(f"Failed to trigger job '{job_name}': {str(e)}")
    except Exception as e:
        logger.error(f"Failed to trigger job '{job_name}': {e}")
        raise PrefectException(f"Job trigger error for '{job_name}': {str(e)}")


@task(retries=2, retry_delay_seconds=60)
def trigger_extract_job(session_data: Dict[str, str], extract_job_id: str) -> Dict[str, Any]:
    """Trigger customer data extraction job.
    
    Args:
        session_data: Authentication data from previous task.
        extract_job_id: ID of the extraction job to trigger.
        
    Returns:
        Dict[str, Any]: Job execution details with run ID.
    """
    return _trigger_job(session_data, 'Customer Data Extract', extract_job_id)


@task(retries=2, retry_delay_seconds=60)
def trigger_transform_job(session_data: Dict[str, str], transform_job_id: str) -> Dict[str, Any]:
    """Trigger data transformation job.
    
    Args:
        session_data: Authentication data from previous task.
        transform_job_id: ID of the transformation job to trigger.
        
    Returns:
        Dict[str, Any]: Job execution details with run ID.
    """
    return _trigger_job(session_data, 'Data Transformation', transform_job_id)


@task(retries=2, retry_delay_seconds=60)
def trigger_load_job(session_data: Dict[str, str], load_job_id: str) -> Dict[str, Any]:
    """Trigger data warehouse load job.
    
    Args:
        session_data: Authentication data from previous task.
        load_job_id: ID of the load job to trigger.
        
    Returns:
        Dict[str, Any]: Job execution details with run ID.
    """
    return _trigger_job(session_data, 'Data Warehouse Load', load_job_id)


@task(tags=["iics-monitoring"], retries=1)
def monitor_job_status(session_data: Dict[str, str], job_data: Dict[str, Any]) -> Dict[str, Any]:
    """Monitor IICS job execution status with detailed logging.
    
    Polls the IICS REST API to monitor job execution progress with
    comprehensive status logging and error handling.
    
    Args:
        session_data: Authentication data.
        job_data: Job execution data with run ID and job details.
    
    Returns:
        Dict[str, Any]: Final job status response upon completion.
    
    Raises:
        PrefectException: If job fails, is cancelled, or times out.
    """
    logger = get_run_logger()
    
    try:
        headers = {
            'INFA-SESSION-ID': session_data['session_id'],
            'Content-Type': 'application/json'
        }
        
        run_id = job_data['run_id']
        job_name = job_data['job_name']
        
        status_url = f"{session_data['base_url']}/saas/public/core/v3/jobs/runs/{run_id}"
        
        max_attempts = 60  # 30 minutes with 30 second intervals
        for attempt in range(max_attempts):
            logger.info(f"Checking status of job '{job_name}' (attempt {attempt + 1}/{max_attempts})")
            
            response = requests.get(status_url, headers=headers, timeout=30)
            response.raise_for_status()
            
            job_status = response.json()
            status = job_status.get('status', 'UNKNOWN')
            
            # Log detailed status information
            start_time = job_status.get('startTime')
            update_time = job_status.get('updateTime')
            
            logger.info(f"Job '{job_name}' status: {status}")
            if start_time:
                logger.info(f"Job started at: {start_time}")
            if update_time:
                logger.info(f"Last updated: {update_time}")
            
            # Check for completion
            if status in ['SUCCESS', 'COMPLETED']:
                logger.info(f"Job '{job_name}' completed successfully!")
                if 'statistics' in job_status:
                    logger.info(f"Job statistics: {job_status['statistics']}")
                return job_status
                
            if status in ['FAILED', 'CANCELLED', 'ERROR']:
                error_msg = job_status.get('errorMessage', 'No error message provided')
                logger.error(f"Job '{job_name}' failed with status: {status}")
                logger.error(f"Error message: {error_msg}")
                raise PrefectException(f"Job '{job_name}' failed with status: {status}. Error: {error_msg}")
            
            if status in ['RUNNING', 'QUEUED', 'STARTING']:
                # Job is still running, continue monitoring
                time.sleep(30)
                continue
            
            logger.warning(f"Unknown job status: {status}")
            time.sleep(30)
        
        # Timeout reached
        logger.error(f"Job '{job_name}' monitoring timeout after {max_attempts} attempts")
        raise PrefectException(f"Job '{job_name}' execution timeout - status check exceeded maximum attempts")
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Network error monitoring job status: {e}")
        raise PrefectException(f"Job monitoring network error: {str(e)}")
    except Exception as e:
        logger.error(f"Job monitoring failed: {e}")
        raise PrefectException(f"Job monitoring error: {str(e)}")


@task
def log_pipeline_metrics(extract_result: Dict[str, Any], 
                        transform_result: Dict[str, Any], 
                        load_result: Dict[str, Any]) -> Dict[str, Any]:
    """Log comprehensive pipeline execution metrics.
    
    Args:
        extract_result: Extract job completion status.
        transform_result: Transform job completion status.
        load_result: Load job completion status.
        
    Returns:
        Dict[str, Any]: Pipeline execution summary.
    """
    logger = get_run_logger()
    
    pipeline_summary = {
        'pipeline_name': 'informatica_etl_pipeline',
        'execution_timestamp': datetime.now().isoformat(),
        'jobs_completed': [
            {'job': 'extract', 'status': extract_result.get('status')},
            {'job': 'transform', 'status': transform_result.get('status')},
            {'job': 'load', 'status': load_result.get('status')}
        ],
        'total_jobs': 3,
        'success': True
    }
    
    logger.info(f"Pipeline execution summary: {pipeline_summary}")
    return pipeline_summary


@flow(
    name="informatica-etl-pipeline",
    description="Complex ETL pipeline orchestrating multiple Informatica Cloud jobs",
    retries=2,
    retry_delay_seconds=300,
    log_prints=True
)
def informatica_etl_pipeline(
    extract_job_id: str = 'extract-job-id-here',
    transform_job_id: str = 'transform-job-id-here', 
    load_job_id: str = 'load-job-id-here'
) -> Dict[str, Any]:
    """Complex ETL pipeline with multiple Informatica jobs and dependencies."""
    
    logger = get_run_logger()
    logger.info("Starting Informatica ETL pipeline")
    
    # Authentication task (shared by all jobs)
    auth_data = authenticate_iics()
    
    # Data extraction phase
    extract_job_data = trigger_extract_job(auth_data, extract_job_id)
    extract_result = monitor_job_status(auth_data, extract_job_data)
    
    # Data transformation phase (depends on extract completion)
    transform_job_data = trigger_transform_job(auth_data, transform_job_id)
    transform_result = monitor_job_status(auth_data, transform_job_data)
    
    # Data loading phase (depends on transform completion)
    load_job_data = trigger_load_job(auth_data, load_job_id)
    load_result = monitor_job_status(auth_data, load_job_data)
    
    # Pipeline metrics and completion
    pipeline_summary = log_pipeline_metrics(extract_result, transform_result, load_result)
    
    logger.info("✅ Informatica ETL pipeline completed successfully")
    
    return pipeline_summary


if __name__ == "__main__":
    # For local testing and development
    informatica_etl_pipeline.serve(
        name="informatica-etl-deployment", 
        cron="0 2 * * *",  # Run daily at 2 AM
        parameters={
            "extract_job_id": "extract-job-id-here",
            "transform_job_id": "transform-job-id-here",
            "load_job_id": "load-job-id-here"
        },
        tags=["informatica", "etl", "pipeline"]
    )