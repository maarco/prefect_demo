"""
Informatica Cloud integration flow - Prefect 3.0 compatible.

This flow demonstrates integration with Informatica Intelligent Cloud Services
using modern Prefect patterns and REST API integration.
"""

import time
import os
from datetime import datetime, timedelta
from typing import Dict, Any
import requests

from prefect import flow, task, get_run_logger
from prefect.tasks import task_input_hash
from prefect.exceptions import PrefectException


@task(retries=3, retry_delay_seconds=120, cache_key_fn=task_input_hash, cache_expiration=timedelta(minutes=10))
def authenticate_iics() -> Dict[str, str]:
    """Authenticate with IICS and return session token.
    
    Establishes a session with Informatica Intelligent Cloud Services
    by sending login credentials via REST API.
    
    Returns:
        Dict[str, str]: Session ID and base URL for IICS API calls.
    
    Raises:
        PrefectException: If authentication request fails.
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
        logger.info(f"Authenticating with IICS at {pod_url}")
        response = requests.post(login_url, json=payload, timeout=30)
        response.raise_for_status()
        
        session_data = response.json()
        session_id = session_data.get('INFA-SESSION-ID')
        base_url = session_data.get('base_url', pod_url)
        
        if not session_id:
            raise ValueError("No session ID returned from IICS authentication")
        
        logger.info(f"✅ Authentication successful: {session_id[:20]}...")
        
        return {
            'session_id': session_id,
            'base_url': base_url
        }
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Network error during IICS authentication: {e}")
        raise PrefectException(f"IICS authentication failed: {str(e)}")


@task(retries=2, retry_delay_seconds=60)
def trigger_iics_job(session_data: Dict[str, str], job_id: str = 'your-job-id-here') -> Dict[str, Any]:
    """Trigger IICS job execution.
    
    Initiates execution of a specified IICS job using the REST API.
    
    Args:
        session_data: Session information from authentication task.
        job_id: Unique identifier of the IICS job to execute.
    
    Returns:
        Dict[str, Any]: Job execution response with run ID.
    
    Raises:
        PrefectException: If job triggering request fails.
    """
    logger = get_run_logger()
    
    headers = {
        'INFA-SESSION-ID': session_data['session_id'],
        'Content-Type': 'application/json'
    }
    
    job_url = f"{session_data['base_url']}/saas/public/core/v3/jobs/{job_id}"
    
    try:
        logger.info(f"Triggering IICS job with ID: {job_id}")
        response = requests.post(job_url, headers=headers, timeout=30)
        response.raise_for_status()
        
        job_run = response.json()
        run_id = job_run.get('id')
        
        if not run_id:
            raise ValueError(f"No run ID returned for job {job_id}")
        
        logger.info(f"✅ Job triggered successfully. Run ID: {run_id}")
        
        return {
            'run_id': run_id,
            'job_id': job_id,
            'response': job_run
        }
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Network error triggering job {job_id}: {e}")
        raise PrefectException(f"Failed to trigger job {job_id}: {str(e)}")


@task(tags=["iics-monitoring"], retries=1)
def check_job_status(session_data: Dict[str, str], job_data: Dict[str, Any]) -> Dict[str, Any]:
    """Check IICS job execution status.
    
    Monitors the execution status of an IICS job by polling the REST API
    until completion.
    
    Args:
        session_data: Session information from authentication task.
        job_data: Job execution data with run ID.
    
    Returns:
        Dict[str, Any]: Final job status response upon completion.
    
    Raises:
        PrefectException: If job fails, is cancelled, or times out.
    """
    logger = get_run_logger()
    
    headers = {
        'INFA-SESSION-ID': session_data['session_id'],
        'Content-Type': 'application/json'
    }
    
    run_id = job_data['run_id']
    job_id = job_data['job_id']
    status_url = f"{session_data['base_url']}/saas/public/core/v3/jobs/runs/{run_id}"
    
    max_attempts = 30  # 15 minutes with 30 second intervals
    
    for attempt in range(max_attempts):
        try:
            logger.info(f"Checking job status (attempt {attempt + 1}/{max_attempts})")
            response = requests.get(status_url, headers=headers, timeout=30)
            response.raise_for_status()
            
            job_status = response.json()
            status = job_status.get('status')
            
            logger.info(f"Job status: {status}")
            
            if status in ['SUCCESS', 'COMPLETED']:
                logger.info("✅ Job completed successfully!")
                return job_status
            
            if status in ['FAILED', 'CANCELLED']:
                error_msg = job_status.get('errorMessage', 'No error message')
                logger.error(f"❌ Job failed with status: {status}. Error: {error_msg}")
                raise PrefectException(f"Job failed with status: {status}. Error: {error_msg}")
            
            # Job is still running
            if status in ['RUNNING', 'QUEUED', 'STARTING']:
                logger.info(f"Job is {status.lower()}, waiting 30 seconds...")
                time.sleep(30)
                continue
            
            # Unknown status - log warning and continue
            logger.warning(f"Unknown job status: {status}")
            time.sleep(30)
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Network error checking job status: {e}")
            raise PrefectException(f"Status check failed: {str(e)}")
    
    # Timeout reached
    logger.error("Job execution timeout - exceeded maximum polling attempts")
    raise PrefectException("Job execution timeout - exceeded maximum polling attempts")


@flow(
    name="informatica-demo-flow",
    description="Demo flow for Informatica Cloud integration",
    retries=1,
    retry_delay_seconds=300,
    log_prints=True
)
def informatica_demo_flow(job_id: str = 'your-job-id-here') -> Dict[str, Any]:
    """Define the Informatica demo pipeline using Prefect flow."""
    
    logger = get_run_logger()
    logger.info("Starting Informatica demo flow")
    
    # Authentication task
    auth_data = authenticate_iics()
    
    # Job execution task
    job_data = trigger_iics_job(auth_data, job_id)
    
    # Job monitoring task
    final_status = check_job_status(auth_data, job_data)
    
    logger.info("✅ Informatica demo flow completed successfully")
    return final_status


if __name__ == "__main__":
    # For local testing and development
    informatica_demo_flow.serve(
        name="informatica-demo-deployment",
        cron="0 8 * * *",  # Run daily at 8 AM
        parameters={"job_id": "your-job-id-here"},
        tags=["informatica", "demo"]
    )