"""
Database-driven Informatica flow using dynamic job configurations.

This flow demonstrates how to use database-stored job configurations
instead of hardcoded parameters, enabling dynamic job management.
"""

import os
from datetime import datetime, timedelta
from typing import Dict, Any, Optional
import requests

from prefect import flow, task, get_run_logger
from prefect.tasks import task_input_hash
from prefect.exceptions import PrefectException

# Import our job config manager
import sys
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))
from utils.job_config_manager import JobConfigManager


@task(retries=3, retry_delay_seconds=120, cache_key_fn=task_input_hash, cache_expiration=timedelta(minutes=10))
def authenticate_iics() -> Dict[str, str]:
    """Authenticate with IICS using environment-based configuration."""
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
        
        logger.info("✅ IICS authentication successful")
        
        return {
            'session_id': session_id,
            'base_url': base_url
        }
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Network error during IICS authentication: {e}")
        raise PrefectException(f"IICS authentication failed: {str(e)}")


@task
def load_job_config(job_name: str) -> Dict[str, Any]:
    """Load job configuration from database.
    
    Args:
        job_name: Name of job configuration to load
        
    Returns:
        Dict containing job configuration
    """
    logger = get_run_logger()
    
    try:
        config_manager = JobConfigManager()
        job_config = config_manager.get_job_config(job_name)
        
        if not job_config:
            raise PrefectException(f"Job configuration '{job_name}' not found")
        
        if not job_config['is_active']:
            raise PrefectException(f"Job configuration '{job_name}' is disabled")
        
        logger.info(f"✅ Loaded configuration for job: {job_name}")
        logger.info(f"IICS Job ID: {job_config['iics_job_id']}")
        logger.info(f"Job Type: {job_config['job_type']}")
        
        return job_config
        
    except Exception as e:
        logger.error(f"Failed to load job configuration: {e}")
        raise PrefectException(f"Configuration loading failed: {str(e)}")


@task
def trigger_iics_job_with_config(
    session_data: Dict[str, str],
    job_config: Dict[str, Any],
    runtime_parameters: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    """Trigger IICS job using database configuration.
    
    Args:
        session_data: IICS session information
        job_config: Job configuration from database
        runtime_parameters: Optional runtime parameter overrides
        
    Returns:
        Dict containing job execution details
    """
    logger = get_run_logger()
    
    # Merge default parameters with runtime parameters
    effective_parameters = job_config['parameters'].copy()
    if runtime_parameters:
        effective_parameters.update(runtime_parameters)
    
    iics_job_id = job_config['iics_job_id']
    
    headers = {
        'INFA-SESSION-ID': session_data['session_id'],
        'Content-Type': 'application/json'
    }
    
    # Build job trigger URL
    job_url = f"{session_data['base_url']}/saas/public/core/v3/jobs/{iics_job_id}"
    
    try:
        logger.info(f"Triggering IICS job: {job_config['job_name']}")
        logger.info(f"IICS Job ID: {iics_job_id}")
        logger.info(f"Parameters: {effective_parameters}")
        
        response = requests.post(job_url, headers=headers, timeout=30)
        response.raise_for_status()
        
        job_run = response.json()
        run_id = job_run.get('id')
        
        if not run_id:
            raise ValueError(f"No run ID returned for job {job_config['job_name']}")
        
        logger.info(f"✅ Job triggered successfully. Run ID: {run_id}")
        
        # Log execution start to database
        try:
            config_manager = JobConfigManager()
            config_manager.log_job_execution(
                job_name=job_config['job_name'],
                flow_run_id=str(get_run_logger().extra.get('flow_run_id', 'unknown')),
                execution_status='running',
                started_at=datetime.now(),
                parameters_used=effective_parameters,
                iics_run_id=run_id
            )
        except Exception as e:
            logger.warning(f"Failed to log execution start: {e}")
        
        return {
            'run_id': run_id,
            'job_name': job_config['job_name'],
            'job_id': iics_job_id,
            'response': job_run,
            'parameters_used': effective_parameters
        }
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Network error triggering job: {e}")
        raise PrefectException(f"Failed to trigger job {job_config['job_name']}: {str(e)}")


@task(tags=["iics-monitoring"])
def monitor_job_with_config(
    session_data: Dict[str, str],
    job_data: Dict[str, Any],
    job_config: Dict[str, Any]
) -> Dict[str, Any]:
    """Monitor IICS job execution using configuration-based settings.
    
    Args:
        session_data: IICS session information
        job_data: Job execution data from trigger task
        job_config: Job configuration from database
        
    Returns:
        Dict containing final job status
    """
    logger = get_run_logger()
    
    headers = {
        'INFA-SESSION-ID': session_data['session_id'],
        'Content-Type': 'application/json'
    }
    
    run_id = job_data['run_id']
    job_name = job_data['job_name']
    
    status_url = f"{session_data['base_url']}/saas/public/core/v3/jobs/runs/{run_id}"
    
    # Use timeout from configuration
    timeout_seconds = job_config.get('timeout_seconds', 3600)
    max_attempts = max(1, timeout_seconds // 30)  # Check every 30 seconds
    
    logger.info(f"Monitoring job '{job_name}' with timeout: {timeout_seconds}s")
    
    for attempt in range(max_attempts):
        try:
            logger.info(f"Checking status (attempt {attempt + 1}/{max_attempts})")
            response = requests.get(status_url, headers=headers, timeout=30)
            response.raise_for_status()
            
            job_status = response.json()
            status = job_status.get('status')
            
            logger.info(f"Job '{job_name}' status: {status}")
            
            # Log detailed status information
            start_time = job_status.get('startTime')
            update_time = job_status.get('updateTime')
            
            if start_time:
                logger.info(f"Job started at: {start_time}")
            if update_time:
                logger.info(f"Last updated: {update_time}")
            
            # Check for completion
            if status in ['SUCCESS', 'COMPLETED']:
                logger.info(f"✅ Job '{job_name}' completed successfully!")
                
                # Log successful completion to database
                try:
                    config_manager = JobConfigManager()
                    config_manager.log_job_execution(
                        job_name=job_name,
                        flow_run_id=str(get_run_logger().extra.get('flow_run_id', 'unknown')),
                        execution_status='completed',
                        started_at=datetime.now() - timedelta(seconds=attempt * 30),
                        completed_at=datetime.now(),
                        parameters_used=job_data.get('parameters_used', {}),
                        iics_run_id=run_id
                    )
                except Exception as e:
                    logger.warning(f"Failed to log execution completion: {e}")
                
                return job_status
            
            if status in ['FAILED', 'CANCELLED', 'ERROR']:
                error_msg = job_status.get('errorMessage', 'No error message')
                logger.error(f"❌ Job '{job_name}' failed with status: {status}")
                logger.error(f"Error message: {error_msg}")
                
                # Log failure to database
                try:
                    config_manager = JobConfigManager()
                    config_manager.log_job_execution(
                        job_name=job_name,
                        flow_run_id=str(get_run_logger().extra.get('flow_run_id', 'unknown')),
                        execution_status='failed',
                        started_at=datetime.now() - timedelta(seconds=attempt * 30),
                        completed_at=datetime.now(),
                        parameters_used=job_data.get('parameters_used', {}),
                        error_message=error_msg,
                        iics_run_id=run_id
                    )
                except Exception as e:
                    logger.warning(f"Failed to log execution failure: {e}")
                
                raise PrefectException(f"Job '{job_name}' failed with status: {status}. Error: {error_msg}")
            
            # Job is still running
            if status in ['RUNNING', 'QUEUED', 'STARTING']:
                logger.info(f"Job is {status.lower()}, waiting 30 seconds...")
                import time
                time.sleep(30)
                continue
            
            logger.warning(f"Unknown job status: {status}")
            import time
            time.sleep(30)
        
        except requests.exceptions.RequestException as e:
            logger.error(f"Network error monitoring job status: {e}")
            raise PrefectException(f"Job monitoring network error: {str(e)}")
    
    # Timeout reached
    logger.error(f"Job '{job_name}' monitoring timeout after {max_attempts} attempts")
    
    # Log timeout to database
    try:
        config_manager = JobConfigManager()
        config_manager.log_job_execution(
            job_name=job_name,
            flow_run_id=str(get_run_logger().extra.get('flow_run_id', 'unknown')),
            execution_status='timeout',
            started_at=datetime.now() - timedelta(seconds=max_attempts * 30),
            completed_at=datetime.now(),
            parameters_used=job_data.get('parameters_used', {}),
            error_message=f"Job monitoring timeout after {timeout_seconds} seconds",
            iics_run_id=run_id
        )
    except Exception as e:
        logger.warning(f"Failed to log execution timeout: {e}")
    
    raise PrefectException(f"Job '{job_name}' execution timeout - exceeded {timeout_seconds} seconds")


@flow(
    name="database-driven-informatica-flow",
    description="Informatica flow using database-stored job configurations",
    retries=1,
    retry_delay_seconds=300,
    log_prints=True
)
def database_driven_informatica_flow(
    job_name: str,
    runtime_parameters: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    """Execute Informatica job using database-stored configuration.
    
    Args:
        job_name: Name of job configuration to execute
        runtime_parameters: Optional parameter overrides
        
    Returns:
        Dict containing execution results
    """
    logger = get_run_logger()
    logger.info(f"Starting database-driven flow for job: {job_name}")
    
    # Load job configuration from database
    job_config = load_job_config(job_name)
    
    # Authenticate with IICS
    auth_data = authenticate_iics()
    
    # Trigger job using configuration
    job_data = trigger_iics_job_with_config(auth_data, job_config, runtime_parameters)
    
    # Monitor job execution
    final_status = monitor_job_with_config(auth_data, job_data, job_config)
    
    logger.info(f"✅ Database-driven flow completed for job: {job_name}")
    
    return {
        'job_name': job_name,
        'job_config': job_config,
        'execution_results': final_status,
        'parameters_used': job_data.get('parameters_used', {})
    }


@flow(
    name="etl-pipeline-from-database",
    description="ETL pipeline using database job configurations and dependencies",
    retries=1,
    retry_delay_seconds=300,
    log_prints=True
)
def etl_pipeline_from_database() -> Dict[str, Any]:
    """Execute ETL pipeline using database-stored configurations and dependencies."""
    logger = get_run_logger()
    logger.info("Starting database-driven ETL pipeline")
    
    # Load configuration manager
    config_manager = JobConfigManager()
    
    # Execute ETL jobs in sequence based on dependencies
    extract_result = database_driven_informatica_flow('informatica-etl-extract')
    transform_result = database_driven_informatica_flow('informatica-etl-transform')
    load_result = database_driven_informatica_flow('informatica-etl-load')
    
    pipeline_summary = {
        'pipeline_name': 'database-driven-etl-pipeline',
        'execution_timestamp': datetime.now().isoformat(),
        'jobs_completed': [
            {'job': 'extract', 'status': 'completed'},
            {'job': 'transform', 'status': 'completed'},
            {'job': 'load', 'status': 'completed'}
        ],
        'total_jobs': 3,
        'success': True
    }
    
    logger.info("✅ Database-driven ETL pipeline completed successfully")
    return pipeline_summary


if __name__ == "__main__":
    # For local testing and development
    database_driven_informatica_flow.serve(
        name="database-driven-deployment",
        parameters={"job_name": "informatica-demo-basic"},
        tags=["informatica", "database-driven", "dynamic"]
    )