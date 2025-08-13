"""
Informatica lineage tracking flow - Prefect 3.0 compatible.

This flow demonstrates advanced lineage tracking integration with Informatica
Cloud Services using Prefect's task system.
"""

import os
from datetime import datetime, timedelta
from typing import Dict, Any, Optional
import requests

from prefect import flow, task, get_run_logger
from prefect.tasks import task_input_hash
from prefect.exceptions import PrefectException


@task(retries=3, retry_delay_seconds=120, cache_key_fn=task_input_hash, cache_expiration=timedelta(minutes=10))
def authenticate_iics() -> Dict[str, str]:
    """Authenticate with IICS and return session token."""
    logger = get_run_logger()
    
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
        
        logger.info("IICS authentication successful")
        return {
            'session_id': session_id,
            'base_url': base_url
        }
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Network error during IICS authentication: {e}")
        raise PrefectException(f"IICS authentication failed: {str(e)}")


@task(retries=2, retry_delay_seconds=60)
def get_job_definition(session_data: Dict[str, str], job_id: str) -> Dict[str, Any]:
    """Retrieve job definition from IICS REST API.
    
    Args:
        session_data: Authenticated IICS session data.
        job_id: Job identifier to retrieve definition for.
        
    Returns:
        dict: Complete job definition including sources, targets, and transformations.
    """
    logger = get_run_logger()
    
    headers = {
        'INFA-SESSION-ID': session_data['session_id'],
        'Content-Type': 'application/json'
    }
    
    try:
        # Get job definition
        definition_url = f"{session_data['base_url']}/saas/public/core/v3/jobs/{job_id}/definition"
        logger.info(f"Retrieving job definition for {job_id}")
        
        response = requests.get(definition_url, headers=headers, timeout=30)
        response.raise_for_status()
        
        job_definition = response.json()
        logger.info(f"Retrieved job definition for {job_id}")
        return job_definition
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to retrieve job definition for {job_id}: {e}")
        return {}


@task
def extract_source_systems(job_definition: Dict[str, Any]) -> list[Dict[str, Any]]:
    """Extract source system information from job definition.
    
    Args:
        job_definition: IICS job definition.
        
    Returns:
        list: Source systems with connection and table details.
    """
    logger = get_run_logger()
    sources = []
    
    # Parse job definition for source connections
    if 'sources' in job_definition:
        for source in job_definition['sources']:
            source_info = {
                'connection_name': source.get('connectionName', 'Unknown'),
                'connection_type': source.get('connectionType', 'Unknown'),
                'object_name': source.get('objectName', 'Unknown'),
                'schema_name': source.get('schemaName', ''),
                'full_table_name': f"{source.get('schemaName', '')}.{source.get('objectName', '')}".strip('.'),
                'columns': source.get('columns', []),
                'filters': source.get('filters', [])
            }
            sources.append(source_info)
            
        logger.info(f"Extracted {len(sources)} source systems")
    else:
        logger.warning("No source systems found in job definition")
    
    return sources


@task
def extract_target_systems(job_definition: Dict[str, Any]) -> list[Dict[str, Any]]:
    """Extract target system information from job definition.
    
    Args:
        job_definition: IICS job definition.
        
    Returns:
        list: Target systems with connection and table details.
    """
    logger = get_run_logger()
    targets = []
    
    # Parse job definition for target connections
    if 'targets' in job_definition:
        for target in job_definition['targets']:
            target_info = {
                'connection_name': target.get('connectionName', 'Unknown'),
                'connection_type': target.get('connectionType', 'Unknown'),
                'object_name': target.get('objectName', 'Unknown'),
                'schema_name': target.get('schemaName', ''),
                'full_table_name': f"{target.get('schemaName', '')}.{target.get('objectName', '')}".strip('.'),
                'columns': target.get('columns', []),
                'load_type': target.get('loadType', 'INSERT')
            }
            targets.append(target_info)
            
        logger.info(f"Extracted {len(targets)} target systems")
    else:
        logger.warning("No target systems found in job definition")
    
    return targets


@task
def extract_transformations(job_definition: Dict[str, Any]) -> Dict[str, Any]:
    """Extract transformation logic from job definition.
    
    Args:
        job_definition: IICS job definition.
        
    Returns:
        dict: Transformation details and column mappings.
    """
    logger = get_run_logger()
    
    transformations = {
        'transformation_steps': [],
        'column_mappings': [],
        'business_rules': [],
        'data_quality_rules': []
    }
    
    # Extract transformation steps
    if 'transformations' in job_definition:
        for transform in job_definition['transformations']:
            step_info = {
                'name': transform.get('name', 'Unknown'),
                'type': transform.get('type', 'Unknown'),
                'description': transform.get('description', ''),
                'expressions': transform.get('expressions', []),
                'conditions': transform.get('conditions', [])
            }
            transformations['transformation_steps'].append(step_info)
    
    # Extract column mappings
    if 'mappings' in job_definition:
        for mapping in job_definition['mappings']:
            mapping_info = {
                'source_column': mapping.get('sourceColumn', ''),
                'target_column': mapping.get('targetColumn', ''),
                'transformation': mapping.get('transformation', 'DIRECT_COPY'),
                'expression': mapping.get('expression', '')
            }
            transformations['column_mappings'].append(mapping_info)
    
    logger.info(f"Extracted {len(transformations['transformation_steps'])} transformation steps")
    logger.info(f"Extracted {len(transformations['column_mappings'])} column mappings")
    
    return transformations


@task(retries=2, retry_delay_seconds=60)
def trigger_iics_job(session_data: Dict[str, str], job_id: str) -> Dict[str, Any]:
    """Trigger IICS job execution."""
    logger = get_run_logger()
    
    headers = {
        'INFA-SESSION-ID': session_data['session_id'],
        'Content-Type': 'application/json'
    }
    
    job_url = f"{session_data['base_url']}/saas/public/core/v3/jobs/{job_id}"
    
    try:
        logger.info(f"Triggering IICS job: {job_id}")
        response = requests.post(job_url, headers=headers, timeout=30)
        response.raise_for_status()
        
        job_run = response.json()
        run_id = job_run.get('id')
        
        if not run_id:
            raise ValueError(f"No run ID returned for job {job_id}")
        
        logger.info(f"Job triggered successfully. Run ID: {run_id}")
        
        return {
            'run_id': run_id,
            'job_id': job_id,
            'response': job_run
        }
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Network error triggering job: {e}")
        raise PrefectException(f"Failed to trigger job {job_id}: {str(e)}")


@task
def create_lineage_record(
    job_id: str,
    sources: list[Dict[str, Any]], 
    targets: list[Dict[str, Any]],
    transformations: Dict[str, Any],
    job_run_data: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    """Create comprehensive lineage record.
    
    Args:
        job_id: IICS job identifier.
        sources: Source system information.
        targets: Target system information.
        transformations: Transformation logic details.
        job_run_data: Optional job execution data.
        
    Returns:
        dict: Complete lineage record.
    """
    logger = get_run_logger()
    
    lineage_record = {
        'job_id': job_id,
        'execution_timestamp': datetime.now().isoformat(),
        'source_systems': sources,
        'target_systems': targets,
        'transformation_logic': transformations,
        'lineage_metadata': {
            'total_sources': len(sources),
            'total_targets': len(targets), 
            'transformation_steps': len(transformations.get('transformation_steps', [])),
            'column_mappings': len(transformations.get('column_mappings', []))
        }
    }
    
    if job_run_data:
        lineage_record['execution_details'] = {
            'run_id': job_run_data.get('run_id'),
            'triggered_at': job_run_data.get('triggered_at')
        }
    
    logger.info(f"Created lineage record for job {job_id}")
    logger.info(f"Lineage summary - Sources: {len(sources)}, Targets: {len(targets)}")
    
    return lineage_record


@flow(
    name="informatica-lineage-flow",
    description="Advanced lineage tracking integration with Informatica",
    retries=1,
    retry_delay_seconds=300,
    log_prints=True
)
def informatica_lineage_flow(
    job_id: str = 'lineage-job-id-here',
    enable_lineage_tracking: bool = True
) -> Dict[str, Any]:
    """Informatica lineage tracking flow with comprehensive metadata capture."""
    
    logger = get_run_logger()
    logger.info("Starting Informatica lineage tracking flow")
    
    # Authentication
    auth_data = authenticate_iics()
    
    # Get job definition for lineage
    job_definition = get_job_definition(auth_data, job_id)
    
    if not job_definition:
        logger.warning("No job definition retrieved - lineage tracking limited")
        return {"error": "Unable to retrieve job definition"}
    
    if enable_lineage_tracking:
        # Extract lineage components
        sources = extract_source_systems(job_definition)
        targets = extract_target_systems(job_definition) 
        transformations = extract_transformations(job_definition)
        
        # Trigger job execution
        job_run_data = trigger_iics_job(auth_data, job_id)
        
        # Create comprehensive lineage record
        lineage_record = create_lineage_record(
            job_id, sources, targets, transformations, job_run_data
        )
        
        logger.info("✅ Informatica lineage flow completed successfully")
        return lineage_record
    else:
        logger.info("Lineage tracking disabled - only triggering job")
        job_run_data = trigger_iics_job(auth_data, job_id)
        return job_run_data


if __name__ == "__main__":
    # For local testing and development
    informatica_lineage_flow.serve(
        name="informatica-lineage-deployment",
        cron="0 6 * * *",  # Run daily at 6 AM
        parameters={
            "job_id": "lineage-job-id-here", 
            "enable_lineage_tracking": True
        },
        tags=["informatica", "lineage", "advanced"]
    )