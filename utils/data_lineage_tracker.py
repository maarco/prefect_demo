#!/usr/bin/env python3
"""
Data lineage tracking for Informatica Cloud jobs via Prefect.

This module provides comprehensive data lineage capture and storage
for ETL processes orchestrated through Prefect + IICS integration.
"""

import json
import logging
import os
from datetime import datetime
from typing import Dict, List, Any, Optional
import requests
import psycopg2
from psycopg2.extras import RealDictCursor

from prefect import get_run_logger

logger = logging.getLogger(__name__)


class DataLineageTracker:
    """Tracks data lineage for Informatica Cloud jobs using Prefect."""
    
    def __init__(self, connection_string: Optional[str] = None):
        """Initialize the lineage tracker with database connection."""
        self.connection_string = connection_string or os.getenv('LINEAGE_DB_CONNECTION')
        if not self.connection_string:
            raise ValueError("Database connection string required for lineage tracking")
        
        self._create_lineage_tables()
    
    def _create_lineage_tables(self):
        """Create lineage tracking tables if they don't exist."""
        create_tables_sql = """
        CREATE TABLE IF NOT EXISTS data_lineage (
            id SERIAL PRIMARY KEY,
            job_name VARCHAR(255) NOT NULL,
            job_id VARCHAR(100) NOT NULL,
            run_id VARCHAR(100) NOT NULL,
            execution_date TIMESTAMP NOT NULL,
            source_systems JSONB,
            target_systems JSONB,
            transformation_logic JSONB,
            data_statistics JSONB,
            created_at TIMESTAMP DEFAULT NOW()
        );
        
        CREATE TABLE IF NOT EXISTS lineage_relationships (
            id SERIAL PRIMARY KEY,
            lineage_id INTEGER REFERENCES data_lineage(id),
            source_table VARCHAR(255),
            target_table VARCHAR(255),
            transformation_type VARCHAR(100),
            column_mappings JSONB,
            created_at TIMESTAMP DEFAULT NOW()
        );
        
        CREATE INDEX IF NOT EXISTS idx_lineage_job_name ON data_lineage(job_name);
        CREATE INDEX IF NOT EXISTS idx_lineage_execution_date ON data_lineage(execution_date);
        """
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(create_tables_sql)
                    conn.commit()
                    logger.info("Lineage tracking tables initialized successfully")
        except psycopg2.Error as e:
            logger.error(f"Failed to create lineage tables: {e}")
            raise

    def get_iics_job_definition(self, session_id: str, base_url: str, job_id: str) -> Dict[str, Any]:
        """Retrieve job definition from IICS REST API.
        
        Args:
            session_id (str): Authenticated IICS session ID.
            base_url (str): IICS API base URL.
            job_id (str): Job identifier to retrieve definition for.
            
        Returns:
            dict: Complete job definition including sources, targets, and transformations.
        """
        headers = {
            'INFA-SESSION-ID': session_id,
            'Content-Type': 'application/json'
        }
        
        try:
            # Get job definition
            definition_url = f"{base_url}/saas/public/core/v3/jobs/{job_id}/definition"
            response = requests.get(definition_url, headers=headers, timeout=30)
            response.raise_for_status()
            
            job_definition = response.json()
            logger.info(f"Retrieved job definition for {job_id}")
            return job_definition
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to retrieve job definition for {job_id}: {e}")
            return {}

    def extract_source_systems(self, job_definition: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Extract source system information from job definition.
        
        Args:
            job_definition (dict): IICS job definition.
            
        Returns:
            list: Source systems with connection and table details.
        """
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
                
        return sources

    def extract_target_systems(self, job_definition: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Extract target system information from job definition.
        
        Args:
            job_definition (dict): IICS job definition.
            
        Returns:
            list: Target systems with connection and table details.
        """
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
                
        return targets

    def extract_transformations(self, job_definition: Dict[str, Any]) -> Dict[str, Any]:
        """Extract transformation logic from job definition.
        
        Args:
            job_definition (dict): IICS job definition.
            
        Returns:
            dict: Transformation details and column mappings.
        """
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
                
        return transformations

    def get_job_statistics(self, session_id: str, base_url: str, run_id: str) -> Dict[str, Any]:
        """Get job execution statistics from IICS.
        
        Args:
            session_id (str): Authenticated IICS session ID.
            base_url (str): IICS API base URL.
            run_id (str): Job run identifier.
            
        Returns:
            dict: Job execution statistics including row counts, duration, etc.
        """
        headers = {
            'INFA-SESSION-ID': session_id,
            'Content-Type': 'application/json'
        }
        
        try:
            stats_url = f"{base_url}/saas/public/core/v3/jobs/runs/{run_id}/statistics"
            response = requests.get(stats_url, headers=headers, timeout=30)
            
            if response.status_code == 200:
                return response.json()
            else:
                logger.warning(f"Could not retrieve statistics for run {run_id}: {response.status_code}")
                return {}
                
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to retrieve statistics for run {run_id}: {e}")
            return {}

    def store_lineage_record(self, lineage_data: Dict[str, Any]) -> int:
        """Store lineage record in database.
        
        Args:
            lineage_data (dict): Complete lineage information to store.
            
        Returns:
            int: ID of the stored lineage record.
        """
        insert_sql = """
        INSERT INTO data_lineage (
            job_name, job_id, run_id, execution_date,
            source_systems, target_systems, transformation_logic, data_statistics
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING id;
        """
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        insert_sql,
                        (
                            lineage_data['job_name'],
                            lineage_data['job_id'],
                            lineage_data['run_id'],
                            lineage_data['execution_date'],
                            json.dumps(lineage_data['source_systems']),
                            json.dumps(lineage_data['target_systems']),
                            json.dumps(lineage_data['transformation_logic']),
                            json.dumps(lineage_data.get('data_statistics', {}))
                        )
                    )
                    
                    lineage_id = cursor.fetchone()[0]
                    conn.commit()
                    
                    logger.info(f"Stored lineage record with ID: {lineage_id}")
                    
                    # Store detailed relationships
                    if lineage_data.get('transformation_logic', {}).get('column_mappings'):
                        self._store_lineage_relationships(lineage_id, lineage_data['transformation_logic']['column_mappings'])
                    
                    return lineage_id
                    
        except psycopg2.Error as e:
            logger.error(f"Failed to store lineage record: {e}")
            raise

    def _store_lineage_relationships(self, lineage_id: int, column_mappings: List[Dict[str, Any]]):
        """Store detailed column-level lineage relationships.
        
        Args:
            lineage_id (int): Parent lineage record ID.
            column_mappings (list): Column mapping details to store.
        """
        relationship_sql = """
        INSERT INTO lineage_relationships (
            lineage_id, source_table, target_table, transformation_type, column_mappings
        ) VALUES (%s, %s, %s, %s, %s);
        """
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor() as cursor:
                    for mapping in column_mappings:
                        cursor.execute(
                            relationship_sql,
                            (
                                lineage_id,
                                mapping.get('source_table', ''),
                                mapping.get('target_table', ''),
                                mapping.get('transformation', 'DIRECT_COPY'),
                                json.dumps(mapping)
                            )
                        )
                    conn.commit()
                    
        except psycopg2.Error as e:
            logger.error(f"Failed to store lineage relationships: {e}")


def track_data_lineage_prefect(
    session_id: str,
    base_url: str, 
    job_id: str,
    run_id: str,
    job_name: str,
    execution_date: datetime
) -> Dict[str, Any]:
    """Main function to track data lineage for a Prefect flow.
    
    Args:
        session_id: IICS session ID.
        base_url: IICS API base URL.
        job_id: IICS job identifier.
        run_id: Job run identifier.
        job_name: Human-readable job name.
        execution_date: Job execution timestamp.
        
    Returns:
        dict: Stored lineage information.
    """
    logger = get_run_logger()
    
    try:
        # Initialize tracker
        tracker = DataLineageTracker()
        
        # Get job definition and statistics
        job_definition = tracker.get_iics_job_definition(session_id, base_url, job_id)
        job_statistics = tracker.get_job_statistics(session_id, base_url, run_id) if run_id else {}
        
        if not job_definition:
            logger.warning("No job definition retrieved - lineage tracking limited")
            return {}
        
        # Extract lineage components
        source_systems = tracker.extract_source_systems(job_definition)
        target_systems = tracker.extract_target_systems(job_definition)
        transformation_logic = tracker.extract_transformations(job_definition)
        
        # Create lineage record
        lineage_data = {
            'job_name': job_name,
            'job_id': job_id,
            'run_id': run_id or 'manual_execution',
            'execution_date': execution_date,
            'source_systems': source_systems,
            'target_systems': target_systems,
            'transformation_logic': transformation_logic,
            'data_statistics': job_statistics
        }
        
        # Store lineage record
        lineage_id = tracker.store_lineage_record(lineage_data)
        lineage_data['lineage_id'] = lineage_id
        
        logger.info(f"Data lineage tracked successfully for {job_name} (ID: {lineage_id})")
        return lineage_data
        
    except Exception as e:
        logger.error(f"Failed to track data lineage: {e}")
        raise


def generate_lineage_report(job_name: str, days_back: int = 30) -> Dict[str, Any]:
    """Generate data lineage report for a specific job.
    
    Args:
        job_name (str): Name of the job to generate report for.
        days_back (int): Number of days to look back for lineage data.
        
    Returns:
        dict: Comprehensive lineage report with visualizable data.
    """
    connection_string = os.getenv('LINEAGE_DB_CONNECTION')
    if not connection_string:
        raise ValueError("Database connection string required for lineage reporting")
    
    query = """
    SELECT dl.*, lr.source_table, lr.target_table, lr.transformation_type
    FROM data_lineage dl
    LEFT JOIN lineage_relationships lr ON dl.id = lr.lineage_id
    WHERE dl.job_name = %s
    AND dl.execution_date >= NOW() - INTERVAL '%s days'
    ORDER BY dl.execution_date DESC;
    """
    
    try:
        with psycopg2.connect(connection_string) as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(query, (job_name, days_back))
                results = cursor.fetchall()
                
                # Process results into report format
                report = {
                    'job_name': job_name,
                    'total_executions': len(set(r['execution_date'] for r in results)),
                    'execution_history': [dict(r) for r in results]
                }
                
                return report
                
    except psycopg2.Error as e:
        logger.error(f"Failed to generate lineage report: {e}")
        raise