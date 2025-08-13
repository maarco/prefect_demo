#!/usr/bin/env python3
"""
Database-driven job configuration management for Prefect + Informatica Cloud.

This module provides centralized job configuration storage and retrieval
from PostgreSQL database instead of static YAML files.
"""

import json
import os
from datetime import datetime
from typing import Dict, Any, List, Optional, Union
import psycopg2
from psycopg2.extras import RealDictCursor

from prefect import get_run_logger


class JobConfigManager:
    """Manages job configurations stored in database."""
    
    def __init__(self, connection_string: Optional[str] = None):
        """Initialize job config manager with database connection."""
        self.connection_string = connection_string or os.getenv('PREFECT_DB_CONNECTION')
        if not self.connection_string:
            raise ValueError("Database connection string required for job configuration management")
        
        self._create_config_tables()
    
    def _create_config_tables(self):
        """Create job configuration tables if they don't exist."""
        create_tables_sql = """
        -- Job configurations table
        CREATE TABLE IF NOT EXISTS job_configs (
            id SERIAL PRIMARY KEY,
            job_name VARCHAR(255) NOT NULL UNIQUE,
            job_type VARCHAR(100) NOT NULL,
            iics_job_id VARCHAR(100) NOT NULL,
            description TEXT,
            schedule_cron VARCHAR(100),
            schedule_timezone VARCHAR(50) DEFAULT 'America/New_York',
            is_active BOOLEAN DEFAULT true,
            parameters JSONB DEFAULT '{}',
            tags JSONB DEFAULT '[]',
            retry_count INTEGER DEFAULT 3,
            retry_delay_seconds INTEGER DEFAULT 120,
            timeout_seconds INTEGER DEFAULT 3600,
            work_pool_name VARCHAR(100) DEFAULT 'default-process-pool',
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW(),
            created_by VARCHAR(100) DEFAULT 'system',
            updated_by VARCHAR(100) DEFAULT 'system'
        );
        
        -- Job dependencies table
        CREATE TABLE IF NOT EXISTS job_dependencies (
            id SERIAL PRIMARY KEY,
            parent_job_name VARCHAR(255) REFERENCES job_configs(job_name),
            child_job_name VARCHAR(255) REFERENCES job_configs(job_name),
            dependency_type VARCHAR(50) DEFAULT 'success', -- success, failure, completion
            created_at TIMESTAMP DEFAULT NOW(),
            UNIQUE(parent_job_name, child_job_name)
        );
        
        -- Job execution history
        CREATE TABLE IF NOT EXISTS job_execution_history (
            id SERIAL PRIMARY KEY,
            job_name VARCHAR(255) REFERENCES job_configs(job_name),
            flow_run_id VARCHAR(100),
            execution_status VARCHAR(50),
            started_at TIMESTAMP,
            completed_at TIMESTAMP,
            duration_seconds INTEGER,
            parameters_used JSONB,
            error_message TEXT,
            iics_run_id VARCHAR(100),
            created_at TIMESTAMP DEFAULT NOW()
        );
        
        -- Environment-specific configurations
        CREATE TABLE IF NOT EXISTS environment_configs (
            id SERIAL PRIMARY KEY,
            environment_name VARCHAR(50) NOT NULL, -- dev, staging, prod
            config_key VARCHAR(100) NOT NULL,
            config_value JSONB NOT NULL,
            description TEXT,
            is_encrypted BOOLEAN DEFAULT false,
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW(),
            UNIQUE(environment_name, config_key)
        );
        
        -- Indexes for performance
        CREATE INDEX IF NOT EXISTS idx_job_configs_active ON job_configs(is_active);
        CREATE INDEX IF NOT EXISTS idx_job_configs_type ON job_configs(job_type);
        CREATE INDEX IF NOT EXISTS idx_job_execution_job_name ON job_execution_history(job_name);
        CREATE INDEX IF NOT EXISTS idx_job_execution_status ON job_execution_history(execution_status);
        CREATE INDEX IF NOT EXISTS idx_env_configs_env ON environment_configs(environment_name);
        
        -- Update timestamp trigger
        CREATE OR REPLACE FUNCTION update_updated_at_column()
        RETURNS TRIGGER AS $$
        BEGIN
            NEW.updated_at = NOW();
            RETURN NEW;
        END;
        $$ language 'plpgsql';
        
        DROP TRIGGER IF EXISTS update_job_configs_updated_at ON job_configs;
        CREATE TRIGGER update_job_configs_updated_at
            BEFORE UPDATE ON job_configs
            FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
        
        DROP TRIGGER IF EXISTS update_env_configs_updated_at ON environment_configs;
        CREATE TRIGGER update_env_configs_updated_at
            BEFORE UPDATE ON environment_configs
            FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
        """
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(create_tables_sql)
                    conn.commit()
                    logger = get_run_logger()
                    logger.info("Job configuration tables initialized successfully")
        except psycopg2.Error as e:
            print(f"Failed to create job configuration tables: {e}")
            raise

    def create_job_config(
        self,
        job_name: str,
        job_type: str,
        iics_job_id: str,
        description: str = "",
        schedule_cron: Optional[str] = None,
        schedule_timezone: str = "America/New_York",
        parameters: Optional[Dict[str, Any]] = None,
        tags: Optional[List[str]] = None,
        retry_count: int = 3,
        retry_delay_seconds: int = 120,
        timeout_seconds: int = 3600,
        work_pool_name: str = "default-process-pool",
        is_active: bool = True,
        created_by: str = "system"
    ) -> int:
        """Create a new job configuration.
        
        Args:
            job_name: Unique name for the job
            job_type: Type of job (demo, etl, lineage, etc.)
            iics_job_id: Informatica Cloud job identifier
            description: Human-readable description
            schedule_cron: Cron expression for scheduling
            schedule_timezone: Timezone for schedule
            parameters: Default parameters for job execution
            tags: List of tags for organization
            retry_count: Number of retries on failure
            retry_delay_seconds: Delay between retries
            timeout_seconds: Maximum execution time
            work_pool_name: Prefect work pool name
            is_active: Whether job is active
            created_by: User who created the configuration
            
        Returns:
            int: ID of created configuration
        """
        insert_sql = """
        INSERT INTO job_configs (
            job_name, job_type, iics_job_id, description, schedule_cron,
            schedule_timezone, parameters, tags, retry_count, retry_delay_seconds,
            timeout_seconds, work_pool_name, is_active, created_by
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING id;
        """
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        insert_sql,
                        (
                            job_name, job_type, iics_job_id, description,
                            schedule_cron, schedule_timezone,
                            json.dumps(parameters or {}),
                            json.dumps(tags or []),
                            retry_count, retry_delay_seconds, timeout_seconds,
                            work_pool_name, is_active, created_by
                        )
                    )
                    
                    config_id = cursor.fetchone()[0]
                    conn.commit()
                    
                    logger = get_run_logger()
                    logger.info(f"Created job configuration '{job_name}' with ID: {config_id}")
                    
                    return config_id
                    
        except psycopg2.IntegrityError as e:
            if "unique constraint" in str(e).lower():
                raise ValueError(f"Job configuration '{job_name}' already exists")
            raise
        except psycopg2.Error as e:
            raise RuntimeError(f"Failed to create job configuration: {e}")

    def get_job_config(self, job_name: str) -> Optional[Dict[str, Any]]:
        """Retrieve job configuration by name.
        
        Args:
            job_name: Name of the job to retrieve
            
        Returns:
            dict: Job configuration or None if not found
        """
        select_sql = """
        SELECT * FROM job_configs WHERE job_name = %s;
        """
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute(select_sql, (job_name,))
                    result = cursor.fetchone()
                    
                    if result:
                        config = dict(result)
                        # Convert JSON fields back to Python objects
                        config['parameters'] = json.loads(config['parameters'])
                        config['tags'] = json.loads(config['tags'])
                        return config
                    
                    return None
                    
        except psycopg2.Error as e:
            raise RuntimeError(f"Failed to retrieve job configuration: {e}")

    def list_job_configs(
        self,
        job_type: Optional[str] = None,
        is_active: Optional[bool] = None,
        tags: Optional[List[str]] = None
    ) -> List[Dict[str, Any]]:
        """List job configurations with optional filtering.
        
        Args:
            job_type: Filter by job type
            is_active: Filter by active status
            tags: Filter by tags (job must have all specified tags)
            
        Returns:
            list: List of job configurations
        """
        conditions = []
        params = []
        
        base_sql = "SELECT * FROM job_configs"
        
        if job_type:
            conditions.append("job_type = %s")
            params.append(job_type)
        
        if is_active is not None:
            conditions.append("is_active = %s")
            params.append(is_active)
        
        if tags:
            conditions.append("tags @> %s")
            params.append(json.dumps(tags))
        
        if conditions:
            base_sql += " WHERE " + " AND ".join(conditions)
        
        base_sql += " ORDER BY job_name"
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute(base_sql, params)
                    results = cursor.fetchall()
                    
                    configs = []
                    for result in results:
                        config = dict(result)
                        config['parameters'] = json.loads(config['parameters'])
                        config['tags'] = json.loads(config['tags'])
                        configs.append(config)
                    
                    return configs
                    
        except psycopg2.Error as e:
            raise RuntimeError(f"Failed to list job configurations: {e}")

    def update_job_config(
        self,
        job_name: str,
        updates: Dict[str, Any],
        updated_by: str = "system"
    ) -> bool:
        """Update job configuration.
        
        Args:
            job_name: Name of job to update
            updates: Dictionary of fields to update
            updated_by: User making the update
            
        Returns:
            bool: True if update successful
        """
        # Handle JSON fields
        if 'parameters' in updates:
            updates['parameters'] = json.dumps(updates['parameters'])
        if 'tags' in updates:
            updates['tags'] = json.dumps(updates['tags'])
        
        updates['updated_by'] = updated_by
        
        set_clause = ", ".join([f"{key} = %s" for key in updates.keys()])
        update_sql = f"UPDATE job_configs SET {set_clause} WHERE job_name = %s"
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        update_sql,
                        list(updates.values()) + [job_name]
                    )
                    
                    updated_rows = cursor.rowcount
                    conn.commit()
                    
                    if updated_rows > 0:
                        logger = get_run_logger()
                        logger.info(f"Updated job configuration '{job_name}'")
                        return True
                    
                    return False
                    
        except psycopg2.Error as e:
            raise RuntimeError(f"Failed to update job configuration: {e}")

    def delete_job_config(self, job_name: str) -> bool:
        """Delete job configuration.
        
        Args:
            job_name: Name of job to delete
            
        Returns:
            bool: True if deletion successful
        """
        delete_sql = "DELETE FROM job_configs WHERE job_name = %s"
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(delete_sql, (job_name,))
                    deleted_rows = cursor.rowcount
                    conn.commit()
                    
                    if deleted_rows > 0:
                        logger = get_run_logger()
                        logger.info(f"Deleted job configuration '{job_name}'")
                        return True
                    
                    return False
                    
        except psycopg2.Error as e:
            raise RuntimeError(f"Failed to delete job configuration: {e}")

    def add_job_dependency(
        self,
        parent_job_name: str,
        child_job_name: str,
        dependency_type: str = "success"
    ) -> bool:
        """Add dependency between jobs.
        
        Args:
            parent_job_name: Job that must complete first
            child_job_name: Job that depends on parent
            dependency_type: Type of dependency (success, failure, completion)
            
        Returns:
            bool: True if dependency added successfully
        """
        insert_sql = """
        INSERT INTO job_dependencies (parent_job_name, child_job_name, dependency_type)
        VALUES (%s, %s, %s)
        ON CONFLICT (parent_job_name, child_job_name) DO NOTHING;
        """
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        insert_sql,
                        (parent_job_name, child_job_name, dependency_type)
                    )
                    
                    conn.commit()
                    logger = get_run_logger()
                    logger.info(f"Added dependency: {parent_job_name} -> {child_job_name}")
                    return True
                    
        except psycopg2.Error as e:
            raise RuntimeError(f"Failed to add job dependency: {e}")

    def get_job_dependencies(self, job_name: str) -> Dict[str, List[str]]:
        """Get job dependencies.
        
        Args:
            job_name: Job name to get dependencies for
            
        Returns:
            dict: Dependencies with 'parents' and 'children' lists
        """
        dependencies_sql = """
        SELECT 
            parent_job_name,
            child_job_name,
            dependency_type
        FROM job_dependencies
        WHERE parent_job_name = %s OR child_job_name = %s;
        """
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(dependencies_sql, (job_name, job_name))
                    results = cursor.fetchall()
                    
                    parents = []
                    children = []
                    
                    for parent, child, dep_type in results:
                        if child == job_name:
                            parents.append(parent)
                        if parent == job_name:
                            children.append(child)
                    
                    return {
                        'parents': parents,
                        'children': children
                    }
                    
        except psycopg2.Error as e:
            raise RuntimeError(f"Failed to get job dependencies: {e}")

    def log_job_execution(
        self,
        job_name: str,
        flow_run_id: str,
        execution_status: str,
        started_at: datetime,
        completed_at: Optional[datetime] = None,
        parameters_used: Optional[Dict[str, Any]] = None,
        error_message: Optional[str] = None,
        iics_run_id: Optional[str] = None
    ) -> int:
        """Log job execution history.
        
        Args:
            job_name: Name of executed job
            flow_run_id: Prefect flow run ID
            execution_status: Status (running, completed, failed)
            started_at: Execution start time
            completed_at: Execution completion time
            parameters_used: Parameters used for execution
            error_message: Error message if failed
            iics_run_id: IICS job run ID
            
        Returns:
            int: ID of logged execution
        """
        duration_seconds = None
        if completed_at and started_at:
            duration_seconds = int((completed_at - started_at).total_seconds())
        
        insert_sql = """
        INSERT INTO job_execution_history (
            job_name, flow_run_id, execution_status, started_at, completed_at,
            duration_seconds, parameters_used, error_message, iics_run_id
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING id;
        """
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        insert_sql,
                        (
                            job_name, flow_run_id, execution_status,
                            started_at, completed_at, duration_seconds,
                            json.dumps(parameters_used or {}),
                            error_message, iics_run_id
                        )
                    )
                    
                    execution_id = cursor.fetchone()[0]
                    conn.commit()
                    
                    return execution_id
                    
        except psycopg2.Error as e:
            raise RuntimeError(f"Failed to log job execution: {e}")

    def get_execution_history(
        self,
        job_name: Optional[str] = None,
        limit: int = 50
    ) -> List[Dict[str, Any]]:
        """Get job execution history.
        
        Args:
            job_name: Filter by specific job name
            limit: Maximum number of records to return
            
        Returns:
            list: List of execution records
        """
        base_sql = "SELECT * FROM job_execution_history"
        params = []
        
        if job_name:
            base_sql += " WHERE job_name = %s"
            params.append(job_name)
        
        base_sql += " ORDER BY created_at DESC LIMIT %s"
        params.append(limit)
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                    cursor.execute(base_sql, params)
                    results = cursor.fetchall()
                    
                    history = []
                    for result in results:
                        record = dict(result)
                        record['parameters_used'] = json.loads(record['parameters_used'])
                        history.append(record)
                    
                    return history
                    
        except psycopg2.Error as e:
            raise RuntimeError(f"Failed to get execution history: {e}")

    def set_environment_config(
        self,
        environment_name: str,
        config_key: str,
        config_value: Any,
        description: str = "",
        is_encrypted: bool = False
    ) -> bool:
        """Set environment-specific configuration.
        
        Args:
            environment_name: Environment (dev, staging, prod)
            config_key: Configuration key
            config_value: Configuration value
            description: Description of the configuration
            is_encrypted: Whether value is encrypted
            
        Returns:
            bool: True if configuration set successfully
        """
        upsert_sql = """
        INSERT INTO environment_configs (environment_name, config_key, config_value, description, is_encrypted)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (environment_name, config_key) DO UPDATE SET
            config_value = EXCLUDED.config_value,
            description = EXCLUDED.description,
            is_encrypted = EXCLUDED.is_encrypted,
            updated_at = NOW();
        """
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(
                        upsert_sql,
                        (
                            environment_name, config_key,
                            json.dumps(config_value),
                            description, is_encrypted
                        )
                    )
                    
                    conn.commit()
                    return True
                    
        except psycopg2.Error as e:
            raise RuntimeError(f"Failed to set environment configuration: {e}")

    def get_environment_config(
        self,
        environment_name: str,
        config_key: Optional[str] = None
    ) -> Union[Any, Dict[str, Any]]:
        """Get environment-specific configuration.
        
        Args:
            environment_name: Environment name
            config_key: Specific config key (if None, returns all for environment)
            
        Returns:
            Configuration value or dictionary of all configs
        """
        if config_key:
            select_sql = """
            SELECT config_value FROM environment_configs
            WHERE environment_name = %s AND config_key = %s;
            """
            params = (environment_name, config_key)
        else:
            select_sql = """
            SELECT config_key, config_value FROM environment_configs
            WHERE environment_name = %s;
            """
            params = (environment_name,)
        
        try:
            with psycopg2.connect(self.connection_string) as conn:
                with conn.cursor() as cursor:
                    cursor.execute(select_sql, params)
                    
                    if config_key:
                        result = cursor.fetchone()
                        if result:
                            return json.loads(result[0])
                        return None
                    else:
                        results = cursor.fetchall()
                        return {key: json.loads(value) for key, value in results}
                    
        except psycopg2.Error as e:
            raise RuntimeError(f"Failed to get environment configuration: {e}")


def initialize_demo_job_configs():
    """Initialize demonstration job configurations in database."""
    config_manager = JobConfigManager()
    
    # Demo job configurations
    demo_jobs = [
        {
            'job_name': 'informatica-demo-basic',
            'job_type': 'demo',
            'iics_job_id': 'your-job-id-here',
            'description': 'Basic Informatica Cloud integration demonstration',
            'schedule_cron': '0 8 * * *',
            'parameters': {'job_id': 'your-job-id-here'},
            'tags': ['informatica', 'demo', 'basic']
        },
        {
            'job_name': 'informatica-etl-extract',
            'job_type': 'etl',
            'iics_job_id': 'extract-job-id-here',
            'description': 'Extract phase of ETL pipeline',
            'schedule_cron': '0 2 * * *',
            'parameters': {'extract_job_id': 'extract-job-id-here'},
            'tags': ['informatica', 'etl', 'extract'],
            'retry_count': 2
        },
        {
            'job_name': 'informatica-etl-transform',
            'job_type': 'etl',
            'iics_job_id': 'transform-job-id-here',
            'description': 'Transform phase of ETL pipeline',
            'parameters': {'transform_job_id': 'transform-job-id-here'},
            'tags': ['informatica', 'etl', 'transform'],
            'retry_count': 2
        },
        {
            'job_name': 'informatica-etl-load',
            'job_type': 'etl',
            'iics_job_id': 'load-job-id-here',
            'description': 'Load phase of ETL pipeline',
            'parameters': {'load_job_id': 'load-job-id-here'},
            'tags': ['informatica', 'etl', 'load'],
            'retry_count': 2
        },
        {
            'job_name': 'informatica-lineage-tracking',
            'job_type': 'lineage',
            'iics_job_id': 'lineage-job-id-here',
            'description': 'Advanced data lineage tracking',
            'schedule_cron': '0 6 * * *',
            'parameters': {
                'job_id': 'lineage-job-id-here',
                'enable_lineage_tracking': True
            },
            'tags': ['informatica', 'lineage', 'advanced'],
            'is_active': False  # Disabled by default
        }
    ]
    
    # Create job configurations
    for job_config in demo_jobs:
        try:
            config_manager.create_job_config(**job_config)
            print(f"✅ Created job configuration: {job_config['job_name']}")
        except ValueError as e:
            if "already exists" in str(e):
                print(f"⚠️  Job configuration already exists: {job_config['job_name']}")
            else:
                raise
    
    # Add job dependencies for ETL pipeline
    dependencies = [
        ('informatica-etl-extract', 'informatica-etl-transform'),
        ('informatica-etl-transform', 'informatica-etl-load')
    ]
    
    for parent, child in dependencies:
        try:
            config_manager.add_job_dependency(parent, child)
            print(f"✅ Created dependency: {parent} -> {child}")
        except Exception as e:
            print(f"⚠️  Failed to create dependency {parent} -> {child}: {e}")
    
    # Set environment configurations
    environments = ['dev', 'staging', 'prod']
    for env in environments:
        config_manager.set_environment_config(
            env,
            'iics_pod_url',
            f'https://dm-{env}.informaticacloud.com' if env != 'prod' else 'https://dm-us.informaticacloud.com',
            f'IICS Pod URL for {env} environment'
        )
        config_manager.set_environment_config(
            env,
            'default_timeout_seconds',
            3600 if env == 'prod' else 1800,
            f'Default timeout for {env} environment'
        )
    
    print("✅ Demo job configurations initialized successfully!")


if __name__ == "__main__":
    # Initialize demo configurations
    initialize_demo_job_configs()