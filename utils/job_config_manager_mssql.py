#!/usr/bin/env python3
"""
Database-driven job configuration management for Prefect + Informatica Cloud using MS SQL Server.

This module provides centralized job configuration storage and retrieval
from Microsoft SQL Server database instead of static YAML files.
"""

import json
import os
from datetime import datetime
from typing import Dict, Any, List, Optional, Union
import pyodbc

from prefect import get_run_logger


class JobConfigManager:
    """Manages job configurations stored in SQL Server database."""
    
    def __init__(self, connection_string: Optional[str] = None):
        """Initialize job config manager with SQL Server connection."""
        self.connection_string = connection_string or os.getenv('MSSQL_DB_CONNECTION')
        if not self.connection_string:
            raise ValueError("SQL Server connection string required for job configuration management")
        
        self._create_config_tables()
    
    def _create_config_tables(self):
        """Create job configuration tables if they don't exist."""
        create_tables_sql = """
        -- Job configurations table
        IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='job_configs' AND xtype='U')
        CREATE TABLE job_configs (
            id INT IDENTITY(1,1) PRIMARY KEY,
            job_name NVARCHAR(255) NOT NULL UNIQUE,
            job_type NVARCHAR(100) NOT NULL,
            iics_job_id NVARCHAR(100) NOT NULL,
            description NTEXT,
            schedule_cron NVARCHAR(100),
            schedule_timezone NVARCHAR(50) DEFAULT 'America/New_York',
            is_active BIT DEFAULT 1,
            parameters NTEXT DEFAULT '{}', -- JSON as text
            tags NTEXT DEFAULT '[]', -- JSON as text
            retry_count INT DEFAULT 3,
            retry_delay_seconds INT DEFAULT 120,
            timeout_seconds INT DEFAULT 3600,
            work_pool_name NVARCHAR(100) DEFAULT 'default-process-pool',
            created_at DATETIME DEFAULT GETDATE(),
            updated_at DATETIME DEFAULT GETDATE(),
            created_by NVARCHAR(100) DEFAULT 'system',
            updated_by NVARCHAR(100) DEFAULT 'system'
        );
        
        -- Job dependencies table
        IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='job_dependencies' AND xtype='U')
        CREATE TABLE job_dependencies (
            id INT IDENTITY(1,1) PRIMARY KEY,
            parent_job_name NVARCHAR(255),
            child_job_name NVARCHAR(255),
            dependency_type NVARCHAR(50) DEFAULT 'success', -- success, failure, completion
            created_at DATETIME DEFAULT GETDATE(),
            CONSTRAINT FK_parent_job FOREIGN KEY (parent_job_name) REFERENCES job_configs(job_name),
            CONSTRAINT FK_child_job FOREIGN KEY (child_job_name) REFERENCES job_configs(job_name),
            CONSTRAINT UC_job_dependency UNIQUE(parent_job_name, child_job_name)
        );
        
        -- Job execution history
        IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='job_execution_history' AND xtype='U')
        CREATE TABLE job_execution_history (
            id INT IDENTITY(1,1) PRIMARY KEY,
            job_name NVARCHAR(255),
            flow_run_id NVARCHAR(100),
            execution_status NVARCHAR(50),
            started_at DATETIME,
            completed_at DATETIME,
            duration_seconds INT,
            parameters_used NTEXT, -- JSON as text
            error_message NTEXT,
            iics_run_id NVARCHAR(100),
            created_at DATETIME DEFAULT GETDATE(),
            CONSTRAINT FK_execution_job FOREIGN KEY (job_name) REFERENCES job_configs(job_name)
        );
        
        -- Environment-specific configurations
        IF NOT EXISTS (SELECT * FROM sysobjects WHERE name='environment_configs' AND xtype='U')
        CREATE TABLE environment_configs (
            id INT IDENTITY(1,1) PRIMARY KEY,
            environment_name NVARCHAR(50) NOT NULL, -- dev, staging, prod
            config_key NVARCHAR(100) NOT NULL,
            config_value NTEXT NOT NULL, -- JSON as text
            description NTEXT,
            is_encrypted BIT DEFAULT 0,
            created_at DATETIME DEFAULT GETDATE(),
            updated_at DATETIME DEFAULT GETDATE(),
            CONSTRAINT UC_env_config UNIQUE(environment_name, config_key)
        );
        
        -- Create indexes for performance
        IF NOT EXISTS (SELECT * FROM sys.indexes WHERE name = 'IX_job_configs_active')
        CREATE INDEX IX_job_configs_active ON job_configs(is_active);
        
        IF NOT EXISTS (SELECT * FROM sys.indexes WHERE name = 'IX_job_configs_type')
        CREATE INDEX IX_job_configs_type ON job_configs(job_type);
        
        IF NOT EXISTS (SELECT * FROM sys.indexes WHERE name = 'IX_job_execution_job_name')
        CREATE INDEX IX_job_execution_job_name ON job_execution_history(job_name);
        
        IF NOT EXISTS (SELECT * FROM sys.indexes WHERE name = 'IX_job_execution_status')
        CREATE INDEX IX_job_execution_status ON job_execution_history(execution_status);
        
        IF NOT EXISTS (SELECT * FROM sys.indexes WHERE name = 'IX_env_configs_env')
        CREATE INDEX IX_env_configs_env ON environment_configs(environment_name);
        """
        
        # Create update trigger for updated_at column
        create_trigger_sql = """
        IF NOT EXISTS (SELECT * FROM sys.triggers WHERE name = 'tr_job_configs_updated_at')
        EXEC('CREATE TRIGGER tr_job_configs_updated_at
        ON job_configs
        AFTER UPDATE
        AS
        BEGIN
            UPDATE job_configs 
            SET updated_at = GETDATE() 
            WHERE id IN (SELECT id FROM inserted)
        END');
        
        IF NOT EXISTS (SELECT * FROM sys.triggers WHERE name = 'tr_env_configs_updated_at')
        EXEC('CREATE TRIGGER tr_env_configs_updated_at
        ON environment_configs
        AFTER UPDATE
        AS
        BEGIN
            UPDATE environment_configs 
            SET updated_at = GETDATE() 
            WHERE id IN (SELECT id FROM inserted)
        END');
        """
        
        try:
            with pyodbc.connect(self.connection_string) as conn:
                cursor = conn.cursor()
                
                # Execute table creation in smaller chunks for SQL Server
                for statement in create_tables_sql.split(';\n\n'):
                    if statement.strip():
                        cursor.execute(statement.strip())
                
                # Create triggers
                for statement in create_trigger_sql.split(';\n\n'):
                    if statement.strip():
                        cursor.execute(statement.strip())
                
                conn.commit()
                logger = get_run_logger()
                logger.info("Job configuration tables initialized successfully in SQL Server")
                
        except pyodbc.Error as e:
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
        """Create a new job configuration in SQL Server."""
        insert_sql = """
        INSERT INTO job_configs (
            job_name, job_type, iics_job_id, description, schedule_cron,
            schedule_timezone, parameters, tags, retry_count, retry_delay_seconds,
            timeout_seconds, work_pool_name, is_active, created_by
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        
        try:
            with pyodbc.connect(self.connection_string) as conn:
                cursor = conn.cursor()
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
                
                # Get the inserted ID
                cursor.execute("SELECT @@IDENTITY")
                config_id = cursor.fetchone()[0]
                conn.commit()
                
                logger = get_run_logger()
                logger.info(f"Created job configuration '{job_name}' with ID: {config_id}")
                
                return int(config_id)
                
        except pyodbc.IntegrityError as e:
            if "unique constraint" in str(e).lower() or "duplicate key" in str(e).lower():
                raise ValueError(f"Job configuration '{job_name}' already exists")
            raise
        except pyodbc.Error as e:
            raise RuntimeError(f"Failed to create job configuration: {e}")

    def get_job_config(self, job_name: str) -> Optional[Dict[str, Any]]:
        """Retrieve job configuration by name from SQL Server."""
        select_sql = "SELECT * FROM job_configs WHERE job_name = ?"
        
        try:
            with pyodbc.connect(self.connection_string) as conn:
                cursor = conn.cursor()
                cursor.execute(select_sql, (job_name,))
                
                # Get column names
                columns = [column[0] for column in cursor.description]
                result = cursor.fetchone()
                
                if result:
                    config = dict(zip(columns, result))
                    
                    # Convert JSON text fields back to Python objects
                    config['parameters'] = json.loads(config['parameters'])
                    config['tags'] = json.loads(config['tags'])
                    
                    # Convert SQL Server bit to Python bool
                    config['is_active'] = bool(config['is_active'])
                    
                    return config
                
                return None
                
        except pyodbc.Error as e:
            raise RuntimeError(f"Failed to retrieve job configuration: {e}")

    def list_job_configs(
        self,
        job_type: Optional[str] = None,
        is_active: Optional[bool] = None,
        tags: Optional[List[str]] = None
    ) -> List[Dict[str, Any]]:
        """List job configurations with optional filtering."""
        conditions = []
        params = []
        
        base_sql = "SELECT * FROM job_configs"
        
        if job_type:
            conditions.append("job_type = ?")
            params.append(job_type)
        
        if is_active is not None:
            conditions.append("is_active = ?")
            params.append(is_active)
        
        # For tags filtering in SQL Server, we need to use LIKE or JSON functions
        # Since we're storing as text, we'll use a simple LIKE approach
        if tags:
            for tag in tags:
                conditions.append("tags LIKE ?")
                params.append(f'%"{tag}"%')
        
        if conditions:
            base_sql += " WHERE " + " AND ".join(conditions)
        
        base_sql += " ORDER BY job_name"
        
        try:
            with pyodbc.connect(self.connection_string) as conn:
                cursor = conn.cursor()
                cursor.execute(base_sql, params)
                
                # Get column names
                columns = [column[0] for column in cursor.description]
                results = cursor.fetchall()
                
                configs = []
                for result in results:
                    config = dict(zip(columns, result))
                    config['parameters'] = json.loads(config['parameters'])
                    config['tags'] = json.loads(config['tags'])
                    config['is_active'] = bool(config['is_active'])
                    configs.append(config)
                
                return configs
                
        except pyodbc.Error as e:
            raise RuntimeError(f"Failed to list job configurations: {e}")

    def update_job_config(
        self,
        job_name: str,
        updates: Dict[str, Any],
        updated_by: str = "system"
    ) -> bool:
        """Update job configuration in SQL Server."""
        # Handle JSON fields
        if 'parameters' in updates:
            updates['parameters'] = json.dumps(updates['parameters'])
        if 'tags' in updates:
            updates['tags'] = json.dumps(updates['tags'])
        
        updates['updated_by'] = updated_by
        
        set_clause = ", ".join([f"{key} = ?" for key in updates.keys()])
        update_sql = f"UPDATE job_configs SET {set_clause} WHERE job_name = ?"
        
        try:
            with pyodbc.connect(self.connection_string) as conn:
                cursor = conn.cursor()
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
                
        except pyodbc.Error as e:
            raise RuntimeError(f"Failed to update job configuration: {e}")

    def delete_job_config(self, job_name: str) -> bool:
        """Delete job configuration from SQL Server."""
        delete_sql = "DELETE FROM job_configs WHERE job_name = ?"
        
        try:
            with pyodbc.connect(self.connection_string) as conn:
                cursor = conn.cursor()
                cursor.execute(delete_sql, (job_name,))
                deleted_rows = cursor.rowcount
                conn.commit()
                
                if deleted_rows > 0:
                    logger = get_run_logger()
                    logger.info(f"Deleted job configuration '{job_name}'")
                    return True
                
                return False
                
        except pyodbc.Error as e:
            raise RuntimeError(f"Failed to delete job configuration: {e}")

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
        """Log job execution history to SQL Server."""
        duration_seconds = None
        if completed_at and started_at:
            duration_seconds = int((completed_at - started_at).total_seconds())
        
        insert_sql = """
        INSERT INTO job_execution_history (
            job_name, flow_run_id, execution_status, started_at, completed_at,
            duration_seconds, parameters_used, error_message, iics_run_id
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        
        try:
            with pyodbc.connect(self.connection_string) as conn:
                cursor = conn.cursor()
                cursor.execute(
                    insert_sql,
                    (
                        job_name, flow_run_id, execution_status,
                        started_at, completed_at, duration_seconds,
                        json.dumps(parameters_used or {}),
                        error_message, iics_run_id
                    )
                )
                
                # Get the inserted ID
                cursor.execute("SELECT @@IDENTITY")
                execution_id = cursor.fetchone()[0]
                conn.commit()
                
                return int(execution_id)
                
        except pyodbc.Error as e:
            raise RuntimeError(f"Failed to log job execution: {e}")

    def get_execution_history(
        self,
        job_name: Optional[str] = None,
        limit: int = 50
    ) -> List[Dict[str, Any]]:
        """Get job execution history from SQL Server."""
        base_sql = "SELECT TOP (?) * FROM job_execution_history"
        params = [limit]
        
        if job_name:
            base_sql = "SELECT TOP (?) * FROM job_execution_history WHERE job_name = ?"
            params = [limit, job_name]
        
        base_sql += " ORDER BY created_at DESC"
        
        try:
            with pyodbc.connect(self.connection_string) as conn:
                cursor = conn.cursor()
                cursor.execute(base_sql, params)
                
                # Get column names
                columns = [column[0] for column in cursor.description]
                results = cursor.fetchall()
                
                history = []
                for result in results:
                    record = dict(zip(columns, result))
                    record['parameters_used'] = json.loads(record['parameters_used'])
                    history.append(record)
                
                return history
                
        except pyodbc.Error as e:
            raise RuntimeError(f"Failed to get execution history: {e}")

    def set_environment_config(
        self,
        environment_name: str,
        config_key: str,
        config_value: Any,
        description: str = "",
        is_encrypted: bool = False
    ) -> bool:
        """Set environment-specific configuration in SQL Server."""
        # SQL Server MERGE equivalent using UPDATE/INSERT pattern
        merge_sql = """
        IF EXISTS (SELECT 1 FROM environment_configs WHERE environment_name = ? AND config_key = ?)
        BEGIN
            UPDATE environment_configs 
            SET config_value = ?, description = ?, is_encrypted = ?
            WHERE environment_name = ? AND config_key = ?
        END
        ELSE
        BEGIN
            INSERT INTO environment_configs (environment_name, config_key, config_value, description, is_encrypted)
            VALUES (?, ?, ?, ?, ?)
        END
        """
        
        try:
            with pyodbc.connect(self.connection_string) as conn:
                cursor = conn.cursor()
                cursor.execute(
                    merge_sql,
                    (
                        environment_name, config_key,  # FOR EXISTS check
                        json.dumps(config_value), description, is_encrypted,  # FOR UPDATE
                        environment_name, config_key,  # WHERE clause for UPDATE
                        environment_name, config_key, json.dumps(config_value), description, is_encrypted  # FOR INSERT
                    )
                )
                
                conn.commit()
                return True
                
        except pyodbc.Error as e:
            raise RuntimeError(f"Failed to set environment configuration: {e}")

    def get_environment_config(
        self,
        environment_name: str,
        config_key: Optional[str] = None
    ) -> Union[Any, Dict[str, Any]]:
        """Get environment-specific configuration from SQL Server."""
        if config_key:
            select_sql = """
            SELECT config_value FROM environment_configs
            WHERE environment_name = ? AND config_key = ?
            """
            params = (environment_name, config_key)
        else:
            select_sql = """
            SELECT config_key, config_value FROM environment_configs
            WHERE environment_name = ?
            """
            params = (environment_name,)
        
        try:
            with pyodbc.connect(self.connection_string) as conn:
                cursor = conn.cursor()
                cursor.execute(select_sql, params)
                
                if config_key:
                    result = cursor.fetchone()
                    if result:
                        return json.loads(result[0])
                    return None
                else:
                    results = cursor.fetchall()
                    return {key: json.loads(value) for key, value in results}
                
        except pyodbc.Error as e:
            raise RuntimeError(f"Failed to get environment configuration: {e}")


def initialize_demo_job_configs():
    """Initialize demonstration job configurations in SQL Server."""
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
    
    print("✅ Demo job configurations initialized successfully in SQL Server!")


if __name__ == "__main__":
    # Initialize demo configurations
    initialize_demo_job_configs()