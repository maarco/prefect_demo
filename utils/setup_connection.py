#!/usr/bin/env python3
"""
Connection setup utilities for Prefect + Informatica Cloud integration.

This module provides utilities for configuring and testing IICS connections
within the Prefect environment, replacing Airflow's connection management.
"""

import os
import json
import getpass
from typing import Dict, Any, Optional
from datetime import datetime
import requests

from prefect import get_run_logger


class PrefectConnectionManager:
    """Manages connections for Prefect flows, similar to Airflow connections."""
    
    def __init__(self, storage_file: Optional[str] = None):
        """Initialize connection manager with local storage."""
        self.storage_file = storage_file or os.path.expanduser("~/.prefect_connections.json")
        self.connections = self._load_connections()
    
    def _load_connections(self) -> Dict[str, Dict[str, Any]]:
        """Load connections from local storage file."""
        if os.path.exists(self.storage_file):
            try:
                with open(self.storage_file, 'r') as f:
                    return json.load(f)
            except Exception as e:
                print(f"Warning: Could not load connections file: {e}")
                return {}
        return {}
    
    def _save_connections(self):
        """Save connections to local storage file."""
        try:
            # Create directory if it doesn't exist
            os.makedirs(os.path.dirname(self.storage_file), exist_ok=True)
            
            with open(self.storage_file, 'w') as f:
                json.dump(self.connections, f, indent=2)
                
        except Exception as e:
            print(f"Error saving connections: {e}")
            raise
    
    def add_connection(
        self,
        connection_id: str,
        connection_type: str,
        host: str,
        login: str,
        password: str,
        schema: Optional[str] = None,
        port: Optional[int] = None,
        extra: Optional[Dict[str, Any]] = None
    ):
        """Add a new connection configuration.
        
        Args:
            connection_id: Unique identifier for the connection.
            connection_type: Type of connection (e.g., 'informatica_cloud').
            host: Connection host/URL.
            login: Username/login credential.
            password: Password credential.
            schema: Optional schema/database name.
            port: Optional port number.
            extra: Optional additional connection parameters.
        """
        self.connections[connection_id] = {
            'connection_type': connection_type,
            'host': host,
            'login': login,
            'password': password,
            'schema': schema,
            'port': port,
            'extra': extra or {},
            'created_at': datetime.now().isoformat(),
            'updated_at': datetime.now().isoformat()
        }
        
        self._save_connections()
        print(f"✅ Connection '{connection_id}' added successfully")
    
    def get_connection(self, connection_id: str) -> Dict[str, Any]:
        """Retrieve a connection by ID.
        
        Args:
            connection_id: Connection identifier.
            
        Returns:
            Dict containing connection details.
            
        Raises:
            KeyError: If connection not found.
        """
        if connection_id not in self.connections:
            raise KeyError(f"Connection '{connection_id}' not found")
        
        return self.connections[connection_id]
    
    def list_connections(self) -> Dict[str, Dict[str, Any]]:
        """List all configured connections."""
        return {
            conn_id: {
                'connection_type': conn['connection_type'],
                'host': conn['host'],
                'login': conn['login'],
                'schema': conn.get('schema'),
                'port': conn.get('port'),
                'created_at': conn['created_at']
            }
            for conn_id, conn in self.connections.items()
        }
    
    def delete_connection(self, connection_id: str):
        """Delete a connection by ID."""
        if connection_id in self.connections:
            del self.connections[connection_id]
            self._save_connections()
            print(f"✅ Connection '{connection_id}' deleted successfully")
        else:
            print(f"⚠️  Connection '{connection_id}' not found")
    
    def test_connection(self, connection_id: str) -> bool:
        """Test a connection to verify it works.
        
        Args:
            connection_id: Connection identifier to test.
            
        Returns:
            bool: True if connection test succeeds.
        """
        try:
            connection = self.get_connection(connection_id)
            
            if connection['connection_type'] == 'informatica_cloud':
                return self._test_iics_connection(connection)
            else:
                print(f"⚠️  Connection type '{connection['connection_type']}' not supported for testing")
                return False
                
        except Exception as e:
            print(f"❌ Connection test failed: {e}")
            return False
    
    def _test_iics_connection(self, connection: Dict[str, Any]) -> bool:
        """Test IICS connection by attempting authentication."""
        try:
            login_url = f"{connection['host']}/saas/public/core/v3/login"
            
            payload = {
                "username": connection['login'],
                "password": connection['password']
            }
            
            response = requests.post(login_url, json=payload, timeout=30)
            response.raise_for_status()
            
            session_data = response.json()
            session_id = session_data.get('INFA-SESSION-ID')
            
            if session_id:
                print(f"✅ IICS connection test successful")
                print(f"   Session ID: {session_id[:20]}...")
                print(f"   Base URL: {session_data.get('base_url', connection['host'])}")
                return True
            else:
                print(f"❌ IICS connection test failed: No session ID returned")
                return False
                
        except requests.exceptions.RequestException as e:
            print(f"❌ IICS connection test failed: Network error - {e}")
            return False
        except Exception as e:
            print(f"❌ IICS connection test failed: {e}")
            return False


def setup_informatica_connection(interactive: bool = True) -> bool:
    """Set up Informatica Cloud connection interactively or from environment.
    
    Args:
        interactive: If True, prompt user for credentials. If False, use environment variables.
        
    Returns:
        bool: True if connection setup succeeded.
    """
    print("🔧 Setting up Informatica Cloud connection...")
    
    connection_manager = PrefectConnectionManager()
    
    if interactive:
        print("\nPlease provide your Informatica Cloud credentials:")
        
        # Get credentials from user input
        pod_url = input("IICS Pod URL (default: https://dm-us.informaticacloud.com): ").strip()
        if not pod_url:
            pod_url = "https://dm-us.informaticacloud.com"
        
        username = input("Username: ").strip()
        if not username:
            print("❌ Username is required")
            return False
        
        password = getpass.getpass("Password: ")
        if not password:
            print("❌ Password is required")
            return False
            
    else:
        # Get credentials from environment variables
        pod_url = os.getenv('IICS_POD_URL', 'https://dm-us.informaticacloud.com')
        username = os.getenv('IICS_USERNAME')
        password = os.getenv('IICS_PASSWORD')
        
        if not username or not password:
            print("❌ IICS credentials not found in environment variables")
            print("   Required: IICS_USERNAME, IICS_PASSWORD")
            print("   Optional: IICS_POD_URL (defaults to dm-us.informaticacloud.com)")
            return False
        
        print(f"Using credentials from environment variables")
        print(f"Pod URL: {pod_url}")
        print(f"Username: {username}")
    
    # Add connection
    try:
        connection_manager.add_connection(
            connection_id='informatica_cloud',
            connection_type='informatica_cloud',
            host=pod_url,
            login=username,
            password=password,
            extra={
                'description': 'Informatica Intelligent Cloud Services connection',
                'setup_date': datetime.now().isoformat()
            }
        )
        
        # Test the connection
        print("\n🧪 Testing connection...")
        if connection_manager.test_connection('informatica_cloud'):
            print("✅ Informatica Cloud connection setup completed successfully!")
            return True
        else:
            print("❌ Connection test failed - please check your credentials")
            return False
            
    except Exception as e:
        print(f"❌ Failed to setup connection: {e}")
        return False


def setup_database_connections(interactive: bool = True) -> bool:
    """Set up database connections for lineage tracking.
    
    Args:
        interactive: If True, prompt user for credentials. If False, use environment variables.
        
    Returns:
        bool: True if at least one database connection was set up successfully.
    """
    print("🔧 Setting up database connections for lineage tracking...")
    
    connection_manager = PrefectConnectionManager()
    success_count = 0
    
    # PostgreSQL setup
    if interactive:
        setup_postgres = input("Set up PostgreSQL connection for lineage tracking? (y/N): ").strip().lower()
        if setup_postgres in ['y', 'yes']:
            try:
                print("\nPostgreSQL connection details:")
                pg_host = input("Host (default: localhost): ").strip() or "localhost"
                pg_port = input("Port (default: 5432): ").strip() or "5432"
                pg_database = input("Database name: ").strip()
                pg_username = input("Username: ").strip()
                pg_password = getpass.getpass("Password: ")
                
                if pg_database and pg_username and pg_password:
                    connection_manager.add_connection(
                        connection_id='lineage_db',
                        connection_type='postgres',
                        host=pg_host,
                        login=pg_username,
                        password=pg_password,
                        schema=pg_database,
                        port=int(pg_port),
                        extra={'description': 'PostgreSQL database for lineage tracking'}
                    )
                    print("✅ PostgreSQL connection added")
                    success_count += 1
                    
            except Exception as e:
                print(f"❌ Failed to setup PostgreSQL connection: {e}")
    else:
        # Try to setup from environment variables
        lineage_conn = os.getenv('LINEAGE_DB_CONNECTION')
        if lineage_conn:
            print("✅ Using PostgreSQL connection from LINEAGE_DB_CONNECTION environment variable")
            success_count += 1
        else:
            print("⚠️  PostgreSQL connection not configured (set LINEAGE_DB_CONNECTION)")
    
    # SQL Server setup
    if interactive:
        setup_mssql = input("Set up SQL Server connection? (y/N): ").strip().lower()
        if setup_mssql in ['y', 'yes']:
            try:
                print("\nSQL Server connection details:")
                mssql_server = input("Server name: ").strip()
                mssql_database = input("Database name: ").strip()
                mssql_username = input("Username: ").strip()
                mssql_password = getpass.getpass("Password: ")
                
                if mssql_server and mssql_database and mssql_username and mssql_password:
                    connection_manager.add_connection(
                        connection_id='mssql_db',
                        connection_type='mssql',
                        host=mssql_server,
                        login=mssql_username,
                        password=mssql_password,
                        schema=mssql_database,
                        extra={'description': 'SQL Server database connection'}
                    )
                    print("✅ SQL Server connection added")
                    success_count += 1
                    
            except Exception as e:
                print(f"❌ Failed to setup SQL Server connection: {e}")
    else:
        # Try to setup from environment variables
        mssql_conn = os.getenv('MSSQL_DB_CONNECTION')
        if mssql_conn:
            print("✅ Using SQL Server connection from MSSQL_DB_CONNECTION environment variable")
            success_count += 1
        else:
            print("⚠️  SQL Server connection not configured (set MSSQL_DB_CONNECTION)")
    
    if success_count > 0:
        print(f"✅ Database connection setup completed ({success_count} connections configured)")
        return True
    else:
        print("⚠️  No database connections configured - lineage tracking will be limited")
        return False


def list_all_connections():
    """List all configured connections."""
    connection_manager = PrefectConnectionManager()
    connections = connection_manager.list_connections()
    
    if not connections:
        print("No connections configured")
        return
    
    print("📋 Configured Connections:")
    print("-" * 60)
    
    for conn_id, conn in connections.items():
        print(f"ID: {conn_id}")
        print(f"  Type: {conn['connection_type']}")
        print(f"  Host: {conn['host']}")
        print(f"  Login: {conn['login']}")
        if conn.get('schema'):
            print(f"  Schema: {conn['schema']}")
        if conn.get('port'):
            print(f"  Port: {conn['port']}")
        print(f"  Created: {conn['created_at']}")
        print()


def main():
    """Main setup function for interactive connection configuration."""
    print("🚀 Prefect + Informatica Cloud Connection Setup")
    print("=" * 50)
    
    # Setup Informatica Cloud connection
    iics_success = setup_informatica_connection(interactive=True)
    
    print()
    
    # Setup database connections
    db_success = setup_database_connections(interactive=True)
    
    print()
    print("📋 Final connection summary:")
    list_all_connections()
    
    if iics_success:
        print("✅ Setup completed! You can now run Prefect flows with Informatica Cloud integration.")
    else:
        print("⚠️  Setup completed with warnings. Some features may not work without proper IICS connection.")


if __name__ == "__main__":
    main()