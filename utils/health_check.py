#!/usr/bin/env python3
"""
Health check utilities for Prefect + Informatica Cloud integration.

This module provides comprehensive health validation for Python, Prefect,
IICS connectivity, and database connections.
"""

import os
import sys
import subprocess
import requests
import platform
from datetime import datetime
from typing import Dict, List, Any, Tuple
import importlib.util
import psycopg2
import pyodbc

from prefect import get_run_logger


class HealthChecker:
    """Comprehensive health checker for Prefect + IICS environment."""
    
    def __init__(self):
        """Initialize health checker with configuration."""
        self.results = {
            'timestamp': datetime.now().isoformat(),
            'platform': platform.system(),
            'python_version': sys.version,
            'checks': []
        }
    
    def add_check_result(self, component: str, status: str, message: str, details: Dict = None):
        """Add a check result to the health report."""
        self.results['checks'].append({
            'component': component,
            'status': status,  # 'PASS', 'FAIL', 'WARNING'
            'message': message,
            'details': details or {},
            'checked_at': datetime.now().isoformat()
        })
    
    def check_python_environment(self) -> bool:
        """Check Python version and core modules."""
        try:
            # Check Python version
            python_version = sys.version_info
            if python_version >= (3, 9):
                self.add_check_result(
                    'Python Version',
                    'PASS',
                    f'Python {python_version.major}.{python_version.minor}.{python_version.micro} is compatible',
                    {'version': f'{python_version.major}.{python_version.minor}.{python_version.micro}'}
                )
                return True
            else:
                self.add_check_result(
                    'Python Version',
                    'FAIL',
                    f'Python {python_version.major}.{python_version.minor}.{python_version.micro} is below required 3.9',
                    {'version': f'{python_version.major}.{python_version.minor}.{python_version.micro}', 'required': '3.9+'}
                )
                return False
                
        except Exception as e:
            self.add_check_result('Python Environment', 'FAIL', f'Python check failed: {e}')
            return False
    
    def check_prefect_installation(self) -> bool:
        """Check Prefect installation and configuration."""
        try:
            # Check Prefect import
            import prefect
            prefect_version = prefect.__version__
            
            # Check if version is 3.0+
            major_version = int(prefect_version.split('.')[0])
            if major_version >= 3:
                self.add_check_result(
                    'Prefect Installation',
                    'PASS',
                    f'Prefect {prefect_version} is installed and compatible',
                    {'version': prefect_version}
                )
            else:
                self.add_check_result(
                    'Prefect Installation',
                    'WARNING',
                    f'Prefect {prefect_version} may not be compatible with this demo (requires 3.0+)',
                    {'version': prefect_version, 'recommended': '3.0+'}
                )
            
            # Check Prefect configuration
            api_url = os.getenv('PREFECT_API_URL')
            if api_url:
                self.add_check_result(
                    'Prefect Configuration',
                    'PASS',
                    f'Prefect API URL configured: {api_url}',
                    {'api_url': api_url}
                )
            else:
                self.add_check_result(
                    'Prefect Configuration',
                    'WARNING',
                    'PREFECT_API_URL not set - using default configuration',
                    {'default_url': 'http://localhost:4200/api'}
                )
            
            return True
            
        except ImportError as e:
            self.add_check_result('Prefect Installation', 'FAIL', f'Prefect not installed: {e}')
            return False
        except Exception as e:
            self.add_check_result('Prefect Installation', 'FAIL', f'Prefect check failed: {e}')
            return False
    
    def check_required_packages(self) -> bool:
        """Check required Python packages."""
        required_packages = [
            ('requests', 'HTTP client for IICS API'),
            ('python-dotenv', 'Environment variable management'),
            ('psycopg2', 'PostgreSQL database connectivity'),
            ('pyodbc', 'ODBC database connectivity'),
            ('httpx', 'Async HTTP client for Prefect'),
            ('anyio', 'Async framework support')
        ]
        
        all_packages_ok = True
        
        for package_name, description in required_packages:
            try:
                if package_name == 'psycopg2':
                    # Try both psycopg2 and psycopg2-binary
                    try:
                        import psycopg2
                        version = psycopg2.__version__
                    except ImportError:
                        import psycopg2
                        version = 'binary'
                elif package_name == 'python-dotenv':
                    import dotenv
                    version = getattr(dotenv, '__version__', 'unknown')
                else:
                    module = importlib.import_module(package_name.replace('-', '_'))
                    version = getattr(module, '__version__', 'unknown')
                
                self.add_check_result(
                    f'Package: {package_name}',
                    'PASS',
                    f'{description} - version {version}',
                    {'package': package_name, 'version': version}
                )
                
            except ImportError:
                self.add_check_result(
                    f'Package: {package_name}',
                    'FAIL',
                    f'{description} - not installed',
                    {'package': package_name, 'install_command': f'pip install {package_name}'}
                )
                all_packages_ok = False
            except Exception as e:
                self.add_check_result(
                    f'Package: {package_name}',
                    'WARNING',
                    f'{description} - check failed: {e}',
                    {'package': package_name}
                )
        
        return all_packages_ok
    
    def check_iics_connectivity(self) -> bool:
        """Check IICS (Informatica Cloud) connectivity."""
        try:
            username = os.getenv('IICS_USERNAME')
            password = os.getenv('IICS_PASSWORD')
            pod_url = os.getenv('IICS_POD_URL', 'https://dm-us.informaticacloud.com')
            
            if not username or not password:
                self.add_check_result(
                    'IICS Credentials',
                    'FAIL',
                    'IICS credentials not found in environment variables',
                    {'required_vars': ['IICS_USERNAME', 'IICS_PASSWORD', 'IICS_POD_URL']}
                )
                return False
            
            self.add_check_result(
                'IICS Credentials',
                'PASS',
                'IICS credentials found in environment',
                {'username': username[:5] + '...', 'pod_url': pod_url}
            )
            
            # Test IICS connectivity
            login_url = f"{pod_url}/saas/public/core/v3/login"
            payload = {
                "username": username,
                "password": password
            }
            
            response = requests.post(login_url, json=payload, timeout=30)
            
            if response.status_code == 200:
                session_data = response.json()
                session_id = session_data.get('INFA-SESSION-ID')
                
                if session_id:
                    self.add_check_result(
                        'IICS Connectivity',
                        'PASS',
                        'Successfully connected to IICS and obtained session',
                        {'pod_url': pod_url, 'session_id': session_id[:20] + '...'}
                    )
                    return True
                else:
                    self.add_check_result(
                        'IICS Connectivity',
                        'FAIL',
                        'Connected to IICS but no session ID returned',
                        {'response_status': response.status_code}
                    )
                    return False
            else:
                self.add_check_result(
                    'IICS Connectivity',
                    'FAIL',
                    f'IICS authentication failed with status {response.status_code}',
                    {'status_code': response.status_code, 'response': response.text[:200]}
                )
                return False
                
        except requests.exceptions.RequestException as e:
            self.add_check_result(
                'IICS Connectivity',
                'FAIL',
                f'IICS connection failed: network error - {e}',
                {'error_type': 'network', 'pod_url': pod_url}
            )
            return False
        except Exception as e:
            self.add_check_result(
                'IICS Connectivity',
                'FAIL',
                f'IICS connectivity check failed: {e}',
                {'error_type': 'general'}
            )
            return False
    
    def check_database_connectivity(self) -> bool:
        """Check database connectivity for lineage tracking."""
        lineage_db_success = self._check_postgresql_connection()
        mssql_db_success = self._check_mssql_connection()
        
        # At least one database connection should work for demo
        return lineage_db_success or mssql_db_success
    
    def _check_postgresql_connection(self) -> bool:
        """Check PostgreSQL connection for lineage tracking."""
        try:
            connection_string = os.getenv('LINEAGE_DB_CONNECTION')
            
            if not connection_string:
                self.add_check_result(
                    'PostgreSQL Connection',
                    'WARNING',
                    'PostgreSQL connection string not configured (lineage tracking disabled)',
                    {'required_var': 'LINEAGE_DB_CONNECTION'}
                )
                return False
            
            # Test connection
            with psycopg2.connect(connection_string) as conn:
                with conn.cursor() as cursor:
                    cursor.execute('SELECT version()')
                    version = cursor.fetchone()[0]
                    
                    self.add_check_result(
                        'PostgreSQL Connection',
                        'PASS',
                        'Successfully connected to PostgreSQL',
                        {'version': version.split(',')[0]}
                    )
                    return True
                    
        except psycopg2.Error as e:
            self.add_check_result(
                'PostgreSQL Connection',
                'FAIL',
                f'PostgreSQL connection failed: {e}',
                {'error_type': 'database'}
            )
            return False
        except Exception as e:
            self.add_check_result(
                'PostgreSQL Connection',
                'FAIL',
                f'PostgreSQL check failed: {e}',
                {'error_type': 'general'}
            )
            return False
    
    def _check_mssql_connection(self) -> bool:
        """Check SQL Server connection via ODBC."""
        try:
            connection_string = os.getenv('MSSQL_DB_CONNECTION')
            
            if not connection_string:
                self.add_check_result(
                    'SQL Server Connection',
                    'WARNING',
                    'SQL Server connection string not configured',
                    {'required_var': 'MSSQL_DB_CONNECTION'}
                )
                return False
            
            # Test connection
            with pyodbc.connect(connection_string) as conn:
                with conn.cursor() as cursor:
                    cursor.execute('SELECT @@VERSION')
                    version = cursor.fetchone()[0]
                    
                    self.add_check_result(
                        'SQL Server Connection',
                        'PASS',
                        'Successfully connected to SQL Server',
                        {'version': version.split('\\n')[0] if '\\n' in version else version[:50]}
                    )
                    return True
                    
        except pyodbc.Error as e:
            self.add_check_result(
                'SQL Server Connection',
                'FAIL',
                f'SQL Server connection failed: {e}',
                {'error_type': 'database'}
            )
            return False
        except Exception as e:
            self.add_check_result(
                'SQL Server Connection',
                'FAIL',
                f'SQL Server check failed: {e}',
                {'error_type': 'general'}
            )
            return False
    
    def check_windows_odbc_drivers(self) -> bool:
        """Check ODBC drivers on Windows system."""
        if platform.system() != 'Windows':
            self.add_check_result(
                'ODBC Drivers',
                'PASS',
                f'ODBC driver check skipped on {platform.system()}',
                {'platform': platform.system()}
            )
            return True
        
        try:
            # List available ODBC drivers
            drivers = [driver for driver in pyodbc.drivers()]
            
            sql_server_drivers = [d for d in drivers if 'SQL Server' in d]
            
            if sql_server_drivers:
                self.add_check_result(
                    'ODBC Drivers',
                    'PASS',
                    f'SQL Server ODBC drivers found: {", ".join(sql_server_drivers)}',
                    {'available_drivers': sql_server_drivers}
                )
                return True
            else:
                self.add_check_result(
                    'ODBC Drivers',
                    'FAIL',
                    'No SQL Server ODBC drivers found',
                    {'all_drivers': drivers}
                )
                return False
                
        except Exception as e:
            self.add_check_result(
                'ODBC Drivers',
                'FAIL',
                f'ODBC driver check failed: {e}',
                {'error_type': 'general'}
            )
            return False
    
    def run_all_checks(self) -> Dict[str, Any]:
        """Run all health checks and return comprehensive report."""
        print("🔍 Starting comprehensive health check...")
        
        # Core environment checks
        python_ok = self.check_python_environment()
        prefect_ok = self.check_prefect_installation()
        packages_ok = self.check_required_packages()
        
        # Service connectivity checks
        iics_ok = self.check_iics_connectivity()
        db_ok = self.check_database_connectivity()
        odbc_ok = self.check_windows_odbc_drivers()
        
        # Overall status
        critical_checks = [python_ok, prefect_ok]
        important_checks = [packages_ok, iics_ok]
        optional_checks = [db_ok, odbc_ok]
        
        if all(critical_checks):
            if all(important_checks):
                overall_status = 'READY'
                status_message = 'All systems operational - ready for production use'
            else:
                overall_status = 'PARTIAL'
                status_message = 'Core systems operational - some features may be limited'
        else:
            overall_status = 'NOT_READY'
            status_message = 'Critical issues detected - requires attention'
        
        self.results.update({
            'overall_status': overall_status,
            'status_message': status_message,
            'summary': {
                'total_checks': len(self.results['checks']),
                'passed': len([c for c in self.results['checks'] if c['status'] == 'PASS']),
                'warnings': len([c for c in self.results['checks'] if c['status'] == 'WARNING']),
                'failed': len([c for c in self.results['checks'] if c['status'] == 'FAIL'])
            }
        })
        
        return self.results
    
    def print_report(self):
        """Print formatted health check report."""
        print(f"\n{'='*60}")
        print("PREFECT + INFORMATICA CLOUD HEALTH CHECK REPORT")
        print(f"{'='*60}")
        print(f"Timestamp: {self.results['timestamp']}")
        print(f"Platform: {self.results['platform']}")
        print(f"Python: {self.results['python_version'].split()[0]}")
        print(f"Overall Status: {self.results['overall_status']}")
        print(f"Status Message: {self.results['status_message']}")
        
        print(f"\n{'DETAILED RESULTS':-^60}")
        
        for check in self.results['checks']:
            status_symbol = {
                'PASS': '✅',
                'WARNING': '⚠️',
                'FAIL': '❌'
            }.get(check['status'], '❓')
            
            print(f"{status_symbol} {check['component']}: {check['message']}")
        
        print(f"\n{'SUMMARY':-^60}")
        summary = self.results['summary']
        print(f"Total Checks: {summary['total_checks']}")
        print(f"✅ Passed: {summary['passed']}")
        print(f"⚠️  Warnings: {summary['warnings']}")
        print(f"❌ Failed: {summary['failed']}")
        
        if self.results['overall_status'] == 'READY':
            print(f"\n🎉 System is ready for Prefect + IICS operations!")
        elif self.results['overall_status'] == 'PARTIAL':
            print(f"\n⚠️  System is partially ready - some features may be limited")
        else:
            print(f"\n❌ System requires attention before use")
        
        print(f"{'='*60}\n")


def run_health_check() -> Dict[str, Any]:
    """Run comprehensive health check and return results."""
    checker = HealthChecker()
    results = checker.run_all_checks()
    checker.print_report()
    return results


if __name__ == "__main__":
    # Load environment variables if .env file exists
    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        pass
    
    # Run health check
    results = run_health_check()
    
    # Exit with appropriate code
    if results['overall_status'] == 'NOT_READY':
        sys.exit(1)
    elif results['overall_status'] == 'PARTIAL':
        sys.exit(2)  # Warning exit code
    else:
        sys.exit(0)  # Success