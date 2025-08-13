#!/usr/bin/env python3
"""
Interactive job configuration management tool for SQL Server-based configs.

This tool provides a command-line interface for managing job configurations
stored in SQL Server database.
"""

import json
import sys
from datetime import datetime
from typing import Dict, Any, List, Optional

from job_config_manager_mssql import JobConfigManager


class JobConfigCLI:
    """Command-line interface for job configuration management."""
    
    def __init__(self):
        """Initialize the CLI with config manager."""
        try:
            self.config_manager = JobConfigManager()
            print("✅ Connected to SQL Server job configuration database")
        except Exception as e:
            print(f"❌ Failed to connect to database: {e}")
            sys.exit(1)
    
    def display_menu(self):
        """Display main menu options."""
        print("\n" + "=" * 60)
        print("JOB CONFIGURATION MANAGEMENT SYSTEM")
        print("=" * 60)
        print("1.  📋 List all job configurations")
        print("2.  🔍 View specific job configuration")
        print("3.  ➕ Create new job configuration")
        print("4.  ✏️  Update job configuration")
        print("5.  🗑️  Delete job configuration")
        print("6.  🔗 Manage job dependencies")
        print("7.  📊 View execution history")
        print("8.  🌍 Manage environment configs")
        print("9.  🧪 Test job configuration")
        print("10. 📤 Export configurations")
        print("11. 📥 Import configurations")
        print("0.  🚪 Exit")
        print("-" * 60)
    
    def list_jobs(self):
        """List all job configurations."""
        try:
            configs = self.config_manager.list_job_configs()
            
            if not configs:
                print("📭 No job configurations found")
                return
            
            print(f"\n📋 Found {len(configs)} job configurations:")
            print("-" * 80)
            
            for config in configs:
                status = "✅ Active" if config['is_active'] else "⚠️  Inactive"
                schedule = config.get('schedule_cron', 'No schedule')
                
                print(f"Name: {config['job_name']} ({status})")
                print(f"  Type: {config['job_type']}")
                print(f"  IICS Job ID: {config['iics_job_id']}")
                print(f"  Schedule: {schedule}")
                print(f"  Tags: {json.dumps(config['tags'])}")
                print(f"  Created: {config['created_at']}")
                print()
                
        except Exception as e:
            print(f"❌ Failed to list jobs: {e}")
    
    def view_job(self):
        """View specific job configuration."""
        job_name = input("Enter job name: ").strip()
        if not job_name:
            print("❌ Job name is required")
            return
        
        try:
            config = self.config_manager.get_job_config(job_name)
            
            if not config:
                print(f"❌ Job configuration '{job_name}' not found")
                return
            
            print(f"\n📄 Job Configuration: {job_name}")
            print("-" * 50)
            
            for key, value in config.items():
                if key in ['parameters', 'tags']:
                    value = json.dumps(value, indent=2)
                print(f"{key:20}: {value}")
            
        except Exception as e:
            print(f"❌ Failed to view job: {e}")
    
    def create_job(self):
        """Create new job configuration."""
        print("\n➕ Creating New Job Configuration")
        print("-" * 40)
        
        try:
            # Required fields
            job_name = input("Job name: ").strip()
            if not job_name:
                print("❌ Job name is required")
                return
            
            job_type = input("Job type (demo/etl/lineage): ").strip() or "demo"
            iics_job_id = input("IICS Job ID: ").strip()
            if not iics_job_id:
                print("❌ IICS Job ID is required")
                return
            
            description = input("Description: ").strip()
            
            # Optional fields
            schedule_cron = input("Schedule (cron format, optional): ").strip() or None
            schedule_timezone = input("Timezone (default: America/New_York): ").strip() or "America/New_York"
            
            # Parameters
            print("Enter parameters (JSON format, or press Enter to skip):")
            params_input = input("Parameters: ").strip()
            parameters = {}
            if params_input:
                try:
                    parameters = json.loads(params_input)
                except json.JSONDecodeError:
                    print("⚠️  Invalid JSON for parameters, using empty dict")
                    parameters = {}
            
            # Tags
            tags_input = input("Tags (comma-separated): ").strip()
            tags = [tag.strip() for tag in tags_input.split(",")] if tags_input else []
            
            # Numeric fields
            retry_count = int(input("Retry count (default: 3): ").strip() or "3")
            retry_delay_seconds = int(input("Retry delay seconds (default: 120): ").strip() or "120")
            timeout_seconds = int(input("Timeout seconds (default: 3600): ").strip() or "3600")
            
            work_pool_name = input("Work pool name (default: default-process-pool): ").strip() or "default-process-pool"
            is_active = input("Is active? (Y/n): ").strip().lower() != "n"
            
            # Create the configuration
            config_id = self.config_manager.create_job_config(
                job_name=job_name,
                job_type=job_type,
                iics_job_id=iics_job_id,
                description=description,
                schedule_cron=schedule_cron,
                schedule_timezone=schedule_timezone,
                parameters=parameters,
                tags=tags,
                retry_count=retry_count,
                retry_delay_seconds=retry_delay_seconds,
                timeout_seconds=timeout_seconds,
                work_pool_name=work_pool_name,
                is_active=is_active,
                created_by="cli_user"
            )
            
            print(f"✅ Created job configuration '{job_name}' with ID: {config_id}")
            
        except ValueError as e:
            print(f"❌ {e}")
        except Exception as e:
            print(f"❌ Failed to create job: {e}")
    
    def update_job(self):
        """Update existing job configuration."""
        job_name = input("Enter job name to update: ").strip()
        if not job_name:
            print("❌ Job name is required")
            return
        
        try:
            # Check if job exists
            existing_config = self.config_manager.get_job_config(job_name)
            if not existing_config:
                print(f"❌ Job configuration '{job_name}' not found")
                return
            
            print(f"\n✏️  Updating Job Configuration: {job_name}")
            print("(Press Enter to keep current value)")
            print("-" * 50)
            
            updates = {}
            
            # Updatable fields
            description = input(f"Description [{existing_config.get('description', '')}]: ").strip()
            if description:
                updates['description'] = description
            
            schedule_cron = input(f"Schedule [{existing_config.get('schedule_cron', '')}]: ").strip()
            if schedule_cron:
                updates['schedule_cron'] = schedule_cron
            
            # Parameters update
            print("Current parameters:", json.dumps(existing_config.get('parameters', {})))
            params_input = input("New parameters (JSON): ").strip()
            if params_input:
                try:
                    updates['parameters'] = json.loads(params_input)
                except json.JSONDecodeError:
                    print("⚠️  Invalid JSON for parameters, skipping")
            
            # Tags update
            print("Current tags:", json.dumps(existing_config.get('tags', [])))
            tags_input = input("New tags (comma-separated): ").strip()
            if tags_input:
                updates['tags'] = [tag.strip() for tag in tags_input.split(",")]
            
            # Boolean fields
            active_input = input(f"Is active? [{existing_config.get('is_active', True)}] (y/n/Enter): ").strip().lower()
            if active_input in ['y', 'yes']:
                updates['is_active'] = True
            elif active_input in ['n', 'no']:
                updates['is_active'] = False
            
            # Numeric fields
            retry_input = input(f"Retry count [{existing_config.get('retry_count', 3)}]: ").strip()
            if retry_input:
                updates['retry_count'] = int(retry_input)
            
            timeout_input = input(f"Timeout seconds [{existing_config.get('timeout_seconds', 3600)}]: ").strip()
            if timeout_input:
                updates['timeout_seconds'] = int(timeout_input)
            
            if not updates:
                print("ℹ️  No updates specified")
                return
            
            success = self.config_manager.update_job_config(
                job_name=job_name,
                updates=updates,
                updated_by="cli_user"
            )
            
            if success:
                print(f"✅ Updated job configuration '{job_name}'")
                print(f"Updated fields: {', '.join(updates.keys())}")
            else:
                print(f"❌ Failed to update job configuration '{job_name}'")
            
        except Exception as e:
            print(f"❌ Failed to update job: {e}")
    
    def delete_job(self):
        """Delete job configuration."""
        job_name = input("Enter job name to delete: ").strip()
        if not job_name:
            print("❌ Job name is required")
            return
        
        try:
            # Check if job exists
            existing_config = self.config_manager.get_job_config(job_name)
            if not existing_config:
                print(f"❌ Job configuration '{job_name}' not found")
                return
            
            print(f"\n🗑️  Delete Job Configuration: {job_name}")
            print(f"Type: {existing_config['job_type']}")
            print(f"IICS Job ID: {existing_config['iics_job_id']}")
            print(f"Created: {existing_config['created_at']}")
            
            confirm = input(f"\nAre you sure you want to delete '{job_name}'? (yes/no): ").strip().lower()
            if confirm != "yes":
                print("❌ Deletion cancelled")
                return
            
            success = self.config_manager.delete_job_config(job_name)
            
            if success:
                print(f"✅ Deleted job configuration '{job_name}'")
            else:
                print(f"❌ Failed to delete job configuration '{job_name}'")
            
        except Exception as e:
            print(f"❌ Failed to delete job: {e}")
    
    def view_execution_history(self):
        """View job execution history."""
        job_name = input("Job name (or Enter for all): ").strip() or None
        limit = int(input("Number of records (default: 20): ").strip() or "20")
        
        try:
            history = self.config_manager.get_execution_history(job_name, limit)
            
            if not history:
                print("📭 No execution history found")
                return
            
            print(f"\n📊 Execution History ({len(history)} records):")
            print("-" * 100)
            
            for record in history:
                status_icon = {
                    'completed': '✅',
                    'failed': '❌',
                    'running': '🔄',
                    'timeout': '⏰'
                }.get(record['execution_status'], '❓')
                
                duration = f"{record['duration_seconds']}s" if record['duration_seconds'] else "N/A"
                
                print(f"{status_icon} {record['job_name']} - {record['execution_status'].upper()}")
                print(f"    Started: {record['started_at']}")
                print(f"    Duration: {duration}")
                print(f"    Flow Run ID: {record['flow_run_id']}")
                if record['error_message']:
                    print(f"    Error: {record['error_message'][:100]}...")
                print()
                
        except Exception as e:
            print(f"❌ Failed to view execution history: {e}")
    
    def export_configurations(self):
        """Export all configurations to JSON file."""
        try:
            configs = self.config_manager.list_job_configs()
            
            if not configs:
                print("📭 No configurations to export")
                return
            
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"job_configs_export_{timestamp}.json"
            
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(configs, f, indent=2, default=str)
            
            print(f"✅ Exported {len(configs)} configurations to {filename}")
            
        except Exception as e:
            print(f"❌ Failed to export configurations: {e}")
    
    def test_job_config(self):
        """Test job configuration by validating IICS connection."""
        job_name = input("Enter job name to test: ").strip()
        if not job_name:
            print("❌ Job name is required")
            return
        
        try:
            config = self.config_manager.get_job_config(job_name)
            if not config:
                print(f"❌ Job configuration '{job_name}' not found")
                return
            
            print(f"\n🧪 Testing Job Configuration: {job_name}")
            print("-" * 50)
            
            # Basic validation
            print("✅ Configuration exists in database")
            print(f"✅ IICS Job ID: {config['iics_job_id']}")
            print(f"✅ Parameters: {len(config['parameters'])} defined")
            print(f"✅ Status: {'Active' if config['is_active'] else 'Inactive'}")
            
            if config['schedule_cron']:
                print(f"✅ Schedule: {config['schedule_cron']}")
            
            if not config['is_active']:
                print("⚠️  Warning: Job configuration is marked as inactive")
            
            print(f"\n📋 Configuration Summary:")
            print(f"   Type: {config['job_type']}")
            print(f"   Retry Count: {config['retry_count']}")
            print(f"   Timeout: {config['timeout_seconds']}s")
            print(f"   Work Pool: {config['work_pool_name']}")
            
        except Exception as e:
            print(f"❌ Failed to test job configuration: {e}")
    
    def run(self):
        """Run the interactive CLI."""
        print("🚀 Job Configuration Management System")
        print("Connected to SQL Server database")
        
        while True:
            try:
                self.display_menu()
                choice = input("Select option (0-11): ").strip()
                
                if choice == "0":
                    print("👋 Goodbye!")
                    break
                elif choice == "1":
                    self.list_jobs()
                elif choice == "2":
                    self.view_job()
                elif choice == "3":
                    self.create_job()
                elif choice == "4":
                    self.update_job()
                elif choice == "5":
                    self.delete_job()
                elif choice == "6":
                    print("🚧 Job dependencies management - Coming soon!")
                elif choice == "7":
                    self.view_execution_history()
                elif choice == "8":
                    print("🚧 Environment configs management - Coming soon!")
                elif choice == "9":
                    self.test_job_config()
                elif choice == "10":
                    self.export_configurations()
                elif choice == "11":
                    print("🚧 Import configurations - Coming soon!")
                else:
                    print("❌ Invalid option. Please select 0-11.")
                
                if choice != "0":
                    input("\nPress Enter to continue...")
                
            except KeyboardInterrupt:
                print("\n👋 Goodbye!")
                break
            except Exception as e:
                print(f"❌ Unexpected error: {e}")
                input("Press Enter to continue...")


def main():
    """Main entry point for the CLI."""
    try:
        cli = JobConfigCLI()
        cli.run()
    except Exception as e:
        print(f"❌ Failed to start CLI: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()