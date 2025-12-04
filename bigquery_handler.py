import os
import json
from google.cloud import bigquery
from google.oauth2 import service_account
from typing import List, Dict, Any, Optional
import pandas as pd
from dotenv import load_dotenv


class BigQueryManager:
    """
    Class to handle Google BigQuery operations
    """
    
    def __init__(self, credentials_file: str = None, project_id: str = None, location: str = 'EU'):
        """
        Initialize BigQuery client
        
        :param credentials_file: Path to JSON credentials file (optional)
        :param project_id: Google Cloud project ID (optional)
        :param location: BigQuery location (default: 'EU')
        """
        self.credentials_file = credentials_file or os.getenv('GOOGLE_CLOUD_CREDENTIALS_FILE', 'bigquery-credentials.json')
        self.project_id = project_id or os.getenv('GOOGLE_CLOUD_PROJECT_ID', 'your-project-id')
        self.location = location
        
        try:
            if os.path.exists(self.credentials_file):
                # Use file credentials
                credentials = service_account.Credentials.from_service_account_file(
                    self.credentials_file,
                    scopes=['https://www.googleapis.com/auth/cloud-platform']
                )
                self.client = bigquery.Client(credentials=credentials, project=self.project_id, location=self.location)
            else:
                # Use default credentials (for environments like Google Cloud Functions)
                self.client = bigquery.Client(project=self.project_id, location=self.location)
            
            print(f"BigQuery client initialized for project: {self.project_id} in location: {self.location}")
            
        except Exception as e:
            print(f"Error initializing BigQuery: {e}")
            raise
    
    def get_highest_id(self, table_name: str) -> Optional[int]:
        """
        Gets the highest ID from a specific table
        
        :param table_name: Table name
        :return: The highest ID or None if table is empty
        """
        try:
            query = f"""
            SELECT MAX(id) as max_id
            FROM `{self.project_id}.{table_name}`
            """
            
            # CRITICAL FIX: Add location parameter to query job
            job_config = bigquery.QueryJobConfig()
            query_job = self.client.query(query, job_config=job_config, location=self.location)
            results = query_job.result()
            
            for row in results:
                return row.max_id if row.max_id is not None else None
                
            return None
            
        except Exception as e:
            print(f"Error getting highest ID from {table_name}: {e}")
            return None
    
    def insert_data(self, data: List[Dict[str, Any]], table_name: str) -> bool:
        """
        Inserts data into a BigQuery table
        
        :param data: List of dictionaries with data to insert
        :param table_name: Destination table name
        :return: True if insertion was successful, False otherwise
        """
        if not data:
            print("No data to insert")
            return False
        
        try:
            # Convert to DataFrame for easier insertion
            df = pd.DataFrame(data)
            
            # Configure destination table
            table_id = f"{self.project_id}.{table_name}"
            
            # FIXED: LoadJobConfig doesn't accept location parameter directly
            job_config = bigquery.LoadJobConfig(
                write_disposition="WRITE_APPEND",  # Add data without overwriting
                create_disposition="CREATE_IF_NEEDED"  # Create table if it doesn't exist
            )
            
            # Execute insertion
            job = self.client.load_table_from_dataframe(
                df, table_id, job_config=job_config
            )
            
            # Wait for job to complete
            job.result()
            
            print(f"Inserted {len(data)} records into table {table_name}")
            return True
            
        except Exception as e:
            print(f"Error inserting data into {table_name}: {e}")
            return False
    
    def query_data(self, query: str) -> List[Dict[str, Any]]:
        """
        Executes a SQL query in BigQuery
        
        :param query: SQL query to execute
        :return: List of dictionaries with results
        """
        try:
            # CRITICAL FIX: Add location parameter to query job
            job_config = bigquery.QueryJobConfig()
            query_job = self.client.query(query, job_config=job_config, location=self.location)
            results = query_job.result()
            
            # Convert results to list of dictionaries
            data = []
            for row in results:
                data.append(dict(row))
            
            return data
            
        except Exception as e:
            print(f"Error executing query: {e}")
            return []
    
    def table_exists(self, table_name: str) -> bool:
        """
        Checks if a table exists in BigQuery
        
        :param table_name: Table name
        :return: True if table exists, False otherwise
        """
        try:
            table_id = f"{self.project_id}.{table_name}"
            # FIXED: get_table doesn't accept location parameter
            table = self.client.get_table(table_id)
            return table is not None
            
        except Exception as e:
            print(f"Error checking existence of table {table_name}: {e}")
            return False
    
    def get_table_schema(self, table_name: str) -> List[Dict[str, Any]]:
        """
        Gets table schema
        
        :param table_name: Table name
        :return: List of dictionaries with schema information
        """
        try:
            table_id = f"{self.project_id}.{table_name}"
            # FIXED: get_table doesn't accept location parameter
            table = self.client.get_table(table_id)
            
            schema = []
            for field in table.schema:
                schema.append({
                    'name': field.name,
                    'field_type': field.field_type,
                    'mode': field.mode,
                    'description': field.description
                })
            
            return schema
            
        except Exception as e:
            print(f"Error getting schema from {table_name}: {e}")
            return []
    
    def create_table_from_schema(self, table_name: str, schema: List[Dict[str, Any]]) -> bool:
        """
        Creates a table with a specific schema
        
        :param table_name: Table name
        :param schema: List of dictionaries with schema definition
        :return: True if creation was successful, False otherwise
        """
        try:
            table_id = f"{self.project_id}.{table_name}"
            
            # Create SchemaField objects
            schema_fields = []
            for field in schema:
                schema_fields.append(
                    bigquery.SchemaField(
                        name=field['name'],
                        field_type=field['field_type'],
                        mode=field.get('mode', 'NULLABLE'),
                        description=field.get('description', '')
                    )
                )
            
            # Create table with location specified
            table = bigquery.Table(table_id, schema=schema_fields)
            # FIXED: create_table doesn't accept location parameter directly
            table = self.client.create_table(table)
            
            print(f"Table {table_name} created successfully in location {self.location}")
            return True
            
        except Exception as e:
            print(f"Error creating table {table_name}: {e}")
            return False
    
    def delete_table(self, table_name: str) -> bool:
        """
        Deletes a table from BigQuery
        
        :param table_name: Table name
        :return: True if deletion was successful, False otherwise
        """
        try:
            table_id = f"{self.project_id}.{table_name}"
            # FIXED: delete_table doesn't accept location parameter
            self.client.delete_table(table_id)
            
            print(f"Table {table_name} deleted successfully")
            return True
            
        except Exception as e:
            print(f"Error deleting table {table_name}: {e}")
            return False

    def create_dataset_if_not_exists(self, dataset_id: str) -> bool:
        """
        Creates a dataset if it doesn't exist
        
        :param dataset_id: Dataset ID to create
        :return: True if dataset exists or was created successfully, False otherwise
        """
        try:
            dataset_ref = self.client.dataset(dataset_id)
            
            try:
                # Try to get the dataset
                dataset = self.client.get_dataset(dataset_ref, location=self.location)
                print(f"Dataset {dataset_id} already exists in location {self.location}")
                return True
            except Exception as get_error:
                # Dataset doesn't exist, create it
                try:
                    dataset = bigquery.Dataset(dataset_ref)
                    dataset.location = self.location
                    dataset = self.client.create_dataset(dataset, timeout=30)
                    print(f"Created dataset {dataset_id} in location {self.location}")
                    return True
                except Exception as create_error:
                    # Check if it's a "Already Exists" error (409)
                    if "Already Exists" in str(create_error) or "409" in str(create_error):
                        print(f"Dataset {dataset_id} already exists (detected during creation)")
                        return True
                    else:
                        print(f"Error creating dataset {dataset_id}: {create_error}")
                        return False
                
        except Exception as e:
            print(f"Error accessing dataset {dataset_id}: {e}")
            return False

if __name__ == "__main__":
    load_dotenv('config.env')
    # Usage example for testing
    bq_manager = BigQueryManager()
    
    # Create dataset if it doesn't exist
    bq_manager.create_dataset_if_not_exists("flight_routes")
    
    # Test connection by getting highest ID from SearchsApify
    highest_id = bq_manager.get_highest_id("flight_routes.SearchsApify")
    print(f"Highest ID in SearchsApify: {highest_id}")
    
    # Test data insertion
    test_data = [
        {
            "Product_ID": "TEST-001",
            "Date": "2025-01-01 12:00:00",
            "Execution_ID": "test123456789",
            "id": 99999
        }
    ]
    
    # Comment the following line to avoid inserting test data
    # bq_manager.insert_data(test_data, "flight_routes.SearchsApify")
    
    print("BigQueryManager test completed")
