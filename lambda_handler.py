import random
import string
from datetime import datetime
import json
import os
from spreadsheet import SpreadsheetConnector
from rapidapi import RapidAPIClient, load_searchsapify_schema
from bigquery_handler import BigQueryManager
import concurrent.futures
from dotenv import load_dotenv

# Load environment variables first
load_dotenv('config.env')


def load_execution_runs_schema():
    """
    Load the Execution_runs table schema from JSON file.
    
    :return: List of field definitions for Execution_runs table
    """
    schema_file = os.path.join("schemas", "execution_runs_schema.json")
    
    if not os.path.exists(schema_file):
        raise FileNotFoundError(f"Schema file not found: {schema_file}")
    
    try:
        with open(schema_file, 'r', encoding='utf-8') as f:
            schema_data = json.load(f)
        
        return schema_data.get('fields', [])
        
    except json.JSONDecodeError as e:
        raise json.JSONDecodeError(f"Invalid JSON in schema file {schema_file}: {e}")


# Configuration from environment variables
CREDENTIALS_FILE = os.getenv('GOOGLE_SHEETS_CREDENTIALS_FILE')
SPREADSHEET_ID = os.getenv('GOOGLE_SHEETS_SPREADSHEET_ID')
SHEET_NAME = os.getenv('GOOGLE_SHEETS_SHEET_NAME')
RAPIDAPI_KEY = os.getenv('RAPIDAPI_KEY')
API_HOST = os.getenv('RAPIDAPI_HOST')
MAX_WORKERS = int(os.getenv('MAX_WORKERS', '1'))

def generate_random_id(length=16):
    """
    Function to generate a random ID of 16 characters
    """
    return "".join(random.choices(string.ascii_letters + string.digits, k=length))

def lambda_handler(event, context):
    """
    Main Lambda handler function to process flight routes
    """
    # Initialize connectors
    sheets_connector = SpreadsheetConnector(
        CREDENTIALS_FILE, SPREADSHEET_ID, SHEET_NAME
    )
    bigquery_manager = BigQueryManager(project_id="data-pipeline-flight-routes", location="EU")
    
    # Create dataset if it doesn't exist
    if not bigquery_manager.create_dataset_if_not_exists("flight_routes"):
        print("ERROR: Failed to create or access BigQuery dataset. Stopping execution.")
        return

    # Create tables if they don't exist
    if not bigquery_manager.table_exists("flight_routes.SearchsApify"):
        print("Creating SearchsApify table...")
        # Load SearchsApify table schema from external JSON file
        searchsapify_schema = load_searchsapify_schema()
        bigquery_manager.create_table_from_schema("flight_routes.SearchsApify", searchsapify_schema)
    
    if not bigquery_manager.table_exists("flight_routes.Execution_runs"):
        print("Creating Execution_runs table...")
        # Load Execution_runs table schema from external JSON file
        execution_runs_schema = load_execution_runs_schema()
        bigquery_manager.create_table_from_schema("flight_routes.Execution_runs", execution_runs_schema)

    # Get the highest ID from each table
    try:
        highest_id_searchs_apify = bigquery_manager.get_highest_id("flight_routes.SearchsApify")
        highest_id_execution_runs = bigquery_manager.get_highest_id("flight_routes.Execution_runs")
        
        if highest_id_searchs_apify is None:
            highest_id_searchs_apify = 0
        if highest_id_execution_runs is None:
            highest_id_execution_runs = 0
            
        print(f"BigQuery setup successful. Starting ID: SearchsApify={highest_id_searchs_apify}, Execution_runs={highest_id_execution_runs}")
        
    except Exception as e:
        print(f"ERROR: Failed to get highest IDs from BigQuery: {e}")
        print("Stopping execution to prevent unnecessary API calls.")
        return

    # Load all routes from Google Sheets
    routes = sheets_connector.get_all_routes()
    if not routes:
        print("No data to process in Google Sheets.")
        return

    # RapidAPIClient only needs current_id if used internally
    rapidapi_client = RapidAPIClient(api_key=RAPIDAPI_KEY, api_host=API_HOST)

    # Temporary structures to save results from ALL routes
    execution_runs_data = []  # Here we will store all summary_data
    search_results_dict = {}  # Key: execution_id, Value: list of search_results

    def process_route(route):
        """
        Process a route and return the necessary data (without inserting yet).
        """
        # Generate execution_id and date
        execution_id = generate_random_id()
        current_date = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # Dictionary with execution data (summary_data)
        summary_data = {
            "Product_ID": route["Product_ID"],
            "Date": current_date,
            "Execution_ID": execution_id,
        }

        try:
            # Search results with RapidAPI
            search_results = rapidapi_client.search_flights(route)
            # Add execution_id to each result
            for result in search_results:
                result["execution_id"] = execution_id

            # Return everything together
            return summary_data, search_results

        except Exception as e:
            print(f"Error processing route {route['Product_ID']}: {e}")
            # Return empty if it fails, to not interrupt the entire process
            return None, []

    # Process routes (in parallel)
    processed_results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_route = {executor.submit(process_route, r): r for r in routes}
        for future in concurrent.futures.as_completed(future_to_route):
            summary_data, search_results = future.result()
            if summary_data:
                processed_results.append((summary_data, search_results))

    # ----------------------
    # SORT AND ASSIGN IDs
    # ----------------------

    # 1) Sort execution_runs_data by date (most recent to oldest)
    for summary_data, search_results in processed_results:
        execution_runs_data.append(summary_data)
        # Keep saving search_results in a dict with key = execution_id
        execution_id = summary_data["Execution_ID"]
        search_results_dict[execution_id] = search_results

    # Parse the date to be able to sort
    def parse_date(run):
        return datetime.strptime(run["Date"], "%Y-%m-%d %H:%M:%S")

    execution_runs_data.sort(key=parse_date, reverse=True)

    # 2) Assign auto-incremental ID to execution_runs_data
    base_id_execution_runs = highest_id_execution_runs + 1
    for i, run_data in enumerate(execution_runs_data, start=base_id_execution_runs):
        run_data["id"] = i
    # When finished, i will be the last ID used

    # 3) Sort search_results dict with the same order as execution_runs (by execution_id)
    #    We will create a unified list: (execution_id, [result_list]) in execution_runs order
    ordered_search_results = []
    for run_data in execution_runs_data:
        e_id = run_data["Execution_ID"]
        if e_id in search_results_dict:
            ordered_search_results.append((e_id, search_results_dict[e_id]))

    # 4) Unify all result lists into one, assigning them their auto-incremental ID
    unified_search_results = []
    base_id_searchs_apify = highest_id_searchs_apify + 1

    for e_id, results in ordered_search_results:
        for result in results:
            result["id"] = base_id_searchs_apify
            unified_search_results.append(result)
            base_id_searchs_apify += 1

    # ----------------------
    # INSERT INTO BIGQUERY
    # ----------------------
    try:
        # Insert ALL Execution_runs rows
        if execution_runs_data:
            success = bigquery_manager.insert_data(data=execution_runs_data, table_name="flight_routes.Execution_runs")
            if not success:
                print("ERROR: Failed to insert Execution_runs data")
                return
        else:
            print("No Execution_runs data to insert")

        # Insert ALL SearchsApify rows
        if unified_search_results:
            success = bigquery_manager.insert_data(data=unified_search_results, table_name="flight_routes.SearchsApify")
            if not success:
                print("ERROR: Failed to insert SearchsApify data")
                return
        else:
            print("No SearchsApify data to insert")

        print("Processing completed for all routes.")
        
    except Exception as e:
        print(f"ERROR: Failed to insert data into BigQuery: {e}")
        return

if __name__ == "__main__":
    # For local testing
    lambda_handler(None, None)
