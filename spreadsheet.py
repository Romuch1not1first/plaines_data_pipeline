import os
import json
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
import pandas as pd

class SpreadsheetConnector:
    """
    Class to connect and get data from Google Sheets
    """
    
    def __init__(self, credentials_file: str, spreadsheet_id: str, sheet_name: str):
        """
        Initialize the Google Sheets connector
        
        :param credentials_file: Path to JSON credentials file
        :param spreadsheet_id: Google Sheets spreadsheet ID
        :param sheet_name: Sheet name within the spreadsheet
        """
        self.credentials_file = credentials_file
        self.spreadsheet_id = spreadsheet_id
        self.sheet_name = sheet_name
        self.service = None
        self._authenticate()
    
    def _authenticate(self):
        """
        Authenticate with Google Sheets API using service credentials
        """
        try:
            # Load credentials from JSON file
            credentials = service_account.Credentials.from_service_account_file(
                self.credentials_file,
                scopes=['https://www.googleapis.com/auth/spreadsheets.readonly']
            )
            
            # Build Google Sheets service
            self.service = build('sheets', 'v4', credentials=credentials)
            print("Successful authentication with Google Sheets")
            
        except Exception as e:
            print(f"Authentication error: {e}")
            raise
    
    def get_all_routes(self):
        """
        Gets all routes from Google Sheets
        
        :return: List of dictionaries with route data
        """
        try:
            # Define data range (columns A-G as shown in the image)
            range_name = f'{self.sheet_name}!A:G'
            
            # Make request to API
            result = self.service.spreadsheets().values().get(
                spreadsheetId=self.spreadsheet_id,
                range=range_name
            ).execute()
            
            values = result.get('values', [])
            
            if not values:
                print("No data found in sheet")
                return []
            
            # Convert to DataFrame for easier processing
            df = pd.DataFrame(values[1:], columns=values[0])  # Skip first row (headers)
            
            # Convert to list of dictionaries
            routes = df.to_dict('records')
            
            # Clean and validate data
            cleaned_routes = []
            for route in routes:
                try:
                    cleaned_route = {
                        'Product_ID': str(route.get('Product_ID', '')).strip(),
                        'Origin': str(route.get('Origin', '')).strip(),
                        'Destination': str(route.get('Destination', '')).strip(),
                        'Pax': int(route.get('Pax', 1)),
                        'Direct': str(route.get('Direct', 'Yes')).strip(),
                        'Type': str(route.get('Type', '1way')).strip(),
                        'Cabin': str(route.get('Cabin', 'Economy')).strip(),
                        'Dep_date': int(route.get('Dep_date', 7)),  # Default 7 days
                        'Ret_date': int(route.get('Ret_date', 14)) if route.get('Ret_date') else None
                    }
                    
                    # Validate that required fields are not empty
                    if cleaned_route['Product_ID'] and cleaned_route['Origin'] and cleaned_route['Destination']:
                        cleaned_routes.append(cleaned_route)
                    else:
                        print(f"Route omitted due to incomplete data: {route}")
                        
                except (ValueError, TypeError) as e:
                    print(f"Error processing route {route}: {e}")
                    continue
            
            print(f"Got {len(cleaned_routes)} valid routes")
            return cleaned_routes
            
        except HttpError as error:
            print(f"Google Sheets API error: {error}")
            return []
        except Exception as e:
            print(f"Unexpected error getting routes: {e}")
            return []
    
    def get_route_by_product_id(self, product_id: str):
        """
        Gets a specific route by its Product_ID
        
        :param product_id: Product ID to search for
        :return: Dictionary with route data or None if not found
        """
        routes = self.get_all_routes()
        for route in routes:
            if route['Product_ID'] == product_id:
                return route
        return None
    
    def test_connection(self):
        """
        Test connection with Google Sheets
        
        :return: True if connection is successful, False otherwise
        """
        try:
            # Try to get spreadsheet title
            spreadsheet = self.service.spreadsheets().get(
                spreadsheetId=self.spreadsheet_id
            ).execute()
            
            print(f"Successful connection. Spreadsheet title: {spreadsheet.get('properties', {}).get('title', 'N/A')}")
            return True
            
        except Exception as e:
            print(f"Error testing connection: {e}")
            return False

if __name__ == "__main__":
    # Usage example for testing
    connector = SpreadsheetConnector(
        credentials_file="credentialsSpreadsheet.json",
        spreadsheet_id="1JMXtGijIjvVD09SaMs5XyGdUEWBnRQFdP7tkhEqh4Xo",
        sheet_name="Input"
    )
    
    # Test connection
    if connector.test_connection():
        # Get all routes
        routes = connector.get_all_routes()
        print(f"Routes obtained: {len(routes)}")
        
        # Show first 3 routes as example
        for i, route in enumerate(routes[:3]):
            print(f"Route {i+1}: {route}")
    else:
        print("Could not establish connection")
