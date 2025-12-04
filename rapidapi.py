"""
RapidAPI Flight Search Client with BigQuery Integration

This module provides a comprehensive flight search client that integrates with RapidAPI
and stores results in Google BigQuery using the SearchsApify table schema.

BigQuery Schema Mapping:
=======================

The SearchsApify table contains the following fields mapped from API responses:

Core Identifiers:
- execution_id: STRING - Unique execution identifier
- id: INTEGER - Auto-incrementing record ID
- price: FLOAT - Flight price from API response
- direct: BOOLEAN - Whether flight is direct
- origin: STRING - Overall flight origin (from first segment)
- destination: STRING - Overall flight destination (from first segment)

Segment Data (0-3):
- departure_0/1/2/3: DATETIME/TIMESTAMP - Departure times for each segment
- arrival_0/1/2/3: DATETIME/TIMESTAMP - Arrival times for each segment
- duration_0/1/2/3: INTEGER - Duration in minutes for each segment
- origin_0/1/2/3: STRING - Origin airport code for each segment
- destination_0/1/2/3: STRING - Destination airport code for each segment
- marketingCarrier_0/1/2/3: STRING - Marketing carrier name for each segment
- operatingCarrier_0/1/2/3: STRING - Operating carrier name for each segment

Search Metadata:
- product_id: STRING - Product identifier from route data
- search_timestamp: TIMESTAMP - When the search was performed
- api_host: STRING - API host used for the request
- session_id: STRING - Session ID from API response
- search_origin: STRING - Original search origin from route
- search_destination: STRING - Original search destination from route
- search_type: STRING - Type of search (1way/roundtrip)
- cabin_class: STRING - Cabin class requested
- passengers: INTEGER - Number of passengers
- direct_flight_only: BOOLEAN - Whether only direct flights were requested
- departure_date: DATE - Calculated departure date
- return_date: DATE - Calculated return date (if applicable)
- market: STRING - Market code (default: IL)
- locale: STRING - Locale code (default: en-US)
- currency: STRING - Currency code (default: USD)

Agent Information:
- agent_name: STRING - Travel agent name (if available)
- agent_url: STRING - Travel agent URL (if available)
- rating: FLOAT - Agent rating (if available)
- rating_count: INTEGER - Number of ratings (if available)

Flight Summary:
- is_direct: BOOLEAN - Whether flight is direct (same as 'direct')
- total_segments: INTEGER - Total number of segments in the flight
- api_status: STRING - Status of API response processing
- response_processed_at: TIMESTAMP - When response was processed

Data Type Conversions:
======================
- String timestamps are converted to datetime objects for BigQuery compatibility
- Boolean values are properly converted from string representations
- Integer and float values are validated and converted as needed
- Date calculations are performed using timedelta for departure/return dates
- All fields are properly typed according to BigQuery schema requirements
"""

import requests
from datetime import datetime, timedelta
import random
import string
import time
import json
import os
from bigquery_handler import BigQueryManager


def load_searchsapify_schema():
    """
    Load the SearchsApify table schema from JSON file.
    
    :return: List of field definitions for SearchsApify table
    """
    schema_file = os.path.join("schemas", "searchsapify_schema.json")
    
    if not os.path.exists(schema_file):
        raise FileNotFoundError(f"Schema file not found: {schema_file}")
    
    try:
        with open(schema_file, 'r', encoding='utf-8') as f:
            schema_data = json.load(f)
        
        return schema_data.get('fields', [])
        
    except json.JSONDecodeError as e:
        raise json.JSONDecodeError(f"Invalid JSON in schema file {schema_file}: {e}")


def get_searchsapify_required_fields():
    """
    Get the list of required fields for SearchsApify table.
    
    :return: List of required field names
    """
    schema_file = os.path.join("schemas", "searchsapify_schema.json")
    
    if not os.path.exists(schema_file):
        raise FileNotFoundError(f"Schema file not found: {schema_file}")
    
    try:
        with open(schema_file, 'r', encoding='utf-8') as f:
            schema_data = json.load(f)
        
        return schema_data.get('required_fields', [])
        
    except json.JSONDecodeError as e:
        raise json.JSONDecodeError(f"Invalid JSON in schema file {schema_file}: {e}")


def get_searchsapify_sample_data():
    """
    Get sample data for SearchsApify table.
    
    :return: Dictionary with sample data
    """
    schema_file = os.path.join("schemas", "searchsapify_schema.json")
    
    if not os.path.exists(schema_file):
        raise FileNotFoundError(f"Schema file not found: {schema_file}")
    
    try:
        with open(schema_file, 'r', encoding='utf-8') as f:
            schema_data = json.load(f)
        
        return schema_data.get('sample_data', {})
        
    except json.JSONDecodeError as e:
        raise json.JSONDecodeError(f"Invalid JSON in schema file {schema_file}: {e}")


class RapidAPIClient:
    """
    Fixed class to handle flight API calls via RapidAPI using the working API host.
    """


    def __init__(self, api_key: str, api_host: str = "flights-sky.p.rapidapi.com"):
        """
        :param api_key:  Your x-rapidapi-key
        :param api_host:  The host (default 'flights-sky.p.rapidapi.com' - working API)
        """
        self.api_key = api_key
        self.api_host = api_host
        self._current_id = None  # Cache for current ID to avoid multiple BigQuery calls

    def get_headers(self):
        """
        Returns comprehensive headers similar to the working version to avoid anti-bot detection.
        """
        return {
            "x-rapidapi-key": self.api_key,
            "x-rapidapi-host": self.api_host,
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9",
            "Accept-Encoding": "gzip, deflate, br",
            "Connection": "keep-alive",
            "Sec-Fetch-Dest": "empty",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "cross-site",
        }


    def get_config(self) -> dict:
        """
        Calls the 'get-config' endpoint to get market, locale, currency, etc.
        Saves the configuration to a JSON file and also returns it as a dict.
        """
        url = f"https://{self.api_host}/get-config"
        headers = {
            "x-rapidapi-key": self.api_key,
            "x-rapidapi-host": self.api_host,
        }


        response = requests.get(url, headers=headers)
        response.raise_for_status()


        config_data = response.json()
        return config_data


    def build_query_params_oneway(self, route, reverse=False):
        """
        Builds query params for a '1way' flight.
        If 'reverse=True', swaps origin/destination (e.g., for manual return in your logic).
        """
        if reverse:
            from_entity = route["Destination"]
            to_entity = route["Origin"]
            depart_days = route["Ret_date"]
        else:
            from_entity = route["Origin"]
            to_entity = route["Destination"]
            depart_days = route["Dep_date"]


        depart_date = (datetime.now() + timedelta(days=depart_days)).strftime(
            "%Y-%m-%d"
        )


        query_params = {
            "placeIdFrom": from_entity,
            "placeIdTo": to_entity,
            "departDate": depart_date,
            "adults": route["Pax"],
            "cabinClass": route["Cabin"],
            "market": "IL",
            "locale": "en-US",
            "currency": "USD",
        }


        # Note: Working API may not support direct filter param reliably; filter after fetch if needed



        return query_params


    def build_query_params_roundtrip(self, route):
        """
        Builds query params for a 'roundtrip' flight.
        *Note:* This API performs the outbound and return search in ONE single call.
        """
        from_entity = route["Origin"]
        to_entity = route["Destination"]


        depart_date = (datetime.now() + timedelta(days=route["Dep_date"])).strftime(
            "%Y-%m-%d"
        )
        return_date = (datetime.now() + timedelta(days=route["Ret_date"])).strftime(
            "%Y-%m-%d"
        )


        query_params = {
            "placeIdFrom": from_entity,
            "placeIdTo": to_entity,
            "departDate": depart_date,
            "returnDate": return_date,
            "adults": route["Pax"],
            "cabinClass": route["Cabin"],
            "market": "IL",
            "locale": "en-US",
            "currency": "USD",
        }


        # Note: Working API may not support direct filter param reliably; filter after fetch if needed



        return query_params


    def search_flights(self, route, reverse=False):
        """
        Calls the corresponding API based on flight type (1way or roundtrip).
        Automatically handles incomplete searches.
        Returns a consolidated list of processed results.
        """
        if route["Type"].lower() == "1way":
            url = f"https://{self.api_host}/web/flights/search-one-way"
            query_params = self.build_query_params_oneway(route, reverse=reverse)
        elif route["Type"].lower() == "roundtrip":
            url = f"https://{self.api_host}/web/flights/search-roundtrip"
            query_params = self.build_query_params_roundtrip(route)
        else:
            raise ValueError(f"Unrecognized route type: {route['Type']}")
        headers = self.get_headers()

        print(f"Making request to: {url}")
        print(f"Parameters: {query_params}")

        # Basic rate limiting to mimic human behavior
        time.sleep(random.uniform(1, 3))

        try:
            response = requests.get(url, headers=headers, params=query_params, timeout=60)
        except requests.exceptions.Timeout:
            print("ERROR: Request timed out after 60 seconds")
            return []
        except requests.exceptions.RequestException as e:
            print(f"ERROR: Request failed: {e}")
            return []

        print(f"Response status: {response.status_code}")

        if response.status_code == 403:
            print("ERROR: 403 Forbidden - CAPTCHA or rate limiting detected")
            try:
                print("Full error response:", response.json())
            except Exception:
                pass
            return []

        if response.status_code != 200:
            print(f"ERROR: HTTP {response.status_code}")
            try:
                print("Response:", response.json())
            except Exception:
                pass
            return []

        try:
            data = response.json()
        except Exception:
            print("ERROR: Could not parse JSON response")
            return []

        # Process response using the working API structure
        val = route.get("Direct")
        direct = (val is True) or (isinstance(val, str) and val.strip().lower() == "yes")
        
        # Extract session_id from response if available
        session_id = data.get('data', {}).get('context', {}).get('sessionId')
        
        all_results = self.process_working_api_response(data, direct, route, session_id)

        return all_results


    def generate_execution_id(self, length=16):
        """
        Generates a random ID of length `length`.
        """
        return "".join(random.choices(string.ascii_letters + string.digits, k=length))

    def _get_next_id(self, bq_manager):
        """
        Get the next available ID from BigQuery (cached for performance).
        This avoids making multiple BigQuery calls for each flight item.
        """
        if self._current_id is None:
            highest_id = bq_manager.get_highest_id("flight_routes.SearchsApify")
            self._current_id = (highest_id or 0) + 1
        else:
            self._current_id += 1
        return self._current_id


    def process_working_api_response(self, response_json, direct, route_data=None, session_id=None):
        """
        Process response using the structure from the working API.
        Based on the working code's response handling.
        """
        if not response_json.get('status') or 'data' not in response_json:
            return []

        data = response_json['data']

        if 'itineraries' not in data or not isinstance(data['itineraries'], dict):
            return []

        itineraries = data['itineraries']

        if 'buckets' not in itineraries:
            return []

        buckets = itineraries['buckets']
        all_results = []

        # Initialize BigQuery manager once for ID generation (performance optimization)
        bq_manager = BigQueryManager(project_id="data-pipeline-flight-routes")
        # Reset ID counter for this batch
        self._current_id = None

        for bucket in buckets:
            for item in bucket.get('items', []):
                try:
                    flight_data = self.extract_flight_data(item, direct, route_data, session_id, self.api_host, bq_manager)
                    if flight_data and (not direct or flight_data.get('direct', False)):
                        all_results.append(flight_data)
                except Exception as e:
                    print(f"Error processing flight item: {e}")
                    continue

        return all_results

    def extract_flight_data(self, item, direct_filter, route_data=None, session_id=None, api_host=None, bq_manager=None):
        """
        Extract flight data from a single item in the working API format.
        Maps to the new BigQuery SearchsApify schema with all required fields.
        """
        try:
            price = item.get('price', {}).get('raw', 0)
            legs = item.get('legs', [])
            
            # Get the next available ID (now passed from parent method for performance)
            next_id = self._get_next_id(bq_manager)

            # Initialize flight data with all schema fields
            flight_data = {
                # Core identifiers
                'execution_id': self.generate_execution_id(),
                'id': next_id,
                'price': float(price) if price else None,
                'direct': None,  # Will be set based on segments
                'origin': None,
                'destination': None,
                
                # Segment 0 data (first segment)
                'departure_0': None,
                'arrival_0': None,
                'duration_0': None,
                'origin_0': None,
                'destination_0': None,
                'marketingCarrier_0': None,
                'operatingCarrier_0': None,
                
                # Product and search metadata
                'product_id': route_data.get('Product_ID') if route_data else None,
                'search_timestamp': datetime.now(),
                'api_host': api_host or self.api_host,
                'session_id': session_id,
                'search_origin': route_data.get('Origin') if route_data else None,
                'search_destination': route_data.get('Destination') if route_data else None,
                'search_type': route_data.get('Type') if route_data else None,
                'cabin_class': route_data.get('Cabin') if route_data else None,
                'passengers': route_data.get('Pax') if route_data else None,
                'direct_flight_only': route_data.get('Direct') == 'yes' if route_data else None,
                'departure_date': None,  # Will be calculated from route data
                'return_date': None,     # Will be calculated from route data
                'market': 'IL',  # Default market
                'locale': 'en-US',  # Default locale
                'currency': 'USD',  # Default currency
                
                # Agent information (from pricing options if available)
                'agent_name': None,
                'agent_url': None,
                'rating': None,
                'rating_count': None,
                
                # Additional segments (1-3) - initialized as None
                'departure_1': None, 'arrival_1': None, 'duration_1': None,
                'origin_1': None, 'destination_1': None,
                'marketing_carrier_1': None, 'operating_carrier_1': None,
                
                'departure_2': None, 'arrival_2': None, 'duration_2': None,
                'origin_2': None, 'destination_2': None,
                'marketing_carrier_2': None, 'operating_carrier_2': None,
                
                'departure_3': None, 'arrival_3': None, 'duration_3': None,
                'origin_3': None, 'destination_3': None,
                'marketing_carrier_3': None, 'operating_carrier_3': None,
                
                # Flight summary
                'is_direct': None,
                'total_segments': 0,
                'api_status': 'success',
                'response_processed_at': datetime.now()
            }
            
            # Calculate departure and return dates from route data
            if route_data:
                try:
                    dep_days = route_data.get('Dep_date', 0)
                    ret_days = route_data.get('Ret_date')
                    
                    flight_data['departure_date'] = (datetime.now() + timedelta(days=dep_days)).date()
                    if ret_days:
                        flight_data['return_date'] = (datetime.now() + timedelta(days=ret_days)).date()
                except Exception as e:
                    print(f"Warning: Could not calculate dates: {e}")

            # Process all segments (up to 4 segments: 0-3)
            segment_index = 0
            is_direct = True
            total_segments = 0

            for leg in legs:
                segments = leg.get('segments', [])
                total_segments += len(segments)
                
                if len(segments) > 1:
                    is_direct = False
                    
                for segment in segments:
                    if segment_index >= 4:  # Only process first 4 segments (0-3)
                        break
                    
                    # Convert timestamps to datetime objects for BigQuery compatibility
                    departure_str = segment.get('departure')
                    arrival_str = segment.get('arrival')
                    
                    # Parse departure timestamp
                    if departure_str:
                        try:
                            if isinstance(departure_str, str):
                                if departure_str.endswith('Z'):
                                    parsed_departure = datetime.fromisoformat(departure_str.replace('Z', '+00:00'))
                                else:
                                    parsed_departure = datetime.fromisoformat(departure_str)
                            else:
                                parsed_departure = departure_str
                            flight_data[f"departure_{segment_index}"] = parsed_departure
                        except (ValueError, AttributeError, TypeError) as e:
                            print(f"Warning: Could not parse departure timestamp '{departure_str}': {e}")
                            flight_data[f"departure_{segment_index}"] = None
                    
                    # Parse arrival timestamp
                    if arrival_str:
                        try:
                            if isinstance(arrival_str, str):
                                if arrival_str.endswith('Z'):
                                    parsed_arrival = datetime.fromisoformat(arrival_str.replace('Z', '+00:00'))
                                else:
                                    parsed_arrival = datetime.fromisoformat(arrival_str)
                            else:
                                parsed_arrival = arrival_str
                            flight_data[f"arrival_{segment_index}"] = parsed_arrival
                        except (ValueError, AttributeError, TypeError) as e:
                            print(f"Warning: Could not parse arrival timestamp '{arrival_str}': {e}")
                            flight_data[f"arrival_{segment_index}"] = None
                    
                    # Set segment data
                    flight_data[f"duration_{segment_index}"] = segment.get('durationInMinutes')
                    flight_data[f"origin_{segment_index}"] = segment.get('origin', {}).get('displayCode')
                    flight_data[f"destination_{segment_index}"] = segment.get('destination', {}).get('displayCode')
                    
                    # Set carriers
                    marketing_carriers = segment.get('marketingCarrier', {})
                    operating_carriers = segment.get('operatingCarrier', {})
                    flight_data[f"marketingCarrier_{segment_index}"] = marketing_carriers.get('name') if marketing_carriers else None
                    flight_data[f"operatingCarrier_{segment_index}"] = operating_carriers.get('name') if operating_carriers else None
                    
                    # Set overall origin and destination from first segment
                    if segment_index == 0:
                        flight_data["origin"] = segment.get('origin', {}).get('displayCode')
                        flight_data["destination"] = segment.get('destination', {}).get('displayCode')

                    segment_index += 1

            # Set flight summary data
            flight_data['direct'] = is_direct
            flight_data['is_direct'] = is_direct
            flight_data['total_segments'] = total_segments

            # Filter by direct requirement if specified
            if direct_filter and not is_direct:
                return None

            return flight_data

        except Exception as e:
            print(f"Error extracting flight data: {e}")
            return None


    def call_detail_endpoint(
        self, token: str, itinerary_id: str, market="US", locale="en-US", currency="USD"
    ) -> dict:
        """
        Calls the `detail` endpoint to get detailed information of an itinerary.


        :param token: Token obtained from `search-roundtrip` or `search-one-way`.
        :param itinerary_id: Itinerary ID.
        :param market: Market, obtained from `get-config` (default "US").
        :param locale: Localization, obtained from `get-config` (default "en-US").
        :param currency: Currency, obtained from `get-config` (default "USD").
        :return: JSON response from the `detail` endpoint.
        """
        url = f"https://{self.api_host}/web/flights/detail"
        headers = self.get_headers()
        params = {
            "token": token,
            "itineraryId": itinerary_id,
            "market": market,
            "locale": locale,
            "currency": currency,
        }


        response = requests.get(url, headers=headers, params=params)
        response.raise_for_status()
        return response.json()


    def process_detail_response(self, detail_response: dict, execution_id: str) -> list:
        """
        Processes the response from the `detail` endpoint to get data in the desired format.


        :param detail_response: JSON response from the `detail` endpoint.
        :param execution_id: Unique ID for the execution.
        :return: List of dictionaries with processed data.
        """
        results = []
        itinerary = detail_response.get("data", {}).get("itinerary", {})
        legs = itinerary.get("legs", [])
        pricing_options = itinerary.get("pricingOptions", [])


        # Initialize leg fields
        leg_data = {
            **{f"departure_{i}": None for i in range(4)},
            **{f"arrival_{i}": None for i in range(4)},
            **{f"duration_{i}": None for i in range(4)},
            **{f"origin_{i}": None for i in range(4)},
            **{f"destination_{i}": None for i in range(4)},
        }


        for idx, leg in enumerate(legs[:4]):
            departure = leg.get("departure")
            arrival = leg.get("arrival")
            leg_data[f"departure_{idx}"] = (
                datetime.fromisoformat(departure) if departure else None
            )
            leg_data[f"arrival_{idx}"] = (
                datetime.fromisoformat(arrival) if arrival else None
            )
            leg_data[f"duration_{idx}"] = leg.get("durationInMinutes")
            leg_data[f"origin_{idx}"] = leg.get("origin", {}).get("displayCode")
            leg_data[f"destination_{idx}"] = leg.get("destination", {}).get(
                "displayCode"
            )


        for pricing in pricing_options:
            for agent in pricing.get("agents", []):
                result = {
                    "execution_id": execution_id,
                    "agent_name": agent.get("name"),
                    "url": agent.get("url"),
                    "price": agent.get("price"),
                    "rating": agent.get("rating", {}).get("value"),
                    "rating_count": agent.get("rating", {}).get("count"),
                }
                result.update(leg_data)
                results.append(result)


        return results


    def fetch_incomplete_data(self, session_id, direct):
        """
        Repeatedly calls the `/flights/search-incomplete` endpoint until the status is 'complete'.


        :param session_id: Session ID obtained from the initial search.
        :return: List of processed results with all iterations.
        """
        url = f"https://{self.api_host}/web/flights/search-incomplete"
        headers = self.get_headers()
        params = {"sessionId": session_id}


        all_results = []


        while True:
            response = requests.get(url, headers=headers, params=params)
            response.raise_for_status()
            data = response.json()


            # Process partial results
            itineraries = self.process_rapidapi_response(data, direct)


            if itineraries is None:
                break


            all_results.extend(itineraries)


            # Check if the status is 'complete'
            status = data.get("data", {}).get("context", {}).get("status")
            if status == "complete":
                break


            # Wait before making another request
            time.sleep(2)


        return all_results

def create_searchsapify_table_schema():
    """
    Creates the SearchsApify table with the new schema if it doesn't exist.
    """
    # Load schema from external JSON file
    schema = load_searchsapify_schema()
    
    try:
        bq_manager = BigQueryManager(project_id="data-pipeline-flight-routes")
        
        # Check if table exists
        if not bq_manager.table_exists("flight_routes.SearchsApify"):
            print("Creating SearchsApify table with new schema...")
            success = bq_manager.create_table_from_schema("flight_routes.SearchsApify", schema)
            if success:
                print("SearchsApify table created successfully!")
            else:
                print("Failed to create SearchsApify table!")
        else:
            print("SearchsApify table already exists.")
            
    except Exception as e:
        print(f"Error creating table schema: {e}")

def validate_schema_compliance(flight_data):
    """
    Validates that flight data conforms to the BigQuery SearchsApify schema.
    
    :param flight_data: Dictionary containing flight data
    :return: Tuple of (is_valid, validation_errors)
    """
    # Load required fields from schema
    required_fields = get_searchsapify_required_fields()
    
    validation_errors = []
    
    # Check for required fields
    for field in required_fields:
        if field not in flight_data:
            validation_errors.append(f"Missing required field: {field}")
    
    # Validate data types
    if 'execution_id' in flight_data and not isinstance(flight_data['execution_id'], str):
        validation_errors.append("execution_id must be a string")
    
    if 'id' in flight_data and not isinstance(flight_data['id'], int):
        validation_errors.append("id must be an integer")
    
    if 'price' in flight_data and flight_data['price'] is not None and not isinstance(flight_data['price'], (int, float)):
        validation_errors.append("price must be a number or None")
    
    if 'direct' in flight_data and flight_data['direct'] is not None and not isinstance(flight_data['direct'], bool):
        validation_errors.append("direct must be a boolean or None")
    
    # Validate timestamp fields
    timestamp_fields = ['search_timestamp', 'response_processed_at']
    for field in timestamp_fields:
        if field in flight_data and flight_data[field] is not None and not isinstance(flight_data[field], datetime):
            validation_errors.append(f"{field} must be a datetime object or None")
    
    # Validate datetime fields
    datetime_fields = ['departure_0', 'arrival_0', 'departure_1', 'arrival_1', 'departure_2', 'arrival_2', 'departure_3', 'arrival_3']
    for field in datetime_fields:
        if field in flight_data and flight_data[field] is not None and not isinstance(flight_data[field], datetime):
            validation_errors.append(f"{field} must be a datetime object or None")
    
    is_valid = len(validation_errors) == 0
    return is_valid, validation_errors

def test_connection():
    """Test BigQuery connection"""
    try:
        bq_manager = BigQueryManager(project_id="data-pipeline-flight-routes")
        query = "SELECT 1 as test"
        results = list(bq_manager.client.query(query).result())
        print(f"Test query result: {results[0].test}")
        print("BigQuery connection successful!")
    except Exception as e:
        print(f"BigQuery connection failed: {e}")

def test_schema_validation():
    """Test schema validation with sample data"""
    print("Testing schema validation...")
    
    # Load sample data from schema
    sample_data = get_searchsapify_sample_data()
    
    # Convert string timestamps to datetime objects for validation
    timestamp_fields = ['departure_0', 'arrival_0', 'search_timestamp', 'response_processed_at']
    for field in timestamp_fields:
        if field in sample_data and sample_data[field]:
            try:
                sample_data[field] = datetime.fromisoformat(sample_data[field].replace('Z', '+00:00'))
            except (ValueError, AttributeError):
                sample_data[field] = datetime.now()
    
    # Convert date string to date object
    if 'departure_date' in sample_data and sample_data['departure_date']:
        try:
            from datetime import date
            sample_data['departure_date'] = date.fromisoformat(sample_data['departure_date'])
        except (ValueError, AttributeError):
            sample_data['departure_date'] = datetime.now().date()
    
    is_valid, errors = validate_schema_compliance(sample_data)
    
    if is_valid:
        print("✓ Schema validation passed!")
    else:
        print("✗ Schema validation failed:")
        for error in errors:
            print(f"  - {error}")
    
    return is_valid



if __name__ == "__main__":
    # Usage example
    route = {
        "Product_ID": "test-1",
        "Origin": "TLV",
        "Destination": "ATH",
        "Pax": 1,
        "Direct": "yes",
        "Type": "1way",
        "Cabin": "economy",
        "Dep_date": 10,
        "Ret_date": None,
    }

    # Test connection and create table schema
    test_connection()
    create_searchsapify_table_schema()
    
    # Test schema validation
    test_schema_validation()
    
    # Initialize BigQuery manager
    bq_manager = BigQueryManager(project_id="data-pipeline-flight-routes")

    # Initialize RapidAPI client
    client = RapidAPIClient(
        api_key="fa01117113msh7becb2400f10213p1b89c9jsn0a7152d191d8"
    )

    # Search for flights and get results
    print("Searching for flights...")
    search_results = client.search_flights(route)
    
    if search_results:
        print(f"Found {len(search_results)} flight results")
        
        # Validate schema compliance before insertion
        print("Validating schema compliance...")
        valid_results = []
        for i, result in enumerate(search_results):
            is_valid, errors = validate_schema_compliance(result)
            if is_valid:
                valid_results.append(result)
            else:
                print(f"Warning: Result {i+1} failed schema validation:")
                for error in errors:
                    print(f"  - {error}")
        
        if valid_results:
            print(f"Inserting {len(valid_results)} valid results into BigQuery...")
            success = bq_manager.insert_data(data=valid_results, table_name="flight_routes.SearchsApify")
            
            if success:
                print("Data successfully inserted into SearchsApify table!")
            else:
                print("Failed to insert data into BigQuery!")
        else:
            print("No valid results to insert after schema validation.")
    else:
        print("No flight results found to insert.")
