# BigQuery Table Schemas

This directory contains JSON schema definitions for all BigQuery tables used in the flight data pipeline.

## Schema Files

### 1. `searchsapify_schema.json`
- **Table**: `SearchsApify`
- **Purpose**: Stores flight search results from RapidAPI
- **Fields**: 58 fields including flight details, segments, pricing, and metadata
- **Key Fields**:
  - `execution_id`: Unique execution identifier
  - `id`: Auto-incrementing record ID
  - `price`: Flight price
  - `direct`: Whether flight is direct
  - `origin`/`destination`: Overall flight origin/destination
  - `departure_0` to `departure_3`: Departure times for up to 4 segments
  - `arrival_0` to `arrival_3`: Arrival times for up to 4 segments
  - Various metadata fields for search parameters and API information

### 2. `execution_runs_schema.json`
- **Table**: `Execution_runs`
- **Purpose**: Tracks execution runs and their metadata
- **Fields**: 4 fields
- **Key Fields**:
  - `id`: Auto-incrementing execution run ID
  - `Product_ID`: Product identifier from route data
  - `Date`: Execution date and time
  - `Execution_ID`: Unique execution identifier

## Schema Structure

Each schema file follows this JSON structure:

```json
{
  "table_name": "TableName",
  "description": "Description of the table purpose",
  "required_fields": [
    "field1", "field2", "field3"
  ],
  "sample_data": {
    "field1": "sample_value",
    "field2": 123,
    "field3": true
  },
  "fields": [
    {
      "name": "field_name",
      "field_type": "STRING|INTEGER|FLOAT|BOOLEAN|DATE|DATETIME|TIMESTAMP",
      "mode": "REQUIRED|NULLABLE|REPEATED",
      "description": "Field description"
    }
  ]
}
```

### Schema Components

- **table_name**: Name of the BigQuery table
- **description**: Human-readable description of the table's purpose
- **required_fields**: List of field names that must be present in data validation
- **sample_data**: Example data structure for testing and documentation
- **fields**: Detailed field definitions with types and constraints

## Usage

### Loading Schemas in Code

Schema loading functions are integrated directly into the relevant modules:

```python
# For SearchsApify schema (in rapidapi.py)
from rapidapi import (
    load_searchsapify_schema, 
    get_searchsapify_required_fields,
    get_searchsapify_sample_data
)

# Load schema and related data
searchsapify_schema = load_searchsapify_schema()
required_fields = get_searchsapify_required_fields()
sample_data = get_searchsapify_sample_data()

# For Execution_runs schema (in lambda_handler.py)
from lambda_handler import load_execution_runs_schema

execution_runs_schema = load_execution_runs_schema()
```

### Direct JSON Loading

You can also load schemas directly from JSON files:

```python
import json
import os

# Load any schema file directly
schema_file = os.path.join("schemas", "searchsapify_schema.json")
with open(schema_file, 'r', encoding='utf-8') as f:
    schema_data = json.load(f)

# Access different parts of the schema
table_name = schema_data['table_name']
description = schema_data['description']
fields = schema_data['fields']
required_fields = schema_data.get('required_fields', [])
sample_data = schema_data.get('sample_data', {})
```

### Creating Tables

```python
from bigquery_handler import BigQueryManager
from rapidapi import load_searchsapify_schema

bq_manager = BigQueryManager(project_id="your-project")
schema = load_searchsapify_schema()
bq_manager.create_table_from_schema("dataset.SearchsApify", schema)
```

## Field Types

- **STRING**: Text data
- **INTEGER**: Whole numbers
- **FLOAT**: Decimal numbers
- **BOOLEAN**: True/false values
- **DATE**: Date only (YYYY-MM-DD)
- **DATETIME**: Date and time with timezone
- **TIMESTAMP**: Unix timestamp

## Field Modes

- **REQUIRED**: Field must have a value
- **NULLABLE**: Field can be null/empty
- **REPEATED**: Field can contain multiple values (arrays)

## Validation

You can validate schema structure by loading and checking the JSON:

```python
import json
import os

def validate_schema_structure(schema_name):
    """Validate that a schema file has the correct structure."""
    schema_file = os.path.join("schemas", f"{schema_name}_schema.json")
    
    try:
        with open(schema_file, 'r', encoding='utf-8') as f:
            schema_data = json.load(f)
        
        # Check required top-level fields
        required_fields = ['table_name', 'description', 'fields']
        for field in required_fields:
            if field not in schema_data:
                return False
        
        # Check that fields is a list
        if not isinstance(schema_data['fields'], list):
            return False
        
        return True
        
    except (FileNotFoundError, json.JSONDecodeError):
        return False

# Usage
if validate_schema_structure("searchsapify"):
    print("Schema is valid")
```

## Benefits of External Schema Files

1. **Centralized Management**: All schema definitions in one place
2. **Version Control**: Track schema changes over time
3. **Reusability**: Use same schemas across different modules
4. **Documentation**: Self-documenting with descriptions
5. **Validation**: Built-in schema validation
6. **Maintainability**: Easy to update without code changes

## Adding New Schemas

1. Create a new JSON file following the naming pattern: `{table_name}_schema.json`
2. Follow the JSON structure shown above
3. Add field definitions with proper types and modes
4. Add a loading function to the appropriate module (e.g., `rapidapi.py` or `lambda_handler.py`)
5. Test the schema loading function
6. Update code to use the new schema loading function
