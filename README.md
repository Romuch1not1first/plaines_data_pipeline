## Plaines Flight Data Pipeline

This repository contains an end‑to‑end data pipeline that:
- **Reads routes from Google Sheets**
- **Calls the RapidAPI flight search API**
- **Writes results and run metadata to Google BigQuery**

### Project structure

- **`lambda_handler.py`**: Orchestrates the full pipeline (AWS Lambda–friendly entrypoint).
- **`rapidapi.py`**: Client for the RapidAPI flights API and mapping of responses to the `SearchsApify` BigQuery table schema.
- **`bigquery_handler.py`**: Helper class for creating datasets/tables and inserting data into BigQuery.
- **`spreadsheet.py`**: Helper class for reading routes from Google Sheets.
- **`schemas/`**: JSON schema definitions for all BigQuery tables (see `schemas/README.md`).
- **`requirements.txt`**: Python dependencies for this project.

### Local setup

1. **Create and activate a virtualenv (optional but recommended)**

```bash
python -m venv venv
venv\Scripts\activate  # on Windows
# source venv/bin/activate  # on macOS / Linux
```

2. **Install dependencies**

```bash
pip install -r requirements.txt
```

3. **Create environment file**

Create a `config.env` file in the project root (this file is **ignored by git**) with at least:

```bash
GOOGLE_SHEETS_CREDENTIALS_FILE=credentialsSpreadsheet.json
GOOGLE_SHEETS_SPREADSHEET_ID=your_spreadsheet_id
GOOGLE_SHEETS_SHEET_NAME=Routes
RAPIDAPI_KEY=your_rapidapi_key
RAPIDAPI_HOST=flights-sky.p.rapidapi.com
MAX_WORKERS=4
```

4. **Add Google / service account credentials**

- Place your **Google Sheets** credentials JSON as `credentialsSpreadsheet.json` in the project root.
- Place your **BigQuery / GCP service account** JSON as `bigquery-credentials.json` in the project root.

Both files are already **ignored by `.gitignore`** and will not be pushed to GitHub.

### Running the pipeline locally

The main entrypoint is `lambda_handler.lambda_handler`. For simple local testing you can run:

```bash
python -c "from lambda_handler import lambda_handler; lambda_handler({}, None)"
```

Make sure your environment variables and credentials files are configured before running.

### Preparing for GitHub

This project is already configured to be safe to publish:

- **Secrets are not committed**: `config.env`, credentials JSONs, and the `venv/` folder are all listed in `.gitignore`.
- **Schemas and code are committed**: Everything needed to understand and run the project (except secrets) is tracked.

To publish:

```bash
git init                # only if this is not already a repo
git add .
git commit -m "Initial commit of flight data pipeline"
git branch -M main
git remote add origin https://github.com/<your-username>/<your-repo>.git
git push -u origin main
```


