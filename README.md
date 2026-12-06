# Cloud Task Manager · Azure Data Engineering

Task events move from Azure Blob Storage through a three-layer batch pipeline. The Python Silver transform writes Parquet and the Gold loader appends new events to Azure SQL using an event-time watermark.

| Layer | Input and output | Evidence |
| --- | --- | --- |
| Bronze | Task events exported as raw JSON to Blob Storage | [Node app and export endpoint](server.js) |
| Silver | Read raw events, normalize fields, write Parquet | [Silver transformation](etl/silver_transform.py) |
| Gold | Select events newer than the saved watermark and append them to Azure SQL | [Gold loader](etl/gold_load.py) |

Yousuf Junaid implemented the transformation and incremental loading code and configured the Azure SQL linked service. The [Data Factory artifacts](adf/) are included. The following walkthrough uses manual execution.

## Prerequisites

- Node.js and npm for the task event application.
- Python 3 with `pandas`, `pyarrow`, `azure-storage-blob`, `python-dotenv`, `sqlalchemy` and `pyodbc` for the ETL. Install Microsoft ODBC Driver 18 for SQL Server on the machine running the Gold stage.
- An Azure Storage account with the containers and access expected by the scripts, plus an Azure SQL database and an authorized user. Review the database and container names in the source before running against your own resources.

## Install and run

```sh
npm ci
python -m venv .venv
. .venv/bin/activate
python -m pip install pandas pyarrow azure-storage-blob python-dotenv sqlalchemy pyodbc
```

1. Set `AZURE_BLOB_CONTAINER_URL` and `AZURE_SAS_TOKEN` for the Node application. Set `AZURE_STORAGE_CONNECTION_STRING`, `AZURE_SQL_USER` and `AZURE_SQL_PASSWORD` for the ETL. Use environment variables or an untracked local `.env` file.
2. In Azure SQL, provision the target and watermark tables required by [the Gold loader](etl/gold_load.py). Seed the loader's pipeline watermark with a value earlier than the first test event.
3. Run `npm start`. Add a task through the application and export its events using `/export/events`, or put a compatible test JSON export in the configured raw location.
4. Run `python etl/silver_transform.py`, then `python etl/gold_load.py`. Check the Parquet output, the rows in `task_events_gold`, and the updated row in `etl_watermark`. A repeat with the same input should load no newer events.

The npm `test` entry is a placeholder. The checks above describe how to verify a run in your Azure environment.
