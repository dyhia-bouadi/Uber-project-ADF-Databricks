# Uber-project-ADF-Databricks
# Uber End-to-End Data Engineering Project (Azure + Databricks)

A real-time and batch data pipeline for Uber-style ride data. A web app sends live ride bookings to **Azure Event Hubs**, **Azure Data Factory** copies reference files from GitHub to the data lake, and **Databricks** (Spark Declarative Pipelines) builds Bronze, Silver and Gold tables with a star schema.

Based on the course project by Ansh Lamba: [Uber End-To-End Data Engineering Project (2026)](https://www.youtube.com/watch?v=5KIbhHo6GJA).

---

## Architecture
<img width="1345" height="652" alt="Screenshot 2026-12-18 225214" src="https://github.com/user-attachments/assets/cf71b93c-a15c-446d-9a7d-e4345549d9c8" />

```mermaid
flowchart LR
    A[FastAPI Web App<br/>Faker ride events] -->|SendPolicy| B[Azure Event Hubs<br/>ubertopic]
    G[GitHub<br/>JSON files] --> C[Azure Data Factory<br/>Lookup + ForEach + Copy]
    C --> D[ADLS Gen2<br/>raw/ingestion]
    B -->|Kafka protocol<br/>ListenPolicy| E
    D --> F[Bronze<br/>map_* + bulk_rides]
    subgraph E[Azure Databricks - Unity Catalog uber]
        R[rides_raw] --> S[stg_rides]
        F --> S
        S --> O[silver_obt<br/>stream-static join]
        F --> O
        O --> GD[Gold<br/>dim tables + fact]
    end
```

## Tech Stack

| Area | Tools |
|---|---|
| Data generator | Python, FastAPI, Faker |
| Streaming | Azure Event Hubs (Kafka protocol), SAS policies |
| Orchestration | Azure Data Factory |
| Storage | ADLS Gen2, Delta Lake |
| Processing | Databricks, PySpark, SQL, Spark Declarative Pipelines (formerly DLT) |
| Governance | Unity Catalog |
| Templating | Jinja2 |

## How It Works

1. **Streaming source:** the FastAPI app (`api.py`) has a "Book a Ride" button. Each click creates a fake ride (`data.py`) and sends it as JSON to the Event Hubs topic `ubertopic` (`connection.py`).
2. **Batch source:** an ADF pipeline (`HTTPtoADLS`) reads `files_array.json` with a **Lookup**, loops over the file names with a **ForEach**, and a **Copy** activity downloads each JSON file from GitHub into ADLS `raw/ingestion`.
3. **Bronze:** `Code_Files/bronze_adls.ipynb` loads the lookup files (`map_*`) and `bulk_rides` into Delta tables in `uber.bronze`. `ingest.py` reads the Event Hubs topic with the Kafka connector into the streaming table `rides_raw`.
4. **Silver:** `silver.py` fills the streaming table `stg_rides` from two flows (bulk file and live stream). `silver_obt.sql` builds the **One Big Table** `silver_obt` with a stream-static join (6 lookup tables) and a 3-minute watermark. The SQL is generated with a Jinja template (see `silver_obt.ipynb`).
5. **Gold:** `model.py` builds a **star schema** with AUTO CDC (`create_auto_cdc_flow`): `dim_passenger`, `dim_driver`, `dim_vehicle`, `dim_payment`, `dim_booking`, `dim_location` (SCD Type 2) and `fact`.

## Project Structure

```
.
├── api.py                 # FastAPI app with the /book endpoint
├── data.py                # Fake ride generator (Faker)
├── connection.py          # Sends a ride to Event Hubs
├── templates/             # home.html, confirmation.html
├── Data/                  # bulk_rides.json and map_*.json lookup files
├── files_array.json       # File list used by the ADF Lookup + ForEach
├── architecture.png       # Course architecture picture
└── Code_Files/
    ├── bronze_adls.ipynb  # Load ADLS files into Bronze Delta tables
    ├── ingest.py          # Event Hubs (Kafka) -> rides_raw
    ├── silver.py          # stg_rides (bulk + stream flows)
    ├── silver_obt.sql     # One Big Table (streaming join)
    ├── silver_obt.ipynb   # Jinja template + tests
    └── model.py           # Gold: dimensions + fact with AUTO CDC
```

## Data Model (Gold)

| Table | Key | SCD type |
|---|---|---|
| `dim_passenger` | passenger_id | 1 |
| `dim_driver` | driver_id | 1 |
| `dim_vehicle` | vehicle_id | 1 |
| `dim_payment` | payment_method_id | 1 |
| `dim_booking` | ride_id | 1 |
| `dim_location` | pickup_city_id + city_updated_at | 2 |
| `fact` | ride_id + city, payment, driver, passenger, vehicle IDs | 1 |

Measures in `fact`: distance, duration, base fare, distance fare, time fare, surge multiplier, total fare, tip, rating.

## Setup

### 1. Azure resources
- Create an **Event Hubs namespace** and an event hub named `ubertopic`.
- Add two shared access policies on the event hub: `SendPolicy` (Send) and `ListenPolicy` (Listen).
- Create an **ADLS Gen2** storage account with a container named `raw` and upload `files_array.json` there.
- Create an **Azure Data Factory** with datasets `ds_fillearray`, `ds_github`, `ds_ingest` and the pipeline `HTTPtoADLS`.

### 2. Run the web app
```bash
pip install -r requirements.txt
```
Create a `.env` file (never commit it):
```
CONNECTION_STRING="<SendPolicy connection string>"
EVENT_HUBNAME="ubertopic"
```
Start the app and open http://127.0.0.1:8000/ :
```bash
uvicorn api:app --reload
```

### 3. Databricks
- Create the catalog and schema `uber.bronze`.
- Run `Code_Files/bronze_adls.ipynb` to load the Bronze tables.
- Create a pipeline with `ingest.py`, `silver.py`, `silver_obt.sql` and `model.py`, and set the pipeline setting `connection_string` to the **ListenPolicy** connection string.
- Run the pipeline.

## Key Concepts

- Medallion architecture (Bronze, Silver, Gold)
- Metadata-driven ingestion (Lookup + ForEach in ADF)
- Kafka protocol on Azure Event Hubs, SAS policies (least privilege)
- Streaming tables, append flows, watermark, stream-static join
- Jinja2 template to generate the OBT SQL
- AUTO CDC, SCD Type 1 and Type 2
- Star schema

## Security Notes

- Secrets (connection strings, keys) are kept in `.env` and Databricks pipeline settings. They are not in the code.
- `.env` is listed in `.gitignore`. If a key is shown anywhere, regenerate it in the SAS policy page.
