# News Website Pipeline

This project implements a complete ETL pipeline for daily data from The Guardian's landing page.
*.\
For the construction, I opted for an ETL structure using Ariflow in Docker. Therefore, for extraction I use Request + BeautifulSoap + Readability. For data transformation, I use Spark and transform the data into Parquet. Subsequently, I load the data into a table in BigQuery on GCP.

As a bonus for the API, I opted to create a simple API using FastAPI, and only one query searching by keyword.

The readme file ends with some images of the project.

------------------------------------------------------------------------

## Project Structure

    project_news_website_pipeline/
    │
    ├── airflow/
    │   ├── dags/
    │   │   └── news_website_pipeline.py
    │   ├── plugins/
    │   ├── keys/                     # GCP Service Account (JSON)
    │   ├── .storage/                 # Landing + Raw layers
    │   ├── Dockerfile
    │   └── requirements.txt
    │
    ├── api/
    │   ├── main.py                   # FastAPI service
    │   ├── requirements.txt
    │   ├── credentials/              # GCP credentials for API
    │   └── Dockerfile
    │
    ├── spark/
    │   ├── Dockerfile
    │   └── docker-entrypoint.sh
    │
    ├── docker-compose.yml
    ├── .env
    └── README.md

------------------------------------------------------------------------

## Technologies Used

  Technology                        Purpose
  --------------------------------- ---------------------------------
  **Airflow**                       Pipeline orchestration
  **Spark**                         Data transformation (Raw layer)
  **BeautifulSoup + Readability**   Article content extraction
  **BigQuery**                      Analytical data warehouse
  **FastAPI**                       Search API for news
  **Docker + Docker Compose**       Infrastructure containerization
  **Python 3.11**                   Core implementation language

------------------------------------------------------------------------

## Pipeline Flow

### **1. Landing (Airflow)**

-   Fetches The Guardian homepage
-   Extracts article URLs via regex
-   Downloads each article
-   Cleans the content using:
    -   BeautifulSoup
    -   Readability
    -   JSON-LD metadata parsing (author, date, etc.)
-   Stores output in:

```{=html}
<!-- -->
```
    airflow/.storage/landing/{dag_id}/{execution_date}/articles.json

------------------------------------------------------------------------

### **2. Raw (Spark + Airflow)**

-   Loads the Landing JSON file(s)
-   Converts data into Parquet
-   Saves to:

```{=html}
<!-- -->
```
    airflow/.storage/raw/{dag_id}/{execution_date}/*.parquet

------------------------------------------------------------------------

### **3. Load (BigQuery + Airflow)**

-   Reads Parquet files
-   Loads them into BigQuery table:

```{=html}
<!-- -->
```
    {GCP_PROJECT_ID}.news_dataset.articles

Properties: - Autodetect schema enabled - Incremental appends
(`WRITE_APPEND`)

------------------------------------------------------------------------

### **4. API (FastAPI + BigQuery)**

Main endpoint:

    GET /search?query=africa&limit=10

-   Searches across `title` and `content`
-   Sorts by `published_at`
-   Returns structured JSON articles

Other endpoints:

    /health
    /docs
    /redoc

------------------------------------------------------------------------

## Resorces

### Airflow
![Airflow](resources/airflow.png)

### Docker
![Docker Services](resources/docker.png)

### API
![API](resources/api.png)

### Big Query
![Big Query](resources/bigquery-gcp.png)