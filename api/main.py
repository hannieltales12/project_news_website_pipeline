import os
from datetime import datetime
from typing import List, Optional

from fastapi import FastAPI, Query, HTTPException
from pydantic import BaseModel
from google.cloud import bigquery

# Force values from environment variables, but in the construction i use defaults
PROJECT_ID = os.getenv("GCP_PROJECT_ID", "news-website-etl")
DATASET_ID = os.getenv("BIGQUERY_DATASET", "news_dataset")
TABLE_ID = os.getenv("BIGQUERY_TABLE", "articles")

if not PROJECT_ID:
    raise RuntimeError("Env var GCP_PROJECT_ID not set")

TABLE_FQN = f"{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}"

client = bigquery.Client(project=PROJECT_ID)


# -----------------------------
# Models
# -----------------------------
class Article(BaseModel):
    url: str
    title: str
    author: Optional[str] = None
    published_at: Optional[datetime] = None
    content: str
    source: str


app = FastAPI(title="News Search API", version="1.0.0")


# -----------------------------
# Endpoints
# -----------------------------
@app.get("/health")
async def health():
    """Healthcheck simples."""
    return {"status": "ok"}


@app.get("/search", response_model=List[Article])
async def search_articles(
    query: str = Query(..., min_length=1, description="Termo de busca"),
    limit: int = Query(
        20, ge=1, le=100, description="Número máximo de resultados"
    ),
):
    """
    Busca artigos por palavra-chave em title e content.
    """

    sql = f"""
        SELECT
            url,
            title,
            author,
            published_at,
            content,
            source
        FROM `{TABLE_FQN}`
        WHERE (
            LOWER(title)   LIKE LOWER(@pattern) OR
            LOWER(content) LIKE LOWER(@pattern)
        )
        ORDER BY published_at DESC
        LIMIT @limit
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("pattern", "STRING", f"%{query}%"),
            bigquery.ScalarQueryParameter("limit", "INT64", limit),
        ]
    )

    try:
        query_job = client.query(sql, job_config=job_config)
        rows = list(query_job.result())
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    articles: List[Article] = []
    for r in rows:
        articles.append(
            Article(
                url=r.get("url"),
                title=r.get("title"),
                author=r.get("author"),
                published_at=r.get("published_at"),
                content=r.get("content"),
                source=r.get("source"),
            )
        )

    return articles
