from readability import Document
from bs4 import BeautifulSoup

import requests
import os
import json
import time
import re
from pathlib import Path


from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults

from news_website_pipeline.tools.const.theguardian_package import (
    TheguardianPackage,
)


class LandingNewsTheguardianTask(BaseOperator):
    @apply_defaults
    def __init__(self, **kwargs):
        super().__init__(**kwargs)

    def execute(
        self,
        context,
    ) -> None:
        """
        Method responsible for extracting the the list of articles from The Guardian landing page website
        And saving it in the landing layer in JSON format

        Raises:
            Exception:
                1. If the request is not successful;
                2. If the data is empty;
                3. If there is an error saving the data;
        """

        self.log.info("Starting landing extract for The Guardian")

        articles_news_list = self._extract_articles_list(
            TheguardianPackage.BASE_URL,
            TheguardianPackage.HEADERS,
            TheguardianPackage.ARTICLE_PATTERN,
        )

        if not articles_news_list:
            raise Exception("No articles found on landing page")

        self.log.info("Found %d article URLs", len(articles_news_list))

        max_articles = getattr(TheguardianPackage, "MAX_ARTICLES", 50)
        articles_news_list = articles_news_list[:max_articles]

        articles_news_data = []
        errors = 0

        for url in articles_news_list:
            try:
                article_data = self._extract_news_website(
                    url,
                    TheguardianPackage.HEADERS,
                )
                if article_data:
                    articles_news_data.append(article_data)
            except Exception as e:
                errors += 1
                self.log.warning(
                    "Error processing url=%s: %s", url, e, exc_info=True
                )
            time.sleep(1)

        self.log.info(
            "Finished extracting articles. Success=%d | Failed=%d",
            len(articles_news_data),
            errors,
        )

        dag_id = context["dag"].dag_id
        execution_date = context["ds_nodash"]

        self._save_data(articles_news_data, dag_id, execution_date)

    def _extract_articles_list(
        self, base_url: str, headers: dict, article_pattern: re.Pattern
    ) -> list:
        """
        Make a request to the The Guardian wewbsite, and extract the list of urls of articles

        Args:
            base_url (str): Base URL of the website
            headers (dict): Headers for request
            article_pattern (re.Pattern): Regex pattern to identify valid articles

        Returns:
            list: List of article URLs
        """

        self.log.info("Making a request to The Guardian website")

        response = requests.get(base_url, headers=headers, timeout=10)
        response.raise_for_status()

        soup = BeautifulSoup(response.text, "html.parser")

        links = set()

        for a in soup.select("a[href]"):
            href = a["href"]

            # Filter for exact articles (year/month/day/slug)
            if article_pattern.match(href):
                links.add(href)

        return sorted(links)

    def _extract_news_website(self, url: str, headers: dict) -> dict:
        """Make a request to a news website and extract the news

        Args:
            url (str): URL of the news website
            headers (dict): Headers for request

        Returns:
            dict: Extracted news data
        """

        self.log.info(f"Making a request to {url}")

        response_article = requests.get(url, headers=headers, timeout=10)
        response_article.raise_for_status()

        # Readability extracts the main content of the news article
        doc = Document(response_article.text)
        cleaned_html = doc.summary()
        title = doc.short_title()

        soup = BeautifulSoup(cleaned_html, "html.parser")
        text = soup.get_text("\n", strip=True)

        full_soup = BeautifulSoup(response_article.text, "html.parser")

        ld_json_blocks = full_soup.find_all(
            "script", {"type": "application/ld+json"}
        )
        author_name = None
        published_at = None

        for block in ld_json_blocks:
            try:
                data = json.loads(block.string)
            except Exception:
                continue

            # May be a list or a single object
            if isinstance(data, list):
                for item in data:
                    if item.get("@type") == "NewsArticle":
                        # autor
                        authors = item.get("author")
                        if isinstance(authors, list) and len(authors) > 0:
                            author_name = authors[0].get("name")

                        published_at = item.get("datePublished")

            elif isinstance(data, dict):
                if data.get("@type") == "NewsArticle":
                    authors = data.get("author")
                    if isinstance(authors, list) and len(authors) > 0:
                        author_name = authors[0].get("name")

                    published_at = data.get("datePublished")

        if not author_name:
            meta_author = full_soup.find("meta", {"name": "author"})
            author_name = meta_author["content"] if meta_author else None

        if not published_at:
            meta_pub = full_soup.find(
                "meta", {"property": "article:published_time"}
            )
            published_at = meta_pub["content"] if meta_pub else None

        return {
            "url": url,
            "title": title,
            "author": author_name,
            "published_at": published_at,
            "content": text,
            "source": "theguardian",
        }

    def _save_data(self, data: list, dag_id: str, execution_date: str) -> None:
        """
        Save the data in a JSON file

        Args:
            data (list): List of articles data
            dag_id (str): Dag id for pipeline
            execution_date (str): Execution date for versioning
        """

        try:
            base_dir = (
                Path("/opt/airflow/.storage/landing") / dag_id / execution_date
            )
            base_dir.mkdir(parents=True, exist_ok=True)

            json_path = base_dir / "articles.json"

            with json_path.open("w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)

            self.log.info("Data saved in: %s", json_path)

        except Exception as e:
            raise Exception(f"Error saving data: {e}")
