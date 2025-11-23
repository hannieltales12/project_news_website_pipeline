import re


class TheguardianPackage:

    BASE_URL = "https://www.theguardian.com/international"

    # Regex que detecta artigo real do Guardian
    ARTICLE_PATTERN = re.compile(
        r"https://www\.theguardian\.com/[a-zA-Z0-9-]+/\d{4}/\w+/\d{1,2}/.+"
    )

    HEADERS = {"User-Agent": "news-pipeline/1.0"}

    PROJECT_ID = 'news-website-etl'
    DATASET_ID = 'news_dataset'
    TABLE_ID = 'articles'
