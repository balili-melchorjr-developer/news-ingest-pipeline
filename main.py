import os
import json
import uuid
import time
import logging
from datetime import datetime, timezone

import boto3
import requests
from botocore.exceptions import ClientError
from dotenv import load_dotenv

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

NEWS_API_KEY = os.environ["NEWS_API_KEY"]
NEWS_API_URL = "https://newsapi.org/v2/everything"

KINESIS_STREAM_NAME = os.environ["KINESIS_STREAM_NAME"]
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")

FETCH_QUERY = os.getenv("NEWS_QUERY", "technology OR finance OR markets")
FETCH_LANGUAGE = os.getenv("NEWS_LANGUAGE", "en")
FETCH_PAGE_SIZE = int(os.getenv("NEWS_PAGE_SIZE", "100"))   # max allowed by NewsAPI
POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "60"))


# ---------------------------------------------------------------------------
# NewsAPI client
# ---------------------------------------------------------------------------

def fetch_articles(from_time: str | None = None) -> list[dict]:

    params: dict = {
        "apiKey": NEWS_API_KEY,
        "q": FETCH_QUERY,
        "language": FETCH_LANGUAGE,
        "pageSize": FETCH_PAGE_SIZE,
        "sortBy": "publishedAt",
    }
    if from_time:
        params["from"] = from_time

    logger.info("Fetching articles from NewsAPI (from=%s)…", from_time or "beginning")
    response = requests.get(NEWS_API_URL, params=params, timeout=15)
    response.raise_for_status()

    data = response.json()
    if data.get("status") != "ok":
        raise ValueError(f"NewsAPI error: {data.get('message', 'unknown error')}")

    articles = data.get("articles", [])
    logger.info("Received %d article(s) from NewsAPI.", len(articles))
    return articles


# ---------------------------------------------------------------------------
# Data processing / validation
# ---------------------------------------------------------------------------

def transform_article(raw: dict, ingested_at: str) -> dict | None:

    title = (raw.get("title") or "").strip()
    url = (raw.get("url") or "").strip()

    # Skip removed / placeholder articles that NewsAPI sometimes returns
    if not title or title == "[Removed]" or not url:
        return None

    source_name = (raw.get("source") or {}).get("name") or "Unknown"
    author = (raw.get("author") or "").strip() or None
    content = (raw.get("content") or raw.get("description") or "").strip() or None
    published_at = raw.get("publishedAt") or None

    return {
        "article_id": str(uuid.uuid5(uuid.NAMESPACE_URL, url)),
        "source_name": source_name,
        "title": title,
        "content": content,
        "url": url,
        "author": author,
        "published_at": published_at,
        "ingested_at": ingested_at,
    }


def process_articles(raw_articles: list[dict]) -> list[dict]:

    ingested_at = datetime.now(timezone.utc).isoformat()
    processed, skipped = [], 0

    for raw in raw_articles:
        article = transform_article(raw, ingested_at)
        if article:
            processed.append(article)
        else:
            skipped += 1

    logger.info(
        "Processed %d article(s); skipped %d invalid/removed.",
        len(processed), skipped,
    )
    return processed


# ---------------------------------------------------------------------------
# Kinesis producer
# ---------------------------------------------------------------------------

def get_kinesis_client():
    """Return a boto3 Kinesis client, using env-supplied credentials if present."""
    kwargs = {"region_name": AWS_REGION}
    # Support explicit credential overrides (e.g. LocalStack / CI)
    if os.getenv("AWS_ENDPOINT_URL"):
        kwargs["endpoint_url"] = os.environ["AWS_ENDPOINT_URL"]
    return boto3.client("kinesis", **kwargs)


def put_records_to_kinesis(client, articles: list[dict]) -> None:

    if not articles:
        return

    # Kinesis PutRecords accepts at most 500 records per call
    BATCH_SIZE = 500

    for batch_start in range(0, len(articles), BATCH_SIZE):
        batch = articles[batch_start : batch_start + BATCH_SIZE]
        records = [
            {
                "Data": json.dumps(article).encode("utf-8"),
                "PartitionKey": article["article_id"],
            }
            for article in batch
        ]

        try:
            response = client.put_records(
                StreamName=KINESIS_STREAM_NAME,
                Records=records,
            )
        except ClientError as exc:
            logger.error("Kinesis PutRecords failed: %s", exc)
            raise

        failed = response.get("FailedRecordCount", 0)
        logger.info(
            "Sent batch of %d record(s) to Kinesis stream '%s'; %d failed.",
            len(batch), KINESIS_STREAM_NAME, failed,
        )

        if failed:
            # Log which records failed for debugging / retry logic
            for idx, rec in enumerate(response["Records"]):
                if "ErrorCode" in rec:
                    logger.warning(
                        "Record %d failed — %s: %s",
                        batch_start + idx,
                        rec["ErrorCode"],
                        rec.get("ErrorMessage"),
                    )


# ---------------------------------------------------------------------------
# Main polling loop
# ---------------------------------------------------------------------------

def run() -> None:

    kinesis = get_kinesis_client()
    last_published_at: str | None = None

    logger.info(
        "Pipeline started. Stream='%s', interval=%ds, query='%s'",
        KINESIS_STREAM_NAME, POLL_INTERVAL_SECONDS, FETCH_QUERY,
    )

    while True:
        try:
            raw_articles = fetch_articles(from_time=last_published_at)
            articles = process_articles(raw_articles)

            if articles:
                put_records_to_kinesis(kinesis, articles)

                # Advance the cursor to the latest published_at we've seen
                latest = max(
                    (a["published_at"] for a in articles if a["published_at"]),
                    default=None,
                )
                if latest:
                    last_published_at = latest
                    logger.info("Cursor advanced to: %s", last_published_at)
            else:
                logger.info("No new articles to send.")

        except requests.HTTPError as exc:
            logger.error("HTTP error fetching news: %s", exc)
        except ValueError as exc:
            logger.error("Data validation error: %s", exc)
        except ClientError as exc:
            logger.error("AWS error: %s", exc)
        except Exception as exc:  # pylint: disable=broad-except
            logger.exception("Unexpected error: %s", exc)

        logger.info("Sleeping for %d seconds…", POLL_INTERVAL_SECONDS)
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    run()