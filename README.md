# News Ingest Pipeline

This is a Python script that pulls news articles from [NewsAPI.org](https://newsapi.org/) every 60 seconds and sends them to an AWS Kinesis stream. That's basically it.

It runs in a loop, grabs the latest news, cleans up the data a bit, then pushes it to Kinesis so other services can pick it up from there.

---

## How it works

```
NewsAPI → fetch articles → clean the data → send to Kinesis → repeat
```

Every time it runs a cycle it does this:

1. Calls NewsAPI to get the latest articles
2. Skips any broken or removed articles
3. Formats each article into a clean JSON object
4. Sends them all to Kinesis in one batch
5. Waits 60 seconds, then does it all over again

It also keeps track of the last article timestamp it saw, so it doesn't keep re-sending the same articles on the next cycle.

---

## What each article looks like in Kinesis

When an article gets sent to Kinesis, it looks like this:

```json
{
  "article_id": "a unique ID based on the article URL",
  "source_name": "BBC News",
  "title": "Some headline here",
  "content": "The body of the article...",
  "url": "https://...",
  "author": "Jane Doe",
  "published_at": "2025-03-10T08:30:00Z",
  "ingested_at": "2025-03-10T08:31:05Z"
}
```

---

## What you need before running this

- **Python 3.12+** — [download here](https://www.python.org/downloads/)
- **A NewsAPI key** — free at [newsapi.org/register](https://newsapi.org/register)
- **An AWS Kinesis stream** — either a real one on AWS or a local one using LocalStack (see below)
- **Docker** — only if you want to run it in a container

---

## Setup

### 1. Clone the repo and set up your env file

```bash
git clone <repo-url>
cd news-ingest-pipeline

cp .env.example .env
```

Open `.env` and fill in your actual values:

```
NEWS_API_KEY=your_key_here
KINESIS_STREAM_NAME=aurora-news
AWS_ACCESS_KEY_ID=your_key
AWS_SECRET_ACCESS_KEY=your_secret
AWS_REGION=us-east-1
```

### 2. Install dependencies

```bash
pip install -r requirements.txt
```

### 3. Run it

```bash
python main.py
```

You should start seeing logs like this in your terminal:

```
[INFO] Fetching articles from NewsAPI...
[INFO] Received 100 article(s).
[INFO] Sent 98 record(s) to Kinesis. 0 failed.
[INFO] Sleeping for 60 seconds...
```

---

## Running with Docker

If you'd rather run it in a container:

```bash
# Build the image
docker build -t news-ingest-pipeline .

# Run it using your .env file
docker run --env-file .env news-ingest-pipeline
```

---

## Settings you can change

All settings go in your `.env` file.

| Variable | Required | Default | What it does |
|---|---|---|---|
| `NEWS_API_KEY` | ✅ | — | Your NewsAPI key |
| `KINESIS_STREAM_NAME` | ✅ | — | The Kinesis stream to write to |
| `AWS_REGION` | | `us-east-1` | AWS region |
| `AWS_ACCESS_KEY_ID` | | — | AWS access key |
| `AWS_SECRET_ACCESS_KEY` | | — | AWS secret key |
| `NEWS_QUERY` | | `technology OR finance OR markets` | What topics to search for |
| `NEWS_LANGUAGE` | | `en` | Language of articles |
| `NEWS_PAGE_SIZE` | | `100` | How many articles to fetch per call (max 100) |
| `POLL_INTERVAL_SECONDS` | | `60` | How often to run (in seconds) |
| `AWS_ENDPOINT_URL` | | — | Use this if you're running LocalStack locally |

---

## Testing locally with LocalStack (no real AWS needed)

[LocalStack](https://localstack.cloud/) lets you fake AWS services on your own machine for free. Useful for testing without needing a real AWS account.

```bash
# Start LocalStack
docker run --rm -p 4566:4566 localstack/localstack

# Create a local Kinesis stream
aws --endpoint-url=http://localhost:4566 kinesis create-stream \
    --stream-name aurora-news --shard-count 1

# Add this to your .env so the app points to LocalStack
AWS_ENDPOINT_URL=http://localhost:4566
```

Then just run `python main.py` as normal.

---

## Files in this project

```
news-ingest-pipeline/
├── main.py           # All the actual code
├── requirements.txt  # Python packages needed
├── Dockerfile        # For running in Docker
├── .env.example      # Copy this to .env and fill it in
└── README.md         # You're reading it
```
