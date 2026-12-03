FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PORT_RANGE=19000-19003 \
    BIND_HOST=127.0.0.1

WORKDIR /srv

# curl/jq let the executable API walkthroughs run *inside* the container via
# `docker compose exec allocator /srv/scripts/api-examples.sh`; bash is present
# in the slim base image.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl jq \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY scripts ./scripts
RUN chmod +x /srv/scripts/*.sh

EXPOSE 8000

# --loop asyncio is the default; a single uvicorn worker keeps the in-memory
# port pool and job state machine coherent.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
