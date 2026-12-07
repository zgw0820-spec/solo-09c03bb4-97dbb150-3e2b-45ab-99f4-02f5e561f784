FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY . /app

# All three services are FastAPI/uvicorn apps started with `python -m ...`.
# The compose file overrides the command per service.
EXPOSE 8000 8080 8081

CMD ["python", "-m", "app.main"]
