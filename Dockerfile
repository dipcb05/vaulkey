FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY pyproject.toml README.md /app/
COPY vaulkey /app/vaulkey
COPY sdk /app/sdk
RUN pip install --no-cache-dir .

EXPOSE 8000
CMD ["python", "-m", "vaulkey"]
