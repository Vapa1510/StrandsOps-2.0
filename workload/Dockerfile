FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY worker.py .
COPY order_generator.py .

RUN useradd --create-home --shell /bin/bash appuser
USER appuser

CMD ["python", "worker.py"]
