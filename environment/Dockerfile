FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY app/ /app/

# Deterministically materialize the synthetic v1 dispatch database and prove the
# baseline is a functionally correct system before any scaling work starts.
RUN python /app/data/seed_data.py /app/data/fleetscale.db && \
    pytest -q -p no:cacheprovider /app/tests_legacy

CMD ["/bin/bash"]
