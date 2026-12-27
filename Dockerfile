FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY sniper_engine.py .

# Mount a persistent volume at /data so since_id, replies, and rotated OAuth tokens survive restarts
ENV SNIPER_DB_PATH=/data/sniper_state.db
ENV PYTHONUNBUFFERED=1

CMD ["python", "sniper_engine.py"]
