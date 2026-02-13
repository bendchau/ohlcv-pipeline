FROM python:3.11-slim
WORKDIR /app
RUN apt-get update && apt-get install -y git
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . /app
RUN chmod +x /app/loop_live_ingest.py /app/loop_heal_gaps.py
