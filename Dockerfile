FROM python:3.11-slim
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY bot.py matroska.py media_headers.py metadata.py progress.py editor.py fleet.py media_pool.py live_status.py status_ui.py status_transport.py ./
ENV DATA_DIR=/data
VOLUME /data
CMD ["python", "-u", "bot.py"]
