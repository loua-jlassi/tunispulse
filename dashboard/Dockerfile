FROM python:3.11-slim

WORKDIR /workspace
COPY requirements-app.txt requirements-core.txt /tmp/
WORKDIR /tmp
RUN pip install --no-cache-dir -r /tmp/requirements-app.txt

WORKDIR /workspace
COPY common /workspace/common
COPY dashboard /workspace/dashboard
COPY models /workspace/models

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/workspace

EXPOSE 8501
CMD ["python", "-m", "streamlit", "run", "dashboard/app.py", "--server.address", "0.0.0.0", "--server.port", "8501", "--server.headless", "true", "--server.fileWatcherType", "none"]
