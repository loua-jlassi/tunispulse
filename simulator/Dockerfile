FROM python:3.11-slim

WORKDIR /workspace
COPY requirements-core.txt /tmp/requirements-core.txt
RUN pip install --no-cache-dir -r /tmp/requirements-core.txt

COPY common /workspace/common
COPY simulator /workspace/simulator

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/workspace

CMD ["python", "-u", "simulator/main.py"]
