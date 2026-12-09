FROM python:3.12-slim AS runtime
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY messaging ./messaging
COPY migrations ./migrations
RUN useradd --uid 10001 --create-home lab
USER 10001

FROM runtime AS tools
USER root
COPY requirements-dev.txt ./
RUN pip install --no-cache-dir -r requirements-dev.txt
COPY scripts ./scripts
COPY tests ./tests
USER 10001

FROM runtime
