FROM python:3.12-slim-bookworm
RUN pip install --no-cache-dir solace-pubsubplus && useradd -u 1000 -m app
WORKDIR /app
COPY tfms_service.py airports.py ./
USER 1000
CMD ["python", "-u", "tfms_service.py"]
