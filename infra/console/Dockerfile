# Console DataPulse : FastAPI + docker CLI (copié depuis l'image officielle docker:cli) pour piloter les conteneurs.
FROM docker:27-cli AS dockercli

FROM python:3.11-slim
COPY --from=dockercli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=dockercli /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose
RUN docker --version && docker compose version
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py .
COPY static ./static
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --retries=5 CMD python -c "import urllib.request as u; u.urlopen('http://localhost:8080/console/api/me')"
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8080", "--workers", "1"]