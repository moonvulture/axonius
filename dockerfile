FROM python:3.11-slim

WORKDIR /app

RUN useradd -m appuser

USER appuser 

COPY --chown=appuser:appuser requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY --chown=appuser:appuser . /app

CMD ["python", "src/main.py"]