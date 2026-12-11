# Karar servisi (docs/contracts.md Bölüm 9)
FROM python:3.11-slim
WORKDIR /app/controller
COPY requirements.txt .
RUN pip install --no-cache-dir --default-timeout=300 --retries 10 -r requirements.txt
COPY logic.py service.py ./
CMD ["python", "-u", "service.py"]