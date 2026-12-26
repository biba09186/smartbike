FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY ge_validate.py .
ENTRYPOINT ["python", "-u", "/app/ge_validate.py"]
