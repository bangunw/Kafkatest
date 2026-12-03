FROM python:3.12-slim
WORKDIR /app
COPY requirement.txt .
RUN pip install --no-cache-dir -r requirement.txt
COPY config.py finance_service.py academic_service.py ./
ENV PYTHONUNBUFFERED=1
