FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 BIND=0.0.0.0 DATA_DIR=/data COOKIE_SECURE=1
COPY budget_logger_public_v03_1.py /app/budget_logger_public_v03_1.py
CMD ["python", "/app/budget_logger_public_v03_1.py"]
