FROM python:3.12-alpine
WORKDIR /app
ENV PYTHONUNBUFFERED=1
COPY app.py /app/app.py
CMD ["python3", "/app/app.py"]
