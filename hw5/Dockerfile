FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app app
COPY schemas schemas
COPY migrations migrations
COPY tests tests
ENV PYTHONUNBUFFERED=1
CMD ["uvicorn", "app.movie:app", "--host", "0.0.0.0", "--port", "8080"]
