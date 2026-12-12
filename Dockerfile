FROM python:3.12-slim
ENV OMP_NUM_THREADS=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src ./src
COPY schemas ./schemas
COPY models ./models
ENV PYTHONUNBUFFERED=1
CMD ["python", "src/consumer.py"]
