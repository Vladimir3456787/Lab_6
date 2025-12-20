FROM python:3.11-slim

WORKDIR /app

# Устанавливаем зависимости
RUN pip install --no-cache-dir \
    fastapi \
    uvicorn \
    redis \
    kafka-python \
    pandas \
    scikit-learn \
    numpy

EXPOSE 8000

CMD ["uvicorn", "src.model_server:app", "--host", "0.0.0.0", "--port", "8000"]