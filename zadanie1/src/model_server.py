from fastapi import FastAPI, HTTPException
import pandas as pd
import numpy as np
import pickle
import redis
import json
from datetime import datetime, timedelta
from typing import List, Dict
import logging

app = FastAPI(title="ML Model Server")

# Кэширование в Redis
redis_client = redis.Redis(host='redis', port=6379, db=1)

# Загрузка модели (в реальности - из файла или MLFlow)
class DemandForecastModel:
    def __init__(self):
        self.model = self.load_model()
    
    def load_model(self):
        # Заглушка для модели
        # В реальности здесь была бы загрузка pickle или MLFlow модели
        return {"version": "1.0", "type": "demand_forecast"}
    
    def predict(self, features: pd.DataFrame) -> pd.Series:
        # Простая модель для примера
        # В реальности здесь было бы предсказание модели
        base_demand = 100
        seasonal_factor = 1 + 0.1 * np.sin(2 * np.pi * features['day_of_year'] / 365)
        price_effect = np.exp(-0.01 * features['price'])
        
        return base_demand * seasonal_factor * price_effect * (1 + features['trend'])

model = DemandForecastModel()

@app.get("/health")
async def health_check():
    return {"status": "healthy", "timestamp": datetime.utcnow().isoformat()}

@app.post("/predict")
async def predict_demand(request: Dict):
    """Прогнозирование спроса на продукты"""
    try:
        # Проверяем кэш
        cache_key = f"predict:{hash(str(request))}"
        cached_result = redis_client.get(cache_key)
        
        if cached_result:
            return json.loads(cached_result)
        
        # Подготовка данных
        df = pd.DataFrame([request])
        df['event_time'] = pd.to_datetime(df['event_time'])
        df['day_of_year'] = df['event_time'].dt.dayofyear
        df['price'] = df['price'].fillna(df['price'].mean())
        
        # Добавляем тренд (в реальности - из feature store)
        df['trend'] = 0.01  # Простой линейный тренд
        
        # Прогноз
        predictions = model.predict(df)
        
        result = {
            "predictions": predictions.tolist(),
            "model_version": model.model["version"],
            "timestamp": datetime.utcnow().isoformat()
        }
        
        # Кэшируем результат на 5 минут
        redis_client.setex(cache_key, 300, json.dumps(result))
        
        return result
        
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/features/{product_id}")
async def get_features(product_id: int):
    """Получение фичей из Feature Store"""
    features = redis_client.hgetall(f"product:{product_id}")
    
    if not features:
        # Если фичей нет, генерируем базовые
        features = {
            'avg_price': 100.0,
            'sales_count': 50,
            'last_updated': datetime.utcnow().isoformat()
        }
        redis_client.hset(f"product:{product_id}", mapping=features)
    
    return features

# Модель для tiering - снижение затрат на хранение
@app.post("/tiering/move_to_cold")
async def move_to_cold_storage(product_ids: List[int]):
    """Перемещение данных в холодное хранилище"""
    moved_count = 0
    
    for pid in product_ids:
        # Получаем данные из Redis
        data = redis_client.hgetall(f"product:{pid}")
        
        if data:
            # В реальности здесь была бы запись в S3 или другой cold storage
            # и удаление из Redis
            redis_client.delete(f"product:{pid}")
            moved_count += 1
    
    return {
        "moved_count": moved_count,
        "storage_saved_mb": moved_count * 0.1,  # Примерная экономия
        "timestamp": datetime.utcnow().isoformat()
    }