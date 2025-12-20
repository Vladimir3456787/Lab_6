import json
import time
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer
import redis
import numpy as np
from dataclasses import dataclass
from typing import Dict, List, Optional
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@dataclass
class Event:
    event_time: str
    event_type: str
    product_id: int
    category_id: int
    category_code: Optional[str]
    brand: Optional[str]
    price: float
    user_id: int
    user_session: str
    
class AnomalyDetector:
    def __init__(self, kafka_bootstrap: str = 'kafka:9092', redis_host: str = 'redis'):
        self.consumer = KafkaConsumer(
            'user-events',
            bootstrap_servers=kafka_bootstrap,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            auto_offset_reset='latest',
            enable_auto_commit=True
        )
        
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap,
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )
        
        self.redis = redis.Redis(host=redis_host, port=6379, db=0)
        
        # Статистика для обнаружения аномалий
        self.price_stats: Dict[int, Dict] = {}  # product_id -> {mean, std, count}
        self.category_stats: Dict[int, Dict] = {}  # category_id -> stats
        
    def update_stats(self, event: Event):
        """Обновление статистики в реальном времени"""
        # Обновляем статистику по продукту
        if event.product_id not in self.price_stats:
            self.price_stats[event.product_id] = {
                'sum': event.price,
                'sum_sq': event.price ** 2,
                'count': 1,
                'last_update': time.time()
            }
        else:
            stats = self.price_stats[event.product_id]
            stats['sum'] += event.price
            stats['sum_sq'] += event.price ** 2
            stats['count'] += 1
            stats['last_update'] = time.time()
            
        # Сохраняем в Redis для других сервисов
        redis_key = f"stats:product:{event.product_id}"
        self.redis.hset(redis_key, mapping={
            'mean': stats['sum'] / stats['count'],
            'count': stats['count'],
            'last_price': event.price
        })
        self.redis.expire(redis_key, 3600)  # TTL 1 час
        
    def detect_price_anomaly(self, event: Event) -> bool:
        """Обнаружение аномалий в цене"""
        if event.product_id not in self.price_stats:
            return False
            
        stats = self.price_stats[event.product_id]
        if stats['count'] < 10:  # Нужно минимум 10 наблюдений
            return False
            
        mean = stats['sum'] / stats['count']
        variance = (stats['sum_sq'] / stats['count']) - (mean ** 2)
        std = np.sqrt(variance) if variance > 0 else 0
        
        # Аномалия: цена отклоняется более чем на 3 сигмы
        z_score = abs(event.price - mean) / std if std > 0 else 0
        
        is_anomaly = z_score > 3.0 and std > 0
        
        if is_anomaly:
            logger.warning(f"Ценовая аномалия обнаружена: product_id={event.product_id}, "
                          f"price={event.price}, mean={mean:.2f}, z_score={z_score:.2f}")
            
            # Отправляем алерт
            alert = {
                'timestamp': datetime.utcnow().isoformat(),
                'type': 'price_anomaly',
                'product_id': event.product_id,
                'price': event.price,
                'expected_price': mean,
                'z_score': z_score,
                'user_session': event.user_session
            }
            self.producer.send('alerts', alert)
            
        return is_anomaly
    
    def process_event(self, event_data: Dict) -> Dict:
        """Обработка одного события с измерением задержки"""
        start_time = time.time()
        
        try:
            event = Event(**event_data)
            
            # Обновление статистики
            self.update_stats(event)
            
            # Обнаружение аномалий
            anomaly_detected = self.detect_price_anomaly(event)
            
            processing_time = (time.time() - start_time) * 1000  # в миллисекундах
            
            # Проверка SLA (задержка < 100 мс)
            if processing_time > 100:
                logger.error(f"Нарушение SLA: обработка заняла {processing_time:.2f} мс")
            
            return {
                'event_id': event.product_id,
                'processing_time_ms': processing_time,
                'anomaly_detected': anomaly_detected,
                'timestamp': datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            logger.error(f"Ошибка обработки события: {e}")
            return {'error': str(e)}
    
    def run(self):
        """Основной цикл обработки событий"""
        logger.info("Запуск детектора аномалий...")
        
        for message in self.consumer:
            try:
                result = self.process_event(message.value)
                
                # Мониторинг производительности
                if 'processing_time_ms' in result:
                    processing_time = result['processing_time_ms']
                    
                    # Сохраняем метрики в Redis для мониторинга
                    self.redis.lpush('metrics:processing_times', processing_time)
                    self.redis.ltrim('metrics:processing_times', 0, 99)  # Храним последние 100 значений
                    
                    # Проверяем доступность (SLA 99.8%)
                    if processing_time < 1000:  # Считаем успешной обработкой < 1 секунды
                        self.redis.incr('metrics:successful_processing')
                    else:
                        self.redis.incr('metrics:failed_processing')
                        
            except Exception as e:
                logger.error(f"Критическая ошибка в цикле обработки: {e}")

if __name__ == "__main__":
    detector = AnomalyDetector()
    detector.run()