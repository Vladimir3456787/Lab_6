FROM redis:7-alpine

# Оптимизация конфигурации Redis для использования в контейнере
RUN echo "maxmemory 512mb" >> /usr/local/etc/redis/redis.conf \
    && echo "maxmemory-policy allkeys-lru" >> /usr/local/etc/redis/redis.conf \
    && echo "save 900 1" >> /usr/local/etc/redis/redis.conf \
    && echo "save 300 10" >> /usr/local/etc/redis/redis.conf \
    && echo "save 60 10000" >> /usr/local/etc/redis/redis.conf

# Включаем AOF для durability
RUN echo "appendonly yes" >> /usr/local/etc/redis/redis.conf \
    && echo "appendfsync everysec" >> /usr/local/etc/redis/redis.conf

EXPOSE 6379

CMD ["redis-server", "/usr/local/etc/redis/redis.conf"]