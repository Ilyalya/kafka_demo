# Kafka Demo

## Описание

Демо-проект для работы с Apache Kafka в режиме KRaft (без ZooKeeper).  
Включает producer и consumer на Python с использованием `aiokafka`.  
Реализованы интеграционные тесты с использованием `pytest` и `testcontainers.kafka` для автоматического поднятия Kafka в контейнере и проверки отправки и приёма сообщений.  
В Docker Compose настроен запуск Kafka и Kafka UI для удобного мониторинга.

---

## Что реализовано

- Docker Compose для запуска Kafka KRaft (без ZooKeeper) и Kafka UI
- Producer на Python с `aiokafka` (асинхронный)
- Consumer на Python с `aiokafka` (асинхронный)
- Интеграционный тест:
  - Поднимает Kafka-контейнер
  - Создаёт топик через `AIOKafkaAdminClient`
  - Producer отправляет сообщение с гарантией доставки
  - Consumer читает сообщение и проверяет содержимое
- Использование `testcontainers` для запуска Kafka в тестах без ручного поднятия брокера

---

## Запуск

### Локально

1. Запустить Kafka и UI:
```bash
docker-compose up -d
```
Запустить producer:
```bash
python producer_kafka.py
```
Запустить consumer:
```bash
python consumer_kafka.py
```
Kafka UI будет доступен по адресу: http://localhost:8080

Тесты
Установить зависимости:
```bash
pip install -r requirements-dev.txt
```

Запустить тесты:
```bash
pytest -q kafka-demo/tests/test_kafka_integration.py
```
Требования

Python 3.8+

Docker

pip зависимости из requirements-dev.txt
