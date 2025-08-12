# producer_kafka.py (исправлённый)
import asyncio
import json
import os
import logging
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError, KafkaConnectionError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOG = logging.getLogger("producer")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")  # в контейнере — kafka:9092, на хосте — localhost:9092
TOPIC = os.getenv("KAFKA_TOPIC", "events")
SEND_INTERVAL = float(os.getenv("SEND_INTERVAL", "5.0"))
STARTUP_RETRIES = int(os.getenv("STARTUP_RETRIES", "12"))
STARTUP_RETRY_DELAY = float(os.getenv("STARTUP_RETRY_DELAY", "1.0"))

async def wait_for_broker(bootstrap, retries=STARTUP_RETRIES):
    backoff = STARTUP_RETRY_DELAY
    for attempt in range(1, retries + 1):
        try:
            p = AIOKafkaProducer(bootstrap_servers=bootstrap)
            await p.start()
            await p.stop()
            LOG.info("Kafka broker is reachable (%s)", bootstrap)
            return
        except KafkaConnectionError:
            LOG.warning("Kafka not ready (%s) — attempt %d/%d", bootstrap, attempt, retries)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 1.5, 10.0)
    raise RuntimeError(f"Kafka not reachable after {retries} attempts")

async def safe_send(producer: AIOKafkaProducer, topic: str, value: bytes, key: bytes | None = None,
                    max_attempts: int = 3):
    """Отправляем с несколькими попытками и экспоненциальным бэкоффом на уровне приложения."""
    attempt = 0
    backoff = 0.5
    while attempt < max_attempts:
        attempt += 1
        try:
            await producer.send_and_wait(topic, value, key=key)
            return
        except KafkaError as exc:
            LOG.warning("Send failed (attempt %d/%d): %s", attempt, max_attempts, exc)
            if attempt >= max_attempts:
                LOG.exception("Message permanently failed after %d attempts", max_attempts)
                raise
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 10.0)

async def produce_loop():
    await wait_for_broker(BOOTSTRAP)
    # НЕТ retries в конструкторе — убрали retries=...
    producer = AIOKafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all")
    await producer.start()
    LOG.info("Producer started (bootstrap=%s)", BOOTSTRAP)
    try:
        counter = 1
        while True:
            payload = {"type": "order.created", "order_id": counter}
            value = json.dumps(payload).encode()
            key = f"order-{payload['order_id']}".encode()
            try:
                await safe_send(producer, TOPIC, value, key=key, max_attempts=3)
                LOG.info("sent: %s", payload)
            except Exception:
                # тут можно делать компенсирующие действия/логирование/отправку в DLQ
                LOG.error("Failed to deliver message: %s", payload)
            counter += 1
            await asyncio.sleep(SEND_INTERVAL)
    finally:
        LOG.info("Stopping producer...")
        await producer.stop()

if __name__ == "__main__":
    try:
        asyncio.run(produce_loop())
    except KeyboardInterrupt:
        LOG.info("Producer interrupted, exiting.")
