# consumer/consumer_kafka.py
import asyncio
import json
import os
import socket
import logging
from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOG = logging.getLogger("consumer")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "events")
GROUP_ID = os.getenv("KAFKA_GROUP", "group-1")
MAX_RETRIES = int(os.getenv("STARTUP_RETRIES", "12"))
RETRY_DELAY = float(os.getenv("RETRY_DELAY", "1.0"))

async def wait_for_broker_tcp(bootstrap: str, retries: int = 12, base_delay: float = 1.0):
    """
    Проверяем доступность брокера через простой TCP-connect.
    bootstrap: строка вида 'host:port' (больше вариантов не поддерживаем в этой функции).
    """
    # простая парсинг bootstrap (поддерживает single host:port)
    try:
        host, port_s = bootstrap.split(":", 1)
        port = int(port_s)
    except Exception:
        # Если формат нестандартный — сразу возвращаем (попытки будут при старте клиента)
        return

    backoff = base_delay
    for attempt in range(1, retries + 1):
        try:
            # блокирующий сокет в threadpool -> используем asyncio.to_thread для неблокир.
            def try_connect():
                with socket.create_connection((host, port), timeout=3):
                    return True
            await asyncio.to_thread(try_connect)
            # Если не бросило — соединение установлено
            return
        except (OSError, ConnectionRefusedError):
            # Not ready yet
            # print/log
            await asyncio.sleep(backoff)
            backoff = min(backoff * 1.5, 10.0)
    raise RuntimeError(f"Kafka broker {bootstrap} not reachable after {retries} attempts")

async def consume_loop():
    await wait_for_broker_tcp(BOOTSTRAP)
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id=GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest"
    )
    await consumer.start()
    LOG.info("Consumer started (group=%s, topic=%s)", GROUP_ID, TOPIC)
    try:
        async for msg in consumer:
            try:
                payload = json.loads(msg.value.decode())
            except Exception:
                LOG.exception("Failed to decode message at partition=%s offset=%s", msg.partition, msg.offset)
                # decide whether to commit or not; here — skip commit for retries
                continue

            LOG.info("got %s partition=%s offset=%s key=%s", payload, msg.partition, msg.offset, msg.key)
            # TODO: реальная обработка здесь (идемпотентность, бизнес-логика и т.д.)
            # После успешной обработки — коммитим оффсет:
            try:
                await consumer.commit()
            except Exception:
                LOG.exception("commit failed")
    finally:
        LOG.info("Stopping consumer...")
        await consumer.stop()

if __name__ == "__main__":
    try:
        asyncio.run(consume_loop())
    except KeyboardInterrupt:
        LOG.info("Consumer interrupted, exiting.")
