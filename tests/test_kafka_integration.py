import json
import asyncio
import pytest
from testcontainers.kafka import KafkaContainer
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

@pytest.mark.asyncio
async def test_kafka_produce_consume():
    """
    Поднимает Kafka-контейнер, создаёт топик через AdminClient,
    отправляет сообщение и читает его с таймаутом.
    """
    topic = "test_events"

    with KafkaContainer() as kafka:
        bootstrap = kafka.get_bootstrap_server()

        # 1) Создаём топик явно (полезно если auto.create.topics отключён)
        admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
        await admin.start()
        try:
            new_topic = NewTopic(name=topic, num_partitions=1, replication_factor=1)
            try:
                await admin.create_topics([new_topic])
            except Exception:
                # игнорируем, если топик уже существует / transient errors
                pass
        finally:
            # <-- исправлено: используем close(), а не stop()
            await admin.close()

        # 2) Запускаем consumer
        consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=bootstrap,
            group_id="test-group",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        await consumer.start()

        # 3) Запускаем producer
        producer = AIOKafkaProducer(bootstrap_servers=bootstrap, acks="all")
        await producer.start()

        try:
            # Отправляем сообщение
            payload = {"type": "order.created", "order_id": 123}
            await producer.send_and_wait(topic, json.dumps(payload).encode())

            # 4) Ждём первое сообщение у consumer с таймаутом
            try:
                msg = await asyncio.wait_for(consumer.__anext__(), timeout=10.0)
            except asyncio.TimeoutError:
                pytest.fail("Consumer did not receive message within timeout")

            data = json.loads(msg.value.decode())
            assert data["order_id"] == 123
        finally:
            # корректно останавливаем клиенты
            await producer.stop()
            await consumer.stop()
