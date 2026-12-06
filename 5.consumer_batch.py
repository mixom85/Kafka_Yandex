from confluent_kafka import Consumer, KafkaError
from confluent_kafka.serialization import StringDeserializer


# Настройка консьюмера
conf = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "group-2",
    "enable.auto.commit": False,  # автокоммит отключен
    "auto.offset.reset": "earliest",
    # дополнительные параметры:
    "fetch.min.bytes": 1024,      # Ждать минимум 1 КБ данных
    "fetch.wait.max.ms": 1000,     # Не дольше 1000 мс
}
# Создание консьюмера
consumer = Consumer(conf)

# Подписка на топик
consumer.subscribe(["topic-yandex1"])

# Создание десериализатора
string_deserializer = StringDeserializer('utf_8')

BATCH_SIZE = 10

def proceess_message(msg):
    """Функция обработки сообщений"""
    key = string_deserializer(msg.key()) if msg.key() else None
    value = value = string_deserializer(msg.value()) if msg.value() else None
    print(f"  Обработано: key={key}, value={value}, offset={msg.offset()}")

try:
    while True:
        batch = []

        while len(batch) < BATCH_SIZE:
            msg = consumer.poll(0.1)
            if msg is None:
                break # Выход при отсутствии сообщений
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # Достигнут конец партиции
                    break
                print(f"Ошибка: {msg.error()}")
                continue
            batch.append(msg)

        if not batch:
            continue

        print(f"Получен батч из {len(batch)} сообщений ")

        for msg in batch:
            proceess_message(msg)

        consumer.commit(asynchronous=False)
        print(f"Коммит {len(batch)} сообщений")

except Exception as e:
    print(f"Критическая ошибка: {e}")
    raise

finally:
    consumer.close() 