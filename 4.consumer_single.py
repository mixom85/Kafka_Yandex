from confluent_kafka import Consumer
from confluent_kafka.serialization import StringDeserializer


# Настройка консьюмера
conf = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "group-1",
    "enable.auto.commit": True,  # автокоммит включен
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


# Чтение сообщений в  цикле
try:
    while True:
        # Получение сообщений
        msg = consumer.poll(0.1)

        if msg is None:
            continue
        if msg.error():
            print(f"Ошибка: {msg.error()}")
            continue

        key = string_deserializer(msg.key()) if msg.key() else None
        value = value = string_deserializer(msg.value()) if msg.value() else None
        print(f"Получено сообщение: {key=}, {value=}, offset={msg.offset()}")

except Exception as e:
    print(f"Критическая ошибка: {e}")
    raise

finally:
    consumer.close() 
