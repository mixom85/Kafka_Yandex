from confluent_kafka import Producer
from confluent_kafka.serialization import StringSerializer


# Конфигурация продюсера – адрес сервера
conf = {
    "bootstrap.servers": "localhost:9092",
    "acks": "all",            # Подтверждение доставки
    "batch.size": 1024,       # Размер батча в байтах
    "linger.ms": 5000,        # Ждём до 5 сек для накопления батча
    "retries": "3",           # Кол-во повторных отправок
} 
# Создание продюсера
producer = Producer(conf)

# Создание сериализатора
string_serializer = StringSerializer('utf_8')

def delivery_report(err, msg):
    """ функция для выведения ошибок """
    if err is not None:
        print(f"Ошибка доставки: {err}")
    else:
        print(f"Сообщение доставлено в {msg.topic()} [{msg.partition()}]")

for i in range (22):
# Отправка 22 подобных сообщений
    key_str = f"key-{i % 3 + 1}"  # 3 разных ключа для распределения по 3 партициям
    value_str = f"message-test-{i}"

    producer.produce(
        topic="topic-yandex1",
        key=string_serializer(key_str),       
        value=string_serializer(value_str),  
        callback=delivery_report,
    )
    print(f"Сообщение {i+1}: {value_str}")
    
# Ожидание завершения отправки всех сообщений
remaining = producer.flush(timeout=10)
if remaining > 0:
    print(f"ВНИМАНИЕ: {remaining} сообщений не удалось доставить за 10 секунд")
else:
    print("Все сообщения успешно доставлены")