import json

from kafka import KafkaConsumer

KAFKA_TOPIC = 'click_stream'
KAFKA_SERVER = 'localhost:9092'

def start_consumer():
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=[KAFKA_SERVER],
        auto_offset_reset='latest',
        enable_auto_commit=True,
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )

    print(f"Listening to topic '{KAFKA_TOPIC}'...")

    try:
        for message in consumer:
            event = message.value
            print(f"Received: {event.get('event_type')} at {event.get('event_time')}")
    except KeyboardInterrupt:
        print("Stopped consumer.")

if __name__ == '__main__':
    start_consumer()