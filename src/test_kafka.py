from confluent_kafka import Producer, Consumer, KafkaException
import time

# Test Producer
producer = Producer({'bootstrap.servers': 'localhost:9092'})
producer.produce('test-topic', key='key1', value='Hello Kafka!')
producer.flush()
print("Message produced to 'test-topic'")

# Test Consumer
consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'test-group',
    'auto.offset.reset': 'earliest'
})
consumer.subscribe(['test-topic'])
msg = consumer.poll(timeout=5.0)
if msg is None:
    print("No message received (maybe timing or topic empty)")
elif msg.error():
    raise KafkaException(msg.error())
else:
    print(f"Received: {msg.value().decode('utf-8')}")
consumer.close()