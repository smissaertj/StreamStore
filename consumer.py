import json
from confluent_kafka import Consumer


consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'order-tracker',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(consumer_config)
topics = ['orders']
consumer.subscribe(topics)

print(f"Consumer is running and subscribed to topics: {topics}")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Error: {msg.error()}")
            continue

        value = msg.value().decode('utf-8')
        order = json.loads(value)

        print(f"New Order {order['order_id']} Received:{order['item']} X {order['quantity']} from {order['user']}")
except KeyboardInterrupt:
    print('\nStopping Consumer...')
finally:
    consumer.close()
