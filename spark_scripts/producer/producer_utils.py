from kafka import KafkaProducer
import json


topic = 'stock_data'


def producer_init():

    producer = KafkaProducer(
        bootstrap_servers='kafka:29092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    return producer



