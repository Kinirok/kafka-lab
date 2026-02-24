import json
import time
import random
import pandas as pd
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
import numpy as np
import time


class DataProducer:
    def __init__(self, bootstrap_servers):
        connection_attempts = 10
        while connection_attempts > 0:
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    acks='all',
                    retries=3
                )
                break
            except NoBrokersAvailable:
                connection_attempts -= 1
                time.sleep(5)

        self.df = pd.read_csv('data/sensor_data.csv')
        
    def send_data(self, topic='sensor-data'):
        for _, row in self.df.iterrows():
            data = row.to_dict()
            self.producer.send(topic, value=data)
            print(f"Sent: {data}")
            time.sleep(random.uniform(0.1, 0.5))
    def send_predicted(self, topic, data):
        self.producer.send(topic, value=data)
            
if __name__ == "__main__":
    producer = DataProducer(['kafka1:9092', 'kafka2:9093', 'kafka3:9094'])
    producer.send_data()