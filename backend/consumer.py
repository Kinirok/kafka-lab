import json
import pandas as pd
import numpy as np
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from producer import DataProducer
from sklearn.ensemble import RandomForestClassifier
import joblib
from collections import deque
import threading
import time

class DataConsumer:
    def __init__(self, bootstrap_servers, topic='sensor-data', output_topic='processed-data'):
        connection_attempts = 10
        while connection_attempts > 0:
            try:
                self.consumer = KafkaConsumer(
                    topic,
                    bootstrap_servers=bootstrap_servers,
                    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
                    auto_offset_reset='earliest',
                    enable_auto_commit=True,
                    group_id='sensor-group'
                )
                break
            except NoBrokersAvailable:
                connection_attempts -= 1
                time.sleep(5)
        self.producer = DataProducer(bootstrap_servers)
        self.output_topic = output_topic
        self.model = joblib.load('data/model.pkl')
        self.buffer = deque(maxlen=100)
        
    def process_data(self):
        for message in self.consumer:
            data = message.value
            features = np.array([[data['temperature'], data['humidity'], 
                                data['pressure'], data['vibration'], data["noise"]]])
            prediction = self.model.predict(features)[0]
            data['prediction'] = int(prediction)
            self.buffer.append(data)
            self.producer.send_predicted(self.output_topic, data)
            print(f"Processed: {data}")

if __name__ == "__main__":
    
    consumer = DataConsumer(['kafka1:9092', 'kafka2:9093', 'kafka3:9094'])
    consumer.process_data()