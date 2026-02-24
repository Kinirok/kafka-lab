import pandas as pd
import numpy as np
import os
from sklearn.datasets import make_classification
from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report
import joblib

print("Generating dataset")

X, y = make_classification(
    n_samples=500000,
    n_features=5,
    n_informative=4,
    n_redundant=1,
    n_classes=2,
    weights=[0.7, 0.3],
    random_state=42
)

df = pd.DataFrame(X, columns=['temperature', 'humidity', 'pressure', 'vibration', 'noise'])
df['temperature'] = df['temperature'] * 10 + 25  
df['humidity'] = (df['humidity'] + 2) * 20  #влажность
df['pressure'] = df['pressure'] * 50 + 1000  # давление 
df['vibration'] = np.abs(df['vibration']) * 2  # причина тряски?!
df['noise'] = np.abs(df['noise']) * 50  
df['fault'] = y  #  0 - норма, 1 - аномалия

df.to_csv('data/sensor_data.csv', index=False)
print(f"Complete: {len(df)} samples")
print(f"Class distribution:\n{df['fault'].value_counts()}")

print("\nModel training - Random Forest")
X_train, X_test, y_train, y_test = train_test_split(
    df[['temperature', 'humidity', 'pressure', 'vibration', 'noise']], 
    df['fault'], 
    test_size=0.2, 
    random_state=42
)

model = RandomForestClassifier(n_estimators=100, random_state=42)
model.fit(X_train, y_train)


y_pred = model.predict(X_test)
print("\nClassification report:")
print(classification_report(y_test, y_pred))


joblib.dump(model, 'data/model.pkl')
print("\nModel saved data/model.pkl")