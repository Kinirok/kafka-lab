import streamlit as st
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import time
import random
import json 
import numpy as np
from datetime import datetime
from kafka import KafkaConsumer

st.set_page_config(
    page_title="Sensor Monitoring System",
    layout="wide"
)

st.title("Мониторинг сенсоров")
st.markdown("---")



@st.cache_resource
def get_consumer():
    bootstrap_servers = ['kafka1:9092', 'kafka2:9093', 'kafka3:9094']
    config = {
        'bootstrap_servers': bootstrap_servers,
        'value_deserializer': lambda m: json.loads(m.decode('utf-8')),
        'auto_offset_reset': 'earliest'
    }
    
    # инициализируем наши топики
    proc_cons = KafkaConsumer('processed-data', group_id="streamlit", **config)
    return proc_cons

proc_cons = get_consumer()


if 'data_history' not in st.session_state:
    np.random.seed(42)
    n_samples = 100
    test_data = {
        'temperature': np.random.normal(25, 5, n_samples),
        'humidity': np.random.normal(50, 15, n_samples),
        'pressure': np.random.normal(1013, 20, n_samples),
        'vibration': np.random.exponential(0.5, n_samples),
        'noise': np.random.normal(30, 10, n_samples),
        'prediction': np.random.choice([0, 1], n_samples, p=[0.7, 0.3]),
        'timestamp': [datetime.now() - pd.Timedelta(seconds=i) for i in range(n_samples)]
    }
    st.session_state.data_history = pd.DataFrame(test_data)
    st.session_state.data_history = st.session_state.data_history.iloc[::-1].reset_index(drop=True)

if 'running' not in st.session_state:
    st.session_state.running = True


def process_data():
    for message in proc_cons:
        data = message.value
        new_row = pd.DataFrame([data])
        st.session_state.data_history = pd.concat([
                st.session_state.data_history, 
                new_row
        ]).tail(100)
window_size = 100

df_display = st.session_state.data_history.tail(window_size)

st.subheader("Текущие показатели")
cols = st.columns(5)
metrics = [
    ("Температура", "temperature", "C", "red"),
    ("Влажность", "humidity", "%", "blue"),
    ("Давление", "pressure", "hPa", "green"),
    ("Вибрация", "vibration", "mm/s", "orange"),
    ("Шум", "noise", "dB", "purple")
]

for i, (label, col_name, unit, color) in enumerate(metrics):
    with cols[i]:
        current = df_display[col_name].iloc[-1] if not df_display.empty else 0
        prev = df_display[col_name].iloc[-2] if len(df_display) > 1 else current
        delta = current - prev
        st.metric(label, f"{current:.1f}{unit}", f"{delta:.1f}")

st.subheader("Статус")
if not df_display.empty:
    last_pred = df_display['prediction'].iloc[-1]
    anomaly_rate = df_display['prediction'].mean() * 100
    
    status_cols = st.columns(3)
    with status_cols[0]:
        if last_pred == 1:
            st.error("Аномалия")
        else:
            st.success("Норма")
    
    with status_cols[1]:
        st.metric("Аномалий обнаружено", f"{df_display['prediction'].sum()}")
    
    with status_cols[2]:
        st.metric("Процент аномалий", f"{anomaly_rate:.1f}%")


st.markdown("---")
st.subheader("Графики")


fig = make_subplots(
    rows=3, cols=2,
    subplot_titles=('Температура (C)', 'Влажность (%)', 'Давление (hPa)',
                   'Вибрация (mm/s)', 'Шум (dB)', 'Обнаружение аномалий'),
    vertical_spacing=0.12,
    horizontal_spacing=0.1
)


fig.add_trace(
    go.Scatter(
        y=df_display['temperature'],
        mode='lines+markers',
        name='Температура',
        line=dict(color='red', width=2),
        marker=dict(size=4)
    ),
    row=1, col=1
)

fig.add_trace(
    go.Scatter(
        y=df_display['humidity'],
        mode='lines+markers',
        name='Влажность',
        line=dict(color='blue', width=2),
        marker=dict(size=4)
    ),
    row=1, col=2
)

fig.add_trace(
    go.Scatter(
        y=df_display['pressure'],
        mode='lines+markers',
        name='Давление',
        line=dict(color='green', width=2),
        marker=dict(size=4)
    ),
    row=2, col=1
)

fig.add_trace(
    go.Scatter(
        y=df_display['vibration'],
        mode='lines+markers',
        name='Вибрация',
        line=dict(color='orange', width=2),
        marker=dict(size=4)
    ),
    row=2, col=2
)

fig.add_trace(
    go.Scatter(
        y=df_display['noise'],
        mode='lines+markers',
        name='Шум',
        line=dict(color='purple', width=2),
        marker=dict(size=4)
    ),
    row=3, col=1
)

anomaly_indices = df_display[df_display['prediction'] == 1].index
if len(anomaly_indices) > 0:
    anomaly_values = [1] * len(anomaly_indices)
    fig.add_trace(
        go.Scatter(
            x=list(range(len(anomaly_indices))),
            y=anomaly_values,
            mode='markers',
            name='Аномалия',
            marker=dict(color='red', size=10, symbol='x')
        ),
        row=3, col=2
    )
else:
    fig.add_trace(
        go.Scatter(
            x=[],
            y=[],
            mode='markers',
            name='Аномалия',
            marker=dict(color='red', size=10, symbol='x')
        ),
        row=3, col=2
    )

fig.update_xaxes(title_text="Номер замера", row=3, col=1)
fig.update_xaxes(title_text="Номер замера", row=3, col=2)

fig.update_layout(
    height=900,
    showlegend=True,
    title_text="Мониторинг сенсоров в реальном времени",
    hovermode='x unified'
)

st.plotly_chart(fig)



with st.expander("Последние 10 записей"):
    recent_df = df_display.tail(10).copy()
    recent_df['prediction'] = recent_df['prediction'].map({0: 'Норма', 1: 'Аномалия'})
    recent_df['timestamp'] = recent_df['timestamp'].astype(str)
    st.dataframe(recent_df[['temperature', 'humidity', 'pressure', 'vibration', 'noise', 'prediction']])

if st.session_state.running:
    process_data()
    
    time.sleep(1)
    st.rerun()



if st.button("Принудительное обновление"):
    st.rerun()