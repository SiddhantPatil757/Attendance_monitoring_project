import streamlit as st

import pandas as pd

from kafka import KafkaConsumer

import json

st.title("Real-Time Employee Attendance Dashboard")

consumer = KafkaConsumer(

    'employee_attendance',

    bootstrap_servers='localhost:9092',

    auto_offset_reset='latest',

    value_deserializer=lambda x: json.loads(x.decode('utf-8'))

)

records = []

placeholder = st.empty()

for message in consumer:

    records.append(message.value)

    df = pd.DataFrame(records)

    with placeholder.container():

        st.subheader("Live Attendance Logs")

        st.dataframe(df.tail(10))

        st.subheader("Department-wise Attendance")

        dept_counts = df['department'].value_counts()

        st.bar_chart(dept_counts)

        st.subheader("Late Employees")

        late_df = df[df['status'] == 'Late']

        st.dataframe(late_df)




