import socket
from kafka import KafkaProducer
import pandas as pd
import json
df = pd.read_csv('Hello.csv')
my_producer = KafkaProducer(  
     bootstrap_servers = ['localhost:9092'],  
     value_serializer = lambda x: json.dumps(x).encode('utf-8'))
for i in range(len(df)):
     #my_producer.send('sample', key = df.loc[i, 'key'], value = str(df.loc[i, 'value']))
     my_producer.send('sample', value = {'hashtag':str(df.loc[i, 'key']), 'count':int(df.loc[i,'value']), 'timestamp':str(df.loc[i,'timestamp'])})
     my_producer.flush()