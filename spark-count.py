from pyspark import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql import SQLContext
from pyspark.streaming import StreamingContext
from pyspark.sql import Row
from kafka import KafkaProducer
from json import dumps
import datetime
import socket
#hashtags = ['#ARSMUN', '#WorldBookDay', '#KKRvGT', '#Heropanti2Trailer2', '#WillSmith']
# host = 'localhost'
# port = 65432
# s = socket.socket()
# s.bind((host, port))
# s.listen(4)
# client, addr = s.accept()

# my_producer = KafkaProducer(  
#     bootstrap_servers = ['0.0.0.0:9092'],  
#     value_serializer = str.encode,
#     key_serializer = str.encode)
def process(rdd):
    data = rdd.collect()
    # df = spark.createDataFrame(data, ['key', 'value'])
    # df.show()
    # ds = data.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)") \
    # .writeStream \
    # .format("kafka") \
    # .option("kafka.bootstrap.servers", "localhost:9092") \
    # .option("topic", "sample") \
    # .start().awaitTermination()
    if len(data)>0:
        for i in data:
            #my_producer.send('sample', key = str(i[0]), value = str(i[1]))
            print(i[0],i[1])
            with open('Hello.csv', 'a') as f:
                f.write(f'\n{i[0]},{i[1]},{datetime.datetime.now()}')
            #client.send(f'{i[0]},{i[1]}'.encode())
        #print(type(my_producer))
        # for i in data:
        #     print(i[0], i[1])

sc = SparkContext()
sc.setLogLevel('ERROR')
spark = SparkSession(sc)
ssc = StreamingContext(sc, 2)
ssc.checkpoint("checkpoint_TwitterApp")
d_stream = ssc.socketTextStream("0.0.0.0", 3000)
d_streamWindow = d_stream.window(30,30)
words = d_streamWindow.flatMap(lambda x : x.split())
hashtags = words.filter(lambda w: ('#' in w and (w == '#ARSMUN' or w == '#KKRvGT' or w == '#WorldBookDay' or w == '#WillSmith' or w == 'Heropanti2Trailer2'))).map(lambda x: (x, 1))
tags_totals = hashtags.reduceByKey(lambda x, y : x+y)
tags_totals.foreachRDD(process)
ssc.start()
ssc.awaitTermination(3600)
ssc.stop()