# Flink 1.20 (LTS) + connecteur Kafka SQL et format JSON (bonus Flink SQL)
FROM flink:1.20.3-scala_2.12-java17
# zstd-jni : le producteur compresse en zstd (chapitre 5) et le connecteur Kafka
# de Flink ne l'embarque pas (NoClassDefFoundError ZstdOutputStreamNoFinalizer).
RUN wget -q -P /opt/flink/lib \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar \
 && wget -q -P /opt/flink/lib \
    https://repo1.maven.org/maven2/com/github/luben/zstd-jni/1.5.6-4/zstd-jni-1.5.6-4.jar
