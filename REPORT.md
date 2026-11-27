Practical Lab Report: TP06 — Real-Time Data Processing Using Apache Spark and Kafka
1. Objective
The objective of this lab is to design and implement a real-time stream processing pipeline for campus events using Apache Kafka and Apache Spark Structured Streaming. Events are ingested into the campus-events Kafka topic and processed in real time to:

Parse and validate incoming JSON event streams against a strict schema.

Compute tumbling 1-minute event-time window aggregations of student check-in counts per department, utilizing a 30-second Watermark to handle late-arriving data.

Trigger real-time alerts for late check-in events occurring after 08:15 based on event time.

Compare the programmatic DataFrame streaming API in Spark with a declarative SQL equivalent in Apache Flink SQL.

2. System Architecture & Workflow
The streaming pipeline consists of the following components:

Event Producers (producer.py & producer_late_test.py): Python scripts that generate campus events (eventId, studentId, eventType, department, eventTime) formatted as JSON payloads and publish them to the campus-events topic.

Message Broker (tp05-kafka): An Apache Kafka broker running inside a Docker container on the shared tp05-kafka_default network, buffering and serving the campus-events topic.

Stream Processor (spark_stream.py): Executed inside an apache/spark:3.5.3 container with the spark-sql-kafka-0-10_2.12:3.5.3 connector package:

Ingestion & Parsing: Reads from Kafka (startingOffsets = "earliest"), casts the binary value to a string, parses the JSON fields using StructType, converts eventTime into a timestamp (event_ts), and filters out malformed records.

Windowed Aggregation (counts_query): Filters for eventType == "check-in", applies a 30-second watermark (withWatermark("event_ts", "30 seconds")), groups by 1-minute tumbling windows and department, and outputs updates to the console in update mode with fault-tolerant checkpointing.

Real-Time Alerting (alerts_query): Filters check-in events occurring after 08:15 (hour > 8 or hour == 8 and minute > 15) and outputs (studentId, department, eventTime) to the console in append mode using a dedicated checkpoint directory.

Declarative SQL Comparison (flink_window.sql): Implements the equivalent 1-minute TUMBLE window aggregation with a 30-second WATERMARK on the campus_events Kafka table using Flink SQL.

3. Technical Challenges & Resolutions
Running a distributed streaming stack on a Windows 11 host environment introduced several infrastructure and networking challenges, which were systematically resolved:

Windows Native Library Incompatibility (winutils.exe / hadoop.dll): Running Spark natively on Windows triggered ExitCodeException exitCode=-1073741515 (0xC0000135) during checkpoint file operations.

Resolution: Offloaded Spark execution to an official Linux-based Docker container (apache/spark:3.5.3) to eliminate Windows Hadoop native binary dependencies.

Ivy Dependency Cache Permissions in Docker: spark-submit failed with a FileNotFoundException when attempting to resolve Maven packages inside the default /home/spark/.ivy2/cache directory.

Resolution: Redirected the Ivy cache to a writable directory inside the container using --conf "spark.jars.ivy=/tmp/.ivy2" and -e HOME=/tmp.

Docker Network Isolation & Kafka advertised.listeners: Connecting from the Spark container to Kafka initially resulted in TimeoutException: Timed out waiting for a node assignment because Kafka advertised localhost:9092, which resolved to the Spark container itself rather than the broker.

Resolution: Attached the Spark container directly to the tp05-kafka_default Docker network, reconfigured the broker to advertise tp05-kafka:9092, and passed the broker address dynamically via the KAFKA_BOOTSTRAP_SERVERS environment variable.

Topic Initialization (UnknownTopicOrPartitionException): After reinitializing the Kafka broker container, Spark reported that the campus-events topic partitions did not exist yet.

Resolution: Explicitly created the campus-events topic on the broker using kafka-topics.sh before starting the producer and streaming queries.

4. Results & Conclusion
Both producer.py and producer_late_test.py successfully published normal and out-of-order/late events to the campus-events topic.

spark_stream.py executed cleanly without connection or native library errors, running both counts_query and alerts_query concurrently via spark.streams.awaitAnyTermination().

The console sink accurately displayed 1-minute windowed check-in counts per department (updating within the 30-second watermark tolerance) alongside immediate alerts for check-ins recorded after 08:15.

Comparing spark_stream.py and flink_window.sql demonstrated how event-time semantics, watermarks, and tumbling windows translate seamlessly between programmatic DataFrame APIs and declarative streaming SQL.