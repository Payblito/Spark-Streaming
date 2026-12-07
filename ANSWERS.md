# Reflection Questions — Answers

**How is Spark Streaming different from a Kafka consumer?**
A Kafka consumer reads messages one by one, and you must write all the processing logic yourself. Spark Streaming reads them in micro-batches as a DataFrame, and write the results to many sinks.

**What role does Kafka play in this pipeline?**
Kafka is the durable message buffer: it receives the events from the producer, stores them in order, and lets Spark read them at its own pace without losing any.

**What role does Spark play?**
Spark is the processing engine: it reads the stream from Kafka, transforms it (here, converting bytes to text and filtering amounts above 100), and writes the results to the console, memory, or files.

**Why separate data storage (Kafka) from computation (Spark)?**
Each system remains independent: if Spark stops, the data stays safe in Kafka and processing resumes where it left off. Several applications can also read the same Kafka data for different purposes.
