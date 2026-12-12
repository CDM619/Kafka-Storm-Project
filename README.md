\# Kafka–Apache Storm Word Count



A Java-based real-time word-counting application built using \*\*Apache Kafka, Apache Storm and Maven\*\*.



The project consumes text messages from Kafka and processes them through a distributed Storm topology to split sentences into words and calculate their occurrence counts.



\## Architecture



```text

&#x20;      Kafka Topic: first-topic

&#x20;                 |

&#x20;                 v

&#x20;             Kafka Spout

&#x20;                 |

&#x20;                 v

&#x20;              SplitBolt

&#x20;         (Split sentences)

&#x20;                 |

&#x20;                 v

&#x20;              CountBolt

&#x20;         (Count individual words)

&#x20;                 |

&#x20;                 v

&#x20;          Console Output

```



\## Technologies Used



| Technology | Purpose |

|---|---|

| Java 17 | Application development |

| Apache Kafka | Message ingestion |

| Apache Storm 2.8.8 | Distributed stream processing |

| Maven | Dependency management and build |

| Docker Compose | Container orchestration |



\## How It Works



\### 1. Kafka Spout



The Kafka Spout consumes messages from the Kafka topic `first-topic`.



It uses the consumer group `storm-group` and starts consuming from the earliest available offset.



\### 2. SplitBolt



The SplitBolt receives sentences from Kafka, converts them to lowercase and splits them into individual words using whitespace as the delimiter.



Each word is emitted as a separate tuple.



\### 3. CountBolt



The CountBolt maintains a Java `HashMap` to track word frequencies.



It retrieves the current count, increments it, updates the map and prints the result.



Example output:



```text

WORD COUNT -> kafka : 1

WORD COUNT -> storm : 1

WORD COUNT -> kafka : 2

```



\## Project Structure



```text

Kafka-Storm-WordCount/

│

├── src/

│   └── main/

│       └── java/

│           └── com/

│               └── demo/

│                   └── KafkaStormTopology.java

│

├── pom.xml

├── docker-compose.yml

├── storm.yaml

├── .gitignore

└── README.md

```



\## Setup and Execution



\### Prerequisites



\- Java Development Kit (JDK) 17

\- Apache Maven

\- Docker Desktop with Linux containers enabled



\### 1. Clone the Repository



```bash

git clone https://github.com/CDM619/Kafka-Storm-WordCount.git

cd Kafka-Storm-WordCount

```



\### 2. Build the Java Application



```bash

mvn clean package

```



This generates the application JAR:



`target/kafka-storm-demo-1.0.jar`



\### 3. Start Kafka and Storm



```bash

docker compose up -d

```



The Docker Compose setup starts ZooKeeper, Kafka, Storm Nimbus, Storm Supervisor and Storm UI.



\### 4. Create the Kafka Topic



```bash

docker exec -it kafkastorm-kafka kafka-topics \\

&#x20; --create \\

&#x20; --topic first-topic \\

&#x20; --bootstrap-server kafka:29092 \\

&#x20; --partitions 1 \\

&#x20; --replication-factor 1

```



\### 5. Submit the Storm Topology



```bash

docker exec -it kafkastorm-nimbus storm jar \\

&#x20; /app/target/kafka-storm-demo-1.0.jar \\

&#x20; com.demo.KafkaStormTopology

```



\### 6. Publish Test Messages



Open a Kafka console producer:



```bash

docker exec -it kafkastorm-kafka kafka-console-producer \\

&#x20; --bootstrap-server kafka:29092 \\

&#x20; --topic first-topic

```



Enter sample messages:



```text

Kafka is a streaming platform

Storm processes streaming data

Kafka and Storm work together

```



\### 7. Access Storm UI



Open:



http://localhost:8081



The Storm UI displays the submitted topology and its execution status.



\## Implementation Details



The topology uses:



\- `shuffleGrouping()` to distribute incoming Kafka tuples to the SplitBolt.

\- `fieldsGrouping()` on the `word` field to route identical words to the same CountBolt task.

\- `HashMap<String, Integer>` to maintain word frequencies.

\- Tuple acknowledgement through `OutputCollector.ack()`.



The current implementation uses one task for each component and maintains counts in memory. Counts are not persisted and reset when the CountBolt restarts.



\## Future Improvements



\- Persist word counts in a database.

\- Add fault-tolerant, anchored tuple handling across the Bolt pipeline.

\- Increase parallelism for larger message volumes.

\- Add monitoring and performance metrics.

\- Implement a dedicated Java Kafka producer.



\## Author



\*\*Chetan Deric Misquith\*\*



B.Tech – Computer Science and Engineering (AI \& ML)



GitHub: \[CDM619](https://github.com/CDM619)

