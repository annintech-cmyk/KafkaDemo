# KafkaDemo: producer and consumer with Spring Boot and KRaft

Two small Spring Boot apps and one Kafka server.

```text
POST /kafka/add-order          topic: orders (3 partitions)          GET /kafka/get-orders
        |                                                                    |
   producer :8081  ----->  Kafka :9092 (KRaft, no ZooKeeper)  ----->  consumer :8082
                                                                             |
                                              bad order, after 3 tries --> orders-dlt
```

Java 21, Spring Boot 4.2.1, Kafka 4.4.0.

## Run it

You need Docker Desktop and Java 21. Use one terminal for each app.

```bash
docker compose up -d --wait            # 1. Kafka
cd producer && ./mvnw spring-boot:run  # 2. producer, port 8081
cd consumer && ./mvnw spring-boot:run  # 3. consumer, port 8082
```

Send an order (or import `KafkaDemo.postman_collection.json` into Postman, or open `requests.http` in IntelliJ):

```bash
curl -X POST localhost:8081/kafka/add-order \
  -H 'Content-Type: application/json' \
  -d '{"orderId":"order-1001","customerId":"anna","productName":"Laptop","quantity":1,"totalPrice":1299.00}'
```

```json
{"orderId":"order-1001","topic":"orders","partition":1,"offset":0}
```

The consumer prints it, and `curl localhost:8082/kafka/get-orders` returns it:

```text
Received order-1001 from anna | partition 1 | offset 0
```

## The words

| Word | Meaning | In this project |
|---|---|---|
| Broker | A Kafka server. It stores messages. | `docker-compose.yml` |
| Producer | An app that writes messages | `KafkaOrderProducerService` |
| Consumer | An app that reads messages | `KafkaOrderConsumerService` |
| Topic | A named list of messages | `orders` |
| Partition | A topic is split into partitions, so consumers can share the work | 3, in `KafkaTopicConfig` |
| Offset | The number of a message inside its partition | in the POST answer and the log |
| Key | Decides the partition. Same key, same partition, so the order is kept | `customerId` |
| Consumer group | Consumers that share the work. Kafka remembers how far each group has read | `order-service` |
| Serializer | Turns an object into bytes. A deserializer does the opposite | `application.yaml` |
| Dead letter topic | Where messages go when they cannot be processed | `orders-dlt` |

## What is KRaft?

A Kafka cluster needs something to manage it: which brokers are alive, which topics exist, who leads each partition.
Older versions used a second system for this, ZooKeeper. Now Kafka does it itself, with controllers that agree
through the Raft protocol. That is KRaft. Kafka 4.0 removed ZooKeeper completely.

These lines in `docker-compose.yml` turn it on:

```yaml
KAFKA_PROCESS_ROLES: broker,controller             # this server does both jobs
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093   # the controllers that vote: node 1
KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER        # the door that controllers use
```

One server with both roles is good for learning. In production, use three controllers, so one can fail.

## Read the code in this order

1. `docker-compose.yml`: the Kafka server
2. `producer/.../model/Order.java`: the message
3. `producer/.../application.yaml`: the address of Kafka, and how to turn an order into JSON
4. `producer/.../config/KafkaTopicConfig.java`: creates the topic
5. `producer/.../service/KafkaOrderProducerService.java`: sends the message
6. `producer/.../controller/KafkaOrderProducerController.java`: the POST endpoint
7. `consumer/.../application.yaml`: the group, and how to turn JSON back into an order
8. `consumer/.../service/KafkaOrderConsumerService.java`: reads the message
9. `consumer/.../config/KafkaErrorConfig.java`: retries and the dead letter topic

## Experiments

**1. The key chooses the partition.** Send two orders for `anna` and one for `sofia`. Anna's orders have the same
partition, and the offset goes up by one.

**2. Kafka waits for the consumer.** Stop the consumer. Send two orders: the producer still answers 202. Start the
consumer again, and it reads both. (Its list starts empty, because it only lives in memory. The messages are still in Kafka.)

**3. Two consumers share the work.** Start a second one in a new terminal:

```bash
cd consumer && ./mvnw spring-boot:run -Dspring-boot.run.arguments=--server.port=8083
```

Look for `partitions assigned` in both logs. One gets two partitions, the other gets one. A fourth consumer would get
nothing, because there are only three partitions.

**4. A bad order does not stop the others.** Send `"quantity": 0`. The consumer tries three times, then moves it to `orders-dlt`.

**5. Kafka is down.** Run `docker compose stop`, then send an order. The producer answers 503 instead of saying it was sent.

## Look inside Kafka

```bash
# the topics
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# the messages, with keys and partitions
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders --from-beginning --timeout-ms 5000 \
  --formatter-property print.key=true --formatter-property print.partition=true

# how far the group has read (LAG = messages still waiting)
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group order-service

# the KRaft controller
docker exec kafka /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

Prefer a web page? `docker compose --profile ui up -d`, then open http://localhost:8080.

## Tests

`./mvnw test` in each folder. The tests start their own small KRaft broker, so Docker is not needed.

## Problems

| You see | Do this |
|---|---|
| `Connection to node -1 (localhost/127.0.0.1:9092) could not be established` | Kafka is not running: `docker compose up -d --wait` |
| `port is already allocated` for 9092 | Another Kafka is running. Find it with `docker ps`, then stop it |
| You want an empty Kafka | `docker compose down -v` (deletes all messages) |
