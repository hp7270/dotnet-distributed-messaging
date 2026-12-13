# dotnet-distributed-messaging

Minimal, runnable C# samples showing the same message flowing through three brokers.
Every message is wrapped in a `MessageEnvelope<T>` (`EventId`, `EventType`, `Timestamp`, `Version`, `Data`)
carrying an `OrderPlaced` payload.

| Broker | Library | Pattern shown |
|---|---|---|
| RabbitMQ | `RabbitMQ.Client` 7.x | Direct exchange, durable queue + binding, dead-letter exchange/queue, manual ack/nack, prefetch |
| Apache Kafka | `Confluent.Kafka` | Idempotent producer, keyed partitioning, consumer group, manual commit, poison-message skip |
| AWS SQS | `AWSSDK.SQS` | Long polling, message attributes, delete-after-processing, redrive-based DLQ |

## Prerequisites
- .NET 10 SDK
- Docker (everything runs locally via `docker-compose.yml`; SQS is emulated with LocalStack)

## Run

```bash
docker compose up -d
```

Start the consumer first, then the producer, each in its own terminal.

```bash
# RabbitMQ
dotnet run --project src/RabbitMq.Consumer
dotnet run --project src/RabbitMq.Producer
dotnet run --project src/RabbitMq.Producer -- --poison   # every 5th message is malformed -> DLQ

# Kafka
dotnet run --project src/Kafka.Consumer
dotnet run --project src/Kafka.Producer

# AWS SQS (LocalStack)
export AWS_ENDPOINT_URL=http://localhost:4566     # PowerShell: $env:AWS_ENDPOINT_URL="http://localhost:4566"
dotnet run --project src/AwsSqs.Consumer
dotnet run --project src/AwsSqs.Producer
```

## RabbitMQ topology

```
producer --(order.placed)--> [orders.exchange : direct] --> orders.placed.queue
                                                               | nack (requeue: false)
                                                               v
                      [orders.dlx : direct] --(order.placed.dead)--> orders.placed.dlq
```

Declared in one place (`RabbitMq.Common/RabbitMqTopology.cs`) and used by both producer and consumer.
Inspect queues and the DLQ at http://localhost:15672 (guest / guest).

> If you ran an earlier version of these samples, delete the old `orders` queue in the management UI.

## Using real AWS SQS
Leave `AWS_ENDPOINT_URL` unset and configure credentials and region the usual way
(`AWS_PROFILE`, `AWS_REGION`, ...). The sample creates a queue called `orders`.

## Configuration
| Variable | Default |
|---|---|
| `RABBITMQ_HOST` / `RABBITMQ_USER` / `RABBITMQ_PASSWORD` | `localhost` / `guest` / `guest` |
| `KAFKA_BOOTSTRAP` | `localhost:9092` |
| `AWS_ENDPOINT_URL` | unset (real AWS) |

## Layout
```
src/
  Messaging.Contracts/   MessageEnvelope<T>, OrderPlaced, shared JSON options
  RabbitMq.Common/       exchange/queue/DLQ names and topology declaration
  RabbitMq.Producer|Consumer/
  Kafka.Producer|Consumer/
  AwsSqs.Producer|Consumer/
```

## Next steps
Publisher confirms, retry with delay (TTL queue), `Microsoft.Extensions.Hosting` workers,
Polly, a Kafka DLQ topic, an SQS redrive policy, OpenTelemetry.
