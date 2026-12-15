# Learn Pub/Sub Architecture Summary

> **Note:** This project was built as part of Boot.dev's Back-End Development Path, following guided instruction.

> **Attribution:** This repository is a fork of the [official starter code](https://github.com/bootdotdev/learn-pub-sub-starter) for Boot.dev's [Learn Pub/Sub](https://www.boot.dev/courses/learn-pub-sub-rabbitmq-golang) course. The Peril game logic was provided; my contributions focus on implementing the pub/sub messaging layer, RabbitMQ topologies, consumers, and event routing.

## Overview

Built an asynchronous, event-driven multiplayer game service ("Peril") using Go and RabbitMQ. The coursework covered architecting pub/sub systems, managing connections and channels over AMQP, routing messages via exchanges, establishing reliable delivery mechanisms, and scaling broker workloads.

## Core Learning Outcomes

- **Pub/Sub & Message Broker Fundamentals**
  - Designed decoupled, asynchronous workflows separating producers from consumers. *(Ch1, L1–L4)*
  - Managed AMQP connections and lightweight channels using `amqp091-go`. *(Ch2, L1–L5)*
  - Evaluated broker protocols and alternatives (AMQP vs. MQTT vs. STOMP). *(Ch2, L4–L5)*

- **Exchanges, Queues & Topology**
  - Declared direct, fanout, and topic exchanges to route event payloads. *(Ch3, L1–L2, L8)*
  - Configured queue durability and lifecycle guarantees (transient/auto-delete vs. durable queues). *(Ch3, L3–L4, L9)*
  - Implemented decoupled client and server REPL processes communicating over RabbitMQ. *(Ch3, L5–L7)*

- **Subscribers, Routing Patterns & Topology Design**
  - Implemented consumer subscription loops over AMQP delivery channels. *(Ch4, L1)*
  - Studied competing consumer patterns and fanout subscriptions across game clients. *(Ch4, L2)*
  - Structured multi-part routing keys (`pause.<username>`, `game_logs.*`) and topic wildcards (`*`, `#`). *(Ch4, L3–L4)*

- **Reliability & Delivery Guarantees**
  - Handled consumer acknowledgments manually (`Ack`, `Nack`) based on message handling state. *(Ch5, L2)*
  - Built Dead Letter Exchanges (DLX) and Dead Letter Queues (DLQ) to isolate poisonous messages. *(Ch5, L1, L3)*
  - Analyzed delivery semantics (at-most-once, at-least-once) and resolved nack-requeue infinite loops. *(Ch5, L4–L6)*

- **Data Serialization & Schemas**
  - Serialized and deserialized structured Go payloads using JSON and binary encoding formats. *(Ch6, L1–L3)*
  - Studied schema consistency and backward compatibility across distributed event contracts. *(Ch6, L4)*

- **Scalability, Flow Control & High Availability**
  - Handled consumer backpressure and unacknowledged message build-up. *(Ch7, L2–L3)*
  - Configured QoS prefetch limits (`amqp.Channel.Qos`) to evenly distribute work across workers. *(Ch7, L4)*
  - Evaluated cluster topology, single-node classic queues, and fault-tolerant quorum queues. *(Ch7, L1, L5)*

## Architecture & Messaging Patterns

| Pattern / Component | Purpose in "Peril" | Reference |
|---|---|---|
| **Topic Exchanges** | Routing game actions, army moves, and player war events to specific handlers | Ch3, L8; Ch4, L3 |
| **Transient Queues** | Ephemeral, auto-deleted queues scoped to individual active client sessions | Ch3, L4 |
| **Dead Letter Queue (DLQ)** | Quarantining unprocessable or rejected game commands without halting consumer loops | Ch5, L1, L3 |
| **QoS Prefetch Limits** | Throttling message delivery to prevent consumer memory exhaustion | Ch7, L4 |
| **Quorum Queues** | Providing multi-node replication and high availability for critical persistent state | Ch7, L5 |

## Technologies & Tools

- **Language & Runtime:** Go
- **Messaging & Middleware:** RabbitMQ, AMQP 0.9.1 (`github.com/rabbitmq/amqp091-go`)
- **Architecture Concepts:** Pub/Sub, Event-Driven Architecture, Topic Routing, DLX/DLQ, QoS Prefetch

## Acknowledgments

Built as part of Boot.dev's [Back-End Development Path](https://www.boot.dev/tracks/backend), completing the [Learn Pub/Sub in RabbitMQ and Go](https://www.boot.dev/courses/learn-pub-sub-rabbitmq-golang) course.
