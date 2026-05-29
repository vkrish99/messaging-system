# Distributed Real-time Messaging System — Design

A simplified Slack/WhatsApp clone built around **durability first, horizontal scalability second**. Java 21, Spring Boot 3.3, Apache Kafka, Redis. Hexagonal architecture.

---

## 1. What we're building

A backend that can:

1. Accept real-time messages from clients over **STOMP-over-WebSocket**.
2. Authenticate each WebSocket session (token on the CONNECT frame).
3. Durably persist every accepted message (via Kafka → DB, not DB-on-the-hot-path).
4. Fan each persisted message out to every subscribed client — **including clients connected to a different backend instance**.
5. Track `ONLINE`/`OFFLINE` presence in Redis, shared across all instances.

Non-goals (kept deliberately out of scope): message editing, reactions, threads, E2E encryption, media uploads, read receipts.

---

## 2. Architecture (Hexagonal)

```
                ┌──────────────────────────────────────────────┐
                │               application/service            │
  inbound ▶▶    │   MessageService   PresenceService           │    ▶▶ outbound
                │   (use cases)       (use cases)              │
                └──────────────────────────────────────────────┘
                         ▲                          ▼
            ports/in (interfaces)         ports/out (interfaces)
                         ▲                          ▼
 ┌─────────────────────────────┐      ┌───────────────────────────────────┐
 │  adapter/in                 │      │  adapter/out                      │
 │  • websocket/ChatController │      │  • kafka/KafkaMessagePublisher    │
 │  • websocket/PresenceList.  │      │  • persistence/JpaRepoAdapter     │
 │  • kafka/ChatMessageConsumer│      │  • websocket/StompBroadcast       │
 │  • kafka/ChatStreamFunctions│      │  • redis/RedisPresenceAdapter     │
 └─────────────────────────────┘      └───────────────────────────────────┘
```

- **Domain** (`domain/model`, `domain/port`): pure Java, no Spring imports. `ChatMessage` is an immutable value object.
- **Application** (`application/service`): orchestrates use cases. Thin — no framework logic beyond `@Service` / `@Transactional`.
- **Adapters** (`adapter/in`, `adapter/out`): all Spring/Kafka/Redis/JPA coupling lives here. Swapping the broker from Kafka to Pulsar is an adapter change; the core does not move.

### Runtime data flow

```
[Client] ──STOMP SEND /app/chat/{chan}──▶ [ChatController]
                                              │  sendMessage.send(domain)
                                              ▼
                                     [MessageService.send]
                                              │  publish(domain)
                                              ▼
                                   [KafkaMessagePublisherAdapter]
                                              │  key=channelId
                                              ▼
                                        ═════ Kafka ═════
                                              │
               ┌──────────────────────────────┼──────────────────────────────┐
               ▼                              ▼                              ▼
       [Instance A consumer]          [Instance B consumer]          [Instance C consumer]
               │                              │                              │
     MessageService.handle           MessageService.handle           MessageService.handle
        ├─ repo.save (JPA)              ├─ repo.save (idempotent)        ├─ ...
        └─ simp.convertAndSend          └─ simp.convertAndSend
             /topic/chat/{chan}              /topic/chat/{chan}
               │                              │
               ▼                              ▼
        clients on A                   clients on B
```

The write path (WS → Kafka) is **not** on the DB critical path. The client gets an implicit ack as soon as the record is durably in Kafka (`acks=all` + idempotent producer). Persistence happens asynchronously on the consumer side.

### Why Kafka at all (vs DB + pub/sub)

- **Durability buffer**: bursts absorbed by Kafka, not rejected by the DB.
- **Replay**: a new downstream (search indexer, analytics, mobile push) just joins a new consumer group.
- **Ordering guarantees** that a direct Redis Pub/Sub cannot give you (see §5).
- **Multi-instance fan-out**: every backend replica consumes the same topic; the STOMP broadcast on each replica reaches the clients that are connected *to that replica*. No sticky routing needed.

---

## 3. WebSocket / STOMP

- Endpoint: `GET /ws` (SockJS fallback enabled).
- Auth: `StompAuthChannelInterceptor` reads `Authorization: Bearer <jwt>` off the CONNECT frame, validates it, and attaches a `Principal` to the session. All further frames run under that principal.
- Destinations:
  - `SEND /app/chat/{channelId}` — client → server (handled by `ChatController`).
  - `SUBSCRIBE /topic/chat/{channelId}` — server → clients (broadcast target).
- Heartbeats enabled (`10s/10s`) so dead TCP connections fail fast and presence TTL gets refreshed.

**Prod note:** the in-memory simple broker is replica-local. Because we fan out *after* the Kafka consumer (every instance broadcasts to its own local subscribers), we do not need an external broker relay. If you later want to keep STOMP state cluster-wide (e.g. durable subscriptions), switch to a RabbitMQ/ActiveMQ STOMP relay — it's a one-liner in `WebSocketConfig`.

---

## 4. Kafka pipeline

### Producer (`KafkaMessagePublisherAdapter`)
- `acks=all`, `enable.idempotence=true`, infinite retries, `max.in.flight=5`.
- **Partition key = `channelId`** — this is the single most important decision in the system. See §5.

### Consumer (`ChatMessageConsumer`)
- `MANUAL_IMMEDIATE` ack mode → we commit the offset **only after** the DB transaction and the broadcast both succeed.
- `DefaultErrorHandler` with `FixedBackOff(500ms, 3 retries)` then routes to `<topic>.DLT`.
- `concurrency=3` per instance — safe because Kafka guarantees each partition is owned by exactly one thread within a consumer group at a time.
- `isolation.level=read_committed` so a rolled-back producer transaction is not visible to consumers.

### Spring Cloud Stream (optional)
`ChatStreamFunctions.chatMessageConsumer()` provides a functional `Consumer<ChatMessageDto>` binding. Enable by keeping `spring.cloud.function.definition=chatMessageConsumer` and removing the `@KafkaListener` annotation on `ChatMessageConsumer`. The wiring in `application.yml` also adds a DLQ automatically.

---

## 5. Data consistency — ordering across N instances

**The question:** if I run 5 backend replicas, can messages in a channel appear out of order for some reader?

### Guarantees we provide

| Scope | Guarantee | Mechanism |
|---|---|---|
| Single channel | Strict total order | All messages for `channelId=X` are produced to the same partition (key = `channelId`). Kafka guarantees per-partition ordering. |
| Single consumer | No reordering on consume | Each partition is assigned to exactly one consumer thread within the group at any time. |
| Across channels | No ordering guarantee | Different channels go to different partitions — a deliberate trade-off for horizontal throughput. |

### Why keying on `channelId` is enough

Horizontal scale only breaks ordering when two producers or two consumers can both touch the same logical sequence. We avoid both:

1. **Producer side**: even if 5 instances of the backend are producing, a message for channel `X` *always* hashes to the same partition → the partition leader orders them.
2. **Consumer side**: even if we scale the consumer group to N threads (up to the partition count), each partition is owned by exactly one thread at a time. No interleaving inside a channel.

### The subtle failure modes

- **Retries can reorder** if `max.in.flight.requests.per.connection > 1` and idempotence is off. We set `enable.idempotence=true`, which pins effective in-flight to 5 *and* preserves order on retry.
- **Rebalance re-delivery** can re-broadcast the last message to WS subscribers after we've already broadcast it. The WebSocket clients should treat `ChatMessage.id` as the deduplication key. The DB write is naturally idempotent because `id` is the primary key — a retried record produces a constraint violation we translate into "already persisted, skip broadcast-duplication if we can."
- **DB + broadcast are not atomic.** A crash between `repo.save` committing and `simp.convertAndSend` means the message is in the DB but not broadcast. Clients recover on reconnect by pulling the last N messages from the `/channels/{id}/messages` REST endpoint (not shown in boilerplate — standard JPA read).
- **Partition count is a ceiling on consumer parallelism.** Pick it once, pick it generously (e.g. 50 partitions for `chat-messages`), because increasing partitions later rehashes keys and *will* break per-channel ordering for in-flight data.

### What would break ordering

- Using a random key / no key (round-robin) → fatal, do not do this.
- Keying on `senderId` → two users in the same channel land on different partitions, interleavings appear.
- Running multiple consumer *groups* that both write to the DB → each group is independent; if both persist, you get duplicates. Keep exactly one group per role (one "persister", one "search indexer", etc.).

---

## 6. Presence (Redis)

- Key: `presence:user:{userId}` → value `"ONLINE"`, TTL 60s.
- Writes happen in `WebSocketPresenceListener` via Spring's `SessionConnectedEvent` / `SessionDisconnectEvent`. Backed by `StringRedisTemplate`.
- TTL handles the "backend crashed, never sent DISCONNECT" case — the key expires on its own. The STOMP heartbeat (10s) gives you ~6 opportunities to refresh before expiry; wire a heartbeat-interceptor refresh if you want zero false negatives.
- Bulk presence lookup uses `MGET` (`onlineUsersIn`) → one RTT for a whole channel roster.

Why Redis and not "is the WS session open on this replica?" — because the user may be connected to instance B while a query is being served on instance A. Presence has to be a shared fact.

---

## 7. Configuration (`application.yml`) — highlights

- **Producer**: `acks=all`, idempotent, JSON value serializer.
- **Consumer**: manual acks, `read_committed`, JSON deserializer scoped to the project's packages (guards against untrusted polymorphic deserialization).
- **Redis**: Lettuce pool, 2s timeout.
- **Spring Cloud Stream**: binding `chatMessageConsumer-in-0 → chat-messages`, group `chat-consumer`, DLQ enabled.

See `src/main/resources/application.yml`.

---

## 8. Running locally

```bash
# 1. Start infra (use any Kafka + Redis + Postgres)
docker run -d --name redis -p 6379:6379 redis:7
docker run -d --name kafka -p 9092:9092 apache/kafka:3.7.0
docker run -d --name pg -e POSTGRES_PASSWORD=messaging -e POSTGRES_USER=messaging \
       -e POSTGRES_DB=messaging -p 5432:5432 postgres:16

# 2. Run
./mvnw spring-boot:run

# 3. Connect
# STOMP over WS at ws://localhost:8080/ws
# CONNECT header: Authorization: Bearer <userId>
# SEND to /app/chat/general, SUBSCRIBE to /topic/chat/general
```

---

## 9. Project layout

```
messaging-system/
├── pom.xml
├── DESIGN.md
└── src/main/
    ├── java/com/example/messaging/
    │   ├── MessagingApplication.java
    │   ├── config/
    │   │   ├── WebSocketConfig.java
    │   │   ├── StompAuthChannelInterceptor.java
    │   │   ├── KafkaConfig.java
    │   │   └── SecurityConfig.java
    │   ├── domain/
    │   │   ├── model/ChatMessage.java
    │   │   └── port/
    │   │       ├── in/{SendMessageUseCase, ProcessIncomingMessageUseCase, PresenceUseCase}.java
    │   │       └── out/{MessagePublisherPort, MessageRepositoryPort, MessageBroadcastPort, PresencePort}.java
    │   ├── application/service/
    │   │   ├── MessageService.java
    │   │   └── PresenceService.java
    │   └── adapter/
    │       ├── dto/ChatMessageDto.java
    │       ├── in/
    │       │   ├── websocket/{ChatController, WebSocketPresenceListener}.java
    │       │   └── kafka/{ChatMessageConsumer, ChatStreamFunctions}.java
    │       └── out/
    │           ├── persistence/{ChatMessageEntity, ChatMessageJpaRepository, MessageRepositoryAdapter}.java
    │           ├── kafka/KafkaMessagePublisherAdapter.java
    │           ├── websocket/StompBroadcastAdapter.java
    │           └── redis/RedisPresenceAdapter.java
    └── resources/application.yml
```
