# Kafka Message Flow

Этот файл описывает текущую Kafka-схему проекта с двусторонним обменом между двумя сервисами.

## 1. Что есть в проекте

В проекте есть три процесса:

- `service1` на `localhost:8080`
- `service2` на `localhost:8082`
- Kafka broker на `localhost:9092`

Оба сервиса одновременно являются:

- HTTP API
- Kafka producer
- Kafka consumer

Для обмена используются два topic:

- `service1-to-service2`
- `service2-to-service1`

## 2. Конфигурация сервисов

Проект работает в `config-first` режиме.

У каждого сервиса свой YAML:

- [application-service1.yaml](/Users/wilddisk/Documents/Develop.nosync/kafka-test/src/main/resources/application-service1.yaml)
- [application-service2.yaml](/Users/wilddisk/Documents/Develop.nosync/kafka-test/src/main/resources/application-service2.yaml)

Из этих файлов берутся:

- `service.name`
- `ktor.deployment.port`
- `kafka.bootstrapServers`
- `kafka.incomingTopic`
- `kafka.outgoingTopic`
- `kafka.consumerGroup`
- `kafka.clientId`

Код не хранит topic names или consumer groups как hardcoded значения. Эти параметры приходят из YAML-конфигурации сервиса.

## 3. Логика обмена сообщениями

`service1`:

- пишет в topic `service1-to-service2`
- читает topic `service2-to-service1`

`service2`:

- пишет в topic `service2-to-service1`
- читает topic `service1-to-service2`

## 4. Базовая схема трафика

```text
HTTP client
   |
   | POST http://localhost:8080/messages/send
   v
service1
   |
   | produce
   v
Kafka topic: service1-to-service2
   |
   | consume
   v
service2

HTTP client
   |
   | POST http://localhost:8082/messages/send
   v
service2
   |
   | produce
   v
Kafka topic: service2-to-service1
   |
   | consume
   v
service1
```

## 5. Детальный поток от service1 к service2

Когда клиент отправляет сообщение в `service1`, путь такой:

```text
1. HTTP client
   -> POST /messages/send?key=order-1&message=hello

2. service1 HTTP route
   -> читает message и key

3. service1 Kafka producer
   -> send(topic = service1-to-service2, key, value)

4. Kafka broker
   -> сохраняет сообщение в topic service1-to-service2
   -> назначает partition и offset

5. service2 Kafka consumer
   -> poll()
   -> получает запись из service1-to-service2
   -> сохраняет запись во внутренний in-memory store

6. HTTP client
   -> GET http://localhost:8082/messages/received
   -> видит, что service2 уже получил сообщение
```

Схема:

```text
+-------------+      POST /messages/send      +-------------+
| HTTP Client | ----------------------------> |  service1   |
+-------------+                               | producer    |
                                              +------+------+
                                                     |
                                                     | send()
                                                     v
                                       +-----------------------------+
                                       | Kafka topic                 |
                                       | service1-to-service2        |
                                       +-------------+---------------+
                                                     |
                                                     | poll()
                                                     v
                                              +------+------+
                                              |  service2   |
                                              | consumer    |
                                              +------+------+
                                                     |
                                                     | GET /messages/received
                                                     v
                                               received messages
```

## 6. Детальный поток от service2 к service1

Ответное сообщение идет по той же схеме в обратную сторону:

```text
1. HTTP client
   -> POST /messages/send?key=reply-1&message=ack

2. service2 Kafka producer
   -> send(topic = service2-to-service1, key, value)

3. Kafka broker
   -> сохраняет сообщение в topic service2-to-service1

4. service1 Kafka consumer
   -> poll()
   -> читает запись из service2-to-service1

5. HTTP client
   -> GET http://localhost:8080/messages/received
   -> видит ответное сообщение
```

Схема:

```text
+-------------+      POST /messages/send      +-------------+
| HTTP Client | ----------------------------> |  service2   |
+-------------+                               | producer    |
                                              +------+------+
                                                     |
                                                     | send()
                                                     v
                                       +-----------------------------+
                                       | Kafka topic                 |
                                       | service2-to-service1        |
                                       +-------------+---------------+
                                                     |
                                                     | poll()
                                                     v
                                              +------+------+
                                              |  service1   |
                                              | consumer    |
                                              +------+------+
                                                     |
                                                     | GET /messages/received
                                                     v
                                               received messages
```

## 7. Как здесь участвует Docker Compose

[docker-compose.yml](/Users/wilddisk/Documents/Develop.nosync/kafka-test/docker-compose.yml) соответствует текущей архитектуре проекта.

Почему:

- контейнер `service1` запускает `APP_MAIN_CLASS=ru.wilddisk.Service1MainKt`;
- контейнер `service2` запускает `APP_MAIN_CLASS=ru.wilddisk.Service2MainKt`;
- каждый `main` загружает свой YAML-конфиг;
- через env override внутри compose меняется только `KAFKA_BOOTSTRAP_SERVERS=kafka:19092`.

Схема внутри compose:

```text
service1 container
  -> Service1MainKt
  -> application-service1.yaml
  -> kafka bootstrap = kafka:19092

service2 container
  -> Service2MainKt
  -> application-service2.yaml
  -> kafka bootstrap = kafka:19092

kafka container
  -> listens internally on kafka:19092
  -> exposed to host on localhost:9092
```

## 8. Схема compose-сети

```text
                    docker compose network

   +------------------------------------------------------------+
   |                                                            |
   |   +---------------+        +---------------------------+   |
   |   |   service1    | -----> | Kafka broker             |   |
   |   | YAML config 1 |        | internal: kafka:19092    |   |
   |   +---------------+        | external: localhost:9092 |   |
   |            ^               +---------------------------+   |
   |            |                           ^                   |
   |            |                           |                   |
   |   +---------------+                    |                   |
   |   |   service2    | -------------------+                   |
   |   | YAML config 2 |                                        |
   |   +---------------+                                        |
   |                                                            |
   +------------------------------------------------------------+
```

## 9. Что важно понимать

Сервисы не отправляют сообщения друг другу напрямую по HTTP.

Они используют HTTP только как внешний способ принять команду от клиента:

- клиент вызывает `/messages/send`
- сервис пишет событие в Kafka
- второй сервис забирает его своим consumer'ом

То есть фактический межсервисный обмен выглядит так:

```text
service1 -> Kafka -> service2
service2 -> Kafka -> service1
```

Это дает:

- асинхронность;
- устойчивость к временной недоступности consumer'а;
- меньшую связанность сервисов;
- возможность масштабировать producer и consumer независимо.

## 10. Что такое partition

`Partition` в Kafka — это отдельная упорядоченная последовательность сообщений внутри одного topic.

То есть topic — это не один общий список сообщений, а набор независимых последовательностей.

Пример:

```text
topic: service1-to-service2

partition 0:
  offset 0 -> message A
  offset 1 -> message B

partition 1:
  offset 0 -> message C
  offset 1 -> message D
```

Важно:

- каждое сообщение попадает в одну конкретную partition;
- внутри partition Kafka сохраняет порядок сообщений;
- глобального порядка между разными partition нет.

## 11. Как partitions относятся к этому проекту

Сейчас в `docker-compose.yml` Kafka запущена с:

```text
KAFKA_NUM_PARTITIONS=3
```

Это значение используется для новых автоматически создаваемых topic. В локальном демо это означает, что новые topic будут создаваться с тремя partitions.

Для `service1-to-service2` это может выглядеть так:

```text
topic: service1-to-service2

partition 0:
  offset 0 -> hello-from-service-1

partition 1:
  offset 0 -> hello-from-service-2

partition 2:
  offset 0 -> hello-from-service-3
```

И аналогично для `service2-to-service1`.

Это удобно для демо:

- поток сообщений проще понимать;
- проще увидеть, как Kafka распределяет сообщения по partitions;
- проще отлаживать.

## 12. Сценарий для сравнения: 1 partition и 3 replicas service2

Это уже не текущее состояние `docker-compose.yml`, а упрощенный сценарий для сравнения.

Допустим:

- topic `service1-to-service2` имеет только `1 partition`;
- `service2` развернут в `3 replicas`;
- все replicas входят в одну `consumer group`.

Тогда Kafka сможет назначить чтение только одному consumer, потому что внутри одной consumer group одну и ту же partition нельзя читать параллельно несколькими consumer'ами.

ASCII-схема:

```text
topic: service1-to-service2

partition 0
   |
   +--> service2-pod-1   (reads partition 0)
   +--> service2-pod-2   (idle)
   +--> service2-pod-3   (idle)
```

Более формально:

```text
service2-group
- service2-pod-1 -> partition 0
- service2-pod-2 -> idle
- service2-pod-3 -> idle
```

То есть:

- все сообщения по этому topic обрабатывает только один pod;
- остальные replicas не участвуют в чтении;
- масштабирования consumer-части не происходит.

## 13. Сценарий: 3 partitions и 3 replicas service2

Теперь рассмотрим более реалистичный сценарий:

- topic `service1-to-service2` имеет `3 partitions`;
- `service2` развернут в `3 replicas`;
- все replicas входят в одну `consumer group`.

Тогда Kafka сможет распределить partitions между consumer'ами одной группы.

Пример:

```text
topic: service1-to-service2

partition 0 -> service2-pod-1
partition 1 -> service2-pod-2
partition 2 -> service2-pod-3
```

ASCII-схема:

```text
topic: service1-to-service2

partition 0  ---> service2-pod-1
partition 1  ---> service2-pod-2
partition 2  ---> service2-pod-3
```

Или в терминах consumer group:

```text
service2-group
- service2-pod-1 -> partition 0
- service2-pod-2 -> partition 1
- service2-pod-3 -> partition 2
```

В этом случае:

- чтение реально распараллеливается;
- все replicas участвуют в обработке;
- topic можно читать быстрее и устойчивее к нагрузке.

## 14. Что меняется с порядком сообщений

Когда partitions больше одной, важно помнить:

- порядок гарантируется только внутри одной partition;
- между `partition 0`, `partition 1`, `partition 2` общего порядка нет.

То есть Kafka гарантирует:

```text
partition 0:
offset 0 -> offset 1 -> offset 2
```

Но не гарантирует общего порядка между:

```text
partition 0 offset 5
partition 1 offset 2
partition 2 offset 9
```

## 15. Зачем нужен key

Если для проекта важно, чтобы события одной сущности шли по порядку, producer должен отправлять сообщения с осмысленным `key`.

Например:

- `order-123`
- `user-777`
- `payment-999`

Kafka старается направлять одинаковый `key` в одну и ту же partition.

Это позволяет сохранить порядок событий для одной конкретной сущности.

Пример:

```text
key=order-123 -> partition 1
key=order-123 -> partition 1
key=order-123 -> partition 1
```

Тогда события `order-123` будут читаться последовательно внутри одной partition.

## 16. Как это применить в этой реализации

Для текущего проекта:

- `1 partition` подходит для простого локального демо;
- если захочется масштабировать `service1` или `service2` как consumers, partitions нужно увеличить;
- если важен порядок по конкретной сущности, нужно отправлять сообщения с meaningful key.

На практике это означает:

```text
service1 -> topic service1-to-service2
service2 -> topic service2-to-service1
```

Если оба topic будут иметь больше одной partition, то:

- replicas `service2` смогут параллельно читать `service1-to-service2`;
- replicas `service1` смогут параллельно читать `service2-to-service1`.

## 17. Итоговая visual-схема для проекта

### Вариант A: 1 partition + 3 replicas

Направление `service1 -> service2`:

```text
service1
  |
  v
topic: service1-to-service2
  partition 0
      |
      +--> service2-pod-1  (active)
      +--> service2-pod-2  (idle)
      +--> service2-pod-3  (idle)
```

Направление `service2 -> service1`:

```text
service2
  |
  v
topic: service2-to-service1
  partition 0
      |
      +--> service1-pod-1  (active)
      +--> service1-pod-2  (idle)
      +--> service1-pod-3  (idle)
```

### Вариант B: 3 partitions + 3 replicas

Направление `service1 -> service2`:

```text
service1
  |
  v
topic: service1-to-service2
  partition 0  ---> service2-pod-1
  partition 1  ---> service2-pod-2
  partition 2  ---> service2-pod-3
```

Направление `service2 -> service1`:

```text
service2
  |
  v
topic: service2-to-service1
  partition 0  ---> service1-pod-1
  partition 1  ---> service1-pod-2
  partition 2  ---> service1-pod-3
```

Итог:

- при `1 partition` в каждой consumer group реально работает только одна replica;
- при `3 partitions` три replicas могут читать параллельно;
- это симметрично работает и для `service1 -> service2`, и для `service2 -> service1`.

## 18. Важно про `service` и `service-worker`

При локальном scaling через Docker Compose:

- `service2` и `service2-worker` запускают один и тот же код;
- `service1` и `service1-worker` тоже запускают один и тот же код;
- но это разные контейнеры с разной локальной памятью.

Это значит, что Kafka consumer group у них общая, а `ReceivedMessagesStore` у каждого контейнера свой.

Пример:

```text
service2
  -> own in-memory store

service2-worker-1
  -> own in-memory store

service2-worker-2
  -> own in-memory store
```

## 19. Почему `/messages/received` не показывает все сообщения группы

Endpoint `/messages/received` показывает только локальный `in-memory` store того контейнера, в который попал HTTP-запрос.

Например:

- `curl localhost:8082/messages/received` идет в основной контейнер `service2`;
- если сообщение вычитал `service2-worker-2`, то оно хранится в памяти `service2-worker-2`;
- основной `service2` это сообщение не покажет.

Схема:

```text
HTTP client
   |
   | GET localhost:8082/messages/received
   v
service2 main container
   |
   +--> returns only its own local store

service2-worker-1
   |
   +--> keeps its own local store, invisible to service2 main

service2-worker-2
   |
   +--> keeps its own local store, invisible to service2 main
```

Поэтому возможна ситуация:

- в логах видно, что `service2-worker-2` обработал сообщение;
- но `localhost:8082/messages/received` это сообщение не показывает.

## 20. Как это интерпретировать в этом демо

Если цель:

- показать распределение partitions между несколькими consumer'ами;

то достаточно смотреть:

- `docker compose logs -f service2 service2-worker`
- `docker compose logs -f service1 service1-worker`

Если цель:

- получить через `/messages/received` полную картину по сообщениям;

то лучше поднимать только один контейнер соответствующего сервиса без scaling.

То есть базовый режим:

```bash
docker compose up --build
```

Подходит лучше, чем:

```bash
docker compose --profile partitions-demo up --build -d --scale service2-worker=2
```

если тебе нужен именно единый HTTP-view на сообщения.

## 21. Что нужно, если хочется общее хранилище

Чтобы все replicas видели одну общую картину сообщений, нужен не `in-memory` store, а одно из следующих решений:

### 21.1 Общая база данных

Каждый consumer пишет вычитанные сообщения в:

- PostgreSQL
- MySQL
- MongoDB
- Redis

Тогда любой HTTP-инстанс читает общие данные из одной точки хранения.

### 21.2 Отдельный storage/read-model сервис

Можно выделить отдельный сервис, который:

- читает Kafka;
- сохраняет сообщения в свое хранилище;
- отдает единое API для чтения.

### 21.3 Aggregation endpoint

Можно сделать HTTP-агрегатор, который опрашивает другие replicas и собирает ответы.

Для демо это возможно, но это слабое решение:

- завязка на сеть между replicas;
- нет реального общего хранилища;
- сложнее поддерживать.

### 21.4 Оставить только логи

Если задача чисто учебная и нужно показать:

- наличие partitions;
- распределение сообщений между consumer replicas;

то логи контейнеров часто являются самым простым и честным вариантом наблюдения.
