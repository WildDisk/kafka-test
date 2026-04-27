# kafka-test

В проекте два Ktor-сервиса, которые общаются через Kafka в обе стороны:

- `localhost:8080` - `service-1`
- `localhost:8082` - `service-2`
- `localhost:9092` - Kafka broker

Оба сервиса одновременно являются:

- producer
- consumer

Для двустороннего обмена используются два Kafka topic:

- `service1-to-service2`
- `service2-to-service1`

Конфигурация сервисов теперь `config-first`:

- [application-service1.yaml](/Users/wilddisk/Documents/Develop.nosync/kafka-test/src/main/resources/application-service1.yaml)
- [application-service2.yaml](/Users/wilddisk/Documents/Develop.nosync/kafka-test/src/main/resources/application-service2.yaml)

Код больше не хранит hardcoded значения вроде topic names, consumer groups или client ids. Эти параметры берутся из соответствующего YAML-файла сервиса.

## Запуск

Поднять сразу Kafka и оба сервиса:

```bash
docker compose up --build
```

После этого будут доступны:

- `http://localhost:8080` - `service-1`
- `http://localhost:8082` - `service-2`
- `localhost:9092` - Kafka для доступа с хоста

`docker-compose.yml` остается корректным и после перехода на `config-first`:

- контейнер `service1` запускает `ru.wilddisk.Service1MainKt`;
- контейнер `service2` запускает `ru.wilddisk.Service2MainKt`;
- каждый `main` загружает свой YAML-конфиг
- внутри compose Kafka доступна как `kafka:19092`;
- с хоста Kafka доступна как `localhost:9092`.

Если нужен локальный запуск без Docker для приложений:

```bash
docker compose up -d kafka
./gradlew runService1
./gradlew runService2
```

`runService1` запускает сервис с конфигом `application-service1.yaml`, а `runService2` с `application-service2.yaml`.

## Логи

Посмотреть логи всех сервисов:

```bash
docker compose logs -f
```

Только `service1`:

```bash
docker compose logs -f service1
```

Только `service2`:

```bash
docker compose logs -f service2
```

Только Kafka:

```bash
docker compose logs -f kafka
```

## Остановка

Остановить и удалить контейнеры:

```bash
docker compose down
```

Остановить и удалить контейнеры вместе с данными:

```bash
docker compose down -v
```

Если ранее был поднят профиль `partitions-demo` и обычный `docker compose down -v` отвечает сообщением `Network kafka-test_default Resource is still in use`, обычно это значит, что остались orphan-контейнеры. В этом случае используй:

```bash
docker compose --profile partitions-demo down -v --remove-orphans
```

## Проверка

Проверить, что `service-1` работает:

```bash
curl http://localhost:8080/
```

Проверить, что `service-2` работает:

```bash
curl http://localhost:8082/
```

Отправить сообщение из `service-1` в `service-2` через Kafka:

```bash
curl -X POST "http://localhost:8080/messages/send?key=order-1&message=hello-from-service-1"
```

Проверить, что `service-2` получил сообщение:

```bash
curl http://localhost:8082/messages/received
```

Отправить ответ из `service-2` в `service-1` через Kafka:

```bash
curl -X POST "http://localhost:8082/messages/send?key=reply-1&message=hello-from-service-2"
```

Проверить, что `service-1` получил ответ:

```bash
curl http://localhost:8080/messages/received
```

## Схема обмена

Сообщения идут не напрямую между сервисами, а через Kafka:

```text
service-1 (localhost:8080)
  POST /messages/send
        |
        v
topic: service1-to-service2
        |
        v
service-2 (localhost:8082)
  GET /messages/received

service-2 (localhost:8082)
  POST /messages/send
        |
        v
topic: service2-to-service1
        |
        v
service-1 (localhost:8080)
  GET /messages/received
```

В более формальном виде путь трафика выглядит так:

```text
HTTP client
  -> service1 POST /messages/send
  -> Kafka topic service1-to-service2
  -> service2 consumer
  -> service2 GET /messages/received

HTTP client
  -> service2 POST /messages/send
  -> Kafka topic service2-to-service1
  -> service1 consumer
  -> service1 GET /messages/received
```

## Что происходит

В результате получается такая схема:

- `service-1` пишет сообщения для `service-2` в topic `service1-to-service2`;
- `service-2` читает этот topic и получает сообщения, когда доступен;
- `service-2` пишет ответы для `service-1` в topic `service2-to-service1`;
- `service-1` читает этот topic и получает ответы, когда доступен;
- если один из сервисов временно недоступен, сообщения остаются в Kafka до момента чтения;
- сервисы не зависят друг от друга напрямую по сети.

## Compose схема

В `docker-compose.yml` Kafka настроена с двумя listener'ами:

- `localhost:9092` для подключения с хоста;
- `kafka:19092` для подключения контейнеров `service1` и `service2` внутри compose-сети.

Для новых автоматически создаваемых topic по умолчанию выставлено:

- `KAFKA_NUM_PARTITIONS=3`

Текущая схема внутри compose:

```text
service1 container
  -> Service1MainKt
  -> application-service1.yaml
  -> kafka:19092

service2 container
  -> Service2MainKt
  -> application-service2.yaml
  -> kafka:19092

host machine
  -> localhost:8080 / localhost:8082
  -> localhost:9092
```

## Локальный тест partitions

Для локального эксперимента с partitions в `docker-compose.yml` добавлены optional worker-сервисы:

- `service1-worker`
- `service2-worker`

Они запускают тот же код, что и обычные сервисы, но без published host ports. Это позволяет масштабировать consumer group без конфликта `8080` и `8082`.

Идея такая:

- `service1` и `service2` остаются HTTP-доступными на хосте;
- `service1-worker` и `service2-worker` используются только как дополнительные Kafka consumers/producers внутри compose-сети;
- replicas worker-сервисов входят в те же `consumerGroup`, что и основной сервис соответствующего типа.

Важно:

- `KAFKA_NUM_PARTITIONS` влияет только на новые автоматически создаваемые topic;
- если topic уже был создан раньше с одной partition, нужно пересоздать данные Kafka.

Для чистого теста:

```bash
docker compose down -v
docker compose --profile partitions-demo up --build -d --scale service2-worker=2
```

В этом сценарии получится:

- `service2` как основной HTTP-инстанс;
- `service2-worker` в двух дополнительных replicas;
- всего 3 consumer экземпляра для группы `service-2-group`.

Проверка:

```bash
curl -X POST "http://localhost:8080/messages/send?key=order-1&message=hello-1"
curl -X POST "http://localhost:8080/messages/send?key=order-2&message=hello-2"
curl -X POST "http://localhost:8080/messages/send?key=order-3&message=hello-3"
docker compose logs -f service2 service2-worker
```

Что смотреть:

- какие экземпляры `service2`/`service2-worker` получили какие сообщения;
- как Kafka распределяет partitions внутри одной `consumerGroup`.

Если нужно симметрично проверить обратное направление, можно масштабировать и `service1-worker`:

Сначала останови и удали текущие контейнеры, если они уже были подняты:

```bash
docker compose down -v
```

Если при `down` появляется сообщение вида `! Network kafka-test_default Resource is still in use`, скорее всего остались orphan-контейнеры. В этом случае выполни:

```bash
docker compose --profile partitions-demo down -v --remove-orphans
```

После этого подними стек заново с масштабированием:

```bash
docker compose --profile partitions-demo up --build -d --scale service1-worker=2 --scale service2-worker=2
```

Тогда:

- `service1 + 2 replicas service1-worker` будут читать `service2-to-service1`;
- `service2 + 2 replicas service2-worker` будут читать `service1-to-service2`.

## Важно про `service` и `service-worker`

При scaling важно понимать следующее:

- `service2` и `service2-worker` запускают один и тот же код;
- они входят в одну и ту же Kafka consumer group;
- но это разные контейнеры с разной локальной памятью.

То же самое относится и к:

- `service1`
- `service1-worker`

### Почему `/messages/received` может не показывать сообщение

Endpoint `/messages/received` показывает только `in-memory` store того конкретного инстанса, в который пришел HTTP-запрос.

Например:

- `curl localhost:8082/messages/received` идет в основной контейнер `service2`;
- если сообщение вычитал `service2-worker-2`, то оно лежит в памяти `service2-worker-2`;
- основной `service2` про это сообщение не знает, потому что общей памяти между контейнерами нет.

То есть при scaling:

```text
service2
  -> own in-memory store

service2-worker-1
  -> own in-memory store

service2-worker-2
  -> own in-memory store
```

Поэтому логи worker'а могут показывать, что сообщение было обработано, а `localhost:8082/messages/received` при этом его не покажет.

### Что это означает на практике

Если тебе нужно просто проверить, как Kafka распределяет partitions между несколькими consumer-инстансами, scaling через `service-worker` подходит хорошо:

- смотри `docker compose logs -f service2 service2-worker`;
- по логам будет видно, какой контейнер прочитал какую partition.

Но если тебе важно получать сообщения через:

```bash
curl localhost:8082/messages/received
```

то лучше не масштабировать consumer-часть этого сервиса, а поднимать только один контейнер:

```bash
docker compose up --build
```

В таком режиме:

- `service2` один;
- все сообщения его группы попадают в его локальную память;
- `/messages/received` показывает полную картину для этого демо.

## Если нужно общее хранилище сообщений

Если требуется, чтобы все replicas сервиса видели одну общую картину сообщений, `in-memory` store уже недостаточно.

Нужны другие варианты архитектуры.

### Вариант 1. Общая база данных

Каждый consumer после чтения из Kafka сохраняет сообщение в общее хранилище:

- PostgreSQL
- MySQL
- MongoDB
- Redis

Тогда любой HTTP-инстанс сможет читать общие данные из одной базы.

Плюсы:

- простая и понятная модель;
- `/messages/received` можно сделать общим для всех replicas;
- данные переживают рестарт контейнеров.

Минусы:

- появляется дополнительная инфраструктура;
- нужно проектировать схему хранения;
- нужно думать про идемпотентность записи.

### Вариант 2. Отдельный storage/read-model сервис

Можно сделать отдельный сервис, который:

- читает события из Kafka;
- складывает их в свое хранилище;
- отдает API для чтения агрегированного состояния.

Тогда `service1` и `service2` занимаются только producer/consumer логикой, а чтение истории сообщений выносится в отдельный компонент.

Плюсы:

- чище архитектурное разделение;
- удобно для CQRS/read-model подхода;
- можно независимо масштабировать write и read части.

Минусы:

- это уже отдельный компонент;
- выше сложность системы.

### Вариант 3. Aggregation endpoint

Теоретически основной сервис может собирать `/messages/received` с других worker-инстансов и объединять ответы.

Для демо это возможно, но обычно это слабый вариант.

Почему:

- сервис начинает зависеть от других replicas по сети;
- появляется лишняя сложность;
- это не настоящее общее хранилище, а временная агрегация по живым инстансам.

### Вариант 4. Оставить только логи для демонстрации scaling

Если цель только показать:

- что partitions реально существуют;
- что Kafka распределяет их между несколькими consumer'ами;

то можно ничего не хранить централизованно и использовать только логи контейнеров.

Для учебного демо это часто самый честный вариант.
