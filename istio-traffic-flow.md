# Istio Traffic Flow

Этот файл описывает:

- как в целом идет трафик в Istio service mesh;
- где участвуют `Ingress Gateway`, `Egress Gateway` и `istio-proxy`;
- как будет выглядеть целевая схема для проекта с `service1`, `service2` и Kafka.

## 1. Общая схема трафика в Istio

В Istio есть три основных сценария:

- `north-south ingress` — внешний трафик входит в mesh через `Istio Ingress Gateway`;
- `east-west` — внутренний трафик между сервисами внутри mesh идет через sidecar `istio-proxy`;
- `north-south egress` — трафик из mesh наружу идет либо напрямую из sidecar, либо через `Istio Egress Gateway`.

### 1.1 Общая схема

```text
                           EXTERNAL WORLD
                                |
                                v
                    +--------------------------+
                    |   Istio Ingress Gateway  |
                    |   (Envoy at mesh edge)   |
                    +--------------------------+
                                |
                                v
+------------------------------------------------------------------+
|                          KUBERNETES / ISTIO MESH                 |
|                                                                  |
|   Pod: service1                                                  |
|   +-------------------+        intercepted by iptables          |
|   | app: service1     |  <----------------------------------+    |
|   +-------------------+                                     |    |
|   | sidecar:          |  istio-proxy / Envoy                |    |
|   | istio-proxy       |-------------------------------------+    |
|   +-------------------+                                          |
|            |                                                      |
|            | mTLS / routing / retries / LB / telemetry            |
|            v                                                      |
|   Pod: service2                                                  |
|   +-------------------+                                          |
|   | sidecar:          |  istio-proxy / Envoy                     |
|   | istio-proxy       |-------------------------------------+    |
|   +-------------------+                                     |    |
|   | app: service2     |  <----------------------------------+    |
|   +-------------------+                                          |
|                                                                  |
|   If service2 calls external API:                                |
|                                                                  |
|   service2 app                                                   |
|      -> service2 istio-proxy                                     |
|      -> Istio Egress Gateway   (optional, if configured)         |
|      -> external service                                          |
|                                                                  |
+------------------------------------------------------------------+
```

### 1.2 Как идет трафик между сервисами внутри mesh

Если оба сервиса находятся в mesh и в pod каждого сервиса есть sidecar `istio-proxy`, то внутренний вызов обычно выглядит так:

```text
service1 app
  -> service1 istio-proxy
  -> service2 istio-proxy
  -> service2 app
```

Важно:

- `Ingress Gateway` не участвует во внутреннем вызове `service1 -> service2`;
- `Egress Gateway` тоже не участвует, пока трафик не выходит наружу;
- маршрутизация, балансировка, retries, timeouts, circuit breaking и mTLS применяются на уровне sidecar `istio-proxy`.

### 1.3 Если есть внешний клиент

Когда внешний клиент вызывает сервис внутри mesh, путь выглядит так:

```text
external client
  -> Istio Ingress Gateway
  -> service1 istio-proxy
  -> service1 app
```

Если дальше `service1` вызывает `service2`, то продолжение будет таким:

```text
service1 app
  -> service1 istio-proxy
  -> service2 istio-proxy
  -> service2 app
```

Полный путь:

```text
external client
  -> Istio Ingress Gateway
  -> service1 istio-proxy
  -> service1 app
  -> service1 istio-proxy
  -> service2 istio-proxy
  -> service2 app
```

### 1.4 Если у сервисов несколько реплик

Пример:

- `service1` replicas = 3
- `service2` replicas = 5

Тогда схема выбора конкретного pod сервиса `service2` выглядит так:

```text
service1 app
  -> local service1 istio-proxy
  -> Envoy выбирает один endpoint из service2 replicas
  -> istio-proxy выбранного pod service2
  -> service2 app
```

То есть:

- Kubernetes `Service` предоставляет список endpoints;
- `istio-proxy` на стороне клиента делает load balancing по этим endpoint;
- именно sidecar обычно применяет policy маршрутизации и балансировки.

### 1.5 Если сервис идет наружу

Когда сервис внутри mesh вызывает внешнюю систему:

```text
service app
  -> service istio-proxy
  -> external destination
```

Либо, если настроен отдельный egress gateway:

```text
service app
  -> service istio-proxy
  -> Istio Egress Gateway
  -> external destination
```

`Egress Gateway` нужен, когда требуется централизованно контролировать исходящий трафик:

- безопасность;
- аудит;
- единая точка выхода;
- отдельные политики для внешнего трафика.

## 2. Целевая схема для этого проекта

Ниже приведена схема именно для проекта, где:

- `service1` работает как HTTP API и Kafka client;
- `service2` работает как HTTP API и Kafka client;
- Kafka используется для асинхронного обмена сообщениями в обе стороны;
- между внешним клиентом и сервисами стоит `Istio Ingress Gateway`;
- у приложений есть sidecar `istio-proxy`.

Предположим:

- `service1` и `service2` развернуты в Kubernetes как `Deployment`;
- у каждого pod есть sidecar `istio-proxy`;
- Kafka находится либо внутри кластера, либо доступна как отдельный сервис;
- для Kafka трафик идет как обычный исходящий/внутрисетевой трафик через sidecar'ы.

### 2.1 Topic-модель проекта

В проекте используются два Kafka topic:

- `service1-to-service2`
- `service2-to-service1`

Логика:

- `service1` публикует сообщения в `service1-to-service2`;
- `service2` читает сообщения из `service1-to-service2`;
- `service2` публикует сообщения в `service2-to-service1`;
- `service1` читает сообщения из `service2-to-service1`.

### 2.2 Целевая схема с Istio и Kafka

```text
                               EXTERNAL CLIENT
                                      |
                                      v
                      +--------------------------------+
                      |      Istio Ingress Gateway     |
                      |        (Envoy at edge)         |
                      +--------------------------------+
                               |               |
                               | HTTP          | HTTP
                               v               v
      +---------------------------------------------------------------+
      |                    KUBERNETES / ISTIO MESH                    |
      |                                                               |
      |   service1 pod                                                |
      |   +-----------------------+                                   |
      |   | app: service1         |                                   |
      |   | - POST /messages/send |                                   |
      |   | - GET /messages/recv  |                                   |
      |   +-----------------------+                                   |
      |   | sidecar: istio-proxy  |                                   |
      |   +-----------------------+                                   |
      |             |                                                 |
      |             | produce to topic: service1-to-service2          |
      |             v                                                 |
      |      +-------------------------+                              |
      |      |       Kafka broker      |                              |
      |      | or Kafka bootstrap svc  |                              |
      |      +-------------------------+                              |
      |             ^                                                 |
      |             | consume from topic: service2-to-service1        |
      |             |                                                 |
      |                                                               |
      |   service2 pod                                                |
      |   +-----------------------+                                   |
      |   | app: service2         |                                   |
      |   | - POST /messages/send |                                   |
      |   | - GET /messages/recv  |                                   |
      |   +-----------------------+                                   |
      |   | sidecar: istio-proxy  |                                   |
      |   +-----------------------+                                   |
      |             |                                                 |
      |             | produce to topic: service2-to-service1          |
      |             v                                                 |
      |      +-------------------------+                              |
      |      |       Kafka broker      |                              |
      |      | or Kafka bootstrap svc  |                              |
      |      +-------------------------+                              |
      |             ^                                                 |
      |             | consume from topic: service1-to-service2        |
      |             |                                                 |
      +---------------------------------------------------------------+
```

### 2.3 Более точный путь трафика

#### Внешний HTTP-запрос к `service1`

```text
external client
  -> Istio Ingress Gateway
  -> service1 istio-proxy
  -> service1 app
```

#### `service1` отправляет сообщение в Kafka для `service2`

```text
service1 app
  -> service1 istio-proxy
  -> kafka service / kafka broker
  -> message stored in topic: service1-to-service2
```

#### `service2` читает это сообщение

```text
service2 app (consumer)
  -> service2 istio-proxy
  -> kafka service / kafka broker
  -> reads from topic: service1-to-service2
```

#### `service2` отправляет ответ обратно

```text
service2 app
  -> service2 istio-proxy
  -> kafka service / kafka broker
  -> message stored in topic: service2-to-service1
```

#### `service1` читает ответ

```text
service1 app (consumer)
  -> service1 istio-proxy
  -> kafka service / kafka broker
  -> reads from topic: service2-to-service1
```

### 2.4 Схема в виде последовательности

```text
1. external client
   -> Istio Ingress Gateway
   -> service1 istio-proxy
   -> service1 app

2. service1 app
   -> service1 istio-proxy
   -> Kafka
   -> topic service1-to-service2

3. service2 app
   -> service2 istio-proxy
   -> Kafka
   -> consume topic service1-to-service2

4. service2 app
   -> service2 istio-proxy
   -> Kafka
   -> topic service2-to-service1

5. service1 app
   -> service1 istio-proxy
   -> Kafka
   -> consume topic service2-to-service1
```

### 2.5 Где здесь ingress и egress

Для этого проекта:

- `Istio Ingress Gateway` участвует только при входящем внешнем HTTP-трафике;
- `istio-proxy` sidecar участвует почти во всем сетевом обмене pod'а;
- `Istio Egress Gateway` нужен только если ты хочешь принудительно выводить трафик к Kafka или другим внешним системам через отдельную точку выхода.

Если Kafka развернута внутри того же Kubernetes-кластера и доступна как внутренний сервис, то чаще схема такая:

```text
service1 app
  -> service1 istio-proxy
  -> kafka service

service2 app
  -> service2 istio-proxy
  -> kafka service
```

Если Kafka внешняя и нужен строгий контроль исходящего трафика, схема может стать такой:

```text
service1 app
  -> service1 istio-proxy
  -> Istio Egress Gateway
  -> external Kafka

service2 app
  -> service2 istio-proxy
  -> Istio Egress Gateway
  -> external Kafka
```

### 2.6 Итог

Для проекта с Istio и Kafka трафик делится на два независимых контура:

1. HTTP-вход в сервисы:

```text
external client
  -> Istio Ingress Gateway
  -> service1/service2 istio-proxy
  -> service1/service2 app
```

2. Асинхронный обмен через Kafka:

```text
service1 app
  -> service1 istio-proxy
  -> Kafka
  -> service2 consume

service2 app
  -> service2 istio-proxy
  -> Kafka
  -> service1 consume
```

В этой модели:

- сервисы не вызывают друг друга напрямую для обмена событиями;
- Kafka выступает промежуточным устойчивым хранилищем сообщений;
- Istio контролирует сетевой трафик pod'ов через sidecar `istio-proxy`;
- ingress и egress gateway используются только на границе mesh, а не для каждого внутреннего hop.
