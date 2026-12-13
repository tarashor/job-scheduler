# Розподілений планувальник завдань (Distributed Job Scheduler: Redis 7 + PostgreSQL 16)

[![Kotlin](https://img.shields.io/badge/Kotlin-2.4.0-blue.svg)](https://kotlinlang.org)
[![JDK](https://img.shields.io/badge/JDK-21%2B-orange.svg)](https://openjdk.org)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.4.3-brightgreen.svg)](https://spring.io/projects/spring-boot)
[![Redis](https://img.shields.io/badge/Redis-7%20Alpine-red.svg)](https://redis.io)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16%2B-blue.svg)](https://www.postgresql.org)
![Docker Compose](https://img.shields.io/badge/Docker%20Compose-Ready-blue.svg)
![Tests](https://img.shields.io/badge/Tests-Gradle-brightgreen.svg)

Планувальник приймає разові, відкладені та повторні завдання через REST API або веб-панель. Клієнт може задати пріоритет. Планувальник сам обирає внутрішню чергу, а воркери виконують HTTP-запити, локальні Shell-команди або симуляції.

- **Redis 7** зберігає готові й відкладені завдання, активні захоплення, реєстр воркерів, ліз координатора та чергу помилок (DLQ).
- **PostgreSQL 16** зберігає метадані й стан виконання. Для серії повторів одна транзакція записує план, усі запуски та події Outbox.

---

## Зміст
1. [Мікросервісна декомпозиція](#1-мікросервісна-декомпозиція)
   - [Архітектурна топологія](#архітектурна-топологія)
   - [Діаграма послідовності (Sequence Diagram)](#діаграма-послідовності-sequence-diagram)
   - [Ролі та обов'язки мікросервісів](#ролі-та-обовязки-мікросервісів)
2. [Ядро координації та черг на Redis 7](#2-ядро-координації-та-черг-на-redis-7)
   - [16-шардована відкладена черга (Sharded Sorted Sets)](#16-шардована-відкладена-черга-sharded-sorted-sets)
   - [Розподілений лідерський лізинг та Fencing Tokens (SET NX PX)](#розподілений-лідерський-лізинг-та-fencing-tokens-set-nx-px)
   - [Реєстр воркерів, Heartbeats та Reaper завислих вузлів](#реєстр-воркерів-heartbeats-та-reaper-завислих-вузлів)
   - [Dead Letter Queue (DLQ) та повторна обробка](#dead-letter-queue-dlq-та-повторна-обробка)
   - [Token Bucket Rate Limiting та Concurrency Control](#token-bucket-rate-limiting-та-concurrency-control)
3. [Сховище метаданих та Transactional Outbox на PostgreSQL 16](#3-сховище-метаданих-та-transactional-outbox-на-postgresql-16)
   - [Вирішення проблеми Dual-Write через Transactional Outbox Pattern](#вирішення-проблеми-dual-write-через-transactional-outbox-pattern)
   - [Канонічна архітектура «Database-per-Microservice»](#канонічна-архітектура-database-per-microservice)
4. [Моделі даних та сховища (Де що зберігається)](#4-моделі-даних-та-сховища-де-що-зберігається)
   - [Діаграма сутностей (Entity Relationship Diagram)](#діаграма-сутностей-entity-relationship-diagram)
   - [Опис доменних моделей коду](#опис-доменних-моделей-коду)
   - [Матриця фізичного зберігання: Де що зберігається](#матриця-фізичного-зберігання-де-що-зберігається)
   - [SQL DDL Схеми таблиць у PostgreSQL](#sql-ddl-схеми-таблиць-у-postgresql)
5. [Поглиблені теми для системного дизайну](#5-поглиблені-теми-для-системного-дизайну)
   - [Збої воркерів: Сценарій 1 (до виконання) та Сценарій 2 (після виконання, до ACK)](#збої-воркерів-сценарій-1-до-виконання-та-сценарій-2-після-виконання-до-ack)
   - [Чому неможливий мережевий Exactly-Once та як реалізовано Effectively Exactly-Once](#чому-неможливий-мережевий-exactly-once-та-як-реалізовано-effectively-exactly-once)
   - [Захист від Split-Brain через Fencing Tokens](#захист-від-split-brain-через-fencing-tokens)
   - [Детальне архітектурне обґрунтування: Чому обрано Redis/Postgres замість Kafka](#детальне-архітектурне-обґрунтування-чому-обрано-redispostgres-замість-kafka)
   - [Точність старту завдань](#точність-старту-завдань)
6. [Багатомодульна структура кодової бази](#6-багатомодульна-структура-кодової-бази)
7. [Запуск мікросервісів](#7-запуск-мікросервісів)
   - [Варіант A: Docker Compose (Redis 7 + PostgreSQL 16 + Мікросервіси)](#варіант-a-docker-compose-redis-7--postgresql-16--мікросервіси)
   - [Варіант B: Локальний запуск через Gradle](#варіант-b-локальний-запуск-через-gradle)
   - [Інтерактивна веб-панель керування (Dashboard)](#інтерактивна-веб-панель-керування-dashboard)
8. [Повний довідник REST API (з прикладами cURL)](#8-повний-довідник-rest-api-з-прикладами-curl)
9. [Верифікація тестового набору](#9-верифікація-тестового-набору)

---

## 1. Мікросервісна декомпозиція

Compose запускає API, координаторів і воркерів як окремі процеси. Nginx розподіляє HTTP-запити між репліками API. Усі компоненти використовують спільні Redis та PostgreSQL через окремі адаптери сховищ.

### Архітектурна топологія

```mermaid
flowchart TD
    Client["REST-клієнт або веб-панель"] -->|"HTTP :8080"| Proxy["Nginx · scheduler-api-proxy"]
    Proxy --> API["scheduler-api · репліки"]

    Coord["scheduler-coordinator · репліки (типово 2)"]

    subgraph Workers["Воркери Compose"]
        W1["scheduler-worker-1 · репліки"]
        W2["scheduler-worker-2 · worker-beta"]
    end

    PG[("PostgreSQL 16<br/>Завдання, серії, стан, Outbox")]
    Redis[("Redis 7<br/>Готові завдання, захоплення, DLQ,<br/>ліз координатора, heartbeats")]
    Target["HTTP-ціль"]
    Shell["Shell / симуляція в контейнері воркера"]

    API <-->|"Метадані, серії та статуси"| PG
    API <-->|"Постановка разових завдань, стан черги та DLQ"| Redis

    Coord <-->|"Outbox серій та стан виконання"| PG
    Coord <-->|"Ліз, публікація серій та відновлення"| Redis

    W1 <-->|"Забір готових завдань, ACK та heartbeats"| Redis
    W2 <-->|"Забір готових завдань, ACK та heartbeats"| Redis
    W1 -->|"Стан виконання й результат"| PG
    W2 -->|"Стан виконання й результат"| PG
    W1 --> Target
    W2 --> Target
    W1 --> Shell
    W2 --> Shell
```

---

### Діаграма послідовності (Sequence Diagram)

Серія повторів зберігається однією транзакцією. Кожен запуск отримує власний ідентифікатор, час та статус.

```mermaid
sequenceDiagram
    actor Client as Клієнт
    participant API as scheduler-api
    participant PG as PostgreSQL
    participant Coord as scheduler-coordinator
    participant Redis as Redis
    participant Worker as scheduler-worker
    participant Action as HTTP / Shell / симуляція

    alt Разове або відкладене завдання
        Client->>API: POST /api/tasks
        API->>PG: Зберегти завдання й стан виконання
        API->>Redis: Поставити завдання в чергу
        API-->>Client: 201 Created, TaskSpec
    else Серія повторних запусків
        Client->>API: POST /api/tasks/series
        API->>PG: Одна транзакція для серії, запусків та Outbox
        API-->>Client: 201 Created, TaskSeries
        Coord->>PG: Прочитати події серій зі статусом PENDING
        Coord->>Redis: Поставити запуски в чергу з дедуплікацією
        Coord->>PG: Позначити події DISPATCHED
    end

    Worker->>Redis: Захопити завдання з часом старту до поточного моменту включно
    Redis-->>Worker: TaskInstance і claimToken
    Worker->>PG: Записати RUNNING і час старту
    Worker->>Action: Почати виконання
    Action-->>Worker: Результат
    opt Відновлювана помилка або вичерпано спроби
        Worker->>Redis: Поставити повтор із затримкою або додати до DLQ
    end
    Worker->>PG: Зберегти стан і результат спроби
    Worker->>Redis: Підтвердити захоплення через ACK
    Client->>API: GET /api/tasks/{taskId}
    API->>PG: Прочитати завдання та стан виконання
    API-->>Client: 200 OK, TaskSpec
```

---

### Ролі та обов'язки мікросервісів

| Мікросервіс | Модуль коду | Сховища в Compose | Стратегія масштабування | Основна відповідальність |
| :--- | :--- | :--- | :--- | :--- |
| **`scheduler-api`** | `scheduler-api` | PostgreSQL + Redis | Репліки за Nginx | REST API, веб-панель, створення завдань і серій, перегляд результатів. |
| **`scheduler-coordinator`** | `scheduler-coordinator` | PostgreSQL + Redis | Два активні вузли, які також вибирають лідера | Публікація подій серій, відновлення прострочених захоплень і завдань зниклих воркерів. |
| **`scheduler-worker`** | `scheduler-worker` | Redis + PostgreSQL | Репліки і слоти виконання | Забір готових завдань, виконання дій, запис статусу в PostgreSQL, heartbeats та ACK у Redis. |
| **`scheduler-common`** | `scheduler-common` | — | Спільна бібліотека | Доменні моделі, прикладні сервіси, інтерфейси й адаптери сховищ. |

**Навіщо потрібен координатор**

- **Публікація серій.** Коли клієнт планує п’ять запусків, API зберігає всі п’ять у PostgreSQL разом із подіями Outbox. Координатор читає ці події та ставить запуски в Redis із запланованим часом кожного. Якщо Redis тимчасово недоступний, події залишаються в Outbox для наступної спроби. [Диспетчер Outbox](scheduler-coordinator/src/main/kotlin/com/tarashor/scheduler/outbox/TransactionalOutboxDispatcher.kt)
- **Відновлення після збою воркера.** Координатор повертає завдання з простроченим лізом захоплення до черги. Якщо воркер перестає надсилати heartbeats, координатор може знайти його активні завдання та застосувати політику повторів. [Цикл відновлення](scheduler-coordinator/src/main/kotlin/com/tarashor/scheduler/coordinator/SchedulerCoordinator.kt)

Для цих операцій достатньо одного координатора. За замовчуванням Compose запускає дві активні репліки, щоб публікація серій і відновлення завдань тривали, якщо одна зупиниться. Якщо зупиняться всі координатори, воркери й далі зможуть забирати готові завдання безпосередньо з Redis. Нові запуски серій в Outbox і покинуті завдання чекатимуть на запуск координатора. [Конфігурація Docker Compose](docker-compose.yml)

---

## 2. Ядро координації та черг на Redis 7

Redis зберігає чергу виконання та оперативний стан кластера. Бали в ZSET — часові мітки у мілісекундах від Unix epoch.

```text
Redis 7
├── Готові й відкладені завдання
│   ├── scheduler:queue:ready:{0..15}      ZSET · NORMAL, ID → час запуску
│   ├── scheduler:queue:ready:urgent       ZSET · URGENT, ID → час запуску
│   ├── scheduler:queue:ready:bulk         ZSET · BULK, ID → час запуску
│   └── scheduler:queue:payloads           Hash · ID → TaskInstance
├── Активні захоплення
│   ├── scheduler:queue:processing        Hash · ID → TaskInstance
│   ├── scheduler:queue:processing:deadlines  ZSET · ID → кінець лізу
│   └── scheduler:queue:processing:tokens    Hash · ID → claimToken
├── scheduler:queue:series-dispatches     Hash · маркери доставки запусків серій
├── scheduler:queue:dlq                   Hash · ID запису → DeadLetterEntry
├── scheduler:workers                    Hash · ID воркера → WorkerInfo
├── scheduler:lease:leader               String з TTL · LeaderLease
└── scheduler:lease:fencing_seq          Лічильник INCR
```

### 16-шардована відкладена черга (Sharded Sorted Sets)

- `NORMAL` розподіляється між 16 ZSET за формулою `(taskInstanceId.hashCode() and 0x7FFFFFFF) % 16`. Для `URGENT` і `BULK` використовуються окремі ZSET.
- Початковий шард `NORMAL` змінюється за round-robin. Порядок перегляду пріоритетів визначає `DispatchOrder`.
- Один виклик Lua переглядає відповідні ZSET через `ZRANGE … BYSCORE` і атомарно переносить знайдене готове завдання в `processing`. Скрипт записує токен і строк захоплення.
- Воркери забирають завдання лише після часу старту. Після завершення обробки ACK із відповідним `claimToken` прибирає активне захоплення.

[Реалізація черги Redis](scheduler-common/src/main/kotlin/com/tarashor/scheduler/storage/RedisStorage.kt)

### Розподілений лідерський лізинг та Fencing Tokens (SET NX PX)

- Координатор намагається захопити `scheduler:lease:leader` через `SET … NX PX`. Типовий строк лізу — 6 секунд, інтервал перевірки й подовження — 2 секунди.
  ```redis
  SET scheduler:lease:leader <LeaderLease_JSON> NX PX 6000
  ```
- Кожна спроба Redis-захоплення виконує `INCR scheduler:lease:fencing_seq`. Токени успішних лізів можуть мати пропуски.
- Репліки координатора в Compose працюють у режимі active-active для Outbox і відновлення завдань. API повертає ID і токен поточного лізу в `/api/health`.

### Реєстр воркерів, Heartbeats та Reaper завислих вузлів

- Воркер приблизно кожні 2 секунди оновлює `scheduler:workers`. Запис містить статус, місткість, поточне навантаження та ID активних завдань.
- Під час типового циклу координатора раз на секунду `WorkerReconciliationService` перевіряє записи. Воркер зі статусом `HEALTHY` переходить у `DEAD` після більш ніж 8 секунд без heartbeat. Координатор знаходить його активні завдання в історії виконання і застосовує політику повторів.
- Окремий reaper перевіряє строк захоплення в черзі. Для Redis він становить 60 секунд від захоплення, після чого прострочене завдання може знову стати доступним.

### Dead Letter Queue (DLQ) та повторна обробка

- Перша спроба має номер `1`. Після невдалої спроби черга планує повтор з експоненційною затримкою та випадковим зсувом. Після вичерпання `maxAttempts` виконання отримує стан `DEAD_LETTER`.
- Redis зберігає `DeadLetterEntry` в хеші `scheduler:queue:dlq`. Запис містить дію, номер спроби, причину помилки й час збою.
- `POST /api/dlq/{id}/retry` або кнопка **Retry** скидає номер спроби до `1` і повертає завдання в чергу з поточним часом старту.

### Token Bucket Rate Limiting та Concurrency Control

- У Compose паралельність задає `WORKER_CAPACITY`, типово `4` слоти на репліку. `WORKER_URGENT_SLOTS` резервує частину слотів для `URGENT`, типово `0`. Спільні слоти беруть завдання всіх пріоритетів.
- `QueueRateLimiterRegistry` і `QueueDispatchService` містять окрему реалізацію push-диспетчеризації з Token Bucket. Compose використовує pull-цикл воркерів, тому поля `rateLimits` у відповіді API мають значення для сумісності.
- `Pause` і `Resume` оновлюють стан у каталозі черг. `Purge` видаляє записи очікуваних завдань із каталогу. Pull-цикл Compose працює окремо від цих операцій над каталогом.

---

## 3. Сховище метаданих та Transactional Outbox на PostgreSQL 16

### Вирішення проблеми Dual-Write через Transactional Outbox Pattern

Запис метаданих у PostgreSQL і постановка завдання в Redis є двома окремими операціями. Збій між ними може залишити збережене завдання без запису в черзі.

1. Для `POST /api/tasks/series` PostgreSQL зберігає `cloud_task_series`, записи в `cloud_tasks` і `task_instances` та події в `outbox_events` в одній транзакції. Повторний запит за тим самим `seriesId` повертає збережений план.
2. Кожна репліка координатора приблизно кожні 500 мс читає до 100 очікуваних подій серій за цикл. Lua-скрипт записує маркер доставки разом із завданням у Redis. Після успішної публікації координатор позначає подію `DISPATCHED`.
3. Разове `POST /api/tasks` зберігає стан і ставить завдання в чергу безпосередньо в межах запиту. Транзакційний шлях PostgreSQL з Outbox описаний для серій.

### Канонічна архітектура «Database-per-Microservice»

Код розділяє інтерфейси сховищ на доменні порти. У Compose ці порти підключені до **однієї спільної бази PostgreSQL та одного Redis**.

- API записує завдання та серії і читає результати.
- Координатори читають Outbox і стан виконання в PostgreSQL, публікують запуски й відновлюють захоплення через Redis.
- Воркери не мають власного тому даних. Вони читають чергу зі спільного Redis та пишуть стан виконання в спільний PostgreSQL.

---

## 4. Моделі даних та сховища (Де що зберігається)

Доменні типи визначені у [Models.kt](scheduler-common/src/main/kotlin/com/tarashor/scheduler/core/model/Models.kt) та серіалізуються через `kotlinx.serialization`. Більшість SQL-таблиць зберігає ключі для пошуку, а решту моделі — в полі `json_data`.

### Діаграма сутностей (Entity Relationship Diagram)

Діаграма показує зв’язки моделей. У PostgreSQL відповідність між записами встановлюється за ідентифікаторами та полями JSON.

```mermaid
erDiagram
    QUEUE_SPEC ||--o{ TASK_SPEC : "логічна черга"
    TASK_SERIES o|--|{ TASK_SPEC : "запуски серії"
    TASK_SPEC ||--|| TASK_TARGET : "HTTP, Shell або симуляція"
    TASK_SPEC ||--o| TASK_INSTANCE : "стан виконання"
    TASK_INSTANCE ||--o| OUTBOX_EVENT : "доставка запуску серії"
    TASK_INSTANCE ||--o{ DEAD_LETTER_ENTRY : "помилки після спроб"
    WORKER_INFO o|--o{ TASK_INSTANCE : "призначений воркер"

    TASK_SERIES {
        string seriesId
        list runs
    }
    TASK_SPEC {
        string taskId
        string queueId
        string seriesId
        long scheduleTimeEpochMs
        enum priority
    }
    TASK_INSTANCE {
        string executionId
        string assignedWorkerId
        long scheduledAtEpochMs
        enum status
        int attempt
        string claimToken
    }
    OUTBOX_EVENT {
        string eventId
        string aggregateType
        enum status
    }
```

---

### Опис доменних моделей коду

#### 1. Моделі Google Cloud Tasks

- **`QueueSpec`** — ідентифікатор, стан і метадані логічної черги. `rateLimits` і `retryConfig` доступні у відповідях API.
- **`TaskSpec`** — ID, логічна черга, опціональний `seriesId`, запланований час, `priority`, ціль, стан і номер спроби. `scheduleTimeEpochMs` задає початковий час, а `scheduledAtEpochMs` відображає час поточної спроби.
- **`TaskTarget`** — `HttpRequest`, `Shell` або `Simulate`. Для HTTP команда воркера бере метод, тіло й заголовки з цілі. Shell-команда виконується середовищем воркера.
- **`TaskSeriesRequest`** — `seriesId`, шаблон `task`, кількість запусків `count` та `intervalMs`. **`TaskSeries`** повертає згенеровані запуски.
- **`QueueStats`** — стан черги й лічильники за станами. Для агрегування сервіс бере до 1000 завдань черги.

#### 2. Моделі черги виконання та історії (Batch/Cron сумісність)

- **`JobExecution`** (також `TaskInstance`) — поточний стан запуску зі спробою, пріоритетом, дією, запланованим часом, значенням `claimToken` та результатом. Для задач REST API `triggerSource` має значення `CLOUD_TASKS`.
- Клас `PostgresTaskStore` поєднує `cloud_tasks` із відповідним `task_instances` для читання стану, часу старту та результату.
- **`JobSpec`**, **`ScheduleSpec`** і **`JobRun`** описують історичні записи Cron/Batch. Координатор і поточний REST API працюють із разовими завданнями та серіями повторів.

#### 3. Моделі кластерної координації та надійності

- **`WorkerInfo`** — ID, місткість, завантаження, час останнього heartbeat, стан та активні завдання воркера.
- **`LeaderLease`** — ID лідера, `fencingToken` та часові мітки лізу.
- **`OutboxEvent`** — серіалізований запуск і стан доставки. Для серій `aggregateType` має значення `TASK_SERIES_RUN`.
- **`DeadLetterEntry`** — екземпляр завдання, причина помилки та час переміщення в DLQ.

---

### Матриця фізичного зберігання: Де що зберігається

| Дані | [Redis 7](scheduler-common/src/main/kotlin/com/tarashor/scheduler/storage/RedisStorage.kt) | [PostgreSQL 16](scheduler-common/src/main/kotlin/com/tarashor/scheduler/storage/PostgresStores.kt) | [SQLite](scheduler-common/src/main/kotlin/com/tarashor/scheduler/storage/SqliteStores.kt) | [In-memory](scheduler-common/src/main/kotlin/com/tarashor/scheduler/storage/InMemoryStores.kt) | Патерн доступу |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Готові й захоплені завдання | ZSET та хеші `scheduler:queue:*` | — | `InMemoryTaskQueue` у конфігурації SQLite | `InMemoryTaskQueue` | Redis Lua за часом і пріоритетом |
| `TaskInstance`, стан виконання | `scheduler:instances` у режимі лише Redis | `task_instances` у Compose | `task_instances` | Мапа за ID | Пошук за `instance_id` і читання разом із `cloud_tasks` |
| `QueueSpec` і `TaskSpec` | Адаптери в пам’яті процесу в режимі лише Redis | `queues` і `cloud_tasks` | `queues` і `cloud_tasks` | Мапи за ID | Точкове читання та список завдань за чергою й станом |
| `TaskSeries` | Маркери доставки, план зберігається в PostgreSQL у Compose | `cloud_task_series` | Локальний стан сервісу | Локальний стан сервісу | Повторний запит за `seriesId` повертає збережений план |
| `OutboxEvent` | `scheduler:outbox` в адаптері Redis | `outbox_events` для серій | `outbox_events` | Мапа за ID | Опитування `PENDING`, підтвердження `DISPATCHED` |
| `LeaderLease` і `WorkerInfo` | `scheduler:lease:leader` і `scheduler:workers` | — | Ліз у пам’яті, `workers` у SQLite | Ліз і мапа воркерів | TTL лізу й періодичні heartbeats |
| `DeadLetterEntry` | Хеш `scheduler:queue:dlq` | — | Пам’ять процесу | Мапа за ID | Список і повторний запуск за ID запису |
| Історичні `JobSpec` і `JobRun` | `scheduler:jobs` і `scheduler:runs` в адаптері Redis | `jobs` і `job_runs` | `jobs` і `job_runs` | Мапи за ID | Доступ через адаптери збереження |

---

### SQL DDL Схеми таблиць у PostgreSQL

Таблиці й індекси ініціалізують адаптери в [PostgresStores.kt](scheduler-common/src/main/kotlin/com/tarashor/scheduler/storage/PostgresStores.kt).

```sql
-- 1. Каталог черг
CREATE TABLE IF NOT EXISTS queues (
    queue_id VARCHAR(255) PRIMARY KEY,
    state VARCHAR(50) NOT NULL,
    json_data TEXT NOT NULL,
    created_at BIGINT NOT NULL
);

-- 2. Завдання і прийняті серії повторів
CREATE TABLE IF NOT EXISTS cloud_tasks (
    task_id VARCHAR(255) PRIMARY KEY,
    queue_id VARCHAR(255) NOT NULL,
    status VARCHAR(50) NOT NULL,
    schedule_time BIGINT NOT NULL,
    created_at BIGINT NOT NULL,
    json_data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cloud_tasks_queue_sched
    ON cloud_tasks(queue_id, status, schedule_time ASC);

CREATE TABLE IF NOT EXISTS cloud_task_series (
    series_id VARCHAR(64) PRIMARY KEY,
    json_data TEXT NOT NULL
);

-- 3. Стан виконання
CREATE TABLE IF NOT EXISTS task_instances (
    instance_id VARCHAR(255) PRIMARY KEY,
    run_id VARCHAR(255) NOT NULL,
    job_id VARCHAR(255) NOT NULL,
    task_id VARCHAR(255) NOT NULL,
    status VARCHAR(50) NOT NULL,
    scheduled_at BIGINT NOT NULL,
    json_data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_task_instances_run_id ON task_instances(run_id);
CREATE INDEX IF NOT EXISTS idx_task_instances_status ON task_instances(status);

-- 4. Транзакційний Outbox, тип події міститься в json_data
CREATE TABLE IF NOT EXISTS outbox_events (
    event_id VARCHAR(255) PRIMARY KEY,
    aggregate_id VARCHAR(255) NOT NULL,
    status VARCHAR(50) NOT NULL,
    created_at BIGINT NOT NULL,
    dispatched_at BIGINT,
    json_data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_outbox_events_status
    ON outbox_events(status, created_at ASC);

-- 5. Історичні записи JobSpec і JobRun
CREATE TABLE IF NOT EXISTS jobs (
    job_id VARCHAR(255) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    json_data TEXT NOT NULL,
    created_at BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_created_at ON jobs(created_at DESC);

CREATE TABLE IF NOT EXISTS job_runs (
    run_id VARCHAR(255) PRIMARY KEY,
    job_id VARCHAR(255) NOT NULL,
    status VARCHAR(50) NOT NULL,
    triggered_at BIGINT NOT NULL,
    json_data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_job_runs_job_id ON job_runs(job_id);
CREATE INDEX IF NOT EXISTS idx_job_runs_triggered_at ON job_runs(triggered_at DESC);
```

---

## 5. Поглиблені теми для системного дизайну

### Функціональні та нефункціональні вимоги

**Функціональні вимоги (FR)**

| ID | Вимога | Поведінка системи |
| :--- | :--- | :--- |
| FR-01 | Разовий запуск | `POST /api/tasks` приймає завдання для негайного запуску або на заданий час `scheduleTimeEpochMs`. |
| FR-02 | Серія запусків | `POST /api/tasks/series` приймає від 1 до 100 запусків. Для кількох запусків задається додатний фіксований інтервал. Кожен запуск має власний ідентифікатор, час і стан. |
| FR-03 | Внутрішня маршрутизація | Клієнт може вказати `URGENT`, `NORMAL` або `BULK`. Типове значення — `NORMAL`. Планувальник сам вибирає внутрішню чергу для завдань, поданих через `/api/tasks` і `/api/tasks/series`. |
| FR-04 | Типи дій | Воркер виконує HTTP-запит, локальну Shell-команду або симуляцію. |
| FR-05 | Перегляд і керування завданнями | API повертає список і стан завдань, підтримує `Run Now` і видалення запису завдання. Видалення ще не захопленого запуску серії також прибирає його з черги Redis. |
| FR-06 | Повтори після помилок | Планувальник повторює невдалу дію із затримкою в межах ліміту спроб. Після вичерпання спроб завдання потрапляє до DLQ, звідки оператор може повторно поставити його в чергу. |
| FR-07 | Повторне надсилання запиту | Повторне створення активного завдання з тим самим `taskId` повертає збережене завдання. Повторний запит із тим самим `seriesId` повертає збережений план серії. |
| FR-08 | Операційний огляд | Через API та веб-панель оператор може переглядати черги, стан воркерів і записи DLQ. |

**Нефункціональні вимоги (NFR)**

| ID | Вимога | Критерій та перевірка |
| :--- | :--- | :--- |
| NFR-01 | Точність старту ±2 с | Коли в потрібний момент доступний слот для пріоритету завдання, фактичний старт дії має відбутися в межах ±2 с включно від запланованого часу. Для `10:02:00` допустиме вікно від `10:01:58` до `10:02:02`. [Регресійний тест](scheduler-worker/src/test/kotlin/com/tarashor/scheduler/worker/ScheduledTaskPrecisionTest.kt) перевіряє всі три пріоритети та випадок, коли завдання з ранішим часом додається після завдання з пізнішим часом. |
| NFR-02 | Пропускна здатність і масштабування | Репліки API та воркерів мають масштабуватися окремо. У Redis завдання `NORMAL` розподіляються між 16 шардами. Команда налаштовує місткість воркерів і резерв для `URGENT` через `WORKER_CAPACITY` і `WORKER_URGENT_SLOTS`. Пропускну здатність слід вимірювати під навантаженням разом із затримкою старту. |
| NFR-03 | Атомарність збереження серії | У конфігурації з PostgreSQL план серії, усі її запуски й події Outbox мають зберігатися однією транзакцією. У разі помилки транзакція відкочується цілком. |
| NFR-04 | Відновлення після збою воркера | Redis-лізи захоплень і heartbeats дають змогу відновити обробку після збою. Дія із зовнішніми наслідками може виконатися повторно, тому для дедуплікації потрібна підтримка з боку цільової системи. |
| NFR-05 | Спостережуваність | Стан завдання й номер спроби мають бути доступні через API та веб-панель. API також повертає збережений результат виконання, а записи DLQ містять причину помилки. |

### Оцінка пропускної здатності та масштаб (10k QPS)

**10 000 завдань/с** — сценарій для оцінки навантаження. Підтверджена пропускна здатність залежить від часу виконання, кількості слотів, розподілу пріоритетів і пропускної здатності Redis та PostgreSQL.

- За сталої частоти 10 000 завдань/с це близько 864 млн завдань за добу.
- За умовного розміру payload 1 КБ це близько 10 МБ/с вхідних даних, без урахування відповідей і записів у сховища.
- Під час вимірювання навантаження окремо відстежуйте частоту прийому, частоту завершення і відхилення фактичного старту від розкладу. Тест точності в репозиторії перевіряє часовий допуск, а 10 000 завдань/с залишається розрахунковим сценарієм.

---

### Збої воркерів: Сценарій 1 (до виконання) та Сценарій 2 (після виконання, до ACK)

Захоплення завдання, запис результату та ACK відбуваються на різних етапах. Межа збою визначає, чи могла зовнішня дія вже відбутися.

#### Сценарій 1: Воркер впав ДО або ПІД ЧАС виконання операції

1. Після захоплення завдання Redis зберігає payload, токен і строк лізу. На початку спроби воркер записує `RUNNING` і власний ID до PostgreSQL.
2. Якщо зареєстрований воркер зі статусом `HEALTHY` припиняє heartbeats, `WorkerReconciliationService` позначає його `DEAD` після 8 секунд. Сервіс знаходить активні записи, закріплені за цим ID, підтверджує старе захоплення за токеном і планує повтор із backoff або DLQ.
3. Окремий reaper повертає завдання з простроченим Redis-захопленням у стан готовності, зокрема коли воркер зник до запису `RUNNING`. Строк лізу Redis становить 60 секунд від захоплення.

#### Сценарій 2: Воркер ВИКОНАВ операцію, але впав ДО відправлення ACK (Two Generals' Problem)

1. Цільовий сервіс може успішно виконати дію до того, як воркер збереже результат і підтвердить захоплення.
2. Відновлення простроченого захоплення може повторно поставити цей запуск у чергу.
3. Для дій із зовнішніми наслідками цільовий сервіс має дедуплікувати повторні запити. Так зберігається одна бізнес-операція навіть після кількох спроб.

---

### Чому неможливий мережевий Exactly-Once та як реалізовано Effectively Exactly-Once

Після розриву HTTP-з’єднання воркер може знати лише те, що підтвердження не надійшло. Цільовий сервіс міг уже прийняти й виконати дію. Тому ідемпотентність подання та ідемпотентність бізнес-дії — окремі властивості.

#### Реалізація ідемпотентності в коді:

1. **Разове подання.** Для активного завдання повторний `taskId` повертає наявний запис. Після завершення цей ID можна використати знову.
2. **Серія.** Повторний `seriesId` повертає початковий план із тими самими ID запусків. Маркери `scheduler:queue:series-dispatches` дедуплікують повторну публікацію початкових подій Outbox у Redis.
3. **Зовнішній HTTP-запит.** Воркер передає заголовки з `task.target.headers`. Для дедуплікації бізнес-дії передайте стабільний ключ для кожного незалежного запуску, а на цільовому сервісі обробляйте повтори цього ключа. Для серії всі запуски успадковують заголовки шаблону, тому ключ окремого запуску потрібно узгоджувати з одержувачем.

```http
Idempotency-Key: report-preview-20261213-1
```

---

### Захист від Split-Brain через Fencing Tokens

Ліз координатора має `fencingToken`, який входить до стану лідерства. Адаптер перевіряє ID власника й токен під час подовження та звільнення лізу. У Redis така перевірка й оновлення виконуються окремими командами.

У Compose кожна репліка координатора може обробляти Outbox і відновлювати завдання. Дедуплікацію первинної публікації серій забезпечує маркер у Redis, а підтвердження захоплення перевіряє окремий `claimToken`. Перевірка лідерського токена обмежена операціями з лізом координатора. API стану кластера показує токен поточного лізу.

---

### Детальне архітектурне обґрунтування: Чому обрано Redis/Postgres замість Kafka

Воркер запитує, яке завдання вже можна виконати з урахуванням часу й пріоритету. Redis використовує запланований час як оцінку елемента у відсортованій множині (ZSET), тому воркер може вибрати готове завдання за часом. Споживач Kafka читає записи послідовно в межах партиції, відстежуючи свою позицію через offset.

- **Старт за розкладом.** Якщо завдання на `10:10` надійшло першим, а завдання того самого пріоритету на `10:02` — пізніше, друге стає доступним воркеру о `10:02`. Вибірка за часом допомагає виконати вимогу точності старту ±2 с за наявності відповідного вільного слота. З Kafka час готовності визначав би окремий планувальник, який утримував би майбутні завдання до настання їхнього часу.
- **Пріоритет.** Планувальник розміщує `URGENT`, `NORMAL` і `BULK` в окремих внутрішніх чергах і визначає порядок їхнього перегляду. Клієнт може вказати пріоритет, а вибір черги виконує система. З Kafka цю політику довелося б реалізувати на рівні застосунку, наприклад поверх окремих потоків.
- **Підтвердження, повтор і відновлення.** Lua-скрипт Redis атомарно захоплює завдання, записуючи токен і строк лізу. Воркер підтверджує конкретне захоплення за токеном. Після помилки планувальник може відкласти повтор цього завдання, а після збою воркера — відновити обробку простроченого захоплення. Offset Kafka відображає позицію групи споживачів у партиції. Стан окремого завдання й час повтору потребували б прикладної логіки.

Redis обслуговує диспетчеризацію, а PostgreSQL зберігає стан, результати та плани серій. Kafka доречна як журнал подій, коли кільком незалежним групам споживачів потрібно повторно читати історію виконання.

#### Порівняльна матриця можливостей

| Характеристика | Redis ZSET і PostgreSQL у проєкті | Як це співвідноситься з журналом Kafka | Вибір у репозиторії |
| :--- | :--- | :--- | :--- |
| **Старт за розкладом** | Відбір за часом старту зі ZSET. | Час доступності завдання потребує окремої логіки планування поверх журналу. | Redis ZSET |
| **Підтвердження й повтор** | Підтвердження конкретного захоплення, окремі повтори та DLQ. | Позиція споживача в партиції та стан виконання окремого завдання моделюються окремо. | Лізи завдань |
| **Пріоритети** | Внутрішні групи `URGENT`, `NORMAL`, `BULK` і порядок їхнього перегляду. | Пріоритет потребує окремої організації потоків та політики споживання. | Вибір усередині планувальника |
| **Стан і відновлення** | Стан завдання у PostgreSQL, серії з Outbox, захоплення та heartbeats у Redis. | Журнал може зберігати події, а поточний стан визначає прикладний шар. | Redis + PostgreSQL |

#### Продакшн-патерн: Гібридна архітектура

Гібридний шлях реалізовано через PostgreSQL і Redis. Разові запити API публікує безпосередньо, а серії проходять через транзакційний Outbox.

```mermaid
flowchart TD
    Client["Клієнт"] --> API["scheduler-api"]
    API -->|"Разове завдання · стан"| PG[("PostgreSQL")]
    API -->|"Разове завдання · постановка"| Queue[("Redis · пріоритетні ZSET")]
    API -->|"Серія · одна транзакція"| Outbox["PostgreSQL · серія, запуски та Outbox"]
    Outbox -->|"PENDING"| Coord["Диспетчери координаторів"]
    Coord -->|"Публікація з маркером доставки"| Queue
    Coord -->|"DISPATCHED"| Outbox
    Queue -->|"Захоплення готового завдання"| Worker["Воркер"]
    Worker -->|"Поточний стан і результат"| PG
    Worker -->|"ACK, повтор або DLQ"| Queue
```

---

### Канонічна архітектура «Database-per-Microservice» для High-Load (10k QPS)

Розмежування відповідальності в коді реалізовано через окремі порти, адаптери й пули з’єднань. Сервіси Compose спільно використовують одну PostgreSQL і один Redis. Пропускна здатність 10 000 QPS — орієнтир для навантажувальної перевірки цієї топології.

#### Архітектурна топологія ізольованих сховищ

```mermaid
flowchart LR
    API["API · ApiPostgresPool"]
    Coord["Координатори · CoordinatorPostgresPool"]
    Worker["Воркери · WorkerRunHistoryPool"]

    subgraph SharedPG["Спільний PostgreSQL 16"]
        Tasks["queues · cloud_tasks · cloud_task_series"]
        History["task_instances"]
        Events["outbox_events"]
    end

    subgraph SharedRedis["Спільний Redis 7"]
        Ready["ZSET готових завдань<br/>payloads, processing, DLQ"]
        Registry["Реєстр воркерів і ліз координатора"]
    end

    API <-->|"Каталог і серії"| Tasks
    API -->|"Створення стану й читання результатів"| History
    API -->|"Транзакція серії"| Events
    API <-->|"Разові завдання й операції DLQ"| Ready
    API -->|"Читання стану кластера"| Registry

    Coord <-->|"Опитування та підтвердження"| Events
    Coord <-->|"Відновлення завдань"| History
    Coord <-->|"Доставка та повернення захоплень"| Ready
    Coord <-->|"Heartbeats та лідерський ліз"| Registry

    Worker <-->|"Захоплення, ACK, повтори"| Ready
    Worker -->|"Heartbeats"| Registry
    Worker -->|"Старт і результат"| History
```

#### Декомпозиція та моделі даних за мікросервісами:

| Мікросервіс | Сховище в Compose | Модель та патерн доступу | Життєвий цикл даних |
| :--- | :--- | :--- | :--- |
| **`scheduler-api`** | PostgreSQL + Redis | Запис і читання каталогу, створення серій та подій Outbox, надсилання разових завдань у Redis. | PostgreSQL зберігає завдання та серії, а Redis — доставку й поточну чергу. |
| **`scheduler-coordinator`** | PostgreSQL + Redis | Опитування Outbox, перевірка heartbeats та строків захоплення, відновлення виконань. | Події переходять у `DISPATCHED`, прострочені захоплення повертаються в чергу. |
| **`scheduler-worker`** | Redis + PostgreSQL | Читання готових завдань, запис стану спроби, ACK і heartbeats. | Redis прибирає активне захоплення після ACK. PostgreSQL зберігає поточний стан і результат. |

---

### Шардована відкладена черга (16 Shards) для ліквідації ботлнеку Redis

Шардування розподіляє `NORMAL` між 16 меншими множинами. У Compose всі ключі обслуговує один Redis, тому кількість шардів не є множником пропускної здатності сервера.

#### Рішення: Striped Sharded TaskQueue

- Індекс для `NORMAL` визначає `(hashCode(taskInstanceId) and 0x7FFFFFFF) % 16`. Для `URGENT` та `BULK` є по одній множині на пріоритет.
- Lua-код переглядає відповідні ZSET і захоплює одне готове завдання за один мережевий запит.
- Шарди `NORMAL` переглядаються з обертанням початкової позиції. Їхні ідентифікатори завдань посилаються на payload у спільному хеші.

---

### Точність старту завдань

NFR точності вимагає, щоб дія починалася у межах **±2 секунд** від запланованого часу за наявності відповідного вільного слота. Наприклад, для `10:02:00` допустиме вікно від `10:01:58` до `10:02:02` включно.

Воркери забирають завдання після настання запланованого часу. Майбутні запуски залишаються в черзі, тому вільні слоти доступні для готових завдань. Redis-черга повторює порожні опитування приблизно через 100 мс. Координатор перевіряє нові події серій приблизно раз на 500 мс.

[ScheduledTaskPrecisionTest](scheduler-worker/src/test/kotlin/com/tarashor/scheduler/worker/ScheduledTaskPrecisionTest.kt) вимірює початок дії для всіх пріоритетів і перевіряє, що пізніший запуск не затримує завдання, додане з ближчим часом старту.

---

### Гарантія At-Least-Once через Transactional Outbox Pattern

#### Проблема: Dual-Write Vulnerability

Після коміту метаданих мережевий збій може завадити публікації в Redis. Якщо збій станеться після публікації, але до її підтвердження, диспетчер може повторити запит.

#### Рішення: Транзакційний Outbox

1. PostgreSQL атомарно зберігає серію, її запуски та очікувані події `TASK_SERIES_RUN`.
2. Диспетчери координаторів читають події, додають запуск і маркер доставки однією операцією Lua та підтверджують публікацію в PostgreSQL.
3. Збережена подія підтримує відновлення публікації між комітом і підтвердженням. Після підтвердження доставка залежить від збереження стану черги в Redis, а відновлення захопленого завдання — від лізу й політики повторів.

---

## 6. Багатомодульна структура кодової бази

```text
job-scheduler/
├── docker-compose.yml                     # Redis, PostgreSQL, Nginx та репліки сервісів
├── docker/
│   ├── Dockerfile                         # Gradle-збірка і таргети api, coordinator, worker
│   └── api-proxy.conf                     # Nginx і DNS-виявлення реплік API
├── scheduler-common/                      # Домен, прикладні сервіси та сховища
│   └── src/main/kotlin/com/tarashor/scheduler/
│       ├── core/model/Models.kt            # TaskSpec, TaskSeries, TaskInstance, QueueSpec
│       ├── core/ratelimit/QueueRateLimiter.kt  # Окремий Token Bucket
│       ├── queue/TaskQueue.kt              # Порт черги, пріоритети та InMemoryTaskQueue
│       ├── service/CloudTaskService.kt     # Разові завдання, серії, Run Now та видалення
│       ├── service/ExecutionCompletionService.kt  # Стан виконання й повтори
│       └── storage/
│           ├── RedisStorage.kt             # Черга, ліз і реєстр воркерів
│           ├── PostgresStores.kt           # Метадані, стан і Outbox у PostgreSQL
│           ├── TaskSeriesStore.kt          # Транзакційний запис серії й Outbox
│           └── StorageFactory.kt           # Вибір адаптерів за середовищем
├── scheduler-coordinator/                 # Outbox, лідерський ліз і відновлення
│   └── src/main/kotlin/com/tarashor/scheduler/
│       ├── cluster/LeaderElector.kt
│       ├── coordinator/SchedulerCoordinator.kt
│       ├── coordinator/service/WorkerReconciliationService.kt
│       ├── coordinator/service/QueueDispatchService.kt  # Окремий push-диспетчер
│       └── outbox/TransactionalOutboxDispatcher.kt
├── scheduler-api/                         # REST API й веб-панель
│   ├── src/main/kotlin/com/tarashor/scheduler/api/
│   │   ├── CloudTaskController.kt           # Черги, завдання, серії та mock-ціль
│   │   ├── ApiController.kt                 # Стан кластера, воркери, DLQ
│   │   └── DashboardController.kt
│   └── src/main/resources/static/index.html
└── scheduler-worker/                      # Виконання готових завдань
    └── src/main/kotlin/com/tarashor/scheduler/worker/
        ├── WorkerConfig.kt                 # Місткість та резервні слоти
        ├── WorkerNode.kt                   # Pull-цикл, heartbeats і ACK
        ├── TaskRunner.kt                   # HTTP, Shell і симуляція
        └── HashedTimingWheel.kt             # Допоміжний локальний таймер
```

---

## 7. Запуск мікросервісів

### Варіант A: Docker Compose (Redis 7 + PostgreSQL 16 + Мікросервіси)

Запуск кластера:

```bash
docker compose up --build -d
```

Compose запускає такі сервіси:

1. **`redis`** — Redis 7 на порту `6379`. Зберігає пріоритетні черги, захоплення, реєстр воркерів, ліз та DLQ.
2. **`postgres`** — PostgreSQL 16 на порту `5432`. Використовує іменований том `postgres-data` для каталогу, серій, стану виконання та Outbox.
3. **`scheduler-api`** — репліки REST API та веб-панелі. **`scheduler-api-proxy`** публікує порт `8080` і знаходить репліки через DNS Compose.
4. **`scheduler-coordinator`** — дві активні репліки за замовчуванням. Кожна отримує власний ID під час запуску. Кількість реплік можна змінювати через `--scale scheduler-coordinator=3`.
5. **`scheduler-worker-1` і `scheduler-worker-2`** — воркери з типовою місткістю `4`. Compose задає фіксований ID лише для `scheduler-worker-2`. Для реплік масштабуйте `scheduler-worker-1`.

```bash
docker compose up --build --scale scheduler-api=3 --scale scheduler-coordinator=3 --scale scheduler-worker-1=2 -d
```

Під час першого запуску після переходу з двох окремих сервісів координатора додайте `--remove-orphans`, щоб Compose прибрав контейнери сервісів, яких більше немає в конфігурації.

**Як працює `api-proxy.conf`**

Compose підключає [файл конфігурації](docker/api-proxy.conf) до контейнера `scheduler-api-proxy` як `/etc/nginx/conf.d/default.conf`. Nginx приймає запити до REST API та веб-панелі через одну адресу `http://localhost:8080`. Під час масштабування лише проксі публікує порт `8080` на хості, а кожна репліка API слухає цей порт усередині власного контейнера.

- `upstream scheduler_api` задає групу реплік за внутрішньою адресою `scheduler-api:8080`. Nginx розподіляє запити між знайденими репліками за алгоритмом round-robin. [Документація Nginx про upstream](https://nginx.org/en/docs/http/ngx_http_upstream_module.html)
- `resolver 127.0.0.11 valid=5s ipv6=off` використовує вбудований DNS Docker, кешує відповіді на п’ять секунд і виконує пошук IPv4-адрес. Параметр `resolve` оновлює список адрес після масштабування чи заміни контейнерів без перезапуску Nginx. Директива `zone scheduler_api 64k` виділяє спільну пам’ять для цієї групи. [DNS Docker](https://docs.docker.com/engine/network/#dns-services) · [Динамічне оновлення адрес у Nginx](https://nginx.org/en/docs/http/ngx_http_upstream_module.html#resolve)
- `location /` і `proxy_pass` пересилають усі HTTP-шляхи до групи API. `proxy_set_header Host $http_host` передає заголовок `Host`, отриманий від клієнта. [Директиви проксі Nginx](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_set_header)
- `client_max_body_size 0` вимикає обмеження Nginx на розмір тіла запиту. [Документація Nginx про розмір тіла запиту](https://nginx.org/en/docs/http/ngx_http_core_module.html#client_max_body_size)

`WORKER_CAPACITY` і `WORKER_URGENT_SLOTS` можна передати через середовище Compose. Наприклад, при значеннях `4` і `1` кожен воркер має три спільні слоти і один терміновий.

---

### Варіант B: Локальний запуск через Gradle

Потрібні JDK 21 і спільні сховища для всіх трьох процесів. Для цього варіанта запустіть у Compose лише Redis і PostgreSQL, а порт `8080` залиште для локального API.

```bash
docker compose up -d redis postgres

# У кожному з трьох терміналів
export REDIS_HOST=127.0.0.1 POSTGRES_HOST=127.0.0.1
export POSTGRES_DB=scheduler POSTGRES_USER=scheduler POSTGRES_PASSWORD=scheduler_secret

# Термінал 1
./gradlew :scheduler-api:bootRun

# Термінал 2
./gradlew :scheduler-coordinator:bootRun

# Термінал 3
WORKER_ID=worker-alpha ./gradlew :scheduler-worker:bootRun
```

Для запуску з PostgreSQL потрібно також вказати `REDIS_HOST`. За відсутності налаштувань обох сховищ застосунки використовують локальні адаптери. Окремі JVM мають окремі in-memory черги, тому для наскрізного запуску в кількох процесах налаштуйте їм спільну чергу.

---

### Інтерактивна веб-панель керування (Dashboard)

Відкрийте [http://localhost:8080/](http://localhost:8080/).

- **Queues & Delayed Tasks** показує стани черг, лічильники та завдання. У формі **Enqueue Task** задаються HTTP або Shell-дія, пріоритет, затримка першого запуску, кількість запусків та інтервал. Кожен запуск серії має окремий рядок і дату старту. Кнопки **Run Now** та **Cancel** стосуються окремих запусків. **Quick Test Task** надсилає завдання на вбудований mock-ендпоінт.
- **Cluster & DLQ** показує реєстр воркерів, стан лізу, токен і записи DLQ. Доступні звільнення лідерського лізу та повтор із DLQ.

---

## 8. Повний довідник REST API (з прикладами cURL)

### Черги завдань: Queues API

Ці ендпоінти керують каталогом логічних черг. Для звичайного подання через `/api/tasks` і `/api/tasks/series` використовується `default`, а внутрішню чергу виконання визначає пріоритет. Адаптер API також підтримує `GET /api/queues/{queueId}`, `DELETE /api/queues/{queueId}` та ендпоінти завдань із префіксом `/api/queues/{queueId}/tasks`.

#### 1. Список усіх черг та їхня статистика

```bash
curl -fsS http://localhost:8080/api/queues | jq
```

```json
[
  {
    "queueId": "default",
    "state": "RUNNING",
    "pendingTaskCount": 0,
    "runningTaskCount": 0,
    "completedTaskCount": 5,
    "failedTaskCount": 0,
    "rateLimits": {
      "maxDispatchesPerSecond": 50.0,
      "maxConcurrentDispatches": 10,
      "maxBurstSize": 100
    },
    "retryConfig": {
      "maxAttempts": 5,
      "minBackoffMs": 1000,
      "maxBackoffMs": 300000,
      "maxDoublings": 4,
      "maxRetryDurationMs": 86400000
    }
  }
]
```

#### 2. Створення черги за назвою

```bash
curl -fsS -X POST http://localhost:8080/api/queues \
  -H 'Content-Type: application/json' \
  -d '{"queueId": "email-notifications"}'
```

Запит приймає `queueId` і використовує типові метадані. Пропускну здатність Compose регулюють кількість реплік і слоти воркерів.

#### 3. Призупинення черги (Pause)

Оновлює стан запису черги на `PAUSED`. У Compose pull-цикл бере готові завдання безпосередньо з Redis, орієнтуючись на запланований час і вільні слоти.

```bash
curl -fsS -X POST http://localhost:8080/api/queues/email-notifications/pause
```

#### 4. Відновлення черги (Resume)

Оновлює стан запису черги на `RUNNING`.

```bash
curl -fsS -X POST http://localhost:8080/api/queues/email-notifications/resume
```

#### 5. Очищення черги (Purge)

Видаляє записи очікуваних завдань із каталогу й повертає `purgedTaskCount`. Дія обмежена каталогом. Воркери можуть виконати завдання, яке вже було поставлене в Redis.

```bash
curl -fsS -X POST http://localhost:8080/api/queues/email-notifications/purge
```

---

### Відкладені та миттєві завдання: Tasks API

Клієнт подає завдання без вибору черги. Поле `priority` приймає `URGENT`, `NORMAL` (типово) або `BULK`. Завдання стає доступним після запланованого часу. Пропущений або порожній `taskId` генерується автоматично. Якщо `maxAttempts` не задано, модель використовує `5` спроб.

#### 1. Створення миттєвого завдання (Push HTTP Webhook)

```bash
curl -fsS -X POST http://localhost:8080/api/tasks \
  -H 'Content-Type: application/json' \
  -d '{
    "taskId": "order-charge-1001",
    "priority": "URGENT",
    "target": {
      "type": "HttpRequest",
      "url": "http://localhost:8080/api/mock/target",
      "httpMethod": "POST",
      "body": "{\"orderId\":\"1001\"}"
    }
  }'
```

#### 2. Створення відкладеного завдання (Delayed Task, наприклад через 60 секунд)

```bash
SCHEDULE_TIME=$(python3 -c 'import time; print(time.time_ns() // 1_000_000 + 60_000)')

curl -fsS -X POST http://localhost:8080/api/tasks \
  -H 'Content-Type: application/json' \
  -d @- <<JSON
{
  "taskId": "scheduled-reminder-1002",
  "scheduleTimeEpochMs": $SCHEDULE_TIME,
  "target": {
    "type": "HttpRequest",
    "url": "http://localhost:8080/api/mock/target",
    "httpMethod": "POST"
  }
}
JSON
```

#### Серія повторних запусків

`POST /api/tasks/series` приймає `seriesId`, шаблон `task`, `count` від 1 до 100 та `intervalMs`. Для кількох запусків інтервал має бути додатним. Час першого запуску задає `task.scheduleTimeEpochMs`, за його відсутності застосовується поточний час. Наступні запуски розраховуються від першого за фіксованим інтервалом.

```bash
curl -fsS -X POST http://localhost:8080/api/tasks/series \
  -H 'Content-Type: application/json' \
  -d '{
    "seriesId": "report-preview-v1",
    "task": {
      "priority": "NORMAL",
      "target": {
        "type": "HttpRequest",
        "url": "http://localhost:8080/api/mock/target",
        "httpMethod": "POST"
      }
    },
    "count": 3,
    "intervalMs": 600000
  }'
```

Відповідь `201` містить `seriesId` і масив `runs`. Приклад створює `report-preview-v1-1`, `report-preview-v1-2` і `report-preview-v1-3` з інтервалом 10 хвилин. У Compose повторний запит із тим самим `seriesId` повертає початковий збережений план. Для іншої серії передайте новий ID.

#### 3. Список завдань

```bash
curl -fsS 'http://localhost:8080/api/tasks?status=COMPLETED' | jq
```

`GET /api/tasks` повертає завдання логічної черги `default`. Параметр `status` необов’язковий. Для іншої черги використайте `GET /api/queues/{queueId}/tasks`.

#### 4. Отримання інформації про конкретне завдання

```bash
curl -fsS http://localhost:8080/api/tasks/order-charge-1001 | jq
```

API повертає стан поточної спроби, номер спроби, час старту й завершення та доступний результат. Для HTTP-завдання код відповіді входить у `responseOutput`.

#### 5. Примусовий запуск завдання негайно (Force Run)

Переплановує вибране завдання на поточний час і скидає лічильник до першої спроби. Дію починає воркер, коли доступний відповідний слот.

```bash
curl -fsS -X POST http://localhost:8080/api/tasks/scheduled-reminder-1002/run
```

#### 6. Скасування / видалення завдання

Видаляє запис завдання з каталогу та записує стан `CANCELLED`. Для ще не захопленого запуску серії в Compose також прибирає елемент із Redis і додає маркер, що запобігає пізнішій доставці з Outbox. Видалення разового завдання в Compose може залишити вже поставлений елемент у Redis. Уже запущена дія може завершитися після видалення.

```bash
curl -fsS -X DELETE http://localhost:8080/api/tasks/report-preview-v1-2
```

---

### Mock Target Webhook для тестування

Вбудована ціль приймає `GET /api/mock/target` і `POST /api/mock/target`. У Compose воркер спрямовує точну URL `http://localhost:8080/api/mock/target` до внутрішнього сервісу API через `MOCK_TASK_TARGET_URL`.

```bash
curl -fsS -X POST http://localhost:8080/api/mock/target \
  -H 'Content-Type: application/json' \
  -d '{"test":"payload"}'
```

```json
{
  "status": "SUCCESS",
  "message": "Cloud Task executed successfully by mock target",
  "echoPayload": "{\"test\":\"payload\"}",
  "timestampEpochMs": 1741800500000
}
```

---

### Кластерні ендпоінти

- `GET /api/health` — поточний ліз координатора, токен, розмір готової черги й DLQ.
- `GET /api/workers` — відомі воркери, їхній стан, місткість та навантаження.
- `POST /api/cluster/stepdown` — звільнення поточного лідерського лізу.
- `GET /api/dlq` та `POST /api/dlq/{id}/retry` — перегляд і ручний повтор завдання з DLQ.

---

## 9. Верифікація тестового набору

```bash
./gradlew test
```

| Тестовий клас | Що перевіряється |
| :--- | :--- |
| **`CloudTaskServiceTest`** | Каталог черг, створення, дедуплікація, Run Now і видалення на in-memory сховищі. |
| **`TaskQueueAndDLQTest`** | Пріоритети, повтори, DLQ, відновлення прострочених захоплень та захист від застарілого ACK. |
| **`PostgresStoresTest`** | JDBC-сховища, rollback і повторне подання серії на тимчасовій SQLite-базі. Реальний PostgreSQL використовується в перевірках через Compose. |
| **`ApiApplicationTest`** | REST-контракти черг, разових завдань, серій, стану кластера і mock-цілі. |
| **`EndToEndSchedulerTest`** | Виконання повторів і відновлення завдань після зникнення воркера. |
| **`TransactionalOutboxTest`** | Диспетчеризація подій і збереження Outbox між відкриттями SQLite-бази. |
| **`QueueRateLimiterTest`** і **`QueueDispatchServiceTest`** | Окремі Token Bucket і push-диспетчер, які не входять до pull-циклу Compose. |
| **`LeaderElectionTest`** | Ліз, взаємне виключення та перехід лідерства. |
| **`WorkerApplicationTest`** | Зарезервований терміновий слот під час виконання фонового завдання. |
| **`ScheduledTaskPrecisionTest`** | Початок дії в межах ±2 с від розкладу та регресія блокування слота майбутнім завданням. |

---

## Ліцензія
MIT
