# Виртуальные очереди

Потоковый сервис: Kafka телеметрия → event-time модель очередей → Kafka snapshots и решения. Python 3.11+, Kafka, `kafka-python`.

## Запуск

```bash
python -m venv .venv
source .venv/bin/activate       
pip install -e '.[dev]'
docker compose up -d --wait
```

Создать топики (партиции и фактор репликации указаны явно; для одиночного локального брокера RF=1):

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic telemetry.v1 --partitions 4 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic queue.v1 --partitions 4 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic decision.v1 --partitions 4 --replication-factor 1
```

В отдельных терминалах:

```bash
virtual-queue
SIMULATION_SPEED=10 telemetry-simulator
```

`SIMULATION_SPEED` — число секунд модельного времени в одной реальной секунде. Локально это 10x. Настроить адрес брокера переменной `KAFKA_BOOTSTRAP_SERVERS`.

Проверка расчётной логики: `pytest`. Утилита Kafka для чтения результата:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic queue.v1 --from-beginning
```

Остановка: `Ctrl+C` у приложений, затем `docker compose down`.

## Что сделано и принятые решения

- Конфигурация содержит четыре станции, точку разгрузки и 40 закреплённых машин; координаты демонстрационные — замените на координаты площадки.
- Времена считаются по `ts`. Повторные и более старые сообщения одной машины игнорируются; свежесть для очереди измеряется относительно максимального принятого event time.
- Ожидающий слот занимает 230 секунд, активная станция освобождается по выходу машины из радиуса или по 230-секундному пределу. Очереди ограничены 30 минутами.
- Генератор использует простую повторяющуюся ротацию машин по каждой станции: слот через каждые 230 секунд, цикл продолжается после разгрузки и возвращения. Период автоматически увеличивается, если поездка длиннее ротации. Он выдаёт одну позицию на машину в секунду симулируемого времени, а также редкие дубли и опоздавшие записи.
- В сервисе offset коммитится после подтверждённых output публикаций отдельно для partition/record. Это at-least-once; после сбоя возможны повторы, потребителям выходов нужна идемпотентность. Невалидная запись логируется и пропускается.
- Состояние хранится в RAM и после старта/ребаланса восстанавливается replay назначенных партиций с начала. Для этого входной топик должен хранить всю историю, нужную для восстановления. Replay может повторить уже выданные выходы. Для объёмного потока понадобятся checkpoint/state store и Kafka-транзакции для атомарного commit offsets + outputs.
- Позднее, но новое для конкретной машины сообщение, которое вызвало расчёт более чем на 30 секунд позади глобального event time, получает `stale_telemetry`. Сообщение с `ts <=` последнего сообщения этой машины игнорируется согласно отдельному правилу задания.
Время: 3,5 - 4 часа
