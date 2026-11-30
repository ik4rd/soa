# Smart Warehouse

WMS публикует складские события в Kafka. Consumer обновляет остатки и заказы в Cassandra. Avro-схемы хранятся в Schema Registry, метрики собирает Prometheus, дашборд доступен в Grafana.

## Запуск

```sh
docker-compose up --build
```

Нужны Docker Compose v2 и 6 ГБ памяти для Docker. Миграции и регистрация схем выполняются при старте.

| Сервис          | Адрес                                               |
| --------------- | --------------------------------------------------- |
| WMS             | `http://localhost:8080/events`                      |
| Consumer        | `http://localhost:8081/health`, `/metrics`          |
| Schema Registry | `http://localhost:8083`                             |
| Prometheus      | `http://localhost:9090`                             |
| Grafana         | `http://localhost:3000`, вход `admin` / `warehouse` |

```sh
curl -X POST 'http://localhost:8080/events?version=1' \
  -H 'Content-Type: application/json' \
  -d '{"event_id":"receipt-1","event_type":"PRODUCT_RECEIVED","timestamp":"2026-12-01T12:00:00Z","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}'

curl -X POST http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{"event_id":"reserve-1","event_type":"PRODUCT_RESERVED","timestamp":"2026-12-01T12:01:00Z","product_id":"SKU-001","zone_id":"ZONE-A","quantity":30}'

docker compose exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001';"
```

WMS возвращает `202` после записи в Kafka. Результат обработки можно посмотреть в Cassandra и логах consumer. `event_id` задаётся отправителем и сохраняется при повторной отправке. Если `timestamp` не указан, используется текущее время.

Для перемещения `zone_id` задаёт исходную зону, `to_zone_id` — конечную. Инвентаризация устанавливает доступное количество, резерв остаётся прежним.

`ORDER_CREATED` принимает `order_id` и список `items` с полями `product_id`, `zone_id`, `quantity`, затем резервирует позиции. `ORDER_COMPLETED` списывает резерв по сохранённому заказу. При нехватке товара весь заказ отклоняется. Лимиты: 16 позиций, 128 байт на идентификатор, количество до 2^50.

## Обработка событий

В `warehouse-events` одна партиция. Группа `warehouse-state-consumer` обрабатывает события последовательно, сохраняя общий порядок изменений товаров и заказов.

Перед записью consumer рассчитывает новые остатки и сохраняет их в `event_plans` через `IF NOT EXISTS`. Затем одним logged batch обновляет таблицы остатков, заказ и `processed_events`. Offset коммитится после успешной записи.

После сбоя применяется сохранённый план. Повторный расчёт остатков не нужен, поэтому количество не удваивается. Timestamp записи привязан к исходному offset: старый batch не перезапишет новые данные. Повторный `event_id` на другом offset пропускается.

Logged batch восстанавливает все записи через batchlog. Изоляции между партициями нет: незавершённый batch может быть частично виден при чтении. Следующее событие обрабатывается только после завершения предыдущего.

Версия товара и заказа — время события в миллисекундах. События с версией не выше сохранённой пропускаются. Для одного товара время должно строго возрастать.

Невалидные события отправляются в `warehouse-events-dlq` вместе с исходными Avro-байтами, причиной ошибки, временем, partition и offset. Commit выполняется после записи в DLQ. При недоступности Kafka или Cassandra обработка повторяется без commit.

## Модель данных

| Таблица                     | Ключ                                           | Запрос                                           |
| --------------------------- | ---------------------------------------------- | ------------------------------------------------ |
| `inventory_by_product_zone` | partition: `product_id`; clustering: `zone_id` | Остаток SKU в зоне, все зоны SKU                 |
| `inventory_by_zone`         | partition: `zone_id`; clustering: `product_id` | Все товары зоны                                  |
| `inventory_by_product`      | partition: `product_id`                        | Суммарные доступный остаток и резерв SKU, версия |
| `orders`                    | partition: `order_id`                          | Статус и позиции заказа                          |
| `event_plans`               | partition: `event_id`                          | Восстановление исходного batch                   |
| `processed_events`          | partition: `event_id`                          | Результат обработки: `applied` или `stale`       |

Ключи выбраны под запросы: зоны одного товара лежат в одной партиции, товары одной зоны — в другой. Clustering key позволяет получить отдельную позицию или весь список. JOIN и `ALLOW FILTERING` не нужны. При обработке пересчитывается сумма по SKU, записываются изменённые зоны и агрегат.

Планы и отметки обработки хранятся без TTL. Kafka и Cassandra нужно сбрасывать вместе, поскольку timestamp записей зависит от offset.

Репликация — `NetworkTopologyStrategy`, `dc1: 3`. Чтение и запись используют QUORUM: две реплики из трёх. Пересечение кворумов защищает расчёт остатков от устаревших данных и позволяет работать при отказе одной ноды. ONE требует меньше ответов, но допускает устаревшее чтение. ALL требует всех трёх реплик. Для сохранения плана используется LWT с SERIAL.

## Проверки

```sh
make check
make integration
```

Ручная проверка кластера:

```sh
docker exec cassandra-1 nodetool status
docker stop cassandra-2

docker exec cassandra-1 cqlsh -e "CONSISTENCY ONE; SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-001';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-001';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY ALL; SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-001';"
docker start cassandra-2
```

При выключенной ноде ONE и QUORUM доступны, ALL завершается ошибкой. После запуска `nodetool status` должен снова показать три `UN`.

## Мониторинг

`/health` возвращает `200`, если доступны Kafka и Cassandra, иначе `503`.

На `/metrics` доступны:

- `consumer_lag` — разница latest и committed offset по партициям;
- `events_processed_total` — число обработанных сообщений по типам;
- `event_processing_duration_seconds` — длительность обработки с учётом повторов;
- `cassandra_write_errors_total` — ошибки записи в Cassandra.

Lag собирает отдельный `monitor`, который продолжает работать при остановке consumer. Остальные метрики Prometheus получает от consumer. Счётчик сообщений включает дубли и старые события, но не DLQ.

В Grafana настроен дашборд Warehouse с lag, throughput и ошибками записи. В Prometheus на `/alerts` доступны алерты: lag больше 5 в течение 30 секунд, недоступность consumer и ошибки Cassandra.

## Версии схемы

Для `warehouse-events-value` включена совместимость BACKWARD. V2 добавляет `supplier_id` типа `["null", "string"]` со значением по умолчанию `null`.

WMS отправляет V2, а с параметром `version=1` — V1. Consumer выбирает схему по ID сообщения. При приёмке V1 в Cassandra записывается `supplier_id = null`, при V2 — переданный поставщик.

```sh
curl http://localhost:8083/subjects/warehouse-events-value/versions
curl http://localhost:8083/subjects/warehouse-events-value/versions/1
curl http://localhost:8083/subjects/warehouse-events-value/versions/2
```

Добавление версии:

1. Добавить Avro-схему с новым полем и значением по умолчанию.
2. Добавить CQL-миграцию для нового поля.
3. Зарегистрировать схему через `POST /subjects/warehouse-events-value/versions`. Registry проверит совместимость.
4. Добавить поддержку версии в consumer и проверить её вместе с предыдущими.
5. Обновить consumer, затем переключить WMS на новую версию.
