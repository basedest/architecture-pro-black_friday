# Архитектура данных магазина

## Итоговая топология

![Итоговая схема: Compose-стенд MongoDB и Redis, проектируемые Service Discovery и CDN](architecture.png)

[Редактируемый исходник draw.io: итоговая схема и четыре промежуточных состояния](architecture.drawio).

Примеры относятся к отдельной базе `shop` в MongoDB 7.0 и не изменяют учебную `somedb.helloDoc`. Команды MongoDB выполняются через `mongosh` на `mongos`; примеры DDL и деления диапазона рассчитаны на **пустую** базу `shop` с шардами `shard1` и `shard2`. В промышленной системе размещение и границы диапазонов выбирают по измерениям.

## 7. Модель и операции MongoDB

### Товары

| Поле | BSON и назначение |
|---|---|
| `_id` | строка SKU |
| `name`, `category`, `currency` | строки |
| `price` | Decimal128, денежные единицы `currency` |
| `stock` | документ: коды геозон → int32, количество штук |
| `attrs` | документ со строками `color`, `size` |

```javascript
use shop
sh.enableSharding('shop', 'shard1') // размещение начального диапазона carts в этом примере
db.products.createIndex({_id: 'hashed'})
db.products.createIndex({category: 1, price: 1})
sh.shardCollection('shop.products', {_id: 'hashed'})
db.products.insertOne({
  _id: 'PHONE-X', name: 'Смартфон X', category: 'electronics',
  currency: 'RUB', price: Decimal128('49990.00'),
  stock: {EKB: NumberInt(50), KGD: NumberInt(30)},
  attrs: {color: 'black', size: '6.1'}
})
// Адресное чтение и условное списание по полному ключу:
db.products.findOne({_id: 'PHONE-X'})
db.products.updateOne({_id: 'PHONE-X', 'stock.EKB': {$gte: NumberInt(1)}},
  {$inc: {'stock.EKB': NumberInt(-1)}})
// Индекс локален на каждом шарде; без SKU запрос рассылается всем шардам.
db.products.find({category: 'electronics', price: {$gte: Decimal128('10000'), $lte: Decimal128('60000')}})
```

Hashed SKU распределяет разные товары и направляет equality по SKU одному шарду; сам по себе он не распределяет обращения к одному популярному SKU. Ключ `category` концентрировал бы популярную электронику на одном диапазоне. Подробнее: [hashed sharding](https://www.mongodb.com/docs/v7.0/core/hashed-sharding/).

### Заказы и атомарное оформление

| Поле | BSON и назначение |
|---|---|
| `_id`, `customer_id` | UUID |
| `created_at` | BSON Date, UTC |
| `zone`, `status`, `currency` | строки |
| `items` | массив `{product_id: string, quantity: int32, unit_price: Decimal128}` |
| `total` | Decimal128 в единицах `currency` |

```javascript
use shop
db.orders.createIndex({customer_id: 'hashed'})
db.orders.createIndex({customer_id: 1, created_at: -1, _id: 1})
sh.shardCollection('shop.orders', {customer_id: 'hashed'})
db.orders.find({customer_id: UUID('11111111-1111-4111-8111-111111111111')}).sort({created_at: -1, _id: 1})
db.orders.findOne({customer_id: UUID('11111111-1111-4111-8111-111111111111'), _id: UUID('22222222-2222-4222-8222-222222222222')})
```

История и статус с `customer_id` адресны; поиск только по `_id` даёт fan-out. Ведущий range-ключ `created_at` перегревал бы диапазон последних заказов. UUID заказа и клиента вместе образуют идентификатор идемпотентности: приложение обязано повторять **тот же** клиентский запрос с теми же ID и содержимым. На коллекции с hashed shard key нельзя полагаться на глобальную уникальность `_id` или создать unique hashed-индекс. Поэтому отдельная нешардированная коллекция хранит уникальное подтверждение пары: её обычный индекс `_id` гарантирует единственность. Она участвует в той же транзакции, что заказ и остатки; её пропускная способность — отдельное ограничение масштабирования.

```javascript
db.createCollection('order_claims')
```

Ниже исполняемый пример checkout. Сначала вставляется уникальное подтверждение пары, затем заказ, и только затем выполняются списания. Конкурирующие повторы не могут оба зафиксироваться. Ошибка нехватки отменяет подтверждение, заказ и все списания. Повтор после успешной фиксации читает существующий заказ; при конфликте содержимого ID нельзя переиспользовать. `withTransaction` повторяет транзиентные ошибки и неопределённый результат commit. Внешних действий внутри callback нет. Для произвольного API необходимо валидировать положительные int32 количества, цену и валюту на доверенной стороне, объединять повторяющиеся SKU, проверять содержимое при повторе и вычислять итог из зафиксированных цен, а не доверять клиенту.

```javascript
use shop
const client = db.getMongo();
const customer = UUID('11111111-1111-4111-8111-111111111111');
const orderId = UUID('22222222-2222-4222-8222-222222222222');
const order = {
  _id: orderId, customer_id: customer, created_at: new Date(), zone: 'EKB',
  status: 'confirmed', currency: 'RUB',
  items: [{product_id: 'PHONE-X', quantity: NumberInt(2), unit_price: Decimal128('49990.00')}],
  total: Decimal128('99980.00')
};
// Для примера сравниваются неизменяемые поля запроса; created_at создаёт сервер.
function sameRequest(existing, requested) {
  return existing.zone === requested.zone && existing.currency === requested.currency &&
    EJSON.stringify(existing.items) === EJSON.stringify(requested.items) &&
    existing.total.toString() === requested.total.toString();
}
function checkout(requested) {
  const session = client.startSession();
  try {
    session.withTransaction(() => {
      const sdb = session.getDatabase('shop');
      const existing = sdb.orders.findOne({_id: requested._id, customer_id: requested.customer_id});
      if (existing) {
        if (!sameRequest(existing, requested)) throw new Error('order ID reused with different request');
        return;
      }
      sdb.order_claims.insertOne({_id: EJSON.stringify([requested.customer_id, requested._id])});
      sdb.orders.insertOne(requested);
      for (const item of requested.items) {
        const field = 'stock.' + requested.zone;
        const result = sdb.products.updateOne(
          {_id: item.product_id, price: item.unit_price, currency: requested.currency,
            [field]: {$gte: item.quantity}},
          {$inc: {[field]: NumberInt(-Number(item.quantity))}}
        );
        if (result.matchedCount !== 1) throw new Error('insufficient stock or changed price/currency: ' + item.product_id);
      }
    }, {readConcern: {level: 'snapshot'}, writeConcern: {w: 'majority'}, readPreference: 'primary'});
  } catch (e) {
    // Параллельная транзакция могла выиграть гонку на unique-индексе.
    if (e.code !== 11000) throw e;
    const existing = db.orders.findOne({_id: requested._id, customer_id: requested.customer_id});
    if (!existing || !sameRequest(existing, requested)) throw e;
  } finally { session.endSession(); }
  return db.orders.findOne({_id: requested._id, customer_id: requested.customer_id});
}
checkout(order); // повтор checkout(order) не списывает остаток снова
```

Условное обновление внутри транзакции сравнивает цену и валюту предложения с авторитетным товаром на primary одновременно с проверкой остатка. Изменение цены или валюты отменяет заказ и требует нового предложения; транзакция с конфликтующей записью повторяется. В примере точная сумма `99980.00` рассчитана заранее как `2 × 49990.00` и задана Decimal128, без арифметики JavaScript float. В реальном API итог вычисляется на доверенной стороне точной десятичной арифметикой из проверенных цен и количеств.

Проверка отката на том же сеансе: сохраните остаток, используйте новый ID и количество больше остатка. Ошибка ожидаема; заказ отсутствует, остаток не изменился.

```javascript
const before = db.products.findOne({_id: 'PHONE-X'}).stock.EKB;
const rejected = {...order, _id: UUID('33333333-3333-4333-8333-333333333333'),
  items: [{product_id: 'PHONE-X', quantity: NumberInt(1000000), unit_price: Decimal128('49990.00')}],
  total: Decimal128('49990000000.00')};
try { checkout(rejected); } catch (e) { print(e.message); }
printjson({before, after: db.products.findOne({_id: 'PHONE-X'}).stock.EKB,
  order: db.orders.findOne({_id: rejected._id, customer_id: customer})});
```

### Корзины

| Поле | BSON и назначение |
|---|---|
| `_id` | UUID корзины |
| `user_id` или `session_id` | UUID; ровно одно поле присутствует |
| `owner_key` | неизменяемая 32-символьная hex-строка UUIDv5 |
| `items` | массив `{product_id: string, quantity: int32}` |
| `status` | `active`, `ordered` или `abandoned` |
| `created_at`, `updated_at`, `expires_at` | BSON Date UTC |

`owner_key` вычисляется как UUIDv5 с `NAMESPACE_URL` и именем `shop:user:<uuid>` либо `shop:guest:<uuid>`, UUID в нижнем регистре с дефисами. Для UUIDv5 ниже используется стандартный SHA-1, установка битов версии и варианта; результат — hex без дефисов. Префикс псевдослучаен и даёт равномерное распределение владельцев. Значение не меняется при логине.

```javascript
use shop
const crypto = require('crypto');
function ownerKey(kind, uuid) {
  const namespace = Buffer.from('6ba7b8119dad11d180b400c04fd430c8', 'hex'); // NAMESPACE_URL
  const hash = crypto.createHash('sha1').update(namespace)
    .update('shop:' + kind + ':' + uuid.toLowerCase(), 'utf8').digest();
  hash[6] = (hash[6] & 0x0f) | 0x50;
  hash[8] = (hash[8] & 0x3f) | 0x80;
  return hash.subarray(0, 16).toString('hex');
}
db.carts.createIndex({owner_key: 1})
db.carts.createIndex({owner_key: 1, status: 1},
  {unique: true, partialFilterExpression: {status: 'active'}})
db.carts.createIndex({expires_at: 1}, {expireAfterSeconds: 0})
sh.shardCollection('shop.carts', {owner_key: 1})
// На пустой range-коллекции исходный диапазон находится на primary shard1.
sh.splitAt('shop.carts', {owner_key: '80000000000000000000000000000000'})
sh.moveChunk('shop.carts', {owner_key: '80000000000000000000000000000000'}, 'shard2')
```

Оба диапазона начинают на `shard1`, после переноса правый находится на `shard2`. В отличие от `user_id`, гости не собираются на значении `null`. TTL удаляет документы асинхронно; приложение обязано проверять `expires_at` само. Индекс unique запрещает две активные корзины владельца даже при конкуренции.

```javascript
const sessionText = '44444444-4444-4444-8444-444444444444';
const guestKey = ownerKey('guest', sessionText);
const now = new Date();
// Истёкшую активную корзину закрываем до создания новой.
db.carts.updateOne({owner_key: guestKey, session_id: UUID(sessionText), status: 'active', expires_at: {$lte: now}},
  {$set: {status: 'abandoned', updated_at: now}});
db.carts.insertOne({_id: UUID('55555555-5555-4555-8555-555555555555'),
  session_id: UUID(sessionText), owner_key: guestKey, status: 'active',
  items: [{product_id: 'PHONE-X', quantity: NumberInt(1)}],
  created_at: now, updated_at: now, expires_at: new Date(now.getTime() + 3600000)});
db.carts.findOne({owner_key: guestKey, session_id: UUID(sessionText), status: 'active', expires_at: {$gt: new Date()}});
// Замена количества существующей позиции; добавление новой позиции делается отдельно.
db.carts.updateOne({owner_key: guestKey, session_id: UUID(sessionText), status: 'active', expires_at: {$gt: new Date()}, 'items.product_id': 'PHONE-X'},
  {$set: {'items.$.quantity': NumberInt(3), updated_at: new Date()}});
db.carts.updateOne({owner_key: guestKey, session_id: UUID(sessionText), status: 'active', expires_at: {$gt: new Date()}},
  {$pull: {items: {product_id: 'PHONE-X'}}, $set: {updated_at: new Date()}});
db.carts.updateOne({owner_key: guestKey, session_id: UUID(sessionText), status: 'active', expires_at: {$gt: new Date()}},
  {$set: {status: 'ordered', updated_at: new Date()}});
```

Для пользовательской корзины аналогичные фильтры используют `owner_key: ownerKey('user', userText)` и `user_id: UUID(userText)`. Слияние при логине — одна транзакция с `snapshot`/`majority`: прочитать неистёкшие активные гостевую и пользовательскую корзины по обоим полным owner keys, сложить количества одинаковых SKU, записать пользовательскую и перевести гостевую в `abandoned`. При отсутствии пользовательской создать её с собственными `_id`, `user_id` и ключом; при наличии истёкшей сначала перевести её в `abandoned`. Повтор видит, что гостевая уже не активна, и ничего не добавляет. Конкурирующие изменения должны участвовать в той же транзакции, а конфликт записи — повторяться целиком; unique partial индекс предотвращает две активные пользовательские корзины. Нельзя переписывать shard key гостевой корзины.

Исполняемый вариант слияния для уже определённой функции `ownerKey`:

```javascript
function mergeGuest(sessionText, userText) {
  const guestKey = ownerKey('guest', sessionText), userKey = ownerKey('user', userText);
  const session = db.getMongo().startSession();
  try {
    session.withTransaction(() => {
      const carts = session.getDatabase('shop').carts, now = new Date();
      const guest = carts.findOne({owner_key: guestKey, session_id: UUID(sessionText), status: 'active', expires_at: {$gt: now}});
      if (!guest) return;
      carts.updateOne({owner_key: userKey, user_id: UUID(userText), status: 'active', expires_at: {$lte: now}},
        {$set: {status: 'abandoned', updated_at: now}});
      const user = carts.findOne({owner_key: userKey, user_id: UUID(userText), status: 'active', expires_at: {$gt: now}});
      const quantities = new Map();
      for (const item of [...(user ? user.items : []), ...guest.items])
        quantities.set(item.product_id, (quantities.get(item.product_id) || 0) + Number(item.quantity));
      const items = [...quantities].map(([product_id, quantity]) => ({product_id, quantity: NumberInt(quantity)}));
      if (user) carts.updateOne({_id: user._id, owner_key: userKey, status: 'active'}, {$set: {items, updated_at: now}});
      else carts.insertOne({_id: UUID(), owner_key: userKey, user_id: UUID(userText), status: 'active', items,
        created_at: now, updated_at: now, expires_at: new Date(now.getTime() + 3600000)});
      carts.updateOne({_id: guest._id, owner_key: guestKey, status: 'active'}, {$set: {status: 'abandoned', updated_at: now}});
    }, {readConcern: {level: 'snapshot'}, writeConcern: {w: 'majority'}, readPreference: 'primary'});
  } finally { session.endSession(); }
}
```

Сумму количеств приложение проверяет на допустимый положительный int32 до записи. Конкурентное создание первой пользовательской корзины может завершиться duplicate key: повторить всю операцию с новым snapshot.

## 8. Диагностика горячего шарда

| Сигнал | Источник | Действие |
|---|---|---|
| QPS чтений/записей, p95/p99 по шарду | метрики драйвера/приложения и узлов | сравнить нагрузку и задержку с обычной, разложить по операциям |
| CPU, disk latency и IOPS | метрики хоста каждого члена RS | найти насыщенный ресурс, проверить ёмкость |
| давление WiredTiger (cache, eviction) | `serverStatus().wiredTiger` каждого участника | проверить рабочий набор и eviction |
| replication lag | `rs.status()` / мониторинг репликации | устранить перегруженный secondary, проверить сеть и диск |
| принадлежащие данные, чанки, миграции | `$shardedDataDistribution`, metadata и метрики balancer | проверить перекос байт, ход миграций и ограничения |
| доля категории/SKU | репрезентативная выборка запросов | отличить частые обращения от количества документов |

Гипотеза для оповещения: один из двух шардов принимает >65% операций 5 минут и его p95 более чем вдвое выше обычного. 70% запросов к категории — перекос трафика, один горячий SKU — отдельный случай, перекос байт — распределение данных; это не взаимозаменяемые показатели.

```javascript
// На каждом mongod, включая secondary:
db.serverStatus().opcounters
db.serverStatus().wiredTiger
rs.status()
// На mongos:
db.getSiblingDB('admin').aggregate([{$shardedDataDistribution: {}}])
sh.balancerCollectionStatus('shop.products')
db.getSiblingDB('shop').products.find({_id: 'PHONE-X'}).explain('executionStats')
db.getSiblingDB('shop').products.find({category: 'electronics'}).explain('executionStats')
// Включить выборку на репрезентативный период, затем отключить:
db.getSiblingDB('admin').runCommand({configureQueryAnalyzer: 'shop.products', mode: 'full', samplesPerSecond: 1})
db.getSiblingDB('admin').runCommand({analyzeShardKey: 'shop.products', key: {_id: 'hashed'}})
db.getSiblingDB('admin').runCommand({configureQueryAnalyzer: 'shop.products', mode: 'off'})
```

Balancer должен быть включён для коллекции; он переносит диапазоны из-за распределения **данных**, а не QPS ([balancer](https://www.mongodb.com/docs/v7.0/tutorial/manage-sharded-cluster-balancer/), [статистика](https://www.mongodb.com/docs/v7.0/reference/operator/aggregation/shardedDataDistribution/)). Для старого ключа `{category:1}` после оценки I/O и вне пика: `db.adminCommand({reshardCollection: 'shop.products', key: {_id: 'hashed'}})`. Один горячий SKU исправляют кешем карточки и объединением одновременных промахов; горячие записи — отдельными резервами по зонам с контролем остатков. После изменения повторить приведённые команды и сравнить те же QPS, p95/p99, нагрузку ресурсов и lag за сопоставимое окно.

## 9. Согласованность чтения

| Операция | Коллекция | Read preference | Допустимый lag | Причина и реакция |
|---|---|---|---|---|
| Листинг и справочные поля | `products` | `secondaryPreferred` | оценочно 90 с | устаревание допустимо; исключить отстающие вторичные узлы |
| Цена и остаток при покупке | `products` | `primary` | недопустим | читать и условно списывать в транзакции |
| Архив истории | `orders` | `secondaryPreferred` | оценочно 120 с | допускается задержка проекции |
| Текущий статус и подтверждение записи | `orders` | `primary` | недопустим | актуальный результат клиенту |
| Активная корзина, изменение, слияние, checkout | `carts` | `primary` | недопустим | нельзя работать со старым составом |

Для read-your-writes используйте causal session и majority read/write concern. `primary` сам по себе не обещает линейризуемость любых чтений. `maxStalenessSeconds` исключает заведомо устаревшие secondary; `secondaryPreferred` может перейти на primary. Это грубая оценка, минимум 90 секунд, не таймаут запроса и не точная SLA-гарантия ([max staleness](https://www.mongodb.com/docs/v7.0/core/read-preference-staleness/)).

## 10.1. Граница переноса в Cassandra

50 000 запросов/с — входная нагрузка кейса, не измеренный результат. В MongoDB остаются авторитетные заказы, актуальные цены и остатки, изменяемые корзины: checkout нескольких SKU — одна бизнес-транзакция. В Cassandra 4.1 выносятся проекции истории и ленты состояний и короткоживущий контекст веб-сессии, но не авторизация. Изменение заказа и запись outbox атомарны в MongoDB; потребитель повторяет доставку, используя стабильные ID/версии, и идемпотентно записывает проекции. Межпартиционный `BATCH` и отдельные LWT не заменяют checkout.

| Решение | Размер / записи / fan-out / отказ |
|---|---|
| MongoDB checkout | стоимость транзакции зависит от числа SKU и шардов; majority и повтор после отказа сохраняют авторитетность |
| История Cassandra | ограниченные строки заказа, одна запись подтверждения; четыре чтения бакетов на месяц; при отказе локального quorum читать авторитетную БД или сообщить о недоступности |
| Лента Cassandra | число версий ограничено жизненным циклом; одна партиция на заказ, повторные события идемпотентны |
| Контекст сессии | одна небольшая строка и высокая доля обновлений; потеря последнего обновления допустима, разрешения не зависят от неё |

## 10.2. CQL под запросы

```sql
CREATE KEYSPACE shop_read WITH replication =
  {'class': 'NetworkTopologyStrategy', 'dc1': 3, 'dc2': 3};

CREATE TABLE shop_read.order_events_by_order (
  order_id uuid, version int, occurred_at timestamp, status text,
  PRIMARY KEY (order_id, version)
) WITH CLUSTERING ORDER BY (version DESC)
  AND read_repair = 'BLOCKING' AND gc_grace_seconds = 864000;

CREATE TABLE shop_read.orders_by_customer_month (
  customer_id uuid, month date, bucket tinyint, created_at timestamp, order_id uuid,
  total decimal, currency text, zone text,
  PRIMARY KEY ((customer_id, month, bucket), created_at, order_id)
) WITH CLUSTERING ORDER BY (created_at DESC, order_id ASC)
  AND read_repair = 'NONE' AND gc_grace_seconds = 864000;

CREATE TABLE shop_read.session_by_id (
  session_id uuid PRIMARY KEY, last_seen timestamp, locale text
) WITH default_time_to_live = 1800
  AND read_repair = 'NONE' AND gc_grace_seconds = 864000;

SELECT * FROM shop_read.order_events_by_order
 WHERE order_id = 22222222-2222-4222-8222-222222222222 LIMIT 1;
SELECT * FROM shop_read.orders_by_customer_month
 WHERE customer_id = 11111111-1111-4111-8111-111111111111 AND month = '2026-11-01' AND bucket = 0 LIMIT 50;
SELECT * FROM shop_read.orders_by_customer_month
 WHERE customer_id = 11111111-1111-4111-8111-111111111111 AND month = '2026-11-01' AND bucket = 1 LIMIT 50;
SELECT * FROM shop_read.orders_by_customer_month
 WHERE customer_id = 11111111-1111-4111-8111-111111111111 AND month = '2026-11-01' AND bucket = 2 LIMIT 50;
SELECT * FROM shop_read.orders_by_customer_month
 WHERE customer_id = 11111111-1111-4111-8111-111111111111 AND month = '2026-11-01' AND bucket = 3 LIMIT 50;
SELECT * FROM shop_read.session_by_id WHERE session_id = 44444444-4444-4444-8444-444444444444;
```

`month` — первое число UTC-месяца, `bucket` — два младших бита случайного UUID заказа. Приложение сливает четыре ограниченных результата по `created_at DESC, order_id ASC`, сохраняя состояние пагинации каждого бакета; `ALLOW FILTERING` не нужен. Строка истории неизменяема после подтверждения. Последняя версия события не заменяет оперативный статус MongoDB.

Partition key хешируется в token ring, vnodes распределяют диапазоны между узлами; популярный единичный ключ всё равно горячий. Ограничивайте размер партиции сроком/бакетами и контролируйте его. При bootstrap `nodetool netstats` показывает streaming только затронутых диапазонов, но он потребляет диск и сеть. Добавление шарда MongoDB тоже не означает безусловного копирования всей БД.

## 10.3. Согласованность Cassandra

Для обеих проекций чтение и запись с `LOCAL_QUORUM`: 2 из 3 локальных реплик, не подтверждение второго DC. Для восстанавливаемых сессий — `LOCAL_ONE`, возможна потеря последнего обновления. Для ленты `read_repair='BLOCKING'` обеспечивает монотонные quorum-чтения ценой ожидания восстановления; для истории и сессий `NONE` не исправляет прочитанные данные фоновым read repair ([read repair](https://cassandra.apache.org/doc/4.1/cassandra/operating/read_repair.html)).

Hinted Handoff включается на узлах, `max_hint_window: 3h`, это best effort, а не настройка таблицы ([hints](https://cassandra.apache.org/doc/4.1/cassandra/operating/hints.html)). Anti-Entropy repair обязателен для всех таблиц: расписание должно покрывать все token ranges и реплики, а не один вызов на одном узле. Например, оркестратор запускает `nodetool repair -pr shop_read` на каждом узле каждого DC с контролем результатов. Цель — полный цикл инкрементального repair за 3 дня при `gc_grace_seconds=864000` (10 суток), периодическая полная сверка; контролировать возраст последнего успешного repair, hints backlog, compaction и streaming. После пропуска окна hints нужен repair, а не ожидание следующего чтения. TTL и quorum repair не заменяют ([repair](https://cassandra.apache.org/doc/4.1/cassandra/operating/repair.html)).
