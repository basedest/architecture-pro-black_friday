# sharding-repl-cache

| Компонент | Узлы внутри сети Compose |
|---|---|
| Config RS `cfg` | `cfg-1:27019`, `cfg-2:27019`, `cfg-3:27019` |
| Data RS `shard1` | `shard1-1:27018`, `shard1-2:27018`, `shard1-3:27018` |
| Data RS `shard2` | `shard2-1:27018`, `shard2-2:27018`, `shard2-3:27018` |
| Маршрутизатор | `mongos:27017` |
| Общий кеш | `redis:6379` |
| HTTP API | `pymongo-api:8080` |

Запускайте из этого каталога, по одному стенду. В каждом RS один primary и два secondary. Primary выбирается из доступных членов; номер узла не задаёт его роль.

```sh
docker compose up -d
docker compose ps -a
python3 ../scripts/verify-stage.py sharding-repl-cache
```

Сначала `rs-init` ждёт все узлы, настраивает наборы и ждёт выборов primary и готовности secondary. Затем `mongos` отвечает на `ping`; `data-init` регистрирует шарды, распределяет пустую `somedb.helloDoc` по хешу `_id` и добавляет 1000 документов. API запускается после успешного `data-init` и положительного `redis-cli ping`. Нормальное состояние обоих init-контейнеров — `Exited (0)`, не `Up`.

[На /](http://localhost:8080/) ожидаются `mongo_topology_type: "Sharded"`, `mongo_is_mongos: true`, `shards`, `replica_sets` с `member_count: 3` для каждого шарда, `collections.helloDoc.documents_count: 1000` и два ненулевых `documents_by_shard` с суммой 1000, `cache_enabled: true`. `member_count` — состав, не здоровье. Маршрут [/helloDoc/count](http://localhost:8080/helloDoc/count) возвращает независимый счётчик. [/helloDoc/users](http://localhost:8080/helloDoc/users) кешируется на 60 секунд; скрипт измеряет полное тело трёх повторов и требует менее 100 мс для каждого.

Проверка фактических ролей и повтор инициализации на запущенном стенде:

```sh
for rs in cfg shard1 shard2; do
  port=27018
  if [ "$rs" = cfg ]; then port=27019; fi
  docker compose exec -T "$rs-1" mongosh --port "$port" --quiet \
    --eval 'rs.status().members.map(m => [m.name, m.stateStr])'
done

docker compose run --rm --no-deps rs-init && docker compose run --rm --no-deps data-init
docker compose down
```

Init jobs не меняют существующие seed-записи. `down` сохраняет именованные тома MongoDB. Только API публикуется на loopback; если порт 8080 занят, перед запуском и проверкой задайте `export APP_PORT=18080` и замените порт в ссылках. У стенда нет аутентификации: не выставляйте его во внешнюю сеть.
