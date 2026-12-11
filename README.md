# «Мобильный мир»: стенды к распродаже

Из корня клона рабочей ветки:

```sh
cd sharding-repl-cache && docker compose up -d
docker compose ps -a
python3 ../scripts/verify-stage.py sharding-repl-cache
```

`rs-init` и `data-init` должны завершиться со статусом `Exited (0)`. На свежем стенде API показывает 1000 документов в `somedb.helloDoc`, разбивку по двум шардам и по три члена в каждом data RS. Скрипт также проверяет три повторных запроса к кешу: каждый быстрее 100 мс.

- [Топология и счётчики по шардам](http://localhost:8080/)
- [Swagger UI](http://localhost:8080/docs)
- [Независимый счётчик документов](http://localhost:8080/helloDoc/count)
- [Пользователи: кеш TTL 60 с](http://localhost:8080/helloDoc/users)
- [Итоговая схема и четыре промежуточных состояния](docs/architecture.drawio) — откройте файл в diagrams.net.
- [Архитектура данных MongoDB и Cassandra](docs/data-architecture.md) — задания 7–10; отдельная модель магазина `shop`.

Для нового клона до слияния PR:

```sh
git clone --branch sprint-4-black-friday https://github.com/basedest/architecture-pro-black_friday.git
```

Нужны Docker Compose, минимум 2 CPU и 4 ГБ для Docker; на ARM — запуск `linux/amd64` для образа API. Проверочный скрипт использует стандартную библиотеку Python 3. Если 8080 занят, задайте `export APP_PORT=18080` до запуска и проверки, а в ссылках замените порт.

| Стенд | Отличие |
|---|---|
| [mongo-sharding](mongo-sharding/) | Два шарда, в каждом RS один участник |
| [mongo-sharding-repl](mongo-sharding-repl/) | Три участника на каждый RS |
| [sharding-repl-cache](sharding-repl-cache/) | Те же RS и Redis |

Запускайте по одному стенду. Из его каталога `docker compose down` останавливает стенд и сохраняет тома MongoDB. Только API слушает loopback; стенды без аутентификации предназначены для локального запуска. Service Discovery и CDN показаны только в проекте, не развертываются Compose.

Корневой [`compose.yaml`](compose.yaml) — исходный односерверный PoC. Он публикует порт 8080 на интерфейсах хоста; не запускайте его в открытой сети. PoC загружает данные отдельной командой `./scripts/mongo-init.sh`, которую на новом наборе данных нужно выполнить один раз.