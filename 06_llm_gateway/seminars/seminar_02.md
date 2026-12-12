# Семинар 2. FastAPI-приложение: RBAC, rate limit и LangGraph-агент

**Длительность:** 2 академических часа.
**Автор материалов:** Чернов Евгений.

На Семинаре 1 мы подняли фундамент: гейтвей LiteLLM, трейсинг Langfuse и
векторный индекс Qdrant с загруженными документами. Сегодня ставим сверху
**прикладной слой** — FastAPI-сервис, который:

- пускает пользователей по **JWT** и различает роли (**RBAC**: admin / user / readonly);
- ограничивает частоту запросов (**rate limiter**);
- внутри крутит **LangGraph-агента**, который сам решает — ответить напрямую или
  сходить в RAG по коллекции `docs_e5`, — и **помнит** диалог между запросами
  (persistent checkpoints в Postgres);
- отдаёт метрики в Prometheus, а вызовы моделей — по-прежнему видны в Langfuse.

Стенд с прошлого занятия должен быть поднят (`make ps` — всё `running`) и
документы загружены (`make ingest` уже выполнен).

**План на 90 минут.** 20 минут на вход и роли, 35 на граф и поток, 15 на проверку памяти, 20 на лимиты и диагностику. Выполняйте команды в одной вкладке терминала, чтобы сохранить ADMIN, ALICE и BOB.

## Что понадобится

- Поднятый стек из Семинара 1 (`make up`), заполненный `.env` с выбранной моделью и ключами Langfuse для шага 8.
- Выполненный `make ingest` (коллекция `docs_e5` в Qdrant не пуста).
- Утилиты `curl` и `python3` в терминале.

---

## Разминка: почему «дать доступ к модели» — это про безопасность

Как только LLM-агент становится сервисом, вопрос «кто и как часто может его
дёргать» перестаёт быть теоретическим. Без контроля один скрипт за ночь сожжёт
весь бюджет токенов, а любой желающий получит доступ к вашим документам.

Три механизма защиты, которые мы соберём:
> **Аутентификация (JWT)** — «докажи, кто ты». Логин/пароль → подписанный токен.
> **Авторизация (RBAC)** — «что тебе можно». Роль определяет доступные эндпоинты.
> **Rate limiting** — «не чаще N раз в минуту». Защита от перегрузки и абьюза.

---

## Шаг 1. Структура приложения

Откройте каталог `app/`. Раскладка по ответственности:

```
app/
├── main.py            # сборка FastAPI: CORS, роутеры, /metrics, rate limiter, seed admin
├── config.py          # настройки из переменных окружения (pydantic-settings)
├── db.py              # SQLAlchemy: engine/session, модель User, роли (Enum)
├── auth.py            # JWT, bcrypt, OAuth2, get_current_user, require_role(...)
├── ratelimit.py       # общий Limiter (slowapi)
├── agent.py           # LangGraph-агент: assistant / tools + checkpoints
├── ingest.py          # загрузка PDF в Qdrant (с Семинара 1)
└── routers/
    ├── auth.py        # POST /auth/token, POST /auth/register
    ├── chat.py        # POST /chat (вызов агента, rate limit)
    └── admin.py       # GET /admin/users, GET /admin/whoami
```

**Куда приложение подключается** (см. `app/config.py` и `app.environment` в
`docker-compose.yml`):
- **Postgres**, база `app` — пользователи + чекпоинты LangGraph
  (`DATABASE_URL=postgresql://postgres:postgres@postgres:5432/app`);
- **LiteLLM** — все LLM-вызовы (`LITELLM_BASE_URL=http://litellm:4000`);
- **Qdrant** — поиск в RAG (`QDRANT_URL=http://qdrant:6333`, коллекция `docs_e5`).

> **На что обратить внимание.** Приложение **не знает** про OpenAI напрямую — оно
> ходит в LiteLLM. Значит, каждый его вызов автоматически попадает в трейсинг
> Langfuse. Это и есть смысл гейтвея: наблюдаемость «бесплатно».

Проверим, что сервис жив и посмотрим на seed-администратора в логах:
```bash
curl -s http://localhost:8000/health
docker compose logs app | grep startup
```
Ожидаемо:
```
{"status":"ok"}
[startup] Создан admin-пользователь 'admin'.
```
Пользователь `admin/admin` создаётся автоматически при первом старте (функция
`seed_admin` в `main.py`), если в БД ещё нет ни одного пользователя.

---

## Шаг 2. Аутентификация: получаем JWT

Логин идёт по стандартному OAuth2 password flow (`POST /auth/token`, form-data).
Получим токен администратора:

```bash
curl -s -X POST http://localhost:8000/auth/token \
  -d "username=admin&password=admin" | python3 -m json.tool
```
Ожидаемый вывод:
```json
{
    "access_token": "eyJhbGciOiExPUP...",
    "token_type": "bearer",
    "role": "admin"
}
```

Сохраним токен в переменную, чтобы не копировать вручную:
```bash
ADMIN=$(curl -s -X POST http://localhost:8000/auth/token \
  -d "username=admin&password=admin" | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")
echo "$ADMIN" | cut -c1-30
```

**Что внутри токена?** JWT состоит из трёх частей через точку: header, payload,
signature. Payload можно прочитать (он не зашифрован, только подписан):
```bash
echo "$ADMIN" | python3 -c '
import base64, json, sys
payload = sys.stdin.read().strip().split(".")[1]
print(json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))))
' 
```
Ожидаемо: `{"sub": "admin", "role": "admin", "exp": ...}`.

> **На что обратить внимание.** JWT **подписан**, а не зашифрован. Подделать его
> без `JWT_SECRET` нельзя (проверка подписи в `auth.py::get_current_user`), но
> содержимое видно всем. Поэтому в токен кладут только несекретные данные —
> имя и роль, а не пароль.

---

## Шаг 3. RBAC: три роли, разные права

Разбор `app/auth.py`. Ключевая конструкция — фабрика зависимостей `require_role`:

```python
def require_role(*allowed: Role):
    def checker(user: User = Depends(get_current_user)) -> User:
        if user.role not in allowed:
            raise HTTPException(status_code=403, detail="Недостаточно прав...")
        return user
    return checker
```

Роли (`app/db.py`, `Enum`): **admin** (всё), **user** (чат), **readonly** (только
чтение служебных ручек, без чата). Каждый защищённый эндпоинт объявляет, кого
пускать:
- `POST /auth/register` → `require_role(Role.admin)`
- `POST /chat` → `require_role(Role.user, Role.admin)`
- `GET /admin/users` → `require_role(Role.admin)`
- `GET /admin/whoami` → `get_current_user` (любая авторизованная роль)

Заведём двух пользователей (только admin имеет право регистрировать):
```bash
curl -s -X POST http://localhost:8000/auth/register \
  -H "Authorization: Bearer $ADMIN" -H "Content-Type: application/json" \
  -d '{"username":"alice","password":"secret","role":"user"}' | python3 -m json.tool

curl -s -X POST http://localhost:8000/auth/register \
  -H "Authorization: Bearer $ADMIN" -H "Content-Type: application/json" \
  -d '{"username":"bob","password":"secret","role":"readonly"}' | python3 -m json.tool
```
Ожидаемо: два объекта с `role: user` и `role: readonly`. При повторной регистрации получите 409. Войдите под ранее созданными учётными записями.

Теперь проверим, что RBAC реально работает. Возьмём токен **readonly**-пользователя
`bob` и попробуем сходить в чат:
```bash
BOB=$(curl -s -X POST http://localhost:8000/auth/token \
  -d "username=bob&password=secret" | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

curl -s -X POST http://localhost:8000/chat \
  -H "Authorization: Bearer $BOB" -H "Content-Type: application/json" \
  -d '{"message":"привет"}' -w "\nHTTP %{http_code}\n"
```
Ожидаемый вывод:
```
{"detail":"Недостаточно прав. Требуется одна из ролей: user, admin"}
HTTP 403
```
А `whoami` ему доступен (readonly — это «только чтение»):
```bash
curl -s http://localhost:8000/admin/whoami -H "Authorization: Bearer $BOB" | python3 -m json.tool
```
Ожидаемо: объект пользователя `bob` с ролью `readonly`.

> **На что обратить внимание.** Без токена вообще — `401 Unauthorized`. С валидным
> токеном, но недостаточной ролью — `403 Forbidden`. Это разные вещи: 401 —
> «ты кто?», 403 — «тебе сюда нельзя».

---

## Шаг 4. Как агент выбирает инструмент

В лекции выбор ветки показан через отдельный роутер. Здесь ту же задачу решает сама модель. В `app/agent.py` вызов bind_tools передаёт ей описание search_knowledge. Если в ответе есть tool_calls, ToolNode запускает поиск и добавляет ToolMessage. Модель читает результат и формирует ответ. После двух раундов поиска приложение вызывает модель без инструментов.

```mermaid
flowchart TD
  START --> assistant
  assistant -->|tool_calls| tools
  tools -->|ToolMessage| assistant
  assistant -->|ответ| END
```

MessagesState накапливает реплики, PostgresSaver сохраняет их между запусками, а assistant передаёт историю модели. По ключу `user:<id>:<thread_id>` у каждого пользователя свой диалог. ID аккаунта определяет сервер. Старые чекпоинты без владельца остаются в БД и автоматически к аккаунту не привязываются.

### Прямой ответ

Возьмём токен обычного пользователя `alice`:
```bash
ALICE=$(curl -s -X POST http://localhost:8000/auth/token \
  -d "username=alice&password=secret" | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

curl -s -X POST http://localhost:8000/chat \
  -H "Authorization: Bearer $ALICE" -H "Content-Type: application/json" \
  -d '{"message":"Поздоровайся со мной одним предложением","thread_id":"demo-1"}' \
  | python3 -m json.tool
```
Ожидаемо: `route: "self"`, непустой `answer`, пустой `sources`.

### Потоковый ответ с поиском

```bash
curl -N http://localhost:8000/chat/stream \
  -H "Authorization: Bearer $ALICE" -H "Content-Type: application/json" \
  -d '{"message":"По материалам курса объясни, как RAG снижает галлюцинации.","thread_id":"demo-2"}'
```

Событие start сообщает идентификаторы диалога и трассы. search показывает источники. С первого непустого token начинается видимый ответ. done содержит итоговый JSON, который можно сравнить с обычным /chat. При ошибке после начала потока клиент получает error. Если модель пропустила поиск, проверьте поддержку tool calling и ответ модели в трассе.

### Проверяем память после перезапуска

```bash
ask() {
  curl -sS http://localhost:8000/chat \
    -H "Authorization: Bearer $ALICE" -H "Content-Type: application/json" \
    -d "{\"thread_id\":\"$1\",\"message\":\"$2\"}"
}
ask demo-3 "Меня зовут Женя"
docker compose restart app
docker compose up -d --wait app
ask demo-3 "Как меня зовут?"
ask demo-4 "Как меня зовут?"
```

В первом диалоге модель видит предыдущую реплику. В новом диалоге у неё нет оснований назвать имя. Снова отправьте вопрос в demo-3 под другим аккаунтом с ролью user. Проверьте входные сообщения в Langfuse.

Посмотрите на историю со стороны БД. Сначала выполните запрос после первой реплики, затем повторите после второй.

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d app' <<'SQL'
SELECT thread_id, count(*) AS snapshots
FROM checkpoints
GROUP BY thread_id
ORDER BY thread_id;
SQL
```

Одно сообщение даёт несколько снимков состояния, поскольку граф сохраняет промежуточные шаги. Поэтому число строк не совпадает с числом вопросов. Чтобы увидеть текст, откройте вход второй генерации в Langfuse. В БД содержимое сообщений может быть сериализовано в checkpoint_blobs.

## Шаг 5. Rate limiter: защита от перегрузки

Эндпоинт `/chat` ограничен через `slowapi`: **10 запросов в минуту** с одного IP
(декоратор `@limiter.limit("10/minute")` в `app/routers/chat.py`). Проверим —
отправим 12 запросов подряд. Это реальные вызовы модели. С платным API можно пропустить цикл и проверить 429 через `make offline`.

```bash
for i in $(seq 1 12); do
  code=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:8000/chat \
    -H "Authorization: Bearer $ALICE" -H "Content-Type: application/json" \
    -d '{"message":"ping","thread_id":"flood"}')
  echo "запрос $i -> HTTP $code"
done
```
Ожидаемый вывод (примерно):
```
запрос 1 -> HTTP 200
...
запрос 10 -> HTTP 200
запрос 11 -> HTTP 429
запрос 12 -> HTTP 429
```
В пределах одного окна лимит срабатывает на 11-м запросе. Ранее сделанные вызовы тоже учитываются. Если генерация медленная, часть запросов попадёт в следующее окно. Перед следующими упражнениями дождитесь сброса лимита.

> **На что обратить внимание.** Мы лимитируем по IP (`get_remote_address` в
> `ratelimit.py`). В нашем учебном стенде это IP вашей машины во внутренней
> docker-сети. В проде за реверс-прокси ключом обычно берут `X-Forwarded-For` или
> идентификатор пользователя из токена.

---

## Шаг 6. Swagger-документация

FastAPI генерирует интерактивную документацию автоматически. Откройте
http://localhost:8000/docs

Что стоит показать студентам:
- **Схемы запросов/ответов** — Pydantic-модели (`ChatRequest`, `ChatResponse`,
  `Token`, `RegisterRequest`) отрисованы как схемы с описаниями полей.
- **Кнопка Authorize** (замочек справа сверху) — вводите логин/пароль (`alice`/
  `secret`), Swagger сам сходит в `/auth/token` и подставит `Bearer`-токен во все
  последующие запросы. После этого можно жать `Try it out` на `/chat` прямо из
  браузера.
- **Теги** группируют эндпоинты: `auth`, `chat`, `admin`, `service`.
- **Коды ответов** — видно 401/403/409/429, которые мы ловили руками.

> **На что обратить внимание.** `/metrics` намеренно скрыт из Swagger
> (`include_in_schema=False` в `main.py`) — это служебная ручка для Prometheus, а
> не часть публичного API.

---

## Шаг 7. Метрики в Grafana

Приложение отдаёт метрики на `/metrics` (`prometheus_fastapi_instrumentator`).
Prometheus их уже собирает (job `app` в `prometheus/prometheus.yml`). Проверим
цели сбора:

```bash
curl -s http://localhost:9091/api/v1/targets | python3 -c "
import sys,json
for t in json.load(sys.stdin)['data']['activeTargets']:
    print(t['labels']['job'], '->', t['health'])
"
```
Ожидаемо: `prometheus up`, `node-exporter up`, `app up`, `litellm up`.

Prometheus читает ключ LiteLLM из /run/secrets/proxy_token. Compose получает его из LITELLM_MASTER_KEY.

Откройте Grafana http://localhost:3001 (логин `admin`/`admin`). Слева
**Dashboards → LLM Gateway**. Два дашборда подключены автоматически (provisioning):

- **LiteLLM — LLM Gateway**: запросы к моделям (req/s), латентность p95, токены
  in/out, суммарное число запросов. Метрики наполняются по мере вызовов через
  гейтвей — сделайте несколько запросов в `/chat` и обновите дашборд.
- **Node Exporter — хост**: CPU, RAM, заполнение диска, сеть.

Чтобы на графиках появились данные, сгенерируйте нагрузку:
```bash
for i in $(seq 1 5); do
  curl -s -o /dev/null -X POST http://localhost:8000/chat \
    -H "Authorization: Bearer $ALICE" -H "Content-Type: application/json" \
    -d '{"message":"What is MLOps?","thread_id":"load-'$i'"}'
done
```
Подождите 15–30 секунд (интервал сбора Prometheus) и обновите дашборд LiteLLM.

---

## Шаг 8. Трейсы в Langfuse

В http://localhost:3000 найдите course-chat по trace_id из ответа. Для каждой реплики приложение подключает один CallbackHandler к графу. Раскройте assistant, вызов search_knowledge и следующую генерацию. Сравните аргумент поиска, ToolMessage и итоговый ответ. Для приветствия проверьте отсутствие поиска.

Отдельно LiteLLM может отправить собственные записи генераций. При подсчёте токенов используйте один уровень наблюдения, иначе один вызов будет учтён дважды. Для локальной модели стоимость может отсутствовать.

> **На что обратить внимание.** Именно связка «Grafana (что происходит в системе)»
> + «Langfuse (что происходит с каждым конкретным вызовом)» даёт полную картину.
> Grafana отвечает на «сколько и как быстро», Langfuse — на «что именно
> спросили и что ответили».

---

## Частые ошибки и заблуждения

- **`/chat` отвечает 401.** Забыли заголовок `Authorization: Bearer <токен>` или
  токен протух (`JWT_EXPIRE_MINUTES`, по умолчанию 60 мин). Возьмите новый через
  `/auth/token`.
- **`/chat` отвечает 403 у обычного пользователя.** Вы зашли под `readonly`. Чат
  доступен только `user` и `admin`.
- **RAG-ответ пустой или «в контексте нет».** Не выполнен `make ingest` (коллекция
  `docs_e5` пуста) или вопрос не по темам документов — модель выбрала прямой ответ. Проверьте `curl http://localhost:6333/collections/docs_e5`.
- **Ошибка подключения к LLM из агента.** Проверьте, что LiteLLM здоров
  (`curl http://localhost:4000/health/liveliness`) и что в `.env` валидный
  `OPENAI_API_KEY`. Агент ходит на `http://litellm:4000/v1`.
- **Метрики LiteLLM не собираются (`litellm down` в targets).** Проверьте LITELLM_MASTER_KEY и пересоздайте prometheus и litellm.
- **Rate limit не срабатывает.** У `/chat` и `/chat/stream` отдельные счётчики. Убедитесь, что обращаетесь к одному маршруту и укладываетесь в одну минуту — счётчик окна сбрасывается.
- **«Зачем чекпоинты в Postgres, а не в памяти?»** Чтобы диалоги переживали
  перезапуск сервиса и масштабирование на несколько реплик. In-memory состояние
  теряется при рестарте.

---

## Проверьте себя

После занятия вы умеете и понимаете:

- [ ] описать раскладку `app/` и куда приложение подключается (Postgres/LiteLLM/Qdrant)
- [ ] получить JWT через `/auth/token` и прочитать его payload
- [ ] объяснить разницу 401 и 403 и показать RBAC на ролях admin/user/readonly
- [ ] зарегистрировать пользователя от имени admin и проверить запрет для readonly
- [ ] нарисовать граф агента и объяснить узлы assistant / tools
- [ ] отличить в ответе `/chat` ветки `self` и `rag` по полям `route` и `sources`
- [ ] показать persistent checkpoints: таблицы в Postgres и «память» треда
- [ ] упереться в rate limit и получить `429`
- [ ] авторизоваться в Swagger и вызвать `/chat` из браузера
- [ ] найти цели Prometheus, открыть дашборды Grafana и трейсы в Langfuse

---

## Итоговая проверка в парах

Один студент задаёт вопрос по PDF и затем уточняет «А чем это полезно?». Второй по трассе показывает, как модель восстановила тему разговора, какой запрос ушёл в Qdrant и какой абзац подтверждает ответ. Повторите уточнение с новым thread_id и сравните входные сообщения. Формулировки модели могут отличаться, поэтому проверяйте состав контекста.

Для обсуждения выберите одно ограничение стенда. Например, что произойдёт с лимитом при запуске двух процессов, как ограничить растущую историю или как оценить качество поиска на десяти размеченных вопросах?
