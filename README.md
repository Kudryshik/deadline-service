# Сервис контроля дедлайнов и напоминаний

Микросервисное приложение на Go для хранения задач со сроками выполнения и автоматического формирования напоминаний.

## Архитектура

```mermaid
flowchart LR
    Client[Swagger / клиент] --> U[Users]
    Client --> D[Deadlines]
    Client --> R[Reminders]
    U --> UP[(users-db)]
    D --> DP[(deadlines-db)]
    D --> DR[(Redis)]
    D -->|gRPC: GetMe| U
    R -->|gRPC: CheckReminder| D
    D -->|deadline.events| K[Kafka]
    K --> R
    R --> RP[(reminders-db)]
    UI[Kafka UI] -. просмотр сообщений .-> K
```

| Сервис | Назначение | HTTP | gRPC |
| --- | --- | --- | --- |
| Users | Регистрация, вход, профиль пользователя | 8081 | 9091 |
| Deadlines | Создание, просмотр, изменение, завершение и удаление задач | 8082 | 9092 |
| Reminders | Получение событий Kafka, планирование, отправка и чтение напоминаний | 8083 | 9093 |

У каждого микросервиса собственный контейнер PostgreSQL. Redis используется только сервисом Deadlines.
Users и Reminders обращаются непосредственно к своим базам. Базы не используются напрямую другими сервисами.
Users выдаёт JWT при входе; Deadlines и Reminders проверяют токен и используют ID пользователя из него.

### Взаимодействие через gRPC

- **Deadlines → Users**: при создании задачи Deadlines вызывает `GetMe` с JWT пользователя, чтобы подтвердить существование владельца задачи.
- **Reminders → Deadlines**: перед отправкой уведомления Reminders вызывает `CheckReminder` и проверяет актуальное состояние дедлайна в PostgreSQL, минуя кеш. Удалённая или завершённая задача отменяет ожидающее напоминание. Если версия задачи изменилась, планировщик ждёт обновления из Kafka. Если Deadlines недоступен, напоминание остаётся ожидающим и будет проверено повторно.

`CheckReminder` — внутренний gRPC-метод без HTTP-маршрута, защищённый общим токеном `INTERNAL_TOKEN` двух сервисов. Передача пользовательских JWT через Kafka не производится.

### Использование Redis

Redis кеширует отдельные дедлайны при запросе `GET /api/deadlines/{id}`.

Сначала данные ищутся в Redis, при отсутствии — в PostgreSQL. TTL составляет 60 секунд.
При изменении данных соответствующий ключ удаляется. В логах повторного запроса появляется `cache hit`.

### Использование Kafka

Deadlines записывает изменение дедлайна и событие в таблицу `outbox` в одной транзакции.
Фоновый обработчик отправляет сохранённые события в топик `deadline.events`.
Reminders читает события из этого топика как consumer и обновляет расписание в своей базе. Версия события защищает
от повторной обработки старых сообщений. Планировщик проверяет время каждые две секунды и перед отправкой дополнительно проверяет задачу по gRPC.

Если задача выполнена или удалена, ожидающее напоминание отменяется. Если срок перенесён,
время напоминания пересчитывается. Отправленное напоминание доступно в приложении,
его можно отметить прочитанным. Email и Telegram не используются.

## Запуск

Нужны Docker Desktop (или Docker Engine с Compose) и Git. Для запуска Go отдельно устанавливать не требуется.

```bash
docker compose up --build -d
docker compose ps
```

Swagger UI: **http://localhost:8080**. В верхнем списке можно выбрать любой из трёх API.

Kafka UI: **http://localhost:8084**. В разделе Topics выберите топик `deadline.events`, затем Messages — можно увидеть сообщения при создании, изменении, завершении или удалении задачи.

- Users: http://localhost:8081/health
- Deadlines: http://localhost:8082/health
- Reminders: http://localhost:8083/health

Остановка: `docker compose down`. Для полного сброса тестовых данных — `docker compose down -v` (удаляет базы и Kafka).

## Работа с API

1. В Swagger выбрать **Users**, выполнить `POST /api/users/register`:

   ```json
   {
     "name": "Student",
     "email": "student@example.org",
     "password": "Deadline123"
   }
   ```

2. Выполнить `POST /api/users/login`, указав email и пароль. Скопировать полученный `token`.
3. Для защищённых запросов нажать **Authorize** и ввести `Bearer <token>` (вместе со словом Bearer). При переключении API авторизацию можно указать заново.
4. В **Deadlines** выполнить `POST /api/deadlines`:

   ```json
   {
     "title": "Сдать лабораторную работу",
     "description": "Подготовить отчёт",
     "due_at": "2027-01-15T12:00:00+05:00",
     "remind_before_minutes": 60
   }
   ```

   Указать актуальный срок в будущем в формате RFC3339. Для быстрой демонстрации выбрать срок через 3–4 минуты, а напоминание за 5 минут: оно станет доступно почти сразу.
   Значение 0 означает напоминание в момент дедлайна.
5. Скопировать id задачи. Выполнить `GET /api/deadlines/{id}` два раза и посмотреть лог кеширования.
6. В **Reminders** выполнить `GET /api/reminders`. Статус `pending` означает ожидающее,
   `sent` — отправленное, `cancelled` — отменённое напоминание.
7. Выполнить `PATCH /api/reminders/{id}/read` с пустым телом `{}`, чтобы пометить отправленное напоминание прочитанным.

### Остальные методы

| Метод | Путь |
| --- | --- |
| GET | /api/users/me |
| GET | /api/deadlines |
| GET | /api/deadlines/{id} |
| PUT | /api/deadlines/{id} |
| PATCH | /api/deadlines/{id}/complete |
| DELETE | /api/deadlines/{id} |

PUT принимает те же поля, что и создание задачи. PATCH завершения принимает `{}`.
Просроченная невыполненная задача имеет `overdue: true`. Выполненные задачи не редактируются.

## Проверка

```bash
go test ./...
python scripts/smoke_test.py
```

Второй скрипт запускается при работающем Compose и проверяет:
авторизацию, доступ только к своим данным, создание и перенос задачи, Kafka,
автоматическое напоминание, отметку прочтения и отмену при завершении.

Просмотр межсервисных gRPC-вызовов и Kafka:

В логах `deadlines` при создании задачи появится `gRPC Users.GetMe`.
Когда наступит время напоминания, в логах `reminders` появится `gRPC Deadlines.CheckReminder` с решением SEND, WAIT или CANCEL.


```bash
docker compose logs -f deadlines reminders
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic deadline.events --from-beginning
```

Проверка Redis после повторного запроса конкретного дедлайна:

```bash
docker compose exec redis redis-cli KEYS '*'
```

## Структура репозитория

- `api/` — контракты Protobuf.
- `cmd/` — точки входа трёх микросервисов.
- `internal/users/`, `internal/deadlines/`, `internal/reminders/` — логика сервисов и SQL-схемы.
- `internal/platform/` — общие подключения, авторизация и запуск gRPC/HTTP.
- `internal/events/` — контракт события Kafka.
- `internal/pb/` — автоматически сгенерированный Go-код и Swagger.
- `scripts/` — генерация API и сценарий проверки.

Для изменения контрактов: установить protoc, protoc-gen-go (v1.36.3),
protoc-gen-go-grpc (v1.5.1), protoc-gen-grpc-gateway и protoc-gen-openapiv2 (v2.25.1).
Затем выполнить `make generate`.

Проект предназначен для локального учебного запуска. Пароли хешируются bcrypt,
запросы защищены JWT, HTTP/gRPC порты доступны только локально. Для развёртывания
в интернете необходимо сменить тестовые пароли, JWT_SECRET и INTERNAL_TOKEN, включить TLS и настроить сетевой доступ.
