# Media Processing Service — міжсервісна взаємодія за протоколом gRPC

**Практична робота №7.** Тема: реалізація міжсервісної взаємодії за протоколом gRPC
**Виконав:** Григоряк Роман Миколайович, IV курс, група КН-42

Внутрішній мікросервіс обробки та конвертації медіафайлів. Клієнти взаємодіють з ним лише через gRPC: реєструють завдання, запитують статус і отримують прогрес обробки потоком (Server Streaming). Усі виклики захищені сервісним токеном у gRPC Metadata. Мережева взаємодія, серіалізація Protobuf та інтерцептори справжні, а сама обробка файлу імітується покроковою зміною стадій за таймером.

Виконано всі три рівні завдання:

- **Рівень 1.** Контракт proto3, кодогенерація, Unary-методи `SubmitJob` і `GetJobStatus`, сховище з `sync.RWMutex`, помилка `codes.NotFound`.
- **Рівень 2.** Метод `TrackProgress` (Server Streaming) з обробкою `stream.Context().Done()`, Go-клієнт на `grpc.NewClient`.
- **Рівень 3.** Інтерцептор автентифікації за `x-api-key`, логування й хронометраж, обробка помилок клієнтом через `status.FromError`.

---

## Зміст

1. [Технології](#технології)
2. [Запуск](#запуск)
3. [Структура проєкту](#структура-проєкту)
4. [Контракт Protocol Buffers](#контракт-protocol-buffers)
5. [Рівень 1 — Unary RPC](#рівень-1--unary-rpc)
6. [Рівень 2 — Server Streaming і Go-клієнт](#рівень-2--server-streaming-і-go-клієнт)
7. [Рівень 3 — інтерцептори та Metadata](#рівень-3--інтерцептори-та-metadata)
8. [Результати перевірки](#результати-перевірки)
9. [Скриншоти](#скриншоти)
10. [Відповіді на контрольні питання](#відповіді-на-контрольні-питання)

---

## Технології

| Компонент | Версія |
| --- | --- |
| Go | 1.22+ (перевірено на 1.24) |
| `google.golang.org/grpc` | v1.70.0 |
| `google.golang.org/protobuf` | v1.36.6 |
| `protoc` | 35.1 |
| `protoc-gen-go` / `protoc-gen-go-grpc` | v1.36.6 / v1.5.1 |
| `github.com/google/uuid` | v1.6.0 |
| `grpcurl` | 1.9.1 |

## Запуск

```bash
go mod download

# Термінал 1 — сервер на :50051
go run ./cmd/server

# Термінал 2 — консольний клієнт
go run ./cmd/client
go run ./cmd/client -format WEBP -file photo.heic -quality 70   # інші параметри
go run ./cmd/client -key wrong-token                              # перевірка відмови в доступі
```

### Налаштування сервера (змінні середовища)

| Змінна | За замовчуванням | Опис |
| --- | --- | --- |
| `MEDIA_ADDR` | `:50051` | адреса прослуховування |
| `MEDIA_API_KEY` | `secret-media-token` | сервісний ключ, який перевіряє інтерцептор |
| `STAGE_DELAY` | `600ms` | тривалість однієї імітованої стадії обробки |

### Повторна кодогенерація

Згенеровані файли `proto/*.pb.go` вже є в репозиторії. Після зміни `media.proto`:

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

protoc --go_out=. --go_opt=paths=source_relative \
       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
       proto/media.proto
```

### Перевірка через grpcurl або Postman

На сервері ввімкнено **gRPC Server Reflection**, тому grpcurl і Postman самі отримують опис сервісу, і `.proto`-файл імпортувати не потрібно. Методи рефлексії доступні без ключа: вони описують лише контракт, а не дані.

```bash
grpcurl -plaintext localhost:50051 list
grpcurl -plaintext -H 'x-api-key: secret-media-token' \
  -d '{"client_id":"grpcurl","filename":"photo.heic","target_format":"MEDIA_FORMAT_WEBP","quality_level":80}' \
  localhost:50051 media.MediaService/SubmitJob
grpcurl -plaintext -H 'x-api-key: secret-media-token' -d '{"job_id":"<id>"}' \
  localhost:50051 media.MediaService/TrackProgress
```

У Windows PowerShell 5.1 лапки всередині JSON треба екранувати: `-d '{\"job_id\":\"<id>\"}'`.

### Тести

```bash
go vet ./...
go test -race ./...
```

## Структура проєкту

```
media-service/
├── proto/
│   ├── media.proto              # контракт — єдине джерело правди
│   ├── media.pb.go              # згенеровано protoc-gen-go (повідомлення, enum)
│   └── media_grpc.pb.go         # згенеровано protoc-gen-go-grpc (інтерфейс сервера, клієнтський стаб)
├── cmd/
│   ├── server/main.go           # net.Listen(":50051"), grpc.NewServer, інтерцептори, reflection, GracefulStop
│   └── client/main.go           # консольний клієнт: негативні сценарії, SubmitJob, TrackProgress, GetJobStatus
└── internal/service/
    ├── store.go                 # сховище завдань у пам'яті під sync.RWMutex
    ├── media.go                 # MediaServer: SubmitJob, GetJobStatus, TrackProgress, валідація
    ├── interceptor.go           # Unary- і Stream-інтерцептори: x-api-key, peer, хронометраж
    └── service_test.go          # 7 тестів на справжньому gRPC-сервері в пам'яті (bufconn)
```

## Контракт Protocol Buffers

```protobuf
syntax = "proto3";
package media;
option go_package = "media-service/proto;mediapb";

enum MediaFormat {
  MEDIA_FORMAT_UNSPECIFIED = 0;
  MEDIA_FORMAT_PNG = 1;
  MEDIA_FORMAT_JPEG = 2;
  MEDIA_FORMAT_WEBP = 3;
  MEDIA_FORMAT_MP4 = 4;
}

message ProcessMediaRequest {
  string client_id = 1;
  string filename = 2;
  MediaFormat target_format = 3;
  int32 quality_level = 4;
}

message JobResponse         { string job_id = 1; string status = 2; int64 created_at = 3; }
message GetJobStatusRequest { string job_id = 1; }
message JobStatusResponse   { string job_id = 1; string status = 2; int32 progress_percent = 3; int64 completed_at = 4; }
message ProgressUpdate      { string job_id = 1; string current_stage = 2; int32 progress_percent = 3; bool is_completed = 4; }

service MediaService {
  rpc SubmitJob(ProcessMediaRequest) returns (JobResponse);
  rpc GetJobStatus(GetJobStatusRequest) returns (JobStatusResponse);
  rpc TrackProgress(GetJobStatusRequest) returns (stream ProgressUpdate);
}
```

Повний файл з коментарями: [`proto/media.proto`](proto/media.proto).

## Рівень 1 — Unary RPC

- **Сервер.** `net.Listen("tcp", ":50051")` → `grpc.NewServer(...)` → `pb.RegisterMediaServiceServer(srv, ...)`. Структура `MediaServer` вбудовує `pb.UnimplementedMediaServiceServer`. Завдяки цьому сервер компілюється навіть тоді, коли в контракт додано новий метод, а для ще не реалізованого методу клієнт отримує `codes.Unimplemented`.
- **Сховище.** `Store` — `map[string]*Job` під `sync.RWMutex`:
  - `GetJobStatus` читає паралельно під `RLock`, а записи йдуть під `Lock`;
  - `Get` повертає копію завдання, тому стан не можна змінити поза м'ютексом;
  - тест `TestStoreConcurrentAccess` (50 паралельних викликів) з `-race` гонок не виявляє.
- **`SubmitJob`.**
  - Перевіряє запит і повертає `codes.InvalidArgument`, якщо:
    - `client_id` або `filename` порожні;
    - ім'я файлу містить шлях (`/`, `\`);
    - формат `UNSPECIFIED` або невідомий номер enum;
    - `quality_level` поза межами 1–100.
  - Генерує UUID (`uuid.NewString()`), зберігає завдання зі статусом `QUEUED` і повертає `job_id`, `status` та `created_at` (Unix-час).
- **`GetJobStatus`.** Повертає `codes.InvalidArgument`, якщо `job_id` не є UUID, і `codes.NotFound` через `status.Errorf`, якщо завдання немає.

## Рівень 2 — Server Streaming і Go-клієнт

### `TrackProgress`

1. Перевіряє, що завдання існує (`NotFound` / `InvalidArgument`).
2. Атомарно переводить завдання в `PROCESSING`. Якщо його вже обробляє інший потік, повертає `codes.FailedPrecondition`, щоб обробка не йшла двічі паралельно.
3. Проходить стадії з таймером `time.NewTimer` (`STAGE_DELAY`). На кожній стадії оновлює прогрес у сховищі й надсилає `ProgressUpdate` через `stream.Send()`.

   | % | Відео (MP4) | Зображення (PNG / JPEG / WEBP) |
   | --- | --- | --- |
   | 25 | Demuxing input stream | Decoding source image |
   | 50 | Encoding video frames | Resampling and color conversion |
   | 75 | Remuxing audio and headers | Compressing to target format |
   | 100 | Process completed successfully | Process completed successfully |

4. На 100% ставить статус `COMPLETED` і фіксує `completed_at`.
5. На кожному кроці `select` слухає `stream.Context().Done()`. Якщо клієнт розірвав з'єднання, обробка негайно зупиняється, статус стає `INTERRUPTED`, а досягнутий прогрес зберігається. Повторний `TrackProgress` продовжує з наступної стадії, а не починає спочатку. Для завершеного завдання метод одразу надсилає фінальне оновлення.

### Клієнт `cmd/client`

- **З'єднання і стаб.** З'єднання створюється через `grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))`, стаб — через `pb.NewMediaServiceClient(conn)`.
- **Тайм-аути.** Кожен виклик має `context.WithTimeout`, щоб клієнт не завис, якщо сервер недоступний.
- **Сценарій.**
  1. Виклик без ключа та з неправильним ключем → `Unauthenticated`.
  2. `SubmitJob` → виводить `job_id`.
  3. `TrackProgress`, читання в циклі `stream.Recv()`, вихід на `io.EOF`.
  4. `GetJobStatus` → фінальний стан.
  5. Запит неіснуючого завдання → `NotFound`.

## Рівень 3 — інтерцептори та Metadata

```go
srv := grpc.NewServer(
    grpc.UnaryInterceptor(auth.UnaryInterceptor),
    grpc.StreamInterceptor(auth.StreamInterceptor),
)
```

- **Автентифікація.**
  - `metadata.FromIncomingContext(ctx)` дістає метадані запиту, з них береться заголовок `x-api-key`.
  - Ключ порівнюється за сталий час (`crypto/subtle.ConstantTimeCompare`), щоб його не можна було підбирати за часом відповіді.
  - Якщо ключа немає, він неправильний або передано кілька значень, повертається `status.Error(codes.Unauthenticated, "Invalid or missing API key")`, і хендлер не викликається.
- **Логування й хронометраж.** Інтерцептор фіксує `time.Now()`, адресу клієнта (`peer.FromContext`) і метод (`info.FullMethod`), а після хендлера рахує `time.Since(start)` і виводить код результату (`status.Code(err)`):

  ```
  [INTERCEPTOR] Unary call Method=/media.MediaService/SubmitJob Client=127.0.0.1:51180 Auth=REJECTED Status=Unauthenticated Duration=5.397µs
  ```

- **Stream-інтерцептор.** Завдання вимагає лише Unary-інтерцептор, але тоді потоковий `TrackProgress` залишився б «чорним ходом» без автентифікації. Тому той самий ключ перевіряє і `grpc.StreamInterceptor`. Тест `TestAuthInterceptor` це підтверджує.
- **Клієнт.** Метадані додаються через `metadata.NewOutgoingContext(ctx, metadata.Pairs("x-api-key", "secret-media-token"))`. Помилки розбираються через `status.FromError(err)` і `status.Code(err)`, і для кожного коду (`Unauthenticated`, `Unavailable`, `InvalidArgument`, `NotFound`, `DeadlineExceeded`) виводиться зрозуміле повідомлення.

## Результати перевірки

### Автоматичні тести (`go test -race -v ./...`)

Сервер у тестах справжній (з інтерцепторами), з'єднання йде через `bufconn`, тобто в пам'яті, без мережі.

| Тест | Що перевіряє | Результат |
| --- | --- | --- |
| `TestAuthInterceptor` | без метаданих, з неправильним ключем, з двома ключами → `Unauthenticated`; з правильним → OK; `TrackProgress` без ключа → `Unauthenticated` | PASS |
| `TestSubmitValidation` | 7 некоректних запитів → `InvalidArgument`; коректний → `QUEUED`, UUID, `created_at` | PASS |
| `TestGetJobStatusNotFound` | неіснуючий UUID → `NotFound`, не-UUID → `InvalidArgument` | PASS |
| `TestTrackProgressFullStream` | стадії 25 → 50 → 75 → 100, `is_completed` лише на 100%, фінальний статус `COMPLETED` | PASS |
| `TestTrackProgressCancelAndResume` | після скасування контексту обробка зупиняється на 25% (`INTERRUPTED`), повторний потік починає з 50% | PASS |
| `TestConcurrentTrackingRejected` | другий одночасний потік для того самого завдання → `FailedPrecondition` | PASS |
| `TestStoreConcurrentAccess` | 50 паралельних `SubmitJob` і `GetJobStatus`, унікальні UUID, без гонок | PASS |

`go vet` і `gofmt` зауважень не мають.

### Ручна перевірка (сервер, Go-клієнт, grpcurl)

| № | Сценарій | Результат |
| --- | --- | --- |
| 1 | `grpcurl list` / `describe` (reflection) | видно `media.MediaService` з трьома методами, зокрема `returns (stream .media.ProgressUpdate)` |
| 2 | `SubmitJob` без ключа | `Code: Unauthenticated`, у лозі `Auth=REJECTED` |
| 3 | `SubmitJob` з ключем | `jobId`, `status: QUEUED`, `createdAt` |
| 4 | `GetJobStatus` неіснуючого завдання | `Code: NotFound` |
| 5 | `quality_level: 150` | `Code: InvalidArgument`, `quality_level must be between 1 and 100` |
| 6 | `TrackProgress` без ключа | `Code: Unauthenticated` (stream-інтерцептор) |
| 7 | `TrackProgress` з обривом через 1 с | 25%, потім `Code: Canceled`; у лозі `Client disconnected, processing stopped … at 25%`; `GetJobStatus` → `INTERRUPTED`, 25% |
| 8 | Повторний `TrackProgress` | 50 → 75 → 100%; `GetJobStatus` → `COMPLETED`, `completedAt` |
| 9 | Другий одночасний потік | `Code: FailedPrecondition` |
| 10 | Go-клієнт | вивід збігається з прикладом у методичці: відмова без ключа, `QUEUED`, 4 стадії, `COMPLETED`, плюс крок 5 з `NotFound` |
| 11 | Ctrl+C на сервері | `Shutting down gracefully...`, `Stopped`: `GracefulStop` дочекався завершення активних викликів |

## Скриншоти

**1. Лог сервера: інтерцептор (`Auth=REJECTED` / `SUCCESS`, код, тривалість), реєстрація завдань, стадії потоку, обрив і продовження, коректна зупинка.**

![Сервер](docs/screenshots/01-server-log.png)

**2. Консольний Go-клієнт: усі кроки сценарію без помилок.**

![Клієнт](docs/screenshots/02-go-client.png)

**3. grpcurl: рефлексія, автентифікація, `QUEUED`, `NotFound`, `InvalidArgument`.**

![grpcurl unary](docs/screenshots/03-grpcurl-unary.png)

**4. grpcurl: Server Streaming, `Unauthenticated` для потоку, обрив через 1 с, `INTERRUPTED`, продовження з 50%, `COMPLETED`.**

![grpcurl stream](docs/screenshots/04-grpcurl-stream.png)

**5. Кодогенерація, `go vet`, `gofmt`, `go test -race` — без помилок.**

![Тести](docs/screenshots/05-build-tests.png)

## Відповіді на контрольні питання

**1. Ключові відмінності архітектури gRPC від REST over HTTP/1.1.**
REST орієнтований на ресурси: URL і HTTP-методи (GET, POST…) над текстовим JSON, а контракт часто описано лише в документації. gRPC орієнтований на виклик віддалених функцій: клієнт викликає `client.SubmitJob(ctx, req)` як звичайний метод. Ось основні відмінності:

- **Формат даних.** Дані серіалізуються бінарним Protobuf, і вони компактніші та швидше розбираються, ніж JSON.
- **Контракт.** Він суворий (`.proto`), і з нього генерується типізований код для клієнта та сервера, тож розбіжності форматів виявляються під час компіляції.
- **Транспорт.** gRPC працює лише поверх HTTP/2: багато паралельних викликів мультиплексуються в одному TCP-з'єднанні, а заголовки стискаються (HPACK).
- **Потоки.** Підтримуються нативно: клієнтський, серверний і двонапрямлений стримінг.
- **Помилки.** Використовуються власні коди статусу (`codes.NotFound` тощо) замість HTTP-кодів.

Натомість браузер не може викликати gRPC напряму (потрібен gRPC-Web або шлюз), і бінарний трафік важче читати без інструментів на кшталт grpcurl.

**2. Роль номерів полів (Field Numbers) і чому їх не можна змінювати.**
У бінарному форматі Protobuf назви полів не передаються. Кожне значення кодується парою «номер поля + тип кодування» і самим значенням, тому номер і є ідентифікатором поля на дроті. Номери 1–15 займають 1 байт ключа, тому їх варто віддавати найчастішим полям. Старі й нові версії сервісів обмінюються повідомленнями саме за номерами. Якщо змінити номер або використати номер видаленого поля для іншого поля, старий клієнт прочитає чужі дані під своїм полем або втратить їх: тихе пошкодження даних без жодної помилки. Тому номери після випуску незмінні, а видалені поля позначають `reserved 5;`, щоб їх ніхто не використав повторно. Назви полів міняти можна: на бінарний формат це не впливає, лише на JSON-подання.

**3. Скалярні типи та `enum`; чому перше значення `enum` має бути `0`.**
Скалярні типи (`int32`, `int64`, `string`, `bool`, `bytes`, `double`…) зберігають довільне значення свого діапазону. `enum` — це іменований скінченний набір цілих констант (у дроті кодується як varint), який задає допустимі значення і дає читабельні імена (`MEDIA_FORMAT_MP4 = 4`). У proto3 немає ознаки «поле передано»: значення за замовчуванням не серіалізуються, і отримувач бачить нуль, якщо поле не встановлено. Тому перше значення `enum` зобов'язане дорівнювати 0, і правильно робити його «невизначеним» (`MEDIA_FORMAT_UNSPECIFIED = 0`). Так сервер відрізняє «клієнт не вказав формат» від реального вибору. У роботі такий запит відхиляється з кодом `InvalidArgument`, а не обробляється як PNG за замовчуванням. Також proto3 зберігає невідомі значення `enum`, які надіслав новіший клієнт, тому сервер додатково перевіряє, що значення входить у `MediaFormat_name`.

**4. Чотири типи RPC і сценарії Server Streaming.**
1. **Unary** — один запит, одна відповідь (`SubmitJob`, `GetJobStatus`).
2. **Server Streaming** — один запит, потік відповідей (`TrackProgress`).
3. **Client Streaming** — потік запитів, одна відповідь (наприклад, завантаження файлу частинами з підсумковою відповіддю).
4. **Bidirectional Streaming** — незалежні потоки в обидва боки (чат, спільне редагування, телеметрія з командами).

Server Streaming використовують, коли сервер має надсилати дані поступово: прогрес довгої операції (як тут), підписки на події й ціни, вивантаження великих вибірок частинами, потокові логи. Порівняно з періодичними запитами статусу клієнт отримує зміни одразу і без зайвих запитів.

**5. Повернення помилок і чому не рядки в тілі відповіді.**
Обробник повертає `error`, створений через `status.Error` або `status.Errorf` з кодом (`codes.NotFound`, `InvalidArgument`, `Unauthenticated`, `FailedPrecondition`…) і повідомленням. Сервер передає їх у трейлерах HTTP/2 `grpc-status` і `grpc-message`, а за потреби — розширені деталі в `grpc-status-details-bin` (`google.rpc.Status`). Клієнт отримує типізовану помилку і розбирає її через `status.FromError` або `status.Code`. Помилка в тілі звичайної відповіді (наприклад, поле `error: "not found"`) погана з кількох причин:

- клієнт має вручну перевіряти кожну відповідь, і легко забути це зробити;
- розбір рядків крихкий;
- інтерцептори, повторні спроби, балансувальники, метрики та трасування не бачать, що виклик невдалий;
- різні сервіси вигадують власні формати.

Стандартні коди однакові в усіх мовах і бібліотеках gRPC.

**6. Що таке gRPC Metadata і як вона транспортується.**
Metadata — пари «ключ → значення» з контекстною інформацією про виклик, окремо від даних повідомлення: токени автентифікації (`x-api-key`, `authorization`), ідентифікатори трасування, мова, версія клієнта. Клієнт додає їх через `metadata.NewOutgoingContext` або `AppendToOutgoingContext`, сервер читає через `metadata.FromIncomingContext`. Вони передаються як звичайні заголовки HTTP/2: на початку виклику у фреймі HEADERS разом із псевдозаголовками `:method POST`, `:path /media.MediaService/SubmitJob` і `content-type: application/grpc`. Сервер може надіслати відповідні заголовки й трейлери: той самий фрейм HEADERS у кінці потоку, де передаються `grpc-status` і `grpc-message`. Ключі пишуться в нижньому регістрі, а для бінарних значень ключ має закінчуватися на `-bin` (тоді значення кодується в base64). Префікс `grpc-` зарезервовано за самим протоколом.

**7. Як влаштовані Unary Interceptors і як вони реалізують наскрізні вимоги.**
Unary-інтерцептор — функція `func(ctx, req, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error)`, яку сервер викликає замість хендлера. Вона може:

- виконати код до хендлера (перевірити метадані, засікти час, прочитати `info.FullMethod`);
- не викликати хендлер узагалі й одразу повернути помилку (`Unauthenticated`);
- викликати `handler(ctx, req)`, а потім обробити результат: записати тривалість і код, змінити помилку, зібрати метрики.

Це аналог middleware в HTTP: наскрізна логіка написана один раз і застосовується до всіх методів, а бізнес-код її не дублює. Кілька інтерцепторів підключаються через `grpc.ChainUnaryInterceptor`. Для потокових методів існує окремий тип `StreamServerInterceptor`. Якщо підключити лише Unary-варіант, потоки залишаться незахищеними, тому в роботі підключено обидва.

**8. Чому важливо відстежувати `stream.Context().Done()`.**
Контекст потоку скасовується, коли клієнт розірвав з'єднання, минув дедлайн виклику або сервер зупиняється. Якщо його не слухати, обробник далі імітуватиме (а в реальній системі — виконуватиме) дорогу обробку для клієнта, якого вже немає: витрачатиме процесор, пам'ять і горутину, а сам вихід помітить лише на наступному `stream.Send()`, який поверне помилку. Ще гірше, коли між відправками довгі паузи або відправок немає зовсім: тоді горутина може «висіти» дуже довго. `select` з `<-stream.Context().Done()` дає змогу зупинитися негайно, звільнити ресурси й зберегти коректний стан. У роботі після обриву статус стає `INTERRUPTED`, прогрес зберігається, і обробку можна продовжити, а не залишити завдання назавжди в `PROCESSING`.
