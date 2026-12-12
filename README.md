# os-lab7-chatrooms

# Лабораторна робота № 7 — Варіант 6 (ChatRooms)

## 1. Загальні правила обміну (TCP та Named Pipe)

- Кодування: UTF-8 / ASCII. Розділювач полів: `;`. Кінець кадру: `\n` (`LF`, `0x0A`).
- Поля не можуть містити `;`, `\r` або `\n`.
- Максимальна довжина запиту: 512 байтів; відповіді або події: 4096 байтів (включно з `\n`).
- Допустимі кімнати: `study`, `dev`. Максимум 20 повідомлень на кімнату в пам'яті.
- На один TCP-сокет клієнт тримає лише один активний запит (очікує `RES` перед наступним `REQ`), але фоновий потік постійно читає `EVT`.

## 2. Протокол Client ↔ ChatServer (TCP 127.0.0.1:50707)

### Запити клієнта (`REQ;<req_id>;<client_id>;<OP>;...`)

- `REQ;<id>;<cid>;HELLO` — реєстрація сеансу (`A`, `B`, `C` або `L1`..`L10`).
  - Відповідь: `RES;<id>;OK;HELLO` або `RES;<id>;ERR;DUPLICATE` (якщо `<cid>` уже онлайн).
- `REQ;<id>;<cid>;PROBE;<token>` — наскрізна перевірка IPC через `HistoryService`.
  - Відповідь: `RES;<id>;OK;<token>` або `RES;<id>;ERR;HELPER_ERROR`.
- `REQ;<id>;<cid>;JOIN;<room>` — вхід у кімнату (`study` або `dev`).
  - Відповідь: `RES;<id>;OK;JOINED;<room>` | `ERR;NOT_FOUND` (невідома кімната) | `ERR;DUPLICATE` (вже в кімнаті).
  - Push іншим учасникам кімнати: `EVT;JOIN;<room>;<cid>`.
- `REQ;<id>;<cid>;LEAVE;<room>` — вихід із кімнати.
  - Відповідь: `RES;<id>;OK;LEFT;<room>` | `ERR;CONFLICT` (не є учасником кімнати).
  - Push іншим учасникам кімнати: `EVT;LEAVE;<room>;<cid>`.
- `REQ;<id>;<cid>;SEND;<msg_id>;<room>;<text>` — надсилання повідомлення (`<text>` від 1 до 80 символів).
  - Відповідь: `RES;<id>;OK;SENT;<msg_id>` | `ERR;CONFLICT` (не в кімнаті) | `ERR;DUPLICATE` (`<msg_id>` вже існує) | `ERR;BAD_REQUEST` (порожній або >80 символів) | `ERR;HELPER_ERROR`.
  - Push іншим учасникам кімнати (лише після ACK від `HistoryService`): `EVT;MESSAGE;<room>;<msg_id>;<cid>;<text>`.
- `REQ;<id>;<cid>;HISTORY;<room>` — отримання історії кімнати.
  - Відповідь: `RES;<id>;OK;<m1>:<sender1>:<text1>,<m2>:<sender2>:<text2>` (або `RES;<id>;OK;EMPTY`) | `ERR;CONFLICT` (не в кімнаті) | `ERR;HELPER_ERROR`.
- `REQ;<id>;<cid>;QUIT` — коректне завершення сеансу.
  - Відповідь: `RES;<id>;OK;BYE` + розсилка `EVT;LEAVE;<room>;<cid>` усім кімнатам, де був клієнт.

### Загальні помилки валідації

- `RES;<id>;ERR;UNKNOWN_OP` — невідома команда.
- `RES;<id>;ERR;BAD_REQUEST` — неправильна кількість аргументів або некоректний формат.
- `RES;<id>;ERR;BAD_STATE` — команда надіслана до `HELLO`.

## 3. Протокол ChatServer ↔ HistoryService (`\\.\pipe\Lab7ChatHistory`)

- `PROBE;<token>` → `ACK;<token>`
- `SAVE;<timestamp>;<room>;<msg_id>;<sender>;<text>` → `ACK;<msg_id>` або `ERR;DUPLICATE`
- `GET;<room>` → `DATA;<m1>:<sender1>:<text1>,<m2>:<sender2>:<text2>` або `DATA;EMPTY`

## 4. Формат вихідних CSV-файлів

- `history.csv` (формує `HistoryService`): `timestamp;room;msg_id;sender;text`
- `journal.csv` (пише кожен процес): `timestamp;pid;role;client_id;req_or_evt_id;operation;result`
