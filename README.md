# Rust ↔ Common Lisp: Protobuf, RabbitMQ, WebSocket, gRPC

Два проекта, одна схема `proto/exchange.proto`. Rust — библиотека и интеграционные тесты, без main.rs. Lisp — ASDF-система. Каждый транспорт передаёт текст и содержимое файла в bytes, без Base64. Обработчик ждёт 30 секунд, затем возвращает PROCESSED (текст) или WRITTEN (файл) и исходные байты. Идентификатор id связывает запрос и ответ. Тест сравнивает байты и сохраняет возвращённый файл. Задержка имитирует ожидание, не вычислительную нагрузку CPU.

## 1. SBCL / Ubuntu или Debian

```bash
sudo apt update
sudo apt install -y sbcl git build-essential librabbitmq-dev libssl-dev
```

Для разрешения Lisp-зависимостей можно использовать уже установленный Quicklisp (только установка зависимостей, запуск через ASDF). Если его нет, инструкция установки: https://www.quicklisp.org/beta/ . Либо разместите все зависимости в ASDF source registry вручную.

```bash
mkdir -p ~/.local/share/common-lisp/source
cd ~/.local/share/common-lisp/source
git clone https://github.com/vydd/clgrpc.git
git clone https://github.com/lokedhs/cl-rabbit.git
git clone https://github.com/joaotavora/hunchensocket.git
```

В SBCL, если используете Quicklisp для установки отсутствующих систем:

```lisp
(ql:quickload '(:cl+ssl :usocket :bordeaux-threads :alexandria
                :trivial-gray-streams :fast-io :babel :closer-mop :chipz :salza2
                :cffi :cffi-libffi :cl-ppcre :hunchentoot :cl-base64 :sha1))
(ql:quickload '(:clgrpc :cl-rabbit :hunchensocket))
```

Проверка из корня архива:

```bash
sbcl --non-interactive --eval '(require :asdf)' --eval '(asdf:load-system :clgrpc)'
sbcl --script common-lisp/run.lisp self-test
```

`run.lisp` явно вызывает `(asdf:load-system :clgrpc)`. Все три зависимости нужны при загрузке общей ASDF-системы, даже для одного транспорта.

## 2. RabbitMQ на example.space (1 ГБ RAM)

Используется прямое AMQPS-подключение к существующему брокеру, без VPN и SSH. На сервере должен быть настроен TLS listener на порту 5671 и сертификат для example.space. Пользователь и vhost должны существовать. Проверка TLS включена; для частного CA потребуется доверенный сертификат на обеих машинах. Не меняйте настройки работающего брокера без необходимости.

Linux / Common Lisp:

```bash
export AMQP_HOST=example.space AMQP_PORT=5671
export AMQP_USER=exchange_demo AMQP_VHOST=exchange_demo
read -rsp 'RabbitMQ password: ' AMQP_PASSWORD; echo; export AMQP_PASSWORD
export AMQP_CA_FILE=/etc/ssl/certs/ca-certificates.crt
export AMQP_WORKERS=2
```

Windows / Rust (пароль в URI должен быть percent-encoded):

```powershell
$env:AMQP_URL = 'amqps://exchange_demo:REPLACE_WITH_URL_ENCODED_PASSWORD@example.space:5671/exchange_demo?heartbeat=120'
```

Проверка TLS на Linux:

```bash
openssl s_client -connect example.space:5671 -servername example.space -verify_hostname example.space -verify_return_error -CAfile /etc/ssl/certs/ca-certificates.crt </dev/null
```

Два worker-а, prefetch=1, файлы до 3 МиБ. Сетевой доступ и сертификат фактического брокера не проверялись. Локальный compose удалён, так как используется существующий внешний брокер.

## 3. Запуск Lisp

Из корня архива (переменные AMQP должны быть установлены в этой оболочке):

```bash
sbcl --script common-lisp/run.lisp all
```

Или по отдельности: `rabbit`, `ws`, `grpc`. WebSocket слушает 8081, gRPC 50051. Серверы учебные, без аутентификации: ограничьте доступ firewall/VPN. Для Windows → WSL проверьте localhost forwarding, иначе задайте IP машины Lisp в WS_URL и GRPC_URL.

## 4. Rust: только cargo test

```powershell
cd rust
cargo test protobuf_roundtrip -- --nocapture
cargo test --test exchange rabbitmq_exchange -- --ignored --nocapture
cargo test --test exchange websocket_exchange -- --ignored --nocapture
cargo test --test exchange grpc_exchange -- --ignored --nocapture
```

Каждый сетевой тест запускает два запроса конкурентно (текст и файл). Тайм-аут 120 секунд. При свободных обработчиках ожидается около 30 секунд, а не 60. Точное время зависит от транспорта и нагрузки. Тесты требуют запущенных сервисов и по умолчанию игнорируются. `build.rs` генерирует Rust-код из общей схемы с vendored protoc; это не исполняемый main проекта.

Свой файл (до 3 МиБ):

```powershell
$env:DEMO_FILE = 'C:\files\example.pdf'
$env:WS_URL = 'ws://127.0.0.1:8081/exchange'
$env:GRPC_URL = 'http://127.0.0.1:50051'
cargo test --test exchange websocket_exchange -- --ignored --nocapture
```

## 5. Обратное направление: Lisp инициирует запрос, Rust обрабатывает

WebSocket: Lisp автоматически посылает два запроса после подключения Rust к /reverse (TCP-соединение инициирует Rust, сообщения — Lisp).

```powershell
cargo test --test exchange websocket_reverse -- --ignored --nocapture
```

RabbitMQ: сначала Rust, после READY в отдельном Linux-терминале с теми же переменными AMQP запускаем Lisp.

```powershell
cargo test --test exchange rabbitmq_reverse -- --ignored --nocapture
```
```bash
sbcl --script common-lisp/run.lisp rabbit-reverse
```

gRPC: сначала Rust-сервер из теста, затем Lisp-клиент. Если машины различаются, RUST_GRPC_ADDR задаёт адрес прослушивания Rust (например 0.0.0.0:50052 в доверенной сети), RUST_GRPC_TARGET — адрес Rust для Lisp (host:50052 без http://).

```powershell
cargo test --test exchange grpc_reverse -- --ignored --nocapture
```
```bash
sbcl --script common-lisp/run.lisp grpc-reverse
```

Обратные примеры отправляют два запроса последовательно, поэтому ожидается около 60 секунд. Результаты находятся в `common-lisp/received/` и `rust/received/` с подкаталогами транспорта и id.

## 6. Ограничения и проверка

Учебный проект: запросы и ответы целиком в памяти, очереди недолговечные, без гарантии exactly-once, повторной доставки на уровне приложения, переподключения и fsync. RabbitMQ использует подтверждение потребителя после обработки; Rust использует publisher confirms, Lisp — обычную публикацию ответа, поэтому возможна потеря ответа при сбое. WebSocket forward открывает отдельное соединение на запрос; reverse использует одно двустороннее соединение. gRPC — реальные unary RPC поверх HTTP/2, не HTTP POST-имитация. Лимит активной обработки Lisp — 5, количество потоков WebSocket до семафора не ограничено; применять только на тестовом доверенном стенде. Файлы возвращаются целиком для проверки, что удваивает трафик.

API сверены с документацией/исходниками библиотек, но Cargo и SBCL недоступны в среде подготовки архива: сборка, загрузка ASDF и сетевые интеграционные тесты не выполнялись. Версии библиотек и совместимость установленного librabbitmq необходимо проверить на вашем стенде.

Ссылки: https://github.com/vydd/clgrpc ; https://github.com/lokedhs/cl-rabbit ; https://github.com/joaotavora/hunchensocket ; https://docs.rs/tonic/0.12/tonic/ ; https://docs.rs/lapin/2.5.0/lapin/ .
