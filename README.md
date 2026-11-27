# Distributed Memory Fabric

MVP на Rust/Tokio для 64-битных Linux и Windows с 4 КиБ страницами. `dmf serve` предоставляет RAM соседям через TCP с взаимной TLS-аутентификацией. На Linux он также может обслуживать локальное устройство NBD. Локальные страницы размещаются в зарезервированной RAM. Остальные планировщик распределяет по соседям. NBD сохраняет каждую запись в предварительно выделенном файле на локальном диске, поэтому потеря удалённых узлов не лишает клиента его страниц. Для экспорта размером 512 МиБ нужен локальный файл размером 512 МиБ.

- [Архитектура и гарантии](docs/architecture.md)
- [Развёртывание на четырёх ПК](docs/deploy.md)
- [Методика и результаты замеров](docs/benchmarks.md)

## Сборка

```sh
cargo build --release --locked
cargo test --workspace --locked
target/release/dmf --help
```

VM-тест использует OpenSSL, QEMU, образ ядра Linux, соответствующие модули, BusyBox, iproute2, `wg`, компилятор C со статической libc, `cpio`, `gzip`, `mkfs.ext4` и `rg`.

```sh
bash scripts/vm-test.sh /path/to/vmlinuz /path/to/new-scratch-directory
```

VM-тест создаёт четыре сетевых пространства имён, две Ethernet-сети, маршрутизатор и туннели WireGuard. Он подключает Linux NBD, сверяет данные после остановки удалённых процессов и активирует swap только в гостевой ОС. Для ядра, отличного от запущенного на хосте, задайте `DMF_KERNEL_RELEASE`. По умолчанию VM использует KVM. При необходимости задайте `DMF_ACCEL=tcg`.

## Панель мониторинга

Для запущенного узла выполните команду с тем же адресом статуса, что в его конфигурации:

```sh
target/release/dmf dashboard --socket /run/dmf/status.sock
```

Откройте в браузере URL, который выведет команда. Панель показывает резерв и свободную память, доступность соседей, RTT, пропускную способность, сетевые ошибки и счётчики NBD. Данные обновляются каждые две секунды. При обрыве связи панель помечает последние полученные данные. Сервер слушает только `127.0.0.1`. Порт можно задать через `--port`, URL с ключом доступа генерируется на каждый запуск.

В панели **Palette** доступны Ember, Rose, Violet, Arctic и светлая Linen.
Выбранная палитра сохраняется в браузере для адреса и порта панели.

## Windows

Соберите `dmf.exe` через Rust stable с инструментами сборки MSVC и Windows SDK:

```powershell
cargo build --release --locked --bin dmf
cargo test --workspace --locked
```

Возьмите [пример конфигурации](examples/windows.toml). Подготовьте сертификат и ключ узла с DNS SAN `win.dmf.test`, подписанные CA кластера. Для нового тестового кластера сертификаты можно выпустить существующим скриптом `bash scripts/pki.sh pki win.dmf.test` в Git Bash с OpenSSL или на Linux. Скопируйте на Windows только файлы CA, сертификата и ключа узла. Пути из примера рассчитаны на запуск из корня репозитория.

```powershell
.\target\release\dmf.exe serve --config examples/windows.toml
```

В другом окне PowerShell под той же учётной записью:

```powershell
.\target\release\dmf.exe status --socket '\\.\pipe\dmf-status'
.\target\release\dmf.exe dashboard --socket '\\.\pipe\dmf-status'
```

Пример слушает только loopback. Для обмена страницами с другими компьютерами задайте LAN-адрес в `listen`, добавьте узел в конфигурацию соседа и разрешите входящий TCP на выбранном порту в брандмауэре. Windows фиксирует память через `VirtualLock`, поэтому большой `provider_mib` зависит от доступной памяти и лимита рабочего набора процесса. Windows поддерживает RAM-провайдер, мониторинг и `bench link`. Экспорт NBD, команды `attach`/`detach`, `bench block` и swap доступны на Linux.

## Модули

| Crate | Назначение |
|---|---|
| `dmf-protocol` | Фрейминг, валидация сообщений, кодирование LZ4 |
| `dmf-transport` | TLS/TCP, mDNS, сервер RAM и измерения соседей |
| `dmf-scheduler` | Выбор узла с учётом RTT, пропускной способности и свободных страниц |
| `dmf-allocator` | Локальные и удалённые страницы, поколения соединений, резервный файл |
| `dmf-nbd` | Транспорт ядра через Unix socket, ioctl, READ/WRITE/FLUSH/FUA |
| `dmf-cli` | Запуск, мониторинг, подключение NBD и бенчмарки |
