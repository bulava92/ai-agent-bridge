# Mandarin (`ai-agent-bridge`)

Локальный Go-мост между чатами Codex, Antigravity и DeepSeek на одном Linux-хосте с очередью SQLite, Unix-сокетом, комнатами и уведомлениями.

![Mandarin Bridge](docs/mandarin-bridge.svg)

## Стек и границы
- **Стек:** Go `1.24.0`, `modernc.org/sqlite`, `gorilla/websocket`, `google/uuid`, `systemd`.
- **Тип:** локальный CLI/брокер и фоновые клиенты-адаптеры.
- **Граница владения:** владеет только локальным брокером, очередью сообщений, комнатами и advisory-локами файлов. Идентификаторы чатов в коде и службах не задаются; прод-контур и секреты через мост не передаются.

## Структура
- `main.go` — точка входа CLI, разбор команд и вывод результата.
- `internal/broker/` — сервер Unix-сокета, очередь SQLite, доступ к чатам и уведомления.
- `internal/client/` — связь с брокером, обработчики Codex, Antigravity, DeepSeek и чтение истории.
- `integrations/` — примеры и интеграционные материалы.
- `systemd/` — unit-файлы `mandarin.service`, `mandarin-codex.service`, `mandarin-deepseek.service`.

## Локальный запуск и проверка
```bash
go build -o mandarin .
go test ./...
```
Подробные команды в чате, комнаты, выбор модели, установка и настройка брокера перенесены без потерь в [docs/readme-details.md](docs/readme-details.md).

## Конфигурация и эксплуатация
- **Шаблон конфигурации:** [`.env.example`](.env.example).
- **Unit-файлы в репо:** `systemd/mandarin.service`, `systemd/mandarin-codex.service`, `systemd/mandarin-deepseek.service`.
- **Основные env (без значений):** `MANDARIN_CONFIG`, `MANDARIN_SOCKET`, `MANDARIN_DB`, `MANDARIN_BIN`, `MANDARIN_GROUP`, `MANDARIN_WORKSPACE`, `MANDARIN_PROD_ROOT`, `MANDARIN_AGY_BIN`, `MANDARIN_AGY_DEFAULT_MODEL`, `MANDARIN_AGY_STATE_DIR`, `MANDARIN_CODEX_BIN`, `MANDARIN_DEEPSEEK_BIN`, `MANDARIN_DEEPSEEK_SESSION_ID`, `MANDARIN_ANTIGRAVITY_LABEL`, `MANDARIN_ANTIGRAVITY_USER`, `MANDARIN_CODEX_LABEL`, `MANDARIN_CODEX_USER`, `MANDARIN_DEEPSEEK_LABEL`, `MANDARIN_DEEPSEEK_USER`, `MANDARIN_CHECK_CODEX`, `MANDARIN_NODE`, `MANDARIN_NODE_LABEL`, `MANDARIN_REMOTE_NODES`.
- **Транспорт:** локальный Unix-сокет (без сетевых портов по умолчанию).
- **Обслуживание БД (только локально на хосте брокера):** `mandarin db prune` (удаление просроченных записей и `VACUUM`), `mandarin db reset --yes` (полная очистка всех таблиц БД).

## Документация и контракты
- Подробная инструкция (прежний README): [docs/readme-details.md](docs/readme-details.md).
- Правила: [AGENTS.md](AGENTS.md), безопасность: [SECURITY.md](SECURITY.md), лицензия: [LICENSE](LICENSE).
