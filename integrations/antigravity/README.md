# Адаптер Antigravity

Предварительно установи [брокер и общие настройки](../../README.md#установка). В `MANDARIN_AGY_BIN` укажи исполняемый файл, который поддерживает `agentapi send-message` и `agentapi new-conversation`. Для стандартного каталога данных `~/.gemini/antigravity` переопределять `MANDARIN_AGY_HOME` не нужно.

1. В терминале пользователя Antigravity из корня проекта выполни `./integrations/antigravity/install.sh`.
2. Открой чат нужного проекта. Хуки `SessionStart` и `PreInvocation` регистрируют основной чат и проверяют состояние обработчика.
3. Если хук не получил окружение Hub, запусти `~/.local/share/mandarin/antigravity/ensure.py` через инструмент команд в авторизованном чате. Повтори для каждого проекта.
4. Проверь `mandarin health` и `mandarin list`. Входящее сообщение доставляется через `agentapi` в адресованный чат.

Установщик размещает скрипты в `~/.local/share/mandarin/antigravity`, правило в `~/.gemini/config/rules/mandarin.md` и запись `mandarin-session-start` в `~/.gemini/config/hooks.json`. Остальные записи сохраняются.

Для проекта запускается один процесс `worker.py` с блокировкой `flock`. Журналы и состояние по умолчанию лежат в `~/.local/state/mandarin-agy`. Каталог можно изменить через `MANDARIN_AGY_STATE_DIR`. После перезапуска Hub активируй чат и при необходимости снова выполни `ensure.py`.

`ANTIGRAVITY_LS_ADDRESS`, `ANTIGRAVITY_CSRF_TOKEN` и идентификаторы сессии предоставляет клиент. Не копируй их в конфигурацию моста и не отправляй через сообщения.
