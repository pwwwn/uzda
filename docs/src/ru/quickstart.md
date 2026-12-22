# Быстрый старт

## Требования

Установите `rustup` и используйте версию Rust из `rust-toolchain.toml` (Rust 1.99.0). Uzda не запускает провайдер модели. Пример указывает на совместимый с OpenAI API адрес `http://127.0.0.1:9931/v1` и ID модели `default`; перед запуском настройте доступный провайдер.

## Сборка и запуск

Выполняйте команды из корня репозитория Uzda:

```sh
cargo build --locked
cargo run -- validate examples/chat/harness.yaml
cargo run -- run examples/chat/harness.yaml --query 'What is the capital of Latvia?'
cargo run -- chat examples/chat/harness.yaml
```

`run` передаёт текст ответа в stdout. Если `--query` не задан, а stdin перенаправлен, Uzda читает запрос из stdin; `--query -` также читает stdin. Проверяйте код завершения: уже выведенный текст не отзывается, если последующий шаг завершился ошибкой.

## Настройка провайдера

Отредактируйте профиль модели в `examples/chat/harness.yaml`:

```yaml
models:
  - name: default
    url: http://127.0.0.1:9931/v1
    id: default
    params: {temperature: 0, reasoning: false}
```

Укажите `url`, `id` и параметры генерации, поддерживаемые вашим провайдером. Совместимость различается; Uzda ожидает потоковый режим Chat Completions, включая маркер завершения потока провайдера.

## Что дальше

- [Манифест харнесса](harness-manifest.md) — этапы и инструменты.
- [CLI и чат](cli-and-chat.md) — интерактивное управление и пакетный режим.
- [Трейсы и отладка](traces-and-debugging.md) — расположение и просмотр трейсов.
