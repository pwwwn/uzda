<div class="hero">
<p class="eyebrow">Рантайм агента</p>
<h1>Uzda</h1>
<p class="lead">Uzda читает YAML-манифесты харнессов, обращается к моделям через совместимый с OpenAI API, исполняет объявленные инструменты-команды и HTTP-запросы и записывает YAML-трейсы.</p>
<p class="actions"><a class="btn primary" href="quickstart.html">Быстрый старт</a><a class="btn" href="harness-manifest.html">Манифест харнесса</a><a class="btn" href="https://github.com/pwwwn/uzda">Исходный код</a></p>
</div>

<div class="cards">
<a class="card" href="overview.html"><h3>Обзор</h3><p>Как проходит запуск: манифест, этапы, инструменты, трейс.</p></a>
<a class="card" href="quickstart.html"><h3>Быстрый старт</h3><p>Сборка, проверка и запуск примера чата.</p></a>
<a class="card" href="harness-manifest.html"><h3>Манифест харнесса</h3><p>Все секции манифеста, поле за полем.</p></a>
<a class="card" href="cli-and-chat.html"><h3>CLI и чат</h3><p>Команды, клавиши интерактивного режима, пакетный режим.</p></a>
<a class="card" href="http-api.html"><h3>HTTP API</h3><p>Эндпоинты запуска и сеансов, прокси-режим.</p></a>
<a class="card" href="mcp.html"><h3>MCP</h3><p>Инструменты локального харнесса поверх транспортов MCP.</p></a>
<a class="card" href="traces-and-debugging.html"><h3>Трейсы и отладка</h3><p>Где лежат трейсы и как их читать.</p></a>
<a class="card" href="security.html"><h3>Безопасность</h3><p>Границы доверия и что не изолируется.</p></a>
<a class="card" href="examples.html"><h3>Примеры</h3><p>Харнессы chat, mood и file-sorter.</p></a>
<a class="card" href="development.html"><h3>Разработка</h3><p>Сборка, тесты и структура репозитория.</p></a>
</div>

## Чем Uzda не является

- Это не средство обучения моделей; Uzda не загружает и не меняет веса.
- Uzda не запускает провайдера модели: харнесс указывает на провайдера, который вы запускаете сами.
- Инструменты-команды не изолированы: они выполняются с правами процесса Uzda.
- Трейсы не гарантированно являются чистыми данными для обучения.

## Связанные проекты

Uzda развивается рядом с отдельными исполняемыми файлами, у каждого свой репозиторий:
[Ryskat](https://github.com/pwwwn/ryskat) оценивает варианты харнессов,
[Zhereb](https://github.com/pwwwn/zhereb) собирает артефакты из объявленных источников,
[Manezh](https://github.com/pwwwn/manezh) отвечает за наблюдаемость. Uzda не подключает их код.

## Состояние

Проект находится в стадии pre-release. Документация описывает текущее состояние исходного кода, а не обещание совместимости. Uzda распространяется по лицензии MIT.
