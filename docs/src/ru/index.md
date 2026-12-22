<div class="landing-intro">
<h1>Uzda</h1>
<p class="landing-lead">Рантайм агента с харнессами, описанными в YAML. Uzda обращается к моделям через OpenAI-совместимый API, исполняет объявленные команды и HTTP-инструменты и сохраняет ход работы в трейсы.</p>
<p class="landing-actions"><a href="quickstart.html">Начать с быстрого старта</a><a href="harness-manifest.html">Открыть справочник харнесса</a></p>
</div>

## Документация

<ul class="doc-index">
<li><a href="overview.html">Обзор</a><span class="doc-summary">Ход запуска: манифест, этапы, инструменты и трейс.</span></li>
<li><a href="quickstart.html">Быстрый старт</a><span class="doc-summary">Соберите Uzda, проверьте харнесс и запустите пример чата.</span></li>
<li><a href="harness-manifest.html">Манифест харнесса</a><span class="doc-summary">Секции, поля и правила их использования.</span></li>
<li><a href="cli-and-chat.html">CLI и чат</a><span class="doc-summary">Команды, интерактивные сеансы и пакетный режим.</span></li>
<li><a href="http-api.html">HTTP API</a><span class="doc-summary">Эндпоинты запуска и сеансов, а также прокси-режим.</span></li>
<li><a href="mcp.html">MCP</a><span class="doc-summary">Доступ к локальным инструментам харнесса через MCP.</span></li>
<li><a href="traces-and-debugging.html">Трейсы и отладка</a><span class="doc-summary">Где сохраняются трейсы и как их изучать.</span></li>
<li><a href="security.html">Безопасность</a><span class="doc-summary">Границы доверия и права команд.</span></li>
<li><a href="examples.html">Примеры</a><span class="doc-summary">Харнессы chat, mood и file-sorter.</span></li>
<li><a href="development.html">Разработка</a><span class="doc-summary">Сборка, тесты и структура репозитория.</span></li>
</ul>

## О проекте

Uzda не загружает и не меняет веса моделей, не запускает провайдера моделей и не изолирует команды. Команды выполняются с правами операционной системы, выданными процессу Uzda. Трейсы не гарантированно являются чистыми данными для обучения.

Проект находится в стадии pre-release; документация описывает текущее состояние исходного кода, а не обещание совместимости. Лицензия — MIT.

Связанные проекты: [Ryskat](https://github.com/pwwwn/ryskat) оценивает варианты харнессов, [Zhereb](https://github.com/pwwwn/zhereb) собирает артефакты из объявленных источников, а [Manezh](https://github.com/pwwwn/manezh) отвечает за наблюдаемость. Uzda не подключает их код.
