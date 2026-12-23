# R3-5: нарезка «recovery, хосты, сроки и периодическая уборка» (2026-12-23)

- Задача #668. Продолжает `2026-12-23-per-tree-r3-map.md` (§4, строка R3-5) и §8 «не работает до R3-5» из `…-r3-4-cut.md`.
- База baea79f82. Всё прочитано в коде, ничего не запускалось. **(вывод)** — следствие, не проверенное запуском.
- Пути от `internal/`. Всё за переключателем `RUSH_STORE_TREE_DATA`.
- Правило аренды: одна операция держит не больше одной аренды дерева.

## 1. Читатели и писатели

| Что | Где | Деревья сегодня | Часть |
|---|---|---|---|
| срок handoff | `app/appbatch/maintenance.go:169` → `session/batch/portable/expire.go` | не обходились | 1 (сделано) |
| срок вопроса, закрытие вопросов | `maintenance.go:198-200` `maintainQuestions` | обходятся (R3-4 E1) | — |
| периодический recovery мёртвого хоста | `maintenance.go:149-152` `BatchRecoverPass`; `sessionbatch/batch_pull.go:521,604` | только общее | 2 |
| recovery по своей сессии | `agent/agent_tool.go:232`; `session/service/routed/batch.go` `BatchRecoverOwnerScope` | маршрутизирован | — |
| timeout check-in (`wake_only`) | `app/appbatch/install.go:651`; `sessionbatchread/batch_timeout_checkin.go:212,264,286` | только общее | 3 |
| retention и checkpoint | `sessionbatch/batch_retention.go:30,57,134,151,254`; `agent/runtime/exec/drainctl/reaction_component.go:383`; `serve/cmd/sessions/report/batch/sessions_batch_act.go:119` | только общее | 4 |
| метки драйверов | `session/state/sessionhosts/session_driver.go:209`; читатель `routed/batch_live.go` `SessionDriverRows` | читаются; чистки мёртвых нет нигде | решение 1 |
| строки `async_hosts` | `sessionhosts/host_store.go:44,142`; `host_lock.go` `Close` | подзапрос видит только общее | не нужна (§4.3) |

## 2. Части по порядку

Порт — то, что часть берёт у остального кода.

### 1. Срок handoff в деревьях (сделано)

- Поведение: брошенный на неделю приостановленный batch останавливается, `batch show` перестаёт показывать handoff. Работает при старте любого rush с batch-runtime и раз в минуту в живом процессе.
- Файлы: `store/treestore/roots.go`, `session/service/routed/batch_live.go`, `app/appbatch/maintenance.go`.
- Порт (4): `ReadTreesAfter`, `EachTreeWriterAfter`, `portable.ExpireHandoffs`, `AsyncDataRetentionAge`.
- Обход: у деревьев свой бюджет прохода; следующий проход начинает со следующего дерева.
- e2e: `treee2etest/handoff_test.go` `TestUnclaimedHandoffExpiresInTree`.
- Риск: стартовый проход синхронный и стал длиннее ещё на один бюджет (до 1 с) при многих деревьях.

### 2. Периодический recovery деревьев

- Поведение: убитый `rush run` с живым batch — узлы в дереве становятся `interrupted` (durable — handoff) без повторного запуска этой сессии.
- Файлы: `app/appbatch/maintenance.go`, `treee2etest/recovery_test.go`.
- Порт (5): `EachTreeWriterAfter`, `session.NewBatchStore`, `BatchRecoverPass`, `BatchSharedHostProbe`, `BatchRecoveryLimits`.
- Одна проба хоста на проход, не на дерево: обернуть probe кэшем.
- e2e: убить процесс с живым batch, запустить другую сессию, проверить узлы дерева.
- Риск: `RecoverPortableRootTx` пишет handoff в дерево; барьер старых сборок должен уже стоять в общем (T6 карты).

### 3. Timeout check-in

- Поведение: `wake_only` у узла из дерева даёт уведомление и будит сессию.
- Файлы: `sessionbatchread/batch_timeout_checkin.go`, `app/appbatch/install.go` (860 строк, предел 880), `treee2etest/checkin_test.go`.
- Порт (4): `EachTreeWriterAfter`, `ScanOnce`, `SetWakeFunc`, поле обхода на сканере.
- e2e: держащаяся программа с `wake_only`, уведомление в дереве и ход по нему.
- Риск: у дерева один writer: страницу дочитать и закрыть до транзакции.

### 4. Retention деревьев

- Поведение: старые завершённые batch удаляются из дерева; `sessions gc --jobs-older-than` их считает.
- Файлы: `routed/batch.go`, `sessions_batch_act.go`, место сборки `batchCutoverReactionStore`, при необходимости `treestore/rootindex.go`.
- Порт (4): `BatchCountExpired`, `BatchPurgeExpiredWithin`, `EachTreeWriterAfter`, удаление записи `root_index`.
- e2e: состарить узлы, `sessions gc --jobs-older-than`, счётчик и пустое дерево.
- Риск: `DeleteBatchRunnerCheckpointIfIdle` судит по одной базе; `PurgeSessionNoticesOlderThan` идёт вместе.

### 5. Перезапуск с открытым вопросом (после части 2)

- Поведение: после смерти процесса вопрос обычного batch закрывается, узел `interrupted`; durable вопрос остаётся отвечаемым и живёт срок handoff (часть 1).
- Файлы: ожидается только `treee2etest/recovery_test.go`; код — если тест упадёт.
- Порт (0).
- Риск: вопрос и recovery в разных шагах прохода; закрытие может отстать на один проход.

## 3. Не покрыто частью 1

- Recovery, check-in и retention деревьев (части 2–4).
- Нечитаемое дерево: только debug-лог, повтор на следующем проходе.

## 4. Что в карте неверно или неполно

1. «Срок paused batch не работает в деревьях» — только срок handoff. Срок вопроса уже обходит деревья с R3-4 E1.
2. Указатели работы для уборки не добавлены: проход открывает все деревья, регистрационной миграции не нужно. Цена — открытие каждого дерева раз в минуту.
3. **T8 не теряет работу (вывод).** Строка `async_hosts` только для показа; отсутствующий lock-файл читается как «хост мёртв» (`kit/fs/filelock/host_probe.go:54-60`), а recovery идёт по `batch_nodes.host_id`. Удаление строки при живых узлах в дереве стоит только подписи хоста в сообщениях.
4. `purgeDeadSessionDrivers` и `ListAsyncHostsWithNoNodes` не имеют производственных вызовов: мёртвые метки не чистятся и в общем, их снимает захват следующим драйвером.

## 5. Решения

| № | Вопрос | Варианты | Рекомендация |
|---|---|---|---|
| 1 | Метки драйверов мёртвых хостов | (а) не чистить; (б) добавить чистку в проход для общего и деревьев | (а): вреда не найдено, читатели проверяют живость, захват снимает метку |
