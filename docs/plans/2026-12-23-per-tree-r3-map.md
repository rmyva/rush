# R3: карта перевода данных дерева (2026-12-23)

- Дополняет `docs/plans/2026-11-15-per-tree-store-plan.md`. Задача #610 (часть #160). Кода нет.
- Всё без пометки прочитано в коде. **(вывод)** — следствие, не проверенное запуском. Ничего не запускалось.
- Пути без префикса считаются от `internal/`.
- «Общее» — `rush_store_v1.db`, «дерево» — `trees/<hash>/tree.db`.

## 0. Отправная точка (после R2)

- `store/treestore/store.go`: `Create`, `AddChild`, `Resolve`, `Open`/`Release`, `Close`. Единственные пользователи: `app/app.go` (`OpenForLayout`) и `session/service/session_update.go` (`indexTree`).
- В `tree.db` есть только `tree_store_marker`. Все данные и все запросы идут в общее.
- Один `*sql.DB` раздаётся всему: сессиям, сообщениям, истории, filetracker, разрешениям (`app/app.go`) и через `App.DB()` — batch, web и CLI.

## 1. Запросы и писатели

### 1.1 Внутри одного дерева

Таблицы с внешним ключом на `sessions`, прямо или через `batch_nodes`/`messages` (`store/db/migrater/migrations/`).

| Данные | Запросы (`store/db/sql/`) и свой SQL | Кто вызывает |
|---|---|---|
| `sessions` по id или родителю | `sessions.sql`; `call_tree_activity.sql`; обходы предков `ResolveAgentDepth`, `GetSubtreeSpent`; `SetUsage`, `SetTodos`, `RequestCancel` | `session/service` (`session.go`, `session_update.go`, `finalization_compat.go`) |
| `messages`, `pending_injects` | `messages.sql`, `pending_injects.sql`; `store/message/{message_crud,finalization,tx,usage}.go`; `session/service/session_inject.go` | агент, CLI (`sessions inject/show/...`), web |
| `files`, `read_files` | `files.sql`, `read_files.sql` | `store/history/file.go`, `store/filetracker/service.go` |
| `session_run_queue`, `orphan_call_outbox` по сессии | `run_queue.sql`, `orphan_outbox.sql` | `session/service/session_runqueue.go`, `components/finqueue` |
| `session_notices`, `wake_schedules` по владельцу | `session_notices.sql`, `wake_schedules.sql` | `session/session_notice_store.go`, `session/state/sessionwake`, `agent/runtime/batch/batchlife/{held_question,batch_cutover_facts_node}.go` |
| все `batch_*` по root или owner | `batch_*.sql`; свой SQL в `session/batch/**` | `session/batch/{sessionbatch,sessionbatchread,resume,portable}`, `agent/runtime/batch/**`, `agent/batch_*.go`, web `serve/server/ws/wswork`, REST `serve/server/rest/apibatch`, `rush batch` |
| финализация (`session_agent_*`), роли, depth | `session/batch/{findebt,finfacts,finholds,finterm}`, `session/service/components/sessguard` | агент и очередь запусков |
| `mcp_outputs` одной сессии | `session/state/mcpoutput/mcp_output.go` | инструменты MCP (`agent/coordinator_tools.go`) |
| `session_drivers` одной сессии | `session_drivers.sql` | `session/state/sessionhosts/session_driver.go`; читается внутри транзакции финализации (`finholds/finalization_facts_holds_host.go`) |

### 1.2 Через все деревья

| Запрос | Кто вызывает | После переноса нужно |
|---|---|---|
| `ListSessions`, `ListAllSessions`, `GetLastSession` | `session/service/finalization_ingress.go` (`List`, `ListAll`, `GetLast`): `sessions list/pick/grep/cost/tree/gc/reap/locks/watch/cancel`, web `ws/wsapi/sessions.go`, REST `rest/api/read.go` | сводные строки в реестре |
| `ListPendingRunQueueEntries` (join `sessions`), `ListStaleLeasedRunQueueEntries`, `CleanupExpiredLeases`, `ListPendingOrphanOutboxEntries` | `session/run/sessionrun/run_queue_lifecycle.go` (насос, периодически) | указатель «в дереве есть работа» |
| `ListDueWakeSchedules`, `NextDueWakeScheduleAt` (join `sessions`), `RecoverExpiredWakeLeases` | `agent/runtime/wakectl/wake_scheduler.go` | то же, с временем |
| `ListCandidateInterruptedAssistantSessions` | `app.recoverInterruptedTurns` через `app/apprecovery/recovery.go` | то же |
| `BatchRecoveryRoots` | `BatchRecoverDeadHost`, `BatchSweepDeadHosts` (`sessionbatch/batch_reaction.go`) | указатель (дерево, host) |
| `BatchRetentionRoots` | `sessionbatch/batch_retention.go`; из `agent/runtime/exec/drainctl/reaction_component.go` | обход деревьев |
| `ExpireDueQuestions`, `CloseSettledQuestions`, `ExpireHandoffs`/`ListExpiredHandoffs` | `app/appbatch/maintenance.go` | указатель |
| поиск `wake_only` (`sessionbatchread/batch_timeout_checkin.go`) | таймер App | указатель |
| `BatchLiveNodesForOwners`, `SessionNoticeDebtOwners`, `BatchReactionDebtOwners` | web и CLI, списком id | группировать id по дереву |
| `GetUsageBy*`, `GetToolUsage`, `GetAverageResponseTime`, `GetHourDayHeatmap`; `UsageByModelInRange`, `UsageByDayInRange` | `serve/cmd/admin/reports/stats.go`, `serve/cmd/sessions/state/sessions_cache.go` | обход деревьев |
| все строки `session_drivers` | `app/app_accessors.go: LiveSessionDrivers`, `serve/cmd/run/wtree/worktree_read.go`, `sessionhosts/session_driver.go: purgeDeadSessionDrivers` | обход деревьев с указателем |
| `PurgeSessionNoticesOlderThan`, `sessions expire/purge/gc/reap/compact/audit` (свой SQL по `sessions`) | `serve/cmd/sessions/**` | обход деревьев |
| read-only наблюдатель, открывает только общий файл | `serve/cmd/sessions/sessobs` (`list`, `status`, `watch`) | открывать деревья только на чтение |

`ListAllUserMessages` и `ListAllSessionPermissions`: производственных вызовов не найдено (есть только обёртка в `store/message/message_crud.go`).

### 1.3 Глобальные и по значению пересекающие деревья

| Что | Где | Особенность |
|---|---|---|
| `async_hosts` | `sessionhosts/host_store.go`, `app/appbatch/install.go: CompatibleWriters` | один процесс на много деревьев; `DeleteAsyncHostIfNoNodes` и `ListAsyncHostsWithNoNodes` подзапросом читают `batch_nodes` всех деревьев |
| `queue_tasks` | `serve/cmd/queue/queue.go` (свой SQL, свои `ALTER TABLE`) | без FK; остаётся в общем |
| `session_permissions` | `agent/safety/permission/permission.go` пишет с `session_id=''` | проектные гранты, общее |
| `batch_runner_checkpoints` | ключ `(host_id, runner_id)`; `sessionbatch`, `resume/adopt.go` | один Runner на все деревья процесса (`app/appbatch/install.go`, `RunnerID: uuid`) |
| номер версии файла по пути | `GetNextFileVersionByPath` без `session_id` (`store/history/file.go`) | сегодня сквозной по проекту |
| квота MCP | `SUM(total_bytes) FROM mcp_outputs` без фильтра | предел на всё хранилище |
| `session_notices.id` | `AUTOINCREMENT` | в разных файлах номера совпадут |
| уникальность `sessions.id` | id дочерней сессии равен id вызова инструмента (`createTaskSession`) | сегодня её держит PK; `AddChild` в реестре молча заменяет запись |

### 1.4 Обращения по id без сессии

Маршрутизатор не выберет файл, пока в сигнатуре нет `sessionID`/`rootID` или нет таблицы поиска:

- `message.Service`: `Get`, `Delete`, `ForceDelete`, `SetPinned`, `SetUsage` (`store/message/message_crud.go`).
- Очередь: `Renew/Ack/Nack/TerminalFail/Get` по id записи; `GetOrphanOutboxEntry`, `DrainOrphanOutboxEntry`.
- `GetWakeSchedule`, `GetSessionNotice`, `GetFile`, `DeletePendingInject`, `GetBatchEffectDecisionByID` (`resume/effect_route.go`).
- По `root_id` без владельца: `BatchStore.RootOwner`, `batchAnswerRootOwner` (`serve/cmd/admin/serverctl/queuecmd/batch_questions.go`). Нужен индекс root → дерево (в реестре его нет).

## 2. Транзакции, которые пересекут файлы

| # | Транзакция | Что пересекает | Смерть процесса посередине **(вывод)** |
|---|---|---|---|
| T1 | создание сессии: `createWithOrigin`, `createTaskSession` и др., затем `indexTree` | общее + реестр; уже сегодня два commit | сессия без записи в индексе. Повтор в `createTaskSession` (строка уже есть) индекс не восстанавливает. После переноса: сначала резерв id в реестре, потом строка в дереве |
| T2 | `batchCommitProject` → `BatchStore.Project`: все затронутые корни и checkpoint одним commit | **несколько деревьев**: после любого события `jobbatch.Engine.Apply` допускает и закрывает узлы во всех живых корнях Runner'а | часть корней записана, часть нет. После смерти процесса восстановление идёт по корням и прерывает их по одному — терпимо. Без смерти (ошибка одного файла) записанные корни уже продвинули `root_sequence`, повтор того же перехода даст `ErrBatchProjectionConflict` и runtime fault |
| T3 | переход без корней (`capacity_available`) пишет только checkpoint | нет дерева-получателя | checkpoint некуда записать; в дереве нужна своя копия строки, пустой переход пропускать |
| T4 | `ForkSessionTx` без родителя (web, `sessions fork`): читает источник и его предков (маркер credential), пишет новую сессию | дерево-источник → новое дерево | остаётся пустая или незарегистрированная папка; источник цел. Порядок: снимок источника, commit цели, регистрация. `fork --child` остаётся внутри дерева |
| T5 | `DeleteTreeGuarded`: `session_permissions`, `queue_tasks`, `messages`, `files`, `sessions` | общее + дерево; `ids` может покрывать несколько деревьев | общее очищено, сессия жива (потеряны задачи очереди), или наоборот (задача указывает на удалённую сессию, насос запустит пустую). Порядок: дерево, реестр, общее, плюс уборка сирот |
| T6 | `resume/intake.go`: `FenceOlderWritersSQL` в той же транзакции, что и режим корня | общее (`goose_db_version`) + дерево | хуже падения: в `tree.db` нет версии `20261022000001`, `UPDATE` молча изменит 0 строк, барьер пропадёт. Барьер надо ставить в общем ДО записи в дерево |
| T7 | финализация читает `session_drivers` внутри своей транзакции | общее, если драйверы уедут туда (вариант А) | проверка перестаёт быть атомарной. Драйверы держать в дереве |
| T8 | `HostStore.Close` → `DeleteAsyncHostIfNoNodes` | общее + все деревья | подзапрос в общем не видит `batch_nodes` деревьев и удаляет строку хоста с живыми узлами. Заменить на проверку по указателям работы |
| T9 | постановка любой отложенной работы (очередь, outbox, wake, долг уведомления, batch-узел) | дерево + указатель в общем | указатель после commit → работа теряется. Правило: указатель ДО commit дерева, снимать только после проверки дерева; лишний указатель безвреден |

Остаются в одном дереве **(вывод по параметрам)**: транзакции `session_inject.go`, `session_runqueue.go`, `sessguard`, `finterm`, `findebt`, `resume/*` (кроме T6), `portable/*`, `batch_delivery_store.go`, `batch_history.go`, `FireOccurrence`, `BatchReactionSetWakeZeroForOwners` (вызывается для поддерева, `agent/runtime/interrupt/cancel.go`). `ClaimDue`, `CloseSettledQuestions` и порции `purgeRetentionChunk` берут строки разных деревьев: их надо разбить по деревьям, атомарность между деревьями им не нужна. Транзакции `queue.go` трогают только `queue_tasks`.

## 3. Сосуществование `single` и `per_tree`

**Главное:** `layout` — настройка процесса (`config/model/store_options.go`), а место данных — свойство каталога. Два процесса с разными конфигами на одном каталоге не должны расходиться. **(вывод)** Поэтому: настройка решает только, где создать НОВЫЙ корень; где лежит существующий, решает долговечная запись.

| Случай | Сегодня | Правило R3 |
|---|---|---|
| сессия вне индекса (до переключения, сбой реестра, потомок такой сессии) | `AddChild` оставляет вне индекса | читать из общего |
| сессия в индексе, данные в общем (созданы R2) | так все | в `trees` нужна колонка `residency`; у записей R2 значение `shared` |
| реестр потерян или повреждён, данные в дереве | `OpenForLayout` даёт nil, работа продолжается | откат на общее недопустим: сессия «исчезнет» или создастся двойник. Отказ с явной ошибкой и `reindex` |
| процесс с `single` на каталоге с деревьями | реестр не открывается | открывать реестр, если есть `trees/tree_registry.db` |
| сборка до R2 или R2 | открывает общее, деревья игнорирует | не увидит сессии из деревьев, её `queue`, `purge`, восстановление будут работать с неполной картиной. Нужен барьер |
| сборка новее по схеме | `migrate()`: неизвестные версии без pending → открывает с предупреждением | значит, одной новой миграции мало. Действующий барьер (`99999999999999` вместо начальной версии) R2-сборки уже понимают. Нужен **новый** маркер: переименовать ещё одну строку `goose_db_version`, чтобы старая сборка получила `SchemaDivergedError` |

**Путь назад `per_tree` → `single`:**

- Переключение настройки: новые корни идут в общее, старые деревья читаются на месте. Дёшево и без потерь; смешанный режим остаётся.
- Полный возврат требует обратной команды (слияние деревьев в общее): перенумерация `session_notices.id`, проверка совпадающих `sessions.id`, проверка счётчиков строк.
- Откат из §7 плана (вернуть `.pre-split`) теряет всё, что создано после разбиения.
- Старую сборку после барьера вернуть можно только снятием маркера после полного слияния.

## 4. Нарезка R3

Условия всех задач:

- `single` ведёт себя как сегодня: `TestStoreLayoutSingleCreatesNoTreeFiles` (`serve/cmd/cli/clie2etest`) остаётся зелёным.
- До R3-9 данные переезжают только под скрытым переключателем (вопрос 1). `per_tree` остаётся режимом R2.
- e2e-тест пишется первым, идёт через бинарь CLI или сервер и падает до изменения. CI — его первый запуск.
- Близко к пределу 880 строк: `app/app.go` 878, `sessionbatch/batch_store.go` 879, `finalization_compat.go` 860, `session.go` и `session_update.go` по 854. Новый код — новыми файлами; перед каждой задачей проверять ratchet каталогов.

| Задача | Что переезжает | Файлы | e2e (сначала красный) | После |
|---|---|---|---|---|
| **R3-1. Место данных** | `residency`, полная схема в `tree_migrations` плюс страж равенства схем, резерв id до вставки, открытие реестра по факту файла, отказ вместо отката | `store/treestore/*`, `session/service/session_update.go`, `app/app.go` | со скрытым переключателем: повреждён реестр → `rush run --session <id>` отказывает и не пишет в общее (сегодня выполняется) | R2 |
| **R3-2. Простой корень в дереве** | `sessions`, `messages`, `pending_injects`, `files`, `read_files`, финализация, `session_drivers`; `sessionID` в обращениях §1.4; сводные строки для `list`/`last`; читающий пул и освобождение вместе с `db.Release` | `session/service/*`, `store/{message,history,filetracker}`, `store/treestore`, `app/app.go`, `serve/cmd/sessions/{sessobs,view}` | `rush run` без делегирования: ответ виден в `sessions show`, `sessions list`, `rush run --continue`, а в общем нет строки `messages`. Делегирование в таком дереве пока даёт явный отказ | R3-1 |
| **R3-3. Указатели работы: очередь и пробуждения** | таблица указателей в реестре; `session_run_queue`, outbox, `wake_schedules`, `session_notices`, прерванные ходы | `session/run/sessionrun`, `agent/runtime/wakectl`, `session/state/sessionwake`, `app/apprecovery` | процесс убит с поставленным wake (и с записью очереди) → новый процесс исполняет ровно один раз | R3-2 |
| **R3-4. Batch внутри дерева** | все `batch_*`, root → дерево, `Project` по деревьям с идемпотентным повтором (повтор того же `sequence` на уже записанном корне — успех), checkpoint по деревьям, барьер T6 в общем | `session/batch/**`, `agent/runtime/batch/**`, `agent/batch_*.go`, `app/appbatch` | сервер: две сессии делегируют одновременно через один Runner, обе получают результат; строки узлов в разных `tree.db` | R3-2 |
| **R3-5. Восстановление и хосты** | `async_hosts` в общем, проверка живой работы по указателям (T8), dead-host, maintenance, timeout check-in, retention | `session/state/sessionhosts`, `sessionbatch/batch_{reaction,retention}.go`, `app/appbatch/maintenance.go` | процесс убит посреди batch в двух деревьях → следующий `rush run` сообщает о прерывании в обоих; строка хоста не удалена раньше | R3-3, R3-4 |
| **R3-6. Операции через деревья** | `fork` (T4), `delete`/`DeleteTree` (T5), минимально безопасные `purge`/`expire`/`reap`/`gc` | `session/service/session_inject.go`, `session_update.go`, `serve/cmd/sessions/{live,cleanup}` | `sessions fork` из дерева открывается с полной историей; `sessions delete` не оставляет задач очереди и записей индекса | R3-2, R3-4 |
| **R3-7. Видимость по всем деревьям: сессии** | `list/pick/grep/tree/locks/watch`, web и REST список, live-драйверы | `serve/cmd/sessions/view`, `serve/server/{ws,rest}`, `app/app_accessors.go` | web и `sessions list` показывают одновременно сессию из общего и из дерева | R3-2 |
| **R3-8. Видимость: отчёты** | `stats`, `sessions cost/cache/audit`, `rush batch` по root id | `serve/cmd/admin/reports`, `serve/cmd/sessions/{report,state}` | `rush stats` суммирует оба места | R3-4, R3-7 |
| **R3-9. Включение** | `per_tree` означает перенос; барьер от старых сборок; скрытый переключатель удалён; CLI help | `config/model/store_options.go`, `store/db/migrater`, `app/app.go` | публичная настройка `per_tree`: делегирование, убийство, восстановление, `list`; открытие общего файла без поддержки нового маркера отказывает | R3-1…R3-8 |

R3-4 и R3-5 — самые крупные; перед запуском пройти проверку из «Cutting Rules» (порт не больше 12 членов). R3-7 и R3-8 перекрывают часть R4a–R4d плана: там останутся удобства и скорость, а не работоспособность.

## 5. Где план R3 неверен или неполон

| § плана | Что | По коду |
|---|---|---|
| §2.1 «транзакции дерева остаются атомарными» | один переход `jobbatch` пишет несколько корней разных деревьев | T2, T3; в плане этого нет |
| §3 вариант А для `session_drivers` | таблица имеет FK на `sessions` и читается в транзакции финализации | T7: вариант Б для драйверов, общее только для `async_hosts` и указателей |
| §3 `wake_due` | указатель нужен не только пробуждениям | §1.2: очередь, outbox, прерванные ходы, dead-host, вопросы, handoff, check-in, долги уведомлений |
| §4 перечень | пропущены | maintenance из `app/appbatch`, retention, `DeleteAsyncHostIfNoNodes`, квота MCP, версии файлов, `sessobs`, обращения по id (§1.4), root → дерево |
| §4 «fork и inject пересекают деревья» | `inject` пишет только в целевую сессию | пересекает `fork` без родителя; пропущен `DeleteTree` |
| §6 «код получает соединение дерева» | `treestore` даёт только writer, без читающего пула и связи с `db.Release`; при 32 занятых `Open` возвращает ошибку «pool is full» | R3-2; web с более чем 32 активными деревьями упрётся в предел **(вывод)** |
| §6 отдельная цепочка миграций | каждая будущая миграция общего должна повториться в дереве; `sessobs.requiredColumns` и `sessionRefClasses` (`sessions_purge.go`) знают одну схему | нужен страж равенства в R3-1 |
| «Решения R2»: источник истины общее, сбой реестра не останавливает | после переноса неверно для данных в дереве | §3 |
| §7 миграция и откат | нет защиты от старых сборок; откат теряет новые сессии | §3 |
| §8 R3 одной задачей | не сливается по частям | §4 |

## 6. Вопросы оператору

1. **Как вливать R3 по частям?**
   - Контекст: пока не переведено всё, перенос данных ломает часть команд, а тестам нужен настоящий путь.
   - Варианты: (а) скрытый переключатель (переменная окружения), `per_tree` до R3-9 остаётся как в R2; (б) `per_tree` начинает переносить сразу, с пробелами; (в) длинная общая ветка.
   - Рекомендация: (а).
2. **Что делать со старыми сборками rush на том же каталоге?**
   - Контекст: старая сборка не увидит сессии из деревьев и может чистить или восстанавливать по неполным данным.
   - Варианты: (а) при первом дереве с данными закрыть каталог для старых сборок (они откажутся открывать); (б) только предупреждать в документации.
   - Рекомендация: (а). Цена: откатиться на старую версию можно только после обратного слияния.
3. **Какой нужен путь назад?**
   - Варианты: (а) переключить настройку, старые деревья читаются на месте; (б) ещё и команда, собирающая всё обратно в один файл.
   - Рекомендация: (а) в R3, (б) вместе с `split-store` в R5.
4. **Что делать, если реестр или файл дерева недоступен?**
   - Варианты: (а) новую сессию создать в общем с предупреждением, а к сессии из дерева отказать с ошибкой; (б) отказывать всегда.
   - Рекомендация: (а).
5. **Квота на сохранённый вывод MCP** (сейчас общий предел на всё хранилище).
   - Варианты: (а) предел на дерево; (б) общий счётчик в общей базе (ещё одна запись через два файла).
   - Рекомендация: (а). Общий объём тогда ограничен только очисткой.
6. **Номера версий сохранённых файлов** (сейчас растут по пути через все сессии проекта).
   - Варианты: (а) считать внутри дерева; (б) общий счётчик.
   - Рекомендация: (а). Потребителя сквозных номеров я не искал полностью.
7. **Общий batch-исполнитель на много деревьев.**
   - Контекст: один шаг исполнителя может менять задачи нескольких деревьев; одной транзакцией это больше не записать.
   - Варианты: (а) писать по деревьям с безопасным повтором; (б) свой исполнитель на каждое дерево (предел «16 задач одновременно» станет пределом на дерево).
   - Рекомендация: (а).

## 7. Принятые решения (2026-12-23)

Приняты оркестратором по прежнему указанию оператора решать вопросы самому; оператор может изменить любое до R3-9.

| Вопрос | Решение |
|---|---|
| 1. Как вливать по частям | (а): скрытый переключатель, `per_tree` до R3-9 остаётся режимом R2 |
| 2. Старые сборки | (а): при первом дереве с данными каталог закрывается для них (не раньше R3-9) |
| 3. Путь назад | (а) в R3, обратная команда (б) вместе с `split-store` в R5 |
| 4. Реестр или дерево недоступны | (а) с уточнением: без реестра нельзя понять, где лежит названный id. Сессия, найденная в общем, работает; новая сессия с сгенерированным id создаётся в общем с предупреждением; явный id, которого в общем нет, получает отказ |
| 5. Квота MCP | (а): предел на дерево |
| 6. Номера версий файлов | (а): внутри дерева; R3-2 сначала ищет всех потребителей сквозных номеров, и при найденном вопрос открывается снова |
| 7. Общий batch-исполнитель | (а): запись по деревьям с безопасным повтором |
