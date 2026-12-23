# R3-3: нарезка «указатели работы: очередь и пробуждения» (2026-12-23)

- Задача #642. Продолжает `2026-12-23-per-tree-r3-map.md` (§4, строка R3-3; §8) и §8 `2026-11-15-per-tree-store-plan.md`.
- База 498c738b0. Всё прочитано в коде, ничего не запускалось. **(вывод)** — следствие, не проверенное запуском.
- Пути от `internal/`. «Общее» — `rush_store_v1.db`, «дерево» — `trees/<hash>/tree.db`, «реестр» — `trees/tree_registry.db`.
- Всё за переключателем `RUSH_STORE_TREE_DATA`. При выключенном переключателе ни одна часть не меняет поведения.

## 1. Что в карте неверно или неполно

1. **Протокол T9 («указатель до commit, снимать после проверки дерева») теряет работу.** Порядок: писатель ставит указатель; сборщик читает дерево (пусто) и снимает указатель; писатель делает commit. Работа в дереве есть, указателя нет. Нужна взаимная блокировка писателя и сборщика (§3.2).
2. **§8.1 «каждый рабочий инструмент идёт через batch» не распространяется на wake-инструменты.** `wakein`, `wakeon`, `loop`, `wake_cancel`, `wake_list` — управляющие и в batch не заворачиваются (`agent/batch_install_bridge.go:195-218`). Но отказ части C запрещает **все** инструменты (`agent/runtime/policy/toolwrap/tool_decorators.go:395-408`, `agent/provider/cliprovider/clipmcp/mcpserver.go:188`). Поэтому сессия из дерева сегодня не может поставить wake, и e2e R3-3 из §4 написать нечем (решение 1).
3. **Пропущен писатель, уже достижимый после R3-2.** Финальная запись обычного ответа идёт через общий `BatchStore`: `agent/agent_turn_step.go:782-787` → `session/batch/sessionbatch/batch_reaction.go:288-312`. `GetMessage` в общем не находит сообщение дерева и возвращает `errBatchReactionMessageGone`. Тот же путь у вопроса агента (`agent/runtime/exec/turnstep/turn_failure.go:475-488`, там есть откат на `Update`). **(вывод)**: finish обычного ответа в дереве не записывается, `finished_at` остаётся NULL, а долг реакции никогда не снимается. E2E `TestStoreTreeDataRunsTurnInTree` этого не проверяет (`finished_at` он не читает). Для R3-3 это блокер: восстановление прерванных ходов пометит такой ответ «Process restarted», а wake будет запускать платные ходы повторно.
4. **Пропущен отказ в исполнении очереди.** Насос для каждой записи зовёт `RebuildSessionAgentCall` (`app/app.go:64-83`, `agent/agent_options.go:489-490`) → `RestoreAgentFinalizationQueue` (`agent/runtime/batch/batchcore/finalize/queue.go:89-98`), а `routed` отклоняет этот метод для сессии из дерева (`session/service/routed/refused.go`). Без маршрута ни одна запись очереди дерева не исполнится.
5. **`sessions cancel` молча не отменяет wake.** `cancelWakeSchedules` (`serve/cmd/sessions/live/sessions_cancel.go:123-133`) пишет в общее: 0 строк без ошибки.
6. **Указатель «долг уведомления» (§1.2) не нужен.** Читатели долга берут список id (`SessionNoticeDebtOwners`, `BatchReactionDebtOwners`); стартового обхода всех долгов нет. Уведомление, оставшееся `pending` после падения, доставляется ходом этой сессии — так же, как сегодня.
7. **Кеш подготовленных запросов batch ключуется по `*sql.DB`** (`store/db/pda_batch_prepare.go`, `pdaBatchStmtsByDB`) и снимается только через `ReleaseConn`. Пул деревьев закрывает дескрипторы напрямую (`store/treestore/pool.go`, `Conns.close`). Как только `BatchStore` начнёт работать с деревом, каждое вытеснение оставит запись кеша.
8. **Список файлов R3-3 в §4 неполон:** нужны также `session/service/routed`, `store/message`, `agent/runtime/batch/batchlife`, `session` (notice store), `session/state/sessionhosts`, `toolwrap`, `clipmcp`, `serve/cmd/sessions`.
9. **§8.5:** пакета `treee2etest` нет — тесты R3-2 легли в `serve/cmd/cli/clie2etest/project_store_e2e_test.go` (817 строк из 880; в каталоге 21 файл из 21). `app/app_lifecycle.go` — 882 строки, уже выше порога дорожки 880.

## 2. Читатели и писатели

Колонка «Часть» — из §5.

### 2.1 `session_run_queue`

| Операция | Где | Вызывающие | Часть |
|---|---|---|---|
| постановка | `session/service/session_runqueue.go:242` | `agent/runtime/interrupt/send.go`, `agent/runtime/exec/sessionowner/restart_orphaned.go`, `agent/runtime/batch/batchcore/finalize/queue.go:106` | B |
| постановка из inject | `session/service/session_inject.go:286` (`ConsumeInterruptInjectAndEnqueue`), `:406` (`ReconcileInterruptInjectEnqueue`) | `agent/runtime/interrupt/tick.go:205` | B |
| постановка при перекладке из outbox | `session_runqueue.go:699` | `session/run/sessionrun/run_queue_lifecycle.go` | B |
| постановка в транзакции финализации | `session/service/finalization_compat.go:289` | финализация | R3-4 (для дерева отклоняется) |
| lease | `session_runqueue.go:272` | `run_queue_admission.go:564,622`, `run_queue_drain_session.go:217` | B |
| renew / ack / nack / terminal fail (**только по id записи**) | `session_runqueue.go:363,378,393,415,433` | `run_queue_entry_exec.go:206,217,519,677,721,738,757,774,783`, `run_queue_admission.go:585,605,658`, `run_queue_drain_session.go:262,304,341` | B |
| список pending (все сессии) | `session_runqueue.go:452` | `run_queue_lifecycle.go:206` | B |
| очистка истёкших lease (все сессии) | `session_runqueue.go:504` | `run_queue_lifecycle.go:181` | B |
| по id / по сессии | `:470`, `:484` | `run_queue_drain_session.go:567`, `app/apprun/gates.go:501` через `DrainSessionNow` | B |
| `ListStaleLeasedRunQueueEntries` | `:494` | производственных вызовов в насосе не найдено | B (только маршрут) |
| очистка при остановке | `session/service/session_update.go:841` | `serve/cmd/sessions/cleanup/sessions_stop_purge.go:29` | B |
| служебные строки `acked` (требования запуска и credential) | `session/service/components/requirements/*` | создание и ход | уже маршрутизируются (R3-2) |
| восстановление финализации записи | `finalization_compat.go:538` | `finalize/queue.go:98` | B (для непривязанной записи) |
| классификатор purge | `serve/cmd/sessions/live/locks/sessions_purge.go:290` | `sessions purge` | R3-6 |

### 2.2 `orphan_call_outbox`

| Операция | Где | Вызывающие | Часть |
|---|---|---|---|
| запись | `session_runqueue.go:549,614` | `sessionowner/restart_orphaned.go:281` | B |
| список pending (все) | `:673` | `run_queue_lifecycle.go` (`drainOrphanOutbox`, каждые 15 с) | B |
| по id, перекладка, учёт неудачи (**по id**) | `:678,699,809` | там же | B |

### 2.3 `wake_schedules`

| Операция | Где (`session/state/sessionwake`) | Вызывающие | Часть |
|---|---|---|---|
| создать | `wake_schedule_store.go:157` | `agent/runtime/wakectl/wake_tools.go:75,99,127`, `agent/agentic_fetch_tool.go:639` | C |
| список, счётчик | `:199,205` | `wakectl` (инструменты, once/loop фильтры), `serve/server/ws/wswork/wake.go` | C |
| отмена | `:213,222,244` | инструмент `wake_cancel`, web, `sessions_cancel.go:128` | C |
| claim (все сессии) | `:259` | `wake_scheduler.go` `fireDue` | C |
| fire (**по id**) | `wake_schedule_fire.go:62`; в той же транзакции вставляет уведомление `wake_fired` | там же | C |
| восстановить lease, следующий срок (все) | `wake_schedule_store.go:313,328` | `wake_scheduler.go` `run`, `nextWait` | C |
| once по списку id | `OpenOnceWakeSchedulesForOwners` | `app/app_accessors.go:560` | C |
| отмена при reset / delete владельца | `session/batch/sessionbatch/{batch_delivery_store,batch_history}.go` | reset отклоняется для дерева | R3-6 |
| read-only наблюдатель | `app/app.go:877` | `sessions list/status/watch` | R3-7 |

### 2.4 `session_notices`

Для сессии из дерева без инструментов batch достижимы только `wake_fired`, `reaction_chain` и `wake_failed`. Уведомления supervision, bg-shell, timeout и вопросы требуют batch (R3-4).

| Операция | Где | Часть |
|---|---|---|
| вставка `wake_fired` | `sessionwake/wake_schedule_fire.go` (`insertWakeFiredNotice`) | C |
| вставка `reaction_chain` | `agent/runtime/exec/drainctl/reaction_component.go` (`ChainGuardMarker`) → `session/session_notice_store.go:566` | C |
| вставка `wake_failed`, закрытие долга по неудаче | `sessionbatch/batch_reaction.go` (около `:379`) через `SettleReactedFailedWithMarker` | C |
| доставка в историю | `agent/coordinator_summarize.go:718-746` → `batchlife/batch_cutover_facts_node.go:540` (свой SQL на `writer`) | C |
| долг: выбранный, видимый, pending, сводка, попытки | 20 методов `BatchCutoverFacts` (`agent/runtime/contract/agentcall/batch_facts.go`), реализация `batchlife/batch_cutover_facts_node.go` | C |
| отметка «отреагировано» | `batch_reaction.go:288`; вызывающие `agent_turn_step.go:786`, `turn_failure.go:475` | **A** |
| `wake=0` при остановке | `batch_reaction.go` (около `:572`), `agent/runtime/interrupt/cancel.go` | C |
| статус и web | `serve/server/ws/wswork/livework.go`, `serve/cmd/sessions/sesskit/status.go:114` | R3-7 |
| чтения вопроса | `app/app_run_async_wait.go:731`, `app/appbatch/local_questions.go:361`, `serve/cmd/admin/serverctl/queuecmd/batch_questions.go:272` | R3-4 |
| rerun, reset, delete | `sessionbatch/{batch_history,batch_delivery_store}.go` | отклоняются для дерева |
| retention | `PurgeSessionNoticesOlderThan` | R3-5 |

### 2.5 Прерванные ходы

| Операция | Где | Часть |
|---|---|---|
| кандидаты (все сессии) | `store/message/tx.go:73`, SQL `ListCandidateInterruptedAssistantSessions` | D |
| чтение кандидата | `app/apprecovery/recovery.go:216` (`Messages.Get`, уже маршрутизируется) | — |
| штамп | `store/message/tx.go:98` (сегодня `refuse`) | D |
| запуск обхода | `app/app.go:574` | — |
| появление кандидата | `store/message/message_crud.go:157` (`Create` сообщения assistant) | D |

### 2.6 `session_drivers`

| Операция | Где | Часть |
|---|---|---|
| claim, release, проверка | `session/state/sessionhosts/session_driver.go:94-200`; обёртка отказа `drainctl/reaction_component.go:86-110` | E |
| чужой живой драйвер | `agent/batch_runtime.go:276-300`, `batchflow/batch_glue.go:142`, `drainctl/turn_arbiter.go:330` | E |
| удалить все драйверы хоста, чистка мёртвых | `host_store.go:122`, `session_driver.go:204-220` | не переносится (§3.3) |
| все живые драйверы | `app/app_accessors.go:710` | R3-7 |
| удаление worktree | `serve/cmd/run/wtree/worktree_read.go:261` | уже обходит деревья (R3-2), join остаётся внутри одной базы |
| чтение в транзакции финализации | `session/batch/finholds/finalization_facts_holds_host.go:58` | R3-4 |

## 3. Где лежат данные и что в реестре

### 3.1 Разделение

| Дерево | Реестр | Общее |
|---|---|---|
| `session_run_queue`, `orphan_call_outbox`, `wake_schedules`, `session_notices`, `session_drivers`, незаконченные ответы | `tree_work(tree_id TEXT, kind TEXT, PRIMARY KEY(tree_id, kind))`, `kind` ∈ `queue`, `outbox`, `wake`, `turn` | `async_hosts` |

Указатель — только флаг «в дереве может быть работа такого вида». Срока и `workspace_root` в нём нет: фильтр владения по workspace уже сделан join с `sessions` внутри той же базы, а деревьев с активным wake мало. Планировщик открывает их не реже раза в минуту (`wakectl/wake_scheduler.go`, `wakeSchedulerMaxWait`).

Новая миграция только в `store/treestore/registry_migrations`. Схема дерева не меняется (все пять таблиц уже есть, `tree_migrations/20261223000001_tree_schema.sql:103-160`).

### 3.2 Протокол указателя

Для каждого дерева — файловая блокировка `trees/<hash>/work.lock` (`kit/fs/filelock`, берётся с дедлайном через `AcquireFileLockContext`).

1. **Писатель** (`WithWork`): блокировка → upsert указателя → запись в дерево своим обычным методом и его транзакцией → снять блокировку.
2. **Сборщик** (`SettleWork`): блокировка → проверка в дереве, осталась ли работа → удалить указатель → снять блокировку.
3. Порядок захвата: файловая блокировка → аренда пула → транзакция дерева → реестр. Блокировку не берут, держа аренду; не держат через ход.
4. Реестр не записался → работа не принимается (ошибка вызывающему).

Условие «работа есть»: `queue` — строки `pending` или `leased` (служебные `acked` не считаются); `outbox` — `pending`; `wake` — `state='active'`; `turn` — непустой запрос кандидатов.

### 3.3 Межфайловые транзакции и что оставляет падение

| Шаг | Пересекает | Падение посередине **(вывод)** |
|---|---|---|
| постановка (очередь, outbox, wake) | реестр, затем дерево | лишний указатель; сборщик снимет |
| перекладка outbox → очередь | реестр (`queue`), затем одна транзакция дерева | то же |
| claim и fire wake, уведомление | только дерево (одна транзакция, как сегодня) | lease истекает, повторный claim; дубля нет |
| начало ответа assistant | реестр (`turn`), затем дерево | лишний указатель |
| снятие указателя | дерево (чтение), реестр | указатель остаётся; снимется позже |
| claim драйвера | `async_hosts` в общем, затем строка в дереве | строка хоста без драйвера — безвредно |
| выход хоста (`HostStore.Close`) | удаляет драйверы только в общем | в дереве остаётся маркер мёртвого хоста; он перехватывается следующим claim (`session_driver.go:127-137`). Указателя для драйверов нет |

Реестр потерян — прежнее правило: отказ (`residency.go`). Команды `reindex` ещё нет; когда появится, она обязана восстановить и `tree_work`. Переносить старые строки не нужно: до R3-3 работа в дереве не создаётся. Исключение — незаконченные ответы из §1.3, они есть только под скрытым переключателем.

### 3.4 Маршрут обращений по id записи

`Renew/Ack/Nack/TerminalFail/Get`, outbox по id и `FireOccurrence` не получают сессию. `routed` (и wake store) запоминают `id → sessionID` при `Lease`, при листинге outbox и при `ClaimDue`, удаляют при ack, terminal fail, перекладке и fire. Все эти вызовы идут в том же процессе после получения записи. Неизвестный id идёт в общее, как сегодня: для записи дерева это «lease потерян», без порчи данных. Сигнатуры не меняются (решение 4).

## 4. Общие правила частей

- E2E идёт первым коммитом, через бинарь `rush`, с поддельным HTTP-провайдером (как `layoutModel`). Строки в базу тест не вставляет: запись создаёт настоящий производитель. Тест только читает дерево и реестр.
- Первый запуск — CI. Для каждого теста назвать одну строку, поломка которой делает его красным.
- Каждая часть проходит probe в CI одна, сразу после commit; следующая часть поверх неё не начинается, пока probe не зелёный. Перед probe запускаются `.githooks/check_*.sh`.
- Дефекты из §1, найденные только чтением (пункты 3–5), считаются доказанными, когда новый тест в probe падает без исправления.
- «Убить процесс» — по PID своего дочернего процесса.
- Одна операция — одна аренда; обход деревьев — по одному.
- Дерево, которое не читается, насос и планировщик пропускают с предупреждением; остальные деревья и общее обслуживаются.
- Порт — то, что часть берёт у остального кода; не больше 12 членов.

## 5. Части по порядку

Всего пять: A → B → C → D → E. D не зависит от B и C и может идти параллельно с C после B, но делит с ней `app`.

### A. Финальная запись ответа и место для тестов

- **Что.** Отметка реакции идёт в базу сессии: `StoreFor(ctx, owner)` возвращает `BatchStore` поверх дерева (`NewBatchStoreWithReader`, `batch_store.go:63`). При закрытии дерева снимается кеш подготовленных запросов. Общие помощники e2e (`newLayoutFixture`, `runCLIProcess`, `sharedRows`, `inTree`) переезжают из тестов `clie2etest` в `cmdtest`; новый пакет `treee2etest` со своим `TestMain`.
- **Файлы.** `agent/runtime/batch/batchlife/facts_routed.go` (новый); правки строк на месте `agent/agent_turn_step.go`, `agent/reaction_component.go`, `agent/agent_turn_stream.go`; `store/treestore/pool.go`; `store/db/pda_batch_prepare.go` (экспорт снятия кеша); `app/app_lifecycle.go` (строка `:191`, без роста); `session/service/routed/routed.go` (`Trees()`); `serve/cmd/cli/cmdtest`, `serve/cmd/cli/treee2etest`.
- **Порт (6).** `treestore.Store.Route`, `.Reserving`, `.Unavailable`; `session.NewBatchStoreWithReader`; `db.DropBatchStmts`; `routed.Service.Trees`.
- **E2E (сначала красный).** `rush run --session moved "hello"` в дерево; в `tree.db` у каждого сообщения assistant `finished_at` не NULL и нет finish с ошибкой. Затем второй `rush run` после 30 с (порог `recovery.go`, `orphanAgeThreshold`) не добавляет «Process restarted».
- **Если тест сразу зелёный,** вывод §1.3 неверен: сначала выяснить, кто пишет finish, и лишь потом решать, нужен ли маршрут для finish (для долга реакции он нужен в любом случае).
- **Отклоняется до следующих частей:** всё, что отклоняет R3-2.

### B. Указатели, очередь, outbox

- **Что.** `tree_work`, `WithWork`/`SettleWork`/`WorkTrees`; маршрут всех методов §2.1 и §2.2; списки = общее + деревья с указателем, порядок по `created_at`; `RestoreAgentFinalizationQueue` маршрутизируется для непривязанной записи; снимаются отказы `inject --interrupt` (`routed/writes.go`, `serve/cmd/sessions/live/sessions_inject.go:399-405`) и постановки. `PurgeQueuedWorkForSession` маршрутизируется.
- **Файлы.** `store/treestore/work.go` (+ тест), `registry_migrations/<дата>_work.sql`; `session/service/routed/queue.go` (новый), `refused.go`, `writes.go`; `serve/cmd/sessions/live/sessions_inject.go`; `session/run/sessionrun` — без изменений (насос получает `routed` через `app.Sessions`, `app/app.go:699-700`).
- **Порт (8).** `treestore`: `Route`, `WithWork`, `SettleWork`, `WorkTrees`, `Resolve`; `coresession.OnHandles`; `coresession.Service` (обёртываемый); `coresession.Handles`.
- **E2E (сначала красный).** `rush run` с провайдером, который держит первый ответ; из второго процесса `sessions inject moved -m INJECTED --interrupt` (сегодня отказ); провайдер держит запрос с INJECTED; в `tree.db` строка очереди, в реестре указатель, в общем ни строки; процесс убит. Ждать дольше `RunQueueLeaseTTL` (30 с, `run_queue_pump.go:50`). Новый `rush run --session moved "next"`: запрос с INJECTED приходит провайдеру ровно один раз, строка очереди исчезает, указатель снят. Третий запуск не исполняет её снова.
- **Оговорка.** Гарантия очереди — «не меньше раза»: падение после ответа провайдера и до ack повторяет ход и сегодня. R3-3 этого не меняет. Если повтор после убитой попытки сегодня закрывается как `ErrCallAlreadyAttempted`, тест фиксирует это поведение, а не переписывает его.
- **Юнит-тесты.** Гонка писателя и сборщика из §1.1 (тест падает без блокировки); перекладка outbox в дереве (через e2e недостижима без отказа постановки).

### C. Wake и уведомления

- **Что.** Разрешить пять wake-инструментов в сессии из дерева (оба отказа). Wake store: маршрут по владельцу, обход деревьев для claim/next/recover. Notice store и `BatchCutoverFacts`: маршрут по владельцу (`facts_routed.go` реализует весь интерфейс, `LiveScopeForOwners` группирует id по деревьям). `sessions cancel` отменяет wake в дереве.
- **Файлы.** `session/state/sessionwake/routed.go` (новый), `wake_schedule_store.go`; `session/session_notice_store.go` (на месте, файлов в `session/` не добавлять); `batchlife/facts_routed.go`; `toolwrap/tool_decorators.go`, `clipmcp/mcpserver.go`; `app/app.go:493` (правка строки); `app/app_lifecycle.go` (без роста); `agent/runtime/interrupt/cancel.go`.
- `session/batch/sessionbatch` не меняется: каталог в ratchet (49), `batch_reaction.go` — 880 строк.
- **Порт (10).** `treestore`: `Route`, `WithWork`, `SettleWork`, `WorkTrees`; `sessionwake.WakeScheduleStore`; `session.NewSessionNoticeStore`; `session.NewBatchStoreWithReader`; `session.NewBatchLiveReader`; `agentcall.BatchCutoverFacts` (реализуемый); `routed.Service.Trees`.
- **E2E (сначала красный).** Модель зовёт `wakein` на 6 с (минимум 5 с, `wake_schedule_store.go:36`); `rush run` ждёт; тест видит строку `active` в `tree.db` и указатель; процесс убит. После срока новый `rush run --session moved "next"`: в истории ровно одно уведомление «Wake … fired», расписание `done`, `occurrence` 1, уведомление `reacted=1`, указатель снят; третий запуск не добавляет ни уведомления, ни хода по нему. Второй тест: `sessions cancel moved` переводит wake в `cancelled` в дереве.
- **Если убить между claim и fire,** повтор возможен только после `WakeLeaseTTL` (5 минут): это юнит-тест с подменными часами, не e2e.

### D. Прерванные ходы

- **Что.** `Create` сообщения assistant идёт через `WithWork(turn)`; список кандидатов = общее + деревья с указателем `turn`; `StampInterruptedAssistantIfStillLast` маршрутизируется; после обхода — `SettleWork(turn)`.
- **Файлы.** `store/message/{message.go,message_crud.go,tx.go}` (только правки, новых файлов нет: каталог 26 = запись ratchet); `app/apprecovery` не меняется.
- **Порт (4).** `treestore`: `Route`, `WithWork`, `SettleWork`, `WorkTrees`.
- **E2E (сначала красный).** Провайдер отдаёт часть потока и замирает; процесс убит; через 30 с новый `rush run --session other "hi"`: в дереве `moved` ответ получил finish «Process restarted», указатель `turn` снят; в общем ничего нет.
- **Бюджет.** Обход ограничен 10 с (`recovery.go:81`): деревья читаются по одному, дерево с ошибкой пропускается.

### E. Драйверы долга реакции

- **Что.** `ClaimSessionDriver`, `Release`, `Ready`, чтение чужого драйвера — в базе сессии; `MarkersFor` перестаёт отдавать `ErrDriverMarkerUnavailable` для дерева.
- **Файлы.** `session/state/sessionhosts/session_driver.go`; `agent/runtime/exec/drainctl/reaction_component.go` (убрать `treeMarkers`); `agent/batch_runtime.go` (на месте).
- **Порт (4).** `treestore`: `Route`, `RouteRead`; `db.New`; регистрация хоста `HostStore` (`async_hosts` в общем).
- **E2E (сначала красный).** Пока `rush run` сессии из дерева ждёт wake, в `tree.db` есть строка `session_drivers`; второй `rush run --session moved` отказывает с «driven elsewhere» (сегодня — занятость блокировки после предупреждения о недоступном маркере). После выхода первого строки нет.
- `LiveSessionDrivers` по всем деревьям остаётся в R3-7.

## 6. Пределы файлов и каталогов

| Место | Сейчас | Правило |
|---|---|---|
| `store/treestore` | 7 исходников, 13 файлов | + `work.go` и тест |
| `session/service/routed` | 5 исходников, 6 файлов | + `queue.go` и тесты, файлы до 880 |
| `session/service` | 27 файлов = ratchet; `session.go` 865, `session_update.go` 876, `finalization_compat.go` 875 | не трогать |
| `session` | 1 исходник, 32 файла = ratchet | файлов не добавлять; `session_notice_store.go` 707 |
| `session/batch/sessionbatch` | 49 = ratchet; `batch_reaction.go` 880, `batch_store.go` 879 | не трогать |
| `session/state/sessionwake` | 4 исходника, 8 файлов | + `routed.go` |
| `agent/runtime/batch/batchlife` | 9 исходников, 11 файлов | + `facts_routed.go` = 10 исходников, предел |
| `agent` | ratchet; `agent_turn.go` 880, `agent_turn_step.go` 878, `reaction_component.go` 876 | правка строк без роста |
| `store/message` | 26 = ratchet; `message_crud.go` 805 | только правки |
| `app` | ratchet; `app.go` 879, `app_lifecycle.go` 882, `app_accessors.go` 860 | только замена строк; файлов не добавлять |
| `app/appbatch` | 10 исходников | не трогать |
| `serve/cmd/cli` | дочерних каталогов меньше 10 | + `treee2etest` |
| `serve/cmd/cli/clie2etest` | 21 из 21; большой тест 817 строк | новые тесты — в `treee2etest` |

## 7. Самое рискованное

1. **Часть C: долг реакции читается и закрывается во многих местах.** Любое место, оставшееся на общем хранилище, не даёт ошибки: долг «не виден» (wake не исполняется) или «не снимается» (повторные платные ходы до предохранителя). Защита: обёртка `facts_routed.go` реализует интерфейс **без встраивания** базы, чтобы забытый метод не компилировался; e2e проверяет `reacted=1` и отсутствие второго хода; отдельно перечислить вызывающих `batchCutoverReactionStore` (`agent_control.go:872`, `agent_turn_stream.go:858`, `batch_install_bridge.go:791`, `batch_runtime.go:777`, `reaction_component.go:628`) и отнести каждого к «по владельцу» или «общее обслуживание».
2. Гонка указателя (§1.1): ошибка проявляется как тихо потерянная работа.
3. Тик насоса ограничен 5 с (`run_queue_lifecycle.go`, `tick`), а открытие дерева ждёт место в пуле и применяет миграции. Дедлайн на одно дерево меньше бюджета тика, начинать обход с разного дерева.
4. Ожидания 30 с в e2e частей A, B и D удлиняют CI.

## 8. Открытые решения

| № | Вопрос | Варианты | Рекомендация |
|---|---|---|---|
| 1 | Разрешить wake-инструменты в сессии из дерева в R3-3? Без этого приёмочный тест невозможен | (а) разрешить пять управляющих инструментов; (б) отложить wake до R3-4, в R3-3 только очередь и прерванные ходы | (а): в batch они не пишут |
| 2 | Как защитить указатель от гонки | (а) файловая блокировка на дерево в обёртке; (б) ставить указатель внутри транзакции дерева в каждом писателе; (в) никогда не снимать | (а): не трогает переполненные файлы. (в) заставит каждый тик открывать все деревья |
| 3 | Что хранить в указателе | (а) только флаг вида работы; (б) ещё срок и workspace | (а) |
| 4 | Обращения по id записи | (а) карта `id → сессия` в маршрутизаторе; (б) добавить `sessionID` в сигнатуры (затронет около десятка тестовых обёрток сервиса) | (а) |
| 5 | Драйверы долга реакции | (а) часть E в R3-3; (б) в R3-5 | (а): после части C web и CLI могут запускать реакцию одной сессии |
| 6 | Дефект §1.3 (finish в дереве) | (а) часть A, первой; (б) отдельное исправление в текущем поезде R3-2 | (б), если поезд с R3-2 ещё не влит и CI подтверждает дефект; иначе (а) |

## 9. Принятые решения (2026-12-23)

Решил оркестратор по поручению оператора «решать самому»; варианты и доводы — в §8.

1. Решения 1–5: вариант (а).
2. Решение 6: вариант (б), дефект finish чинится в сборке с R3-2 (сборка 13); часть A остаётся местом для e2e-пакета.
