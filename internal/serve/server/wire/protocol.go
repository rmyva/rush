package wire

import "encoding/json"

// WSMessage is the envelope for all WebSocket messages in both directions.
type WSMessage struct {
	// ID is an optional correlation ID; set by the client on queries,
	// echoed back by the server in the paired response.
	ID      string          `json:"id,omitempty"`
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload,omitempty"`
	Error   string          `json:"error,omitempty"`
}

// Outbound event types (server → client).
const (
	EventHello          = "hello"
	EventMessageCreated = "message_created"
	EventMessageUpdated = "message_updated"
	EventMessageDeleted = "message_deleted"
	EventSessionCreated = "session_created"
	EventSessionUpdated = "session_updated"
	EventSessionDeleted = "session_deleted"
	EventMCPState       = "mcp_state"
	EventLSPState       = "lsp_state"
	EventAgentBusy      = "agent_busy"
	EventSessionsList   = "sessions_list"
	EventMessagesList   = "messages_list"
	EventConfig         = "config"
	EventLogs           = "logs"
	// EventUpdateAvailable is broadcast at most once per server start, and
	// only when a newer release exists. It restores the delivery path that
	// died with the TUI: upstream published a pubsub message the Bubble Tea
	// UI rendered, this fork removed that UI, and the check was left
	// computing an answer nobody read.
	EventUpdateAvailable = "update_available"
	EventResponse        = "response"
	EventError           = "error"
	EventSystemPrompt    = "system_prompt"
	EventSkills          = "skills"
	// EventSummarizeQueued is sent when a manual summarise is queued (busy=true)
	// or dequeued/completed (busy=false) for a session.
	EventSummarizeQueued = "summarize_queued"
	EventScopedModels    = "scoped_models"
	// EventSessionLiveWork carries a live-work snapshot (running async
	// commands + sub-agent delegations) for one session -- pushed on change
	// and replied to CmdGetSessionLiveWork, always as a full snapshot, never
	// a delta. No emitter exists yet (#1058; the DB-backed readers it needs,
	// AsyncJobStore.LiveJobs/LiveWorkForRoots, exist); #1059 only wires this
	// shared shape plus the client-side tabbed panel.
	EventSessionLiveWork = "session_live_work"
	// EventSessionWakeSchedules carries a wake-schedule snapshot (stage 5b)
	// for one session -- pushed on change and replied to
	// CmdGetSessionWakeSchedules and CmdCancelWakeSchedule, always a full
	// snapshot, never a delta. handlers_wake_schedules.go builds it.
	EventSessionWakeSchedules = "session_wake_schedules"
	// EventSessionBatchWork carries a structured batch-node snapshot
	// (R15a, handlers_batch.go) for one session's delegation tree --
	// pushed on change and replied to CmdGetSessionBatchWork.
	// Unconditional since the H4 cutover (batch is the only runtime);
	// the old session_live_work wire is untouched.
	EventSessionBatchWork   = "session_batch_work"
	EventBatchControlResult = "batch_control_result"
)

// Inbound command types (client → server).
const (
	CmdSendMessage           = "send_message"
	CmdInterruptAndSend      = "interrupt_and_send"
	CmdInjectMessage         = "inject_message"
	CmdCancelAgent           = "cancel_agent"
	CmdCreateSession         = "create_session"
	CmdForkSession           = "fork_session"
	CmdDeleteSession         = "delete_session"
	CmdDeleteOtherSessions   = "delete_other_sessions"
	CmdListSessions          = "list_sessions"
	CmdLoadMessages          = "load_messages"
	CmdGetConfig             = "get_config"
	CmdGetLogs               = "get_logs"
	CmdSetTheme              = "set_theme"
	CmdSetKeepAlive          = "set_keep_alive"
	CmdRenameSession         = "rename_session"
	CmdSetSessionModels      = "set_session_models"
	CmdRemoveRecentModel     = "remove_recent_model"
	CmdTrackModelUsage       = "track_model_usage"
	CmdDeleteMessage         = "delete_message"
	CmdDeleteMessages        = "delete_messages"
	CmdUpdateMessageContent  = "update_message_content"
	CmdUpdateMessageThinking = "update_message_thinking"
	CmdGetSystemPrompt       = "get_system_prompt"
	CmdSetSystemPrompt       = "set_system_prompt"
	CmdSummarizeSession      = "summarize_session"
	CmdCancelQueuedSummarize = "cancel_queued_summarize"
	CmdDeleteMessagePart     = "delete_message_part"
	CmdUpdateMessagePart     = "update_message_part"
	CmdTogglePinMessage      = "toggle_pin_message"
	CmdRerunMessage          = "rerun_message"
	CmdGetScopedModels       = "get_scoped_models"
	CmdSetScopedModel        = "set_scoped_model"
	CmdClearScopedModel      = "clear_scoped_model"
	CmdGetCustomRoles        = "get_custom_roles"
	CmdSetCustomRole         = "set_custom_role"
	CmdRemoveCustomRole      = "remove_custom_role"
	// CmdGetSessionLiveWork asks for a fresh EventSessionLiveWork snapshot
	// for one session -- sent when a session becomes active and after a
	// reconnect; handleGetSessionLiveWork (handlers_livework.go) answers it.
	CmdGetSessionLiveWork = "get_session_live_work"
	// CmdGetSessionWakeSchedules asks for a fresh EventSessionWakeSchedules
	// snapshot for one session (stage 5b); handleGetSessionWakeSchedules
	// (handlers_wake_schedules.go) answers it.
	CmdGetSessionWakeSchedules = "get_session_wake_schedules"
	// CmdGetSessionBatchWork asks for a fresh EventSessionBatchWork
	// snapshot for one session (R15a, handlers_batch.go). Registered
	// unconditionally since the H4 cutover (batch is the only runtime).
	CmdGetSessionBatchWork = "get_session_batch_work"
	CmdBatchStatus         = "batch_status"
	CmdBatchOutput         = "batch_output"
	CmdBatchStop           = "batch_stop"
	CmdBatchAdd            = "batch_add"
	CmdBatchDrain          = "batch_drain"
	// CmdBatchAnswer submits one exact answer for a held batch node
	// question (WEB-Q-1); handleBatchAnswer answers it. Dormant off by
	// default behind the App's BatchExactQuestions option.
	CmdBatchAnswer = "batch_answer"
	// CmdCancelWakeSchedule cancels one of the session's own wake schedules
	// (stage 5b); handleCancelWakeSchedule answers it with a fresh snapshot.
	CmdCancelWakeSchedule = "cancel_wake_schedule"
	// CmdShutdownServer asks the server process to gracefully shut itself down
	// (task #714). The handler acks first, then triggers the same shutdown path
	// a SIGINT takes.
	CmdShutdownServer = "shutdown_server"
)

// Payload structs for inbound commands.

// Inbound payload structs — json tags use camelCase to match the JS client.

// ModelOverrideWire carries per-call model overrides from the client.
type ModelOverrideWire struct {
	Provider string `json:"provider"`
	Model    string `json:"model"`
	// ReasoningEffort is "low", "medium", "high", or "max". An empty value
	// means "leave this slot's effort untouched" — set_session_models
	// backfills the stored value so a paired-slot write cannot clobber it —
	// while the ReasoningEffortClear sentinel explicitly resets the slot's
	// effort back to unset (task #696), the distinction an empty string
	// could not otherwise express.
	ReasoningEffort string `json:"reasoning_effort,omitempty"`
}

type SetSessionModelsPayload struct {
	SessionID  string             `json:"sessionID"`
	SmartModel *ModelOverrideWire `json:"smartModel"`
	FastModel  *ModelOverrideWire `json:"fastModel"`
	// WorkerModel/ReviewerModel are optional (task #466) — omitted/nil means
	// "don't touch", same convention as SmartModel/FastModel above.
	WorkerModel   *ModelOverrideWire `json:"workerModel,omitempty"`
	ReviewerModel *ModelOverrideWire `json:"reviewerModel,omitempty"`
}

// ReasoningEffortClear is the wire sentinel a client sends in
// ModelOverrideWire.ReasoningEffort (set_session_models) to explicitly
// reset that slot's per-session reasoning effort back to unset. It exists
// because the field is a plain string and an empty value already means
// "don't touch this slot" (the server preserves the stored value), so
// without a distinct sentinel there is no way to express "clear it"
// (task #696). It cannot collide with a real effort level: valid efforts
// are low/medium/high/max.
const ReasoningEffortClear = "clear"

// SetSessionModelsResult is the reply payload for set_session_models (task
// #696, review F8). It replaces the bare {"status":"ok"} that was replied
// even when one of the handler's independent DB updates had failed with
// only a slog.Warn, and the bare EventError that an early update failure
// used to produce while hiding which earlier groups had already landed.
// The handler performs four column-scoped updates (smart/fast models,
// worker/reviewer models, and each pair's reasoning efforts) as separate
// operations; Applied lists the groups whose update ran and succeeded,
// Failed the groups whose update errored, with Errors carrying the
// per-group error text. Groups the payload did not ask to change appear
// in neither list. A client must treat every group in Failed as NOT
// applied and re-read the session before retrying.
type SetSessionModelsResult struct {
	Applied []string          `json:"applied"`
	Failed  []string          `json:"failed"`
	Errors  map[string]string `json:"errors,omitempty"`
}

// ── Scoped (system/folder) default models ──────────────────────────────────
//
// These commands read/write the explicit per-scope model defaults —
// config.ScopeGlobal ("system") and config.ScopeWorkspace ("folder") — that
// the system -> folder -> session cascade resolves from. They are distinct
// from set_session_models, which only ever touches one session's DB row.

// ScopedModelSlotWire describes one model slot (smart/fast/worker/reviewer)
// across both scopes plus the resolved effective value, mirroring the
// vocabulary `rush models state` already established
// (internal/cmd/models_state.go) so the CLI and the web UI never drift.
type ScopedModelSlotWire struct {
	Global         *ModelOverrideWire `json:"global"`         // explicit value at ScopeGlobal, nil if unset
	Workspace      *ModelOverrideWire `json:"workspace"`      // explicit value at ScopeWorkspace, nil if unset
	Effective      *ModelOverrideWire `json:"effective"`      // what actually resolves, nil if unset in both scopes
	EffectiveScope string             `json:"effectiveScope"` // "global" | "workspace" | ""
}

// ScopedModelsWire is the full get_scoped_models response.
type ScopedModelsWire struct {
	Smart        ScopedModelSlotWire `json:"smart"`
	Fast         ScopedModelSlotWire `json:"fast"`
	Worker       ScopedModelSlotWire `json:"worker"`
	Reviewer     ScopedModelSlotWire `json:"reviewer"`
	HasWorkspace bool                `json:"hasWorkspace"` // false when no .rush workspace config path resolves
}

// SetScopedModelPayload writes one slot at one scope.
type SetScopedModelPayload struct {
	Scope           string `json:"scope"` // "global" | "workspace"
	Slot            string `json:"slot"`  // "smart" | "fast" | "worker" | "reviewer"
	Provider        string `json:"provider"`
	Model           string `json:"model"`
	ReasoningEffort string `json:"reasoning_effort,omitempty"`
}

// ClearScopedModelPayload removes one slot's explicit value at one scope,
// falling back to the other scope (or "unset entirely" if neither has it).
type ClearScopedModelPayload struct {
	Scope string `json:"scope"`
	Slot  string `json:"slot"`
}

type SendMessagePayload struct {
	SessionID   string `json:"sessionID"`
	Content     string `json:"content"`
	Attachments []struct {
		FileName string `json:"fileName"`
		MimeType string `json:"mimeType"`
		Data     []byte `json:"data"`
	} `json:"attachments,omitempty"`
	// Optional per-call model overrides. When absent the global config is used.
	SmartModel *ModelOverrideWire `json:"smartModel,omitempty"`
	FastModel  *ModelOverrideWire `json:"fastModel,omitempty"`
}

type CancelAgentPayload struct {
	SessionID string `json:"sessionID"`
}

type CreateSessionPayload struct {
	Title string `json:"title"`
}

type ForkSessionPayload struct {
	SessionID string `json:"sessionID"`
	Title     string `json:"title"`
}

type DeleteSessionPayload struct {
	SessionID string `json:"sessionID"`
}

// DeleteOtherSessionsPayload asks the server to delete every top-level
// session except the one identified by KeepID.
type DeleteOtherSessionsPayload struct {
	KeepID string `json:"keepID"`
}

// DeleteOtherSessionsResult is the reply payload for delete_other_sessions
// (task #684). Replaces a bare {"status":"ok"} that gave the client no way
// to tell full success from partial failure: DeletedIDs lists the sessions
// that were actually removed server-side; FailedIDs lists the ones a
// per-session delete failed for (still present server-side). The client
// must only drop rows whose ID appears in DeletedIDs.
type DeleteOtherSessionsResult struct {
	DeletedIDs []string `json:"deletedIDs"`
	FailedIDs  []string `json:"failedIDs"`
}

type LoadMessagesPayload struct {
	SessionID string `json:"sessionID"`
}

type SetThemePayload struct {
	Theme string `json:"theme"` // "dark" or "light"
}

type SetKeepAlivePayload struct {
	Enabled bool `json:"enabled"`
}

type RenameSessionPayload struct {
	SessionID string `json:"sessionID"`
	Title     string `json:"title"`
}

type RerunMessagePayload struct {
	SessionID string `json:"sessionID"`
	MessageID string `json:"messageID"`
}

// AgentBusyPayload is sent server→client; PascalCase matches other data structs.
type AgentBusyPayload struct {
	SessionID string
	Busy      bool
}

// New command constants for settings management.
const (
	CmdSetDebug                = "set_debug"
	CmdAddContextPath          = "add_context_path"
	CmdRemoveContextPath       = "remove_context_path"
	CmdGetSkills               = "get_skills"
	CmdAddSkillsPath           = "add_skills_path"
	CmdRemoveSkillsPath        = "remove_skills_path"
	CmdInitializeProject       = "initialize_project"
	CmdAddCustomProvider       = "add_custom_provider"
	CmdRemoveCustomProvider    = "remove_custom_provider"
	CmdUpdateCustomProvider    = "update_custom_provider"
	CmdSetProviderPeakHours    = "set_provider_peak_hours"
	CmdPauseProviderPeakHours  = "pause_provider_peak_hours"
	CmdResumeProviderPeakHours = "resume_provider_peak_hours"
	CmdGetPeakHoursStatus      = "get_peak_hours_status"
	CmdUpdateTodos             = "update_todos"
)

// SetDebugPayload controls debug logging options.
type SetDebugPayload struct {
	Debug    bool `json:"debug"`
	DebugLSP bool `json:"debugLsp"`
}

// AddContextPathPayload adds a path to options.context_paths.
type AddContextPathPayload struct {
	Path string `json:"path"`
}

// RemoveContextPathPayload removes a path from options.context_paths.
type RemoveContextPathPayload struct {
	Path string `json:"path"`
}

// AddSkillsPathPayload adds a path to options.skills_paths.
type AddSkillsPathPayload struct {
	Path string `json:"path"`
}

// RemoveSkillsPathPayload removes a path from options.skills_paths.
type RemoveSkillsPathPayload struct {
	Path string `json:"path"`
}

// SkillInfo is the wire format for a single discovered skill.
type SkillInfo struct {
	Name         string `json:"name"`
	Description  string `json:"description"`
	Path         string `json:"path"`
	Source       string `json:"source,omitempty"`
	Instructions string `json:"instructions,omitempty"`
}

// SkillsSnapshot is the full skills state.
type SkillsSnapshot struct {
	Skills []SkillInfo `json:"skills"`
	Paths  []string    `json:"paths"`
}

// CustomModelPayload carries a model definition for custom providers.
type CustomModelPayload struct {
	ID            string  `json:"id"`
	Name          string  `json:"name"`
	ContextWindow int64   `json:"contextWindow,omitempty"`
	CostPer1MIn   float64 `json:"costPer1mIn,omitempty"`
	CostPer1MOut  float64 `json:"costPer1mOut,omitempty"`
}

// PeakHoursWirePayload is the wire shape of config.ProviderPeakHours. It
// carries either the legacy single-window form (start/end/message) or the
// weekly policy form (timezone/windows/message/pausedUntil); a payload
// mixing both forms is rejected server-side. It uses the same
// lowerCamelCase JSON keys ("start"/"end") as the config types so the WS
// layer can marshal/unmarshal directly without a remapping step.
type PeakHoursWirePayload struct {
	Start       string                `json:"start,omitempty"`
	End         string                `json:"end,omitempty"`
	Message     string                `json:"message,omitempty"`
	Timezone    string                `json:"timezone,omitempty"`
	Windows     []PeakHoursWindowWire `json:"windows,omitempty"`
	PausedUntil string                `json:"pausedUntil,omitempty"`
}

// AddCustomProviderPayload adds a fully custom provider.
//
// Scope is "global" or "local" (workspace); empty defaults to "global",
// matching every scope-aware CLI command's default (rush providers,
// rush mcp, rush claude-init, ...).
type AddCustomProviderPayload struct {
	ID        string                `json:"id"`
	Name      string                `json:"name,omitempty"`
	Type      string                `json:"type"`
	BaseURL   string                `json:"baseUrl"`
	APIKey    string                `json:"apiKey,omitempty"`
	Models    []CustomModelPayload  `json:"models,omitempty"`
	PeakHours *PeakHoursWirePayload `json:"peakHours,omitempty"`
	Scope     string                `json:"scope,omitempty"`
}

// RemoveCustomProviderPayload removes a custom provider by id.
//
// Scope is "global" or "local" (workspace); empty defaults to "global" —
// must match the scope the provider was actually added under, or the
// override won't be found and removal is a silent no-op.
type RemoveCustomProviderPayload struct {
	ID    string `json:"id"`
	Scope string `json:"scope,omitempty"`
}

// UpdateCustomProviderPayload updates an existing custom provider. An empty
// apiKey preserves the existing key; a non-empty apiKey replaces it. Other
// fields are replaced, not partially merged. PeakHours is taken verbatim from
// the payload: present → set (validated), absent → cleared to nil.
//
// Scope is "global" or "local" (workspace); empty defaults to "global".
type UpdateCustomProviderPayload struct {
	OldID     string                `json:"oldId"`
	ID        string                `json:"id"`
	Name      string                `json:"name,omitempty"`
	Type      string                `json:"type"`
	BaseURL   string                `json:"baseUrl"`
	APIKey    string                `json:"apiKey,omitempty"`
	Models    []CustomModelPayload  `json:"models,omitempty"`
	PeakHours *PeakHoursWirePayload `json:"peakHours,omitempty"`
	Scope     string                `json:"scope,omitempty"`
}

// SetProviderPeakHoursPayload sets or clears ONLY the peak_hours field on
// ANY provider (built-in/catwalk-known or custom) — a targeted single-field
// write, unlike Add/UpdateCustomProviderPayload which replace every field
// and are therefore only safe to use on custom providers the client fully
// owns. This mirrors what `rush providers set <id> --peak-hours` does on
// the CLI side.
//
// PeakHours nil/absent clears the window. Scope is "global" or "local"
// (workspace); empty defaults to "global".
type SetProviderPeakHoursPayload struct {
	ID        string                `json:"id"`
	PeakHours *PeakHoursWirePayload `json:"peakHours,omitempty"`
	Scope     string                `json:"scope,omitempty"`
}

// MCPServerInfo is the wire format for a single MCP server state.
type MCPServerInfo struct {
	Name       string            `json:"name"`
	Status     string            `json:"status"`
	Disabled   bool              `json:"disabled"`
	ToolCount  int               `json:"toolCount"`
	Tools      []string          `json:"tools,omitempty"`
	ServerType string            `json:"serverType,omitempty"`
	Command    string            `json:"command,omitempty"`
	Args       []string          `json:"args,omitempty"`
	URL        string            `json:"url,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
	Source     string            `json:"source,omitempty"`
}

// MCPSnapshot is the full MCP state broadcast to clients.
type MCPSnapshot struct {
	Servers []MCPServerInfo `json:"servers"`
}

const (
	CmdSetProviderKey    = "set_provider_key"
	CmdRemoveProviderKey = "remove_provider_key"
	CmdLogClientEvent    = "log_client_event"
	CmdLogClientError    = "log_client_error"
	CmdSetMCPDisabled    = "set_mcp_disabled"
	CmdAddMCPServer      = "add_mcp_server"
	CmdRemoveMCPServer   = "remove_mcp_server"
	CmdUpdateMCPServer   = "update_mcp_server"
	CmdSetLSPDisabled    = "set_lsp_disabled"
	CmdAddLSPServer      = "add_lsp_server"
	CmdRemoveLSPServer   = "remove_lsp_server"
	CmdUpdateLSPServer   = "update_lsp_server"
)

// LSPServerInfo is the wire format for a single LSP server state.
type LSPServerInfo struct {
	Name            string            `json:"name"`
	State           string            `json:"state"`
	Disabled        bool              `json:"disabled"`
	DiagnosticCount int               `json:"diagnosticCount"`
	Command         string            `json:"command,omitempty"`
	Args            []string          `json:"args,omitempty"`
	Env             map[string]string `json:"env,omitempty"`
	FileTypes       []string          `json:"fileTypes,omitempty"`
}

// LSPSnapshot is the full LSP state broadcast to clients.
type LSPSnapshot struct {
	Servers []LSPServerInfo `json:"servers"`
}

type SetLSPDisabledPayload struct {
	Name     string `json:"name"`
	Disabled bool   `json:"disabled"`
}

type AddLSPServerPayload struct {
	Name      string            `json:"name"`
	Command   string            `json:"command"`
	Args      []string          `json:"args,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	FileTypes []string          `json:"fileTypes,omitempty"`
	Timeout   int               `json:"timeout,omitempty"`
}

type RemoveLSPServerPayload struct {
	Name string `json:"name"`
}

type UpdateLSPServerPayload struct {
	OldName   string            `json:"oldName"`
	Name      string            `json:"name"`
	Command   string            `json:"command"`
	Args      []string          `json:"args,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	FileTypes []string          `json:"fileTypes,omitempty"`
	Timeout   int               `json:"timeout,omitempty"`
}

type RemoveRecentModelPayload struct {
	ModelType string `json:"modelType"` // "smart", "fast", "worker", or "reviewer"
	Provider  string `json:"provider"`
	Model     string `json:"model"`
}

type TrackModelUsagePayload struct {
	ModelType string `json:"modelType"` // "smart", "fast", "worker", or "reviewer"
	Provider  string `json:"provider"`
	Model     string `json:"model"`
}

type SetProviderKeyPayload struct {
	ProviderID string `json:"providerID"`
	APIKey     string `json:"apiKey"`
}

type RemoveProviderKeyPayload struct {
	ProviderID string `json:"providerID"`
}

type DeleteMessagePayload struct {
	SessionID string `json:"sessionID"`
	MessageID string `json:"messageID"`
}

type DeleteMessagesPayload struct {
	SessionID  string   `json:"sessionID"`
	MessageIDs []string `json:"messageIDs"`
}

type UpdateMessageContentPayload struct {
	SessionID string `json:"sessionID"`
	MessageID string `json:"messageID"`
	Content   string `json:"content"`
}

type UpdateMessageThinkingPayload struct {
	SessionID string `json:"sessionID"`
	MessageID string `json:"messageID"`
	Thinking  string `json:"thinking"`
}

// ConfigWire is the frontend-facing config payload with PascalCase field names
// matching the TypeScript ConfigPayload type.
type ConfigWire struct {
	Models            map[string]ModelEntryWire `json:"models"`
	Providers         map[string]ProviderWire   `json:"providers"`
	Debug             bool                      `json:"debug"`
	DebugLSP          bool                      `json:"debugLsp"`
	Theme             string                    `json:"theme"`
	RecentSmartModels []ModelEntryWire          `json:"recentSmartModels,omitempty"`
	RecentFastModels  []ModelEntryWire          `json:"recentFastModels,omitempty"`
	// RecentWorkerModels/RecentReviewerModels are worker/reviewer's
	// equivalent of RecentSmartModels/RecentFastModels above (task #1061).
	// RecordRecentModel/track_model_usage already accepted any
	// config.SelectedModelType including worker/reviewer before this — only
	// the wire struct never surfaced those two lists back to the client.
	RecentWorkerModels   []ModelEntryWire `json:"recentWorkerModels,omitempty"`
	RecentReviewerModels []ModelEntryWire `json:"recentReviewerModels,omitempty"`
	ContextPaths         []string         `json:"contextPaths,omitempty"`
	SkillsPaths          []string         `json:"skillsPaths,omitempty"`
	InitializeAs         string           `json:"initializeAs,omitempty"`
	Version              string           `json:"version,omitempty"`
	CWD                  string           `json:"cwd,omitempty"`
	// KeepAliveEnabled mirrors Options.KeepAliveEnabled with the default
	// resolved server-side (nil → true), so the frontend never sees an
	// ambiguous undefined.
	KeepAliveEnabled bool `json:"keepAliveEnabled"`
}

// ModelEntryWire represents a selected model entry (smart/fast/etc).
type ModelEntryWire struct {
	Provider string `json:"Provider"`
	Model    string `json:"Model"`
}

// ProviderWire is a provider with its available models.
type ProviderWire struct {
	Name      string                `json:"name,omitempty"`
	Enabled   bool                  `json:"enabled"`
	Type      string                `json:"type,omitempty"`
	Models    []ModelInfoWire       `json:"models,omitempty"`
	BaseURL   string                `json:"baseUrl,omitempty"`
	IsCustom  bool                  `json:"isCustom,omitempty"`
	APIKeySet bool                  `json:"apiKeySet,omitempty"`
	Scope     string                `json:"scope,omitempty"`
	PeakHours *PeakHoursWirePayload `json:"peakHours,omitempty"`
}

// ModelInfoWire is a single available model from a provider.
type ModelInfoWire struct {
	ID                     string   `json:"id"`
	Name                   string   `json:"name"`
	ContextWindow          int64    `json:"contextWindow,omitempty"`
	ReasoningLevels        []string `json:"reasoningLevels,omitempty"`
	DefaultReasoningEffort string   `json:"defaultReasoningEffort,omitempty"`
}

type GetSystemPromptPayload struct {
	SessionID string `json:"sessionID"`
}

type GetLogsPayload struct {
	Lines int `json:"lines,omitempty"` // number of lines from end, 0 for all
}

type SetSystemPromptPayload struct {
	SessionID string `json:"sessionID"`
	Content   string `json:"content"`
}

type SummarizeSessionPayload struct {
	SessionID string `json:"sessionID"`
}

// SummarizeQueuedPayload is sent when a manual compact is queued or dequeued.
type SummarizeQueuedPayload struct {
	SessionID string `json:"SessionID"`
	Queued    bool   `json:"Queued"`
}

type CancelQueuedSummarizePayload struct {
	SessionID string `json:"sessionID"`
}

type LogClientEventPayload struct {
	Event   string         `json:"event"`
	Details map[string]any `json:"details,omitempty"`
}

type LogClientErrorPayload struct {
	Message string `json:"message"`
	Source  string `json:"source,omitempty"`
	Stack   string `json:"stack,omitempty"`
}

type DeleteMessagePartPayload struct {
	SessionID string `json:"sessionID"`
	MessageID string `json:"messageID"`
	PartIndex int    `json:"partIndex"`
}

type UpdateMessagePartPayload struct {
	SessionID string `json:"sessionID"`
	MessageID string `json:"messageID"`
	PartIndex int    `json:"partIndex"`
	Content   string `json:"content"`
}

type TogglePinMessagePayload struct {
	SessionID string `json:"sessionID"`
	MessageID string `json:"messageID"`
	Pinned    bool   `json:"pinned"`
}

type SetMCPDisabledPayload struct {
	Name     string `json:"name"`
	Disabled bool   `json:"disabled"`
}

// AddMCPServerPayload carries a new MCP server definition.
// The JSON format mirrors MCPConfig with an extra "name" field.
type AddMCPServerPayload struct {
	Name    string            `json:"name"`
	Type    string            `json:"type"`
	Command string            `json:"command,omitempty"`
	Args    []string          `json:"args,omitempty"`
	URL     string            `json:"url,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Timeout int               `json:"timeout,omitempty"`
}

type RemoveMCPServerPayload struct {
	Name string `json:"name"`
}

// UpdateMCPServerPayload updates an existing MCP server config by removing and re-adding it.
// OldName identifies the server; other fields are the new config.
type UpdateMCPServerPayload struct {
	OldName string            `json:"oldName"`
	Name    string            `json:"name"`
	Type    string            `json:"type"`
	Command string            `json:"command,omitempty"`
	Args    []string          `json:"args,omitempty"`
	URL     string            `json:"url,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Timeout int               `json:"timeout,omitempty"`
}

// UpdateTodosPayload replaces the todo list for a session.
type UpdateTodosPayload struct {
	SessionID string     `json:"sessionID"`
	Todos     []TodoWire `json:"todos"`
}

// TodoWire mirrors session.Todo for the WebSocket protocol.
type TodoWire struct {
	Content    string `json:"content"`
	Status     string `json:"status"`
	ActiveForm string `json:"active_form,omitempty"`
}

// UpdateAvailableWire carries the newer release the server found at
// startup. Sent only when one exists, so the client can render it
// unconditionally on receipt.
type UpdateAvailableWire struct {
	Current string `json:"current"`
	Latest  string `json:"latest"`
}
