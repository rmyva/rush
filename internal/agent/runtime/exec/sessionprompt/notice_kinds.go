package sessionprompt

import (
	sessionnotice "github.com/PHPCraftdream/rush/internal/session/state/sessionnotice"
)

// NoticeKindSupervision tags a supervision tick's persisted message
// (Message.NoticeKind) -- both the ordinary check-in and the terminal
// "paused" notice use it, so agent_prompt.go's history filter treats them
// uniformly (only the newest one is ever shown to the model).
const NoticeKindSupervision = "supervision"

// NoticeKindTodoSnapshot (#450 TODOAPPEND) re-exports the sessionnotice
// constant so the snapshot writer/detector in this package and every
// consumer (session commands, web) agree on the exact string without a
// duplicated magic value.
const NoticeKindTodoSnapshot = sessionnotice.NoticeKindTodoSnapshot
