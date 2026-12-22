package tools

import (
	"context"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/prompt/skills"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools/fs"
	"github.com/PHPCraftdream/rush/internal/agent/tools/toolcore"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/store/filetracker"
	"github.com/PHPCraftdream/rush/internal/store/history"
)

// Filesystem family names remain root aliases for existing callers.
type (
	DiskProvider     = fs.DiskProvider
	ListRequest      = fs.ListRequest
	ListResult       = fs.ListResult
	FindRequest      = fs.FindRequest
	FindResult       = fs.FindResult
	SearchRequest    = fs.SearchRequest
	SearchLine       = fs.SearchLine
	DiskSearchResult = fs.DiskSearchResult

	FSBatch[I any]          = fs.FSBatch[I]
	FSBatchResponseMetadata = fs.FSBatchResponseMetadata
	FSItemResult            = fs.FSItemResult
	FSItemOutcome           = fs.FSItemOutcome
	FSGroupItem[I any]      = fs.FSGroupItem[I]
	FSBatchGroup[I any]     = fs.FSBatchGroup[I]
	FSPreflightFunc[I any]  = fs.FSPreflightFunc[I]
	FSExecuteFunc[I any]    = fs.FSExecuteFunc[I]
	FSBatchAbortError       = fs.FSBatchAbortError

	EditParams                 = fs.EditParams
	EditPermissionsParams      = fs.EditPermissionsParams
	FSReplacePermissionsParams = fs.FSReplacePermissionsParams
	FSDeletePermissionsParams  = fs.FSDeletePermissionsParams
	EditResponseMetadata       = fs.EditResponseMetadata
	EditEffectMetadata         = fs.EditEffectMetadata
	MultiEditOperation         = fs.MultiEditOperation
	MultiEditParams            = fs.MultiEditParams
	MultiEditPermissionsParams = fs.MultiEditPermissionsParams
	FailedEdit                 = fs.FailedEdit
	MultiEditResponseMetadata  = fs.MultiEditResponseMetadata
	WriteParams                = fs.WriteParams
	WritePermissionsParams     = fs.WritePermissionsParams
	FSWritePermissionsParams   = fs.FSWritePermissionsParams
	WriteResponseMetadata      = fs.WriteResponseMetadata
	ViewParams                 = fs.ViewParams
	ViewPermissionsParams      = fs.ViewPermissionsParams
	ViewResourceType           = fs.ViewResourceType
	ViewResponseMetadata       = fs.ViewResponseMetadata
	GlobParams                 = fs.GlobParams
	GlobResponseMetadata       = fs.GlobResponseMetadata
	GlobRipgrepError           = fs.GlobRipgrepError
	LSParams                   = fs.LSParams
	LSPermissionsParams        = fs.LSPermissionsParams
	NodeType                   = fs.NodeType
	TreeNode                   = fs.TreeNode
	LSResponseMetadata         = fs.LSResponseMetadata

	FSListItem                    = fs.FSListItem
	FSListParams                  = fs.FSListParams
	FSFindItem                    = fs.FSFindItem
	FSFindParams                  = fs.FSFindParams
	FSGrepItem                    = fs.FSGrepItem
	FSGrepParams                  = fs.FSGrepParams
	FSGrepLineTooLongError        = fs.FSGrepLineTooLongError
	FSReadItem                    = fs.FSReadItem
	FSReadParams                  = fs.FSReadParams
	FSWriteItem                   = fs.FSWriteItem
	FSWriteParams                 = fs.FSWriteParams
	FSWriteLinesItem              = fs.FSWriteLinesItem
	FSWriteLinesParams            = fs.FSWriteLinesParams
	FSWriteLinesPermissionsParams = fs.FSWriteLinesPermissionsParams
	FSReplaceItem                 = fs.FSReplaceItem
	FSReplaceParams               = fs.FSReplaceParams
	FSDeleteItem                  = fs.FSDeleteItem
	FSDeleteParams                = fs.FSDeleteParams
	FSReadWindow                  = fs.FSReadWindow
	TextReadWindow                = fs.TextReadWindow
	ContentTooLargeError          = fs.ContentTooLargeError
)

var (
	LibraryVirtualRoot             = fs.LibraryVirtualRoot
	ErrNotExist                    = fs.ErrNotExist
	ErrFSGrepLineTooLong           = fs.ErrFSGrepLineTooLong
	ErrGlobRipgrepOutput           = fs.ErrGlobRipgrepOutput
	ErrGlobRipgrepRecordTooLong    = fs.ErrGlobRipgrepRecordTooLong
	ErrGlobRipgrepIncompleteRecord = fs.ErrGlobRipgrepIncompleteRecord
)

const (
	EditToolName                 = fs.EditToolName
	MultiEditToolName            = fs.MultiEditToolName
	WriteToolName                = fs.WriteToolName
	DeleteFilesToolName          = fs.DeleteFilesToolName
	ViewToolName                 = fs.ViewToolName
	ViewResourceSkill            = fs.ViewResourceSkill
	ViewResourceUnset            = fs.ViewResourceUnset
	NodeTypeFile                 = fs.NodeTypeFile
	NodeTypeDirectory            = fs.NodeTypeDirectory
	MaxViewSize                  = fs.MaxViewSize
	DefaultReadLimit             = fs.DefaultReadLimit
	MaxReadLines                 = fs.MaxReadLines
	MaxLineLength                = fs.MaxLineLength
	GlobToolName                 = fs.GlobToolName
	LSToolName                   = fs.LSToolName
	FSListToolName               = fs.FSListToolName
	FSFindToolName               = fs.FSFindToolName
	FSFindMaxResults             = fs.FSFindMaxResults
	FSGrepToolName               = fs.FSGrepToolName
	FSReadToolName               = fs.FSReadToolName
	FSWriteToolName              = fs.FSWriteToolName
	FSWriteLinesToolName         = fs.FSWriteLinesToolName
	FSReplaceToolName            = fs.FSReplaceToolName
	FSDeleteToolName             = fs.FSDeleteToolName
	FSStatusOK                   = fs.FSStatusOK
	FSStatusDenied               = fs.FSStatusDenied
	FSStatusFailed               = fs.FSStatusFailed
	FSStatusSkipped              = fs.FSStatusSkipped
	FSStatusTruncated            = fs.FSStatusTruncated
	FSBatchMaxItems              = fs.FSBatchMaxItems
	FSBatchMaxReadOutput         = fs.FSBatchMaxReadOutput
	FSBatchMaxGrepMatchesPerItem = fs.FSBatchMaxGrepMatchesPerItem
	FSBatchMaxContextLines       = fs.FSBatchMaxContextLines
)

// Constructor wrappers preserving the tools package API over the fs package.
func NewEditTool(permissions permission.Service, files history.Service, filetracker filetracker.Service, workingDir string) fantasy.AgentTool {
	return fs.NewEditTool(permissions, files, filetracker, workingDir)
}

func NewMultiEditTool(permissions permission.Service, files history.Service, filetracker filetracker.Service, workingDir string) fantasy.AgentTool {
	return fs.NewMultiEditTool(permissions, files, filetracker, workingDir)
}

func NewWriteTool(permissions permission.Service, files history.Service, filetracker filetracker.Service, workingDir string) fantasy.AgentTool {
	return fs.NewWriteTool(permissions, files, filetracker, workingDir)
}

func NewDeleteFilesTool(permissions permission.Service, workingDir, dataDir string) fantasy.AgentTool {
	return fs.NewDeleteFilesTool(permissions, workingDir, dataDir)
}

func NewViewTool(permissions permission.Service, filetracker filetracker.Service, skillTracker *skills.Tracker, workingDir string, skillsPaths ...string) fantasy.AgentTool {
	return fs.NewViewTool(permissions, filetracker, skillTracker, workingDir, skillsPaths...)
}

func NewGlobTool(workingDir string, permissionServices ...permission.Service) fantasy.AgentTool {
	return fs.NewGlobTool(workingDir, permissionServices...)
}

func NewLsTool(permissions permission.Service, workingDir string, lsConfig config.ToolLs) fantasy.AgentTool {
	return fs.NewLsTool(permissions, workingDir, lsConfig)
}

func NewFSListTool(scope permission.FolderScope, workingDir string, lsConfig config.ToolLs, disk DiskProvider) fantasy.AgentTool {
	return fs.NewFSListTool(scope, workingDir, lsConfig, disk)
}

func NewFSFindTool(scope permission.FolderScope, workingDir string, disk DiskProvider) fantasy.AgentTool {
	return fs.NewFSFindTool(scope, workingDir, disk)
}

func NewFSGrepTool(workingDir string, scope permission.FolderScope, grepConfig config.ToolGrep, disk DiskProvider) fantasy.AgentTool {
	return fs.NewFSGrepTool(workingDir, scope, grepConfig, disk)
}

func NewFSReadTool(scope permission.FolderScope, filetracker filetracker.Service, workingDir string, disk DiskProvider) fantasy.AgentTool {
	return fs.NewFSReadTool(scope, filetracker, workingDir, disk)
}

func NewFSWriteTool(scope permission.FolderScope, permissions permission.Service, files history.Service, filetracker filetracker.Service, workingDir string, disk DiskProvider) fantasy.AgentTool {
	return fs.NewFSWriteTool(scope, permissions, files, filetracker, workingDir, disk)
}

func NewFSWriteLinesTool(scope permission.FolderScope, permissions permission.Service, files history.Service, filetracker filetracker.Service, workingDir string, disk DiskProvider) fantasy.AgentTool {
	return fs.NewFSWriteLinesTool(scope, permissions, files, filetracker, workingDir, disk)
}

func NewFSReplaceTool(scope permission.FolderScope, permissions permission.Service, files history.Service, filetracker filetracker.Service, workingDir string, disk DiskProvider) fantasy.AgentTool {
	return fs.NewFSReplaceTool(scope, permissions, files, filetracker, workingDir, disk)
}

func NewFSDeleteTool(scope permission.FolderScope, permissions permission.Service, workingDir string, disk DiskProvider) fantasy.AgentTool {
	return fs.NewFSDeleteTool(scope, permissions, workingDir, disk)
}

func ListDirectoryTree(searchPath string, params LSParams, lsConfig config.ToolLs) (string, LSResponseMetadata, error) {
	return fs.ListDirectoryTree(searchPath, params, lsConfig)
}

func RunFSBatch[I any](ctx context.Context, batch FSBatch[I]) (fantasy.ToolResponse, error) {
	return fs.RunFSBatch(ctx, batch)
}

func CanonicalizeFolderScopeSpec(ctx context.Context, disk DiskProvider, spec permission.FolderScopeSpec) (permission.FolderScopeSpec, error) {
	return fs.CanonicalizeFolderScopeSpec(ctx, disk, spec)
}

func FolderScopeToolOperations() map[string]permission.FileOp { return fs.FolderScopeToolOperations() }

func FolderScopeToolNames(scope permission.FolderScope) []string {
	return fs.FolderScopeToolNames(scope)
}
func OSDisk() DiskProvider { return fs.OSDisk() }

// init injects the live root value into the fs guard: external callers and
// the SDK fixture assign tools.LibraryVirtualRoot directly, and fs cannot import this parent package.
func init() { fs.SetLibraryVirtualRootSource(func() string { return LibraryVirtualRoot }) }

func HasDiskProvider(disk DiskProvider) bool      { return fs.HasDiskProvider(disk) }
func IsOSDisk(disk DiskProvider) bool             { return fs.IsOSDisk(disk) }
func IsCustomDiskProvider(disk DiskProvider) bool { return fs.IsCustomDiskProvider(disk) }
func IsSharingViolation(err error) bool           { return fs.IsSharingViolation(err) }

// Aliases for retained root filesystem-family tests.
func ResolveScopedPath(ctx context.Context, disk DiskProvider, workingDir, raw string) (string, error) {
	return fs.ResolveScopedPath(ctx, disk, workingDir, raw)
}

func ApplyEditToContent(content string, edit MultiEditOperation) (string, error) {
	return fs.ApplyEditToContent(content, edit)
}

func EditReplacementErrorResponse(err error, readRefreshed bool) fantasy.ToolResponse {
	return fs.EditReplacementErrorResponse(err, readRefreshed)
}

func ViewAfterAnchorSeam(ctx context.Context, seam func(*toolcore.ReadAnchor)) context.Context {
	return fs.ViewAfterAnchorSeam(ctx, seam)
}
