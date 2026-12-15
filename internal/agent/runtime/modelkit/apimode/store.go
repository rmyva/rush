package apimode

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/fs/filelock"
	"github.com/PHPCraftdream/rush/internal/kit/fs/fsext"
)

// API identifies a provider request API.
type API string

const (
	Chat      API = "chat"
	Messages  API = "messages"
	Responses API = "responses"

	fileName = "provider_api_modes.json"
	maxAge   = 14 * 24 * time.Hour
)

type key struct {
	ProviderID string `json:"provider_id"`
	Host       string `json:"host"`
	ModelID    string `json:"model_id"`
}

type record struct {
	API       API       `json:"api"`
	LearnedAt time.Time `json:"learned_at"`
}

type entry struct {
	Key    key    `json:"key"`
	Record record `json:"record"`
}

type document struct {
	Records []entry `json:"records"`
}

// Store persists learned API modes in dir.
type Store struct {
	dir string
	now func() time.Time
	mu  sync.Mutex
}

// Open opens a store rooted at dir. The store reads persisted records lazily.
func Open(dir string) *Store { return NewStore(dir) }

// NewStore creates a store rooted at dir.
func NewStore(dir string) *Store { return &Store{dir: dir, now: time.Now} }

// NewStoreWithClock creates a store with an injectable clock.
func NewStoreWithClock(dir string, now func() time.Time) *Store {
	if now == nil {
		now = time.Now
	}
	return &Store{dir: dir, now: now}
}

// Get returns a non-expired learned API mode for the provider, base URL host,
// and model. Missing and malformed files are treated as empty.
func (s *Store) Get(providerID, baseURL, modelID string) (API, bool) {
	if s == nil {
		return "", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	doc := s.read()
	for _, item := range doc.Records {
		if item.Key == makeKey(providerID, baseURL, modelID) {
			r := item.Record
			if validLearnedAPI(r.API) && !expired(r.LearnedAt, s.now()) {
				return r.API, true
			}
			return "", false
		}
	}
	return "", false
}

// Put stores a learned messages or responses API mode. Chat is never learned.
func (s *Store) Put(providerID, baseURL, modelID string, api API) error {
	if s == nil || !validLearnedAPI(api) {
		return os.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return err
	}
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return err
	}
	lockPath := s.path() + ".lock"
	lock, err := filelock.AcquireFileLockContext(context.Background(), lockPath)
	if err != nil {
		return err
	}
	defer lock.Release()

	// Reload only after acquiring the process-shared lock to preserve other keys.
	doc := s.read()
	k := makeKey(providerID, baseURL, modelID)
	updated := false
	for i := range doc.Records {
		if doc.Records[i].Key == k {
			doc.Records[i].Record = record{API: api, LearnedAt: s.now()}
			updated = true
			break
		}
	}
	if !updated {
		doc.Records = append(doc.Records, entry{Key: k, Record: record{API: api, LearnedAt: s.now()}})
	}
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	return fsext.AtomicWriteFile(s.path(), append(data, '\n'), 0o600)
}

func (s *Store) path() string { return filepath.Join(s.dir, fileName) }

func (s *Store) read() document {
	var doc document
	data, err := os.ReadFile(s.path())
	if err != nil || json.Unmarshal(data, &doc) != nil || doc.Records == nil {
		return document{Records: []entry{}}
	}
	return doc
}

func makeKey(providerID, baseURL, modelID string) key {
	host := ""
	if parsed, err := url.Parse(baseURL); err == nil {
		host = parsed.Host
	}
	return key{ProviderID: providerID, Host: host, ModelID: modelID}
}

func validLearnedAPI(api API) bool { return api == Messages || api == Responses }

func expired(learnedAt, now time.Time) bool {
	return learnedAt.IsZero() || now.Sub(learnedAt) > maxAge
}
