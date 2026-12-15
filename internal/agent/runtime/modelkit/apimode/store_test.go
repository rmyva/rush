package apimode

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPutGetAndReopen(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	store := NewStoreWithClock(dir, func() time.Time { return now })
	if got, ok := store.Get("provider", "https://api.example/v1", "model"); ok || got != "" {
		t.Fatalf("empty store Get = %q, %v", got, ok)
	}
	if err := store.Put("provider", "https://user:secret@api.example/v1?token=secret", "model", Messages); err != nil {
		t.Fatal(err)
	}
	if got, ok := store.Get("provider", "https://other.example/v1", "model"); ok || got != "" {
		t.Fatalf("different host matched: %q, %v", got, ok)
	}
	if err := store.Put("provider", "https://api.example/other", "other-model", Responses); err != nil {
		t.Fatal(err)
	}
	reopened := NewStoreWithClock(dir, func() time.Time { return now })
	if got, ok := reopened.Get("provider", "https://api.example/v2", "model"); !ok || got != Messages {
		t.Fatalf("reopened Get = %q, %v", got, ok)
	}
	data, err := os.ReadFile(filepath.Join(dir, fileName))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "secret") {
		t.Fatalf("secret leaked into persisted data: %s", data)
	}
	var doc document
	if err := json.Unmarshal(data, &doc); err != nil || len(doc.Records) != 2 {
		t.Fatalf("persisted document: records=%d err=%v", len(doc.Records), err)
	}
	info, err := os.Stat(filepath.Join(dir, fileName))
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatalf("permissions = %o, want 600", info.Mode().Perm())
	}
}

func TestStoreRejectsChatAndUnknownAPI(t *testing.T) {
	store := NewStore(t.TempDir())
	for _, api := range []API{Chat, "unknown", ""} {
		if err := store.Put("p", "https://host", "m", api); err == nil {
			t.Errorf("Put(%q) succeeded", api)
		}
	}
	if got, ok := store.Get("p", "https://host", "m"); ok || got != "" {
		t.Fatalf("chat was learned: %q, %v", got, ok)
	}
}

func TestStoreGetRejectsPersistedChatAndUnknownAPI(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	data := []byte(`{"records":[{"key":{"provider_id":"p","host":"host","model_id":"m"},"record":{"api":"chat","learned_at":"` + now.Format(time.RFC3339Nano) + `"}}]}`)
	if err := os.WriteFile(filepath.Join(dir, fileName), data, 0o600); err != nil {
		t.Fatal(err)
	}
	if got, ok := Open(dir).Get("p", "https://host", "m"); ok || got != "" {
		t.Fatalf("persisted chat Get = %q, %v; want miss", got, ok)
	}
}

func TestStoreExpiresAfterFourteenDays(t *testing.T) {
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	store := NewStoreWithClock(t.TempDir(), func() time.Time { return now })
	if err := store.Put("p", "https://host", "m", Responses); err != nil {
		t.Fatal(err)
	}
	now = now.Add(14*24*time.Hour + time.Nanosecond)
	if got, ok := store.Get("p", "https://host", "m"); ok || got != "" {
		t.Fatalf("stale value returned: %q, %v", got, ok)
	}
}

func TestCorruptStoreIsEmpty(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, fileName), []byte("not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	store := NewStore(dir)
	if got, ok := store.Get("p", "https://host", "m"); ok || got != "" {
		t.Fatalf("corrupt store Get = %q, %v", got, ok)
	}
	if err := store.Put("p", "https://host", "m", Messages); err != nil {
		t.Fatalf("Put after corruption: %v", err)
	}
}

func TestConcurrentWritesPreserveDistinctKeys(t *testing.T) {
	dir := t.TempDir()
	const count = 24
	var wg sync.WaitGroup
	errch := make(chan error, count)
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			store := NewStore(dir)
			api := Messages
			if i%2 != 0 {
				api = Responses
			}
			errch <- store.Put("provider", "https://api.example", string(rune('a'+i)), api)
		}(i)
	}
	wg.Wait()
	close(errch)
	for err := range errch {
		if err != nil {
			t.Fatal(err)
		}
	}
	store := NewStore(dir)
	for i := 0; i < count; i++ {
		want := Messages
		if i%2 != 0 {
			want = Responses
		}
		if got, ok := store.Get("provider", "https://api.example", string(rune('a'+i))); !ok || got != want {
			t.Errorf("key %d = %q, %v; want %q", i, got, ok, want)
		}
	}
}
