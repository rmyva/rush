package apibatch

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// served createBatchHandler. A duplicate items array with hidden logic is
// refused before submit; visible P1 fields reach the submit seam.
func TestCreateBatchHandlerRejectsDuplicateItemsWithHiddenLogic(t *testing.T) {
	handler := (&APIBatchService{}).createBatchHandler()
	do := func(t *testing.T, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/batches", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	hidden := `{"mode":"parallel","items":[{"id":"a","needs":["b"],"if":"failure()","tool":"view","input":{}}],"items":[{"tool":"view","input":{}}]}`
	rec := do(t, hidden)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), "duplicate_field", "the typed parser diagnostic reaches the problem detail")

	// The visible-last-array placement is now accepted by the logic-enabled parser.
	// The zero-value service fails only after parsing/admission reaches submit.
	visible := `{"mode":"parallel","items":[{"id":"a","tool":"view","input":{}}]}`
	rec = do(t, visible)
	require.NotEqual(t, http.StatusBadRequest, rec.Code, rec.Body.String())

	// Later-lane fields remain closed at this served boundary.
	later := `{"mode":"parallel","items":[{"answers":{},"tool":"view","input":{}}]}`
	rec = do(t, later)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), "not_yet_available", "a later-lane spelling stays a typed not_yet_available diagnostic")
}

func TestCreateBatchHandlerRejectsResumableAsCLIOnly(t *testing.T) {
	handler := (&APIBatchService{}).createBatchHandler()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/batches", strings.NewReader(`{"mode":"parallel","resumable":true,"items":[{"tool":"view","input":{}}]}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), "resumable batches are CLI-only")
}

// The /tasks convenience route keeps its own strict, mode-less DTO: a
// resumable declaration is an unknown field there, refused with 400 before
// any batch intake runs.
func TestCreateTaskHandlerRejectsResumableAsUnknownField(t *testing.T) {
	handler := (&APIBatchService{}).createTaskHandler()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/tasks", strings.NewReader(`{"prompt":"p","resumable":true}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	// The problem detail stays generic; the strict DTO (DisallowUnknownFields)
	// is what refuses the declaration before any batch intake runs.
	require.Contains(t, rec.Body.String(), "invalid request body")
	var payload apiTaskRequest
	dec := json.NewDecoder(strings.NewReader(`{"prompt":"p","resumable":true}`))
	dec.DisallowUnknownFields()
	err := dec.Decode(&payload)
	require.Error(t, err)
	require.Contains(t, err.Error(), "resumable")
}
