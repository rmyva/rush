package ktavcodec

import (
	"errors"
	"strconv"

	"github.com/ktav-lang/golang/pure"
)

// ErrEditFallback marks an edit that cannot be applied losslessly to the source
// text; the caller regenerates the document canonically instead.
var ErrEditFallback = errors.New("ktavcodec: source edit requires canonical fallback")

type editFallbackError struct{ cause error }

func (e *editFallbackError) Error() string { return ErrEditFallback.Error() }
func (e *editFallbackError) Unwrap() []error {
	return []error{ErrEditFallback, e.cause}
}

// Seams for the tests that force a wrong edit; production values are the pure API.
var (
	editKtavSegment   = pure.EditValueSegments
	insertKtavSegment = pure.InsertValueSegments
	removeKtavSegment = pure.RemoveValueSegments
)

// EditKtav applies the difference between the document in prev and next as
// literal-segment source edits, so comments, key spelling, layout, BOM and line
// endings outside the edited ranges survive. The result is decoded and compared
// with next before it is returned. A no-op returns prev unchanged. Any refusal or
// mismatch is ErrEditFallback and never partial bytes; errors carry no values.
func EditKtav(prev []byte, next Tree) ([]byte, error) {
	old, err := DecodeKtav(prev)
	if err != nil {
		return nil, fallbackEdit(err)
	}
	if err = validateTree(next, nil); err != nil {
		return nil, fallbackEdit(err)
	}
	if Equivalent(old, next) == nil {
		return prev, nil
	}
	out, err := editTree(string(prev), old, next, nil)
	if err != nil {
		return nil, fallbackEdit(err)
	}
	got, err := DecodeKtav([]byte(out))
	if err != nil {
		return nil, fallbackEdit(err)
	}
	if err = Equivalent(got, next); err != nil {
		return nil, fallbackEdit(err)
	}
	return []byte(out), nil
}

func fallbackEdit(err error) error {
	var pe *pure.Error
	var red *redactedError
	if errors.As(err, &pe) && !errors.As(err, &red) {
		err = newRedactedError("ktav edit", nil, pe)
	}
	return &editFallbackError{cause: err}
}

// editTree edits src so that the value at path changes from old to next. Within
// an object the order is removals, replacements (recursing), then insertions, in
// sorted key order. A key missing from old is inserted with its whole subtree.
// Arrays of equal length recurse per index; any other change replaces the array.
func editTree(src string, old, next Tree, path []string) (string, error) {
	om, oldMap := old.(map[string]any)
	nm, nextMap := next.(map[string]any)
	if oldMap && nextMap {
		var err error
		for _, k := range sortedMapKeys(om) {
			if _, kept := nm[k]; !kept {
				if src, err = removeKtavSegment(src, appendPath(path, k)); err != nil {
					return "", err
				}
			}
		}
		for _, k := range sortedMapKeys(nm) {
			if ov, exists := om[k]; exists && Equivalent(ov, nm[k]) != nil {
				if src, err = editTree(src, ov, nm[k], appendPath(path, k)); err != nil {
					return "", err
				}
			}
		}
		for _, k := range sortedMapKeys(nm) {
			if _, exists := om[k]; !exists {
				if src, err = insertKtavSegment(src, appendPath(path, k), nm[k]); err != nil {
					return "", err
				}
			}
		}
		return src, nil
	}
	oa, oldArr := old.([]any)
	na, nextArr := next.([]any)
	if oldArr && nextArr && len(oa) == len(na) {
		var err error
		for i := range oa {
			if Equivalent(oa[i], na[i]) != nil {
				if src, err = editTree(src, oa[i], na[i], appendPath(path, strconv.Itoa(i))); err != nil {
					return "", err
				}
			}
		}
		return src, nil
	}
	if len(path) == 0 {
		return "", errors.New("ktav edit: root value is not an object")
	}
	return editKtavSegment(src, path, next)
}

func appendPath(path []string, key string) []string {
	out := make([]string, len(path), len(path)+1)
	copy(out, path)
	return append(out, key)
}
