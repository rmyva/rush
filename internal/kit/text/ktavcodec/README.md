# internal/kit/text/ktavcodec

Lossless JSON ⇄ Ktav 0.9.0 codec for Rush-owned configuration documents.
This is the K0 lane deliverable: later migration lanes call
`ConvertJSONToKtav` and nothing else.

## Import rule (repository-wide)

The **only** Ktav import allowed anywhere in the repository is
`github.com/ktav-lang/golang/pure`. The root package
`github.com/ktav-lang/golang` (purego C-ABI wrapper), its `internal/*`
(including the native backend), and `github.com/ebitengine/purego` are
forbidden in all code, tests included. The gate lives in `.golangci.yml`
(depguard) and `.github/workflows/ktav-purity.yml`. `pure` is
standard-library-only; public API: `Loads`, `LoadsStrict`, `LoadsInto`,
`Dumps`, `DumpsForceStrings`, `EmitCanonical`, `FormatSource`,
`CanonicalFromSource`, and the source editors `EditValueSegments`,
`InsertValueSegments`, `RemoveValueSegments`.

## API

- `ParseJSONLossless(b []byte) (Tree, error)` — exactly one complete
  JSON document; duplicate decoded keys at every depth, invalid UTF-8,
  lone surrogate escapes and trailing data are refused; numbers stay
  `json.Number` (source lexeme, no float64 round trip).
- `EncodeKtav(t Tree) ([]byte, error)` — canonical Ktav via
  `pure.EmitCanonical`; typed sentinel refusals (scalar root, empty
  key, CR byte, int64 overflow, binary64 overflow, value-changing
  decimals, multiline whitespace collisions). Never silently converts
  numbers to strings.
- `DecodeKtav(b []byte) (Tree, error)` — strict parse
  (`pure.LoadsStrict`), mapped back onto `json.Number` so `Equivalent` can compare.
- `ToJSON(t Tree) ([]byte, error)` — deterministic JSON: sorted keys, no
  HTML escaping, one trailing newline.
- `Equivalent(a, b Tree) error` — exact semantic equality; numbers by
  exact mathematical value via `math/big`; the error names the JSON
  path of the first difference and never prints values.
- `EditKtav(prev []byte, next Tree) ([]byte, error)` — applies the
  difference between the document in `prev` and `next` as literal-segment
  source edits (removals, replacements, then insertions, sorted keys), so
  comments, spelling, layout, BOM and line endings outside the edited
  ranges survive. The result is decoded and compared with `next`; an
  equivalent tree returns `prev` unchanged. Any refusal or mismatch is
  `ErrEditFallback` (never partial bytes, never values in the message);
  the caller regenerates canonically with `ConvertJSONToKtav`.
- `ConvertJSONToKtav(jsonBytes []byte) ([]byte, error)` — parse → encode
  → strict decode → equivalent; any failure returns an error and no bytes.

## Corpus (vendoring + refresh)

`testdata/spec-0.9` is vendored from the Ktav spec conformance corpus:
repo `github.com/ktav-lang/spec`, path `versions/0.9/tests`, pinned to
commit `e946fa0a2c4fbc0529c4f47c6f0ee516c0216a76` — the spec gitlink of
the pinned `github.com/ktav-lang/golang v0.9.0` module (the spec repo
has no `v0.9` tag; that commit is the 0.9 release tree).
`LICENSE-MIT` and `LICENSE-APACHE` are kept byte-for-byte from the corpus
root; fixture files must never be modified by hand. Categories: `valid`,
`invalid`, `unrepresentable`, `parseable-unrepresentable`, `strict-lossy`.
The 0.9 tree adds the 75 `invalid/diagnostics09` source-diagnostics
fixtures (30 EOF + 42 malformed UTF-8 + 3 escape spans), whose oracles
pin `expected_location` (1-based line, raw-byte UTF-8 start, exactly one
of `end` or `minimum_end`).

To refresh, clone the pinned commit into a NEW EMPTY, untracked directory
inside the worktree (never clone into the current directory and never
into an existing tracked directory), copy only the corpus tests plus the
two license files into `testdata/spec-0.9`, then delete the clone:

```sh
# From the worktree root. .spec-0.9-vendor must not exist beforehand; git
# clone fails if the path is nonempty, so nothing is ever deleted before
# cloning. It is scratch space only and is removed at the end. Do NOT run
# `git clone` inside internal/kit/text/ktavcodec or any other tracked directory.
git clone https://github.com/ktav-lang/spec .spec-0.9-vendor
git -C .spec-0.9-vendor checkout e946fa0a2c4fbc0529c4f47c6f0ee516c0216a76
rm -rf internal/kit/text/ktavcodec/testdata/spec-0.9
cp -R .spec-0.9-vendor/versions/0.9/tests/. internal/kit/text/ktavcodec/testdata/spec-0.9/
cp .spec-0.9-vendor/LICENSE-MIT .spec-0.9-vendor/LICENSE-APACHE internal/kit/text/ktavcodec/testdata/spec-0.9/
# testdata/spec-0.9/.gitattributes is Rush-local (not in the corpus): recreate it, or
# the repository rule `* text=auto eol=lf` rewrites the CRLF fixtures.
printf '%s\n' '# Conformance fixtures are byte-exact (CRLF, BOM, invalid UTF-8): never normalize.' '* -text -diff' > internal/kit/text/ktavcodec/testdata/spec-0.9/.gitattributes
rm -rf .spec-0.9-vendor
```

After a refresh, `git check-attr text diff -- <a CRLF fixture>` must print `text: unset` and `diff: unset`.

Then keep `manifest.json` (exact per-category counts; the conformance runner
fails on drift, unknown/empty category, or skipped fixture) and the pinned
`expectedCounts` in `conformance_test.go` in sync with the new corpus.
