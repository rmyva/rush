# Non-interactive model/effort isolation

`rush run --model`, `--fast-model`, and `--effort` select values for that invocation only. They do not rewrite a session's saved model or reasoning-effort preferences. A later run attached to the same session does not inherit those command-line overrides unless they are supplied again. This keeps automation runs from changing choices later used by interactive sessions.

Append `@low`, `@medium`, or `@high` to `--model` or `--fast-model` to select reasoning effort. For example, `rush run --model openai/gpt-5@high --role smart "Explain this change"` uses `openai/gpt-5` as the model and sets the same effort as `--effort high`. A `--fast-model` suffix applies to the fast model only, including delegations that use it; with `--role fast` it is also the run's effort. A suffix with no model name is accepted only with `--role fast`. Suffixes and `--effort` values that conflict on the same slot are rejected.

This is specifically about model and effort overrides; it does not imply that all `rush run` options are transient. System-prompt/session behavior is governed separately.

The web session model selectors remain session preferences: web-selected models and effort levels continue to be saved and applied to subsequent turns.
