# Guidelines for AI Agents

This document defines the operational standards for AI agents working in this
repository.

## Canonical Sources and Precedence

When guidance appears in multiple files, use this order:

1. Machine-enforced configuration:
   - `.flake8`
   - `.editorconfig`
   - `setup.cfg`
   - `githooks/pre-commit`
   - `validate-file-quality.sh`
2. Canonical prose reference:
   - `CODING_STANDARDS.md`
3. Short summary for agent bootstrap:
   - `.github/copilot-instructions.md`

If a conflict is found, follow the higher-priority source and update docs to
remove the conflict.

## Rule Scope

- **79-character line length:** Python files only (`*.py`)
- **Trailing whitespace (spaces/tabs):** all code and config files
- **Markdown files:** trailing whitespace is allowed for formatting/rendering
- **Line endings:** LF only for all text files

## String Interpolation

- Prefer f-strings over percent-style replacement interpolation (`%s`, `%r`,
  etc.) in new and changed Python code, including logs, exceptions and tests.
  `str()` and other legitimate string-building alternatives remain valid.
  Preserve output and intentional templates; avoid unrelated cleanup.
  Follow [String interpolation](CODING_STANDARDS.md#string-interpolation).

## Datetime Conventions

- Trust provided datetimes to share common source locale/timezone settings.
  dhtrader does not know those settings; do not infer or correct differences.
  Use `dt_as_*` helpers for representation. Follow
  [Datetime conventions](CODING_STANDARDS.md#datetime-conventions).

## Naming

- Include concrete domain object types, not just role qualifiers, in new or
  renamed symbols. Follow
  [Domain object naming](CODING_STANDARDS.md#domain-object-naming).

## Agent Tool Restrictions

- **Never use Pylance**, including Pylance MCP tools, refactorings,
  diagnostics, profiling, or skills that require invoking Pylance.
  Use direct file inspection, repository tools, and runtime tests instead.

## File Editing Method

- **Always prefer editor/file-edit tools over terminal tools** for file
  changes, including bulk mechanical edits such as project-wide renames,
  even when a terminal command would be shorter.
- Prefer editor/chat review in this order: per-change **Keep/Undo**, then
  per-file **Keep/Undo**, then diffs or Source Control. Use per-change
  Keep/Undo whenever available, including when reintroduced by a future
  update. Missing Keep/Undo controls do not block editing with available
  file-edit tools.
- Use terminal tools to modify files only when the change cannot be made
  with available editor/file-edit tools. In an interactive chat session,
  explain why terminal tools are necessary, describe the proposed change,
  and request permission from the operator. Wait for explicit approval
  before proceeding.
- This approval rule covers terminal writes and scripts that rewrite files,
  including `sed -i`, `perl -pi`, `awk`, shell redirection (`>`, `>>`),
  `tee`, and terminal `patch`.
- Terminal commands remain appropriate for read-only inspection (`rg`,
  `git status`, `git diff`), tests, linters, and validation scripts.
  Commands that modify files must follow the editing rule above.

## Required Workflow

Before editing:

1. Read `CODING_STANDARDS.md` if rule details are needed.
2. Prefer config-driven enforcement over ad-hoc rules.
3. Prefer editor/file-edit tools, with per-change Keep/Undo review first,
   then per-file Keep/Undo, then diffs or Source Control. If terminal editing
   is necessary in interactive chat, explain why and obtain operator
   permission before proceeding.

After editing:

1. For Python files, run lint/validation checks used by the repo.
2. For all edited text files, run `validate-file-quality.sh <file>`.
3. Fix violations before presenting changes.

## Test Time Mocking

- Never patch `sleep`, `monotonic` or `time` on a module's `time` attribute in
  tests; that changes the shared `time` module for every thread, including
  pymongo's background monitors. Use the `module_time` fixture in
  `tests/conftest.py`. Follow
  [Mocking time in tests](CODING_STANDARDS.md#mocking-time-in-tests).

## New Data Class Checklist

When creating any new data class (one that is stored, retrieved,
or serialized), verify each item before presenting the code:

- [ ] `to_json()` uses `deepcopy(self.__dict__)` as the base; only
      adds inline conversions for fields that require normalization.
- [ ] `to_clean_dict()` is simply `json.loads(self.to_json())`.
- [ ] `from_dict()` uses `d["key"]` direct access (no `.get()` with
      silent defaults) for every field.
- [ ] `uniq_id` generated via `new_uuid()` from `dhcommon`;
      all other id fields derived from it, not generated separately.
- [ ] `*_id_short` preserves the full human-readable prefix and
      replaces only the uuid suffix with its last 8 hex chars.
- [ ] `created_epoch` (int) and `created_dt` (ISO string) both
      present; one derived from the other.
- [ ] `_EQ_FIELDS` frozenset declared as a class variable listing
      every attribute compared by `__eq__`.
- [ ] `_EQ_EXCLUDE` frozenset declared as a class variable listing
      every attribute intentionally excluded from `__eq__`, with an
      inline comment per entry explaining why (derived, config, etc.).
- [ ] `__eq__` uses `all(getattr(self, f) == getattr(other, f) for f
      in self._EQ_FIELDS)` — not hand-rolled attribute chains.
- [ ] `_EQ_FIELDS | _EQ_EXCLUDE` exactly covers `instance.__dict__`
      with no gaps and no phantom entries.
- [ ] Unit tests cover: construction defaults, all-fields construction,
      `to_json` returns valid JSON, `to_clean_dict` matches parsed
      `to_json`, mutation of the returned dict does not affect the
      instance, and `from_dict` round-trip.
- [ ] A `test_ClassName_eq_covers_all_attributes()` test exists that
      accepts `assert_eq_fields_cover_instance` as a fixture parameter
      and calls it with the instance.
- [ ] A `test_ClassName_eq_field_sensitivity()` test exists that
      accepts `run_eq_field_sensitivity` as a fixture parameter and
      verifies: (1) a deepcopy of the instance equals the original;
      (2) setting each `_EQ_FIELDS` member to the sentinel causes
      inequality; (3) setting each truly-excluded `_EQ_EXCLUDE` member
      to the sentinel does not affect equality.  For classes using
      `sub_eq()`, `parameters` is filtered from the truly-excluded loop
      and tested separately to confirm it does cause inequality.

## Related Files

- `CODING_STANDARDS.md` - canonical rule definitions and validation commands
- `.flake8` - Python linting and line-length enforcement
- `.editorconfig` - editor-level consistency rules
- `setup.cfg` - centralized pytest and coverage configuration
- `githooks/pre-commit` - pre-commit enforcement entry point
- `validate-file-quality.sh` - file-level validation helper

## Logging and Comments

- Follow [Documentation ownership](CODING_STANDARDS.md#documentation-ownership)
  for function/method docstrings and related inline comments.
- Reference code in documentation by fully qualified symbol name, never by
  source line number (`#L123` anchors, `file.py:123`); see the same section.
- **`log.critical` before every `raise`**: include function
  name and the triggering value; applies whether the
  exception exits the script or propagates to a caller.
- **`log.error`** for non-raising error conditions only
  (unexpected states logged but execution continues).
- **`log.info`/`log_say` entry and exit** on every public
  store/retrieve/delete/list/review function; `log_say` for
  console-visible messages, `log.info` for file-only.
  Exception: `store_indicator_datapoints()` processing/storage/completion
  messages use DEBUG; the calling workflow keeps per-indicator
  stored/skipped summaries at INFO.
- **`log.debug`** for timing (`log_timer()`), per-item loop
  detail, and test-mode overrides — not visible in normal
  operation.
- **Timing**: name start timestamps `time_<stage>` and assigned elapsed
  durations `elapsed_<stage>`, including accumulators. Prefix private attributes
  with `_time_` / `_elapsed_`. Inline elapsed calculations are valid; do not
  introduce assignments solely for naming. Use `log_timer()` at DEBUG after
  meaningful stages. Preserve checkpoint labels and serialized/API field names
  in naming-only refactors. See [Timing pattern](CODING_STANDARDS.md#timing-pattern).
- **Inline comments** describe intent, not restatement of
  code; required before every non-obvious block.
- **No logging in unit tests.**
