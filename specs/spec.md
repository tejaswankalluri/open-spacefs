# Spec — How This Project Is Documented and Maintained

> **This is the entry point for any contributor — human or AI agent.**
> It defines the documentation map, the rules for keeping specs truthful, and the
> protocol to follow in every work session. If this file conflicts with any other
> doc, this file wins until amended via the process below.

---

## 1. Documentation map

| File | What it owns | When it changes |
|---|---|---|
| `README.md` | Public-facing overview, quick start, repo layout | Rarely; only when product shape or dev workflow changes |
| `docs/` | For users: install, commands, configuration, limits, old format | When what users see or have to know changes |
| `specs/spec.md` (this file) | Meta-rules: doc ownership, task lifecycle, session protocol | Only by deliberate amendment (note it in the changelog line at bottom) |
| `specs/architecture.md` | **How the system works**: components, data model, flows, platform notes | Whenever code behavior/design changes |
| `specs/roadmap.md` | Milestones, scope boundaries, acceptance criteria | When a milestone starts/finishes, or scope changes |
| `specs/tasks.md` | **Ground truth of work state**: every task with a status | Every session that touches code |
| `specs/decisions.md` | Architecture Decision Records (ADRs) | Whenever a non-obvious technical choice is made |

## 2. Golden rules

1. **Docs ship with code.** A commit that changes behavior must update `architecture.md`
   and/or `tasks.md` in the same commit. An un-documented change is an incomplete change.
2. **`tasks.md` is always current.** Never end a session with stale checkboxes.
3. **One decision, one ADR.** Any choice affecting data layout, wire format, dependencies,
   platform strategy, or performance approach gets an ADR in `decisions.md` — even small ones.
   ADRs are immutable once accepted; supersede them with a new ADR rather than editing.
4. **No silent scope drift.** New work discovered mid-task goes into `tasks.md`
   (§ Discovered Tasks) instead of being absorbed invisibly.
5. **Verification before "done".** Never mark a task complete without running the checks
   in §5 Definition of Done.

## 3. Task conventions

- Task IDs: `T<milestone>-<nn>` (e.g., `T2-03`). Discovered tasks get IDs from the milestone
  they belong to, appended to avoid collision.
- States are plain markdown checkboxes plus an optional marker:
  - `- [ ]` todo · `- [ ] (in progress)` claimed but unfinished · `- [x]` done
- Each task states its **verification method** (test name, manual command, benchmark target).
- If a task turns out wrong or unnecessary, do not delete it — strike it through with a note:
  `~~T3-02~~ *dropped: superseded by T3-05*`.

## 4. Session protocol (for AI agents)

Work in a fresh context? Do this, in order:

1. Read this file (`specs/spec.md`).
2. Read `specs/roadmap.md` → identify the **Current Milestone** banner.
3. Read `specs/tasks.md` → resume any `(in progress)` task; otherwise take the lowest-ID
   unchecked task in the current milestone whose dependencies are done.
4. Read the relevant section of `specs/architecture.md` before writing code.
5. Implement → test → lint (see §5).
6. Update docs per Golden Rules (tasks checked off, architecture deltas written, ADR if needed).
7. Leave a one-paragraph handoff note at the bottom of `tasks.md` under **Session Log**
   (what was done, what's next, any blockers). Newest entry on top.

**Never:** rewrite spec history, delete completed tasks, skip step 6 because the change
"seemed small", or start a milestone before the previous one's exit demo passed.

## 5. Definition of Done

A task is done when **all** hold:

- `make build` succeeds
- `make test` passes (unit + integration relevant to touched packages)
- `make lint` passes
- The task's stated verification method was executed and its result noted
- Docs updated per Golden Rules
- No new TODO/FIXME left in code without a corresponding task ID

## 6. Engineering conventions

- **Language/runtime:** Go ≥ 1.23. Module path / repo: `github.com/tejaswankalluri/open-spacefs`.
- **Commits:** Conventional Commits (`feat:`, `fix:`, `docs:`, `refactor:`, `test:`, `chore:`).
  Reference task ID in the body, e.g., `Task: T1-04`.
- **Code style:** gofmt; comment only non-obvious logic; no package-level mutable globals
  outside config/logging.
- **Error handling:** wrap with `%w`; errors from network/storage layers must be retryable-
  aware (classify transient vs permanent).
- **Testing layers:** unit (no I/O) · integration (real R2, gated on env creds, tag
  `integration`) · manual FUSE demos (scripts under `deploy/dev/`). FUSE mounts cannot run
  unprivileged in all CIs — integration tests that mount are gated and documented.
- **Platform parity:** every feature must work on Linux and macOS (FUSE-T). Platform-specific
  code lives only in `internal/vfs` and build-tagged files.

## 7. Amending this spec

Propose changes as an ADR titled `ADR-###: amend spec — <topic>`. On acceptance, apply the
edit and bump the line below.

---

*Spec version: 1 · 2026-08-24 · initial version*
