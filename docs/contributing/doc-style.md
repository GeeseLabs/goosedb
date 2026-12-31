---
title: Documentation Style Guide
description: Writing conventions for GooseDB documentation, architecture pages, benchmarks, blog posts, and changelog entries.
---

# GooseDB Documentation Style Guide (v1)

Applies to `README.md`, `ARCHITECTURE.md`, every page under `docs/`, and `CHANGELOG.md`. Target readers are engineers comfortable with Rust and SQL who are meeting GooseDB for the first time.

## 1. Conclusions First, Details Second

- The opening paragraph of each page and section answers "what is this and why does it exist?" in at most three sentences. Put implementation details below or on child pages.
- A reader who reads only the first paragraph of every section should be able to explain what the module does.

## 2. One Concept per Paragraph

- If a paragraph introduces more than one new concept, split it.
- Keep at most **two** code identifiers (type names, function names, configuration keys) per sentence. Split longer sentences or use a list.
- Avoid nested parentheses. If a parenthetical remark matters, make it its own sentence.

## 3. Terminology & Product Naming

- Use **GooseDB** for the product in prose and titles. Use `goose` only for the CLI binary and `pygoose` for the Python package.
- Define each technical term in plain words on first use — for example, "morsel: one scheduled unit of work, usually a slice of rows from a row group."
- Keep shared definitions in `docs/reference/glossary.md` ([Glossary](../reference/glossary.md)) and link there on first use.
- Use one name per concept. Put code identifiers in backticks and prefer plain nouns in prose ("memory pool", with `MemoryPool` when needed).

## 4. Numbers and Constants

- Explain the meaning and source of every constant — for example, "up to 64 buckets per partition (`SHUFFLE_BUCKETS`)."
- Put tunable thresholds and caps on dedicated subpages; main overview pages only state that a bound exists and link to the reference page.

## 5. What Not to Write

- Do not write project history ("used to be X, now changed to Y"); history belongs in `CHANGELOG.md` and commit messages.
- Do not name or compare against external engines in Guide, Reference, or Architecture docs. **Exemption**: the homepage benchmark chart, **Benchmarks** (`/benchmarks/`), and **Blog** (`/blog/`) pages may compare against external engines, provided they include exact versions, methodology, reproducible commands, and honestly list slower queries.
- Do not use marketing adjectives ("blazing fast", "powerful"); replace them with verifiable facts.

## 6. Structure

- `ARCHITECTURE.md` holds only: one data-flow diagram, one paragraph per crate (what it owns and why the boundary is there), and an index of cross-cutting mechanisms. Target length: under 200 lines.
- Put detailed topics under `docs/architecture/<topic>.md`, one topic per page, starting with "what and why".
- End each architecture subpage with a "Code entry points" section listing key module paths.

## 7. CHANGELOG

- Start every entry with the user-observable change: "`goose --timing` now writes query timing to stderr." rather than "Refactor timing path in output.rs."
- One change per entry. Pure internal refactors stay out of `CHANGELOG.md` unless they change performance or behavior, in which case report the observable impact ("SF10 Q09 is ~15% faster").
- Do not rewrite historical entries.

### Writing New Entries: Focus on What Users Notice

- First sentence answers: what will a user see, use, or need to change after upgrading? The subject is a user-facing surface: command, SQL, setting, API, output, or error message.
- Template: "`<user-facing surface>` now `<new behavior>`." Add "Previously `<old behavior>`." when clarifying a fix, without narrating implementation internals.
- Performance entries state workload, data scale, and delta (matching `CONTRIBUTING.md`): "SF10 Iceberg Q18 cold query is ~15% faster."
- Flag breaking changes explicitly and state what callers must update: "`--scratch` was renamed to `--scratch-dir`; the old flag is no longer accepted."
- Fold follow-up fixes made during development into the final feature description; internal refactors and tooling updates belong in the PR description.
- Self-check: can a user who never reads the source code tell whether this entry affects them? If not, rewrite it.

## 8. Lossless Rewrites

- When reorganizing or rewriting documentation, keep a mapping from every original fact to its new home (page and section), or record an explicit deletion reason.
- Only three deletion reasons are allowed: contradicts the code (cite the file), duplicate, or historical narration.

## 9. Architecture Diagrams

- Structured diagrams on `goosedb.org` live in `docs/.vitepress/diagrams/catalog.ts` and render through the global `<ArchDiagram id="..." />` component. Do not hand-code pixel coordinates or raw inline SVG in Markdown pages.
- Choose one of the three declarative layouts defined in `docs/.vitepress/diagrams/types.ts`:
  - `pipeline` — ordered stage chains with optional parallel sub-items and a feedback loop.
  - `layers` — vertical architectural stacks with named bands, weighted boxes, and strict boundary dividers.
  - `topology` — grid-placed zones (`(col, row)` coordinates), typed nodes, and orthogonally routed connectors.
- Every diagram must specify a unique kebab-case `id`, `title`, and accessible `description`, and every crate name, operator, or protocol must match the codebase.
- Validate all diagram definitions and Markdown references before committing:

```bash
node docs/scripts/check-diagrams.mjs
npm --prefix docs run build
```
