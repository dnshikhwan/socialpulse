---
name: dev-workflow
description: >-
  SocialPulse issue → branch → PR workflow. Use this skill when the user wants to start work on a
  GitHub issue, open a pull request, or create a new plan issue in this repo.
  Subcommands - start <issue#>, pr, new-issue.
---

# dev-workflow

Shared by Claude Code (via the stub in `.claude/skills/dev-workflow/`) and Antigravity (reads this file directly from `.agents/skills/`). Keep it tool-neutral.

Automates the conventions in `AGENTS.md` → "Development workflow". That section is the source of truth; if it and this skill disagree, follow `AGENTS.md` and tell the user this skill is out of date.

Repo: `dnshikhwan/socialpulse`. Default/integration branch: `develop`.

Parse the first word of the arguments as the subcommand. If none is given, check whether the current branch matches `<type>/<n>-<slug>`: if yes, assume `pr`; otherwise ask which subcommand.

## `start <issue#>`

1. `gh issue view <n> --comments` — read the plan **and all comments** (hand-off notes from earlier sessions).
2. Stop and tell the user if the issue is closed, labelled `blocked`, or lists `Depends on #N` where #N is still open (`gh issue view N --json state`).
3. Ensure a clean working tree (`git status --porcelain`). If dirty, stop and ask.
4. Determine the branch type from the issue's `type:*` label: `type:feature`→`feat`, `type:infra`→`infra`, `type:docs`→`docs`, `type:bug`→`fix`, `type:chore`→`chore`. Use `test`/`refactor` only if the issue is clearly that.
5. Slug: 2–5 kebab-case words from the title **without** the `plan(N)- ` prefix, dropping filler words (e.g. "plan(3)- Build YouTube extractor with comment sampling" → `youtube-extractor`).
6. If a branch `*/<n>-*` already exists locally or on `origin`, switch to it and `git pull` instead of creating a new one.
   Otherwise: `git switch develop && git pull --ff-only && git switch -c <type>/<n>-<slug>`.
7. Summarise the plan for the user: goal, unticked tasks, done-when criteria, and anything from the comments. Then begin implementing unless the user only wanted setup.

## `pr`

1. Get the issue number from the branch name (`<type>/<n>-<slug>`). If it doesn't match, stop and ask.
2. Run the checks that exist (skip ones whose tooling isn't set up yet, and say so):
   - `uv run ruff check .` and `uv run ruff format --check .`
   - `uv run pytest`
   - `dbt build` if `warehouse/` changed; `terraform fmt -check` + `terraform validate` if `infra/` changed
   If any fail, stop and report — do not open the PR.
3. Scan the diff against `develop` for secrets / forbidden files (`.env`, `*.tfvars`, `*.tfstate`, service-account JSON, API-key-looking strings). If found, stop and tell the user.
4. Push: `git push -u origin HEAD`.
5. Title: `<type>(<scope>): <summary> (#<n>)`. Type from the branch prefix; scope from the main folder touched (`ingestion`, `warehouse`, `ai`, `app`, `orchestration`, `infra`, `ci`, `docs`, `repo`); summary lowercase imperative, from the issue title with the `plan(N)- ` prefix removed.
6. Body: fill every section of `.github/pull_request_template.md` truthfully (real test commands and results; tick only checklist items that are actually true). Include `Closes #<n>`. End with the PR attribution line from the session's instructions, if any.
7. `gh pr create --base develop --title "<title>" --body-file <tmpfile>`.
8. Tick completed tasks in the issue body (`gh issue view <n> --json body` → edit → `gh issue edit <n> --body-file …`).
9. Report the PR URL. **Never merge** — the user reviews and merges.
10. Teach the issue — see "Teach-back" below. The issue is not finished until this is done.

## Teach-back (after every issue)

This is a resume project: the user must be able to explain and defend everything in it in an interview. After opening the PR, teach what was built, in the chat. Assume the user is learning these tools, and define jargon the first time you use it.

1. **Big picture:** the problem this issue solved and where it fits in the pipeline.
2. **Walkthrough:** the important files in reading order, with `file:line` references. Explain what the code does and why, not every line.
3. **Concepts:** the 3–5 ideas or tools introduced, each in plain English with an example from this diff.
4. **Decisions:** why this approach, which alternative was realistic, and the trade-off. Say so honestly if a choice was just a default.
5. **Try it:** 2–3 commands or small experiments the user can run, including one that breaks something on purpose, with what to expect.
6. **Interview practice:** 3 likely questions about this work. Ask them and wait for the user's answers before giving model answers, then correct gaps.
7. **Resume line:** one bullet describing the work, claiming only what is actually built and verified.

Keep it focused on this issue — about a 10-minute read.

## `new-issue`

1. Gather from the conversation (ask only for what's missing): title, phase, type, plan content, dependencies.
2. Write the body using the sections of `.github/ISSUE_TEMPLATE/plan.md` (Goal, Context + `Depends on:`, Tasks as checkboxes, Files, Tests, Done when, Out of scope). Tasks should be concrete enough that another agent can implement them without this conversation.
3. Title: `plan(N)- <short imperative summary>`. N is the next plan number across the whole project (not per phase, and not the GitHub issue #):
   `gh issue list --state all --limit 500 --json title -q '.[].title'` → take the highest `N` matching `^plan\((\d+)\)- ` and add 1 (start at 1 if none). When creating several plans in one go, number them in implementation order.
   Non-plan issues (e.g. a bug found later) use a plain title without the prefix.
4. `gh issue create --title "…" --label phase-<N> --label type:<type> --milestone "<milestone title>" --body-file <tmpfile>`.
   Milestones: `Phase 1 - Ingestion & Warehouse`, `Phase 2 - Orchestration & Alerting`, `Phase 3 - AI Layer & Web App`, `Phase 4 - Deploy to GCP & Launch`.
   Add `blocked` if a dependency is open or external setup (API keys, GCP project) is still missing.
5. Report the issue URL.

## Stopping mid-issue

If the session ends before the issue is done, post a hand-off comment: `gh issue comment <n> --body "…"` with **Done**, **Next**, **Notes/surprises**. Push the branch so the next session (Claude Code or Antigravity) can continue.
