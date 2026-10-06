# Setting up NEPSE Terminal on a new machine

Read this after `git clone`. It's written for both the owner and Claude Code on the new machine.
**Claude on the new machine:** walk the owner through these steps in order, check each one, and ask the owner for anything in "Bring from the old machine". Never ask for secrets to be pasted into the chat.

## 0. What lives where
| Thing | Where | How the new machine gets it |
|---|---|---|
| Code, docs, task specs/reports (`.tasks/`) | GitHub `samirduwadi/Nepse-DB` (private, branch `master`) | `git clone` |
| Clean tables + raw price files | Backblaze B2, state bundles (`state/clean.tar.gz`, `state/raw.tar.gz`, `state/VERSION.json`) | `uv run nepse sync-down` |
| Full floorsheet (102M trades) | B2, `floorsheet/year=Y/Y-MM.parquet` | `uv run nepse sync-down --floorsheet-month YYYY-MM` (per month, when needed) |
| Small tables for dashboards | MotherDuck database `nepse` | nothing to do, it's in the cloud |
| Daily + weekly updates | GitHub Actions (`daily.yml`, `weekly.yml`) | nothing to do, it runs in the cloud |
| Secrets | `.env` (local) + GitHub repo secrets | **bring `.env` from the old machine** |
| Claude's working notes | `docs/WORKING_NOTES.md` | Claude reads it (step 6) |

**Rule:** GitHub Actions is the only writer of the B2 data. Before any local work, run `uv run nepse sync-down`. Never upload from a machine that hasn't synced down first (`sync-up` refuses on a version conflict; don't force it).

## 1. Bring from the old machine (ask the owner)
1. **`.env`** (5 keys: `MOTHERDUCK_TOKEN`, `B2_KEY_ID`, `B2_APP_KEY`, `B2_BUCKET`, `B2_ENDPOINT`). Copy the file itself (USB, password manager, a private note); never through git or chat. Put it in the project root.
2. Optional: `archives/` (old floorsheet archives, about 3 GB). Only needed to rebuild history from scratch, so normally skip it.
3. Optional: Claude's memory folder `~/.claude/projects/<project-path-slug>/memory/`. Not needed if step 6 is done; `docs/WORKING_NOTES.md` has the same content.

## 2. Install the tools
- **Windows + WSL2 (Ubuntu/Kali)**, as on the old machine. Put the project on the Windows drive, e.g. `C:\Personal\Nepse` (= `/mnt/c/Personal/Nepse` in WSL), so the paths in the docs match.
- In WSL: `git`, `curl`, and **uv**: `curl -LsSf https://astral.sh/uv/install.sh | sh`.
- **Git auth:** install Git for Windows (it includes Git Credential Manager), then in WSL:
  `git config --global credential.helper "/mnt/c/Program Files/Git/mingw64/bin/git-credential-manager.exe"`.
  Then set the commit identity:
  `git config user.name samirduwadi && git config user.email samir.duwadi0@gmail.com`.
- Optional (agents): **opencode** (`curl -fsSL https://opencode.ai/install | bash`, use `~/.opencode/bin/opencode`; the Windows one on PATH is broken in WSL) and **herdr** (terminal workspace for the agents).
- Optional: `C:\Users\<you>\.wslconfig` with `memory=8GB` and `swap=8GB` if the PC has 16 GB RAM (see WORKING_NOTES: WSL memory).

## 3. Clone and install
```bash
cd /mnt/c/Personal
git clone https://github.com/samirduwadi/Nepse-DB Nepse
cd Nepse
# copy .env here (step 1)
export UV_PROJECT_ENVIRONMENT=$HOME/.venvs/nepse PATH="$HOME/.local/bin:$PATH"   # venv outside /mnt/c (much faster)
uv sync --python 3.12
uv run pytest -q          # all tests must pass
```
Add the `export` line to `~/.bashrc` (or `~/.zshrc`) so every shell has it.

## 4. Get the data
```bash
uv run nepse sync-down                          # clean tables + raw prices (~100 MB), from B2
uv run nepse sync-down --floorsheet-month 2026-10   # only if you need floorsheet days locally
uv run nepse calendar-check --from 2025-01-01   # expect: missing=0 unexpected=0 (for the months you have)
uv run nepse daily --dry-run                    # shows pending days; should be "none" if Actions is up to date
```

## 5. Check the cloud side
- GitHub → **Actions**: the latest `daily` and `weekly` runs are green.
- GitHub → Actions → **keycheck** → Run workflow: it checks MotherDuck, B2 and ntfy with the repo secrets (they're already set; nothing to copy).
- Phone: the ntfy app is subscribed to the topic (the same name as the `NTFY_TOPIC` repo secret).
- NepseAlpha ratios are blocked from GitHub, so they refresh only from a PC: run `setsid nohup scripts/run_nepsealpha_weekly.sh >/dev/null 2>&1 < /dev/null &` about once a week.

## 6. For Claude Code on the new machine
1. Read `AGENTS.md`, `ROADMAP.md` (status, step list, Handoff and the decisions log), `docs/OPERATIONS.md` and `docs/WORKING_NOTES.md`.
2. If your memory for this project is empty, save the notes in `docs/WORKING_NOTES.md` as memories (one per section), so the working rules persist.
3. Confirm with the owner where to resume: the ROADMAP "Handoff" / step list says what's next.
