# Shared helpers for codex-worker and opencode-worker. Sourced, not executed.
# Tracked in git (.claude/bin is not ignored).

# Usage text shared by both workers. $1 = worker name, $2 = tier help block.
wc_usage() {
    cat >&2 <<EOF
Usage: $1 <report-path> '<task prompt>' [persona-name]

  <report-path>  where the implementation report goes, e.g.
                 .claude/tasks/<task>/implementation-1.md
                 Relative paths resolve against the repository root. An
                 existing file is never overwritten (reports are append-only;
                 use the next iteration number).
  [persona-name] optional basename of .claude/agents/<name>.md or
                 ~/.claude/agents/<name>.md; its body (frontmatter stripped)
                 is prepended as domain guidance.

$2
EOF
}

# Astra models drain the 5-hour quota in minutes: refuse them, whatever the source.
wc_refuse_astra() {
    if [[ "${1,,}" == *astra* ]]; then
        echo "error: Astra models are blocked in this repo (quota): $1" >&2
        exit 2
    fi
}

# Temp files removed on exit unless wc_keep is set (to a file to keep).
wc_tmp=()
wc_keep=""
wc_cleanup() {
    local f
    for f in "${wc_tmp[@]}"; do
        [[ "$f" == "$wc_keep" ]] || rm -f "$f"
    done
}
trap wc_cleanup EXIT

# Sets: repo_root, dest, persona_text, report_file. Exits on error.
wc_prepare() {
    local name="$1" persona="$2"
    repo_root="$(git rev-parse --show-toplevel)"
    # Which repository rules apply. The name comes from the git common dir, so a
    # worktree of a repo counts as that repo. Unknown repos are refused rather
    # than given another repo's rules.
    local common repo_name
    common="$(git rev-parse --path-format=absolute --git-common-dir)" || exit 1
    repo_name="$(basename "$(dirname "$common")")"
    case "$repo_name" in
        rbus-broker-rs) ;;                        # wc_guard as defined below
        rbus-rs) wc_guard="$wc_guard_rbus_rs" ;;
        *)
            echo "error: no worker rules for repository '$repo_name' (known: rbus-broker-rs, rbus-rs)" >&2
            exit 2 ;;
    esac
    [[ "$dest" == /* ]] || dest="$repo_root/$dest"
    if [[ "$(basename "$dest")" == .worker-perf.jsonl || "$dest" == */ ]]; then
        echo "error: not a usable report path: $dest" >&2
        exit 2
    fi
    if [[ -e "$dest" || -L "$dest" ]]; then
        echo "error: report path already exists: $dest (use the next iteration number)" >&2
        exit 1
    fi

    persona_text=""
    if [[ -n "$persona" ]]; then
        if [[ ! "$persona" =~ ^[A-Za-z0-9._-]+$ || "$persona" == .* ]]; then
            echo "error: persona must be a plain basename: $persona" >&2
            exit 2
        fi
        local f found=""
        for f in "$repo_root/.claude/agents/$persona.md" "$HOME/.claude/agents/$persona.md"; do
            if [[ -f "$f" ]]; then found="$f"; break; fi
        done
        if [[ -z "$found" ]]; then
            echo "error: persona not found in .claude/agents or ~/.claude/agents: $persona" >&2
            exit 2
        fi
        persona_text="--- DOMAIN GUIDANCE (from the '$persona' persona, not the requester) ---
Apply this specialist's expertise to the task below. Where it conflicts with
the REPOSITORY RULES or OUTPUT REQUIREMENTS further down, those win.

$(awk 'NR==1 && $0=="---"{f=1;next} f && $0=="---"{f=0;next} f{next} {print}' "$found")

--- TASK ---
"
    fi

    mkdir -p "$(dirname "$dest")" || { echo "error: cannot create $(dirname "$dest")" >&2; exit 1; }

    # Staging file outside the repo; installed as the report at the end.
    report_file="$(mktemp "${TMPDIR:-/tmp}/$name.XXXXXX.md")" || {
        echo "error: cannot create a staging file in ${TMPDIR:-/tmp}" >&2; exit 1; }
    wc_tmp+=("$report_file")
    echo "$name target: $dest" >&2
}

# Appended to every brief. Workers do not read CLAUDE.md on their own
# (codex reads AGENTS.md), so point them at it explicitly.
wc_guard='

--- REPOSITORY RULES (from the worker harness, not the requester) ---
- Before editing, read CLAUDE.md at the repository root (if it exists) and
  follow its hard rules. Always: no unsafe code (#![forbid(unsafe_code)]), no
  C/FFI or -sys dependencies, no new dependencies unless the task names them,
  edition 2024, MSRV 1.85.
- Touch only the files the task names. No unrequested refactors or renames.
- Never run git add, git commit, git push, git reset, git checkout, git stash,
  or anything that changes branches or history. Leave changes unstaged.
- The C reference broker is rdkcentral/rbus in ../rbus, pinned at 4d7b2fd.
  Read it with `git -C ../rbus show 4d7b2fd:<path>`, not the working tree.
  Never copy its code into this repo: reimplement, and cite it as
  `rbus <path>:<line>` in comments where behaviour is ported.
- ../rbus-rs is a read-only reference (rbus-testkit; rbus-wire now lives in
  crates/rbus-wire). Never edit it.
- After editing Rust files, run `cargo fmt --all`.

--- OUTPUT REQUIREMENTS (from the worker harness, not the requester) ---
You are an implementation worker. You MAY create, edit and delete files within
the task scope. Your report is captured from your FINAL MESSAGE only, so emit
the complete report, in full, as that final message. It MUST include:
1. Every file you created, modified or deleted
2. A short summary of each change and why
3. Every command you ran, with its literal output (exit codes included)
4. Any issues, risks, or deviations from the task
Do not truncate or summarise the report and do not say it was saved anywhere.'

# The same brief tail for work run inside the rbus-rs repository (selected by
# wc_prepare). The OUTPUT REQUIREMENTS block is reused from wc_guard above so
# there is one copy of it.
wc_guard_rbus_rs='

--- REPOSITORY RULES (from the worker harness, not the requester) ---
- This repository is rbus-rs. Before editing, read CLAUDE.md at the repository
  root and follow its hard rules: no unsafe code (#![forbid(unsafe_code)]), no
  C/FFI or -sys dependencies, no new dependencies unless the task names them,
  edition 2024, MSRV 1.85. Published crate sources and docs must not cite
  docs/ files or design, decision, feature or milestone IDs (CLAUDE.md,
  "Releasing").
- Touch only the files the task names. No unrequested refactors or renames.
  Keep every existing public API unchanged unless the task says otherwise.
- Never run git add, git commit, git push, git reset, git checkout, git stash,
  or anything that changes branches or history. Leave changes unstaged.
- The C reference is third_party/rbus, a pinned submodule (e8cf808). If that
  directory is empty, read it with `git -C ../rbus show e8cf808:<path>`. Never
  edit or copy it: reimplement.
- ../rbus-broker-rs is a separate project. Never edit it.
- Tests that need a real rtrouted or a container are run by a human, not by
  workers: do not run docker or podman. Report such tests as "not run".
- After editing Rust files, run `cargo fmt --all`.

--- OUTPUT REQUIREMENTS'"${wc_guard#*--- OUTPUT REQUIREMENTS}"

# JSON string escaping for the perf log (backslash, quote, control chars).
wc_json_escape() {
    local s="${1//\\/\\\\}"
    s="${s//\"/\\\"}"
    printf '%s' "$s" | tr -d '\000-\037'
}

# Installs the staged report and logs timing. $1 name, $2 model, $3 status.
wc_finish() {
    local name="$1" model="$2" status="$3"
    umask 077   # report and log only; the worker process has already exited
    if [[ -z "$(tr -d '[:space:]' <"$report_file")" ]]; then
        echo "error: $name produced no report (exit $status); nothing written to $dest" >&2
        [[ $status -eq 0 ]] && status=1
        exit "$status"
    fi
    if [[ $status -ne 0 ]]; then
        local body
        body="$(cat "$report_file")"
        printf '> **WORKER RUN FAILED (exit %d).** The text below is the last message captured\n> before the failure and may be partial. Check the diff directly.\n\n%s\n' \
            "$status" "$body" >"$report_file"
    fi
    # Copy to a partial file next to the destination, then hard-link it into
    # place: ln fails if $dest exists, so a concurrent run is never overwritten
    # and a failed copy never leaves a half-written report at $dest.
    local partial
    partial="$(mktemp "$dest.partial.XXXXXX")" || {
        echo "error: cannot write next to $dest; report kept at $report_file" >&2
        wc_keep="$report_file"; exit 1; }
    wc_tmp+=("$partial")
    if ! command cp "$report_file" "$partial" || ! ln -T "$partial" "$dest" 2>/dev/null; then
        echo "error: cannot create $dest (it may have appeared during the run); report kept at $report_file" >&2
        wc_keep="$report_file"
        exit 1
    fi
    {
        local log="$repo_root/.claude/tasks/.worker-perf.jsonl"
        mkdir -p "$(dirname "$log")" && [[ ! -L "$log" ]] &&
            printf '{"worker":"%s","model":"%s","report":"%s","exit":%d,"duration_s":%d,"ts":"%s"}\n' \
                "$name" "$(wc_json_escape "$model")" "$(wc_json_escape "$dest")" "$status" \
                "$((SECONDS - wc_start))" "$(date -u +%FT%TZ)" >>"$log"
    } 2>/dev/null || true
    echo "$name report written to: $dest" >&2
    exit "$status"
}
