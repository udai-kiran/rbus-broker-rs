---
description: Implementation worker for .claude/bin/opencode-worker. Shell guard rails (text patterns, not a sandbox) deny git commands that stage or change history/branches/config (any flags before the verb), recursive rm, docker and sudo; edits and shell commands touching .claude/ or .opencode/ (reports, harness, these rules) are denied. Local only (.opencode/ is git-ignored).
mode: primary
permission:
  edit:
    "*": allow
    ".claude/**": deny
    ".opencode/**": deny
  external_directory: allow
  shell:
    "*": allow
    "*git* add*": deny
    "*git* commit*": deny
    "*git* push*": deny
    "*git* reset*": deny
    "*git* checkout*": deny
    "*git* switch*": deny
    "*git* stash*": deny
    "*git* rebase*": deny
    "*git* merge*": deny
    "*git* clean*": deny
    "*git* restore*": deny
    "*git* cherry-pick*": deny
    "*git* revert*": deny
    "*git* tag*": deny
    "*git* branch*": deny
    "*git* worktree*": deny
    "*git* update-ref*": deny
    "*git* rm*": deny
    "*git* mv*": deny
    "*git* am*": deny
    "*git* apply*": deny
    "*git* filter-branch*": deny
    "*git* gc*": deny
    "*git* prune*": deny
    "*git* reflog*": deny
    "*git* notes*": deny
    "*git* config*": deny
    "*git* pull*": deny
    "*git* fetch*": deny
    "*git* update-index*": deny
    "*git* read-tree*": deny
    "*git* replace*": deny
    "*git* fast-import*": deny
    "*git* symbolic-ref*": deny
    "*git* commit-tree*": deny
    "*git* bisect*": deny
    "*git* submodule*": deny
    "*git* init*": deny
    "*git* clone*": deny
    "*git* remote*": deny
    "*.claude/*": deny
    "*.opencode/*": deny
    "*rm -rf*": deny
    "*rm -fr*": deny
    "*rm -r *": deny
    "*rm -R*": deny
    "*rm --recursive*": deny
    "*docker*": deny
    "*sudo*": deny
---
