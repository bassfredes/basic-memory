# Fork maintenance

This fork carries one small patch on top of upstream release `v1.1.0`: a single local file watcher across MCP processes.

- `main` mirrors `basicmachines-co/basic-memory:main`.
- `fix/single-watcher-leader-v1.1.0` is `v1.1.0` plus the two patch commits (flock election on POSIX, byte-range lock on Windows) and their tests (`tests/index/test_watch_leader.py`).
- Consumers install an immutable commit from the patch branch, never a moving branch name.

Install on macOS, with a Python that can load SQLite extensions (Homebrew `python@3.13`, not a standalone build) so semantic search stays on:

```sh
uv tool install --force --python /opt/homebrew/bin/python3.13 --compile-bytecode \
  "basic-memory @ git+https://github.com/bassfredes/basic-memory@<commit-sha>"
```

Synchronize the upstream mirror with:

```sh
gh repo sync bassfredes/basic-memory --source basicmachines-co/basic-memory --branch main
git fetch origin
git fetch upstream --tags
```

To adopt a newer upstream release, create a new maintenance branch at that release tag and cherry-pick the two patch commits if the fix is still needed (upstream has no watcher election as of v1.1.0). Run `tests/index/test_watch_leader.py` and the relevant upstream checks first. Do not force-push the branch currently referenced by deployed installations. Mind the migrations: a database migrated by a newer release is not readable by an older one.

No user notes, client configurations, credentials or machine-specific integration files belong in this public fork.
