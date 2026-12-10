# Contributing

## Rules

- Never commit or push to `main`. GitHub blocks it, and the local hooks block it too.
- One branch per task: `feature/<component>-<short-name>`, `fix/<short-name>` or `docs/<short-name>`.
- Keep pull requests small and about one thing.
- Every pull request needs one approval from another team member, and all review conversations must be resolved.
- Merge with **Squash and merge**. The branch is deleted automatically.

## Setup

```bash
git clone https://github.com/dogukangundemir/ds1-group38.git
cd ds1-group38
./scripts/install-hooks.sh
```

The hooks stop you from committing or pushing on `main` by accident.

## Typical flow

```bash
git switch main
git pull
git switch -c feature/discovery-broadcast
# work, commit
git push -u origin feature/discovery-broadcast
# open a pull request on GitHub and ask a teammate for a review
```

To update an older branch:

```bash
git fetch origin
git rebase origin/main
git push --force-with-lease
```

## Commit messages

Short and in the imperative: `Add broadcast discovery`, `Fix leader timeout`.
