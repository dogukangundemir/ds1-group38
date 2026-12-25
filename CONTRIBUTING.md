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

## Tests

```bash
python -m unittest
```

GitHub runs the same tests for every pull request. It also checks the format of the title and the commit messages.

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

Format: `<type>(<component>): <what changed>`, max. 72 characters.

- Type: `add`, `fix`, `update`, `remove`, `test`, `docs`
- Component: `shared`, `discovery`, `election`, `multicast`, `auction`, `client`, `ci`, `repo`

Examples: `add(discovery): answer HELLO with WELCOME`, `fix(election): handle leader timeout`. Pull request titles use the same format, because they become the commit message on `main`.

One commit per change. `./scripts/install-hooks.sh` also sets up the template in `.gitmessage`, which opens when you run `git commit` without `-m`. Run the script again if you installed the hooks before.
