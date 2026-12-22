# Contributing

## Branches

| Branch | Role | Takes changes from |
|---|---|---|
| `main` | Production. Every merge is a release, tagged at a milestone. | Pull requests from `development` only |
| `development` | Integration. Always green on CI. | Pull requests from work branches |
| `feat/<name>`, `fix/<name>`, `docs/<name>`, `test/<name>`, `chore/<name>` | One change each, branched off `development` | — |

Nothing is committed or merged into `main` or `development` directly, not even documentation.
CI fails any pull request into `main` whose source is not `development`.

## Flow

1. Branch off the latest `development`: `git switch -c feat/<name> origin/development`.
2. Commit with [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`, `docs:`, `test:`, `chore:`, `refactor:`).
3. Run `gofmt -s -l .`, `go vet ./...` and `go test -race ./...`.
4. Push, then open a pull request **into `development`**, with its title and description in English.
5. Merge with a merge commit once CI is green (test, crash, e2e, compat), then delete the branch.
6. At a milestone, open a pull request `development → main`, merge it once CI is green, and tag the release.
