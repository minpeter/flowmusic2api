# flowmusic2api agent notes

## Delivery

- Commit and push directly to `main` once local verification passes. Ignore GitHub Actions (GHA)
  and trust local verification.
- Always commit and push to `origin/main` before deploying (never deploy uncommitted changes or
  unpushed commits).

## Checks before a commit

- `go vet ./...`
- `go test -count=1 ./...`
- `git diff --check`

## Hygiene

- Never commit API keys, bearer tokens, refresh tokens, cookies, or environment secrets.
