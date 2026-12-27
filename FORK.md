# About this fork

This is a fork of [questdb/questdb](https://github.com/questdb/questdb). It adds:

- **Native TLS** on the HTTP, ILP/TCP, PostgreSQL wire and QWP endpoints:
  [io.questdb.tls](core/src/main/java/io/questdb/tls/README.md)
- **Primary/replica replication** through an S3 object store:
  [io.questdb.replication](core/src/main/java/io/questdb/replication/README.md)

It also carries fixes to upstream code that upstream has not released yet.

## Branches

| Branch           | Contents                                                                            |
|------------------|-------------------------------------------------------------------------------------|
| `main` (default) | The latest supported upstream release plus everything this fork adds                |
| `master`         | A mirror of upstream's `master`. Never commit to it, so it always fast-forwards     |
| `release_X.Y.Z`  | The untouched upstream release that `main` is built on. Never commit to it          |

`main` is currently built on upstream **10.4.0**. Tags named `archive/*` keep the
history of older versions of this work.

## What does this fork change?

On GitHub, compare
[`release_10.4.0...main`](https://github.com/alexeyshurygin/questdb/compare/release_10.4.0...main).
The open pull request from `main` into `release_10.4.0` shows the same diff and runs
the tests on every push to `main`. It exists for review only: never merge it.

In a clone:

```bash
git remote add upstream https://github.com/questdb/questdb.git
git fetch upstream --tags
git log --first-parent 10.4.0..main             # what was done
git diff 10.4.0...main                          # every changed line
git diff --diff-filter=M --stat 10.4.0...main   # only the upstream files it touches
```

## Mirroring upstream's master

```bash
gh repo sync alexeyshurygin/questdb --branch master
```

## Moving to a new upstream release

Merge the release tag, never rebase `main`: clones of `main` stay valid, and git
records which release `main` contains. For example, for 10.5.0:

```bash
git fetch upstream --tags
git push origin '10.5.0^{commit}:refs/heads/release_10.5.0'
git switch -c upgrade_10.5.0 main
git merge 10.5.0
```

1. Resolve the conflicts. The `pom.xml` files always conflict on the version: take
   the new release's.
2. Replace the old version in this file, `.github/workflows/publish-tls-image.yml`
   and `.github/workflows/github-binaries-release.yml`.
3. Open a pull request from `upgrade_10.5.0` into `main`, and merge it with a **merge
   commit**. A squash loses the link to the upstream release, and the next upgrade
   and the comparison above would then show upstream's changes as this fork's.
4. Open a new `main` into `release_10.5.0` pull request and close the previous one.

Do not push upstream's version tags to this fork: a tag such as `10.5.0` starts
upstream's binary release workflow here.
