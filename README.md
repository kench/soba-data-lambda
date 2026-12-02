# soba-data-lambda

SOBA data processing AWS Lambda functions: the Bevy ticket import, the registration queue and
dead-letter queue, the event roster report, Twitch account and team sync, and Stripe sync and
backfill. soba-cdk deploys them from its `assets/data-lambda` submodule.

## Building

```sh
./gradlew check buildZip
```

This needs JDK 25. `check` runs the tests, Spotless (google-java-format), Checkstyle
(`google_checks.xml`) and the JaCoCo gate of at least 90% line coverage. `./gradlew
spotlessApply` fixes the formatting. `buildZip` writes the Lambda package to
`app/build/distributions/app.zip`, the path soba-cdk deploys from.

[soba-dataformats](https://github.com/kench/soba-dataformats) comes from GitHub Packages. Set
`GITHUB_ACTOR` to your GitHub username and `GITHUB_TOKEN` to a token that can read packages,
for example `export GITHUB_TOKEN=$(gh auth token)` after `gh auth refresh -s read:packages`.

## CI

[`ci.yml`](.github/workflows/ci.yml) runs on every pull request and on pushes to `main`. It
checks that the PR title and commit subjects follow Conventional Commits, then runs
`./gradlew check buildZip`.

## Releases

1. Set `version` in `gradle.properties` in a PR and merge it.
2. Tag the merge commit `v<version>` and push the tag.

[`release.yml`](.github/workflows/release.yml) then:
- checks that the tag matches the version and is on `main`;
- runs `./gradlew check buildZip`;
- creates a GitHub release with the Lambda package (`soba-data-lambda-<version>.zip`),
  `SHA256SUMS` and generated notes.

To deploy a release, pin soba-cdk's `assets/data-lambda` submodule to the tag. A version can't
be republished with different contents. If a release fails, release the next version instead of
moving the tag.
