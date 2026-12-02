# AGENTS.md

soba-data-lambda holds SOBA's data processing Lambda functions (Java 25, in `app/`). Each entry
point in `org.seattleoba.lambda` builds a Dagger component that wires one handler in
`requesthandler/`. The data access comes from soba-dataformats (GitHub Packages). soba-cdk
deploys `app/build/distributions/app.zip` from its `assets/data-lambda` submodule.

## Check your work

```sh
./gradlew check buildZip     # needs JDK 25, and GITHUB_ACTOR and GITHUB_TOKEN (read:packages)
```

`check` runs Spotless (google-java-format), Checkstyle (`google_checks.xml`, no warnings
allowed), the tests (DynamoDB Local for the table access) and the JaCoCo gate of at least 90%
line coverage of hand-written code. `./gradlew spotlessApply` fixes the formatting. The build
has no compiler warnings (`-Xlint:all`); keep it that way.

## Rules

- Conventional Commits for commits and PR titles; squash merges.
- Java: Google Java Style, current stable Gradle, JUnit, JaCoCo and Mockito.
- Every dependency and plugin version is in `gradle/libs.versions.toml`.
- The package stays `app/build/distributions/app.zip`: soba-cdk deploys that path.
- Releases: see `README.md`. The version is in `gradle.properties`; a release is the tag
  `v<version>` on `main`. Ask the owner before pushing tags or changing repository settings;
  an OK for a release covers that one tag. Tag the release PR's merge commit on `origin/main`
  only after checking that its version matches the tag, CI passed on it, and the tag doesn't
  exist yet. Then push only that tag and watch the workflow. Never move a tag.
- Deploying is soba-cdk's job: never deploy from this repository.
