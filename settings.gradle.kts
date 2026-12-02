// soba-data-lambda: SOBA's data processing Lambda functions. Java 25, built with Gradle.
rootProject.name = "soba-data-lambda"

pluginManagement {
    repositories {
        gradlePluginPortal()
        mavenCentral()
    }
}

plugins {
    // Downloads the Java 25 toolchain when the machine doesn't have one.
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

dependencyResolutionManagement {
    repositoriesMode = RepositoriesMode.FAIL_ON_PROJECT_REPOS
    repositories {
        // soba-dataformats, from GitHub Packages, which needs GITHUB_ACTOR and a GITHUB_TOKEN
        // that can read packages. Only org.seattleoba is looked up there.
        exclusiveContent {
            forRepository {
                maven {
                    name = "GitHubPackages"
                    url = uri("https://maven.pkg.github.com/kench/soba-dataformats")
                    credentials {
                        username = System.getenv("GITHUB_ACTOR")
                        password = System.getenv("GITHUB_TOKEN")
                    }
                }
            }
            filter {
                includeGroup("org.seattleoba")
            }
        }
        mavenCentral()
    }
}

// The Lambda functions, packaged as app/build/distributions/app.zip for soba-cdk.
include("app")
