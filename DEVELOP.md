# Developing Instructions

# Getting Started

This repository uses PNPM. Install packages

```bash
pnpm install
```

The project uses TypeScript. Build packages with

```bash
pnpm build
```

# Running Service

## Dependent Services

The PowerSync Service requires Postgres and MongoDB server connections. These configuration details can be specified in a `powersync.yaml` (or JSON) configuration file.

See the [self-hosting demo](https://github.com/powersync-ja/self-host-demo) for demos of starting these services.

A quick method for running all required services with a handy backend and frontend is to run the following in a checked-out `self-host-demo` folder.

```bash
docker compose -f demos/nodejs/docker-compose.yaml up --scale powersync=0
```

Note: The `mongo` hostname specified in the MongoDB replica set needs to be accessible by your host machine if using the Mongo service above.

One method to obtain access is to add the following to `/etc/hosts` (on Unix-like operating systems)

```
127.0.0.1 mongo
```

This will start all the services defined in the self-hosting demo except for the PowerSync Service - which will be started from this repository.

## Local Configuration

The `./service` folder contains a NodeJS project which starts all PowerSync service operations.

Copy the template configuration files and configure any changes to your local needs.

```bash
cd ./service
cp local-dev/powersync-template.yaml powersync.yaml
cp local-dev/sync-config-template.yaml sync-config.yaml
```

## Starting Service

The service can be started with watching changes to any consumed source files by running the `pnpm watch:service` command in the repository root.

# Running Tests

Most packages should contain a `test` script which can be executed with `pnpm test`. Some packages may require additional setup to run tests.

## Service Core

Some tests for these packages require a connection to MongoDB and Postgres. Connection strings for these services should be available as environment variables. See [Running Tests](#running-services) for details on configuring those services.

These can be set in a terminal/shell

```bash
export MONGO_TEST_URL="mongodb://localhost:27017/powersync_test"
export PG_TEST_URL="postgres://postgres:postgres@localhost:5432/powersync_test"
```

or by copying the `.env.template` file and using a loader such as [Direnv](https://direnv.net/)

```bash
cp .env.template .env
```

## Postgres Configuration

The default `PG_TEST_URL` points to a `powersync_test` database. Ensure this is created by executing the following SQL on your connection.

```SQL
CREATE DATABASE powersync_test;
```

# Formatting

[prettier](https://prettier.io/) is used to automatically format most source files. To ensure all contributions have consistent formatting, use one or more of these options:

1. Configure your editor to use prettier on save.
2. Use `pnpm format:dirty` to format changes before committing.
3. Use `pnpm configure-hooks` to install pre-commit hooks, that validate the formatting when committing.

# Releases

This repository uses Changesets. Add changesets to changed packages before merging PRs.

```bash
changeset add
```

Merging a PR with changeset files will automatically create a release PR. Merging the release PR will bump versions, tag and publish packages.

## Docker images

Docker images are published to Docker Hub by manually triggering these GitHub Actions. The image version is extracted from the `./service/package.json` `version` field.

| Workflow                    | Run against                      | Tags                                                       |
| --------------------------- | -------------------------------- | ---------------------------------------------------------- |
| `Development Image Release` | Allowed branch with changesets   | `{version}-dev-{timestamp}`                                |
| `Docker Next Release`       | A release tag, e.g. `v1.21.0`    | `1.21.0-next`, `1.21-next`, `1-next`                       |
| `Docker Stable Release`     | A release tag already on `next`  | `1.21.0`, `1.21`, `1`, `latest` (promotes the next image)  |

For example:

```bash
gh workflow run docker-next.yaml --ref v1.21.0
```

The development and next workflows build each platform on a native runner and push the platform images to Docker Hub by digest. A final merge job combines them into one image and adds the tags.

The workflows log in to Docker Hub with OIDC. The repository's OIDC subject template is `repo, workflow_ref`, and the Docker Hub OIDC connection only issues a token to the workflows and refs its rules allow, for example `docker-next.yaml` on a `v*` tag. Development images can only be published from branches that a Docker Hub rule allows; on other branches the login fails. An Actions policy limits who can dispatch these workflows.

The `DOCKERHUB_TOKEN` repository secret is a read-only Docker Hub token. The test and benchmark workflows use it only to log in for higher pull rate limits, and it cannot publish images.
