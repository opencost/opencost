# Contributing to our project

Thanks for your help improving the OpenCost project! There are many ways to contribute to the project, including the following:

* contributing or providing feedback on the [OpenCost Spec](https://github.com/opencost/opencost/tree/develop/spec)
* contributing documentation here or to the [OpenCost website](https://github.com/opencost/opencost-website)
* joining the discussion in the [CNCF Slack](https://slack.cncf.io/) in the [#opencost](https://cloud-native.slack.com/archives/C03D56FPD4G) channel
* keep up with community events using our [Calendar](https://bit.ly/opencost-calendar)
* participating in the fortnightly [OpenCost Working Group](https://bit.ly/opencost-calendar) meetings ([notes here](https://docs.google.com/document/d/1hDl-t7hCNN4MlDoloojTsVH0Mso-9H2p1TYPlmMeSUM/edit))
* committing software via the workflow below

## Getting Help

If you have a question about OpenCost or have encountered problems using it,
you can start by asking a question on [CNCF Slack](https://slack.cncf.io/) in the [#opencost](https://cloud-native.slack.com/archives/C03D56FPD4G) channel or attend the biweekly [OpenCost Working Group community meeting](https://docs.google.com/document/d/1hDl-t7hCNN4MlDoloojTsVH0Mso-9H2p1TYPlmMeSUM/edit) from the [Community Calendar](https://bit.ly/opencost-calendar) to discuss OpenCost development.

## Workflow

This repository's contribution workflow follows a typical open-source model:

- [Fork](https://docs.github.com/en/get-started/quickstart/fork-a-repo) this repository
- Work on the forked repository
- Open a pull request to [merge the fork back into this repository](https://docs.github.com/en/pull-requests/collaborating-with-pull-requests/proposing-changes-to-your-work-with-pull-requests/creating-a-pull-request-from-a-fork)

## Building OpenCost

Follow these steps to build the OpenCost cost-model and UI from source and
deploy. The provided build tooling is natively multi-architecture (built images
will run on both AMD64 and ARM64 clusters).

### Using Docker

Dependencies:
1. Docker (with `buildx`)
2. [just](https://github.com/casey/just) (if you don't want to install it , Just read the `justfile` and run the commands manually)
3. Multi-arch `buildx` builders set up via https://github.com/tonistiigi/binfmt
4. `manifest-tool` via https://github.com/estesp/manifest-tool
5. `npm` (if you want to build the UI)

### Build the backend

1. `just build "<repo>/opencost:<tag>"`
2. Deploy it with the [Helm chart](https://github.com/opencost/opencost-helm-chart), setting `opencost.exporter.image.fullImageName=<repo>/opencost:<tag>` (see below)

### Using Podman

If you prefer Podman over Docker, use the `build-podman` recipe instead. Podman's
multi-arch manifest support is built in — no `manifest-tool` required.

Dependencies:
1. [Podman](https://podman.io/docs/installation) (v4+)
2. [just](https://github.com/casey/just)

Build and push a multi-arch image:

```bash
just build-podman "<repo>/opencost:<tag>" "<release-version>"
# e.g.
just build-podman myregistry.io/opencost:latest 1.0.0
```

This will:
1. Compile `costmodel-amd64` and `costmodel-arm64` binaries with version metadata embedded
2. Build and push `<IMAGE_TAG>-amd64` and `<IMAGE_TAG>-arm64` images using `Dockerfile.cross`
3. Create a multi-arch manifest at `<IMAGE_TAG>` combining both and push it to the registry

> **Note:** make sure you are logged in to your registry (`podman login <registry>`) before running the build.

### Build the frontend
The UI is built from [opencost/opencost-ui](https://github.com/opencost/opencost-ui).

### Deploy to a cluster

1. `kubectl create namespace opencost`
2. `helm install opencost opencost --repo https://opencost.github.io/opencost-helm-chart --namespace opencost --set opencost.exporter.image.fullImageName=<repo>/opencost:<tag>`
3. `kubectl -n opencost port-forward service/opencost 9090 9003`

To test, build the OpenCost containers and then push them to a Kubernetes cluster with a running Prometheus, or with the Collector data source enabled (`opencost.exporter.collectorDataSource.enabled=true`).

To confirm that the server and UI are running, you can hit [http://localhost:9090](http://localhost:9090) to access the OpenCost UI.
You can test the server API with `curl http://localhost:9003/allocation/compute -d window=60m -G`.

## Running locally

To run locally cd into `cmd/costmodel` and `go run main.go`

With the default Prometheus data source, OpenCost requires a connection to Prometheus in order to operate so setting the environment variable `PROMETHEUS_SERVER_ENDPOINT` is required.
In order to expose Prometheus to OpenCost it may be required to port-forward using kubectl to your Prometheus endpoint.

For example:

```bash
kubectl port-forward svc/prometheus-server 9080:80
```

This would expose Prometheus on port 9080 and allow setting the environment variable as so:

```bash
PROMETHEUS_SERVER_ENDPOINT="http://127.0.0.1:9080"
```

If you want to run with a specific kubeconfig the environment variable `KUBECONFIG` can be used. OpenCost will attempt to connect to your Kubernetes cluster in a similar fashion as kubectl so the env is not required. The order of precedence is `KUBECONFIG` > default kubeconfig file location ($HOME/.kube/config) > in cluster config

Example:

```bash
export KUBECONFIG=~/.kube/config
```

An example of the full command:

```bash
PROMETHEUS_SERVER_ENDPOINT="http://127.0.0.1:9090" go run main.go
```

## Code Formatting

Before submitting a pull request, ensure your code is properly formatted:

```bash
# Format all Go code
go fmt ./...

# Or use just command
just fmt
```

To check if your code is formatted without making changes:

```bash
just fmt-check
```

The CI pipeline will automatically check code formatting on pull requests.

## Testing code

Testing is provided by the `just test` command which runs
- [go test](https://go.dev/doc/tutorial/add-a-test) unit tests
- [go vet](https://pkg.go.dev/cmd/vet) code quality checks

## Running the integration tests

End-to-end tests live in [opencost-integration-tests](https://github.com/opencost/opencost-integration-tests) and run against a running OpenCost set by `OPENCOST_URL`; see its README.

`INTEGRATION=true just test-integration` also runs this repo's tests that call external services, such as cloud provider APIs.

## Code Review Standards

All pull requests must be reviewed before merging. The review process ensures:

### What reviewers check:
- **Correctness:** Does the code do what it claims?
- **Tests:** Are new features and bug fixes covered by tests?
- **Style:** Does the code follow Go conventions (`gofmt`, `go vet`)?
- **Security:** Are inputs validated? Are credentials handled safely?
- **Performance:** Are there obvious performance issues (unbounded allocations, N+1 queries)?

### Review requirements:
- At least one approval from a Committer or Maintainer is required
- The reviewer must be a different person than the PR author
- For security-sensitive changes, review by a Maintainer is required
- Emergency fixes may bypass review with post-merge review required within 48 hours (per [GOVERNANCE.md](GOVERNANCE.md))

## Regression Tests

When fixing a bug, contributors SHOULD add a test that reproduces the bug before applying the fix. This ensures the bug does not recur. As a project-wide goal, at least 50% of bugs fixed in any six-month window should have corresponding regression tests. This is tracked by maintainers using issues labeled `bug` and measured during release reviews; it is an aspirational target for the project as a whole, not a requirement applied to individual contributors.

## Finding Issues to Work On

Look for issues labeled [`good first issue`](https://github.com/opencost/opencost/labels/good%20first%20issue) or [`help wanted`](https://github.com/opencost/opencost/labels/help%20wanted) for a curated list of tasks suitable for new contributors.

## Certificate of Origin

By contributing to this project, you certify that your contribution was created in whole or in part by you and that you have the right to submit it under the open source license indicated in the project. In other words, please confirm that you, as a contributor, have the legal right to make the contribution. This is enforced on Pull Requests and requires `Signed-off-by` with the email address for the author in the commit message.

## AI-assisted contributions

You may use AI tools, such as coding assistants and agents, to help with a contribution. When you do:

- **Disclose it.** Fill in the "AI assistance" line in the pull request template: say which tool you used and what it did, for example "wrote the tests" or "drafted the whole change". Add a trailer to each commit that a tool helped to write, for example:

  ```
  Assisted-by: <tool and model>
  ```

  or

  ```
  Co-authored-by: <tool> <email>
  ```

  Do not put links to AI sessions or conversations, such as claude.ai URLs, in commit messages or pull request descriptions.
- **You are accountable for the change.** You must understand every line of it, test it as described in [Testing code](#testing-code), and answer review questions yourself.
- **The DCO sign-off is yours.** Only a person can certify the [Certificate of Origin](#certificate-of-origin). The `Signed-off-by` line names you, the human author, and by signing off you certify the whole change, including the parts that a tool wrote. Do not add a sign-off that names a tool.

AI agents working in this repository read [AGENTS.md](AGENTS.md) for the project's conventions.

### Reviewing AI-assisted changes

Reviewers hold AI-assisted changes to the same [Code Review Standards](#code-review-standards) as any other change. They also check that:

- the "AI assistance" line is filled in, and commits that a tool helped to write carry a trailer;
- the change stays within the scope of its issue, without unrelated edits;
- functions, APIs, configuration options and dependencies that the change uses exist;
- tests exercise the new behaviour, and the testing described in the pull request was actually run;
- the author can explain the change when asked.

## Committing

Please write a commit message with Fixes Issue # if there is an outstanding issue that is fixed. It's okay to submit a PR without a corresponding issue; just please try to be detailed in the description of the problem you're addressing.

**Code Formatting:** All code must be formatted with `go fmt ./...` (or `just fmt`) before submitting. The CI pipeline will reject PRs with unformatted code. You can run `just fmt-check` to verify formatting locally.

**Code Quality:** While lint warnings are acceptable in some cases (e.g., comments on exported functions are nice but not strictly required), please address any critical issues reported by `go vet`.

Please reach us on [CNCF Slack](https://slack.cncf.io/) in the [#opencost](https://cloud-native.slack.com/archives/C03D56FPD4G) channel or attend the biweekly [OpenCost Working Group community meeting](https://docs.google.com/document/d/1hDl-t7hCNN4MlDoloojTsVH0Mso-9H2p1TYPlmMeSUM/edit) from the [Community Calendar](https://bit.ly/opencost-calendar) to discuss OpenCost development.

## Third Party Attributions

The THIRD_PARTY_LICENSES.txt file should contain the up-to-date license, copyright, and notice information for dependencies used by Opencost.
When adding, updating, or removing dependencies, please update the associate section(s) of the [THIRD_PARTY_LICENSES.txt](THIRD_PARTY_LICENSES.txt) file. 

For example, the `github.com/opencost/opencost/core` dependency contains the following third party attributions.
The license associated with the SPDX identifier should also be included in the attributions file, if it is not already present.

```
== Dependency
github.com/opencost/opencost/core

== License Type
SPDX:Apache-2.0

== Copyright
Copyright 2019 - 2022 Stackwatch Incorporated. All Rights Reserved.
Copyright 2022 - 2024 Cloud Native Computing Foundation

== Notices
OpenCost
Copyright 2022 - 2024 Cloud Native Computing Foundation

This product includes software developed at
The Cloud Native Computing Foundation (http://www.cncf.io).

The Initial Developer of some parts of the specification and project is
Kubecost (http://www.kubecost.com).
Copyright 2019 - 2022 Stackwatch Incorporated. All Rights Reserved.
```