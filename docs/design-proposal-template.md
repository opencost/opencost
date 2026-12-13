# Design proposal: <title>

<!--
Copy this file to docs/<short-name>.md, fill it in, and open a pull request.
Keep every heading. If a section does not apply, write "Not applicable" and say why.
The "Security considerations" section is required: a proposal is not ready for review without it.
-->

| | |
|---|---|
| **Status** | Draft / Under review / Accepted / Rejected / Implemented |
| **Authors** | <GitHub handles> |
| **Created** | <YYYY-MM-DD> |
| **Related issues** | <#123> |

## Summary

One paragraph: what changes and why.

## Motivation

The problem this solves, and who has it.

### Goals

- ...

### Non-goals

- ...

## Proposal

The design: components, data flow, new or changed types, and how it fits the existing architecture (data sources, cloud providers, cost model, API).

### API, configuration and chart changes

New or changed HTTP endpoints, query parameters, environment variables, configuration files, metrics and Helm chart values. Give the default for each one.

## Security considerations

**Required.** Answer each question for what the proposal adds or changes. "Not applicable" needs a reason.

### Authentication and authorization

- Does the proposal add or change an HTTP endpoint, listener, gRPC service or other entry point?
- Who can call it, and how does the caller authenticate? Which endpoints need admin rights?
- Does it change how OpenCost authenticates to Prometheus, the Kubernetes API, cloud provider APIs, databases or other services?
- Does it need new Kubernetes RBAC rules or cloud IAM permissions? List them, and keep them to the minimum the feature needs.

### Credentials and secrets

- Which credentials does the feature need (API keys, tokens, service account keys, passwords, certificates)?
- How are they supplied (Kubernetes Secret, mounted file, environment variable, workload identity)? Prefer mounted Secrets or workload identity over values in plain configuration.
- Where are they stored, and can they appear in logs, error messages, API responses, metrics or exported configuration?
- How are they rotated?

### Network exposure

- Does the feature open a new port or listener, or change what an existing one serves? What does it bind to, and is it enabled by default?
- Which outbound connections does it make, and to which hosts?
- Is traffic encrypted with TLS, and are certificates verified? Is there any option that turns verification off?
- What do the Helm chart defaults expose (Service type, Ingress, NetworkPolicy)?

### Parsing of untrusted input

- Which inputs come from outside the process: query parameters, request bodies, uploaded or mounted files, billing exports, cloud API responses, Prometheus results, Kubernetes object labels and annotations, plugin output?
- How is each input validated? What are the size, length, count and time limits?
- Is input used to build file paths, SQL, PromQL, shell commands, templates or URLs? How is it escaped or constrained?
- Which parsers are new or changed, and do they have tests for malformed input (unit tests or Go fuzz targets)?

### Other

Anything else a reviewer should know: new dependencies, data that leaves the cluster, changes to container images or build and release steps.

## Alternatives considered

Other designs, and why this one was chosen.

## Testing plan

Unit, integration and manual tests. Include tests for the security behaviour described above.

## Rollout and compatibility

Feature flags, defaults, migration and upgrade steps, and breaking changes.

## Open questions

- ...
