# Scope Argo Workflows ingestion and keep the runner identity deployment-owned

- **Status:** Accepted
- **Revisions:** v1 2026-12-09 (initial)
- **Deciders:** OpenMetadata contributors implementing issue #40237
- **Guard:** `test_argo_workflows.py`, `ArgoRunnerProfileServiceTest`, `ArgoRunnerProfileResourceIT`, and `K8sPipelineClientTest`
- **Related:** [OpenMetadata issue #40237](https://github.com/open-metadata/OpenMetadata/issues/40237)

## Context

Argo workflow names can repeat across Kubernetes namespaces. ClusterWorkflowTemplates can
also be submitted in more than one namespace. Cataloging these resources must not collapse
distinct identities or assume an ingestion identity can see the entire cluster.

## Decision

The `ArgoWorkflows` PipelineService type uses explicit named namespaces by default. An empty
list is not a synonym for all namespaces; cluster-wide listing requires the explicit
`allNamespaces` opt-in and corresponding permissions. The connector keys pipelines by
namespace, resource kind, and name. Shared templates are discovered from actual direct
submissions and their runtime spec, not from a cluster-wide template inventory. The default
run history limit is ten per pipeline; repeats upsert the same run ID.

Bearer Token remains the first connection authentication option. Kubernetes Service
Account authentication reads a projected pod token only when TLS verification is enabled
and the server URL matches the runner's trusted deployment setting. Argo is a source of
pipeline metadata and history, not an OpenMetadata ingestion scheduler.

The optional `runnerProfile` on an Argo metadata ingestion is an administrator-selected
alias to an existing Kubernetes Service Account in `K8S_RUNNER_PROFILES`. It isn't the
account name or a credential and is not accepted for bearer-token connections. Only the
ingestion pod uses it; the default runner and operator exit-handler identity are unchanged.
`GET /api/v1/services/ingestionPipelines/runnerProfiles` returns the configured aliases to
administrators using the Kubernetes runner. Kubernetes RBAC, not OpenMetadata, grants the
account its namespace access.

## Consequences

The connection type is additive, and existing pipelines lack a runner profile by default.
No SQL data migration is needed. The service-level connection test uses the default runner;
individual profiles are validated by their ingestion runs. Changing deployment mappings or
connection authentication requires redeploying existing schedules, or revoking the old
account's Kubernetes permissions if immediate revocation is needed.
