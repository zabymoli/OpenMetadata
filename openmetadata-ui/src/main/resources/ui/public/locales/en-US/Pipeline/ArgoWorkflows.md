# Argo Workflows

Catalog Argo WorkflowTemplates, CronWorkflows, and directly submitted ClusterWorkflowTemplates as pipelines. The connector reads metadata; it never schedules, submits, or changes your workflows.

$$section
### Argo Server URL $(id="hostPort")
Enter the base URL reachable from the ingestion runner, including any reverse proxy prefix. Omit `/api/v1`.
$$

$$section
### Namespaces $(id="namespaces")
By default, enter one or more Kubernetes namespaces. Turn on **All namespaces** to catalog workflow metadata across the cluster without listing each namespace. Both modes keep pipelines separate by namespace and resource kind, so identical names do not collide.
$$

$$section
### Authentication $(id="authType")
**Bearer Token:** Enter a token accepted by Argo Server.

**Kubernetes Service Account:** Run ingestion in Kubernetes with a mounted service account token. The runner reads the token from its standard mount. Configure the runner's `OM_ARGO_WORKFLOWS_TRUSTED_URL` to match the HTTPS Argo Server base URL. Enable `client` authentication mode on Argo Server for this method. Certificate verification is required; configure a custom CA if the runner does not trust Argo Server's certificate. This uses Kubernetes identity, not a cloud provider identity.

For either method, grant the identity get and list access to `workflows`, `workflowtemplates`, and `cronworkflows` in the selected namespaces. **All namespaces** requires these permissions across the cluster. Per-namespace permissions alone are not enough. For API setup, set `allNamespaces: true` explicitly. The names in `namespaces` are ignored in that mode.
$$

$$section
### Bearer Token $(id="apiToken")
Use a token accepted by Argo Server with read-only access to `workflows`, `workflowtemplates`, and `cronworkflows` in each configured namespace.
$$

$$section
### Run History Limit $(id="numberOfStatus")
Import up to this many recent runs per pipeline from Argo's live API. Runs removed by retention policies are not fetched from the archive.
$$

$$section
### Verify SSL $(id="verifySSL")
Use system certificate validation by default, or configure a custom CA for a private server. Skip verification only for local testing.
$$

## What is ingested

- Each namespaced CronWorkflow or WorkflowTemplate becomes a pipeline. Scheduled runs belong to their CronWorkflow; directly submitted template runs belong to their WorkflowTemplate.
- A directly submitted ClusterWorkflowTemplate is discovered from recent runs in each configured namespace. The same shared template becomes a separate pipeline in each consuming namespace. Its task graph uses the spec stored on a run when available; the connector does not need cluster-wide template access.
- Entry-point DAG tasks and step groups become pipeline tasks. Recent workflow and task outcomes appear in run history. The same run ID updates its existing history entry on each ingestion.
- With **Include Tags** on, definition labels appear under the `ArgoLabels` classification. Argo's internal workflow labels, pod logs, parameters, and artifact contents are not cataloged.

Argo version 4.1 was validated. This connector does not discover unused cluster-scoped templates or ingest standalone workflows, archived runs, or dataset lineage. Changing the namespace selection does not delete assets already cataloged, even if the generic **Mark Deleted Pipelines** setting is enabled.
