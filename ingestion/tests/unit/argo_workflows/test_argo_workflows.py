#  Copyright 2026 Collate
#  Licensed under the Collate Community License, Version 1.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#  https://github.com/open-metadata/OpenMetadata/blob/main/ingestion/LICENSE
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

"""Test Argo pipeline mapping and the read-only Argo API contract."""

from datetime import datetime, timezone
from unittest.mock import Mock, call

import pytest
from requests import HTTPError, Response

from metadata.core.connections.test_connection.check import CheckError
from metadata.generated.schema.entity.data.pipeline import PipelineStatus, StatusType
from metadata.generated.schema.entity.services.connections.pipeline.argoWorkflowsConnection import (
    ArgoWorkflowsConnection,
)
from metadata.generated.schema.type.basic import Timestamp
from metadata.ingestion.source.pipeline.argoworkflows import client as argo_client
from metadata.ingestion.source.pipeline.argoworkflows.client import ArgoClient, ArgoResponseError
from metadata.ingestion.source.pipeline.argoworkflows.connection import ArgoChecks
from metadata.ingestion.source.pipeline.argoworkflows.mapping import (
    Definition,
    definition_tasks,
    group_runs,
    phase,
    run_keys,
    run_tasks,
)
from metadata.ingestion.source.pipeline.argoworkflows.metadata import ArgoWorkflowsSource

CREATED = "2026-01-02T03:04:05Z"
CREATED_MS = 1767323045000


def _definition(namespace="sales", kind="CronWorkflow", name="daily", uid="cron", spec=None, **data):
    return Definition(
        namespace,
        kind,
        {"metadata": {"name": name, "uid": uid, **data}, "spec": {}},
        spec or {},
    )


def _run(namespace="sales", uid="first", owner="cron", template=None, cluster_scope=False):
    meta = {"uid": uid, "name": uid, "namespace": namespace, "creationTimestamp": CREATED}
    if owner:
        meta["ownerReferences"] = [
            {"kind": "CronWorkflow", "apiVersion": "argoproj.io/v1alpha1", "name": "daily", "uid": owner}
        ]
    ref = {"workflowTemplateRef": {"name": template, "clusterScope": cluster_scope}} if template else {}
    return {"metadata": meta, "spec": ref}


def test_namespaces_and_kinds_do_not_collide():
    sales = _definition()
    finance = _definition("finance")
    template = _definition(kind="WorkflowTemplate")
    assert len({sales.pipeline_name, finance.pipeline_name, template.pipeline_name}) == 3
    runs = [_run(), _run("finance", uid="other-ns"), _run(uid="direct", owner=None, template="daily")]
    group_runs([sales, finance, template], runs, 10, 0)
    assert sales.runs == runs[:1]
    assert finance.runs == runs[1:2]
    assert template.runs == runs[2:]


def test_cron_parent_precedes_template_even_when_cron_has_been_recreated():
    cron = _definition(uid="new-cron")
    template = _definition(kind="WorkflowTemplate")
    missing_parent = _run(template="daily", cluster_scope=True)
    discovered = group_runs([cron, template], [missing_parent], 10, 0)
    assert not discovered
    assert not cron.runs
    assert not template.runs

    current_parent = _run(owner="new-cron", template="daily", cluster_scope=True)
    assert group_runs([cron, template], [current_parent], 10, 0) == []
    assert cron.runs == [current_parent]


def test_direct_cluster_workflow_template_is_distinct_by_consuming_namespace_and_kind():
    sales = _run(uid="sales-run", owner=None, template="daily", cluster_scope=True)
    finance = _run("finance", uid="finance-run", owner=None, template="daily", cluster_scope=True)
    namespaced = _definition(kind="WorkflowTemplate")
    definitions = group_runs([namespaced], [sales, finance], 10, 0)
    assert [definition.pipeline_name for definition in definitions] == [
        "sales.ClusterWorkflowTemplate.daily",
        "finance.ClusterWorkflowTemplate.daily",
    ]
    assert [definition.runs for definition in definitions] == [[sales], [finance]]
    assert all(not definition.label_tags for definition in definitions)
    assert not namespaced.runs


def test_cluster_template_discovery_respects_lookback_limit_and_run_identity():
    first = _run(uid="first", owner=None, template="shared", cluster_scope=True)
    second = _run(uid="second", owner=None, template="shared", cluster_scope=True)
    second["metadata"]["creationTimestamp"] = "2026-01-02T03:04:06Z"
    assert not group_runs([], [first], 1, CREATED_MS + 1)
    definitions = group_runs([], [first, second, second], 1, CREATED_MS)
    assert len(definitions) == 1
    assert definitions[0].runs == [second]


def test_run_history_window_and_cap():
    cron = _definition()
    runs = [_run(uid="older"), _run(uid="newer")]
    runs[1]["metadata"]["creationTimestamp"] = "2026-01-02T03:04:06Z"
    group_runs([cron], runs, 1, CREATED_MS)
    assert cron.runs == [runs[1]]


def test_definition_labels_ingested_as_tags_without_internal_labels():
    cron = _definition(labels={"company.io/team": "sales", "sandbox": "", "workflows.argoproj.io/phase": "Failed"})
    assert cron.label_tags == ["company.io/team=sales", "sandbox"]


def test_enhanced_dag_dependencies_and_template_ref():
    t = _definition(
        kind="WorkflowTemplate",
        name="templ",
        spec={
            "entrypoint": "main",
            "templates": [
                {
                    "name": "main",
                    "dag": {
                        "tasks": [
                            {"name": "extract"},
                            {"name": "validate", "dependencies": ["extract"]},
                            {
                                "name": "publish",
                                "depends": "extract.Succeeded && (validate.Succeeded || validate.Skipped)",
                            },
                        ]
                    },
                }
            ],
        },
    )
    cron = _definition(spec={"workflowTemplateRef": {"name": "templ"}})
    tasks, single = definition_tasks(cron, {"templ": t})
    assert single is None
    assert {task.name: task.downstreamTasks for task in tasks} == {
        "extract": ["publish", "validate"],
        "validate": ["publish"],
        "publish": [],
    }


def test_parallel_steps_share_next_group():
    cron = _definition(
        spec={
            "entrypoint": "main",
            "templates": [
                {
                    "name": "main",
                    "steps": [
                        [{"name": "a"}, {"name": "b"}],
                        [{"name": "c"}, {"name": "d"}],
                        [{"name": "e"}],
                    ],
                }
            ],
        }
    )
    tasks, _ = definition_tasks(cron, {})
    assert {task.name: task.downstreamTasks for task in tasks} == {
        "a": ["c", "d"],
        "b": ["c", "d"],
        "c": ["e"],
        "d": ["e"],
        "e": [],
    }


def test_runtime_task_uses_logical_alias_and_ignores_nested_duplicate():
    statuses = run_tasks(
        "workflow",
        {
            "root": {"name": "workflow", "type": "DAG"},
            "group": {"name": "workflow.step-group", "type": "StepGroup", "boundaryID": "root"},
            "top": {
                "name": "workflow.publish",
                "displayName": "publish",
                "templateName": "publish-template",
                "phase": "Omitted",
                "boundaryID": "root",
            },
            "steps": {"name": "workflow.step", "displayName": "na", "phase": "Succeeded", "boundaryID": "group"},
            "other": {
                "name": "workflow.nested.publish",
                "displayName": "publish",
                "phase": "Failed",
                "boundaryID": "not-root",
            },
        },
        {"publish", "na"},
        None,
    )
    assert [(s.name, s.executionStatus) for s in statuses] == [
        ("na", StatusType.Successful),
        ("publish", StatusType.Skipped),
    ]


def test_single_container_matches_runtime_root():
    statuses = run_tasks(
        "generated-id",
        {
            "root": {"name": "generated-id", "displayName": "generated-id", "phase": "Error", "startedAt": CREATED},
        },
        {"validate"},
        "validate",
    )
    assert len(statuses) == 1
    assert statuses[0].name == "validate"
    assert statuses[0].startTime == Timestamp(CREATED_MS)
    assert statuses[0].executionStatus == StatusType.Failed
    assert phase("Running") == StatusType.Pending


def test_two_run_ids_in_same_second_do_not_overwrite_and_next_ingest_reuses_key():
    first, second = _run(uid="first"), _run(uid="second")
    initial = run_keys([second, first], [])
    assert initial == {"first": CREATED_MS, "second": CREATED_MS + 1}
    stored = [
        PipelineStatus(
            timestamp=Timestamp(initial["second"]),
            executionId="second",
            executionStatus=StatusType.Pending,
            taskStatus=[],
        )
    ]
    assert run_keys([second], stored) == {"second": CREATED_MS + 1}


def _client(**overrides):
    cfg = ArgoWorkflowsConnection.model_validate(
        {
            "hostPort": "https://argo.example.test/prefix",
            "namespaces": ["sales", "finance", "sales"],
            "authType": {"type": "BearerToken", "apiToken": "dummy-token"},
            **overrides,
        }
    )
    return ArgoClient(cfg)


def _native_client(monkeypatch, **overrides):
    monkeypatch.setenv(argo_client.TRUSTED_URL_ENV, "https://argo.example.test/prefix")
    return _client(authType={"type": "KubernetesServiceAccount"}, **overrides)


def test_native_auth_uses_rotated_token_on_the_same_client(monkeypatch, tmp_path):
    token_file = tmp_path / "projected-token"
    token_file.write_text("first-token", encoding="utf-8")
    monkeypatch.setattr(argo_client, "PROJECTED_TOKEN_PATH", token_file)
    client = _native_client(monkeypatch)
    response = Response()
    response.status_code = 200
    response._content = b'{"items": []}'
    request = Mock(return_value=response)
    monkeypatch.setattr(client.api._session, "request", request)
    assert list(client.definitions("sales", "cron-workflows")) == []
    assert request.call_args.kwargs["headers"]["Authorization"] == "Bearer first-token"
    assert request.call_args.kwargs["allow_redirects"] is False
    token_file.write_text("rotated-token", encoding="utf-8")
    assert list(client.definitions("finance", "cron-workflows")) == []
    assert request.call_args.kwargs["headers"]["Authorization"] == "Bearer rotated-token"


@pytest.mark.parametrize(
    "overrides",
    [
        {"hostPort": "http://argo.example.test/prefix"},
        {"hostPort": "https://different.example.test/prefix"},
        {"hostPort": "https://argo.example.test:2746/prefix"},
        {"hostPort": "https://argo.example.test/other-prefix"},
        {"verifySSL": "ignore"},
    ],
)
def test_native_auth_fails_closed_for_an_untrusted_connection(monkeypatch, overrides):
    read_token = Mock()
    monkeypatch.setattr(argo_client, "projected_token", read_token)
    with pytest.raises(ValueError, match="OM_ARGO_WORKFLOWS_TRUSTED_URL"):
        _native_client(monkeypatch, **overrides)
    read_token.assert_not_called()


def test_native_auth_requires_an_admin_configured_trusted_url(monkeypatch):
    monkeypatch.delenv(argo_client.TRUSTED_URL_ENV, raising=False)
    with pytest.raises(ValueError, match="OM_ARGO_WORKFLOWS_TRUSTED_URL"):
        _client(authType={"type": "KubernetesServiceAccount"})


def test_native_auth_reports_missing_projected_token_without_a_network_request(monkeypatch, tmp_path):
    monkeypatch.setattr(argo_client, "PROJECTED_TOKEN_PATH", tmp_path / "missing")
    client = _native_client(monkeypatch)
    request = Mock()
    monkeypatch.setattr(client.api._session, "request", request)
    with pytest.raises(ValueError, match="ingestion pod does not expose"):
        client.probe("sales", "workflows")
    request.assert_not_called()


def test_native_auth_normalizes_the_default_https_port(monkeypatch):
    client = _native_client(monkeypatch, hostPort="https://ARGO.example.test:443/prefix/api/v1/")
    assert client.base_url == "https://argo.example.test/prefix"
    client.close()


def test_pagination_for_definitions_respects_namespace_and_encodes_continuation(monkeypatch):
    client = _client()
    get = Mock(
        side_effect=[
            {"items": [{"metadata": {"name": "one"}}], "metadata": {"continue": "a+/="}},
            {"items": [{"metadata": {"name": "two"}}], "metadata": {}},
        ]
    )
    monkeypatch.setattr(client.api, "get", get)
    assert client.namespaces == ("sales", "finance")
    assert [i["metadata"]["name"] for i in client.definitions("sales", "cron-workflows")] == ["one", "two"]
    assert get.call_args_list == [
        call("/cron-workflows/sales?listOptions.limit=100", retry_safe_get=True),
        call("/cron-workflows/sales?listOptions.limit=100&listOptions.continue=a%2B%2F%3D", retry_safe_get=True),
    ]
    client.close()


def test_workflow_list_does_not_limit_combined_result_silently(monkeypatch):
    client = _client()
    get = Mock(return_value={"items": []})
    monkeypatch.setattr(client.api, "get", get)
    assert list(client.workflows("finance", datetime.now(timezone.utc))) == []
    path = get.call_args.args[0]
    assert "createdAfter=" in path and "fields=" in path and "listOptions.limit" not in path
    client.close()


def test_stored_cluster_spec_uses_namespaced_run_not_global_endpoint(monkeypatch):
    client = _client()
    get = Mock(
        return_value={
            "metadata": {"uid": "stable-id"},
            "spec": {"entrypoint": "override"},
            "status": {
                "storedWorkflowTemplateSpec": {
                    "entrypoint": "default",
                    "templates": [{"name": "override", "dag": {"tasks": [{"name": "publish"}]}}],
                }
            },
        }
    )
    monkeypatch.setattr(client.api, "get", get)
    spec = client.stored_template_spec("sales", "daily-run", "stable-id")
    assert spec["entrypoint"] == "override"
    shared = _definition(kind="ClusterWorkflowTemplate", spec=spec)
    tasks, _ = definition_tasks(shared, {})
    assert [task.name for task in tasks] == ["publish"]
    path = get.call_args.args[0]
    assert path.startswith("/workflows/sales/daily-run?")
    assert ".templates.dag.tasks.name" in path
    assert "arguments" not in path
    assert client.stored_template_spec("sales", "daily-run", "older-workflow-id") == {}
    client.close()


def test_stored_cluster_spec_is_optional_for_newly_pending_runs(monkeypatch):
    client = _client()
    monkeypatch.setattr(client.api, "get", Mock(return_value={"metadata": {"uid": "pending-id"}}))
    assert client.stored_template_spec("finance", "pending-run", "pending-id") == {}
    client.close()


def test_invalid_response_cannot_be_mistaken_for_empty_namespace(monkeypatch):
    client = _client()
    monkeypatch.setattr(client.api, "get", Mock(return_value={"something": []}))
    with pytest.raises(ArgoResponseError, match="resource list"):
        list(client.definitions("sales", "cron-workflows"))
    client.close()


def test_connection_checks_each_namespace_even_when_first_has_definitions():
    client = Mock(list_scopes=("sales", "finance"), all_namespaces=False)
    client.probe.side_effect = lambda ns, _: {"metadata": {"name": "visible"}} if ns == "sales" else None
    provider = ArgoChecks(Mock(client=client))
    access = provider.check_access()
    definitions = provider.get_pipelines()
    assert "2 namespace(s)" in access.summary
    assert definitions.caveat is None
    assert client.probe.call_args_list == [
        call("sales", "workflows"),
        call("finance", "workflows"),
        call("sales", "cron-workflows"),
        call("sales", "workflow-templates"),
        call("finance", "cron-workflows"),
        call("finance", "workflow-templates"),
    ]


def test_namespace_cannot_supply_a_path_segment():
    with pytest.raises(ValueError, match="namespaces"):
        _client(namespaces=["sales/../finance"])


@pytest.mark.parametrize("namespaces", [None, []])
def test_selected_mode_cannot_accidentally_list_everything(namespaces):
    with pytest.raises(ValueError, match="Select at least one Argo namespace"):
        _client(namespaces=namespaces)


def test_all_namespaces_uses_cluster_paths_and_keeps_cursor(monkeypatch):
    client = _client(allNamespaces=True, namespaces=[])
    get = Mock(
        side_effect=[
            {"items": [{"metadata": {"namespace": "sales"}}], "metadata": {"continue": "page2"}},
            {"items": [{"metadata": {"namespace": "finance"}}], "metadata": {}},
        ]
    )
    monkeypatch.setattr(client.api, "get", get)
    assert client.list_scopes == (None,)
    assert [r["metadata"]["namespace"] for r in client.definitions(None, "cron-workflows")] == ["sales", "finance"]
    assert get.call_args_list == [
        call("/cron-workflows/?listOptions.limit=100", retry_safe_get=True),
        call("/cron-workflows/?listOptions.limit=100&listOptions.continue=page2", retry_safe_get=True),
    ]
    client.close()


def test_selected_mode_cannot_call_a_cluster_path():
    client = _client()
    assert client.list_scopes == ("sales", "finance")
    with pytest.raises(ValueError, match="requires All namespaces"):
        client.probe(None, "workflows")
    client.close()


def test_all_namespaces_does_not_fall_back_on_forbidden():
    client = Mock(list_scopes=(None,), all_namespaces=True)
    response = Response()
    response.status_code = 403
    client.probe.side_effect = HTTPError(response=response)
    with pytest.raises(CheckError):
        ArgoChecks(Mock(client=client)).check_access()
    client.probe.assert_called_once_with(None, "workflows")


def test_all_namespaces_checks_every_resource_kind_even_when_empty():
    client = Mock(list_scopes=(None,), all_namespaces=True)
    client.probe.return_value = None
    provider = ArgoChecks(Mock(client=client))
    assert "all namespaces" in provider.check_access().summary
    assert provider.get_pipelines().caveat
    assert client.probe.call_args_list == [
        call(None, "workflows"),
        call(None, "cron-workflows"),
        call(None, "workflow-templates"),
    ]


def test_all_namespaces_groups_same_named_definitions_and_runs_by_actual_namespace():
    cron_sales = _definition(uid="cron-sales").resource
    cron_finance = _definition(uid="cron-finance").resource
    cron_sales["metadata"]["namespace"] = "sales"
    cron_finance["metadata"]["namespace"] = "finance"
    run_sales = _run("sales", uid="sales-run", owner="cron-sales")
    run_finance = _run("finance", uid="finance-run", owner="cron-finance")
    direct_shared = _run("other", uid="other-run", owner=None, template="shared", cluster_scope=True)
    for run in (run_sales, run_finance, direct_shared):
        run["metadata"]["creationTimestamp"] = datetime.now(timezone.utc).isoformat()
    client = Mock(list_scopes=(None,))
    client.definitions.side_effect = [[cron_sales, cron_finance], []]
    client.workflows.return_value = [run_finance, run_sales, direct_shared]
    source = Mock(
        client=client,
        source_config=Mock(statusLookbackDays=1),
        service_connection=Mock(numberOfStatus=10),
        _result_namespace=ArgoWorkflowsSource._result_namespace,
        _shared_template_spec=Mock(return_value={}),
    )

    entries = ArgoWorkflowsSource.get_pipelines_list(source)

    assert [(entry.namespace, entry.kind, entry.name, entry.runs) for entry in entries] == [
        ("finance", "CronWorkflow", "daily", [run_finance]),
        ("other", "ClusterWorkflowTemplate", "shared", [direct_shared]),
        ("sales", "CronWorkflow", "daily", [run_sales]),
    ]
    assert len({entry.pipeline_name for entry in entries}) == 3
    assert client.definitions.call_args_list == [call(None, "cron-workflows"), call(None, "workflow-templates")]
    assert client.workflows.call_args.args[0] is None


def test_all_namespaces_rejects_a_result_without_namespace():
    with pytest.raises(ArgoResponseError, match=r"missing metadata\.namespace"):
        ArgoWorkflowsSource._result_namespace(None, {"metadata": {"name": "unscoped"}})


@pytest.mark.parametrize("namespace", [None, "finance"])
def test_selected_scope_does_not_catalog_records_from_outside_the_namespace(namespace):
    client = Mock(list_scopes=("sales",))
    client.definitions.return_value = [{"metadata": {"namespace": namespace, "name": "daily"}}]
    source = Mock(
        client=client,
        source_config=Mock(statusLookbackDays=1),
        _result_namespace=ArgoWorkflowsSource._result_namespace,
    )
    with pytest.raises(ArgoResponseError, match=r"missing metadata\.namespace|requested namespace"):
        ArgoWorkflowsSource.get_pipelines_list(source)
    client.workflows.assert_not_called()
