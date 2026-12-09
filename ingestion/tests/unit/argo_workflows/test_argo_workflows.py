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

from metadata.generated.schema.entity.data.pipeline import PipelineStatus, StatusType
from metadata.generated.schema.entity.services.connections.pipeline.argoWorkflowsConnection import (
    ArgoWorkflowsConnection,
)
from metadata.generated.schema.type.basic import Timestamp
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
    group_runs(
        [cron, template], [_run(template="daily"), _run(owner=None, template="daily", cluster_scope=True)], 10, 0
    )
    assert not cron.runs
    assert not template.runs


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
            "apiToken": "dummy-token",
            **overrides,
        }
    )
    return ArgoClient(cfg)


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


def test_invalid_response_cannot_be_mistaken_for_empty_namespace(monkeypatch):
    client = _client()
    monkeypatch.setattr(client.api, "get", Mock(return_value={"something": []}))
    with pytest.raises(ArgoResponseError, match="resource list"):
        list(client.definitions("sales", "cron-workflows"))
    client.close()


def test_connection_checks_each_namespace_even_when_first_has_definitions():
    client = Mock(namespaces=("sales", "finance"))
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
