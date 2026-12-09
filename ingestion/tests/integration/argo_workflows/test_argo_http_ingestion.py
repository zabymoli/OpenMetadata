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

"""Exercise Argo's read-only API contract over HTTP and through the ingestion source."""

import json
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

import pytest

from metadata.generated.schema.entity.classification.tag import Tag
from metadata.generated.schema.entity.services.connections.pipeline.argoWorkflowsConnection import (
    ArgoWorkflowsConnection,
)
from metadata.generated.schema.metadataIngestion.pipelineServiceMetadataPipeline import PipelineServiceMetadataPipeline
from metadata.ingestion.source.pipeline.argoworkflows.client import ArgoClient
from metadata.ingestion.source.pipeline.argoworkflows.metadata import ArgoWorkflowsSource
from metadata.ingestion.source.pipeline.argoworkflows.service_spec import ServiceSpec
from metadata.utils import fqn

NAMESPACES = ("sales", "finance")
TOKEN = "fixture-read-only-token"


@pytest.fixture
def argo_server():
    calls = []
    created = datetime.now(timezone.utc).isoformat()

    def cron(namespace):
        return {
            "metadata": {
                "namespace": namespace,
                "name": "daily",
                "uid": f"cron-{namespace}",
                "labels": {"team": namespace},
            },
            "spec": {"schedule": "0 0 * * *", "timezone": "Etc/UTC", "workflowSpec": {}},
        }

    def run(namespace):
        return {
            "metadata": {
                "namespace": namespace,
                "name": "shared-run",
                "uid": f"shared-{namespace}",
                "creationTimestamp": created,
            },
            "spec": {"workflowTemplateRef": {"name": "shared", "clusterScope": True}},
            "status": {"phase": "Succeeded", "startedAt": created},
        }

    class ArgoHandler(BaseHTTPRequestHandler):
        def log_message(self, _format, *_args):
            pass

        def do_GET(self):
            request = urlsplit(self.path)
            query = parse_qs(request.query)
            parts = request.path.removeprefix("/api/v1/").split("/")
            calls.append((request.path, query))
            if self.headers.get("Authorization") != f"Bearer {TOKEN}":
                self.send_error(401)
                return
            if len(parts) == 3 and parts[0] == "workflows" and parts[1] in NAMESPACES and parts[2] == "shared-run":
                payload = {
                    "metadata": {"uid": f"shared-{parts[1]}"},
                    "status": {
                        "nodes": {
                            "root": {"name": "shared-run", "type": "DAG", "phase": "Succeeded"},
                            "task": {
                                "name": "shared-run.extract",
                                "displayName": "extract",
                                "type": "Pod",
                                "phase": "Succeeded",
                                "boundaryID": "root",
                            },
                        },
                        "storedWorkflowTemplateSpec": {
                            "entrypoint": "main",
                            "templates": [{"name": "main", "dag": {"tasks": [{"name": "extract"}]}}],
                        },
                    },
                }
            elif len(parts) == 2 and (parts[1] in NAMESPACES or not parts[1]):
                kind, namespace = parts
                namespaces = (namespace,) if namespace else NAMESPACES
                if kind == "cron-workflows" and not namespace:
                    matches_cursor = query.get("listOptions.continue") == ["next"]
                    payload = {
                        "metadata": {} if matches_cursor else {"continue": "next"},
                        "items": [cron("finance" if matches_cursor else "sales")],
                    }
                elif kind == "cron-workflows":
                    payload = {"items": [cron(namespace)]}
                elif kind == "workflow-templates":
                    payload = {"items": []}
                elif kind == "workflows":
                    payload = {"items": [run(ns) for ns in namespaces]}
                else:
                    self.send_error(404)
                    return
            else:
                self.send_error(404)
                return
            encoded = json.dumps(payload).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

    with ThreadingHTTPServer(("127.0.0.1", 0), ArgoHandler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", calls
        finally:
            server.shutdown()
            thread.join(timeout=5)


@pytest.mark.parametrize("all_namespaces", [False, True])
def test_discovers_argo_definitions_and_direct_shared_runs_over_http(argo_server, all_namespaces):
    base_url, calls = argo_server
    connection = ArgoWorkflowsConnection.model_validate(
        {
            "hostPort": base_url,
            "namespaces": [] if all_namespaces else ["sales"],
            "allNamespaces": all_namespaces,
            "authType": {"type": "BearerToken", "apiToken": TOKEN},
        }
    )
    source = object.__new__(ArgoWorkflowsSource)
    source.service_connection = connection
    source.source_config = PipelineServiceMetadataPipeline(includeTags=True)
    stored_tags = {}
    source.metadata = Mock(
        list_pipeline_statuses=Mock(return_value=[]),
        get_by_name=Mock(side_effect=lambda *, entity, fqn: stored_tags.get(fqn) if entity is Tag else None),
    )
    source.context.get().pipeline_service = "argo-fixture"
    source.client = ArgoClient(connection)
    assert ServiceSpec.metadata_source_class == f"{ArgoWorkflowsSource.__module__}.{ArgoWorkflowsSource.__name__}"
    try:
        by_name = {d.pipeline_name: d for d in source.get_pipelines_list()}
        for definition in by_name.values():
            for record in source.yield_tag_details(definition):
                assert record.right
                request = record.right.tag_request
                tag_fqn = fqn.build(
                    None, Tag, classification_name=request.classification.root, tag_name=request.name.root
                )
                stored_tags[tag_fqn] = request
        pipelines = {}
        for name, definition in by_name.items():
            (emitted,) = source.yield_pipeline(definition)
            assert emitted.right
            pipelines[name] = emitted.right
        statuses = {
            name: [item.right.pipeline_status for item in source.yield_pipeline_status(definition)]
            for name, definition in by_name.items()
        }
        assert not list(source.mark_pipelines_as_deleted())
        assert not list(source.yield_pipeline_lineage_details(next(iter(by_name.values()))))
    finally:
        source.client.close()

    namespaces = set(NAMESPACES) if all_namespaces else {"sales"}
    assert set(by_name) == {
        name for ns in namespaces for name in (f"{ns}.CronWorkflow.daily", f"{ns}.ClusterWorkflowTemplate.shared")
    }
    for ns in namespaces:
        assert by_name[f"{ns}.CronWorkflow.daily"].label_tags == [f"team={ns}"]
        shared = by_name[f"{ns}.ClusterWorkflowTemplate.shared"]
        assert shared.runs[0]["metadata"]["uid"] == f"shared-{ns}"
        assert shared.spec["templates"][0]["dag"]["tasks"][0]["name"] == "extract"
        cron_name = f"{ns}.CronWorkflow.daily"
        cluster_name = f"{ns}.ClusterWorkflowTemplate.shared"
        assert pipelines[cron_name].scheduleInterval == "0 0 * * *"
        assert pipelines[cron_name].description.root.endswith("Time zone: `Etc/UTC`.")
        assert "/cluster-workflow-templates/shared" in str(pipelines[cluster_name].sourceUrl.root)
        assert [fqn.split(tag.tagFQN.root) for tag in pipelines[cron_name].tags] == [["ArgoLabels", f"team={ns}"]]
        assert not statuses[cron_name]
        assert [r.executionId for r in statuses[cluster_name]] == [f"shared-{ns}"]
        assert [t.name for t in statuses[cluster_name][0].taskStatus] == ["extract"]

    paths = [path for path, _ in calls]
    assert all("/cluster-workflow-templates" not in path for path in paths)
    if all_namespaces:
        assert [q.get("listOptions.continue") for p, q in calls if p == "/api/v1/cron-workflows/"] == [
            None,
            ["next"],
        ]
    else:
        assert all("/sales" in path for path in paths)
