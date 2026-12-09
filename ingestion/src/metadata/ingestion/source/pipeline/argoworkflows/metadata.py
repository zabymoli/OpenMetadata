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
"""Catalog existing Argo Workflows using OpenMetadata's pipeline topology."""

from __future__ import annotations

import traceback
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING
from urllib.parse import quote

from requests import HTTPError

from metadata.domain.tags import TagDefinition
from metadata.generated.schema.api.data.createPipeline import CreatePipelineRequest
from metadata.generated.schema.entity.data.pipeline import PipelineState, PipelineStatus
from metadata.generated.schema.entity.services.connections.pipeline.argoWorkflowsConnection import (
    ArgoWorkflowsConnection,
)
from metadata.generated.schema.entity.services.ingestionPipelines.status import StackTraceError
from metadata.generated.schema.metadataIngestion.workflow import Source as WorkflowSource
from metadata.generated.schema.type.basic import EntityName, FullyQualifiedEntityName, Markdown, SourceUrl, Timestamp
from metadata.ingestion.api.models import Either
from metadata.ingestion.api.steps import InvalidSourceException
from metadata.ingestion.models.pipeline_status import OMetaPipelineStatus
from metadata.ingestion.ometa.client import APIError
from metadata.ingestion.source.pipeline.argoworkflows.client import DEFINITIONS, ArgoClient, ArgoResponseError
from metadata.ingestion.source.pipeline.argoworkflows.mapping import (
    Definition,
    definition_tasks,
    group_runs,
    phase,
    run_keys,
    run_tasks,
    time_model,
    timestamp,
)
from metadata.ingestion.source.pipeline.pipeline_service import PipelineServiceSource

if TYPE_CHECKING:
    from collections.abc import Iterable
    from typing import Any

    from metadata.generated.schema.api.lineage.addLineage import AddLineageRequest
    from metadata.ingestion.models.ometa_classification import OMetaTagAndClassification
    from metadata.ingestion.ometa.ometa_api import OpenMetadata

CLASSIFICATION = "ArgoLabels"


def _http_status(exc: APIError | HTTPError) -> int | None:
    if isinstance(exc, APIError):
        return exc.status_code
    return exc.response.status_code if exc.response is not None else None


class ArgoWorkflowsSource(PipelineServiceSource):
    """Read definitions, labels and recent executions without altering the cluster."""

    client: ArgoClient
    service_connection: ArgoWorkflowsConnection

    @classmethod
    def create(cls, config_dict, metadata: OpenMetadata, pipeline_name: str | None = None) -> ArgoWorkflowsSource:
        config = WorkflowSource.model_validate(config_dict)
        if not isinstance(config.serviceConnection.root.config, ArgoWorkflowsConnection):
            raise InvalidSourceException("Expected an ArgoWorkflows connection configuration.")
        return cls(config, metadata)

    def get_pipelines_list(self) -> list[Definition]:
        result = []
        self._templates: dict[str, dict[str, Definition]] = {}
        since = datetime.now(timezone.utc) - timedelta(days=self.source_config.statusLookbackDays or 1)
        lookback_start = int(since.timestamp() * 1000)
        for scope in self.client.list_scopes:
            definitions_by_namespace: dict[str, list[Definition]] = defaultdict(list)
            runs_by_namespace: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for kind, resource in DEFINITIONS:
                for item in self.client.definitions(scope, resource):
                    namespace = self._result_namespace(scope, item)
                    spec = item.get("spec") or {}
                    definitions_by_namespace[namespace].append(
                        Definition(
                            namespace,
                            kind,
                            item,
                            (spec.get("workflowSpec") or {}) if kind == "CronWorkflow" else spec,
                        )
                    )
            for run in self.client.workflows(scope, since):
                runs_by_namespace[self._result_namespace(scope, run)].append(run)
            for namespace in sorted(definitions_by_namespace.keys() | runs_by_namespace.keys()):
                definitions = definitions_by_namespace[namespace]
                self._templates[namespace] = {d.name: d for d in definitions if d.kind == "WorkflowTemplate"}
                shared_templates = group_runs(
                    definitions,
                    runs_by_namespace[namespace],
                    self.service_connection.numberOfStatus or 10,
                    lookback_start,
                )
                for definition in shared_templates:
                    definition.spec = self._shared_template_spec(definition)
                result.extend(definitions + shared_templates)
        return result

    @staticmethod
    def _result_namespace(scope: str | None, item: dict[str, Any]) -> str:
        namespace = (item.get("metadata") or {}).get("namespace")
        if not isinstance(namespace, str) or not namespace:
            raise ArgoResponseError("An Argo result is missing metadata.namespace.")
        if scope is not None and namespace != scope:
            raise ArgoResponseError("An Argo result does not belong to the requested namespace.")
        return namespace

    def _shared_template_spec(self, definition: Definition):
        # A run that has started is more likely to have Argo's stored spec
        # than a newer submission still waiting for a controller.
        run = next(
            (run for run in definition.runs if (run.get("status") or {}).get("startedAt")),
            definition.runs[0],
        )
        meta = run["metadata"]
        try:
            return self.client.stored_template_spec(definition.namespace, meta["name"], meta["uid"])
        except (APIError, HTTPError) as exc:
            if _http_status(exc) != 404:
                raise
            # Run retention can remove the source after the initial list.
            # Its status from the list can still be imported without a graph.
            return {}

    def get_pipeline_name(self, pipeline_details: Definition) -> str:
        return pipeline_details.pipeline_name

    def yield_tag(self, pipeline_details: Definition) -> Iterable[Either[OMetaTagAndClassification]]:
        pipeline_fqn = self.get_pipeline_fqn(pipeline_details)
        for label in pipeline_details.label_tags:
            yield from self.register_tag(
                entity_fqn=pipeline_fqn,
                definition=TagDefinition(
                    classification_name=CLASSIFICATION,
                    classification_description="Labels from Argo Workflows definitions.",
                    tag_name=label,
                    tag_description="Kubernetes label on an Argo workflow definition.",
                ),
            )

    def yield_pipeline(self, pipeline_details: Definition) -> Iterable[Either[CreatePipelineRequest]]:
        definition = pipeline_details
        tasks, _ = definition_tasks(definition, self._templates[definition.namespace])
        resource = dict(DEFINITIONS).get(definition.kind, "cluster-workflow-templates")
        name = quote(definition.name, safe="")
        source_path = (
            f"{resource}/{name}"
            if definition.kind == "ClusterWorkflowTemplate"
            else f"{resource}/{quote(definition.namespace, safe='')}/{name}"
        )
        description = (
            f"Argo ClusterWorkflowTemplate directly submitted in Kubernetes namespace `{definition.namespace}`."
            if definition.kind == "ClusterWorkflowTemplate"
            else f"Argo {definition.kind} in Kubernetes namespace `{definition.namespace}`."
        )
        if definition.schedules:
            summary = ", ".join(f"`{schedule}`" for schedule in definition.schedules)
            description += f"\n\nSchedules: {summary}."
            if timezone_name := definition.resource["spec"].get("timezone"):
                description += f" Time zone: `{timezone_name}`."
        request = CreatePipelineRequest(
            name=EntityName(definition.pipeline_name),
            displayName=(
                f"{definition.name} ({definition.namespace}, shared template)"
                if definition.kind == "ClusterWorkflowTemplate"
                else f"{definition.name} ({definition.namespace})"
            ),
            description=Markdown(description),
            sourceUrl=SourceUrl(f"{self.client.base_url}/{source_path}"),
            service=FullyQualifiedEntityName(self.context.get().pipeline_service),
            tasks=tasks,
            tags=self.get_tag_by_fqn(self.get_pipeline_fqn(definition)),
            scheduleInterval=definition.schedules[0] if len(definition.schedules) == 1 else None,
            state=PipelineState.Active if definition.active else PipelineState.Inactive,
        )
        yield Either(right=request)
        self.register_record(request)

    def yield_pipeline_status(self, pipeline_details: Definition) -> Iterable[Either[OMetaPipelineStatus]]:
        definition = pipeline_details
        if not definition.runs:
            return
        fqn = self.get_pipeline_fqn(definition)
        tasks, entrypoint = definition_tasks(definition, self._templates[definition.namespace])
        names = {task.name for task in tasks}
        times = [
            millis for run in definition.runs if (millis := timestamp(run["metadata"]["creationTimestamp"])) is not None
        ]
        if not times:
            return
        rows = self.metadata.list_pipeline_statuses(fqn, min(times), max(times) + 999)
        keys = run_keys(definition.runs, rows)
        for run in definition.runs:
            meta = run["metadata"]
            if meta["uid"] not in keys:
                yield Either(left=StackTraceError(name=meta["name"], error="No free run status key in this second."))
                continue
            status = run.get("status") or {}
            try:
                nodes = self._nodes(definition.namespace, meta["name"]) if names else {}
                record = PipelineStatus(
                    timestamp=Timestamp(keys[meta["uid"]]),
                    executionId=meta["uid"],
                    executionStatus=phase(status.get("phase")),
                    endTime=time_model(status.get("finishedAt")),
                    taskStatus=run_tasks(meta["name"], nodes, names, entrypoint),
                )
                yield Either(right=OMetaPipelineStatus(pipeline_fqn=fqn, pipeline_status=record))
            except (APIError, HTTPError) as exc:
                yield Either(left=StackTraceError(name=meta["name"], error=str(exc), stackTrace=traceback.format_exc()))

    def _nodes(self, namespace: str, workflow_name: str):
        try:
            return self.client.workflow_nodes(namespace, workflow_name)
        except (APIError, HTTPError) as exc:
            if _http_status(exc) != 404:
                raise
            # History retention can remove a Workflow after the initial list.
            return {}

    def yield_pipeline_lineage_details(self, pipeline_details: Definition) -> Iterable[Either[AddLineageRequest]]:
        """Argo dependencies are execution order, not dataset lineage."""
        return ()

    def mark_pipelines_as_deleted(self):
        """A changed namespace selection is not proof of upstream deletion."""
        return ()
