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
"""Standard Argo Workflows connection and diagnostic checks."""

from __future__ import annotations

from typing import TYPE_CHECKING

from metadata.core.connections.test_connection import Diagnosis, Evidence, check
from metadata.core.connections.test_connection.checks.pipeline import PipelineStep
from metadata.core.connections.test_connection.checks.rest import call_endpoint
from metadata.generated.schema.entity.services.connections.pipeline.argoWorkflowsConnection import (
    ArgoWorkflowsConnection as ArgoWorkflowsConfig,
)
from metadata.ingestion.connections.connection import BaseConnection
from metadata.ingestion.source.pipeline.argoworkflows.client import DEFINITIONS, ArgoClient

if TYPE_CHECKING:
    from metadata.core.connections.lifetime import Borrowed
    from metadata.core.connections.test_connection import ChecksProvider


class ArgoChecks:
    """Verify the chosen scope, including readable but empty collections."""

    def __init__(self, argo: Borrowed[ArgoClient]) -> None:
        self._argo = argo

    @check(PipelineStep.CheckAccess)
    def check_access(self) -> Evidence:
        client = self._argo.client
        for namespace in client.list_scopes:
            call_endpoint(
                lambda ns=namespace: client.probe(ns, "workflows"),
                f"list workflows {self._scope_label(namespace)}",
            )
        scope = "across all namespaces" if client.all_namespaces else f"in {len(client.list_scopes)} namespace(s)"
        return Evidence(summary=f"Read access verified {scope}")

    @check(PipelineStep.GetPipelines)
    def get_pipelines(self) -> Evidence:
        client = self._argo.client
        found = False
        for namespace in client.list_scopes:
            for _, resource in DEFINITIONS:
                item = call_endpoint(
                    lambda ns=namespace, res=resource: client.probe(ns, res),
                    f"list {resource} {self._scope_label(namespace)}",
                )
                found = found or item is not None
        scope = "across all namespaces" if client.all_namespaces else f"in {len(client.list_scopes)} namespace(s)"
        return Evidence(
            summary=f"Definitions readable {scope}",
            caveat=None
            if found
            else Diagnosis(
                title="No namespaced workflow definitions found",
                remediation="Recent direct submissions of a ClusterWorkflowTemplate can still be ingested. "
                "To ingest a namespaced definition, create a CronWorkflow or WorkflowTemplate.",
            ),
        )

    @staticmethod
    def _scope_label(namespace: str | None) -> str:
        return "across all namespaces (requires cluster-wide read access)" if namespace is None else f"in {namespace}"


class ArgoWorkflowsConnection(BaseConnection[ArgoWorkflowsConfig, ArgoClient]):
    """Build and close the read-only Argo REST client."""

    def _get_client(self) -> ArgoClient:
        client = ArgoClient(self.service_connection)
        self._on_close(client.close)
        return client

    def checks(self) -> ChecksProvider:
        return ArgoChecks(self.borrow())
