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
    """Verify all namespaces, including readable but empty ones."""

    def __init__(self, argo: Borrowed[ArgoClient]) -> None:
        self._argo = argo

    @check(PipelineStep.CheckAccess)
    def check_access(self) -> Evidence:
        client = self._argo.client
        for namespace in client.namespaces:
            call_endpoint(lambda ns=namespace: client.probe(ns, "workflows"), f"list workflows in {namespace}")
        return Evidence(summary=f"Read access verified in {len(client.namespaces)} namespace(s)")

    @check(PipelineStep.GetPipelines)
    def get_pipelines(self) -> Evidence:
        client = self._argo.client
        found = False
        for namespace in client.namespaces:
            for _, resource in DEFINITIONS:
                item = call_endpoint(
                    lambda ns=namespace, res=resource: client.probe(ns, res), f"list {resource} in {namespace}"
                )
                found = found or item is not None
        return Evidence(
            summary=f"Definitions readable in {len(client.namespaces)} namespace(s)",
            caveat=None
            if found
            else Diagnosis(
                title="No namespaced workflow definitions found",
                remediation="Recent direct submissions of a ClusterWorkflowTemplate can still be ingested. "
                "To ingest a namespaced definition, create a CronWorkflow or WorkflowTemplate.",
            ),
        )


class ArgoWorkflowsConnection(BaseConnection[ArgoWorkflowsConfig, ArgoClient]):
    """Build and close the read-only Argo REST client."""

    def _get_client(self) -> ArgoClient:
        client = ArgoClient(self.service_connection)
        self._on_close(client.close)
        return client

    def checks(self) -> ChecksProvider:
        return ArgoChecks(self.borrow())
