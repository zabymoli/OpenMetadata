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
"""Read the configured namespaces through the Argo Server REST API."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from urllib.parse import quote, urlencode, urlsplit

from metadata.generated.schema.security.ssl.verifySSLConfig import VerifySSL
from metadata.ingestion.connections.source_api_client import TrackedREST
from metadata.ingestion.ometa.client import ClientConfig
from metadata.utils.ssl_registry import get_verify_ssl_fn

if TYPE_CHECKING:
    from collections.abc import Iterator
    from datetime import datetime

    from metadata.generated.schema.entity.services.connections.pipeline.argoWorkflowsConnection import (
        ArgoWorkflowsConnection,
    )

DEFINITIONS = (("CronWorkflow", "cron-workflows"), ("WorkflowTemplate", "workflow-templates"))
WORKFLOW_FIELDS = ",".join(
    (
        "metadata.continue",
        "items.metadata.name",
        "items.metadata.namespace",
        "items.metadata.uid",
        "items.metadata.creationTimestamp",
        "items.metadata.ownerReferences",
        "items.spec.workflowTemplateRef",
        "items.status.phase",
        "items.status.startedAt",
        "items.status.finishedAt",
    )
)

STORED_SPEC_PREFIX = "status.storedWorkflowTemplateSpec"
STORED_SPEC_FIELDS = ",".join(
    (
        "metadata.uid",
        "spec.entrypoint",
        f"{STORED_SPEC_PREFIX}.entrypoint",
        f"{STORED_SPEC_PREFIX}.templates.name",
        *(
            f"{STORED_SPEC_PREFIX}.templates.dag.tasks.{key}"
            for key in ("name", "template", "templateRef.template", "dependencies", "depends")
        ),
        *(f"{STORED_SPEC_PREFIX}.templates.steps.{key}" for key in ("name", "template", "templateRef.template")),
    )
)


class ArgoResponseError(ValueError):
    """The endpoint did not return a valid Argo resource list."""


class ArgoClient:
    """One Argo Server connection and an explicit set of Kubernetes namespaces."""

    def __init__(self, config: ArgoWorkflowsConnection) -> None:
        self.config = config
        self.namespaces = tuple(dict.fromkeys(namespace.root for namespace in config.namespaces))
        self.base_url = config.hostPort.rstrip("/").removesuffix("/api/v1")
        url = urlsplit(self.base_url)
        if (
            url.scheme not in {"https", "http"}
            or not url.hostname
            or url.username
            or url.password
            or url.query
            or url.fragment
        ):
            raise ValueError("Argo Server URL must be an HTTP(S) base URL without credentials, query, or fragment.")
        verify = get_verify_ssl_fn(config.verifySSL or VerifySSL.no_ssl)(config.sslConfig)
        token = config.apiToken.get_secret_value().strip()
        self.api = TrackedREST(
            ClientConfig(
                base_url=self.base_url,
                api_version="api/v1",
                auth_header="Authorization",
                auth_token=lambda: (token.removeprefix("Bearer "), 0),
                verify=verify,
                raise_on_html=True,
                retry=3,
                retry_wait=2,
                get_retry_codes=[429, 502, 503, 504],
            ),
            source_name="argoworkflows",
        )

    def close(self) -> None:
        self.api.close()

    def _get_json(self, path: str, query: dict[str, str] | None = None) -> dict[str, Any]:
        url = f"{path}?{urlencode(query)}" if query else path
        payload = self.api.get(url, retry_safe_get=True)
        if not isinstance(payload, dict):
            raise ArgoResponseError(f"Argo Server did not return a JSON object for {path}.")
        return payload

    def _list(self, resource: str, namespace: str, query: dict[str, str]) -> Iterator[dict[str, Any]]:
        path = f"/{resource}/{quote(namespace, safe='')}"
        seen: set[str] = set()
        while True:
            payload = self._get_json(path, query)
            items = payload.get("items")
            if "items" not in payload or (items is not None and not isinstance(items, list)):
                raise ArgoResponseError(f"Argo Server did not return a resource list for {path}.")
            yield from items or ()
            cursor = (payload.get("metadata") or {}).get("continue")
            if not cursor:
                return
            if cursor in seen:
                raise ArgoResponseError(f"Argo Server repeated a pagination token for {path}.")
            seen.add(cursor)
            query = {**query, "listOptions.continue": cursor}

    def definitions(self, namespace: str, resource: str) -> Iterator[dict[str, Any]]:
        return self._list(resource, namespace, {"listOptions.limit": "100"})

    def workflows(self, namespace: str, since: datetime) -> Iterator[dict[str, Any]]:
        # Argo Server's workflow endpoint applies limit to a combined result and can
        # omit a continuation token. Bound by lookback, then cap per pipeline locally.
        return self._list("workflows", namespace, {"createdAfter": since.isoformat(), "fields": WORKFLOW_FIELDS})

    def probe(self, namespace: str, resource: str) -> dict[str, Any] | None:
        return next(self._list(resource, namespace, {"listOptions.limit": "1"}), None)

    def workflow_nodes(self, namespace: str, workflow_name: str) -> dict[str, dict[str, Any]]:
        path = f"/workflows/{quote(namespace, safe='')}/{quote(workflow_name, safe='')}"
        payload = self._get_json(path, {"fields": "metadata.uid,status.nodes"})
        return (payload.get("status") or {}).get("nodes") or {}

    def stored_template_spec(self, namespace: str, workflow_name: str, workflow_uid: str) -> dict[str, Any]:
        """Read the spec Argo saved for this specific accessible run, not the cluster-wide definition."""
        path = f"/workflows/{quote(namespace, safe='')}/{quote(workflow_name, safe='')}"
        payload = self._get_json(path, {"fields": STORED_SPEC_FIELDS})
        if (payload.get("metadata") or {}).get("uid") != workflow_uid:
            return {}
        spec = (payload.get("status") or {}).get("storedWorkflowTemplateSpec") or {}
        if spec and (entrypoint := (payload.get("spec") or {}).get("entrypoint")):
            return {**spec, "entrypoint": entrypoint}
        return spec
