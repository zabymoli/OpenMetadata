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
"""Read namespaced or cluster-wide collections through the Argo Server REST API."""

from __future__ import annotations

from os import getenv
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, urlencode, urlsplit

from metadata.generated.schema.entity.services.connections.pipeline.argoworkflows.bearerToken import (
    ArgoBearerTokenAuthentication,
)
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

TRUSTED_URL_ENV = "OM_ARGO_WORKFLOWS_TRUSTED_URL"
PROJECTED_TOKEN_PATH = Path("/var/run/secrets/kubernetes.io/serviceaccount/token")


def argo_base_url(raw_url: str) -> str:
    parsed = urlsplit(raw_url.rstrip("/").removesuffix("/api/v1"))
    if (
        parsed.scheme not in {"https", "http"}
        or not parsed.hostname
        or "@" in parsed.netloc
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("Argo Server URL must be an HTTP(S) base URL without credentials, query, or fragment.")
    host = parsed.hostname.lower()
    if ":" in host:
        host = f"[{host}]"
    default_port = 443 if parsed.scheme == "https" else 80
    port = f":{parsed.port}" if parsed.port is not None and parsed.port != default_port else ""
    return f"{parsed.scheme}://{host}{port}{parsed.path.rstrip('/')}"


def projected_token() -> tuple[str, int]:
    """Read the rotating token from the standard pod mount, not connection data."""
    try:
        token = PROJECTED_TOKEN_PATH.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise ValueError("The ingestion pod does not expose a Kubernetes Service Account token.") from exc
    if not token:
        raise ValueError("The Kubernetes Service Account token in the ingestion pod is empty.")
    # REST refreshes on every request when the callback returns zero lifetime,
    # so a kubelet rotation is picked up even during a long-running ingestion.
    return token, 0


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
    """An Argo Server connection with an explicit namespace scope."""

    def __init__(self, config: ArgoWorkflowsConnection) -> None:
        self.config = config
        self.namespaces = tuple(dict.fromkeys(namespace.root for namespace in config.namespaces or ()))
        self.all_namespaces = config.allNamespaces is True
        if not self.all_namespaces and not self.namespaces:
            raise ValueError("Select at least one Argo namespace or explicitly enable All namespaces.")
        self.base_url = argo_base_url(config.hostPort)
        verify = get_verify_ssl_fn(config.verifySSL or VerifySSL.no_ssl)(config.sslConfig)
        if isinstance(config.authType, ArgoBearerTokenAuthentication):
            token = config.authType.apiToken.get_secret_value().strip().removeprefix("Bearer ")

            def auth_token() -> tuple[str, int]:
                return token, 0
        else:
            trusted_url = getenv(TRUSTED_URL_ENV)
            if (
                not self.base_url.startswith("https://")
                or not trusted_url
                or self.base_url != argo_base_url(trusted_url)
                or verify is False
            ):
                raise ValueError(
                    "Kubernetes Service Account authentication requires certificate verification "
                    f"and an HTTPS Argo Server URL matching the runner's {TRUSTED_URL_ENV}."
                )
            auth_token = projected_token
        self.api = TrackedREST(
            ClientConfig(
                base_url=self.base_url,
                api_version="api/v1",
                auth_header="Authorization",
                auth_token=auth_token,
                allow_redirects=False,
                verify=verify,
                raise_on_html=True,
                retry=3,
                retry_wait=2,
                get_retry_codes=[429, 502, 503, 504],
            ),
            source_name="argoworkflows",
        )

    @property
    def list_scopes(self) -> tuple[str | None, ...]:
        """None denotes an explicitly requested cluster-wide list."""
        return (None,) if self.all_namespaces else self.namespaces

    def close(self) -> None:
        self.api.close()

    def _get_json(self, path: str, query: dict[str, str] | None = None) -> dict[str, Any]:
        url = f"{path}?{urlencode(query)}" if query else path
        payload = self.api.get(url, retry_safe_get=True)
        if not isinstance(payload, dict):
            raise ArgoResponseError(f"Argo Server did not return a JSON object for {path}.")
        return payload

    def _list(self, resource: str, namespace: str | None, query: dict[str, str]) -> Iterator[dict[str, Any]]:
        if not namespace and not (namespace is None and self.all_namespaces):
            raise ValueError("An Argo list without a namespace requires All namespaces.")
        # The Argo REST gateway matches the trailing slash for an empty namespace.
        path = f"/{resource}/{quote(namespace or '', safe='')}"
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

    def definitions(self, namespace: str | None, resource: str) -> Iterator[dict[str, Any]]:
        return self._list(resource, namespace, {"listOptions.limit": "100"})

    def workflows(self, namespace: str | None, since: datetime) -> Iterator[dict[str, Any]]:
        # Argo Server's workflow endpoint applies limit to a combined result and can
        # omit a continuation token. Bound by lookback, then cap per pipeline locally.
        return self._list("workflows", namespace, {"createdAfter": since.isoformat(), "fields": WORKFLOW_FIELDS})

    def probe(self, namespace: str | None, resource: str) -> dict[str, Any] | None:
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
