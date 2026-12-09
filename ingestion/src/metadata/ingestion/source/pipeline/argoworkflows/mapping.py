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
"""Map Argo definitions and executions without depending on Kubernetes client objects."""

from __future__ import annotations

import hashlib
import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from itertools import pairwise
from typing import Any

from metadata.generated.schema.entity.data.pipeline import PipelineStatus, StatusType, Task, TaskStatus
from metadata.generated.schema.type.basic import Timestamp
from metadata.utils.fqn import ENTITY_NAME_MAX_LENGTH

DEPENDENCY = re.compile(r"[a-zA-Z0-9_-]+(?:\.[a-zA-Z0-9_-]+)?")
PHASES = {
    "Succeeded": StatusType.Successful,
    "Failed": StatusType.Failed,
    "Error": StatusType.Failed,
    "Skipped": StatusType.Skipped,
    "Omitted": StatusType.Skipped,
}


def bounded_name(name: str) -> str:
    """Preserve the visible name except where OpenMetadata's name limit requires shortening it."""
    if len(name) <= ENTITY_NAME_MAX_LENGTH:
        return name
    suffix = "-" + hashlib.sha256(name.encode()).hexdigest()[:16]
    return name[: ENTITY_NAME_MAX_LENGTH - len(suffix)] + suffix


def timestamp(value: str | None) -> int | None:
    if not value:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000) if parsed.year >= 1970 else None


def time_model(value: str | None) -> Timestamp | None:
    millis = timestamp(value)
    return Timestamp(millis) if millis is not None else None


def phase(value: str | None) -> StatusType:
    return PHASES.get(value or "", StatusType.Pending)


@dataclass
class Definition:
    """The stable identity of a namespace-scoped Argo pipeline."""

    namespace: str
    kind: str
    resource: dict[str, Any]
    spec: dict[str, Any]
    runs: list[dict[str, Any]] = field(default_factory=list)

    @property
    def name(self) -> str:
        return self.resource["metadata"]["name"]

    @property
    def pipeline_name(self) -> str:
        return bounded_name(f"{self.namespace}.{self.kind}.{self.name}")

    @property
    def schedules(self) -> list[str]:
        if self.kind != "CronWorkflow":
            return []
        spec = self.resource["spec"]
        return spec.get("schedules") or ([spec["schedule"]] if spec.get("schedule") else [])

    @property
    def active(self) -> bool:
        return self.kind != "CronWorkflow" or not self.resource["spec"].get("suspend", False)

    @property
    def label_tags(self) -> list[str]:
        labels = self.resource["metadata"].get("labels") or {}
        return [
            bounded_name(f"{key}={value}" if value else key)
            for key, value in sorted(labels.items())
            if not key.startswith("workflows.argoproj.io/")
        ]


def group_runs(definitions: list[Definition], runs: list[dict[str, Any]], limit: int, cutoff: int) -> list[Definition]:
    """Group live runs and discover shared templates from direct submissions.

    A shared definition is cataloged per consuming namespace. We never list the
    cluster's templates, so unselected namespaces and unused templates stay out.
    """
    by_key = {(definition.namespace, definition.kind, definition.name): definition for definition in definitions}
    discovered: list[Definition] = []
    seen: set[str] = set()
    for run in sorted(runs, key=lambda row: row["metadata"]["creationTimestamp"], reverse=True):
        meta = run["metadata"]
        created = timestamp(meta["creationTimestamp"])
        if created is None or created < cutoff or meta["uid"] in seen:
            continue
        seen.add(meta["uid"])
        cron_owner = next(
            (
                owner
                for owner in meta.get("ownerReferences") or ()
                if owner.get("kind") == "CronWorkflow" and owner.get("apiVersion", "").startswith("argoproj.io/")
            ),
            None,
        )
        namespace = meta["namespace"]
        if cron_owner:
            definition = by_key.get((namespace, "CronWorkflow", cron_owner["name"]))
            if definition and definition.resource["metadata"].get("uid") != cron_owner.get("uid"):
                continue
        else:
            ref = (run.get("spec") or {}).get("workflowTemplateRef") or {}
            name = ref.get("name")
            if not name:
                continue
            kind = "ClusterWorkflowTemplate" if ref.get("clusterScope") else "WorkflowTemplate"
            key = (namespace, kind, name)
            definition = by_key.get(key)
            if definition is None and kind == "ClusterWorkflowTemplate":
                definition = Definition(namespace, kind, {"metadata": {"name": name}}, {})
                by_key[key] = definition
                discovered.append(definition)
        if definition and len(definition.runs) < limit:
            definition.runs.append(run)
    return discovered


def definition_tasks(definition: Definition, templates: dict[str, Definition]) -> tuple[list[Task], str | None]:
    """Read the entrypoint DAG or sequential groups of parallel steps."""
    spec = definition.spec
    ref = spec.get("workflowTemplateRef") or {}
    if ref:
        linked = None if ref.get("clusterScope") else templates.get(ref.get("name"))
        if linked is None:
            return [], None
        spec = {**linked.spec, **{key: spec[key] for key in ("entrypoint",) if key in spec}}
    entrypoint = spec.get("entrypoint")
    root = next((t for t in spec.get("templates") or () if t.get("name") == entrypoint), None)
    if root is None:
        return [], None

    steps = root.get("steps") or []
    dag = (root.get("dag") or {}).get("tasks") or []
    items = dag or [item for group in steps for item in group] or [root]
    names = {item["name"] for item in items}
    downstream: dict[str, set[str]] = defaultdict(set)
    if dag:
        for item in dag:
            deps = set(item.get("dependencies") or ())
            deps.update(token.split(".", 1)[0] for token in DEPENDENCY.findall(item.get("depends") or ""))
            for dependency in (deps & names) - {item["name"]}:
                downstream[dependency].add(item["name"])
    elif steps:
        for previous, following in pairwise(steps):
            for item in previous:
                downstream[item["name"]].update(step["name"] for step in following)

    tasks = [
        Task(
            name=item["name"],
            taskType=item.get("template") or item.get("templateRef", {}).get("template"),
            downstreamTasks=sorted(downstream[item["name"]]),
        )
        for item in items
    ]
    return tasks, entrypoint if not dag and not steps else None


def run_tasks(
    workflow_name: str,
    nodes: dict[str, dict[str, Any]],
    task_names: set[str],
    single_task: str | None,
) -> list[TaskStatus]:
    """Match logical task aliases, not template names or internal retry nodes."""
    matched: dict[str, tuple[int, str, dict[str, Any]]] = {}
    root_id = next((node_id for node_id, node in nodes.items() if node.get("name") == workflow_name), None)
    for node in nodes.values():
        is_root = node.get("name") == workflow_name
        name = single_task if is_root else node.get("displayName")
        if not name or name not in task_names:
            continue
        boundary = node.get("boundaryID")
        # A Steps entrypoint may place tasks under a StepGroup between root
        # and task (DAG task boundaries point directly to the root).
        if not is_root and (
            root_id is None or (boundary != root_id and nodes.get(boundary, {}).get("boundaryID") != root_id)
        ):
            continue
        score = (2 if node.get("type") in {"TaskGroup", "Retry"} else 1, node.get("finishedAt") or "")
        if name not in matched or score > matched[name][:2]:
            matched[name] = (*score, node)
    return [
        TaskStatus(
            name=name,
            executionStatus=phase(node.get("phase")),
            startTime=time_model(node.get("startedAt")),
            endTime=time_model(node.get("finishedAt")),
        )
        for name, (_, _, node) in sorted(matched.items())
    ]


def run_keys(runs: list[dict[str, Any]], existing: list[PipelineStatus]) -> dict[str, int]:
    """Reuse the stored key for a UID; resolve Kubernetes' second-resolution collisions."""
    by_id = {row.executionId: row.timestamp.root for row in existing if row.executionId}
    taken = {row.timestamp.root for row in existing}
    for run in reversed(runs):
        meta = run["metadata"]
        uid = meta["uid"]
        if uid in by_id:
            continue
        first = timestamp(meta["creationTimestamp"])
        if first is None:
            continue
        key = next((candidate for candidate in range(first, first + 1000) if candidate not in taken), None)
        if key is not None:
            taken.add(key)
            by_id[uid] = key
    return by_id
