/*
 *  Copyright 2026 Collate
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *  http://www.apache.org/licenses/LICENSE-2.0
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.openmetadata.service.jdbi3;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.openmetadata.schema.api.services.CreatePipelineService.PipelineServiceType;
import org.openmetadata.schema.entity.services.PipelineService;
import org.openmetadata.schema.entity.services.ingestionPipelines.IngestionPipeline;
import org.openmetadata.schema.entity.services.ingestionPipelines.PipelineType;
import org.openmetadata.schema.services.connections.pipeline.ArgoWorkflowsConnection;
import org.openmetadata.schema.services.connections.pipeline.argoworkflows.ArgoBearerTokenAuth;
import org.openmetadata.schema.services.connections.pipeline.argoworkflows.ArgoKubernetesServiceAccountAuth;
import org.openmetadata.schema.type.PipelineConnection;
import org.openmetadata.service.exception.BadRequestException;

class ArgoRunnerProfileServiceTest {
  @Test
  void profileRequiresNativeArgoMetadataIngestion() {
    var pipeline =
        new IngestionPipeline().withPipelineType(PipelineType.METADATA).withRunnerProfile("sales");
    var connection =
        new ArgoWorkflowsConnection().withAuthType(new ArgoKubernetesServiceAccountAuth());
    var service =
        new PipelineService()
            .withServiceType(PipelineServiceType.ArgoWorkflows)
            .withConnection(new PipelineConnection().withConfig(connection));

    assertDoesNotThrow(
        () -> IngestionPipelineRepository.validateRunnerProfileService(pipeline, service));

    connection.setAuthType(new ArgoBearerTokenAuth());
    assertThrows(
        BadRequestException.class,
        () -> IngestionPipelineRepository.validateRunnerProfileService(pipeline, service));

    pipeline.setRunnerProfile(null);
    assertDoesNotThrow(
        () -> IngestionPipelineRepository.validateRunnerProfileService(pipeline, service));
  }

  @Test
  void profileChecksTheAuthenticationOfAPersistedServiceConnection() {
    var pipeline =
        new IngestionPipeline().withPipelineType(PipelineType.METADATA).withRunnerProfile("sales");
    var connection =
        new PipelineConnection()
            .withConfig(Map.of("authType", Map.of("type", "KubernetesServiceAccount")));
    var service =
        new PipelineService()
            .withServiceType(PipelineServiceType.ArgoWorkflows)
            .withConnection(connection);

    assertDoesNotThrow(
        () -> IngestionPipelineRepository.validateRunnerProfileService(pipeline, service));

    connection.setConfig(Map.of("authType", Map.of("type", "BearerToken")));
    assertThrows(
        BadRequestException.class,
        () -> IngestionPipelineRepository.validateRunnerProfileService(pipeline, service));
  }
}
