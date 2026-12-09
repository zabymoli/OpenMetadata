package org.openmetadata.it.tests;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.openmetadata.it.util.SdkClients;
import org.openmetadata.it.util.TestNamespace;
import org.openmetadata.it.util.TestNamespaceExtension;
import org.openmetadata.schema.api.services.CreatePipelineService;
import org.openmetadata.schema.api.services.CreatePipelineService.PipelineServiceType;
import org.openmetadata.schema.api.services.ingestionPipelines.CreateIngestionPipeline;
import org.openmetadata.schema.entity.services.PipelineService;
import org.openmetadata.schema.entity.services.ingestionPipelines.AirflowConfig;
import org.openmetadata.schema.entity.services.ingestionPipelines.IngestionPipeline;
import org.openmetadata.schema.entity.services.ingestionPipelines.PipelineType;
import org.openmetadata.schema.metadataIngestion.PipelineServiceMetadataPipeline;
import org.openmetadata.schema.metadataIngestion.SourceConfig;
import org.openmetadata.schema.services.connections.pipeline.ArgoWorkflowsConnection;
import org.openmetadata.schema.services.connections.pipeline.argoworkflows.ArgoKubernetesServiceAccountAuth;
import org.openmetadata.schema.type.PipelineConnection;
import org.openmetadata.schema.utils.JsonUtils;
import org.openmetadata.sdk.client.OpenMetadataClient;
import org.openmetadata.sdk.exceptions.ForbiddenException;
import org.openmetadata.sdk.exceptions.InvalidRequestException;
import org.openmetadata.sdk.exceptions.OpenMetadataException;
import org.openmetadata.sdk.network.HttpMethod;
import org.openmetadata.service.Entity;

/** Exercises runner profile discovery and validation through the canonical ingestion API. */
@Execution(ExecutionMode.CONCURRENT)
@ExtendWith(TestNamespaceExtension.class)
class ArgoRunnerProfileResourceIT {

  private static final String INGESTION_PATH = "/v1/services/ingestionPipelines";
  private static final String RUNNER_PROFILES_PATH = INGESTION_PATH + "/runnerProfiles";
  private static final String UNCONFIGURED_PROFILE = "unconfigured-argo-test";
  private static final Date START_DATE = Date.from(Instant.parse("2022-06-10T15:06:47Z"));

  @Test
  void adminSeesNoProfilesFromTheDefaultNonKubernetesRunner() {
    JsonNode profiles = listProfiles(SdkClients.adminClient());
    assertTrue(profiles.isArray());
    assertTrue(profiles.isEmpty());
  }

  @Test
  void nonAdminCannotListRunnerProfiles() {
    assertThrows(ForbiddenException.class, () -> listProfiles(SdkClients.testUserClient()));
  }

  @Test
  void unknownProfileIsRejectedWithoutCreatingAnIngestion(TestNamespace ns) {
    OpenMetadataClient admin = SdkClients.adminClient();
    CreateIngestionPipeline request =
        buildRequest(admin, ns, "create").withRunnerProfile(UNCONFIGURED_PROFILE);

    InvalidRequestException error =
        assertThrows(
            InvalidRequestException.class, () -> admin.ingestionPipelines().create(request));
    assertTrue(error.getMessage().contains("runner profile is not configured"));

    String fqn = request.getService().getFullyQualifiedName() + "." + request.getName();
    OpenMetadataException absent =
        assertThrows(OpenMetadataException.class, () -> admin.ingestionPipelines().getByName(fqn));
    assertEquals(404, absent.getStatusCode());
  }

  @ParameterizedTest(name = "PATCH by name: {0}")
  @ValueSource(booleans = {false, true})
  void unknownProfilePatchLeavesTheDefaultRunnerUnchanged(boolean byName, TestNamespace ns) {
    OpenMetadataClient admin = SdkClients.adminClient();
    IngestionPipeline pipeline =
        admin.ingestionPipelines().create(buildRequest(admin, ns, byName ? "fqn" : "id"));
    assertNull(pipeline.getRunnerProfile());

    String target =
        byName ? "name/" + pipeline.getFullyQualifiedName() : pipeline.getId().toString();
    var patch =
        List.of(Map.of("op", "add", "path", "/runnerProfile", "value", UNCONFIGURED_PROFILE));

    InvalidRequestException error =
        assertThrows(
            InvalidRequestException.class,
            () ->
                admin
                    .getHttpClient()
                    .execute(
                        HttpMethod.PATCH,
                        INGESTION_PATH + "/" + target,
                        JsonUtils.valueToTree(patch),
                        IngestionPipeline.class));
    assertTrue(error.getMessage().contains("runner profile is not configured"));
    assertNull(admin.ingestionPipelines().get(pipeline.getId().toString()).getRunnerProfile());
  }

  private static JsonNode listProfiles(OpenMetadataClient client) {
    return client
        .getHttpClient()
        .execute(HttpMethod.GET, RUNNER_PROFILES_PATH, null, JsonNode.class);
  }

  private static CreateIngestionPipeline buildRequest(
      OpenMetadataClient admin, TestNamespace ns, String variant) {
    PipelineService argo =
        ns.trackRoot(
            Entity.PIPELINE_SERVICE,
            admin
                .pipelineServices()
                .create(
                    new CreatePipelineService()
                        .withName(ns.prefix("argoRunnerService-" + variant))
                        .withServiceType(PipelineServiceType.ArgoWorkflows)
                        .withConnection(
                            new PipelineConnection()
                                .withConfig(
                                    new ArgoWorkflowsConnection()
                                        .withHostPort("https://argo.example.test")
                                        .withNamespaces(List.of("finance"))
                                        .withAuthType(new ArgoKubernetesServiceAccountAuth())))));

    return new CreateIngestionPipeline()
        .withName(ns.prefix("argoRunnerIngestion-" + variant))
        .withService(argo.getEntityReference())
        .withPipelineType(PipelineType.METADATA)
        .withSourceConfig(new SourceConfig().withConfig(new PipelineServiceMetadataPipeline()))
        .withAirflowConfig(new AirflowConfig().withStartDate(START_DATE));
  }
}
