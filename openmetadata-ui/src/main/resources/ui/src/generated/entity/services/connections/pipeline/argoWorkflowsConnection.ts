/*
 *  Copyright 2026 Collate.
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
export interface ArgoWorkflowsConnectionClass {
    /**
     * Ingest workflow metadata across all Kubernetes namespaces. Requires cluster-wide read
     * access.
     */
    allNamespaces?: boolean;
    /**
     * Choose a supplied bearer token or the ingestion pod's Kubernetes Service Account.
     */
    authType: Authentication;
    /**
     * The Argo Server base URL, including any proxy path, without /api/v1.
     */
    hostPort: string;
    /**
     * Kubernetes namespaces to ingest when All namespaces is off.
     */
    namespaces?: string[];
    /**
     * Maximum number of recent live workflow runs to ingest per pipeline.
     */
    numberOfStatus?:             number;
    pipelineFilterPattern?:      FilterPattern;
    sslConfig?:                  Config;
    supportsMetadataExtraction?: boolean;
    type?:                       ArgoWorkflowsType;
    /**
     * System certificates are used by default. Use a custom CA for private certificates.
     */
    verifySSL?: VerifySSL;
}

/**
 * Choose a supplied bearer token or the ingestion pod's Kubernetes Service Account.
 *
 * Use a supplied bearer token accepted by Argo Server.
 *
 * Use the rotating projected token of the ingestion pod. No token is stored in this
 * connection.
 */
export interface Authentication {
    /**
     * Argo Server bearer token for an identity with get and list access to workflows,
     * workflowtemplates and cronworkflows in the configured namespaces.
     */
    apiToken?: string;
    type:      ArgoType;
}

export enum ArgoType {
    BearerToken = "BearerToken",
    KubernetesServiceAccount = "KubernetesServiceAccount",
}

/**
 * Regex to only fetch entities that matches the pattern.
 */
export interface FilterPattern {
    /**
     * List of strings/regex patterns to match and exclude only database entities that match.
     */
    excludes?: string[];
    /**
     * List of strings/regex patterns to match and include only database entities that match.
     */
    includes?: string[];
}

/**
 * Client SSL configuration
 *
 * OpenMetadata Client configured to validate SSL certificates.
 */
export interface Config {
    /**
     * The CA certificate used for SSL validation.
     */
    caCertificate?: string;
    /**
     * The SSL certificate used for client authentication.
     */
    sslCertificate?: string;
    /**
     * The private key associated with the SSL certificate.
     */
    sslKey?: string;
}

/**
 * Service type.
 */
export enum ArgoWorkflowsType {
    ArgoWorkflows = "ArgoWorkflows",
}

/**
 * System certificates are used by default. Use a custom CA for private certificates.
 *
 * Client SSL verification. Make sure to configure the SSLConfig if enabled.
 */
export enum VerifySSL {
    Ignore = "ignore",
    NoSSL = "no-ssl",
    Validate = "validate",
}
