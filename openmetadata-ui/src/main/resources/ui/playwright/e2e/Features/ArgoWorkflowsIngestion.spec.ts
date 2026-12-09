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
import { APIRequestContext, Page } from '@playwright/test';
import { PLAYWRIGHT_INGESTION_TAG_OBJ } from '../../constant/config';
import { expect, test } from '../../support/fixtures/base';
import { deleteFixtureEntity } from '../../utils/apiResponse';
import { createNewPage, uuid } from '../../utils/common';

const servicePath = '/api/v1/services/pipelineServices';
const argoHost = 'https://argo.example.test';
const serviceAccount = { type: 'KubernetesServiceAccount' };
const bearerToken = {
  type: 'BearerToken',
  apiToken: 'playwright-placeholder-not-a-credential',
};

test.use({ storageState: 'playwright/.auth/admin.json' });

test.beforeEach(async ({ page }) => {
  await page.addInitScript(() =>
    sessionStorage.setItem('omAppMode', JSON.stringify({ mode: 'ai' }))
  );
});

const removeService = (apiContext: APIRequestContext, name: string) =>
  deleteFixtureEntity(
    apiContext,
    `${servicePath}/name/${encodeURIComponent(
      name
    )}?recursive=true&hardDelete=true`
  );

const openServiceWizard = async (page: Page, name: string) => {
  await page.goto('/connections/add-service/pipelineServices', {
    waitUntil: 'domcontentloaded',
  });
  await page.getByTestId('ArgoWorkflows').click();
  await page.getByTestId('service-name').fill(name);
  await page.locator('[id="root/hostPort"]').fill(argoHost);
};

const submitService = async (page: Page) => {
  const next = page.getByTestId('next-button');
  await next.click();
  await expect(next).toHaveText('Create & Deploy');

  const [created] = await Promise.all([
    page.waitForResponse(
      (response) =>
        response.request().method() === 'POST' &&
        new URL(response.url()).pathname === servicePath
    ),
    next.click(),
  ]);
  expect(created.status()).toBe(201);

  return created;
};

const getServiceConfig = async (
  apiContext: APIRequestContext,
  name: string
) => {
  const response = await apiContext.get(
    `${servicePath}/name/${encodeURIComponent(name)}`
  );
  expect(response.status()).toBe(200);

  return (await response.json()).connection.config;
};

test.describe('Argo Workflows ingestion', PLAYWRIGHT_INGESTION_TAG_OBJ, () => {
  test('keeps bearer auth and selected namespaces as defaults and only stores the active auth branch', async ({
    browser,
    page,
  }) => {
    const name = `pw-argo-service-${uuid()}`;
    const { apiContext, afterAction } = await createNewPage(browser);

    try {
      await openServiceWizard(page, name);

      const bearer = page.getByTestId('auth-method-0');
      const native = page.getByTestId('auth-method-1');
      const token = page.locator('[data-field-name="apiToken"] input');
      const namespaces = page.locator('[id="root/namespaces"]');
      const allNamespaces = page.locator('[id="root/allNamespaces"]');

      await expect(bearer).toHaveText('Bearer Token');
      await expect(native).toHaveText('Kubernetes Service Account');
      await expect(token).toHaveAttribute('type', 'password');
      await expect(allNamespaces).not.toBeChecked();
      await expect(namespaces).toBeVisible();

      // Named scope and all namespaces are separate explicit choices.
      await namespaces.fill('finance');
      await namespaces.press('Enter');
      await expect(
        page.getByRole('button', { name: 'Remove finance' })
      ).toBeVisible();
      await page.getByText('All namespaces', { exact: true }).click();
      await expect(allNamespaces).toBeChecked();
      await expect(namespaces).toBeHidden();

      // Inactive auth fields must not survive switching auth methods.
      await token.fill(bearerToken.apiToken);
      await native.click();
      await expect(token).toHaveCount(0);

      const created = await submitService(page);
      const submitted = created.request().postDataJSON().connection.config;
      expect(submitted.authType).toEqual(serviceAccount);
      expect(submitted.allNamespaces).toBe(true);
      expect(JSON.stringify(submitted)).not.toContain(bearerToken.apiToken);

      const saved = await getServiceConfig(apiContext, name);
      expect(saved.authType).toEqual(serviceAccount);
      expect(saved.allNamespaces).toBe(true);
    } finally {
      try {
        await removeService(apiContext, name);
      } finally {
        await afterAction();
      }
    }
  });

  test('saves the bearer-token path with its selected namespace', async ({
    browser,
    page,
  }) => {
    const name = `pw-argo-bearer-${uuid()}`;
    const { apiContext, afterAction } = await createNewPage(browser);

    try {
      await openServiceWizard(page, name);
      await page
        .locator('[data-field-name="apiToken"] input')
        .fill(bearerToken.apiToken);
      const namespaces = page.locator('[id="root/namespaces"]');
      await namespaces.fill('finance');
      await namespaces.press('Enter');
      await expect(
        page.getByRole('button', { name: 'Remove finance' })
      ).toBeVisible();

      // Exercise the real metadata service create endpoint; never contact Argo.
      const created = await submitService(page);
      const submitted = created.request().postDataJSON().connection.config;
      expect(submitted.authType).toEqual(bearerToken);
      expect(submitted.namespaces).toEqual(['finance']);
      expect(submitted.allNamespaces).not.toBe(true);

      const saved = await getServiceConfig(apiContext, name);
      expect(saved.authType.type).toBe('BearerToken');
      expect(saved.namespaces).toEqual(['finance']);
      expect(saved.allNamespaces).not.toBe(true);

      await page.goto(
        `/service/pipelineServices/${name}/add-ingestion/metadata`,
        { waitUntil: 'domcontentloaded' }
      );
      await expect(page.getByTestId('ingestion-display-name')).toBeVisible();
      await expect(page.getByTestId('runner-profile')).toHaveCount(0);
    } finally {
      try {
        await removeService(apiContext, name);
      } finally {
        await afterAction();
      }
    }
  });
});
