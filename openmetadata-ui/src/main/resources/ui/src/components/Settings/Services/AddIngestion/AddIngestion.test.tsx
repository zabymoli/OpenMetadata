/*
 *  Copyright 2022 Collate.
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

import {
  findByTestId,
  findByText,
  fireEvent,
  render,
  screen,
  within,
} from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { OperationPermission } from '../../../../context/PermissionProvider/PermissionProvider.interface';
import { FormSubmitType } from '../../../../enums/form.enum';
import { ServiceCategory } from '../../../../enums/service.enum';
import { PipelineServiceType } from '../../../../generated/entity/data/pipeline';
import { Operation } from '../../../../generated/entity/policies/policy';
import { PipelineType } from '../../../../generated/entity/services/ingestionPipelines/ingestionPipeline';
import { useApplicationStore } from '../../../../hooks/useApplicationStore';
import { useEntityPermissions } from '../../../../hooks/useEntityPermissions/useEntityPermissions';
import { getIngestionRunnerProfiles } from '../../../../rest/ingestionPipelineAPI';
import { getDerivedPermissionFlags } from '../../../../utils/PermissionDerivation';
import { DEFAULT_ENTITY_PERMISSION } from '../../../../utils/PermissionsUtils';
import AddIngestion from './AddIngestion.component';
import { AddIngestionProps } from './IngestionWorkflow.interface';

const mockAddIngestionProps: AddIngestionProps = {
  activeIngestionStep: 1,
  setActiveIngestionStep: jest.fn(),
  serviceData: {
    name: 'serviceName',
    owners: [{ id: 'service-owner-id', type: 'user' }],
    connection: {
      config: {
        database: 'testDb',
        ingestAllDatabases: false,
      },
    },
  },
  handleCancelClick: jest.fn(),
  serviceCategory: ServiceCategory.DASHBOARD_SERVICES,
  onAddIngestionSave: jest.fn(),
  handleViewServiceClick: jest.fn(),
  pipelineType: PipelineType.Metadata,
  heading: 'add ingestion',
  status: FormSubmitType.ADD,
  onFocus: jest.fn(),
};

jest.mock('../../../../hooks/useFqn', () => ({
  useFqn: jest.fn().mockReturnValue({ ingestionFQN: 'test' }),
}));

jest.mock('@rjsf/core', () => ({
  Form: jest.fn().mockImplementation(() => <div>RJSF_Form.component</div>),
}));

jest.mock('../Ingestion/IngestionStepper/IngestionStepper.component', () => {
  return jest.fn().mockImplementation(() => <div>IngestionStepper</div>);
});

jest.mock('./Steps/ScheduleIntervalStep', () => {
  return jest.fn().mockImplementation(({ onDeploy }) => (
    <div>
      ScheduleIntervalStep
      <button
        data-testid="mock-deploy"
        onClick={() => onDeploy?.({ cron: '0 0 * * *', retries: 0 })}>
        deploy
      </button>
    </div>
  ));
});

jest.mock('../Ingestion/IngestionWorkflowForm/IngestionWorkflowForm', () => {
  return jest.fn().mockImplementation(({ onReady, onSubmit }) => (
    <div>
      Ingestion workflow form
      <button data-testid="mock-form-ready" onClick={() => onReady?.()}>
        ready
      </button>
      <button data-testid="mock-form-submit" onClick={() => onSubmit?.({})}>
        submit
      </button>
    </div>
  ));
});

jest.mock('../../../../hooks/useEntityRules', () => ({
  useEntityRules: jest.fn().mockReturnValue({
    entityRules: {
      canAddMultipleUserOwners: true,
      canAddMultipleTeamOwner: true,
    },
  }),
}));

// The real picker fetches users/teams; expose a button that returns a fixed
// selection so the owners wiring can be driven from tests.
jest.mock(
  '../../../common/UserTeamSelectableList/UserTeamSelectableList.component',
  () => ({
    UserTeamSelectableList: jest.fn().mockImplementation(({ onUpdate }) => (
      <button data-testid="mock-pick-owner" onClick={() => onUpdate([])}>
        pick
      </button>
    )),
  })
);

jest.mock('../../../../hooks/useApplicationStore', () => ({
  useApplicationStore: jest.fn().mockReturnValue({
    currentUser: { id: 'current-user-id', name: 'admin' },
    theme: { primaryColor: '#0950c5' },
  }),
}));

// Mock the hook but run the real derivation, so the flags the component reads
// come from the same policy the app uses.
jest.mock(
  '../../../../hooks/useEntityPermissions/useEntityPermissions',
  () => ({
    useEntityPermissions: jest.fn(),
  })
);

jest.mock('../../../../rest/ingestionPipelineAPI', () => ({
  getIngestionRunnerProfiles: jest.fn().mockResolvedValue(['finance', 'sales']),
}));

const mockUseEntityPermissions = useEntityPermissions as jest.Mock;
const mockUseApplicationStore = jest.mocked(useApplicationStore);
const argoIngestionProps: AddIngestionProps = {
  ...mockAddIngestionProps,
  serviceCategory: ServiceCategory.PIPELINE_SERVICES,
  serviceData: {
    ...mockAddIngestionProps.serviceData,
    serviceType: PipelineServiceType.ArgoWorkflows,
    connection: {
      config: { authType: { type: 'KubernetesServiceAccount' } },
    },
  },
};

const setPermissions = (overrides: Partial<OperationPermission>) => {
  const permissions = {
    ...DEFAULT_ENTITY_PERMISSION,
    ...overrides,
  } as OperationPermission;

  mockUseEntityPermissions.mockReturnValue({
    permissions,
    isLoading: false,
    error: null,
    refresh: jest.fn(),
    ...getDerivedPermissionFlags(permissions, false),
  });
};

describe('Test AddIngestion component', () => {
  beforeEach(() => {
    setPermissions({ [Operation.EditOwners]: true });
  });

  it('AddIngestion component should render', async () => {
    const { container } = render(<AddIngestion {...mockAddIngestionProps} />);

    const addIngestionContainer = await findByTestId(
      container,
      'add-ingestion-container'
    );
    const configureIngestion = await findByText(
      container,
      'Ingestion workflow form'
    );

    expect(addIngestionContainer).toBeInTheDocument();
    expect(configureIngestion).toBeInTheDocument();
  });

  it('does not request runner profiles for a non-admin', () => {
    jest.mocked(getIngestionRunnerProfiles).mockClear();
    render(<AddIngestion {...argoIngestionProps} />);

    expect(screen.queryByTestId('runner-profile')).not.toBeInTheDocument();
    expect(getIngestionRunnerProfiles).not.toHaveBeenCalled();
  });

  it('persists the selected runner for Argo metadata ingestion', async () => {
    const store = mockUseApplicationStore();
    if (!store.currentUser) {
      throw new Error('Expected the mocked current user');
    }
    mockUseApplicationStore.mockReturnValue({
      ...store,
      currentUser: { ...store.currentUser, isAdmin: true },
    });
    try {
      const user = userEvent.setup({ advanceTimers: jest.advanceTimersByTime });
      const onAddIngestionSave = jest.fn().mockResolvedValue(undefined);
      const props = { ...argoIngestionProps, onAddIngestionSave };
      const { rerender } = render(<AddIngestion {...props} />);
      const select = await screen.findByTestId('runner-profile');
      await user.click(within(select).queryByRole('button') ?? select);
      await user.click(await screen.findByRole('option', { name: 'Finance' }));

      rerender(<AddIngestion {...props} activeIngestionStep={2} />);
      await user.click(screen.getByTestId('mock-deploy'));

      expect(onAddIngestionSave).toHaveBeenCalledWith(
        expect.objectContaining({ runnerProfile: 'finance' })
      );
    } finally {
      mockUseApplicationStore.mockReturnValue(store);
    }
  });

  it('lets an admin clear a saved profile after the Argo connection switches to bearer auth', async () => {
    const store = mockUseApplicationStore();
    if (!store.currentUser) {
      throw new Error('Expected the mocked current user');
    }
    mockUseApplicationStore.mockReturnValue({
      ...store,
      currentUser: { ...store.currentUser, isAdmin: true },
    });
    try {
      const user = userEvent.setup({ advanceTimers: jest.advanceTimersByTime });
      const onUpdateIngestion = jest.fn().mockResolvedValue(undefined);
      const props: AddIngestionProps = {
        ...argoIngestionProps,
        serviceData: {
          ...argoIngestionProps.serviceData,
          connection: { config: { authType: { type: 'BearerToken' } } },
        },
        data: {
          id: 'existing',
          name: 'argo-ingestion',
          runnerProfile: 'sales',
          airflowConfig: {},
          sourceConfig: { config: {} },
        } as AddIngestionProps['data'],
        status: FormSubmitType.EDIT,
        onUpdateIngestion,
      };
      const { rerender } = render(<AddIngestion {...props} />);
      const select = await screen.findByTestId('runner-profile');
      await user.click(within(select).queryByRole('button') ?? select);
      await user.click(
        await screen.findByRole('option', { name: 'label.default-runner' })
      );
      rerender(<AddIngestion {...props} activeIngestionStep={2} />);
      await user.click(screen.getByTestId('mock-deploy'));

      expect(onUpdateIngestion).toHaveBeenCalledWith(
        expect.objectContaining({ runnerProfile: undefined }),
        expect.anything(),
        'existing',
        'argo-ingestion'
      );
    } finally {
      mockUseApplicationStore.mockReturnValue(store);
    }
  });

  it('should report the configure step as ready only once the workflow form mounts', async () => {
    const onStepReadyChange = jest.fn();
    render(
      <AddIngestion
        {...mockAddIngestionProps}
        onStepReadyChange={onStepReadyChange}
      />
    );

    expect(onStepReadyChange).toHaveBeenLastCalledWith(false);

    fireEvent.click(await screen.findByTestId('mock-form-ready'));

    expect(onStepReadyChange).toHaveBeenLastCalledWith(true);
  });

  it('should report the schedule step as ready without waiting for the workflow form', () => {
    const onStepReadyChange = jest.fn();
    render(
      <AddIngestion
        {...mockAddIngestionProps}
        activeIngestionStep={2}
        onStepReadyChange={onStepReadyChange}
      />
    );

    expect(onStepReadyChange).toHaveBeenLastCalledWith(true);
  });

  it('should send the service owners in the create payload', async () => {
    const onAddIngestionSave = jest.fn().mockResolvedValue(undefined);
    render(
      <AddIngestion
        {...mockAddIngestionProps}
        activeIngestionStep={2}
        onAddIngestionSave={onAddIngestionSave}
      />
    );

    fireEvent.click(await screen.findByTestId('mock-deploy'));

    expect(onAddIngestionSave).toHaveBeenCalledWith(
      expect.objectContaining({
        owners: [{ id: 'service-owner-id', type: 'user' }],
      })
    );
  });

  it('should fall back to the current user when the service has no owners', async () => {
    const onAddIngestionSave = jest.fn().mockResolvedValue(undefined);
    render(
      <AddIngestion
        {...mockAddIngestionProps}
        activeIngestionStep={2}
        serviceData={{ name: 'serviceName' }}
        onAddIngestionSave={onAddIngestionSave}
      />
    );

    fireEvent.click(await screen.findByTestId('mock-deploy'));

    expect(onAddIngestionSave).toHaveBeenCalledWith(
      expect.objectContaining({
        owners: [{ id: 'current-user-id', type: 'user' }],
      })
    );
  });

  it('should advance to the schedule step while owners are set', async () => {
    const setActiveIngestionStep = jest.fn();
    render(
      <AddIngestion
        {...mockAddIngestionProps}
        setActiveIngestionStep={setActiveIngestionStep}
      />
    );

    fireEvent.click(await screen.findByTestId('mock-form-submit'));

    expect(setActiveIngestionStep).toHaveBeenCalledWith(2);
  });

  it('should block the schedule step and show an error when owners are cleared', async () => {
    const setActiveIngestionStep = jest.fn();
    render(
      <AddIngestion
        {...mockAddIngestionProps}
        setActiveIngestionStep={setActiveIngestionStep}
      />
    );

    fireEvent.click(await screen.findByTestId('mock-pick-owner'));
    fireEvent.click(await screen.findByTestId('mock-form-submit'));

    expect(setActiveIngestionStep).not.toHaveBeenCalledWith(2);
    expect(await screen.findByTestId('owners-error')).toBeInTheDocument();
  });

  it('should prefill the saved owners and send them back on edit', async () => {
    const onUpdateIngestion = jest.fn().mockResolvedValue(undefined);
    const savedOwners = [{ id: 'saved-owner-id', type: 'team' }];
    render(
      <AddIngestion
        {...mockAddIngestionProps}
        activeIngestionStep={2}
        data={
          {
            id: 'pipeline-id',
            name: 'pipeline',
            owners: savedOwners,
            airflowConfig: {},
            sourceConfig: { config: {} },
          } as AddIngestionProps['data']
        }
        status={FormSubmitType.EDIT}
        onUpdateIngestion={onUpdateIngestion}
      />
    );

    fireEvent.click(await screen.findByTestId('mock-deploy'));

    expect(onUpdateIngestion).toHaveBeenCalledWith(
      expect.objectContaining({ owners: savedOwners }),
      expect.anything(),
      'pipeline-id',
      'pipeline'
    );
  });

  // A pipeline created through the API carries no owners. The mandatory gate
  // must not make those impossible to edit and save.
  it('should let an agent with no saved owners still be edited', async () => {
    const setActiveIngestionStep = jest.fn();
    render(
      <AddIngestion
        {...mockAddIngestionProps}
        data={
          {
            id: 'pipeline-id',
            name: 'pipeline',
            airflowConfig: {},
            sourceConfig: { config: {} },
          } as AddIngestionProps['data']
        }
        serviceData={{ name: 'serviceName' }}
        setActiveIngestionStep={setActiveIngestionStep}
        status={FormSubmitType.EDIT}
      />
    );

    fireEvent.click(await screen.findByTestId('mock-form-submit'));

    expect(setActiveIngestionStep).toHaveBeenCalledWith(2);
    expect(screen.queryByTestId('owners-error')).not.toBeInTheDocument();
  });

  it('should withhold the owners selector on edit without EditOwners', async () => {
    setPermissions({ [Operation.EditDescription]: true });
    render(
      <AddIngestion
        {...mockAddIngestionProps}
        data={
          {
            id: 'pipeline-id',
            name: 'pipeline',
            airflowConfig: {},
            sourceConfig: { config: {} },
          } as AddIngestionProps['data']
        }
        status={FormSubmitType.EDIT}
      />
    );

    expect(await screen.findByTestId('ingestion-owners-field')).toBeVisible();
    expect(screen.queryByTestId('mock-pick-owner')).not.toBeInTheDocument();
  });

  // The seeded fallback would otherwise put an `/owners` op in the patch that
  // the server rejects with a 403 for a user who cannot edit owners.
  it('should leave owners out of the edit payload without EditOwners', async () => {
    setPermissions({ [Operation.EditDescription]: true });
    const onUpdateIngestion = jest.fn().mockResolvedValue(undefined);
    render(
      <AddIngestion
        {...mockAddIngestionProps}
        activeIngestionStep={2}
        data={
          {
            id: 'pipeline-id',
            name: 'pipeline',
            airflowConfig: {},
            sourceConfig: { config: {} },
          } as AddIngestionProps['data']
        }
        status={FormSubmitType.EDIT}
        onUpdateIngestion={onUpdateIngestion}
      />
    );

    fireEvent.click(await screen.findByTestId('mock-deploy'));

    expect(onUpdateIngestion).toHaveBeenCalled();
    expect(onUpdateIngestion.mock.calls[0][0]).not.toHaveProperty('owners');
  });

  it('should not require owners for a settings pipeline', async () => {
    const setActiveIngestionStep = jest.fn();
    render(
      <AddIngestion
        {...mockAddIngestionProps}
        pipelineType={PipelineType.DataInsight}
        setActiveIngestionStep={setActiveIngestionStep}
      />
    );

    fireEvent.click(await screen.findByTestId('mock-pick-owner'));
    fireEvent.click(await screen.findByTestId('mock-form-submit'));

    expect(setActiveIngestionStep).toHaveBeenCalledWith(2);
    expect(screen.queryByTestId('owners-error')).not.toBeInTheDocument();
  });
});
