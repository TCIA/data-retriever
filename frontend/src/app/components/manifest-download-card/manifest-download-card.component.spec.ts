import { ChangeDetectorRef } from '@angular/core';
import { ManifestDownloadCardComponent } from './manifest-download-card.component';
import { RunState } from '../../models/run-state.model';

describe('ManifestDownloadCardComponent', () => {
  function createComponent(): ManifestDownloadCardComponent {
    return new ManifestDownloadCardComponent({ markForCheck: () => undefined } as ChangeDetectorRef);
  }

  function createRunState(overrides?: Partial<RunState>): RunState {
    const base: RunState = {
      runId: 1n,
      inputFilePath: '/tmp/input.tcia',
      outputDirPath: '/tmp/output',
      status: 'done',
      overview: {
        total: 2,
        queued: 0,
        active: 0,
        completed: 2,
        failed: 0,
        cancelled: 0,
        progressPercent: 100,
      },
      series: [],
      logs: [],
      isPaused: false,
      collapsed: false,
      hasAutoExpanded: false,
      startedAt: new Date(0).toISOString(),
      completedAt: new Date(1000).toISOString(),
      runOptions: {
        maxConnections: 2,
        maxRetries: 3,
        simultaneousDownloads: 2,
        skipExisting: false,
        downloadInParallel: true,
        authFilePath: '',
        directoryMode: 'descriptive',
        verbose: false,
      },
    };

    return {
      ...base,
      ...overrides,
      overview: {
        ...base.overview,
        ...(overrides?.overview ?? {}),
      },
      runOptions: {
        ...base.runOptions,
        ...(overrides?.runOptions ?? {}),
      },
    };
  }

  it('shows IDC preparation progress before any download is active', () => {
    const component = createComponent();
    component.run = createRunState({
      status: 'initializing',
      idcPreparation: 'Downloading IDC current index · 4.0 / 74.1 MB',
    });

    expect(component.statusLabel).toBe('Preparing metadata');
    expect(component.showTransferSpinner).toBeTrue();
    expect(component.transferStatusText).toBe('Downloading IDC current index · 4.0 / 74.1 MB');

    component.run.idcPreparation = 'Matching IDC current index · 8192 / 1044191 rows';
    expect(component.transferStatusText).toContain('8192');
    component.run.isPaused = true;
    expect(component.showTransferSpinner).toBeFalse();
    expect(component.transferStatusText).toBe('');
  });

  it('shows Open Folder when all series are completed', () => {
    const component = createComponent();
    component.run = createRunState();

    expect(component.canOpenOutputDirectory).toBeTrue();
  });

  it('hides Open Folder when any series failed', () => {
    const component = createComponent();
    component.run = createRunState({
      overview: {
        total: 2,
        queued: 0,
        active: 0,
        completed: 1,
        failed: 1,
        cancelled: 0,
        progressPercent: 100,
      },
    });

    expect(component.canOpenOutputDirectory).toBeFalse();
  });

  it('hides Open Folder when any series were cancelled', () => {
    const component = createComponent();
    component.run = createRunState({
      overview: {
        total: 2,
        queued: 0,
        active: 0,
        completed: 2,
        failed: 0,
        cancelled: 1,
        progressPercent: 100,
      },
    });

    expect(component.canOpenOutputDirectory).toBeFalse();
  });

  it('hides Open Folder when output path is empty', () => {
    const component = createComponent();
    component.run = createRunState({ outputDirPath: '' });

    expect(component.canOpenOutputDirectory).toBeFalse();
  });

  it('shows downloaded fraction as completed over total', () => {
    const component = createComponent();
    component.run = createRunState({
      overview: {
        total: 5,
        queued: 0,
        active: 0,
        completed: 3,
        failed: 0,
        cancelled: 0,
        progressPercent: 60,
      },
    });

    expect(component.completedSeriesFraction).toBe('3 / 5 completed');
  });

  it('shows Paused label when run is paused even if status is done', () => {
    const component = createComponent();
    component.run = createRunState({
      status: 'done',
      isPaused: true,
    });

    expect(component.statusLabel).toBe('Paused');
  });

  it('keeps Error label precedence over paused state', () => {
    const component = createComponent();
    component.run = createRunState({
      status: 'error',
      isPaused: true,
    });

    expect(component.statusLabel).toBe('Error');
  });

  it('does not show completion marker while paused', () => {
    const component = createComponent();
    component.run = createRunState({
      status: 'done',
      isPaused: true,
      overview: {
        total: 2,
        queued: 0,
        active: 0,
        completed: 2,
        failed: 0,
        cancelled: 0,
        progressPercent: 100,
      },
    });

    expect(component.isCompleted).toBeFalse();
  });

  it('does not show completion marker when status is done but active series remain', () => {
    const component = createComponent();
    component.run = createRunState({
      status: 'done',
      isPaused: false,
      overview: {
        total: 43,
        queued: 0,
        active: 1,
        completed: 42,
        failed: 0,
        cancelled: 0,
        progressPercent: 98,
      },
    });

    expect(component.isCompleted).toBeFalse();
  });

  it('shows Downloading label when active series remain even if status is done', () => {
    const component = createComponent();
    component.run = createRunState({
      status: 'done',
      isPaused: false,
      overview: {
        total: 43,
        queued: 0,
        active: 1,
        completed: 42,
        failed: 0,
        cancelled: 0,
        progressPercent: 98,
      },
    });

    expect(component.statusLabel).toBe('Downloading');
  });

  it('shows Finalizing only while the backend is writing dataset references', () => {
    const component = createComponent();
    component.run = createRunState({
      status: 'running',
      isPaused: false,
      overview: {
        total: 2,
        queued: 0,
        active: 0,
        completed: 2,
        failed: 0,
        cancelled: 0,
        progressPercent: 99,
      },
    });

    expect(component.isFinalizing).toBeFalse();
    expect(component.statusLabel).toBe('Finishing download');

    component.run = { ...component.run, referencesFinalizing: true };
    expect(component.isFinalizing).toBeTrue();
    expect(component.isFullyDone).toBeFalse();
    expect(component.statusLabel).toBe('Finalizing');
    expect(component.showTransferSpinner).toBeTrue();
  });

  it('shows Completed and stops the spinner once the run actually signals done', () => {
    const component = createComponent();
    component.run = createRunState({
      status: 'done',
      isPaused: false,
      overview: {
        total: 2,
        queued: 0,
        active: 0,
        completed: 2,
        failed: 0,
        cancelled: 0,
        progressPercent: 100,
      },
    });

    expect(component.isFinalizing).toBeFalse();
    expect(component.isFullyDone).toBeTrue();
    expect(component.statusLabel).toBe('Completed');
    expect(component.showTransferSpinner).toBeFalse();
  });

  it('shows copy feedback text after a successful copy state', () => {
    const component = createComponent();

    expect(component.copyLogButtonTitle).toBe('Copy error message to share with support');

    (component as any).copyFeedback = 'copied';

    expect(component.copyLogButtonTitle).toBe('Copied to clipboard');
  });
});
