import { NgZone } from '@angular/core';
import { fakeAsync, tick } from '@angular/core/testing';
import { DownloadStatusService } from './download-status.service';
import { RunOptions, RunState } from '../models/run-state.model';

describe('DownloadStatusService pause/resume races', () => {
  let service: DownloadStatusService;
  let latestRuns: RunState[] = [];
  let unsubscribeRuns: { unsubscribe: () => void };
  let listeners: Record<string, Array<(...payload: unknown[]) => void>>;
  let originalRuntime: unknown;

  const defaultOptions: RunOptions = {
    maxConnections: 2,
    maxRetries: 3,
    simultaneousDownloads: 2,
    skipExisting: false,
    downloadInParallel: true,
    authFilePath: '',
    directoryMode: 'descriptive',
    verbose: false,
  };

  function emit(eventName: string, ...payload: unknown[]): void {
    const callbacks = listeners[eventName] ?? [];
    expect(callbacks.length).withContext(`No listeners registered for ${eventName}`).toBeGreaterThan(0);
    for (const callback of callbacks) {
      callback(...payload);
    }
  }

  function getRun(runId: bigint): RunState {
    const run = latestRuns.find(item => item.runId === runId);
    expect(run).withContext(`Missing run ${runId.toString()}`).toBeDefined();
    return run as RunState;
  }

  beforeEach(() => {
    listeners = {};

    const runtimeWindow = window as Window & { runtime?: any };
    originalRuntime = runtimeWindow.runtime;
    runtimeWindow.runtime = {
      EventsOnMultiple: (eventName: string, callback: (...data: any[]) => void) => {
        if (!listeners[eventName]) {
          listeners[eventName] = [];
        }
        listeners[eventName].push((...payload: unknown[]) => callback(...payload));
        return () => {};
      },
      EventsOff: () => {},
    };

    service = new DownloadStatusService(new NgZone({ enableLongStackTrace: false }));
    unsubscribeRuns = service.runs$.subscribe(runs => {
      latestRuns = runs;
    });
  });

  afterEach(() => {
    unsubscribeRuns?.unsubscribe();
    service.ngOnDestroy();
    const runtimeWindow = window as Window & { runtime?: any };
    runtimeWindow.runtime = originalRuntime;
  });

  it('keeps preparation and queued updates scoped to their manifests', fakeAsync(() => {
    service.beginRun(1n, '/tmp/first.s5cmd', '/tmp/output', defaultOptions);
    service.beginRun(2n, '/tmp/second.s5cmd', '/tmp/output', defaultOptions);
    emit('idc-preparation', '1', 'Checking IDC current index…');
    expect(getRun(1n).idcPreparation).toBe('Checking IDC current index…');
    expect(getRun(2n).idcPreparation).toBeUndefined();
    emit('idc-preparation', '1', '');
    expect(getRun(1n).idcPreparation).toBeUndefined();

    for (let i = 0; i < 1000; i++) {
      emit('download-series-event', { runId: '1', seriesUID: `1.${i}`, status: 'queued' });
    }
    emit('download-series-event', { runId: '2', seriesUID: '2.1', status: 'queued' });
    expect(getRun(1n).series.length).toBe(0);
    tick(100);
    expect(getRun(1n).series.length).toBe(1000);
    expect(getRun(2n).series.length).toBe(1);
    expect(getRun(2n).status).toBe('running');
  }));

  it('does not mark a paused run as done on cli-finished', () => {
    service.beginRun(1n, '/tmp/input.tcia', '/tmp/output', defaultOptions);

    emit('manifest-paused', '/tmp/input.tcia');
    emit('cli-finished', { runId: '1', summary: '' });

    const run = getRun(1n);
    expect(run.isPaused).toBeTrue();
    expect(run.status).not.toBe('done');
  });

  it('tracks the reference export phase on the run reported by the backend', () => {
    service.beginRun(1n, '/tmp/input-1.tcia', '/tmp/output', defaultOptions);
    service.beginRun(2n, '/tmp/input-2.tcia', '/tmp/output', defaultOptions);

    emit('references-finalizing', '2', true);
    expect(getRun(1n).referencesFinalizing).toBeUndefined();
    expect(getRun(2n).referencesFinalizing).toBeTrue();

    emit('references-finalizing', '2', false);
    expect(getRun(2n).referencesFinalizing).toBeFalse();
  });

  it('resets stale done state and terminal series when resumed', () => {
    service.beginRun(1n, '/tmp/input.tcia', '/tmp/output', defaultOptions);

    emit('manifest-series-metadata', {
      runId: '1',
      series: [{ seriesUID: 'series-1', bytesTotal: 100 }],
    });
    emit('download-series-event', {
      runId: '1',
      seriesUID: 'series-1',
      status: 'succeeded',
      progress: 100,
      timestamp: new Date().toISOString(),
    });

    // Simulate race where completion lands before paused flag.
    emit('cli-finished', { runId: '1', summary: '' });
    emit('manifest-paused', '/tmp/input.tcia');
    emit('manifest-resumed', '/tmp/input.tcia');

    const run = getRun(1n);
    expect(run.isPaused).toBeFalse();
    expect(run.status).toBe('running');
    expect(run.completedAt).toBeUndefined();
    expect(run.series.length).toBe(1);
    expect(run.series[0].status).toBe('queued');
    expect(run.series[0].progress).toBe(0);
  });

  it('does not mark an active run as done when cli-finished summary is empty', () => {
    service.beginRun(2n, '/tmp/input-2.tcia', '/tmp/output', defaultOptions);

    emit('manifest-series-metadata', {
      runId: '2',
      series: [{ seriesUID: 'series-2', bytesTotal: 100 }],
    });
    emit('download-series-event', {
      runId: '2',
      seriesUID: 'series-2',
      status: 'downloading',
      progress: 50,
      timestamp: new Date().toISOString(),
    });

    emit('cli-finished', { runId: '2', summary: '' });

    const run = getRun(2n);
    expect(run.status).toBe('running');
    expect(run.completedAt).toBeUndefined();
  });

  it('marks a run cancelled when the backend reports a cancellation during preparation', () => {
    service.beginRun(4n, '/tmp/input-4.tcia', '/tmp/output', defaultOptions);
    emit('idc-preparation', '4', 'Resolved IDC metadata · 400 / 6003 selectors checked');
    emit('idc-preparation', '4', '');

    emit('cli-finished', { runId: '4', summary: '', cancelled: true });

    const run = getRun(4n);
    expect(run.status).toBe('cancelled');
    expect(run.completedAt).toBeDefined();
    expect(run.logs.some(line => line.includes('Download was cancelled'))).toBeTrue();
  });

  it('does not log the cancellation twice when the user cancelled the run', () => {
    service.beginRun(5n, '/tmp/input-5.tcia', '/tmp/output', defaultOptions);
    service.cancelRun(5n);

    emit('cli-finished', { runId: '5', summary: '', cancelled: true });

    const run = getRun(5n);
    expect(run.status).toBe('cancelled');
    expect(run.logs.filter(line => line.toLowerCase().includes('cancel')).length).toBe(1);
  });

  it('only cancels the run named in the cancellation', () => {
    service.beginRun(6n, '/tmp/input-6.tcia', '/tmp/output', defaultOptions);
    service.beginRun(7n, '/tmp/input-7.tcia', '/tmp/output', defaultOptions);

    emit('cli-finished', { runId: '6', summary: '', cancelled: true });

    expect(getRun(6n).status).toBe('cancelled');
    expect(getRun(7n).status).toBe('initializing');
  });

  it('keeps a finished run done if a late cancellation arrives', () => {
    service.beginRun(8n, '/tmp/input-8.tcia', '/tmp/output', defaultOptions);
    emit('cli-finished', { runId: '8', summary: 'Download Summary: total 1, completed 1' });

    emit('cli-finished', { runId: '8', summary: '', cancelled: true });

    expect(getRun(8n).status).toBe('done');
  });

  it('marks run as done when cli-finished summary is non-empty', () => {
    service.beginRun(3n, '/tmp/input-3.tcia', '/tmp/output', defaultOptions);

    emit('cli-finished', { runId: '3', summary: 'Download Summary: total 1, downloaded 1' });

    const run = getRun(3n);
    expect(run.status).toBe('done');
    expect(run.completedAt).toBeDefined();
  });
});
