import { NgZone } from '@angular/core';
import { BehaviorSubject } from 'rxjs';
import { AppComponent } from './app.component';
import { DownloadStatusService } from './services/download-status.service';

describe('AppComponent manifest file drops', () => {
  let component: AppComponent;
  let drop: (x: number, y: number, paths: string[]) => void;
  let backend: Record<string, jasmine.Spy>;
  let runtime: Record<string, jasmine.Spy>;
  let originalGo: unknown;
  let originalRuntime: unknown;
  let beginRun: jasmine.Spy;

  beforeEach(async () => {
    const host = window as any;
    originalGo = host.go;
    originalRuntime = host.runtime;
    backend = {
      IsMac: jasmine.createSpy().and.resolveTo(false),
      GetDefaultOutputDirectory: jasmine.createSpy().and.resolveTo('/downloads'),
      GetPendingFileOpen: jasmine.createSpy().and.resolveTo(''),
      FrontendReady: jasmine.createSpy().and.resolveTo(),
      GetVersion: jasmine.createSpy().and.resolveTo('test'),
      CheckForUpdate: jasmine.createSpy().and.resolveTo({ available: false }),
      OpenInputFileDialog: jasmine.createSpy().and.resolveTo('/tmp/browsed.tcia'),
      InspectCroissantManifest: jasmine.createSpy().and.resolveTo({ items: [] }),
      RunCLIFetch: jasmine.createSpy().and.resolveTo(),
    };
    runtime = {
      WindowSetBackgroundColour: jasmine.createSpy(),
      EventsOnMultiple: jasmine.createSpy().and.returnValue(() => {}),
      OnFileDrop: jasmine.createSpy().and.callFake((callback, useDropTarget) => {
        drop = callback;
        expect(useDropTarget).toBeFalse();
      }),
      OnFileDropOff: jasmine.createSpy(),
    };
    host.go = { main: { App: backend } };
    host.runtime = runtime;
    beginRun = jasmine.createSpy();
    component = new AppComponent({
      runs$: new BehaviorSubject([]), beginRun,
    } as unknown as DownloadStatusService, new NgZone({ enableLongStackTrace: false }));
    await component.ngOnInit();
    component.licenseAgreed = true;
  });

  afterEach(() => {
    component.ngOnDestroy();
    (window as any).go = originalGo;
    (window as any).runtime = originalRuntime;
  });

  for (const extension of ['tcia', 's5cmd', 'csv', 'tsv', 'xlsx', 'JSON', 'jsonld']) {
    it(`opens a dropped .${extension} for review without starting a download`, () => {
      drop(10, 20, [`/tmp/my manifest.${extension}`]);
      expect(component.inputFilePath).toBe(`/tmp/my manifest.${extension}`);
      expect(component.outputDirPath).toBe('/downloads');
      expect(component.showManifestModal).toBeTrue();
      expect(component.manifestDropError).toBe('');
      expect(beginRun).not.toHaveBeenCalled();
      expect(backend['RunCLIFetch']).not.toHaveBeenCalled();
    });
  }

  it('uses the same selection behavior as Browse and preserves a custom destination', async () => {
    component.outputDirPath = '/custom/destination';
    await component.onSelectInputFile();
    await Promise.resolve();
    expect(component.inputFilePath).toBe('/tmp/browsed.tcia');
    drop(0, 0, ['C:\\manifests\\second.tcia']);
    expect(component.inputFilePath).toBe('C:\\manifests\\second.tcia');
    expect(component.outputDirPath).toBe('/custom/destination');
  });

  it('updates an automatically suggested destination on subsequent drops', () => {
    component.outputDirPath = '';
    drop(0, 0, ['/tmp/first.tcia']);
    drop(0, 0, ['/tmp/second.tcia']);
    expect(component.outputDirPath).toBe('/downloads/second');
  });

  it('still requires a directory selection on macOS', () => {
    component.isMac = true;
    component.defaultDownloadDir = '';
    component.outputDirPath = '';
    drop(0, 0, ['/tmp/input.tcia']);
    expect(component.inputFilePath).toBe('/tmp/input.tcia');
    expect(component.outputDirPath).toBe('');
  });

  it('keeps the usage agreement in front until accepted', () => {
    component.licenseAgreed = false;
    drop(0, 0, ['/tmp/input.tcia']);
    expect(component.showManifestModal).toBeFalse();
    expect(component.inputFilePath).toBe('');
  });

  it('ignores an empty drop', () => {
    drop(0, 0, []);
    expect(component.showManifestModal).toBeFalse();
  });

  it('rejects unsupported files and multiple files without replacing the selection', () => {
    drop(0, 0, ['/tmp/original.tcia']);
    for (const paths of [['/tmp/photo.png'], ['/tmp/a.tcia', '/tmp/b.tcia']]) {
      drop(0, 0, paths);
      expect(component.inputFilePath).toBe('/tmp/original.tcia');
      expect(component.manifestDropError).not.toBe('');
      expect(component.showManifestModal).toBeTrue();
    }
    drop(0, 0, ['/tmp/valid.tcia']);
    expect(component.manifestDropError).toBe('');
  });

  it('loads Croissant review and ignores a stale result after another drop', async () => {
    let resolvePlan!: (value: unknown) => void;
    backend['InspectCroissantManifest'].and.returnValue(new Promise(resolve => { resolvePlan = resolve; }));
    drop(0, 0, ['/tmp/first.jsonld']);
    expect(backend['InspectCroissantManifest']).toHaveBeenCalledWith('/tmp/first.jsonld');
    expect(component.croissantPlanLoading).toBeTrue();
    drop(0, 0, ['/tmp/second.tcia']);
    resolvePlan({ items: [{ id: 'stale', supported: true, selectedByDefault: true }] });
    await Promise.resolve();
    expect(component.croissantPlan).toBeNull();
    expect(component.croissantSelectedIDs.size).toBe(0);
    expect(component.croissantPlanLoading).toBeFalse();
  });

  it('unregisters the native drop handler on destroy', () => {
    component.ngOnDestroy();
    expect(runtime['OnFileDropOff']).toHaveBeenCalled();
  });
});
