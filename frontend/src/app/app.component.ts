import { Component, OnInit, OnDestroy, NgZone, HostListener } from '@angular/core';
import { Subscription } from 'rxjs';
import {
  CancelManifest,
  CheckForUpdate,
  GetVersion,
  OpenAuthFileDialog,
  OpenInputFileDialog,
  OpenOutputDirectoryDialog,
  GetDefaultOutputDirectory,
  RunCLIFetch,
  IsMac,
  InspectCroissantManifest,
  EnrichCroissantManifest,
  GetPendingFileOpen,
  FrontendReady,
  ResolveAuth,
  CancelAuth,
  DeclineLicense,
  UpdateConcurrencySettings,
  GetLatestSupportLogPath,
  GetSupportInfo,
  OpenLogLocation,
} from '../../wailsjs/go/main/App';
import { app, main } from '../../wailsjs/go/models';
import { croissantSelectionSummary } from './models/croissant-review';
import { DownloadStatusService } from './services/download-status.service';
import { RunState, RunOptions } from './models/run-state.model';
import { EventsOn, BrowserOpenURL, WindowSetBackgroundColour, OnFileDrop, OnFileDropOff } from '../../wailsjs/runtime/runtime';

export const TERMS_LINKS = {
  dataUsage: 'https://www.cancerimagingarchive.net/data-usage-policies-and-restrictions/',
  privacy: 'https://www.cancerimagingarchive.net/privacy-notice/',
  nihControlledAccess: 'https://www.cancerimagingarchive.net/nih-controlled-data-access-policy/',
} as const;

@Component({
  selector: 'app-root',
  templateUrl: './app.component.html',
  styleUrls: ['./app.component.scss'],
})
export class AppComponent implements OnInit, OnDestroy {
  // ── License ───────────────────────────────────────────────────────────────
  licenseAgreed = false;


  // ── Form state (shared across all runs) ──────────────────────────────────
  inputFilePath = '';
  manifestDropError = '';
  outputDirPath = '';
  authFilePath = '';
  defaultDownloadDir = '';
  directoryMode: 'classic' | 'descriptive' = 'descriptive';
  isMac = false;
  pendingAuthRunId: string | null = null;
  authErrorMessage: string = '';

  private lastAutoSetOutputPath = '';
  croissantPlan: app.CroissantDownloadPlan | null = null;
  croissantSelectedIDs = new Set<string>();
  private croissantPlanRequestID = 0;
  croissantPlanLoading = false;
  croissantMetadataLoading = false;
  croissantMetadataMessage = '';
  croissantPlanError = '';

  // ── Advanced options ──────────────────────────────────────────────────────
  showAdvancedModal = false;
  showManifestModal = false;
  showAuthModal = false;
  showSendLogsModal = false;
  latestSupportLogPath = '';
  loadingLatestSupportLogPath = false;
  loadingSupportInfo = false;
  openingLogLocation = false;
  supportInfoVersion = 'dev';
  supportInfoPlatform = 'unknown';
  supportInfoOSVersion = 'Unknown';
  supportInfoCopyFeedback: 'idle' | 'copied' | 'error' = 'idle';
  private supportInfoCopyFeedbackTimer?: ReturnType<typeof setTimeout>;

  authRequired = false;

  maxConnections = 8;
  maxRetries = 3;
  simultaneousDownloads = 8;
  skipExisting = true;
  downloadInParallel = true;
  verbose = false;

  // ── Version / update ─────────────────────────────────────────────────────
  appVersion = '';
  updateAvailable = false;
  updateVersion = '';
  updateUrl = '';
  updateStoreName = '';
  showUpdateBanner = false;

  // ── Dark mode ─────────────────────────────────────────────────────────────
  isDarkMode = false;

  // ── Runs ──────────────────────────────────────────────────────────────────
  runs: RunState[] = [];
  private runsSubscription?: Subscription;

  constructor(
    private readonly downloadStatus: DownloadStatusService,
    private readonly ngZone: NgZone,
  ) {}

  async ngOnInit() {
    if (window.matchMedia?.('(prefers-color-scheme: dark)').matches) {
      this.isDarkMode = true;
    }
    this.applyWindowBackground();
    window.matchMedia('(prefers-color-scheme: dark)').addEventListener('change', e => {
      this.isDarkMode = e.matches;
      this.applyWindowBackground();
    });

    try {
      this.isMac = await IsMac();
    } catch (err) {
      console.error('Error detecting macOS:', err);
    }

    this.defaultDownloadDir = await GetDefaultOutputDirectory();
    if (this.isMac) this.defaultDownloadDir = '';
    this.outputDirPath = this.defaultDownloadDir;

    this.runsSubscription = this.downloadStatus.runs$.subscribe(runs => {
      this.runs = runs;
    });

    OnFileDrop((_x, _y, paths) => {
      this.ngZone.run(() => this.onManifestDrop(paths));
    }, false);

    EventsOn('file-opened', (filePath: string) => {
      this.ngZone.run(() => {
        this.inputFilePath = filePath;
        this.resetCroissantPlan();
        const baseName = this.baseNameOf(filePath);
        if (this.outputDirPath) {
          const parts = this.outputDirPath.split('/');
          parts[parts.length - 1] = baseName;
          this.outputDirPath = parts.join('/');
          this.lastAutoSetOutputPath = this.outputDirPath;
        }
        this.openManifestModal();
        if (this.isCroissantManifest(filePath)) void this.loadCroissantPlan();
      });
    });

    EventsOn('open:auth-modal', (runId: string) => {
      this.ngZone.run(() => {
        this.pendingAuthRunId = runId;
        this.authRequired = true;
        this.showAuthModal = true;
      });
    });

    EventsOn('auth-error', (runId: string, message: string) => {
      console.log('auth-error raw:', JSON.stringify(message));
      this.ngZone.run(() => {
        this.authErrorMessage = message;
      });
    });

    try {
      const pendingPath = await GetPendingFileOpen();
      if (pendingPath) {
        this.ngZone.run(() => {
          this.inputFilePath = pendingPath;
          const baseName = this.baseNameOf(pendingPath);
          if (this.outputDirPath) {
            const parts = this.outputDirPath.split('/');
            parts[parts.length - 1] = baseName;
            this.outputDirPath = parts.join('/');
            this.lastAutoSetOutputPath = this.outputDirPath;
          }
          this.openManifestModal();
          if (this.isCroissantManifest(pendingPath)) void this.loadCroissantPlan();
        });
      }
    } catch (err) {
      console.error('Error checking pending file open:', err);
    }

    FrontendReady();

    GetVersion().then(v => { this.appVersion = v; }).catch(() => {});

    CheckForUpdate().then(info => {
      if (info?.available) {
        this.ngZone.run(() => {
          this.updateAvailable = true;
          this.updateVersion = info.latestVersion;
          this.updateUrl = info.url;
          this.updateStoreName = info.storeName;
          this.showUpdateBanner = true;
        });
      }
    }).catch(() => {});
  }

  ngOnDestroy() {
    OnFileDropOff();
    this.runsSubscription?.unsubscribe();
    if (this.supportInfoCopyFeedbackTimer !== undefined) {
      clearTimeout(this.supportInfoCopyFeedbackTimer);
      this.supportInfoCopyFeedbackTimer = undefined;
    }
  }

  // ── License ───────────────────────────────────────────────────────────────


  onLicenseDeclined() {
    DeclineLicense();
  }

  onLicenseAgreed() {
    this.licenseAgreed = true;
  }

  // ── Aggregates across all runs ────────────────────────────────────────────

  get globalOverview() {
    let total = 0, queued = 0, active = 0, completed = 0, failed = 0, cancelled = 0;
    for (const run of this.runs) {
      total     += run.overview.total;
      queued    += run.overview.queued;
      active    += run.overview.active;
      completed += run.overview.completed;
      failed    += run.overview.failed;
      cancelled += run.overview.cancelled;
    }
    return { total, queued, active, completed, failed, cancelled };
  }

  // ── UI helpers ─────────────────────────────────────────────────────────────

  trackByRunId(_: number, run: RunState): bigint {
    return run.runId;
  }

  toggleDarkMode() {
    this.isDarkMode = !this.isDarkMode;
    this.applyWindowBackground();
  }

  /**
   * Sync the native window backing colour with the active theme so the strip
   * under the macOS title bar matches the app instead of showing the default
   * white bar. Kept in sync with the .header background in app.component.scss.
   */
  private applyWindowBackground() {
    try {
      if (this.isDarkMode) {
        WindowSetBackgroundColour(45, 45, 45, 255); // #2d2d2d — dark header
      } else {
        WindowSetBackgroundColour(255, 255, 255, 255); // #ffffff — light header
      }
    } catch {
      // Running outside the Wails runtime (e.g. ng serve in a browser).
    }
  }

  openAdvancedModal() {
    this.showAdvancedModal = true;
  }

  /**
   * Applies Max Connections / Simultaneous Downloads immediately, including
   * to manifests already downloading — not just the next one started.
   * Raising Simultaneous Downloads mid-download only benefits a manifest
   * that hasn't started yet: an in-progress run's worker count is fixed at
   * launch, so it can't grow past what it was given. Lowering it, and
   * either direction for Max Connections, does take effect right away.
   */
  onConcurrencySettingsChanged() {
    if (!Number.isFinite(this.simultaneousDownloads) || !Number.isFinite(this.maxConnections)) return;
    UpdateConcurrencySettings(this.simultaneousDownloads, this.maxConnections)
      .catch(err => console.error('UpdateConcurrencySettings error:', err));
  }

  get supportInfoEmailBody(): string {
    return `Data Retriever Version: ${this.supportInfoVersion}\nOS: ${this.supportInfoPlatform} ${this.supportInfoOSVersion}`;
  }

  get supportInfoCopyLabel(): string {
    switch (this.supportInfoCopyFeedback) {
      case 'copied': return 'Copied!';
      case 'error': return 'Copy failed';
      default: return 'Copy Details';
    }
  }

  private normalizeSupportInfoValue(value: string | undefined | null, fallback: string): string {
    const trimmed = (value ?? '').trim();
    return trimmed !== '' ? trimmed : fallback;
  }

  private applySupportInfo(info?: main.SupportInfo): void {
    this.supportInfoVersion = this.normalizeSupportInfoValue(info?.appVersion ?? this.appVersion, 'dev');
    this.supportInfoPlatform = this.normalizeSupportInfoValue(info?.osPlatform, 'unknown');
    this.supportInfoOSVersion = this.normalizeSupportInfoValue(info?.osVersion, 'Unknown');
  }

  private setSupportInfoCopyFeedback(state: 'idle' | 'copied' | 'error'): void {
    this.supportInfoCopyFeedback = state;
    if (this.supportInfoCopyFeedbackTimer !== undefined) {
      clearTimeout(this.supportInfoCopyFeedbackTimer);
      this.supportInfoCopyFeedbackTimer = undefined;
    }

    if (state !== 'idle') {
      this.supportInfoCopyFeedbackTimer = setTimeout(() => {
        this.supportInfoCopyFeedback = 'idle';
        this.supportInfoCopyFeedbackTimer = undefined;
      }, 1500);
    }
  }

  copySupportInfo() {
    const text = this.supportInfoEmailBody;
    if (navigator?.clipboard?.writeText) {
      navigator.clipboard.writeText(text)
        .then(() => this.setSupportInfoCopyFeedback('copied'))
        .catch(() => this.setSupportInfoCopyFeedback('error'));
      return;
    }

    this.setSupportInfoCopyFeedback('error');
  }

  async openSendLogsModal() {
    this.showSendLogsModal = true;
    this.loadingLatestSupportLogPath = true;
    this.loadingSupportInfo = true;
    this.latestSupportLogPath = '';
    this.applySupportInfo();
    this.setSupportInfoCopyFeedback('idle');

    const [logPathResult, supportInfoResult] = await Promise.allSettled([
      GetLatestSupportLogPath(),
      GetSupportInfo(),
    ]);

    if (logPathResult.status === 'fulfilled') {
      this.latestSupportLogPath = logPathResult.value;
    } else {
      console.error('Error retrieving latest support log path:', logPathResult.reason);
      this.latestSupportLogPath = 'Unable to determine log path.';
    }
    this.loadingLatestSupportLogPath = false;

    if (supportInfoResult.status === 'fulfilled') {
      this.applySupportInfo(supportInfoResult.value);
    } else {
      console.error('Error retrieving support info:', supportInfoResult.reason);
      this.applySupportInfo();
    }
    this.loadingSupportInfo = false;
  }

  closeSendLogsModal() {
    this.showSendLogsModal = false;
    this.setSupportInfoCopyFeedback('idle');
  }

  async openLogLocation() {
    if (this.openingLogLocation) return;

    this.openingLogLocation = true;
    try {
      await OpenLogLocation(this.latestSupportLogPath);
    } catch (err) {
      console.error('Error opening log location:', err);
    } finally {
      this.openingLogLocation = false;
    }
  }

  confirmAuth() {
    if (!this.authFilePath || this.pendingAuthRunId === null) return;
    const runId = this.pendingAuthRunId;
    const path = this.authFilePath;
    this.authErrorMessage = '';
    this.pendingAuthRunId = null;
    this.authRequired = false;
    this.showAuthModal = false;
    ResolveAuth(runId, path).catch(err => console.error('ResolveAuth error:', err));
  }

  closeAdvancedModal() {
    if (this.authRequired && this.pendingAuthRunId !== null) {
      const runId = this.pendingAuthRunId;
      this.authRequired = false;
      this.pendingAuthRunId = null;
      CancelAuth(runId).catch(err => console.error('CancelAuth error:', err));
    }
    this.showAdvancedModal = false;
  }

  closeAuthModal() {
    if (this.authRequired && this.pendingAuthRunId !== null) {
      const runId = this.pendingAuthRunId;
      this.authRequired = false;
      this.pendingAuthRunId = null;
      CancelAuth(runId).catch(err => console.error('CancelAuth error:', err));
    }
    this.showAuthModal = false;
  }

  @HostListener('document:keydown.escape')
  handleEscapeKey() {
    if (this.showAuthModal) this.closeAuthModal();
    if (this.showAdvancedModal) this.closeAdvancedModal();
    if (this.showManifestModal) this.closeManifestModal();
    if (this.showSendLogsModal) this.closeSendLogsModal();
  }

  openManifestModal() { this.showManifestModal = true; }
  closeManifestModal() { this.showManifestModal = false; }

  // ── File / directory pickers ───────────────────────────────────────────────

  onSelectInputFile() {
    return OpenInputFileDialog()
      .then((filePath: string) => {
        if (!filePath) return;
        this.ngZone.run(() => {
          this.selectManifest(filePath);
        });
      })
      .catch(err => console.error('Error selecting input file:', err));
  }

  onManifestDrop(paths: string[]) {
    if (!this.licenseAgreed || !paths.length) return;
    if (paths.length !== 1) {
      this.manifestDropError = 'Drop one manifest at a time. Add more manifests after starting each download.';
    } else if (!/\.(tcia|s5cmd|csv|tsv|xlsx|json|jsonld)$/i.test(paths[0])) {
      this.manifestDropError = 'Choose a supported manifest: .tcia, .s5cmd, .csv, .tsv, .xlsx, .json, or .jsonld.';
    } else {
      this.selectManifest(paths[0]);
    }
    this.openManifestModal();
  }

  private selectManifest(filePath: string) {
    this.manifestDropError = '';
    this.inputFilePath = filePath;
    this.resetCroissantPlan();
    const baseName = this.baseNameOf(filePath);
    if (!this.isMac) {
      if (!this.outputDirPath || this.outputDirPath === this.lastAutoSetOutputPath) {
        this.outputDirPath = `${this.defaultDownloadDir}/${baseName}`;
        this.lastAutoSetOutputPath = this.outputDirPath;
      }
    } else {
      if (this.outputDirPath) {
        const parts = this.outputDirPath.split('/');
        parts[parts.length - 1] = baseName;
        this.outputDirPath = parts.join('/');
        this.lastAutoSetOutputPath = this.outputDirPath;
      }
    }
    if (this.isCroissantManifest(filePath)) void this.loadCroissantPlan();
  }

  onSelectOutputDirectory() {
    const baseName = this.baseNameOf(this.inputFilePath);
    OpenOutputDirectoryDialog(baseName)
      .then((dirPath: string) => {
        if (dirPath) {
          this.outputDirPath = dirPath;
          this.lastAutoSetOutputPath = dirPath;
        }
      })
      .catch(err => console.error('Error selecting output directory:', err));
  }

  onSelectAuthFile() {
    OpenAuthFileDialog()
      .then((filePath: string) => {
        if (filePath) this.authFilePath = filePath;
      })
      .catch(err => console.error('Error selecting auth file:', err));
  }

  // ── Start a new manifest download ─────────────────────────────────────────

  /**
   * Generates a runId that survives the round trip through RunCLIFetch's
   * `number` parameter (Go uint64) without precision loss. A full random
   * 64-bit value almost always exceeds Number.MAX_SAFE_INTEGER, so the
   * value Go actually receives (and echoes back on every event) silently
   * diverges from the bigint key the frontend indexes runs by, breaking
   * event routing and leaving the download card stuck. Limiting to 52 bits
   * of randomness keeps it an exact JS safe integer.
   */
  private generateRunId(): bigint {
    const buf = new Uint32Array(2);
    crypto.getRandomValues(buf);
    return (BigInt(buf[0]) << 20n) | BigInt(buf[1] & 0xfffff);
  }

  async onFetchFiles() {
    if (!this.inputFilePath || !this.outputDirPath) {
      console.warn('Please select both an input file and an output directory.');
      return;
    }

    if (this.isCroissantManifest(this.inputFilePath) && !this.croissantPlan) {
      await this.loadCroissantPlan();
      if (!this.croissantPlan) return;
    }

    const croissantIncludeIDs = this.croissantPlan
      ? this.croissantPlan.items.filter(item => item.supported && this.croissantSelectedIDs.has(item.id)).map(item => item.id)
      : [];
    const croissantExcludeIDs = this.croissantPlan
      ? this.croissantPlan.items.filter(item => item.supported && !this.croissantSelectedIDs.has(item.id)).map(item => item.id)
      : [];

    if (this.croissantPlan && croissantIncludeIDs.length === 0) {
      this.croissantPlanError = 'Select at least one supported download component.';
      return;
    }

    const runId: bigint = this.generateRunId();

    const runOptions: RunOptions = {
      maxConnections: this.maxConnections,
      maxRetries: this.maxRetries,
      simultaneousDownloads: this.simultaneousDownloads,
      skipExisting: this.skipExisting,
      downloadInParallel: this.downloadInParallel,
      authFilePath: this.authFilePath,
      directoryMode: this.directoryMode,
      verbose: this.verbose,
      croissantIncludeIDs,
      croissantExcludeIDs,
    };
    this.downloadStatus.beginRun(runId, this.inputFilePath, this.outputDirPath, runOptions);
    this.closeManifestModal();

    const parts: string[] = [
      '../nbia-data-retriever-cli',
      '-i', `"${this.inputFilePath}"`,
      '--output', `"${this.outputDirPath}"`,
      '--max-connections', String(this.maxConnections),
      '--max-retries', String(this.maxRetries),
      '--processes', String(this.simultaneousDownloads),
    ];
    if (this.skipExisting) parts.push('--skip-existing');
    if (this.verbose) parts.push('--verbose');
    this.downloadStatus.appendManifestLog(runId, 'Running: ' + parts.join(' '));
    this.downloadStatus.appendManifestLog(runId, 'Started');

    RunCLIFetch(
      this.inputFilePath,
      this.outputDirPath,
      this.maxConnections,
      this.maxRetries,
      this.simultaneousDownloads,
      this.skipExisting,
      this.downloadInParallel,
      this.authFilePath,
      this.directoryMode,
      this.verbose,
      croissantIncludeIDs,
      croissantExcludeIDs,
      Number(runId),
    ).catch(err => {
      this.ngZone.run(() => {
        this.downloadStatus.setRunError(runId, err);
      });
    });

    this.inputFilePath = '';
    this.lastAutoSetOutputPath = '';
    this.resetCroissantPlan();
  }

  dismissUpdateBanner() {
    this.showUpdateBanner = false;
  }

  openUpdateUrl() {
    BrowserOpenURL(this.updateUrl);
  }

  readonly termsLinks = TERMS_LINKS;

  openNIHLink() {
    BrowserOpenURL(TERMS_LINKS.nihControlledAccess);
  }

  openDUALink() {
    BrowserOpenURL(TERMS_LINKS.dataUsage);
  }

  // The links in the terms are real anchors so they can be focused and read
  // by screen readers, but they open in the system browser, not the app window.
  openTermsLink(event: Event, url: string) {
    event.preventDefault();
    BrowserOpenURL(url);
  }

  // ── Per-run controls ───────────────────────────────────────────────────────

  onCancelDownload(runId: bigint) {
    this.downloadStatus.cancelRun(runId);
    // Cancel only this manifest; other downloads keep running.
    CancelManifest(runId.toString())
      .catch(err => this.downloadStatus.appendManifestLog(runId, 'ERROR: ' + err));
  }

  onRemoveRun(runId: bigint) {
    this.downloadStatus.removeRun(runId);
  }

  onPauseToggled(runId: bigint) {
    this.downloadStatus.togglePause(runId);
  }

  onCollapseToggled(runId: bigint, collapsed: boolean) {
    this.downloadStatus.setCollapsed(runId, collapsed);
  }

  onRetryFailed(run: RunState) {
    const newRunId: bigint = this.generateRunId();

    const opts = run.runOptions;
    const retryOptions: RunOptions = { ...opts, skipExisting: true };

    this.downloadStatus.replaceRun(run.runId, newRunId, run.inputFilePath, run.outputDirPath, retryOptions);
    this.downloadStatus.appendManifestLog(newRunId, 'Retrying failed downloads (skip-existing enabled)');

    RunCLIFetch(
      run.inputFilePath,
      run.outputDirPath,
      opts.maxConnections,
      opts.maxRetries,
      opts.simultaneousDownloads,
      true,
      opts.downloadInParallel,
      opts.authFilePath,
      opts.directoryMode,
      opts.verbose,
      opts.croissantIncludeIDs ?? [],
      opts.croissantExcludeIDs ?? [],
      Number(newRunId),
    ).catch(err => {
      this.ngZone.run(() => {
        this.downloadStatus.setRunError(newRunId, err);
      });
    });
  }

  // ── Convenience ───────────────────────────────────────────────────────────

  private baseNameOf(filePath: string): string {
    const fileName = filePath.split(/[\\/]/).pop() ?? '';
    return fileName.replace(/\.[^/.]+$/, '');
  }

  isCroissantManifest(filePath: string): boolean {
    return /\.(json|jsonld)$/i.test(filePath);
  }

  async loadCroissantPlan() {
    this.resetCroissantPlan();
    const requestID = this.croissantPlanRequestID;
    this.croissantPlanLoading = true;
    try {
      const plan = await InspectCroissantManifest(this.inputFilePath);
      // Wails-bound calls can resolve outside Angular's zone, so the
      // continuation must re-enter it explicitly or the view never
      // repaints between the loading state and this final one.
      this.ngZone.run(() => {
        if (requestID !== this.croissantPlanRequestID) return;
        this.croissantPlan = plan;
        for (const item of plan.items ?? []) {
          if (item.supported && item.selectedByDefault) this.croissantSelectedIDs.add(item.id);
        }
      });
      if (requestID === this.croissantPlanRequestID) {
        void this.enrichCroissantPlan(this.inputFilePath, requestID);
      }
    } catch (err) {
      this.ngZone.run(() => {
        if (requestID === this.croissantPlanRequestID) this.croissantPlanError = String(err);
      });
    } finally {
      this.ngZone.run(() => {
        if (requestID === this.croissantPlanRequestID) this.croissantPlanLoading = false;
      });
    }
  }

  private async enrichCroissantPlan(filePath: string, requestID: number) {
    this.croissantMetadataLoading = true;
    try {
      const enriched = await EnrichCroissantManifest(filePath);
      this.ngZone.run(() => {
        if (requestID !== this.croissantPlanRequestID || !this.croissantPlan) return;
        const details = new Map(enriched.items.map(item => [item.id, item]));
        // Preserve routing, component IDs and every user selection. Only
        // presentation metadata may change after the local plan is visible.
        for (const item of this.croissantPlan.items) {
          const extra = details.get(item.id);
          if (!extra) continue;
          Object.assign(item, {
            name: extra.name, dataCategories: extra.dataCategories,
            dataTypes: extra.dataTypes, fileTypes: extra.fileTypes,
            license: extra.license, licenseName: extra.licenseName,
            dataSize: extra.dataSize, dataSizeBytes: extra.dataSizeBytes,
            dataSizeKnown: extra.dataSizeKnown,
          });
        }
      });
    } catch {
      this.ngZone.run(() => {
        if (requestID === this.croissantPlanRequestID) {
          this.croissantMetadataMessage = 'Additional details unavailable. Using information from the manifest.';
        }
      });
    } finally {
      this.ngZone.run(() => {
        if (requestID === this.croissantPlanRequestID) this.croissantMetadataLoading = false;
      });
    }
  }

  resetCroissantPlan() {
    this.croissantPlanRequestID++;
    this.croissantMetadataLoading = false;
    this.croissantMetadataMessage = '';
    this.croissantPlan = null;
    this.croissantSelectedIDs = new Set<string>();
    this.croissantPlanLoading = false;
    this.croissantPlanError = '';
  }

  croissantItemsForGroup(group: string): app.CroissantDownloadOption[] {
    return (this.croissantPlan?.items ?? []).filter(item => item.group === group);
  }

  croissantSupportedForGroup(group: string): app.CroissantDownloadOption[] {
    return this.croissantItemsForGroup(group).filter(item => item.supported);
  }

  croissantGroupChecked(group: string): boolean {
    const items = this.croissantSupportedForGroup(group);
    return items.length > 0 && items.every(item => this.croissantSelectedIDs.has(item.id));
  }

  croissantGroupIndeterminate(group: string): boolean {
    const items = this.croissantSupportedForGroup(group);
    const selected = items.filter(item => this.croissantSelectedIDs.has(item.id)).length;
    return selected > 0 && selected < items.length;
  }

  toggleCroissantGroup(group: string, checked: boolean) {
    for (const item of this.croissantSupportedForGroup(group)) {
      if (checked) this.croissantSelectedIDs.add(item.id);
      else this.croissantSelectedIDs.delete(item.id);
    }
    this.croissantPlanError = '';
  }

  toggleCroissantItem(item: app.CroissantDownloadOption, checked: boolean) {
    if (!item.supported) return;
    if (checked) this.croissantSelectedIDs.add(item.id);
    else this.croissantSelectedIDs.delete(item.id);
    this.croissantPlanError = '';
  }

  croissantItemLabel(item: app.CroissantDownloadOption): string {
    return item.name || item.fileName || item.id;
  }

  get croissantSummary(): { count: number; size: string } {
    return croissantSelectionSummary(this.croissantPlan?.items ?? [], this.croissantSelectedIDs);
  }

  openMetadataLink(event: Event, url: string) {
    event.preventDefault();
    if (/^https?:\/\//i.test(url)) BrowserOpenURL(url);
  }

  metadataLink(url: string): string | null {
    return /^https?:\/\//i.test(url) ? url : null;
  }
}
