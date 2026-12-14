import {
  DownloadOverviewSnapshot,
  SeriesDownloadSnapshot,
} from './download-series.model';

export type RunStatus = 'initializing' | 'running' | 'done' | 'error' | 'cancelled';

export interface RunOptions {
  maxConnections: number;
  maxRetries: number;
  simultaneousDownloads: number;
  skipExisting: boolean;
  downloadInParallel: boolean;
  authFilePath: string;
  directoryMode: string;
  verbose: boolean;
  croissantIncludeIDs?: string[];
  croissantExcludeIDs?: string[];
}

export interface RunState {
  /** uint64 represented as bigint — matches the Go backend's uint64 run ID. */
  runId: bigint;
  inputFilePath: string;
  outputDirPath: string;
  status: RunStatus;
  overview: DownloadOverviewSnapshot;
  series: SeriesDownloadSnapshot[];
  logs: string[];
  isPaused: boolean;
  collapsed: boolean;
  hasAutoExpanded: boolean;
  startedAt: string;
  /** When the first series actually began transferring, unlike startedAt which
   *  includes metadata preparation. Used as the average-speed time base. */
  downloadStartedAt?: string;
  /** Milliseconds spent paused during the download phase, excluded from the
   *  average-speed calculation. */
  downloadPausedMs?: number;
  completedAt?: string;
  bytesDownloaded?: number;
  bytesPerSecond?: number;
  errorMessage?: string;
  idcPreparation?: string;
  referencesFinalizing?: boolean;
  runOptions: RunOptions;
}
