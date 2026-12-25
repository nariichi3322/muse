import {execa} from 'execa';
import {constants as fsConstants, promises as fs} from 'fs';
import {tmpdir} from 'os';
import path from 'path';

const YT_DLP_VERSION_TIMEOUT_MS = 15_000;
const YT_DLP_UPDATE_TIMEOUT_MS = 120_000;
const YT_DLP_EXTRACT_TIMEOUT_MS = 45_000;
// Bilibili assigns each format a random CDN node. Its Akamai nodes answer 403 to the
// open-ended Range header FFmpeg sends, so prefer its own; other sites never match.
const FORMAT_SELECTOR = 'bestaudio[url*=".bilivideo.com"]/bestaudio/best';
const BILIBILI_AKAMAI_URL = /^https?:\/\/upos-[^/]+\.akamaized\.net\//;
const BILIBILI_AKAMAI_RETRIES = 2;

interface YtDlpMediaDownload {
  readonly url?: string;
  readonly protocol?: string;
  readonly ext?: string;
  readonly acodec?: string;
  readonly vcodec?: string;
  readonly http_headers?: Record<string, string | null | undefined>;
  readonly available_at?: number;
}

interface YtDlpResponse extends YtDlpMediaDownload {
  readonly is_live?: boolean;
  readonly live_status?: string;
  readonly requested_downloads?: readonly YtDlpMediaDownload[];
}

export interface SoundCloudMetadata {
  readonly title?: string;
  readonly uploader?: string;
  readonly artist?: string;
  readonly duration?: number;
  readonly webpage_url?: string;
  readonly url?: string;
  readonly thumbnail?: string;
  readonly entries?: ReadonlyArray<SoundCloudMetadata | null>;
}

export interface YtDlpMediaSource {
  readonly url: string;
  readonly headers: Record<string, string>;
  readonly isLive: boolean;
  // Transfer protocol yt-dlp chose, such as https or m3u8_native.
  readonly protocol?: string;
  // Unix seconds before which the site rejects the URL (yt-dlp sleeps until then before downloading).
  readonly availableAt?: number;
}

export interface YtDlpUpdateResult {
  readonly beforeVersion: string | null;
  readonly afterVersion: string | null;
  readonly updated: boolean;
  readonly skipped: boolean;
  readonly updateSucceeded: boolean;
  readonly error?: string;
}

export type YtDlpMediaUnavailableReason = 'age-restricted' | 'unavailable';

export class YtDlpMediaUnavailableError extends Error {
  readonly reason: YtDlpMediaUnavailableReason;

  constructor(message: string, reason: YtDlpMediaUnavailableReason = 'unavailable') {
    super(message);
    this.name = 'YtDlpMediaUnavailableError';
    this.reason = reason;
  }
}

const getMediaUnavailableReason = (detail: string): YtDlpMediaUnavailableReason | null => {
  if (/sign in to confirm your age/i.test(detail)) {
    return 'age-restricted';
  }

  return [
    /this video is not available/i,
    /video unavailable/i,
    /private video/i,
    /video has been removed/i,
    /members-only content/i,
    /this track is not available/i,
    /DRM protected/i,
    /This video may be deleted or geo-restricted/i,
    /\[soundcloud\][\s\S]*HTTP Error (404|410)\b/i,
  ].some(pattern => pattern.test(detail))
    ? 'unavailable'
    : null;
};

const firstNonEmpty = (...values: Array<string | undefined>) => values
  .map(value => value?.trim())
  .find((value): value is string => Boolean(value));

const withTemporaryCookies = async <T>(operation: (cookiesPath?: string) => Promise<T>, enabled = true): Promise<T> => {
  const configuredCookiesPath = enabled ? firstNonEmpty(process.env.YT_DLP_COOKIES_PATH) : undefined;
  if (!configuredCookiesPath) {
    return operation();
  }

  const temporaryDirectory = await fs.mkdtemp(path.join(tmpdir(), 'muse-yt-dlp-'));
  const temporaryCookiesPath = path.join(temporaryDirectory, 'youtube-cookies.txt');

  try {
    await fs.chmod(temporaryDirectory, 0o700);
    await fs.copyFile(configuredCookiesPath, temporaryCookiesPath, fsConstants.COPYFILE_EXCL);
    await fs.chmod(temporaryCookiesPath, 0o600);

    return await operation(temporaryCookiesPath);
  } finally {
    await fs.rm(temporaryDirectory, {recursive: true, force: true});
  }
};

export const getExecutable = () => {
  const configuredPath = firstNonEmpty(process.env.YT_DLP_PATH, process.env.MUSE_BUNDLED_YT_DLP_PATH);

  return configuredPath ?? 'yt-dlp';
};

const getExecaErrorMessage = (error: unknown) => {
  if (isExecaError(error)) {
    const stderr = error.stderr?.trim();

    return stderr ? stderr : (error.shortMessage ?? 'Unknown yt-dlp error');
  }

  return error instanceof Error ? error.message : 'Unknown yt-dlp error';
};

const normalizeHeaders = (headers?: Record<string, string | null | undefined>) => {
  const normalizedEntries = Object.entries(headers ?? {})
    .filter((entry): entry is [string, string] => typeof entry[1] === 'string' && entry[1] !== '');

  return Object.fromEntries(normalizedEntries);
};

const isExecaError = (error: unknown): error is {stderr?: string; shortMessage?: string} => (
  typeof error === 'object'
  && error !== null
  && ('stderr' in error || 'shortMessage' in error)
);

const toYouTubeWatchUrl = (videoIdOrUrl: string) => videoIdOrUrl.length === 11
  ? `https://www.youtube.com/watch?v=${videoIdOrUrl}`
  : videoIdOrUrl;

export const getYtDlpVersion = async (): Promise<string> => {
  const {stdout} = await execa(getExecutable(), ['--version'], {
    timeout: YT_DLP_VERSION_TIMEOUT_MS,
  });

  return stdout.trim();
};

const pathExists = async (candidatePath: string, mode = fsConstants.F_OK) => {
  try {
    await fs.access(candidatePath, mode);
    return true;
  } catch {
    return false;
  }
};

const hasPathSeparator = (candidatePath: string) => candidatePath.includes('/') || candidatePath.includes('\\');

const getCommandCandidates = (command: string) => {
  if (process.platform !== 'win32' || path.extname(command)) {
    return [command];
  }

  const executableExtensions = (process.env.PATHEXT ?? '.COM;.EXE;.BAT;.CMD')
    .split(';')
    .filter(Boolean)
    .map(extension => `${command}${extension.toLowerCase()}`);

  return [command, ...executableExtensions];
};

const findExecutableOnPath = async (command: string) => {
  const directories = (process.env.PATH ?? '')
    .split(path.delimiter)
    .filter(Boolean);

  for (const directory of directories) {
    for (const candidate of getCommandCandidates(command)) {
      const candidatePath = path.join(directory, candidate);
      // eslint-disable-next-line no-await-in-loop
      if (await pathExists(candidatePath, fsConstants.X_OK)) {
        return candidatePath;
      }
    }
  }

  return null;
};

const resolveExecutablePath = async () => {
  const executable = getExecutable();

  if (path.isAbsolute(executable)) {
    return executable;
  }

  if (hasPathSeparator(executable)) {
    return path.resolve(executable);
  }

  return findExecutableOnPath(executable);
};

const getPythonExecutableForYtDlp = async () => {
  const executable = await resolveExecutablePath();
  if (!executable) {
    return null;
  }

  const realExecutable = await fs.realpath(executable);
  const binDirectory = path.dirname(realExecutable);
  const pythonExecutable = path.join(binDirectory, process.platform === 'win32' ? 'python.exe' : 'python');

  return (await pathExists(pythonExecutable)) ? pythonExecutable : null;
};

const updateWithPip = async () => {
  const pythonExecutable = await getPythonExecutableForYtDlp();
  if (!pythonExecutable) {
    return false;
  }

  await execa(pythonExecutable, [
    '-m',
    'pip',
    'install',
    '--disable-pip-version-check',
    '--no-input',
    '--upgrade',
    'yt-dlp[default]',
  ], {
    env: {
      PIP_DISABLE_PIP_VERSION_CHECK: '1',
      PIP_NO_INPUT: '1',
    },
    timeout: YT_DLP_UPDATE_TIMEOUT_MS,
  });
  return true;
};

const updateWithYtDlpSelfUpdate = async () => {
  await execa(getExecutable(), ['-U'], {
    timeout: YT_DLP_UPDATE_TIMEOUT_MS,
  });
  return true;
};

const joinErrors = (errors: string[]) => errors.length > 0 ? errors.join('; ') : undefined;

export const updateYtDlp = async (): Promise<YtDlpUpdateResult> => {
  let beforeVersion: string | null = null;
  try {
    beforeVersion = await getYtDlpVersion();
  } catch {
    // If version probing fails, still try the configured updater below.
  }

  const errors: string[] = [];
  let attemptedUpdate = false;
  let updateSucceeded = false;

  try {
    const didAttemptUpdate = await updateWithPip();
    if (didAttemptUpdate) {
      attemptedUpdate = true;
      updateSucceeded = true;
    }
  } catch (error: unknown) {
    attemptedUpdate = true;
    errors.push(getExecaErrorMessage(error));
  }

  if (!updateSucceeded) {
    try {
      await updateWithYtDlpSelfUpdate();
      attemptedUpdate = true;
      updateSucceeded = true;
    } catch (error: unknown) {
      attemptedUpdate = true;
      errors.push(getExecaErrorMessage(error));
    }
  }

  let afterVersion: string | null = null;
  try {
    afterVersion = await getYtDlpVersion();
  } catch (error: unknown) {
    const updateErrors = updateSucceeded ? [] : errors;

    return {
      beforeVersion,
      afterVersion,
      updated: false,
      skipped: !attemptedUpdate,
      updateSucceeded,
      error: joinErrors([...updateErrors, getExecaErrorMessage(error)]),
    };
  }

  const error = updateSucceeded ? undefined : joinErrors(errors);

  return {
    beforeVersion,
    afterVersion,
    updated: beforeVersion !== null && beforeVersion !== afterVersion,
    skipped: !attemptedUpdate,
    updateSucceeded,
    error,
  };
};

const extractMedia = async (
  url: string,
  playlistLimit?: number,
  useYouTubeCookies = true,
  {playerClient: preferredPlayerClient}: {playerClient?: string} = {},
): Promise<YtDlpResponse & SoundCloudMetadata> => {
  try {
    return await withTemporaryCookies(async cookiesPath => {
      const execute = (useJsRuntime: boolean, playerClient: string | undefined, checkFormats: boolean) => {
        const args = [
          '--dump-single-json',
          ...(playlistLimit === undefined ? ['--no-playlist'] : ['--flat-playlist', '--playlist-end', String(playlistLimit)]),
          // Listed media formats can still return 403; validate playback URLs before handing them to FFmpeg.
          ...(playlistLimit === undefined ? [checkFormats ? '--check-formats' : '--no-check-formats'] : []),
          '--skip-download',
          '--no-warnings',
          '--no-cache-dir',
          ...(useJsRuntime ? ['--js-runtimes', 'node'] : []),
          ...(playerClient ? ['--extractor-args', `youtube:player_client=${playerClient}`] : []),
          '-f',
          FORMAT_SELECTOR,
          '-S',
          'proto:https',
          ...(cookiesPath && !playerClient ? ['--cookies', cookiesPath] : []),
          url,
        ];
        return execa(getExecutable(), args, {timeout: YT_DLP_EXTRACT_TIMEOUT_MS});
      };

      // Every fallback flips one setting and keeps the others, so retries stay bounded instead of nesting.
      let useJsRuntime = true;
      let playerClient = preferredPlayerClient;
      let checkFormats = true;
      let pageReloadRetries = useYouTubeCookies ? 2 : 0;
      let stdout: string;
      for (;;) {
        try {
          // Wait for process exit before starting another extraction.
          // eslint-disable-next-line no-await-in-loop
          ({stdout} = await execute(useJsRuntime, playerClient, checkFormats));
          break;
        } catch (error: unknown) {
          const message = getExecaErrorMessage(error);
          if (useJsRuntime && useYouTubeCookies && /no such option:\s*--js-runtimes\b/i.test(message)) {
            useJsRuntime = false;
            playerClient ??= 'android';
          } else if (checkFormats && playlistLimit === undefined && /Requested format is not available/i.test(message)) {
            // Format probes discard the underlying HTTP status. Resolve once without
            // probing so FFmpeg can still distinguish deleted media from a temporary failure.
            checkFormats = false;
          } else if (pageReloadRetries > 0 && /the page needs to be reloaded/i.test(message)) {
            pageReloadRetries--;
            playerClient = preferredPlayerClient ?? 'android';
          } else {
            throw error;
          }
        }
      }

      return JSON.parse(stdout) as YtDlpResponse & SoundCloudMetadata;
    }, useYouTubeCookies && !preferredPlayerClient);
  } catch (error: unknown) {
    if (isExecaError(error)) {
      const detail = error.stderr?.trim() ?? error.shortMessage ?? 'Unknown yt-dlp error';
      const extractionError = `yt-dlp failed to extract media: ${detail}`;

      const unavailableReason = getMediaUnavailableReason(detail);
      if (unavailableReason) {
        throw new YtDlpMediaUnavailableError(extractionError, unavailableReason);
      }

      throw new Error(extractionError);
    }

    if (error instanceof SyntaxError) {
      throw new Error('yt-dlp returned an invalid response.');
    }

    throw error;
  }
};

const toMediaSource = (response: YtDlpResponse): YtDlpMediaSource => {
  const download = response.requested_downloads?.at(0) ?? response;

  if (!download.url || 'entries' in response) {
    throw new Error('yt-dlp did not return a playable media URL.');
  }

  return {
    url: download.url,
    headers: normalizeHeaders(download.http_headers ?? response.http_headers),
    isLive: Boolean(response.is_live ?? (response.live_status === 'is_live')),
    protocol: download.protocol ?? response.protocol,
    availableAt: download.available_at ?? response.available_at,
  };
};

export const getYouTubeMediaSource = async (videoIdOrUrl: string, options?: {playerClient?: string}): Promise<YtDlpMediaSource> => (
  toMediaSource(await extractMedia(toYouTubeWatchUrl(videoIdOrUrl), undefined, true, options))
);

export const getSoundCloudMetadata = async (url: string, playlistLimit: number): Promise<SoundCloudMetadata> => (
  extractMedia(url, Math.max(1, Math.floor(playlistLimit)), false)
);

export const getSoundCloudMediaSource = async (url: string): Promise<YtDlpMediaSource> => {
  let source = toMediaSource(await extractMedia(url, undefined, false));
  // Every audio format can land on Akamai at once; extracting again draws new nodes.
  for (let retries = BILIBILI_AKAMAI_RETRIES; retries > 0 && BILIBILI_AKAMAI_URL.test(source.url); retries--) {
    // eslint-disable-next-line no-await-in-loop
    source = toMediaSource(await extractMedia(url, undefined, false));
  }

  return source;
};
