import {Readable} from 'node:stream';
import {inspect} from 'node:util';
import {DiscordAPIError, HTTPError} from '@discordjs/rest';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {DEFAULT_PLAYING_MESSAGE_UPDATE_INTERVAL_SECONDS} from '../src/utils/constants.js';

const dependencyMocks = vi.hoisted(() => ({
  createAudioPlayer: vi.fn(),
  createAudioResource: vi.fn(),
  entersState: vi.fn(),
  getGuildSettings: vi.fn(),
  joinVoiceChannel: vi.fn(),
}));

vi.mock('@discordjs/voice', () => ({
  AudioPlayerStatus: {Idle: 'idle', Playing: 'playing'},
  VoiceConnectionDisconnectReason: {WebSocketClose: 'websocket-close'},
  VoiceConnectionStatus: {
    Connecting: 'connecting',
    Disconnected: 'disconnected',
    Ready: 'ready',
    Signalling: 'signalling',
  },
  StreamType: {WebmOpus: 'webm-opus'},
  createAudioPlayer: dependencyMocks.createAudioPlayer,
  createAudioResource: dependencyMocks.createAudioResource,
  entersState: dependencyMocks.entersState,
  joinVoiceChannel: dependencyMocks.joinVoiceChannel,
}));

vi.mock('../src/services/file-cache.js', () => ({
  default: class {},
}));

vi.mock('../src/utils/get-guild-settings.js', () => ({
  getGuildSettings: dependencyMocks.getGuildSettings,
}));

vi.mock('../src/utils/build-embed.js', () => ({
  buildPlayingMessageEmbed: vi.fn(() => ({title: 'playing'})),
}));

import Player, {MediaSource, QueuedSong, SongMetadata, STATUS} from '../src/services/player.js';
import getProgressBar from '../src/utils/get-progress-bar.js';
import {YtDlpMediaUnavailableError} from '../src/utils/yt-dlp.js';

const GUILD_ID = 'guild-id';

const makeDeferred = <T>() => {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });

  return {promise, reject, resolve};
};

const makeTrackedStream = () => {
  const stream = new Readable({read() {}});
  const destroy = vi.spyOn(stream, 'destroy');

  return {destroy, stream};
};

const makeSong = (title: string, overrides: Partial<QueuedSong> = {}): QueuedSong => ({
  title,
  artist: 'Artist',
  url: title.toLowerCase().replaceAll(' ', '-'),
  length: 100,
  offset: 0,
  playlist: null,
  isLive: false,
  thumbnailUrl: null,
  source: MediaSource.Youtube,
  addedInChannelId: 'text-channel-id',
  requestedBy: 'requester-id',
  ...overrides,
});

const makeAudioPlayer = () => ({
  state: {status: 'playing'},
  listeners: vi.fn(() => []),
  on: vi.fn(),
  pause: vi.fn(),
  play: vi.fn(),
  stop: vi.fn(),
  unpause: vi.fn(),
});

const makeVoiceConnection = () => ({
  destroy: vi.fn(),
  on: vi.fn(),
  receiver: {speaking: {on: vi.fn()}},
  rejoin: vi.fn(),
  rejoinAttempts: 0,
  state: {status: 'ready'},
  subscribe: vi.fn(),
});

const makeReadyPlayer = (ageRestrictedFallbackResolver?: (song: QueuedSong) => Promise<SongMetadata | null>) => {
  const player = new Player({} as never, GUILD_ID, ageRestrictedFallbackResolver);
  const voiceConnection = makeVoiceConnection();
  const getStream = vi.fn().mockResolvedValue(Readable.from([]));

  player.voiceConnection = voiceConnection as never;
  Object.assign(player, {getStream});

  return {getStream, player, voiceConnection};
};

const getPrivateState = (player: Player) => player as unknown as {
  audioPlayer: ReturnType<typeof makeAudioPlayer> | null;
  audioResource: {sourceStream?: Readable; volume: {setVolume: ReturnType<typeof vi.fn>}} | null;
  channelToSpeakingUsers: Map<string, Set<string>>;
  currentChannel: object | undefined;
  currentQueueEntryVersion: number;
  finishQueue(): Promise<void>;
  nowPlaying: QueuedSong | null;
  nowPlayingQueueEntryVersion: number | null;
  onAudioPlayerIdle(oldState: object, newState: object): Promise<void>;
  playAudioPlayerResource(resource: object): void;
  startTrackingPosition(position?: number): void;
};

const installVoiceActivityFakes = (player: Player) => {
  const handlers = new Map<string, (userId: string) => void>();
  const voiceConnection = makeVoiceConnection();
  voiceConnection.receiver.speaking.on.mockImplementation((event: string, handler: (userId: string) => void) => {
    handlers.set(event, handler);
  });
  const setAudioVolume = vi.fn();
  const members = new Map([
    ['speaker-one', {id: 'speaker-one'}],
    ['speaker-two', {id: 'speaker-two'}],
  ]);

  player.voiceConnection = voiceConnection as never;
  Object.assign(player, {
    audioPlayer: makeAudioPlayer(),
    audioResource: {volume: {setVolume: setAudioVolume}},
    currentChannel: {id: 'voice-channel-id', members},
  });
  player.registerVoiceActivityListener({
    turnDownVolumeWhenPeopleSpeak: true,
    turnDownVolumeWhenPeopleSpeakTarget: 20,
  } as never);

  return {handlers, members, setAudioVolume, voiceConnection};
};

beforeEach(() => {
  vi.useFakeTimers();
  vi.clearAllMocks();
  dependencyMocks.createAudioPlayer.mockImplementation(makeAudioPlayer);
  dependencyMocks.createAudioResource.mockImplementation((sourceStream: Readable) => ({
    sourceStream,
    volume: {setVolume: vi.fn()},
  }));
  dependencyMocks.entersState.mockResolvedValue(undefined);
  dependencyMocks.getGuildSettings.mockResolvedValue({
    autoAnnounceNextSong: false,
    secondsToWaitAfterQueueEmpties: 0,
  });
});

afterEach(() => {
  vi.clearAllTimers();
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe('Player forward state transitions', () => {
  it('keeps paused seeks silent and recreates the resource at the selected position on resume', async () => {
    const {getStream, player} = makeReadyPlayer();
    const song = makeSong('Paused chapter', {offset: 20});
    const oldAudioPlayer = makeAudioPlayer();
    player.add(song);
    Object.assign(player, {audioPlayer: oldAudioPlayer, positionInSeconds: 12});

    await player.seek(30, {preservePausedState: true});

    expect(oldAudioPlayer.stop).toHaveBeenCalledWith(true);
    expect(getPrivateState(player).audioPlayer).toBeNull();
    expect(getStream).not.toHaveBeenCalled();
    expect(player.status).toBe(STATUS.PAUSED);
    await vi.advanceTimersByTimeAsync(3_000);
    expect(player.getPosition()).toBe(30);

    await player.play();

    expect(getStream).toHaveBeenCalledExactlyOnceWith(song, {seek: 50, to: 120}, expect.objectContaining({song}));
    expect(player.status).toBe(STATUS.PLAYING);
    expect(player.getPosition()).toBe(30);
  });

  it('does not let a delayed paused seek overwrite a newer seek of the same song', async () => {
    const {player} = makeReadyPlayer();
    player.add(makeSong('Same song'));
    const readiness = makeDeferred<void>();
    dependencyMocks.entersState.mockReturnValueOnce(readiness.promise);

    const olderSeek = player.seek(10, {preservePausedState: true});
    await player.seek(50);
    const newerAudioPlayer = getPrivateState(player).audioPlayer;
    readiness.resolve(undefined);
    await olderSeek;

    expect(player.status).toBe(STATUS.PLAYING);
    expect(player.getPosition()).toBe(50);
    expect(getPrivateState(player).audioPlayer).toBe(newerAudioPlayer);
    expect(newerAudioPlayer?.pause).not.toHaveBeenCalled();
    expect(newerAudioPlayer?.stop).not.toHaveBeenCalled();
  });

  it('clears a stopped audio player after a failed seek so play can retry the prior position', async () => {
    const {getStream, player} = makeReadyPlayer();
    const song = makeSong('Seek retry');
    const oldAudioPlayer = makeAudioPlayer();
    player.add(song);
    player.status = STATUS.PLAYING;
    Object.assign(player, {
      audioPlayer: oldAudioPlayer,
      nowPlaying: song,
      nowPlayingQueueEntryVersion: 1,
    });
    getPrivateState(player).startTrackingPosition(12);
    const seekFailure = makeDeferred<Readable>();
    getStream.mockReturnValueOnce(seekFailure.promise);

    const seek = player.seek(30);
    await Promise.resolve();
    await vi.advanceTimersByTimeAsync(20_000);
    seekFailure.reject(new Error('transient FFmpeg failure'));
    await expect(seek).rejects.toThrow('transient FFmpeg failure');

    expect(getPrivateState(player).audioPlayer).toBeNull();
    expect(player.status).toBe(STATUS.PAUSED);
    await vi.advanceTimersByTimeAsync(3_000);
    expect(player.getPosition()).toBe(12);

    getStream.mockResolvedValueOnce(Readable.from([]));
    await player.play();

    expect(getStream).toHaveBeenLastCalledWith(song, {seek: 12, to: 100}, expect.objectContaining({song}));
    expect(player.status).toBe(STATUS.PLAYING);
    expect(getPrivateState(player).audioPlayer).not.toBeNull();
  });

  it('restores a retryable paused state after a transient play startup failure', async () => {
    const {getStream, player} = makeReadyPlayer();
    const song = makeSong('Transient retry');
    player.add(song);
    player.status = STATUS.PLAYING;
    Object.assign(player, {
      audioPlayer: makeAudioPlayer(),
      nowPlaying: song,
      nowPlayingQueueEntryVersion: 1,
    });
    getPrivateState(player).startTrackingPosition(9);
    getStream.mockRejectedValueOnce(new Error('transient FFmpeg failure'));

    await expect(player.play()).rejects.toThrow('transient FFmpeg failure');

    expect(player.status).toBe(STATUS.PAUSED);
    expect(getPrivateState(player).audioPlayer).toBeNull();
    await vi.advanceTimersByTimeAsync(3_000);
    expect(player.getPosition()).toBe(9);
  });

  it('restores the exact original queue position when a multi-skip destination fails to play', async () => {
    const player = new Player({} as never, GUILD_ID);
    player.add(makeSong('Original'));
    player.add(makeSong('Skipped'));
    player.add(makeSong('Failed destination'));
    player.status = STATUS.PLAYING;
    Object.assign(player, {positionInSeconds: 47});
    vi.spyOn(player, 'play').mockRejectedValue(new Error('playback failed'));

    await expect(player.forward(2)).rejects.toThrow('playback failed');

    expect(player.getCurrent()?.title).toBe('Original');
    expect(player.getPosition()).toBe(47);
    expect(player.getQueue().map(song => song.title)).toEqual(['Skipped', 'Failed destination']);
  });

  it('restores the exact original queue position when an unskip destination fails to play', async () => {
    const player = new Player({} as never, GUILD_ID);
    player.add(makeSong('Previous'));
    player.add(makeSong('Original'));
    player.manualForward(1);
    player.status = STATUS.PLAYING;
    Object.assign(player, {positionInSeconds: 31});
    vi.spyOn(player, 'play').mockRejectedValue(new Error('playback failed'));

    await expect(player.back()).rejects.toThrow('playback failed');

    expect(player.getCurrent()?.title).toBe('Original');
    expect(player.getPosition()).toBe(31);
  });

  it.each([
    {direction: 'next', originalIndex: 2, destinationIndex: 3},
    {direction: 'back', originalIndex: 1, destinationIndex: 0},
  ])('keeps the retained song when clear runs during a failed $direction transition', async ({direction, originalIndex, destinationIndex}) => {
    const {getStream, player} = makeReadyPlayer();
    const songs = ['A', 'B', 'C', 'D'].map(title => makeSong(title));
    for (const song of songs) {
      player.add(song);
    }

    player.manualForward(originalIndex);
    await player.play();
    const streamStarted = makeDeferred<void>();
    const streamResult = makeDeferred<Readable>();
    getStream.mockImplementationOnce(() => {
      streamStarted.resolve(undefined);
      return streamResult.promise;
    });

    const transition = direction === 'next' ? player.forward(1) : player.back();
    const transitionFailure = expect(transition).rejects.toThrow('playback failed');
    await streamStarted.promise;
    player.clear();
    streamResult.reject(new Error('playback failed'));
    await transitionFailure;

    expect(player.getCurrent()).toBe(songs[destinationIndex]);
    expect(player.getQueue()).toEqual([]);
    expect(player.getPosition()).toBe(0);
    expect(player.status).toBe(STATUS.PAUSED);

    await player.play();
    expect(player.getCurrent()).toBe(songs[destinationIndex]);
    expect(player.status).toBe(STATUS.PLAYING);
  });

  it('moves a paused non-empty queue forward while remaining paused and never schedules idle disconnect', async () => {
    const player = new Player({} as never, GUILD_ID);
    const voiceConnection = makeVoiceConnection();
    player.voiceConnection = voiceConnection as never;
    player.add(makeSong('First'));
    player.add(makeSong('Second'));
    player.status = STATUS.PAUSED;
    dependencyMocks.getGuildSettings.mockResolvedValue({secondsToWaitAfterQueueEmpties: 5});

    await player.forward(1);

    expect(player.getCurrent()?.title).toBe('Second');
    expect(player.status).toBe(STATUS.PAUSED);
    expect(dependencyMocks.getGuildSettings).not.toHaveBeenCalled();
    expect(vi.getTimerCount()).toBe(0);

    await vi.advanceTimersByTimeAsync(5_000);
    expect(voiceConnection.destroy).not.toHaveBeenCalled();
  });

  it('finishes a paused queue only when forwarding reaches no current entry', async () => {
    const player = new Player({} as never, GUILD_ID);
    player.add(makeSong('Only entry'));
    player.status = STATUS.PAUSED;

    await player.forward(1);

    expect(player.getCurrent()).toBeNull();
    expect(player.status).toBe(STATUS.IDLE);
    expect(dependencyMocks.getGuildSettings).toHaveBeenCalledOnce();
  });

  it('keeps a newer C transition when an older B stream resolves afterward', async () => {
    const {getStream, player} = makeReadyPlayer();
    const first = makeSong('A');
    const slowDestination = makeSong('B');
    const newerDestination = makeSong('C');
    player.add(first);
    player.add(slowDestination);
    player.add(newerDestination);
    await player.play();

    const slowStream = makeTrackedStream();
    const newerStream = makeTrackedStream();
    const slowStreamStarted = makeDeferred<void>();
    const slowStreamResult = makeDeferred<Readable>();
    getStream.mockReset();
    getStream.mockImplementation((song: QueuedSong) => {
      if (song === slowDestination) {
        slowStreamStarted.resolve(undefined);
        return slowStreamResult.promise;
      }

      if (song === newerDestination) {
        return Promise.resolve(newerStream.stream);
      }

      throw new Error(`Unexpected stream request for ${song.title}`);
    });

    const olderForward = player.forward(1);
    await slowStreamStarted.promise;
    await player.forward(1);
    const newerAudioPlayer = getPrivateState(player).audioPlayer;
    const newerEntryId = player.getCurrentQueueEntryId();

    slowStreamResult.resolve(slowStream.stream);
    await olderForward;

    const state = getPrivateState(player);
    expect(player.getCurrent()).toBe(newerDestination);
    expect(player.getCurrentQueueEntryId()).toBe(newerEntryId);
    expect(player.status).toBe(STATUS.PLAYING);
    expect(state.nowPlaying).toBe(newerDestination);
    expect(state.nowPlayingQueueEntryVersion).toBe(newerEntryId);
    expect(state.audioPlayer).toBe(newerAudioPlayer);
    expect(state.audioResource?.sourceStream).toBe(newerStream.stream);
    expect(slowStream.destroy).toHaveBeenCalledOnce();
  });

  it('does not roll back a newer C transition when an older B stream rejects', async () => {
    const {getStream, player} = makeReadyPlayer();
    const first = makeSong('A');
    const slowDestination = makeSong('B');
    const newerDestination = makeSong('C');
    player.add(first);
    player.add(slowDestination);
    player.add(newerDestination);
    await player.play();

    const slowStreamStarted = makeDeferred<void>();
    const slowStreamResult = makeDeferred<Readable>();
    const newerStream = makeTrackedStream();
    getStream.mockReset();
    getStream.mockImplementation((song: QueuedSong) => {
      if (song === slowDestination) {
        slowStreamStarted.resolve(undefined);
        return slowStreamResult.promise;
      }

      return Promise.resolve(newerStream.stream);
    });

    const olderForward = player.forward(1);
    await slowStreamStarted.promise;
    await player.forward(1);
    const newerEntryId = player.getCurrentQueueEntryId();
    const newerAudioPlayer = getPrivateState(player).audioPlayer;

    slowStreamResult.reject(new Error('stale B extraction failed'));
    // A replaced attempt does not report its failure to the command that started it.
    await expect(olderForward).resolves.toBeUndefined();

    const state = getPrivateState(player);
    expect(player.getCurrent()).toBe(newerDestination);
    expect(player.getCurrentQueueEntryId()).toBe(newerEntryId);
    expect(state.currentQueueEntryVersion).toBe(newerEntryId);
    expect(player.status).toBe(STATUS.PLAYING);
    expect(state.nowPlaying).toBe(newerDestination);
    expect(state.nowPlayingQueueEntryVersion).toBe(newerEntryId);
    expect(state.audioPlayer).toBe(newerAudioPlayer);
  });

  it('does not run unavailable fallback or advance when an older B extraction fails after C succeeds', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    const resolver = vi.fn().mockResolvedValue(null);
    const {getStream, player} = makeReadyPlayer(resolver);
    const first = makeSong('A');
    const slowDestination = makeSong('B');
    const newerDestination = makeSong('C');
    player.add(first);
    player.add(slowDestination);
    player.add(newerDestination);
    await player.play();

    const slowStreamStarted = makeDeferred<void>();
    const slowStreamResult = makeDeferred<Readable>();
    const newerStream = makeTrackedStream();
    getStream.mockReset();
    getStream.mockImplementation((song: QueuedSong) => {
      if (song === slowDestination) {
        slowStreamStarted.resolve(undefined);
        return slowStreamResult.promise;
      }

      return Promise.resolve(newerStream.stream);
    });

    const olderForward = player.forward(1);
    await slowStreamStarted.promise;
    await player.forward(1);
    const newerEntryId = player.getCurrentQueueEntryId();

    slowStreamResult.reject(new YtDlpMediaUnavailableError('sign in to confirm your age', 'age-restricted'));
    await expect(olderForward).resolves.toBeUndefined();

    const state = getPrivateState(player);
    expect(player.getCurrent()).toBe(newerDestination);
    expect(player.getCurrentQueueEntryId()).toBe(newerEntryId);
    expect(state.currentQueueEntryVersion).toBe(newerEntryId);
    expect(player.status).toBe(STATUS.PLAYING);
    expect(state.nowPlaying).toBe(newerDestination);
    expect(state.nowPlayingQueueEntryVersion).toBe(newerEntryId);
    expect(resolver).not.toHaveBeenCalled();
    expect(getStream).toHaveBeenCalledTimes(2);
    expect(warn).not.toHaveBeenCalled();
  });
});

describe('Player playback attempt ownership', () => {
  it('keeps the newest play attempt for the same queue entry', async () => {
    const {getStream, player} = makeReadyPlayer();
    const song = makeSong('Same entry');
    const olderStream = makeTrackedStream();
    const newerStream = makeTrackedStream();
    const olderStreamStarted = makeDeferred<void>();
    const olderStreamResult = makeDeferred<Readable>();
    player.add(song);
    getStream
      .mockImplementationOnce(() => {
        olderStreamStarted.resolve(undefined);
        return olderStreamResult.promise;
      })
      .mockResolvedValueOnce(newerStream.stream);

    const olderPlay = player.play();
    await olderStreamStarted.promise;
    await player.play();
    const newerAudioPlayer = getPrivateState(player).audioPlayer;

    olderStreamResult.resolve(olderStream.stream);
    await olderPlay;

    const state = getPrivateState(player);
    expect(player.getCurrent()).toBe(song);
    expect(state.nowPlaying).toBe(song);
    expect(state.nowPlayingQueueEntryVersion).toBe(player.getCurrentQueueEntryId());
    expect(state.audioPlayer).toBe(newerAudioPlayer);
    expect(state.audioResource?.sourceStream).toBe(newerStream.stream);
    expect(olderStream.destroy).toHaveBeenCalledOnce();
  });
});

describe('Player same-URL entry identity', () => {
  it('exposes a distinct identity when a loop reuses the same song object as a new queue entry', () => {
    const player = new Player({} as never, GUILD_ID);
    const repeatedSong = makeSong('Looped entry');
    player.add(repeatedSong);
    const originalEntryIdentity = player.getCurrentQueueEntryId();

    player.add(repeatedSong);
    player.manualForward(1);

    expect(player.getCurrent()).toBe(repeatedSong);
    expect(originalEntryIdentity).not.toBeNull();
    expect(typeof originalEntryIdentity).toBe('number');
    expect(player.getCurrentQueueEntryId()).not.toBe(originalEntryIdentity);
  });

  it.each([
    ['duplicate', makeSong('Duplicate', {url: 'shared-video'})],
    ['split chapter', makeSong('Chapter two', {url: 'shared-video', offset: 30, length: 40})],
  ])('starts a different %s entry from zero instead of resuming the old audio resource', async (_name, nextSong) => {
    const {getStream, player} = makeReadyPlayer();
    const firstSong = makeSong('First entry', {url: 'shared-video', length: 30});
    player.add(firstSong);
    player.add(nextSong);

    await player.play();
    await vi.advanceTimersByTimeAsync(4_000);
    player.pause();
    const firstAudioPlayer = dependencyMocks.createAudioPlayer.mock.results[0].value as ReturnType<typeof makeAudioPlayer>;

    player.manualForward(1);
    await player.play();

    expect(player.getCurrent()).toBe(nextSong);
    expect(player.getPosition()).toBe(0);
    expect(firstAudioPlayer.unpause).not.toHaveBeenCalled();
    expect(dependencyMocks.createAudioPlayer).toHaveBeenCalledTimes(2);
    expect(getStream).toHaveBeenLastCalledWith(nextSong, {
      seek: nextSong.offset,
      to: nextSong.offset + nextSong.length,
    }, expect.objectContaining({song: nextSong}));
  });

  it('recreates a disconnected same-entry stream at its retained position', async () => {
    const {getStream, player} = makeReadyPlayer();
    const song = makeSong('Resume me', {url: 'same-entry'});
    player.add(song);

    await player.play();
    await vi.advanceTimersByTimeAsync(7_000);
    player.disconnect();
    player.voiceConnection = makeVoiceConnection() as never;

    await player.play();

    expect(player.getCurrent()).toBe(song);
    expect(player.getPosition()).toBe(7);
    expect(getStream).toHaveBeenLastCalledWith(song, {seek: 7, to: 100}, expect.objectContaining({song}));
  });

  it('treats the same song object queued twice as two different entries', async () => {
    const {getStream, player} = makeReadyPlayer();
    const repeatedSong = makeSong('Looped entry', {url: 'shared-object-video'});
    player.add(repeatedSong);
    player.add(repeatedSong);

    await player.play();
    await vi.advanceTimersByTimeAsync(4_000);
    player.pause();
    const firstAudioPlayer = dependencyMocks.createAudioPlayer.mock.results[0].value as ReturnType<typeof makeAudioPlayer>;

    player.manualForward(1);
    await player.play();

    expect(player.getPosition()).toBe(0);
    expect(firstAudioPlayer.unpause).not.toHaveBeenCalled();
    expect(dependencyMocks.createAudioPlayer).toHaveBeenCalledTimes(2);
    expect(getStream).toHaveBeenCalledTimes(2);
  });
});

describe('Player queue-finish timer state', () => {
  it('stops the position interval before becoming idle', async () => {
    const {player} = makeReadyPlayer();
    player.add(makeSong('Last song'));
    await player.play();
    await vi.advanceTimersByTimeAsync(3_000);
    expect(player.getPosition()).toBe(3);

    await getPrivateState(player).finishQueue();

    expect(player.status).toBe(STATUS.IDLE);
    expect(vi.getTimerCount()).toBe(0);
    await vi.advanceTimersByTimeAsync(3_000);
    expect(player.getPosition()).toBe(3);
  });
});

describe('Player playing-message updates', () => {
  it('refreshes a paused playback card immediately when the volume changes', async () => {
    const {player} = makeReadyPlayer();
    player.add(makeSong('Paused volume'));
    await player.play();
    player.pause();
    const displayedVolumes: number[] = [];
    const update = vi.fn(async () => {
      displayedVolumes.push(player.getVolume());
    });
    player.setPlayingMessageUpdater(update, 'message-id');

    player.setVolume(42);

    expect(update).toHaveBeenCalledOnce();
    expect(displayedVolumes).toEqual([42]);
    expect(player.status).toBe(STATUS.PAUSED);
    expect(vi.getTimerCount()).toBe(0);
  });

  it.each(['api', 'http', 'message'] as const)('does not log private webhook credentials from %s errors', async kind => {
    const player = new Player({} as never, GUILD_ID);
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    const token = 'private-interaction-token';
    const url = `https://discord.com/api/v10/webhooks/application/${token}/messages/@original`;
    const body = {files: [], body: {content: 'private request body'}};
    const error = kind === 'api'
      ? new DiscordAPIError({code: 50035, message: 'Invalid Form Body'}, 50035, 400, 'PATCH', url, body)
      : kind === 'http'
        ? new HTTPError('Internal Server Error', 500, 'PATCH', url, body)
        : new Error(`Request failed: ${url}`);
    player.setPlayingMessageUpdater(async () => { throw error; }, 'message');

    player.refreshPlayingMessage();
    await vi.runAllTimersAsync();

    expect(warn).toHaveBeenCalledOnce();
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('Could not update playing message for guild'));
    expect(inspect(warn.mock.calls)).not.toContain(token);
    expect(inspect(warn.mock.calls)).not.toContain('private request body');
    expect(player.isPlayingMessage('message')).toBe(false);
  });

  it('disables controls immediately and serializes the terminal edit after a pending refresh', async () => {
    const player = new Player({} as never, GUILD_ID);
    const pendingEdit = makeDeferred<void>();
    const update = vi.fn().mockImplementationOnce(() => pendingEdit.promise).mockResolvedValue(undefined);
    player.setPlayingMessageUpdater(update, 'message-id');
    player.refreshPlayingMessage();
    player.refreshPlayingMessage();
    player.stop();

    expect(player.isPlayingMessage('message-id')).toBe(false);
    expect(update).toHaveBeenCalledOnce();
    pendingEdit.resolve(undefined);
    await vi.runAllTimersAsync();

    expect(update.mock.calls).toEqual([[undefined], ['stopped']]);
    player.refreshPlayingMessage();
    expect(update).toHaveBeenCalledTimes(2);
  });

  it('keeps a new response active when an older response edit fails', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    const player = new Player({} as never, GUILD_ID);
    const pendingEdit = makeDeferred<void>();
    player.setPlayingMessageUpdater(() => pendingEdit.promise, 'old-message');
    player.refreshPlayingMessage();
    const update = vi.fn().mockResolvedValue(undefined);
    player.setPlayingMessageUpdater(update, 'new-message');
    player.refreshPlayingMessage();
    pendingEdit.reject(new Error('Old message deleted'));
    await vi.runAllTimersAsync();

    expect(player.isPlayingMessage('new-message')).toBe(true);
    expect(update).toHaveBeenCalledOnce();
  });

  it('finishes the old response after replacement without blocking or retiring the new response', async () => {
    const player = new Player({} as never, GUILD_ID);
    const progressEdit = makeDeferred<void>();
    const terminalEdit = makeDeferred<void>();
    const oldUpdate = vi.fn()
      .mockImplementationOnce(() => progressEdit.promise)
      .mockImplementationOnce(() => terminalEdit.promise);
    player.setPlayingMessageUpdater(oldUpdate, 'old-message');
    player.refreshPlayingMessage();
    player.stop();

    const newUpdate = vi.fn().mockResolvedValue(undefined);
    player.setPlayingMessageUpdater(newUpdate, 'new-message');
    player.refreshPlayingMessage();

    expect(newUpdate).toHaveBeenCalledOnce();
    expect(oldUpdate.mock.calls).toEqual([[undefined]]);
    expect(player.isPlayingMessage('old-message')).toBe(false);
    expect(player.isPlayingMessage('new-message')).toBe(true);

    progressEdit.resolve(undefined);
    await vi.runAllTimersAsync();

    expect(oldUpdate.mock.calls).toEqual([[undefined], ['stopped']]);
    expect(newUpdate).toHaveBeenCalledOnce();
    expect(player.isPlayingMessage('new-message')).toBe(true);

    terminalEdit.resolve(undefined);
    await vi.runAllTimersAsync();
    player.refreshPlayingMessage();

    expect(player.isPlayingMessage('new-message')).toBe(true);
    expect(oldUpdate).toHaveBeenCalledTimes(2);
    expect(newUpdate).toHaveBeenCalledTimes(2);
  });

  it('discards queued progress for a superseded response', async () => {
    const player = new Player({} as never, GUILD_ID);
    const progressEdit = makeDeferred<void>();
    const oldUpdate = vi.fn().mockReturnValue(progressEdit.promise);
    player.setPlayingMessageUpdater(oldUpdate, 'old-message');
    player.refreshPlayingMessage();
    player.refreshPlayingMessage();

    const newUpdate = vi.fn().mockResolvedValue(undefined);
    player.setPlayingMessageUpdater(newUpdate, 'new-message');
    player.refreshPlayingMessage();
    progressEdit.resolve(undefined);
    await vi.runAllTimersAsync();

    expect(oldUpdate).toHaveBeenCalledOnce();
    expect(newUpdate).toHaveBeenCalledOnce();
    expect(player.isPlayingMessage('new-message')).toBe(true);
  });

  it('does not retire the new response when old terminal cleanup fails', async () => {
    vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    const player = new Player({} as never, GUILD_ID);
    const terminalEdit = makeDeferred<void>();
    player.setPlayingMessageUpdater(() => terminalEdit.promise, 'old-message');
    player.stop();

    const newUpdate = vi.fn().mockResolvedValue(undefined);
    player.setPlayingMessageUpdater(newUpdate, 'new-message');
    terminalEdit.reject(new Error('Old response deleted'));
    await vi.runAllTimersAsync();
    player.refreshPlayingMessage();

    expect(player.isPlayingMessage('new-message')).toBe(true);
    expect(newUpdate).toHaveBeenCalledOnce();
  });

  it('tracks the current public response and retires it after a terminal update', async () => {
    const player = new Player({} as never, GUILD_ID);
    const updatePlayingMessage = vi.fn().mockResolvedValue(undefined);
    player.setPlayingMessageUpdater(updatePlayingMessage, 'playing-message-id');

    expect(player.isPlayingMessage('playing-message-id')).toBe(true);
    player.stop();
    await vi.runAllTimersAsync();

    expect(updatePlayingMessage).toHaveBeenCalledWith('stopped');
    expect(player.isPlayingMessage('playing-message-id')).toBe(false);
  });

  it('refreshes the playing message every five seconds of playback', async () => {
    const {player} = makeReadyPlayer();
    player.add(makeSong('Timed song'));
    await player.play();
    const updatePlayingMessage = vi.fn().mockResolvedValue(undefined);
    player.setPlayingMessageUpdater(updatePlayingMessage);

    await vi.advanceTimersByTimeAsync(4_999);
    expect(updatePlayingMessage).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(1);
    expect(updatePlayingMessage).toHaveBeenCalledOnce();
    expect(player.getPosition()).toBe(5);

    await vi.advanceTimersByTimeAsync(5_000);
    expect(updatePlayingMessage).toHaveBeenCalledTimes(2);
    expect(player.getPosition()).toBe(10);
  });

  it('uses the configured playing-message refresh interval', async () => {
    const player = new Player({} as never, GUILD_ID, undefined, 2);
    const voiceConnection = makeVoiceConnection();
    player.voiceConnection = voiceConnection as never;
    Object.assign(player, {getStream: vi.fn().mockResolvedValue(Readable.from([]))});
    player.add(makeSong('Configurable cadence'));
    await player.play();
    const updatePlayingMessage = vi.fn().mockResolvedValue(undefined);
    player.setPlayingMessageUpdater(updatePlayingMessage);

    await vi.advanceTimersByTimeAsync(1_999);
    expect(updatePlayingMessage).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(1);
    expect(updatePlayingMessage).toHaveBeenCalledOnce();
  });

  it('refreshes the playing message after shuffle and natural song completion', async () => {
    const {player} = makeReadyPlayer();
    const current = makeSong('Current');
    const upcoming = makeSong('Upcoming');
    player.add(current);
    player.add(upcoming);
    await player.play();
    const updatePlayingMessage = vi.fn().mockResolvedValue(undefined);
    player.setPlayingMessageUpdater(updatePlayingMessage);

    player.shuffle();
    expect(updatePlayingMessage).toHaveBeenCalledOnce();

    await getPrivateState(player).onAudioPlayerIdle({}, {status: 'idle'});
    expect(player.getCurrent()).toBe(upcoming);
    expect(player.getQueue()).toEqual([]);
    expect(updatePlayingMessage).toHaveBeenCalledTimes(2);
  });
});

describe('Player shuffle deduplication', () => {
  it('removes repeat tracks without changing history, the current entry, or distinct chapters and sources', () => {
    const player = new Player({} as never, GUILD_ID);
    const history = makeSong('History');
    const current = makeSong('Current');
    const upcoming = makeSong('Upcoming');
    const chapter = {...upcoming, offset: 30};
    const firstChapter = {...upcoming, length: 30};
    const otherSource = {...upcoming, source: MediaSource.HLS};
    for (const song of [history, current, {...history}, {...current}, upcoming,
      {...upcoming, title: 'Different title', requestedBy: 'another-user'}, chapter, firstChapter, otherSource]) {
      player.add(song);
    }

    player.manualForward(1);
    const entryId = player.getCurrentQueueEntryId();
    player.shuffle();

    expect(player.getCurrent()).toBe(current);
    expect(player.getCurrentQueueEntryId()).toBe(entryId);
    expect(player.getQueue()).toHaveLength(4);
    expect(player.getQueue()).toEqual(expect.arrayContaining([upcoming, chapter, firstChapter, otherSource]));
    expect((player as unknown as {queue: QueuedSong[]}).queue.slice(0, 2)).toEqual([history, current]);

    player.shuffle();
    expect(player.getQueue()).toHaveLength(4);
  });

  it('allows the upcoming queue to become empty when every track is a repeat', () => {
    const player = new Player({} as never, GUILD_ID);
    const current = makeSong('Current');
    player.add(current);
    player.add({...current});

    player.shuffle();

    expect(player.getCurrent()).toBe(current);
    expect(player.getQueue()).toEqual([]);
  });
});

describe('Player voice ducking', () => {
  it('stores a manual session volume once across overlapping speakers and restores it after the last speaker', () => {
    const player = new Player({} as never, GUILD_ID);
    const {handlers, setAudioVolume} = installVoiceActivityFakes(player);
    player.setVolume(35);

    handlers.get('start')!('speaker-one');
    handlers.get('start')!('speaker-two');
    handlers.get('end')!('speaker-one');
    handlers.get('end')!('speaker-two');

    expect(setAudioVolume.mock.calls.map(([level]) => level)).toEqual([
      0.35,
      0.2,
      0.2,
      0.2,
      0.35,
    ]);
    expect(player.getVolume()).toBe(35);
  });

  it('applies the ducking target to a new audio resource while a speaker remains active', () => {
    const player = new Player({} as never, GUILD_ID);
    const {handlers} = installVoiceActivityFakes(player);
    player.setVolume(35);
    handlers.get('start')!('speaker-one');
    const nextResourceVolume = vi.fn();

    getPrivateState(player).playAudioPlayerResource({
      volume: {setVolume: nextResourceVolume},
    });

    expect(nextResourceVolume).toHaveBeenLastCalledWith(0.2);
  });

  it('clears ducking state on disconnect so the next session can establish and restore its own volume', () => {
    const player = new Player({} as never, GUILD_ID);
    const firstSession = installVoiceActivityFakes(player);
    player.setVolume(35);
    firstSession.handlers.get('start')!('speaker-one');

    player.disconnect();

    expect(player.getVolume()).toBe(35);
    const secondSession = installVoiceActivityFakes(player);
    player.setVolume(70);
    expect(secondSession.setAudioVolume).toHaveBeenLastCalledWith(0.7);
    secondSession.handlers.get('start')!('speaker-one');
    secondSession.handlers.get('end')!('speaker-one');
    expect(secondSession.setAudioVolume).toHaveBeenLastCalledWith(0.7);
    expect(player.getVolume()).toBe(70);
  });

  it('ignores a late end callback from a disconnected session while the new session remains ducked', () => {
    const player = new Player({} as never, GUILD_ID);
    const firstSession = installVoiceActivityFakes(player);
    player.setVolume(35);
    firstSession.handlers.get('start')!('speaker-one');
    player.disconnect();

    const secondSession = installVoiceActivityFakes(player);
    player.setVolume(70);
    secondSession.handlers.get('start')!('speaker-one');
    const secondSessionCallCount = secondSession.setAudioVolume.mock.calls.length;

    firstSession.handlers.get('end')!('speaker-one');

    expect(player.getVolume()).toBe(20);
    expect(secondSession.setAudioVolume).toHaveBeenCalledTimes(secondSessionCallCount);
  });

  it('ignores a late start callback from a disconnected session after the new session becomes quiet', () => {
    const player = new Player({} as never, GUILD_ID);
    const firstSession = installVoiceActivityFakes(player);
    player.setVolume(35);
    firstSession.handlers.get('start')!('speaker-one');
    player.disconnect();

    const secondSession = installVoiceActivityFakes(player);
    player.setVolume(70);
    const secondSessionCallCount = secondSession.setAudioVolume.mock.calls.length;

    firstSession.handlers.get('start')!('speaker-one');

    expect(player.getVolume()).toBe(70);
    expect(secondSession.setAudioVolume).toHaveBeenCalledTimes(secondSessionCallCount);
  });

  it('restores volume when a recorded speaker leaves before their end event', () => {
    const player = new Player({} as never, GUILD_ID);
    const {handlers, members, setAudioVolume} = installVoiceActivityFakes(player);
    player.setVolume(35);
    handlers.get('start')!('speaker-one');
    members.delete('speaker-one');

    handlers.get('end')!('speaker-one');

    expect(setAudioVolume).toHaveBeenLastCalledWith(0.35);
    expect(player.getVolume()).toBe(35);
  });
});

describe('Player age-restricted fallback preservation', () => {
  it('still replaces an age-restricted entry with its audio fallback', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    const fallback = makeSong('Fallback audio', {url: 'fallback-id'});
    const resolver = vi.fn().mockResolvedValue(fallback);
    const {getStream, player} = makeReadyPlayer(resolver);
    const original = makeSong('Age restricted', {
      url: 'restricted-id',
      playlist: {title: 'Requested playlist', source: 'playlist-id'},
    });
    player.add(original);
    getStream
      .mockRejectedValueOnce(new YtDlpMediaUnavailableError('sign in to confirm your age', 'age-restricted'))
      .mockResolvedValueOnce(Readable.from([]));

    await player.play();

    expect(resolver).toHaveBeenCalledWith(original);
    expect(player.getCurrent()).toMatchObject({
      url: 'fallback-id',
      playlist: original.playlist,
      addedInChannelId: original.addedInChannelId,
      requestedBy: original.requestedBy,
    });
    expect(player.status).toBe(STATUS.PLAYING);
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('Trying audio fallback'));
  });

  it('does not apply a slow fallback to a later loop entry that reuses the same song object', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    const fallback = makeSong('Fallback audio', {url: 'fallback-id'});
    const fallbackStarted = makeDeferred<void>();
    const fallbackResult = makeDeferred<SongMetadata | null>();
    const resolver = vi.fn().mockImplementation(() => {
      fallbackStarted.resolve(undefined);
      return fallbackResult.promise;
    });
    const {getStream, player} = makeReadyPlayer(resolver);
    const loopedSong = makeSong('Age restricted', {url: 'restricted-id'});
    player.add(loopedSong);
    player.add(loopedSong);
    const firstEntryId = player.getCurrentQueueEntryId();
    getStream
      .mockRejectedValueOnce(new YtDlpMediaUnavailableError('sign in to confirm your age', 'age-restricted'))
      .mockResolvedValueOnce(Readable.from([]));

    const firstEntryPlay = player.play();
    await fallbackStarted.promise;
    player.manualForward(1);
    const loopedEntryId = player.getCurrentQueueEntryId();
    expect(loopedEntryId).not.toBe(firstEntryId);

    fallbackResult.resolve(fallback);
    await firstEntryPlay;

    const state = getPrivateState(player);
    expect(player.getCurrent()).toBe(loopedSong);
    expect(player.getCurrentQueueEntryId()).toBe(loopedEntryId);
    expect(state.currentQueueEntryVersion).toBe(loopedEntryId);
    expect(player.status).toBe(STATUS.PAUSED);
    expect(state.nowPlaying).toBeNull();
    expect(state.nowPlayingQueueEntryVersion).toBeNull();
    expect(state.audioPlayer).toBeNull();
    expect(getStream).toHaveBeenCalledOnce();
    expect(warn).not.toHaveBeenCalled();
  });

  it('rechecks ownership after an unusable fallback resolves before advancing', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    let newerForward: Promise<void> | undefined;
    let player: Player;
    const unusableFallback = makeSong('Unusable fallback');
    Object.defineProperty(unusableFallback, 'source', {
      get: () => {
        queueMicrotask(() => {
          newerForward = player.forward(1);
        });

        return MediaSource.HLS;
      },
    });
    const resolver = vi.fn().mockResolvedValue(unusableFallback);
    const readyPlayer = makeReadyPlayer(resolver);
    player = readyPlayer.player;
    const restricted = makeSong('Age restricted', {url: 'restricted-id'});
    const newerEntry = makeSong('Newer entry');
    player.add(restricted);
    player.add(newerEntry);
    readyPlayer.getStream.mockRejectedValueOnce(
      new YtDlpMediaUnavailableError('sign in to confirm your age', 'age-restricted'),
    );

    await expect(player.play()).resolves.toBeUndefined();
    await newerForward;

    expect(player.getCurrent()).toBe(newerEntry);
    expect(player.status).toBe(STATUS.PAUSED);
    expect(player.getQueue()).toEqual([]);
    expect(readyPlayer.getStream).toHaveBeenCalledOnce();
    expect(warn).not.toHaveBeenCalled();
  });
});

describe('graphical progress bar', () => {
  it.each([
    [0, true, false],
    [1, false, true],
  ])('shows exactly one blue slider knob at progress %s', (progress, startsWithKnob, endsWithKnob) => {
    const progressBar = getProgressBar(91, progress);
    const characters = [...progressBar];

    expect(characters.filter(character => character === '🔘')).toHaveLength(1);
    expect(progressBar.startsWith('🔘')).toBe(startsWithKnob);
    expect(progressBar.endsWith('🔘')).toBe(endsWithKnob);
    expect(characters.filter(character => character === '\u200A')).toHaveLength(90);
  });

  it('uses a continuous Markdown rail around the knob', () => {
    const railUnit = '\u200A';
    const joiner = '\u2060';

    expect(getProgressBar(5, 0.4)).toBe(`~~${joiner}${railUnit.repeat(2)}${joiner}~~🔘~~${joiner}${railUnit.repeat(2)}${joiner}~~`);
  });

  it('advances on every default refresh interval for a typical song', () => {
    const duration = 7.5 * 60;
    const interval = DEFAULT_PLAYING_MESSAGE_UPDATE_INTERVAL_SECONDS;

    for (let position = 0; position < duration; position += interval) {
      expect(getProgressBar(91, (position + interval) / duration))
        .not.toBe(getProgressBar(91, position / duration));
    }
  });
});

describe('confirmed Playing and wait ownership', () => {
  const flush = async () => {
    for (let i = 0; i < 40; i++) {
      // eslint-disable-next-line no-await-in-loop
      await Promise.resolve();
    }
  };

  const holdPlaying = () => {
    const gate = makeDeferred<void>();
    void gate.promise.catch(() => undefined);
    dependencyMocks.entersState.mockImplementation(async (_target: object, state: string) => state === 'playing' ? gate.promise : undefined);
    return gate;
  };

  it.each(['initial', 'seek', 'resume'])('keeps %s pending and position frozen until Playing', async phase => {
    const {player} = makeReadyPlayer();
    player.add(makeSong('A'));
    if (phase !== 'initial') {
      await player.play();
      await vi.advanceTimersByTimeAsync(3_000);
    }

    if (phase === 'resume') {
      player.pause();
    }

    const position = player.getPosition();
    const gate = holdPlaying();
    const pending = phase === 'seek' ? player.seek(12) : player.play();
    await flush();
    expect(dependencyMocks.entersState).toHaveBeenCalledWith(getPrivateState(player).audioPlayer, 'playing', expect.any(AbortSignal));
    expect(player.status).toBe(STATUS.PAUSED);
    expect(player.isPlaybackStarting()).toBe(true);
    await vi.advanceTimersByTimeAsync(2_000);
    expect(player.getPosition()).toBe(position);
    gate.resolve(undefined);
    await pending;
    expect(player.status).toBe(STATUS.PLAYING);
    expect(player.isPlaybackStarting()).toBe(false);
    expect(player.getPosition()).toBe(phase === 'seek' ? 12 : position);
  });

  it.each(['initial', 'seek', 'resume'])('reports an owned %s timeout, cleans up, and permits retry', async phase => {
    const {player} = makeReadyPlayer();
    player.add(makeSong('A'));
    if (phase !== 'initial') {
      await player.play();
      await vi.advanceTimersByTimeAsync(3_000);
    }

    if (phase === 'resume') {
      player.pause();
    }

    const position = player.getPosition();
    const gate = holdPlaying();
    const pending = phase === 'seek' ? player.seek(12) : player.play();
    const rejection = expect(pending).rejects.toMatchObject({name: 'AbortError'});
    await flush();
    await vi.advanceTimersByTimeAsync(15_000);
    gate.reject(Object.assign(new Error('The operation was aborted'), {name: 'AbortError'}));
    await rejection;
    expect(player.status).toBe(STATUS.PAUSED);
    expect(player.getPosition()).toBe(position);
    expect(getPrivateState(player).audioPlayer).toBeNull();
    expect(getPrivateState(player).audioResource).toBeNull();
    dependencyMocks.entersState.mockResolvedValue(undefined);
    await player.play();
    expect(player.status).toBe(STATUS.PLAYING);
  });

  it.each([false, true])('does not mutate B or report an error when A wait settles (reject=%s)', async reject => {
    const {player, getStream} = makeReadyPlayer();
    const first = makeTrackedStream();
    const second = makeTrackedStream();
    getStream.mockResolvedValueOnce(first.stream).mockResolvedValueOnce(second.stream);
    player.add(makeSong('A'));
    player.add(makeSong('B'));
    const gate = holdPlaying();
    const old = player.play();
    await flush();
    const oldAudio = getPrivateState(player).audioPlayer;
    player.manualForward(1);
    dependencyMocks.entersState.mockResolvedValue(undefined);
    await player.play();
    await vi.advanceTimersByTimeAsync(1_000);
    const audio = getPrivateState(player).audioPlayer;
    const resource = getPrivateState(player).audioResource;
    const handleError = vi.spyOn(player as never, 'handlePlaybackError');
    if (reject) {
      gate.reject(new Error('stale wait failure'));
    } else {
      gate.resolve(undefined);
    }

    await expect(old).resolves.toBeUndefined();
    expect(player.getCurrent()?.title).toBe('B');
    expect(player.status).toBe(STATUS.PLAYING);
    expect(player.getPosition()).toBe(1);
    expect(getPrivateState(player).audioPlayer).toBe(audio);
    expect(getPrivateState(player).audioResource).toBe(resource);
    expect(second.stream.destroyed).toBe(false);
    expect(first.stream.destroyed).toBe(true);
    expect(oldAudio?.stop).toHaveBeenCalled();
    expect(handleError).not.toHaveBeenCalled();
  });

  it.each([false, true])('preserves a newer resume on the same audio player (reject=%s)', async reject => {
    const {player, getStream} = makeReadyPlayer();
    player.add(makeSong('A'));
    await player.play();
    player.pause();
    const audio = getPrivateState(player).audioPlayer;
    const gate = holdPlaying();
    const old = player.play();
    await flush();
    player.pause();
    dependencyMocks.entersState.mockResolvedValue(undefined);
    await player.play();
    if (reject) {
      gate.reject(new Error('old resume timeout'));
    } else {
      gate.resolve(undefined);
    }

    await expect(old).resolves.toBeUndefined();
    expect(getPrivateState(player).audioPlayer).toBe(audio);
    expect(player.status).toBe(STATUS.PLAYING);
    expect(audio?.stop).not.toHaveBeenCalled();
    expect(getStream).toHaveBeenCalledOnce();
  });

  it('allows pause to cancel initial extraction without starting an audio player', async () => {
    const {player, getStream} = makeReadyPlayer();
    player.add(makeSong('A'));
    const extraction = makeDeferred<Readable>();
    getStream.mockReturnValueOnce(extraction.promise);
    const pending = player.play();
    await flush();
    expect(() => {
      player.pause();
    }).not.toThrow();
    const {stream} = makeTrackedStream();
    extraction.resolve(stream);
    await pending;
    expect(stream.destroyed).toBe(true);
    expect(dependencyMocks.createAudioPlayer).not.toHaveBeenCalled();
    expect(player.status).toBe(STATUS.PAUSED);
  });

  it('keeps a pause during initial Playing wait paused after late success', async () => {
    const {player} = makeReadyPlayer();
    player.add(makeSong('A'));
    const gate = holdPlaying();
    const pending = player.play();
    await flush();
    player.pause();
    gate.resolve(undefined);
    await pending;
    expect(player.status).toBe(STATUS.PAUSED);
    expect(player.getPosition()).toBe(0);
  });

  it.each([false, true])('keeps disconnect final after a pending wait without reporting it (reject=%s)', async reject => {
    const {player, getStream} = makeReadyPlayer();
    player.add(makeSong('A'));
    const {stream} = makeTrackedStream();
    getStream.mockResolvedValueOnce(stream);
    const gate = holdPlaying();
    const old = player.play();
    await flush();
    player.disconnect();
    if (reject) {
      gate.reject(new Error('old disconnected wait'));
    } else {
      gate.resolve(undefined);
    }

    await expect(old).resolves.toBeUndefined();
    expect(player.voiceConnection).toBeNull();
    expect(getPrivateState(player).audioPlayer).toBeNull();
    expect(stream.destroyed).toBe(true);
    expect(player.status).toBe(STATUS.PAUSED);
  });

  it('does not report a stale extraction failure after pause', async () => {
    const {player, getStream} = makeReadyPlayer();
    player.add(makeSong('A'));
    const extraction = makeDeferred<Readable>();
    getStream.mockReturnValueOnce(extraction.promise);
    const pending = player.play();
    await flush();
    player.pause();
    extraction.reject(new Error('late backend failure'));
    await expect(pending).resolves.toBeUndefined();
    expect(player.status).toBe(STATUS.PAUSED);
  });

  it('keeps a seek requested during startup playing instead of preserving the startup pause', async () => {
    const {player, getStream} = makeReadyPlayer();
    player.add(makeSong('A'));
    const gate = holdPlaying();
    const starting = player.play();
    await flush();
    expect(player.status).toBe(STATUS.PAUSED);
    dependencyMocks.entersState.mockResolvedValue(undefined);
    await player.seek(10, {preservePausedState: true});
    gate.resolve(undefined);
    await starting;
    expect(player.status).toBe(STATUS.PLAYING);
    expect(player.getPosition()).toBe(10);
    expect(getStream).toHaveBeenLastCalledWith(expect.objectContaining({title: 'A'}), {seek: 10, to: 100}, expect.anything());
  });
});

describe('track changes while playback is starting', () => {
  it('starts the newer back destination while an older stream is still pending', async () => {
    const {player, getStream} = makeReadyPlayer();
    player.add(makeSong('A'));
    player.add(makeSong('B'));
    player.add(makeSong('C'));
    player.manualForward(2);
    await player.play();
    const entered = makeDeferred<void>();
    const slow = makeDeferred<Readable>();
    getStream.mockImplementationOnce(async () => {
      entered.resolve(undefined);
      return slow.promise;
    });
    const old = player.back();
    await entered.promise;
    await player.back();
    const stale = makeTrackedStream();
    slow.resolve(stale.stream);
    await old;
    expect(player.getCurrent()?.title).toBe('A');
    expect(player.status).toBe(STATUS.PLAYING);
    expect(stale.stream.destroyed).toBe(true);
  });

  it('starts the newer forward destination while an older stream is still pending', async () => {
    const {player, getStream} = makeReadyPlayer();
    player.add(makeSong('A'));
    player.add(makeSong('B'));
    player.add(makeSong('C'));
    await player.play();
    const entered = makeDeferred<void>();
    const slow = makeDeferred<Readable>();
    getStream.mockImplementationOnce(async () => {
      entered.resolve(undefined);
      return slow.promise;
    });
    const old = player.forward(1);
    await entered.promise;
    await player.forward(1);
    const stale = makeTrackedStream();
    slow.resolve(stale.stream);
    await old;
    expect(player.getCurrent()?.title).toBe('C');
    expect(player.status).toBe(STATUS.PLAYING);
    expect(stale.stream.destroyed).toBe(true);
  });
});

describe('pause and voice readiness during startup', () => {
  const flush = async () => {
    for (let i = 0; i < 40; i++) {
      // eslint-disable-next-line no-await-in-loop
      await Promise.resolve();
    }
  };

  const holdVoiceReady = () => {
    const gate = makeDeferred<void>();
    void gate.promise.catch(() => undefined);
    dependencyMocks.entersState.mockImplementation(async (_target: object, state: string) => state === 'ready' ? gate.promise : undefined);
    return gate;
  };

  it('discards an AutoPaused resource on pause so it cannot resume itself after a voice reconnect', async () => {
    const {player} = makeReadyPlayer();
    player.add(makeSong('A'));
    await player.play();
    const audio = getPrivateState(player).audioPlayer!;
    audio.state.status = 'autopaused';
    player.pause();
    expect(audio.pause).not.toHaveBeenCalled();
    expect(audio.stop).toHaveBeenCalledWith(true);
    expect(getPrivateState(player).audioPlayer).toBeNull();
    expect(player.status).toBe(STATUS.PAUSED);
  });

  it('does not treat a paused seek waiting for voice as starting playback', async () => {
    const {player, getStream} = makeReadyPlayer();
    player.add(makeSong('A'));
    player.add(makeSong('B'));
    await player.play();
    player.pause();
    const gate = holdVoiceReady();
    const seeking = player.seek(20, {preservePausedState: true});
    await flush();
    expect(player.isPlaybackStarting()).toBe(false);
    await player.forward(1);
    gate.resolve(undefined);
    await seeking;
    expect(player.getCurrent()?.title).toBe('B');
    expect(player.status).toBe(STATUS.PAUSED);
    expect(getStream).toHaveBeenCalledOnce();
  });

  it.each(['play', 'seek'] as const)('does not report a voice readiness failure from a replaced %s', async action => {
    const {player} = makeReadyPlayer();
    player.add(makeSong('A'));
    if (action === 'seek') {
      await player.play();
    }

    const gate = holdVoiceReady();
    const pending = action === 'seek' ? player.seek(20) : player.play();
    await flush();
    player.pause();
    gate.reject(new Error('voice readiness timed out'));
    await expect(pending).resolves.toBeUndefined();
    expect(player.status).toBe(STATUS.PAUSED);
  });

  it('still reports a voice readiness failure for the current attempt', async () => {
    const {player} = makeReadyPlayer();
    player.add(makeSong('A'));
    const gate = holdVoiceReady();
    const pending = player.play();
    const rejection = expect(pending).rejects.toThrow('voice readiness timed out');
    await flush();
    gate.reject(new Error('voice readiness timed out'));
    await rejection;
  });
});

describe('live playback protection', () => {
  it('rejects a known live seek without pausing the current playback', async () => {
    const {player, getStream} = makeReadyPlayer();
    player.add(makeSong('Live', {isLive: true, length: 1200}));
    await player.play();
    await expect(player.seek(20)).rejects.toThrow('Seeking is not supported for livestreams.');
    expect(player.status).toBe(STATUS.PLAYING);
    expect(getStream).toHaveBeenCalledOnce();
    expect(dependencyMocks.createAudioPlayer).toHaveBeenCalledWith({behaviors: {maxMissedFrames: 500}});
  });

  it('keeps the short missed-frame limit for VOD', async () => {
    const {player} = makeReadyPlayer();
    player.add(makeSong('VOD'));
    await player.play();
    expect(dependencyMocks.createAudioPlayer).toHaveBeenCalledWith({behaviors: {maxMissedFrames: 50}});
  });

  it.each(['song', 'queue'])('does not %s-loop a live entry when it goes Idle', async loop => {
    const {player, getStream} = makeReadyPlayer();
    const live = makeSong('Live', {isLive: true});
    player.add(live);
    await player.play();
    player.loopCurrentSong = loop === 'song';
    player.loopCurrentQueue = loop === 'queue';
    await getPrivateState(player).onAudioPlayerIdle({status: 'playing'}, {status: 'idle'});
    expect(getStream).toHaveBeenCalledOnce();
    expect(player.getQueue()).toEqual([]);
    expect(player.status).toBe(STATUS.IDLE);
  });
});
