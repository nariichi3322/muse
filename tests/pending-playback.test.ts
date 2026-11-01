import 'reflect-metadata';
import {Readable} from 'node:stream';
import {EventEmitter} from 'node:events';
import {createAudioResource, StreamType} from '@discordjs/voice';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';

const mocks = vi.hoisted(() => ({execa: vi.fn(), join: vi.fn()}));
vi.mock('@discordjs/voice', async importOriginal => ({...await importOriginal<typeof import('@discordjs/voice')>(), joinVoiceChannel: mocks.join}));
vi.mock('execa', () => ({execa: mocks.execa}));
vi.mock('../src/services/file-cache.js', () => ({default: class {}}));
vi.mock('../src/utils/get-guild-settings.js', () => ({getGuildSettings: vi.fn(async () => ({secondsToWaitAfterQueueEmpties: 30, autoAnnounceNextSong: false}))}));
vi.mock('../src/utils/build-embed.js', () => ({buildPlayingMessageEmbed: vi.fn()}));
import Player, {MediaSource, STATUS} from '../src/services/player.js';
import {getYouTubeMediaSource, YtDlpMediaUnavailableError} from '../src/utils/yt-dlp.js';

const cleanup: Array<() => void> = [];
const song = (isLive = false, url = 'abcdefghijk') => ({title: 'Track', artist: 'Artist', url, length: 1200, offset: 0, isLive, source: MediaSource.Youtube, playlist: null, thumbnailUrl: null, addedInChannelId: 'text', requestedBy: 'user'});
const makePlayer = (options: {live?: boolean; buffered?: boolean; resolver?: any} = {}) => {
  const player = new Player({} as never, 'review-guild', options.resolver);
  const input = new Readable({objectMode: true, read() {}});
  const connection = {state: {status: 'ready'}, destroy: vi.fn(), setSpeaking: vi.fn(), prepareAudioPacket: vi.fn(), dispatchAudio: vi.fn(), subscribe(audio: any) {return audio.subscribe(connection);}};
  player.voiceConnection = connection as never;
  const getStream = vi.fn(async () => input);
  Object.assign(player, {getStream, createAudioStream: (stream: Readable) => createAudioResource(stream, {inputType: StreamType.Opus, silencePaddingFrames: 0})});
  player.add(song(options.live));
  if (options.buffered !== false) input.push(Buffer.from([0xf8, 0xff, 0xfe]));
  cleanup.push(() => {player.disconnect(); input.destroy();});
  return {player, input, getStream, connection, state: player as any};
};
beforeEach(() => {
  vi.useFakeTimers();
  mocks.execa.mockReset();
  vi.spyOn(console, 'info').mockImplementation(() => {});
  vi.spyOn(console, 'warn').mockImplementation(() => {});
  vi.spyOn(console, 'error').mockImplementation(() => {});
});
afterEach(() => {for (const close of cleanup.splice(0)) close(); vi.clearAllTimers(); vi.useRealTimers(); vi.restoreAllMocks();});

describe('playback log privacy', () => {
  it('logs only safe media identifiers during age-restricted fallback', async () => {
    const resolver = vi.fn(async () => song(false, 'https://youtube.invalid/watch?sig=fallback-secret'));
    const {player, getStream} = makePlayer({resolver});
    getStream.mockRejectedValueOnce(new YtDlpMediaUnavailableError('Sign in to confirm your age', 'age-restricted'));
    await player.play();
    expect(player.status).toBe(STATUS.PLAYING);
    expect(JSON.stringify(vi.mocked(console.warn).mock.calls)).not.toContain('fallback-secret');
  });

  it('unavailable extraction errors do not bypass playback redaction', async () => {
    mocks.execa.mockRejectedValue({stderr: 'ERROR: Video unavailable https://media.invalid/audio?sig=review-secret\nAuthorization: Bearer review-credential'});
    const {player, getStream} = makePlayer();
    getStream.mockImplementationOnce(async () => {
      await getYouTubeMediaSource('abcdefghijk');
      throw new Error('unreachable');
    });
    await player.play();
    const output = JSON.stringify(vi.mocked(console.warn).mock.calls);
    expect(output).not.toContain('review-secret');
    expect(output).not.toContain('review-credential');
  });
});

describe('voice connection error privacy', () => {
  it('logs bounded sanitized text without external Error properties', async () => {
    const connection = Object.assign(new EventEmitter(), {state: {status: 'ready'}, destroy: vi.fn(), receiver: {speaking: new EventEmitter()}});
    mocks.join.mockReturnValue(connection);
    const player = new Player({} as never, 'review-guild');
    await player.connect({id: 'channel', guild: {id: 'review-guild', voiceAdapterCreator: {}}} as never);
    connection.emit('error', Object.assign(new Error('WebSocket failed https://voice.invalid/?token=voice-url-secret Authorization: Bearer voice-header-secret'), {token: 'voice-property-secret'}));
    const output = JSON.stringify(vi.mocked(console.error).mock.calls);
    for (const secret of ['voice-url-secret', 'voice-header-secret', 'voice-property-secret']) {
      expect(output).not.toContain(secret);
    }

    expect(vi.mocked(console.error).mock.calls[0][1]).toBeTypeOf('string');
    connection.emit('error', new Error('x'.repeat(900)));
    expect(String(vi.mocked(console.error).mock.calls.at(-1)![1]).length).toBeLessThanOrEqual(500);
    player.disconnect();
  });
});
