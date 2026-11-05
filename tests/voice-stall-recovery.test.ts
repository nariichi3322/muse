import {EventEmitter} from 'node:events';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';

const mocks = vi.hoisted(() => ({joinVoiceChannel: vi.fn()}));

vi.mock('@discordjs/voice', async importOriginal => ({
  ...await importOriginal<typeof import('@discordjs/voice')>(),
  entersState: vi.fn(async (connection: {state: {status: string}}, status: string) => {
    if (connection.state.status !== status) {
      throw new Error('timed out');
    }
  }),
  joinVoiceChannel: mocks.joinVoiceChannel,
}));
vi.mock('../src/services/file-cache.js', () => ({default: class {}}));
vi.mock('../src/utils/get-guild-settings.js', () => ({
  getGuildSettings: vi.fn().mockResolvedValue({defaultVolume: 100, secondsToWaitAfterQueueEmpties: 0}),
}));

import Player, {STATUS} from '../src/services/player.js';
import {getGuildSettings} from '../src/utils/get-guild-settings.js';

class FakeConnection extends EventEmitter {
  state: {status: string};
  joinConfig = {channelId: 'channel-id'};
  rejoinAttempts = 0;
  subscribe = vi.fn();
  destroy = vi.fn(() => this.moveTo('destroyed'));

  constructor(status = 'ready') {
    super();
    this.state = {status};
  }

  moveTo(status: string): void {
    const oldState = this.state;
    this.state = {status};
    this.emit('stateChange', oldState, this.state);
  }
}

const channel = {id: 'channel-id', guild: {id: 'guild-id', voiceAdapterCreator: {}}} as never;

const connectedPlayer = async () => {
  const stalled = new FakeConnection();
  const fresh = new FakeConnection();
  mocks.joinVoiceChannel.mockReturnValueOnce(stalled).mockReturnValueOnce(fresh);
  const player = new Player({} as never, 'guild-id');
  await player.connect(channel);
  return {fresh, player, stalled};
};

describe('voice connection stuck after leaving ready', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    mocks.joinVoiceChannel.mockReset();
    vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it('joins again when a reconnect never finishes, even while alone and idle', async () => {
    const {fresh, player, stalled} = await connectedPlayer();

    stalled.moveTo('connecting');
    await vi.advanceTimersByTimeAsync(19_999);
    expect(mocks.joinVoiceChannel).toHaveBeenCalledTimes(1);

    await vi.advanceTimersByTimeAsync(1);
    expect(stalled.destroy).toHaveBeenCalled();
    expect(mocks.joinVoiceChannel).toHaveBeenCalledTimes(2);
    expect(player.voiceConnection).toBe(fresh);
  });

  it('counts the whole outage when the state changes without reaching ready', async () => {
    const {stalled} = await connectedPlayer();

    stalled.moveTo('connecting');
    await vi.advanceTimersByTimeAsync(15_000);
    stalled.moveTo('signalling');
    await vi.advanceTimersByTimeAsync(5_000);

    expect(mocks.joinVoiceChannel).toHaveBeenCalledTimes(2);
  });

  it('leaves a reconnect that recovers on its own alone', async () => {
    const {player, stalled} = await connectedPlayer();

    stalled.moveTo('connecting');
    await vi.advanceTimersByTimeAsync(200);
    stalled.moveTo('ready');
    await vi.advanceTimersByTimeAsync(60_000);

    expect(mocks.joinVoiceChannel).toHaveBeenCalledTimes(1);
    expect(player.voiceConnection).toBe(stalled);
  });

  it('keeps playback going on the new connection without ending the session', async () => {
    const {fresh, player, stalled} = await connectedPlayer();
    const audioPlayer = {stop: vi.fn()};
    Object.assign(player, {audioPlayer});
    player.status = STATUS.PLAYING;

    stalled.moveTo('connecting');
    await vi.advanceTimersByTimeAsync(20_000);

    expect(fresh.subscribe).toHaveBeenCalledWith(audioPlayer);
    expect(player.status).toBe(STATUS.PLAYING);
    expect(audioPlayer.stop).not.toHaveBeenCalled();
  });

  it('still honours the empty-queue timer scheduled before the rejoin', async () => {
    const {fresh, player, stalled} = await connectedPlayer();
    vi.mocked(getGuildSettings).mockResolvedValueOnce({secondsToWaitAfterQueueEmpties: 30} as never);
    await (player as unknown as {finishQueue(): Promise<void>}).finishQueue();

    stalled.moveTo('connecting');
    await vi.advanceTimersByTimeAsync(20_000);
    expect(player.voiceConnection).toBe(fresh);

    await vi.advanceTimersByTimeAsync(10_000);
    expect(player.voiceConnection).toBeNull();
  });

  it('does not rejoin after the bot was told to leave', async () => {
    const {player, stalled} = await connectedPlayer();

    stalled.moveTo('connecting');
    player.disconnect();
    await vi.advanceTimersByTimeAsync(60_000);

    expect(mocks.joinVoiceChannel).toHaveBeenCalledTimes(1);
    expect(player.voiceConnection).toBeNull();
  });

  it('leaves the channel and pauses when the new join also fails', async () => {
    const {player, stalled} = await connectedPlayer();
    const audioPlayer = {pause: vi.fn(), state: {status: 'playing'}, stop: vi.fn()};
    Object.assign(player, {audioPlayer});
    player.status = STATUS.PLAYING;
    mocks.joinVoiceChannel.mockReset();
    mocks.joinVoiceChannel.mockImplementation(() => new FakeConnection('signalling'));

    stalled.moveTo('connecting');
    await vi.advanceTimersByTimeAsync(20_000);

    expect(mocks.joinVoiceChannel).toHaveBeenCalledTimes(3);
    expect(player.voiceConnection).toBeNull();
    expect(player.status).toBe(STATUS.PAUSED);
  });
});
