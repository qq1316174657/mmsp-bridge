import { randomBytes } from 'node:crypto';
import type { hostCall, HostMethodMap, HostParamsOf, HostResultOf, PluginArgs, PluginHandler } from '@jieapi/plugin-sdk';
import { DEFAULT_CONFIG, SECRET_KEY, type BridgeConfig } from './types';
import { BridgeServer, type Credentials } from './bridge-server';
import { listModels, normalizeBaseUrl, safeMessage, type ModelInfo } from './mmsp-client';

const CONFIG_PATH = 'data://settings.json';
const LOCAL_KEY = 'bridge-api-key';
const fields = ['upstream', 'port', 'autoStart', 'timeoutMs', 'maxTokensCap', 'temperature'] as const;
type Settings = Pick<BridgeConfig, typeof fields[number]>;
function object(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}
function settings(config: BridgeConfig): Settings {
  return { upstream: config.upstream, port: config.port, autoStart: config.autoStart, timeoutMs: config.timeoutMs, maxTokensCap: config.maxTokensCap, temperature: config.temperature };
}
function validate(value: unknown): BridgeConfig {
  if (!object(value) || Object.keys(value).some(key => !fields.includes(key as typeof fields[number]))) throw new Error('Invalid settings fields');
  if (typeof value.upstream !== 'string') throw new Error('MMSP Base URL is required');
  for (const [key, min, max] of [['port', 1024, 65535], ['timeoutMs', 10000, 600000], ['maxTokensCap', 0, 1000000]] as const) {
    if (typeof value[key] !== 'number' || !Number.isSafeInteger(value[key]) || value[key] < min || value[key] > max) throw new Error(`Invalid ${key}: ${min}–${max}`);
  }
  if (typeof value.autoStart !== 'boolean' || !['drop', 'pass'].includes(String(value.temperature))) throw new Error('Invalid autoStart or temperature');
  return { ...DEFAULT_CONFIG, ...value, upstream: normalizeBaseUrl(value.upstream) } as BridgeConfig;
}

export class PluginRuntime {
  private config: BridgeConfig = { ...DEFAULT_CONFIG };
  private loaded = false;
  private loadPromise: Promise<void> | null = null;
  private serial: Promise<unknown> = Promise.resolve();
  private bridge: BridgeServer | null = null;
  private lastError: string | null = null;
  private localKey = '';
  private upstreamKey = '';
  private models: ModelInfo[] = [];
  private closing = false;
  private revision = 0;
  private transportError: Error | null = null;
  private readonly active = new Set<AbortController>();

  constructor(private readonly host: typeof hostCall, private readonly hostTimeoutMs = 10000) {}

  private async hostRequest<M extends keyof HostMethodMap>(method: M, params: HostParamsOf<M>): Promise<HostResultOf<M>> {
    if (this.transportError) throw this.transportError;
    const call = this.host as unknown as (method: M, params: HostParamsOf<M>) => Promise<HostResultOf<M>>;
    let timer: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        call(method, params),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            this.transportError = Object.assign(new Error(`宿主请求超时（${method}）。请停用再启用 MMSP 插件。`), { code: 'HOST_TIMEOUT' });
            reject(this.transportError);
          }, this.hostTimeoutMs);
        }),
      ]);
    } finally { if (timer) clearTimeout(timer); }
  }

  private async load() {
    if (this.loaded) return;
    if (this.loadPromise) return this.loadPromise;
    this.loadPromise = (async () => {
      if ((await this.hostRequest('host.fs.stat', { path: CONFIG_PATH })).exists) {
        const file = await this.hostRequest('host.fs.read', { path: CONFIG_PATH });
        let data: unknown;
        try { data = JSON.parse(file.content); } catch { throw new Error('Stored MMSP settings are invalid; restore a valid settings file'); }
        this.config = validate(data);
      }
      this.loaded = true;
    })().finally(() => { this.loadPromise = null; });
    return this.loadPromise;
  }

  private async credentials(): Promise<Credentials | null> {
    const secret = await this.hostRequest('host.secrets.get', { key: SECRET_KEY });
    if (!secret?.value) return null;
    let value: unknown;
    try { value = JSON.parse(secret.value); } catch { throw new Error('Stored MMSP credential is invalid; save the API Key again'); }
    if (!object(value) || typeof value.apiKey !== 'string' || !value.apiKey || /\s/.test(value.apiKey) || value.apiKey.length > 8192 || typeof value.upstream !== 'string') throw new Error('Stored MMSP credential is invalid');
    this.upstreamKey = value.apiKey;
    if (normalizeBaseUrl(value.upstream) !== this.config.upstream) return null;
    return { apiKey: value.apiKey, upstream: this.config.upstream };
  }

  private async key() {
    if (this.localKey) return this.localKey;
    const stored = await this.hostRequest('host.secrets.get', { key: LOCAL_KEY });
    if (stored?.value) {
      if (!/^[a-zA-Z0-9_-]{32,128}$/.test(stored.value)) throw new Error('Stored local bridge key is invalid');
      this.localKey = stored.value;
    } else {
      const key = randomBytes(32).toString('base64url');
      await this.hostRequest('host.secrets.set', { key: LOCAL_KEY, value: key });
      this.localKey = key;
    }
    return this.localKey;
  }

  private enqueue<T>(work: () => Promise<T>): Promise<T> {
    const task = this.serial.then(() => {
      if (this.closing) throw new Error('MMSP plugin is shutting down');
      return work();
    });
    this.serial = task.catch(() => undefined);
    return task;
  }

  async status() {
    await this.load();
    const configured = Boolean(await this.credentials());
    const status = this.bridge?.status() ?? { running: false, localBaseUrl: `http://127.0.0.1:${this.config.port}/v1`, requests: 0, active: 0, lastError: this.lastError };
    return { ...status, configured, version: '1.0.1', transport: 'ndjson', config: settings(this.config) };
  }

  private async stop() {
    this.revision++;
    for (const task of this.active) task.abort(new Error('MMSP bridge stopped'));
    const bridge = this.bridge;
    this.bridge = null;
    if (bridge) await bridge.stop();
  }

  private async start() {
    await this.load();
    const credentials = await this.credentials();
    if (!credentials) throw new Error('请在插件页保存与当前 Base URL 配套的上游 API Key，再启动本机桥。');
    await this.stop();
    const bridge = new BridgeServer({ config: structuredClone(this.config), credentials, localKey: await this.key() });
    try { await bridge.start(); } catch (error) { await bridge.stop(); throw new Error(safeMessage(error, [credentials.apiKey, this.localKey])); }
    this.bridge = bridge;
    this.lastError = null;
    return this.status();
  }

  private async save(args: PluginArgs) {
    await this.load();
    const next = validate(args);
    await this.hostRequest('host.fs.write', { path: CONFIG_PATH, content: JSON.stringify(settings(next)) });
    await this.stop();
    this.config = next;
    this.models = [];
    this.lastError = null;
    return this.status();
  }

  private async getModels() {
    await this.load();
    const revision = this.revision;
    if (this.closing || this.active.size >= 4) throw new Error('MMSP model refresh is unavailable or busy');
    const credentials = await this.credentials();
    if (this.closing || revision !== this.revision) throw new Error('MMSP settings changed; refresh models again');
    if (!credentials) throw new Error('请先在插件页保存上游 API Key，再刷新模型。');
    if (this.active.size >= 4) throw new Error('MMSP model refresh is busy');
    const controller = new AbortController();
    this.active.add(controller);
    const upstream = this.config.upstream;
    try {
      const models = await listModels({ baseUrl: upstream, apiKey: credentials.apiKey, timeoutMs: 25000, signal: controller.signal });
      if (controller.signal.aborted || this.closing || revision !== this.revision || this.config.upstream !== upstream) throw new Error('MMSP settings changed; refresh models again');
      this.models = models;
      return { models: structuredClone(models) };
    } finally { controller.abort(); this.active.delete(controller); }
  }

  session(args: PluginArgs) {
    if (!this.loaded || typeof args.url !== 'string' || typeof args.sessionId !== 'string' || !args.sessionId || args.sessionId.length > 256 || args.method !== 'POST') return {};
    let url: URL;
    try { url = new URL(args.url); } catch { return {}; }
    const localHost = url.hostname === '127.0.0.1' || url.hostname === 'localhost';
    if (url.protocol !== 'http:' || !localHost || url.port !== String(this.config.port) || url.pathname !== '/v1/chat/completions' || url.username || url.password || url.search || url.hash) return {};
    return { headers: { 'X-MMSP-Session-Id': args.sessionId } };
  }

  private report(error: unknown): never {
    const code = object(error) && typeof error.code === 'string' && /^[A-Z_]{1,64}$/.test(error.code) ? error.code : 'PLUGIN_ERROR';
    const message = safeMessage(error, [this.localKey, this.upstreamKey]);
    this.lastError = `[${code}] ${message}`;
    throw Object.assign(new Error(message), { code });
  }

  handlers(): Record<string, PluginHandler> {
    const control = (fn: (args: PluginArgs) => Promise<unknown>): PluginHandler => args => this.enqueue(() => fn(args)).catch(error => this.report(error));
    return {
      'ui.status': () => this.status().catch(error => this.report(error)),
      'ui.save': control(args => this.save(args)),
      'ui.start': control(() => this.start()),
      'ui.stop': control(async () => { await this.stop(); return this.status(); }),
      'ui.models': () => this.getModels().catch(error => this.report(error)),
      'ui.bind': control(async () => { await this.load(); await this.hostRequest('host.clipboard.write', { text: await this.key() }); return { ok: true }; }),
      'ui.copyModel': control(async args => {
        if (typeof args.model !== 'string' || !this.models.some(model => model.id === args.model)) throw new Error('Refresh models and select a listed model');
        await this.hostRequest('host.clipboard.write', { text: args.model });
        return { ok: true };
      }),
      'hooks.boot': control(async () => {
        await this.load();
        if (!this.config.autoStart || !(await this.credentials())) return { started: false };
        if (this.bridge?.status().running) return { started: true };
        await this.start();
        return { started: true };
      }),
      'hooks.stop': control(async () => { await this.stop(); return { stopped: true }; }),
      'hooks.session': args => this.session(args),
    };
  }

  async shutdown() {
    this.closing = true;
    await this.stop();
    await this.serial;
    await this.stop();
    this.localKey = '';
    this.upstreamKey = '';
  }
}
