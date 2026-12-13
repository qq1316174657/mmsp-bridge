import { randomBytes } from 'node:crypto';
import type { hostCall, HostMethodMap, HostParamsOf, HostResultOf, PluginArgs, PluginHandler } from '@jieapi/plugin-sdk';
import { DEFAULT_CONFIG, SECRET_KEY, type BridgeConfig } from './types';
import { BridgeServer, type Credentials } from './bridge-server';
import { listModels, streamResponse, normalizeBaseUrl, safeMessage, type ModelInfo } from './mmsp-client';

const CONFIG_PATH = 'data://settings.json';
const LOCAL_KEY = 'bridge-api-key';
const singleFields = ['upstream', 'port', 'autoStart', 'timeoutMs', 'maxTokensCap', 'temperature'] as const;
const itemFields = ['id', 'name', 'upstream', 'port', 'enabled', 'timeoutMs', 'maxTokensCap', 'temperature'] as const;

type Settings = Pick<BridgeConfig, typeof singleFields[number]>;

export interface UpstreamEntry {
  id: string;
  name: string;
  upstream: string;
  port: number;
  enabled: boolean;
  timeoutMs: number;
  maxTokensCap: number;
  temperature: 'drop' | 'pass';
}

export interface UpstreamStatus extends UpstreamEntry {
  running: boolean;
  configured: boolean;
  localBaseUrl: string;
  requests: number;
  active: number;
  lastError: string | null;
}

function object(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function settings(config: BridgeConfig): Settings {
  return {
    upstream: config.upstream,
    port: config.port,
    autoStart: config.autoStart,
    timeoutMs: config.timeoutMs,
    maxTokensCap: config.maxTokensCap,
    temperature: config.temperature,
  };
}

function defaultEntry(config: BridgeConfig = DEFAULT_CONFIG): UpstreamEntry {
  return {
    id: 'default',
    name: '默认上游',
    upstream: config.upstream,
    port: config.port,
    enabled: true,
    timeoutMs: config.timeoutMs,
    maxTokensCap: config.maxTokensCap,
    temperature: config.temperature,
  };
}

function toBridgeConfig(entry: UpstreamEntry, autoStart: boolean): BridgeConfig {
  return {
    ...DEFAULT_CONFIG,
    upstream: entry.upstream,
    port: entry.port,
    autoStart,
    timeoutMs: entry.timeoutMs,
    maxTokensCap: entry.maxTokensCap,
    temperature: entry.temperature,
  };
}

function validateNumbers(value: Record<string, unknown>) {
  for (const [key, min, max] of [['port', 1024, 65535], ['timeoutMs', 10000, 600000], ['maxTokensCap', 0, 1000000]] as const) {
    if (typeof value[key] !== 'number' || !Number.isSafeInteger(value[key]) || value[key] < min || value[key] > max) {
      throw new Error(`Invalid ${key}: ${min}–${max}`);
    }
  }
}

function validateEntry(value: unknown, index: number): UpstreamEntry {
  if (!object(value)) throw new Error(`Invalid upstream entry at index ${index}`);
  if (Object.keys(value).some(key => !itemFields.includes(key as typeof itemFields[number]))) {
    throw new Error('Invalid upstream entry fields');
  }
  const id = typeof value.id === 'string' && /^[a-zA-Z0-9_-]{1,48}$/.test(value.id.trim()) ? value.id.trim() : `up-${index + 1}`;
  const name = typeof value.name === 'string' && value.name.trim() ? value.name.trim().slice(0, 60) : `MMSP 上游 ${index + 1}`;
  if (typeof value.upstream !== 'string') throw new Error('MMSP Base URL is required');
  validateNumbers(value);
  if (!['drop', 'pass'].includes(String(value.temperature))) throw new Error('Invalid temperature option');
  const enabled = typeof value.enabled === 'boolean' ? value.enabled : true;
  return {
    id,
    name,
    upstream: normalizeBaseUrl(value.upstream),
    port: value.port as number,
    enabled,
    timeoutMs: value.timeoutMs as number,
    maxTokensCap: value.maxTokensCap as number,
    temperature: value.temperature as 'drop' | 'pass',
  };
}

function parseSavedState(value: unknown): { config: BridgeConfig; upstreams: UpstreamEntry[] } {
  if (!object(value)) throw new Error('Invalid settings fields');
  if (Array.isArray(value.upstreams)) {
    if (value.upstreams.length === 0 || value.upstreams.length > 32) {
      throw new Error('upstreams must contain 1–32 entries');
    }
    const autoStart = typeof value.autoStart === 'boolean' ? value.autoStart : true;
    const ids = new Set<string>();
    const ports = new Set<number>();
    const upstreams = value.upstreams.map((item, idx) => {
      const entry = validateEntry(item, idx);
      if (ids.has(entry.id)) throw new Error(`Duplicate upstream id: ${entry.id}`);
      if (ports.has(entry.port)) throw new Error(`端口 ${entry.port} 已被另一个上游占用，请为每个上游设置不同端口`);
      ids.add(entry.id);
      ports.add(entry.port);
      return entry;
    });
    return { config: toBridgeConfig(upstreams[0], autoStart), upstreams };
  }
  const allowedKeys = new Set<string>([...singleFields, 'upstreams']);
  if (Object.keys(value).some(key => !allowedKeys.has(key))) throw new Error('Invalid settings fields');
  if (typeof value.upstream !== 'string') throw new Error('MMSP Base URL is required');
  validateNumbers(value);
  if (typeof value.autoStart !== 'boolean' || !['drop', 'pass'].includes(String(value.temperature))) {
    throw new Error('Invalid autoStart or temperature');
  }
  const config = { ...DEFAULT_CONFIG, ...value, upstream: normalizeBaseUrl(value.upstream) } as BridgeConfig;
  return { config, upstreams: [defaultEntry(config)] };
}

export class PluginRuntime {
  private config: BridgeConfig = { ...DEFAULT_CONFIG };
  private upstreams: UpstreamEntry[] = [defaultEntry(DEFAULT_CONFIG)];
  private loaded = false;
  private loadPromise: Promise<void> | null = null;
  private serial: Promise<unknown> = Promise.resolve();
  private readonly bridges = new Map<string, BridgeServer>();
  private readonly errors = new Map<string, string>();
  private lastError: string | null = null;
  private localKey = '';
  private readonly knownUpstreamKeys = new Set<string>();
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
        const parsed = parseSavedState(data);
        this.config = parsed.config;
        this.upstreams = parsed.upstreams;
      }
      this.loaded = true;
    })().finally(() => { this.loadPromise = null; });
    return this.loadPromise;
  }

  private parseSecretRecord(raw: string, expectedUpstream: string): Credentials | null {
    let value: unknown;
    try { value = JSON.parse(raw); } catch { throw new Error('Stored MMSP credential is invalid; save the API Key again'); }
    if (!object(value) || typeof value.apiKey !== 'string' || !value.apiKey || /\s/.test(value.apiKey) || value.apiKey.length > 8192 || typeof value.upstream !== 'string') {
      throw new Error('Stored MMSP credential is invalid');
    }
    this.knownUpstreamKeys.add(value.apiKey);
    if (normalizeBaseUrl(value.upstream) !== expectedUpstream) return null;
    return { apiKey: value.apiKey, upstream: expectedUpstream };
  }

  private async credentialsFor(entry: UpstreamEntry): Promise<Credentials | null> {
    if (entry.id !== 'default') {
      const scoped = await this.hostRequest('host.secrets.get', { key: `mmsp-cred-${entry.id}` });
      if (scoped?.value) {
        const matched = this.parseSecretRecord(scoped.value, entry.upstream);
        if (matched) return matched;
      }
    }
    const legacy = await this.hostRequest('host.secrets.get', { key: SECRET_KEY });
    if (legacy?.value) {
      const matched = this.parseSecretRecord(legacy.value, entry.upstream);
      if (matched) return matched;
    }
    if (entry.id === 'default') {
      const scopedDefault = await this.hostRequest('host.secrets.get', { key: 'mmsp-cred-default' });
      if (scopedDefault?.value) {
        const matched = this.parseSecretRecord(scopedDefault.value, entry.upstream);
        if (matched) return matched;
      }
    }
    return null;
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

  private resolveEntry(id?: unknown): UpstreamEntry {
    if (typeof id === 'string' && id.trim()) {
      const found = this.upstreams.find(item => item.id === id.trim());
      if (!found) throw new Error(`未找到上游配置: ${id}`);
      return found;
    }
    return this.upstreams[0];
  }

  async status() {
    await this.load();
    const upstreamStatuses: UpstreamStatus[] = [];
    for (const entry of this.upstreams) {
      const configured = Boolean(await this.credentialsFor(entry));
      const bridge = this.bridges.get(entry.id);
      const bStatus = bridge?.status() ?? {
        running: false,
        localBaseUrl: `http://127.0.0.1:${entry.port}/v1`,
        requests: 0,
        active: 0,
        lastError: this.errors.get(entry.id) ?? null,
      };
      upstreamStatuses.push({
        ...entry,
        running: bStatus.running,
        configured,
        localBaseUrl: bStatus.localBaseUrl,
        requests: bStatus.requests,
        active: bStatus.active,
        lastError: bStatus.lastError ?? this.errors.get(entry.id) ?? null,
      });
    }
    const primary = upstreamStatuses[0];
    const anyRunning = upstreamStatuses.some(item => item.running);
    const totalRequests = upstreamStatuses.reduce((sum, item) => sum + item.requests, 0);
    const totalActive = upstreamStatuses.reduce((sum, item) => sum + item.active, 0);
    return {
      running: anyRunning,
      localBaseUrl: primary.localBaseUrl,
      requests: totalRequests,
      active: totalActive,
      lastError: this.lastError ?? primary.lastError,
      configured: primary.configured,
      version: '1.1.2',
      transport: 'ndjson',
      config: settings(this.config),
      upstreams: upstreamStatuses,
    };
  }

  private async stopOne(id: string) {
    const bridge = this.bridges.get(id);
    this.bridges.delete(id);
    if (bridge) await bridge.stop();
  }

  private async stop(id?: string) {
    this.revision++;
    for (const task of this.active) task.abort(new Error('MMSP bridge stopped'));
    if (id) {
      await this.stopOne(id);
      return;
    }
    const runningIds = [...this.bridges.keys()];
    for (const key of runningIds) {
      await this.stopOne(key);
    }
  }

  private async startEntry(entry: UpstreamEntry, localKey: string) {
    const credentials = await this.credentialsFor(entry);
    if (!credentials) {
      throw new Error(`上游「${entry.name}」尚未保存与当前 Base URL 配套的 API Key，请先保存密钥再启动。`);
    }
    await this.stopOne(entry.id);
    const bridge = new BridgeServer({
      config: toBridgeConfig(entry, this.config.autoStart),
      credentials,
      localKey,
    });
    try {
      await bridge.start();
    } catch (error) {
      await bridge.stop();
      const msg = safeMessage(error, [credentials.apiKey, this.localKey]);
      this.errors.set(entry.id, msg);
      throw new Error(msg);
    }
    this.bridges.set(entry.id, bridge);
    this.errors.delete(entry.id);
  }

  private async start(targetId?: string) {
    await this.load();
    const localKey = await this.key();
    if (targetId) {
      const entry = this.resolveEntry(targetId);
      await this.startEntry(entry, localKey);
      this.lastError = null;
      return this.status();
    }
    const candidates: UpstreamEntry[] = [];
    for (const entry of this.upstreams) {
      if (entry.enabled && (await this.credentialsFor(entry))) {
        candidates.push(entry);
      }
    }
    if (candidates.length === 0) {
      const primary = this.upstreams[0];
      await this.startEntry(primary, localKey);
    } else {
      for (const entry of candidates) {
        await this.startEntry(entry, localKey);
      }
    }
    this.lastError = null;
    return this.status();
  }

  private async save(args: PluginArgs) {
    await this.load();
    const parsed = parseSavedState(args);
    const payload = Array.isArray(args.upstreams)
      ? { ...settings(parsed.config), upstreams: parsed.upstreams }
      : settings(parsed.config);
    await this.hostRequest('host.fs.write', { path: CONFIG_PATH, content: JSON.stringify(payload) });
    await this.stop();
    this.config = parsed.config;
    this.upstreams = parsed.upstreams;
    this.models = [];
    this.lastError = null;
    this.errors.clear();
    return this.status();
  }

  private async getModels(targetId?: unknown) {
    await this.load();
    const revision = this.revision;
    if (this.closing || this.active.size >= 4) throw new Error('MMSP model refresh is unavailable or busy');
    const entry = this.resolveEntry(targetId);
    const credentials = await this.credentialsFor(entry);
    if (this.closing || revision !== this.revision) throw new Error('MMSP settings changed; refresh models again');
    if (!credentials) throw new Error(`请先为上游「${entry.name}」保存 API Key，再刷新模型。`);
    if (this.active.size >= 4) throw new Error('MMSP model refresh is busy');
    const controller = new AbortController();
    this.active.add(controller);
    const upstream = entry.upstream;
    try {
      const models = await listModels({ baseUrl: upstream, apiKey: credentials.apiKey, timeoutMs: 25000, signal: controller.signal });
      if (controller.signal.aborted || this.closing || revision !== this.revision) throw new Error('MMSP settings changed; refresh models again');
      this.models = models;
      return { id: entry.id, name: entry.name, models: structuredClone(models) };
    } finally { controller.abort(); this.active.delete(controller); }
  }

  private async testUpstream(args: PluginArgs) {
    await this.load();
    const entry = this.resolveEntry(args.id);
    const credentials = await this.credentialsFor(entry);
    if (!credentials) throw new Error(`请先为上游「${entry.name}」保存 API Key，再执行测试连接。`);
    const controller = new AbortController();
    this.active.add(controller);
    const startedAt = Date.now();
    try {
      const models = await listModels({ baseUrl: entry.upstream, apiKey: credentials.apiKey, timeoutMs: 20000, signal: controller.signal });
      this.models = models;
      const requestedModel = typeof args.model === 'string' && args.model.trim() ? args.model.trim() : '';
      const preferred = requestedModel ||
        models.find(m => m.id === 'gemini-3.8-flash')?.id ||
        models.find(m => m.id === 'deepseek-flash')?.id ||
        models[0]?.id;
      if (!preferred) throw new Error('上游未返回可用的对话模型');
      let reply = '';
      for await (const event of streamResponse({
        model: preferred,
        messages: [{ role: 'user', content_items: [{ type: 'text.done', text: 'Reply with OK' }] }],
        config: { max_tokens: 512, thinking_level: 'none' },
      }, { baseUrl: entry.upstream, apiKey: credentials.apiKey, timeoutMs: 25000, signal: controller.signal })) {
        for (const item of event.content_items ?? []) {
          if (item.type === 'text.delta' && typeof item.text === 'string') reply += item.text;
        }
      }
      return {
        ok: true,
        id: entry.id,
        name: entry.name,
        model: preferred,
        modelsCount: models.length,
        latencyMs: Date.now() - startedAt,
        reply: reply.trim().slice(0, 80) || 'OK',
        models: structuredClone(models),
      };
    } finally {
      controller.abort();
      this.active.delete(controller);
    }
  }

  session(args: PluginArgs) {
    if (!this.loaded || typeof args.url !== 'string' || typeof args.sessionId !== 'string' || !args.sessionId || args.sessionId.length > 256 || args.method !== 'POST') return {};
    let url: URL;
    try { url = new URL(args.url); } catch { return {}; }
    const localHost = url.hostname === '127.0.0.1' || url.hostname === 'localhost';
    const configuredPorts = new Set(this.upstreams.map(item => String(item.port)));
    configuredPorts.add(String(this.config.port));
    if (url.protocol !== 'http:' || !localHost || !configuredPorts.has(url.port) || url.pathname !== '/v1/chat/completions' || url.username || url.password || url.search || url.hash) return {};
    return { headers: { 'X-MMSP-Session-Id': args.sessionId } };
  }

  private report(error: unknown): never {
    const code = object(error) && typeof error.code === 'string' && /^[A-Z_]{1,64}$/.test(error.code) ? error.code : 'PLUGIN_ERROR';
    const message = safeMessage(error, [this.localKey, ...this.knownUpstreamKeys]);
    this.lastError = `[${code}] ${message}`;
    throw Object.assign(new Error(message), { code });
  }

  handlers(): Record<string, PluginHandler> {
    const control = (fn: (args: PluginArgs) => Promise<unknown>): PluginHandler => args => this.enqueue(() => fn(args)).catch(error => this.report(error));
    return {
      'ui.status': () => this.status().catch(error => this.report(error)),
      'ui.save': control(args => this.save(args)),
      'ui.saveAndStart': control(async args => {
        await this.save(args);
        return this.start(typeof args.activeId === 'string' ? args.activeId : undefined);
      }),
      'ui.start': control(args => this.start(typeof args.id === 'string' ? args.id : undefined)),
      'ui.stop': control(async args => { await this.stop(typeof args.id === 'string' ? args.id : undefined); return this.status(); }),
      'ui.models': args => this.getModels(args?.id).catch(error => this.report(error)),
      'ui.test': args => this.testUpstream(args ?? {}).catch(error => this.report(error)),
      'ui.bind': control(async () => { await this.load(); await this.hostRequest('host.clipboard.write', { text: await this.key() }); return { ok: true }; }),
      'ui.copyUrl': control(async args => {
        await this.load();
        const entry = this.resolveEntry(args.id);
        const url = `http://127.0.0.1:${entry.port}/v1`;
        await this.hostRequest('host.clipboard.write', { text: url });
        return { ok: true, url };
      }),
      'ui.copyModel': control(async args => {
        if (typeof args.model !== 'string' || !this.models.some(model => model.id === args.model)) throw new Error('Refresh models and select a listed model');
        await this.hostRequest('host.clipboard.write', { text: args.model });
        return { ok: true };
      }),
      'hooks.boot': control(async () => {
        await this.load();
        if (!this.config.autoStart) return { started: false };
        let anyConfigured = false;
        for (const entry of this.upstreams) {
          if (entry.enabled && (await this.credentialsFor(entry))) {
            anyConfigured = true;
            break;
          }
        }
        if (!anyConfigured) return { started: false };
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
    this.knownUpstreamKeys.clear();
  }
}
