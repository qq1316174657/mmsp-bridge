import { randomBytes } from 'node:crypto';
import type { hostCall, HostMethodMap, HostParamsOf, HostResultOf, PluginArgs, PluginHandler } from '@jieapi/plugin-sdk';
import { DEFAULT_CONFIG, SECRET_KEY, UpstreamError, type BridgeConfig } from './types';
import { TurnTranslator, EmptyResponseError } from './stream';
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
  successfulChats: number;
  modelCount: number | null;
  verification: { model: string; latencyMs: number; checkedAt: number } | null;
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
  if (typeof value.id !== 'string' || !/^[a-zA-Z0-9_-]{1,48}$/.test(value.id)) throw new Error('Invalid service identifier');
  const id = value.id;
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
  private readonly models = new Map<string, ModelInfo[]>();
  private readonly verified = new Map<string, NonNullable<UpstreamStatus['verification']>>();
  private readonly slots = new Map<string, string>();
  private closing = false;
  private revision = 'initial';
  private saved = false;
  private transportError: Error | null = null;
  private readonly active = new Map<string, AbortController>();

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
        this.saved = true;
        if (object(data) && Array.isArray(data.upstreams)) {
          if (typeof data.revision === 'string') this.revision = data.revision;
          this.saved = data.saved !== false;
          if (object(data.slots)) {
            for (const entry of this.upstreams) {
              if (!Object.hasOwn(data.slots, entry.id)) continue;
              const slot = data.slots[entry.id];
              if (typeof slot !== 'string' || !/^mmsp-live-[a-f0-9]{32}$/.test(slot)) throw new Error('Invalid service key reference');
              this.slots.set(entry.id, slot);
            }
          }
        }
      }
      this.loaded = true;
    })().finally(() => { this.loadPromise = null; });
    return this.loadPromise;
  }

  private parseSecretRecord(raw: string, expectedUpstream: string): Credentials | null {
    let value: unknown;
    try { value = JSON.parse(raw); } catch { throw new Error('Stored MMSP credential is invalid; save the API Key again'); }
    if (!object(value) || typeof value.apiKey !== 'string' || !value.apiKey || /[^\x21-\x7e]/.test(value.apiKey) || value.apiKey.length > 8192 || typeof value.upstream !== 'string') {
      throw new Error('Stored MMSP credential is invalid');
    }
    if (this.knownUpstreamKeys.size >= 96) this.knownUpstreamKeys.delete(this.knownUpstreamKeys.values().next().value!);
    this.knownUpstreamKeys.add(value.apiKey);
    if (normalizeBaseUrl(value.upstream) !== expectedUpstream) return null;
    return { apiKey: value.apiKey, upstream: expectedUpstream };
  }

  private credentialKeys(id: string): string[] {
    const key = this.slots.get(id);
    if (key) return [key];
    return id === 'default' ? [SECRET_KEY, 'mmsp-cred-default'] : [`mmsp-cred-${id}`];
  }

  private async credentialsFor(entry: UpstreamEntry, stage?: string): Promise<Credentials | null> {
    for (const key of stage ? [stage] : this.credentialKeys(entry.id)) {
      const record = await this.hostRequest('host.secrets.get', { key });
      if (!record?.value) continue;
      const credentials = this.parseSecretRecord(record.value, entry.upstream);
      if (credentials) return credentials;
    }
    return null;
  }

  private async forgetSecret(key: string) {
    try { await this.hostRequest('host.secrets.delete', { key }); }
    catch { process.stderr.write('[local.mmsp-bridge] Key cleanup failed\n'); }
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
    const revision = this.revision;
    const upstreamStatuses: UpstreamStatus[] = [];
    for (const entry of this.upstreams) {
      let configured = false;
      try { configured = Boolean(await this.credentialsFor(entry)); }
      catch (error) {
        if (!(error instanceof Error && error.message.startsWith('Stored MMSP credential'))) throw error;
        this.errors.set(entry.id, '服务密钥读取失败，请重新填写。');
      }
      const bridge = this.bridges.get(entry.id);
      const bStatus = bridge?.status() ?? {
        running: false,
        localBaseUrl: `http://127.0.0.1:${entry.port}/v1`,
        requests: 0,
        successfulChats: 0,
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
        successfulChats: bStatus.successfulChats,
        modelCount: this.models.get(entry.id)?.length ?? null,
        verification: this.verified.get(entry.id) ?? null,
        lastError: this.errors.get(entry.id) ?? bStatus.lastError,
      });
    }
    this.checkRevision(revision);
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
      version: '1.2.0',
      revision: this.revision,
      saved: this.saved,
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
    for (const [key, task] of this.active) {
      if (!id || key === id) task.abort(new Error('MMSP bridge stopped'));
    }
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
    if (this.bridges.get(entry.id)?.status().running) return;
    const credentials = await this.credentialsFor(entry);
    if (!credentials) throw new Error('请为当前服务地址保存服务密钥（API Key）后再启动。');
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
    let failure: Error | undefined;
    for (const entry of this.upstreams) {
      if (!entry.enabled) continue;
      try { await this.startEntry(entry, localKey); }
      catch (error) {
        const message = safeMessage(error, [this.localKey, ...this.knownUpstreamKeys]);
        this.errors.set(entry.id, message);
        failure = new Error(message);
      }
    }
    if (failure && !this.bridges.size) throw failure;
    this.lastError = failure?.message ?? null;
    return this.status();
  }

  private checkRevision(revision: unknown) {
    if (revision !== undefined && revision !== this.revision) throw new Error('服务配置已变更，请重新打开配置页后再操作。');
  }

  private async persist(entries: UpstreamEntry[], autoStart: boolean, slots: Map<string, string>, saved = true) {
    if (this.closing) throw new Error('MMSP plugin is shutting down');
    const config = toBridgeConfig(entries[0], autoStart);
    const revision = randomBytes(16).toString('hex');
    const payload = { ...settings(config), upstreams: entries, slots: Object.fromEntries(slots), revision, saved };
    const result = await this.hostRequest('host.fs.write', { path: CONFIG_PATH, content: JSON.stringify(payload) });
    if (result?.ok === false) throw new Error('配置写入失败，请检查存储空间。');
    const previous = new Map(this.upstreams.map(item => [item.id, item]));
    this.upstreams = entries.map(item => {
      const prior = previous.get(item.id);
      return prior && JSON.stringify(item) === JSON.stringify(prior) && this.slots.get(item.id) === slots.get(item.id) ? prior : item;
    });
    this.config = config;
    this.slots.clear();
    for (const [id, slot] of slots) this.slots.set(id, slot);
    this.revision = revision;
    this.saved = saved;
    this.lastError = null;
  }

  private clearEntry(id: string) {
    this.active.get(id)?.abort(new Error('服务配置已变更，请重新检查。'));
    this.models.delete(id);
    this.verified.delete(id);
    this.errors.delete(id);
  }

  private async remove(args: PluginArgs) {
    await this.load();
    this.checkRevision(args.revision);
    if (typeof args.id !== 'string' || !args.id.trim()) throw new Error('请选择要移除的服务。');
    const { id } = this.resolveEntry(args.id);
    const entries = this.upstreams.filter(item => item.id !== id);
    const keys = this.credentialKeys(id);
    const slots = new Map(this.slots);
    slots.delete(id);
    const bridge = this.bridges.get(id);
    bridge?.setUpdating(true);
    try {
      await this.persist(entries.length ? entries : [defaultEntry()], this.config.autoStart, slots, !!entries.length);
      this.clearEntry(id);
      await this.stopOne(id);
      for (const key of keys) await this.forgetSecret(key);
    } finally { bridge?.setUpdating(false); }
    return this.status();
  }

  private async reserve(entry: UpstreamEntry, credentials: Credentials, localKey: string, entries: UpstreamEntry[], auto: boolean) {
    const taken = new Set(entries.filter(e => e.id !== entry.id).map(e => e.port));
    const preferred = entry.port;
    for (let i = 0; i < (auto ? 96 : 1); i++) {
      const port = i === 0 ? preferred : DEFAULT_CONFIG.port + i - 1;
      if (taken.has(port) || (i && port === preferred)) continue;
      const config = toBridgeConfig({ ...entry, port }, this.config.autoStart);
      const bridge = new BridgeServer({ config, credentials, localKey });
      bridge.setUpdating(true);
      try {
        await bridge.start();
        entry.port = port;
        return bridge;
      } catch (error) {
        await bridge.stop();
        if (!auto || !object(error) || error.code !== 'EADDRINUSE') throw error;
      }
    }
    throw new Error('没有空闲端口，请在高级设置中更换本地端口。');
  }

  private async save(args: PluginArgs, startAfter = false) {
    await this.load();
    const { activeId, autoPort, stagedKey, verify, revision, ...input } = args;
    this.checkRevision(revision);
    const { upstreams: entries, config } = parseSavedState(input);
    const entry = activeId === undefined ? entries[0] : entries.find(e => e.id === activeId);
    if (!entry) throw new Error('服务不存在，请刷新状态。');
    if (stagedKey !== undefined && (typeof stagedKey !== 'string' || !/^mmsp-stage-[a-f0-9]{32}$/.test(stagedKey))) throw new Error('临时密钥无效，请重新填写。');
    const stage = typeof stagedKey === 'string' ? stagedKey : undefined;
    if (this.bridges.get(entry.id)?.status().active) throw new Error('当前服务正在处理请求，请在对话结束后再保存。');
    const old = this.upstreams.find(e => e.id === entry.id);
    if (activeId !== undefined && this.saved) {
      const others = (list: UpstreamEntry[]) => JSON.stringify(list.filter(e => e.id !== activeId));
      if (others(entries) !== others(this.upstreams)) throw new Error('其他服务配置已变更，请重新打开配置页。');
    }
    const credentials = await this.credentialsFor(entry, stage);
    if ((startAfter || stage || activeId !== undefined) && !credentials) throw new Error('请为此服务地址填写服务密钥（API Key）。');
    const slots = new Map(this.slots);
    const retired: string[] = [];
    const changed = new Set([entry.id]);
    for (const prior of this.upstreams) {
      const next = entries.find(e => e.id === prior.id);
      if (JSON.stringify(next) !== JSON.stringify(prior)) changed.add(prior.id);
      if (!next || next.upstream !== prior.upstream) {
        if (slots.has(prior.id)) retired.push(slots.get(prior.id)!);
        slots.delete(prior.id);
      }
    }
    const previous = this.bridges.get(entry.id);
    const reuse = !!previous && old?.port === entry.port;
    const localKey = startAfter || stage ? await this.key() : '';
    if (credentials && credentials.apiKey === localKey) throw new Error('请填写服务商提供的密钥，不能使用 AiCode 专用密钥。');
    const locked: BridgeServer[] = [];
    let candidate: BridgeServer | undefined;
    let freshSlot: string | undefined;
    let committed = false;
    try {
      if (startAfter && !reuse) candidate = await this.reserve(entry, credentials!, localKey, entries, autoPort === true);
      const verification = startAfter && verify === true ? await this.probe(entry, credentials!, true) : undefined;
      for (const id of changed) {
        const bridge = this.bridges.get(id);
        if (bridge) { bridge.setUpdating(true); locked.push(bridge); }
      }
      // Atomic settings write selects the new encrypted record only after validation succeeds.
      if (stage) {
        freshSlot = 'mmsp-live-' + randomBytes(16).toString('hex');
        const result = await this.hostRequest('host.secrets.set', { key: freshSlot, value: JSON.stringify(credentials) });
        if (result?.ok === false) throw new Error('服务密钥写入失败。');
        retired.push(...this.credentialKeys(entry.id));
        slots.set(entry.id, freshSlot);
      }
      await this.persist(entries, config.autoStart, slots);
      committed = true;
      for (const id of changed) {
        this.clearEntry(id);
        if (startAfter && id === entry.id && reuse) {
          previous!.reconfigure({ config: toBridgeConfig(entry, config.autoStart), credentials: credentials!, localKey });
        } else await this.stopOne(id);
      }
      if (candidate) {
        this.bridges.set(entry.id, candidate);
        candidate.setUpdating(false);
      }
      for (const bridge of locked) bridge.setUpdating(false);
      if (verification) this.recordCheck(verification);
      for (const key of new Set(retired)) await this.forgetSecret(key);
      return { ...await this.status(), verification };
    } finally {
      if (!committed) {
        for (const bridge of locked) bridge.setUpdating(false);
        await candidate?.stop();
        if (freshSlot && !this.transportError) await this.forgetSecret(freshSlot);
      }
    }
  }

  private async probe(entry: UpstreamEntry, credentials: Credentials, chat: boolean, requested?: unknown) {
    if (this.closing || this.active.size >= 4 || this.active.has(entry.id)) throw new Error('服务正在检查中，请稍后重试。');
    const controller = new AbortController();
    this.active.set(entry.id, controller);
    const startedAt = Date.now();
    const options = { baseUrl: entry.upstream, apiKey: credentials.apiKey, signal: controller.signal };
    let phase = '模型目录';
    try {
      const models = await listModels({ ...options, timeoutMs: Math.min(entry.timeoutMs, 15000) });
      const result = { id: entry.id, name: entry.name, models, modelsCount: models.length };
      if (!chat) return { ...result, ok: false, model: '', latencyMs: Date.now() - startedAt };
      if (!models.length) throw new Error('没有可用的对话模型，请检查账号权限。');
      const model = typeof requested === 'string' && requested.trim() ? requested.trim() :
        (models.find(m => /(?:^|[-/])flash(?:$|-)/i.test(m.id)) ?? models[0]).id;
      if (!models.some(m => m.id === model)) throw new Error('所选模型不在目录中，请重新选择。');
      phase = '对话测试';
      const translator = new TurnTranslator(model, DEFAULT_CONFIG.reasoningField);
      for await (const event of streamResponse({
        model,
        messages: [{ role: 'user', content_items: [{ type: 'text.done', text: 'Reply with OK' }] }],
        config: { max_tokens: Math.min(entry.maxTokensCap || 512, 512), thinking_level: 'none' },
      }, { ...options, timeoutMs: Math.min(entry.timeoutMs, 25000) })) translator.push(event);
      if (!translator.result().text.trim()) throw new EmptyResponseError();
      return { ...result, ok: true, model, latencyMs: Date.now() - startedAt };
    } catch (error) {
      const http = error instanceof UpstreamError && error.status ? `HTTP ${error.status} · ` : '';
      const message = error instanceof EmptyResponseError ? '模型没有返回正文，请检查输出上限或更换模型。' : safeMessage(error, [credentials.apiKey, this.localKey]);
      throw new Error(`${phase} · ${http}${message}`);
    } finally {
      controller.abort();
      this.active.delete(entry.id);
    }
  }

  private recordCheck(result: { id: string; models: ModelInfo[]; ok: boolean; model: string; latencyMs: number }) {
    this.models.set(result.id, result.models);
    this.errors.delete(result.id);
    if (result.ok) this.verified.set(result.id, { model: result.model, latencyMs: result.latencyMs, checkedAt: Date.now() });
  }

  private async checkService(args: PluginArgs, chat: boolean) {
    await this.load();
    this.checkRevision(args.revision);
    const entry = this.resolveEntry(args.id);
    const credentials = await this.credentialsFor(entry);
    if (!credentials) throw new Error('请先保存服务密钥（API Key）。');
    if (entry !== this.resolveEntry(entry.id)) throw new Error('配置已变更，请重新检查。');
    try {
      const result = await this.probe(entry, credentials, chat, args.model);
      if (entry !== this.resolveEntry(entry.id)) throw new Error('配置已变更，请重新检查。');
      this.recordCheck(result);
      return chat ? result : { id: entry.id, name: entry.name, models: result.models };
    } catch (error) {
      if (entry === this.upstreams.find(e => e.id === entry.id)) {
        this.verified.delete(entry.id);
        this.errors.set(entry.id, safeMessage(error, [credentials.apiKey, this.localKey]));
      }
      throw error;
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
      'ui.saveAndStart': control(args => this.save(args, true)),
      'ui.remove': control(args => this.remove(args)),
      'ui.start': control(async args => {
        await this.load();
        this.checkRevision(args.revision);
        return this.start(typeof args.id === 'string' ? args.id : undefined);
      }),
      'ui.stop': control(async args => {
        await this.load();
        this.checkRevision(args.revision);
        await this.stop(typeof args.id === 'string' ? args.id : undefined);
        return this.status();
      }),
      'ui.models': args => this.checkService(args ?? {}, false).catch(error => this.report(error)),
      'ui.test': args => this.checkService(args ?? {}, true).catch(error => this.report(error)),
      'ui.bind': control(async () => { await this.load(); await this.hostRequest('host.clipboard.write', { text: await this.key() }); return { ok: true }; }),
      'ui.copyUrl': control(async args => {
        await this.load();
        this.checkRevision(args.revision);
        const entry = this.resolveEntry(args.id);
        const url = `http://127.0.0.1:${entry.port}/v1`;
        await this.hostRequest('host.clipboard.write', { text: url });
        return { ok: true, url };
      }),
      'ui.copyModel': control(async args => {
        await this.load();
        const entry = this.resolveEntry(args.id);
        if (typeof args.model !== 'string' || !this.models.get(entry.id)?.some(model => model.id === args.model)) throw new Error('请刷新当前服务的模型目录再复制。');
        await this.hostRequest('host.clipboard.write', { text: args.model });
        return { ok: true };
      }),
      'hooks.boot': control(async () => {
        await this.load();
        if (!this.config.autoStart) return { started: false };
        if (!this.saved) return { started: false };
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
    this.models.clear();
    this.verified.clear();
  }
}
