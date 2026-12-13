import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import vm from 'node:vm';
import { webcrypto } from 'node:crypto';

const pagePath = new URL('../src/pages/config.html', import.meta.url);
const html = await readFile(pagePath, 'utf8');
const inlineScript = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((match) => match[1]).at(-1);
assert.ok(inlineScript, 'page has an inline controller script');

class ElementMock {
  constructor(tagName, attributes = {}) {
    this.tagName = tagName.toUpperCase();
    this.id = attributes.id || '';
    this.name = attributes.name || '';
    this.type = attributes.type || '';
    this.value = attributes.value || (this.tagName === 'SELECT' && this.id === 'temperatureInput' ? 'drop' : '');
    this.checked = Object.hasOwn(attributes, 'checked');
    this.disabled = false;
    this.hidden = Object.hasOwn(attributes, 'hidden');
    this.textContent = '';
    this.className = '';
    this.dataset = {};
    if (attributes['data-action']) this.dataset.action = attributes['data-action'];
    if (attributes['data-model']) this.dataset.model = attributes['data-model'];
    if (attributes['data-running']) this.dataset.running = attributes['data-running'];
    this.attributes = {};
    this.children = [];
    this.listeners = new Map();
  }

  addEventListener(name, callback) {
    const listeners = this.listeners.get(name) || [];
    listeners.push(callback);
    this.listeners.set(name, listeners);
  }

  setAttribute(name, value) {
    this.attributes[name] = String(value);
  }

  append(...children) {
    this.children.push(...children);
  }

  replaceChildren(...children) {
    this.children = [...children];
  }

  focus() {}
  scrollIntoView() {}
  fire(type) {
    for (const callback of this.listeners.get(type) || []) callback({ target: this });
  }
  click() {
    if (!this.disabled) this.fire('click');
  }

  submit() {
    const event = { prevented: false, preventDefault() { this.prevented = true; } };
    for (const callback of this.listeners.get('submit') || []) callback(event);
    return event;
  }
}

function attributesFrom(tag) {
  const attributes = {};
  for (const match of tag.matchAll(/([\w-]+)(?:="([^"]*)")?/g)) {
    if (match[1] !== tag.slice(1).match(/^\w+/)?.[0]) attributes[match[1]] = match[2] ?? '';
  }
  return attributes;
}

function createPageHarness(options = {}) {
  const elementsById = new Map();
  const elements = [];
  for (const match of html.matchAll(/<(input|select|button|form|p|code|span|strong|ul|li|div|ol|details|section|aside|nav|h1|h2|summary|label|small|output|header|article)\b[^>]*>/g)) {
    const attributes = attributesFrom(match[0]);
    const element = new ElementMock(match[1], attributes);
    if (element.id) elementsById.set(element.id, element);
    elements.push(element);
  }
  const invokeCalls = [];
  const secretCalls = [];
  let autoStart = true;
  let entries = [{id:'default', name:'默认上游', enabled:true, upstream:'https://upstream.example/api/v1', port:8791, timeoutMs:180000, maxTokensCap:8192, temperature:'drop', running:false, configured:true, requests:4, successfulChats:0, active:0, lastError:null}];
  const status = () => ({saved:true, revision:'current', config:{autoStart}, upstreams:entries.map(e=>({...e,localBaseUrl:`http://127.0.0.1:${e.port}/v1`}))});
  const testResult = id=>({ok:true,id,model:'vision-model',latencyMs:42,modelsCount:2,models:[{id:'vision-model'},{id:'demo'}]});
  const aicode = {
    invoke: async (handler, args) => {
      invokeCalls.push({ handler, args });
      if (options.invoke) return options.invoke(handler, args, status);
      if (handler === 'ui.models') return { models: [{ id: 'vision-model', owned_by: 'fixture', context_window: 32768 }] };
      if (handler === 'ui.test') return testResult(args.id);
      if (handler === 'ui.save' || handler === 'ui.saveAndStart') {
        autoStart = args.autoStart;
        entries = args.upstreams.map(e => e.id===args.activeId ? {...e,configured:true,running:handler==='ui.saveAndStart',successfulChats:0} : entries.find(v=>v.id===e.id));
        return {...status(),verification:args.verify ? testResult(args.activeId) : undefined};
      }
      if (handler === 'ui.start' || handler === 'ui.stop') entries.find(e=>e.id===args.id).running=handler==='ui.start';
      if (handler === 'ui.remove') entries=entries.filter(e=>e.id!==args.id);
      if (handler === 'ui.copyUrl') return { ok: true, url: 'http://127.0.0.1:8791/v1' };
      if (handler === 'ui.bind' || handler === 'ui.copyModel') return { ok: true };
      return status();
    },
    clipboard:{read:async()=>({text:options.clipboard ?? ''})},
    secrets: {
      set: async (key, value) => { secretCalls.push({ key, value }); },
      delete: async key => { secretCalls.find(c=>c.key===key).deleted=true; }
    }
  };
  const document = {
    getElementById: (id) => {
      const element = elementsById.get(id);
      assert.ok(element, `expected fixture element #${id}`);
      return element;
    },
    querySelectorAll: (selector) => selector === '[data-action]' ? elements.filter((element) => element.dataset.action) : [],
    createElement: (tagName) => new ElementMock(tagName)
  };
  const timers = new Map();
  let timerSeq = 0;
  const context = vm.createContext({
    window: { aicode: options.noBridge ? undefined : aicode, crypto:webcrypto, addEventListener() {} },
    setTimeout: (fn, ms) => { const id = ++timerSeq; timers.set(id, { fn, ms }); return id; },
    clearTimeout: id => timers.delete(id),
    document,
    URL,
    Set,
    Number,
    Object,
    String,
    Array,
    TypeError,
    RangeError,
    console
  });
  new vm.Script(inlineScript, { filename: 'config.inline.js' }).runInContext(context);
  return { elementsById, elements, invokeCalls, secretCalls, timers, expireTimers: () => { const callbacks = [...timers.values()]; timers.clear(); callbacks.forEach(timer => timer.fn()); } };
}

async function settle() {
  await new Promise((resolve) => setImmediate(resolve));
  await new Promise((resolve) => setImmediate(resolve));
}

function callsFor(harness, handler) {
  return harness.invokeCalls.filter((call) => call.handler === handler);
}

test('inline controller parses and does not use direct fetch or innerHTML', () => {
  assert.doesNotThrow(() => new vm.Script(inlineScript));
  assert.doesNotMatch(inlineScript, /\bfetch\s*\(/);
  assert.doesNotMatch(inlineScript, /\.innerHTML\b/);
  assert.match(html, /<link rel="stylesheet" href="\/__aicode\/theme\.css">/);
  assert.match(html, /<script src="\/__aicode\/aicode\.js"><\/script>/);
});

test('saved key stays in secrets and never enters invoke args or rendered text', async () => {
  const harness = createPageHarness();
  await settle();
  const token = 'sensitive-fixture-value';
  harness.elementsById.get('apiKeyInput').value = `  ${token}  `;
  harness.elementsById.get('upstreamInput').value = ' https://upstream.example/api/v1/// ';
  harness.elementsById.get('saveButton').click();
  await settle();

  assert.equal(harness.secretCalls.length, 1);
  assert.match(harness.secretCalls[0].key, /^mmsp-stage-[a-f0-9]{32}$/);
  assert.equal(harness.secretCalls[0].deleted,true);
  assert.deepEqual(JSON.parse(harness.secretCalls[0].value), { upstream: 'https://upstream.example/api/v1', apiKey: token });
  const saveCalls = callsFor(harness, 'ui.save');
  assert.equal(saveCalls.length, 1);
  assert.equal(saveCalls[0].args.stagedKey,harness.secretCalls[0].key);
  assert.equal(saveCalls[0].args.activeId,'default');
  assert.deepEqual(JSON.parse(JSON.stringify(saveCalls[0].args.upstreams[0])), {
    upstream: 'https://upstream.example/api/v1', port: 8791, enabled:true,id:'default',name:'默认上游',
    timeoutMs: 180000, maxTokensCap: 8192, temperature: 'drop'
  });
  assert.equal(harness.elementsById.get('apiKeyInput').value, '');
  assert.ok(!JSON.stringify(harness.invokeCalls).includes(token));
  assert.ok(!JSON.stringify(harness.elementsById.get('notice').textContent).includes(token));
  assert.match(harness.elementsById.get('notice').textContent, /已保存/);
  assert.ok(harness.elements.every((element) => !element.textContent.includes(token)));
});

test('one form submission sends a single checked connect and does not fake a client request', async () => {
  const harness = createPageHarness();
  await settle();
  assert(harness.elementsById.get('configForm').submit().prevented);
  harness.elementsById.get('configForm').submit();
  await settle();
  assert.equal(callsFor(harness, 'ui.saveAndStart').length, 1);
  assert.equal(callsFor(harness, 'ui.saveAndStart')[0].args.verify,true);
  assert.equal(callsFor(harness,'ui.test').length,0);
  assert.equal(harness.elementsById.get('step3Card').dataset.done,'false');
  assert.equal(harness.elementsById.get('modelList').children.length,2);
  assert.equal(harness.secretCalls.length, 0);
});

test('base URL validation rejects unsafe URLs and inference routes', async (t) => {
  const cases = [
    ['https://user:pass@upstream.example/api/v1', 'embedded credentials'],
    ['https://upstream.example/api/v1?key=fixture', 'query string'],
    ['https://upstream.example/api/v1#fragment', 'fragment'],
    ['http://upstream.example/api/v1', 'remote plaintext'],
    ['https://upstream.example/api/v1/stream', 'stream route'],
    ['https://upstream.example/api/v1/models', 'models route'],
    ['https://upstream.example/api/v1/chat/completions', 'chat route'],
    ['https://upstream.example/api/v1/responses', 'responses route']
  ];
  for (const [url, name] of cases) {
    await t.test(name, async () => {
      const harness = createPageHarness();
      await settle();
      harness.elementsById.get('upstreamInput').value = url;
      harness.elementsById.get('saveButton').click();
      await settle();
      assert.equal(callsFor(harness, 'ui.save').length, 0);
      assert.equal(harness.secretCalls.length, 0);
      assert.match(harness.elementsById.get('notice').textContent, /地址|端口|超时|上限/);
    });
  }
});

test('runtime numeric settings enforce supported bounds including unlimited token cap', async (t) => {
  const cases = [
    ['portInput', '1023', 'below minimum port'],
    ['portInput', '65536', 'above maximum port'],
    ['timeoutInput', '9999', 'below minimum timeout'],
    ['timeoutInput', '600001', 'above maximum timeout'],
    ['maxTokensInput', '-1', 'negative token cap'],
    ['maxTokensInput', '1000001', 'above maximum token cap'],
    ['maxTokensInput', '', 'empty token cap']
  ];
  for (const [field, value, name] of cases) {
    await t.test(name, async () => {
      const harness = createPageHarness();
      await settle();
      harness.elementsById.get(field).value = value;
      harness.elementsById.get('saveButton').click();
      await settle();
      assert.equal(callsFor(harness, 'ui.save').length, 0);
      assert.match(harness.elementsById.get('notice').textContent, /地址|端口|超时|上限/);
    });
  }
  const unlimited = createPageHarness();
  await settle();
  unlimited.elementsById.get('maxTokensInput').value = '0';
  unlimited.elementsById.get('saveButton').click();
  await settle();
  assert.equal(callsFor(unlimited, 'ui.save').length, 1);
  assert.equal(callsFor(unlimited, 'ui.save')[0].args.upstreams[0].maxTokensCap, 0);
});

test('local HTTP is accepted and normalized without dropping inference paths', async () => {
  const harness = createPageHarness();
  await settle();
  harness.elementsById.get('upstreamInput').value = 'http://localhost:8080/custom/inference/path///';
  harness.elementsById.get('apiKeyInput').value = 'new-fixture';
  harness.elementsById.get('saveButton').click();
  await settle();
  assert.equal(callsFor(harness, 'ui.save')[0].args.upstreams[0].upstream, 'http://localhost:8080/custom/inference/path');
});

test('status refresh preserves unsaved form edits', async () => {
  const harness = createPageHarness();
  await settle();
  const upstream = harness.elementsById.get('upstreamInput');
  const port = harness.elementsById.get('portInput');
  upstream.value = 'https://edited.example/custom';
  port.value = '9999';
  harness.elementsById.get('refreshButton').click();
  await settle();
  assert.equal(upstream.value, 'https://edited.example/custom');
  assert.equal(port.value, '9999');
  assert.equal(callsFor(harness, 'ui.status').length, 2);
});

test('failed status shows host error instead of an endless loading title', async () => {
  const harness = createPageHarness({ invoke: async () => { throw Object.assign(new Error('未绑定二进制 host 请求: host.secrets.get'), { code: 'BINARY_UNSUPPORTED' }); } });
  await settle();
  assert.equal(harness.elementsById.get('runningLabel').textContent, '状态读取失败');
  assert.match(harness.elementsById.get('detailText').textContent, /BINARY_UNSUPPORTED/);
  assert.equal(harness.elementsById.get('refreshButton').disabled, false);
});

test('status timeout unlocks the page and late replies do not overwrite it', async () => {
  let complete;
  const harness = createPageHarness({ invoke: () => new Promise(resolve => { complete = resolve; }) });
  await settle();
  harness.expireTimers();
  await settle();
  assert.equal(harness.elementsById.get('runningLabel').textContent, '状态读取失败');
  assert.match(harness.elementsById.get('notice').textContent, /超时/);
  assert.equal(harness.elementsById.get('refreshButton').disabled, false);
  complete({ running: true, configured: true, config: {}, localBaseUrl: 'http://127.0.0.1:8791/v1' });
  await settle();
  assert.equal(harness.elementsById.get('runningLabel').textContent, '状态读取失败');
});

test('missing page bridge is reported and controls remain usable', async () => {
  const harness = createPageHarness({ noBridge: true });
  await settle();
  assert.equal(harness.elementsById.get('runningLabel').textContent, '状态读取失败');
  assert.match(harness.elementsById.get('notice').textContent, /桥|AiCode/);
  assert.equal(harness.elementsById.get('refreshButton').disabled, false);
});

test('status errors are visible but entered credentials are redacted', async () => {
  let fail = false;
  const token = 'test-saved-private-key';
  const harness = createPageHarness({ invoke: async (_handler, _args, status) => {
    if (fail) throw Object.assign(new Error('connection failed '+token), { code: 'TEST_ERROR' });
    const st=status();st.upstreams[0].lastError='port occupied';return st;
  } });
  await settle();
  assert.match(harness.elementsById.get('runtimeError').textContent, /端口/);
  fail = true;
  harness.elementsById.get('apiKeyInput').value = token;
  harness.elementsById.get('refreshButton').click();
  await settle();
  assert(!harness.elementsById.get('notice').textContent.includes(token));
});

test('adding a second upstream saves multi-upstream array and scoped secret', async () => {
  const harness = createPageHarness();
  await settle();
  harness.elementsById.get('addUpstreamButton').click();
  await settle();
  harness.elementsById.get('nameInput').value = '第二站点';
  harness.elementsById.get('upstreamInput').value = 'https://second.example/api/v1';
  harness.elementsById.get('apiKeyInput').value = 'second-secret-key';
  harness.elementsById.get('saveButton').click();
  await settle();
  assert.equal(harness.secretCalls.length, 1);
  assert.match(harness.secretCalls[0].key, /^mmsp-stage-/);
  const saveCalls = callsFor(harness, 'ui.save');
  assert.equal(saveCalls.length, 1);
  assert.equal(saveCalls[0].args.upstreams.length, 2);
  assert.equal(saveCalls[0].args.upstreams[1].name, '第二站点');
  assert.equal(saveCalls[0].args.upstreams[1].upstream, 'https://second.example/api/v1');
  harness.elementsById.get('testButton').click();
  await settle();
  assert.equal(callsFor(harness, 'ui.test').length, 1);
  assert.match(harness.elementsById.get('notice').textContent, /收到.*回复/);

  harness.elementsById.get('configForm').submit();
  await settle();
  assert.equal(callsFor(harness, 'ui.saveAndStart').length, 1);
  assert.match(harness.elementsById.get('notice').textContent, /收到.*回复/);

  const toggleBtn = harness.elementsById.get('toggleKeyButton');
  assert.equal(harness.elementsById.get('apiKeyInput').type, 'password');
  toggleBtn.click();
  assert.equal(harness.elementsById.get('apiKeyInput').type, 'text');
  toggleBtn.click();
  assert.equal(harness.elementsById.get('apiKeyInput').type, 'password');
});

test('first launch is blank, rejects placeholders and repairs the pasted endpoint only on request',async()=>{
  const h=createPageHarness({clipboard:' https://first.example/api/v1/stream ', invoke:async (_handler,_args,status)=>({...status(),saved:false})});
  await settle();const get=id=>h.elementsById.get(id);
  assert.equal(get('upstreamInput').value,'');assert.equal(get('apiKeyInput').value,'');assert.equal(get('services').hidden,true);
  get('upstreamInput').value='https://mmsp.example.com/api/v1';get('saveButton').click();await settle();
  assert.equal(callsFor(h,'ui.save').length,0);
  get('pasteUrl').click();await settle();assert.equal(get('fixUrl').hidden,false);
  get('fixUrl').click();assert.equal(get('upstreamInput').value,'https://first.example/api/v1');
  get('configForm').submit();await settle();assert.equal(h.secretCalls.length,0);
  assert.match(get('notice').textContent,/密钥/);
});
test('process restart retries status once, never retries billable tests or writes, preserves draft and redacts detail',async()=>{
  let initial=true;
  const h=createPageHarness({invoke:async(handler,_args,status)=>{
    if (handler==='ui.status'&&!initial) return status();
    initial=false;throw Object.assign(new Error('stdout 已关闭 secret-fixture'),{code:'PLUGIN_EXITED'});
  }});
  await settle();const get=id=>h.elementsById.get(id);
  assert.equal(callsFor(h,'ui.status').length,2);
  get('testButton').click();await settle();assert.equal(callsFor(h,'ui.test').length,1);
  get('apiKeyInput').value='secret-fixture';get('configForm').submit();await settle();
  assert.equal(callsFor(h,'ui.saveAndStart').length,1);assert.equal(h.secretCalls[0].deleted,true);
  assert.equal(get('apiKeyInput').value,'secret-fixture');assert.equal(get('apiKeyInput').type,'password');
  assert.match(get('notice').textContent,/刷新状态/);assert(!get('detailText').textContent.includes('secret-fixture'));
});
test('isolates selected service, guards unsaved key, scopes controls and requires removal confirmation',async()=>{
  const h=createPageHarness();await settle();const get=id=>h.elementsById.get(id);
  get('testButton').click();await settle();get('modelSearchInput').value='DEMO';get('modelSearchInput').fire('input');
  assert.equal(get('modelList').children.length,1);assert.equal(callsFor(h,'ui.models').length,0);
  get('addUpstreamButton').click();assert.equal(get('modelList').children.length,0);
  get('upstreamInput').value='https://two.example/v1';get('apiKeyInput').value='second-key';get('apiKeyInput').fire('input');
  get('upstreamTabs').children[0].click();assert.equal(get('apiKeyInput').value,'second-key');
  get('verifyInput').checked=false;get('configForm').submit();await settle();
  const payload=callsFor(h,'ui.saveAndStart')[0].args;
  assert.equal(payload.verify,false);assert.equal(payload.upstreams[1].name,'two.example');assert.equal(payload.upstreams[1].port,8792);
  assert.equal(get('step3Card').dataset.done,'false');assert.equal(get('step2Card').dataset.done,'true');
  get('stopButton').click();await settle();assert.equal(callsFor(h,'ui.stop')[0].args.id,payload.activeId);
  get('removeUpstreamButton').click();get('cancelRemove').click();assert.equal(callsFor(h,'ui.remove').length,0);
  get('removeUpstreamButton').click();get('confirmRemove').click();await settle();
  assert.equal(callsFor(h,'ui.remove')[0].args.id,payload.activeId);assert.equal(get('modelList').children.length,2);
});
test('only successful client chats complete the access step',async()=>{
  let n=0;
  const h=createPageHarness({invoke:async(_method,_args,status)=>{const st=status();Object.assign(st.upstreams[0],{successfulChats:n,running:true,requests:9});return st;}});
  await settle();assert.equal(h.elementsById.get('step3Card').dataset.done,'false');
  n++;h.elementsById.get('refreshButton').click();await settle();assert.equal(h.elementsById.get('step3Card').dataset.done,'true');
});
test('runtime, model, bind and model-copy controls call their handlers', async () => {
  const harness = createPageHarness();
  await settle();
  harness.elementsById.get('startButton').click();
  await settle();
  harness.elementsById.get('modelsButton').click();
  await settle();
  harness.elementsById.get('bindButton').click();
  await settle();

  harness.elementsById.get('stopButton').click();
  await settle();
  assert.equal(callsFor(harness, 'ui.start').length, 1);
  assert.equal(callsFor(harness, 'ui.stop').length, 1);
  assert.equal(callsFor(harness, 'ui.models').length, 1);
  assert.equal(callsFor(harness, 'ui.bind').length, 1);
  const modelButton = harness.elementsById.get('modelList').children[0].children[1];
  modelButton.click();
  await settle();
  assert.deepEqual(JSON.parse(JSON.stringify(callsFor(harness, 'ui.copyModel')[0].args)), { id:'default',model:'vision-model' });
});
