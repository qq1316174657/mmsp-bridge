import test from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { build } from 'esbuild';

const require = createRequire(import.meta.url);
for (const name of ['convert', 'fidelity', 'stream']) {
  await build({
    entryPoints: [`src/${name}.ts`],
    bundle: true,
    platform: 'node',
    format: 'cjs',
    outfile: `build-test/core-${name}.cjs`,
  });
}
const { buildRequest, BadRequest } = require('../build-test/core-convert.cjs');
const { FidelityStore, fidelityContextKey } = require('../build-test/core-fidelity.cjs');
const { TurnTranslator, EmptyResponseError, StreamProtocolError } = require('../build-test/core-stream.cjs');
const scope = 'https://upstream.test|credential-digest|session-1';
const store = () => new FidelityStore();
const request = (messages, extra = {}) => ({ model: 'model-a', messages, ...extra });
const config = (extra = {}) => ({
  upstream: 'https://upstream.test/v1', port: 8791, host: '127.0.0.1', autoStart: true,
  thinking: 'auto', reasoningField: 'reasoning_content', replayThinking: true,
  temperature: 'pass', maxTokensCap: 0, extraHeaders: {}, timeoutMs: 180000, modelsCacheMs: 300000,
  ...extra,
});
const text = (role, content) => ({ role, content });
const usage = { cached_tokens: 2, prompt_tokens: 3, thoughts_tokens: 4, response_tokens: 5 };
const delta = (type, item, extra = {}) => ({
  role: 'assistant', event_type: 'delta', content_items: [{ type, ...item }],
  usage_metadata: null, finish_reason: null, ...extra,
});
const stop = (finish_reason = 'stop', extra = {}) => ({
  role: 'assistant', event_type: 'stop', content_items: [], usage_metadata: usage,
  finish_reason, ...extra,
});
const translator = (field = 'reasoning_content', options = {}) =>
  new TurnTranslator('model-a', field, { id: 'completion-1', created: 10, ...options });

test('system and developer messages become system_prompt and user images retain order', () => {
  const built = buildRequest(request([
    text('system', 'system rule'),
    text('developer', 'developer rule'),
    { role: 'user', content: [
      { type: 'text', text: 'before' },
      { type: 'image_url', image_url: { url: 'https://img.test/a.png' } },
      { type: 'text', text: 'after' },
    ] },
  ]), { config: config(), store: store(), scope });
  assert.equal(built.config.system_prompt, 'system rule\n\ndeveloper rule');
  assert.deepEqual(built.messages, [{ role: 'user', content_items: [
    { type: 'text.done', text: 'before' },
    { type: 'image_url.done', image_url: 'https://img.test/a.png' },
    { type: 'text.done', text: 'after' },
  ] }]);
  assert.deepEqual(built.dropped, []);
});

test('tool schemas and prior tool results map without invented turns', () => {
  const built = buildRequest(request([
    text('user', 'run it'),
    { role: 'assistant', content: null, tool_calls: [{
      id: 'call-1', type: 'function', function: { name: 'lookup', arguments: '{"q":"x"}' },
    }] },
    { role: 'tool', tool_call_id: 'call-1', name: 'lookup', content: 'found' },
  ], { tools: [{ type: 'function', function: {
    name: 'lookup', description: 'Search', parameters: { type: 'object', properties: { q: { type: 'string' } } },
  } }] }), { config: config(), store: store(), scope });
  assert.deepEqual(built.messages, [
    { role: 'user', content_items: [{ type: 'text.done', text: 'run it' }] },
    { role: 'assistant', content_items: [{
      type: 'tool_call.done', name: 'lookup', arguments: '{"q":"x"}', tool_call_id: 'call-1',
    }] },
    { role: 'user', content_items: [{ type: 'tool_result.done', text: 'found', tool_call_id: 'call-1' }] },
  ]);
  assert.deepEqual(built.config.tools, [{ name: 'lookup', description: 'Search', parameters: {
    type: 'object', properties: { q: { type: 'string' } },
  } }]);
  assert.equal(built.messages.some((message) => message.content_items.some((item) => item.text === 'Continue.')), false);
});

test('adjacent equal roles merge but turns are never reordered', () => {
  const built = buildRequest(request([
    text('user', 'one'), text('user', 'two'), text('assistant', 'answer'), text('user', 'three'),
  ]), { config: config(), store: store(), scope });
  assert.deepEqual(built.messages.map((message) => message.role), ['user', 'assistant', 'user']);
  assert.deepEqual(built.messages[0].content_items.map((item) => item.text), ['one', 'two']);
  assert.deepEqual(built.messages[2].content_items.map((item) => item.text), ['three']);
});

test('invalid roles, content parts and tool results fail instead of being discarded', () => {
  for (const messages of [
    [text('critic', 'no mapping')],
    [{ role: 'user', content: [{ type: 'input_audio', input_audio: { data: 'x' } }] }],
    [text('user', 'start'), { role: 'tool', tool_call_id: 'missing', content: 'result' }],
    [text('user', 'start'), { role: 'assistant', tool_calls: [{ id: 'bad', function: { name: 'f', arguments: '[]' } }] }],
    [text('user', 'start'), { role: 'assistant', tool_calls: [{ id: 'bad', function: { name: 'f', arguments: '{' } }] }],
    [text('user', 'start'), { role: 'assistant', tool_calls: [{ id: 'bad', function: { name: 'f', arguments: '{}' } }] }],
  ]) {
    assert.throws(() => buildRequest(request(messages), { config: config(), store: store(), scope }), BadRequest);
  }
});

test('unsupported strict formats and non-neutral unsupported sampling fail explicitly', () => {
  const base = [text('user', 'question')];
  for (const extra of [
    { response_format: { type: 'json_schema', json_schema: { name: 'x', strict: true, schema: { type: 'object' } } } },
    { response_format: { type: 'json_object' } },
    { top_p: 0.4 }, { presence_penalty: 0.2 }, { frequency_penalty: -0.1 }, { stop: ['halt'] },
    { seed: 7 }, { n: 2 },
  ]) assert.throws(() => buildRequest(request(base, extra), { config: config(), store: store(), scope }), BadRequest);
  assert.equal(buildRequest(request(base, { top_p: 1, presence_penalty: 0, frequency_penalty: 0, n: 1 }), {
    config: config(), store: store(), scope,
  }).dropped.length, 0);
});

test('temperature is dropped only by explicit configuration and thinking off maps to none', () => {
  const message = [text('user', 'question')];
  const dropped = buildRequest(request(message, { temperature: 0.2 }), {
    config: config({ temperature: 'drop' }), store: store(), scope,
  });
  assert.deepEqual(dropped.dropped, ['temperature']);
  const normal = buildRequest(request(message, { temperature: 0.2, reasoning_effort: 'high' }), {
    config: config({ thinking: 'off' }), store: store(), scope,
  });
  assert.equal(normal.config.temperature, 0.2);
  assert.equal(normal.config.thinking_level, 'none');
});

test('fidelity cache requires scope and exact match including tool names', () => {
  const cache = store();
  const items = [{ type: 'thinking.done', thinking: 'private', fidelity: { signature: { bytes: [1, 2] } } },
    { type: 'text.done', text: 'answer' },
    { type: 'tool_call.done', name: 'lookup', arguments: '{"q":1}', tool_call_id: 'call-1' }];
  cache.remember('model-a', 'answer', ['call-1'], ['{"q":1}'], items);
  assert.equal(cache.size, 0);
  cache.remember('model-a', 'answer', ['call-1'], ['{"q":1}'], items, scope);
  const hit = cache.exact('model-a', 'answer', ['call-1'], ['{"q":1}'], scope, ['lookup']);
  assert.deepEqual(hit, items);
  assert.equal(cache.exact('model-a', 'edited', ['call-1'], ['{"q":1}'], scope, ['lookup']), null);
  assert.equal(cache.exact('model-a', 'answer', ['call-1'], ['{"q":1}'], scope, ['other']), null);
  hit[0].fidelity.signature.bytes[0] = 99;
  assert.equal(cache.exact('model-a', 'answer', ['call-1'], ['{"q":1}'], scope, ['lookup'])[0].fidelity.signature.bytes[0], 1);
});

test('fidelity cache distinguishes prior conversation context', () => {
  const cache = store();
  const items = [{ type: 'thinking.done', thinking: 'reason', fidelity: { signature: 'one' } }];
  cache.remember('model-a', 'answer', [], [], items, scope, [], 'history-a');
  assert.equal(cache.exact('model-a', 'answer', [], [], scope, [], 'history-b'), null);
});

test('fidelity cache enforces entry and byte bounds', () => {
  const bounded = new FidelityStore({ maxEntries: 1, maxBytes: 4096, ttlMs: 5000 });
  const marker = (value) => [{ type: 'thinking.done', thinking: value, fidelity: { marker: value } }];
  bounded.remember('model-a', 'first', [], [], marker('first'), scope);
  bounded.remember('model-a', 'second', [], [], marker('second'), scope);
  assert.equal(bounded.size, 1);
  assert.equal(bounded.exact('model-a', 'first', [], [], scope, []), null);
  assert.equal(bounded.exact('model-a', 'second', [], [], scope, [])[0].thinking, 'second');
  const tooSmall = new FidelityStore({ maxEntries: 2, maxBytes: 8, ttlMs: 5000 });
  tooSmall.remember('model-a', 'large', [], [], marker('large'), scope);
  assert.equal(tooSmall.size, 0);
});

test('request replay uses the exact scoped history and system prompt', () => {
  const cache = store();
  const context = buildRequest(request([text('system', 'root'), text('user', 'question')]), {
    config: config(), store: cache, scope,
  });
  const replayItems = [
    { type: 'thinking.done', thinking: 'reason', fidelity: { signature: { token: 1 } } },
    { type: 'text.done', text: 'answer' },
  ];
  cache.remember('model-a', 'answer', [], [], replayItems, scope, [],
    fidelityContextKey(context.messages, context.config.system_prompt));
  const exact = buildRequest(request([
    text('system', 'root'), text('user', 'question'),
    { role: 'assistant', content: 'answer', reasoning_content: 'reason' },
  ]), { config: config(), store: cache, scope });
  assert.deepEqual(exact.messages[1].content_items, replayItems);
  const changedSystem = buildRequest(request([
    text('system', 'changed'), text('user', 'question'),
    { role: 'assistant', content: 'answer', reasoning_content: 'reason' },
  ]), { config: config(), store: cache, scope });
  assert.equal(changedSystem.messages[1].content_items.some((item) => item.fidelity), false);
});

test('fidelity cache retains the complete deeply cloned turn and expires entries', () => {
  let now = 100;
  const cache = new FidelityStore({ maxEntries: 4, maxBytes: 4096, ttlMs: 50, now: () => now });
  const items = [
    { type: 'text.done', text: 'reply' },
    { type: 'thinking.done', thinking: 'thought', fidelity: { nested: [{ value: 1 }] } },
  ];
  cache.remember('model-a', 'reply', [], [], items, scope);
  items[0].text = 'mutated';
  const hit = cache.exact('model-a', 'reply', [], [], scope, []);
  assert.equal(hit.length, 2);
  assert.equal(hit[0].text, 'reply');
  hit[1].fidelity.nested[0].value = 9;
  assert.equal(cache.exact('model-a', 'reply', [], [], scope, [])[1].fidelity.nested[0].value, 1);
  now = 151;
  assert.equal(cache.exact('model-a', 'reply', [], [], scope, []), null);
  assert.equal(cache.size, 0);
});

test('text and thinking stream live; stop usage sums cached and thought tokens', () => {
  const turn = translator('both');
  assert.equal(turn.push(delta('text.delta', { text: 'Hi' }))[0].choices[0].delta.content, 'Hi');
  turn.push(delta('text.done', { text: 'Hi' }));
  const thoughtChunk = turn.push(delta('thinking.delta', { thinking: 'why' }))[0];
  assert.equal(thoughtChunk.choices[0].delta.reasoning, 'why');
  turn.push(delta('thinking.done', { thinking: 'why' }));
  turn.push(stop());
  assert.equal(turn.result().usage.prompt_tokens, 5);
  assert.equal(turn.result().usage.completion_tokens, 9);
  assert.equal(turn.result().finishReason, 'stop');
  assert.equal(turn.toCompletion().choices[0].message.content, 'Hi');
  assert.equal(turn.usageChunk().usage.total_tokens, 14);
});

test('tool call is emitted only once complete and valid object arguments are parsed', () => {
  const turn = translator();
  assert.deepEqual(turn.push(delta('tool_call.delta', { name: 'lookup', tool_call_id: 'call-1', arguments: '{"x":' })), []);
  assert.deepEqual(turn.push(delta('tool_call.delta', { name: '', tool_call_id: '', arguments: '1}' })), []);
  const chunks = turn.push(delta('tool_call.done', {
    name: 'lookup', tool_call_id: 'call-1', arguments: '{"x":1}',
  }));
  assert.equal(chunks.length, 1);
  assert.equal(chunks[0].choices[0].delta.tool_calls[0].function.arguments, '{"x":1}');
  turn.push(stop('tool_call'));
  assert.equal(turn.result().toolCalls[0].name, 'lookup');
  assert.equal(turn.result().finishReason, 'tool_calls');
});

test('duplicate complete tool call ids are rejected', () => {
  const turn = translator();
  turn.push(delta('tool_call.delta', { name: 'lookup', tool_call_id: 'call-1', arguments: '{}' }));
  turn.push(delta('tool_call.done', { name: 'lookup', tool_call_id: 'call-1', arguments: '{}' }));
  turn.push(delta('tool_call.delta', { name: 'lookup', tool_call_id: 'call-1', arguments: '{}' }));
  assert.throws(() => turn.push(delta('tool_call.done', { name: 'lookup', tool_call_id: 'call-1', arguments: '{}' })), StreamProtocolError);
});

test('invalid or non-object tool arguments are rejected without exposing their contents', () => {
  for (const args of ['{"secret":"value"', '[]', 'null', '"string"']) {
    const turn = translator();
    turn.push(delta('tool_call.delta', { name: 'f', tool_call_id: 'id', arguments: args }));
    assert.throws(() => turn.push(delta('tool_call.done', { name: 'f', tool_call_id: 'id', arguments: args })), error =>
      error instanceof StreamProtocolError && !error.message.includes('secret') && !error.message.includes('value'));
  }
});

test('stream roles, group boundaries, done prefixes, stop metadata and result timing are validated', () => {
  const wrongRole = translator();
  assert.throws(() => wrongRole.push(delta('text.delta', { text: 'x' }, { role: 'user' })), StreamProtocolError);
  const crossing = translator();
  crossing.push(delta('text.delta', { text: 'x' }));
  assert.throws(() => crossing.push(delta('thinking.delta', { thinking: 'y' })), StreamProtocolError);
  const prefix = translator();
  prefix.push(delta('text.delta', { text: 'x' }));
  assert.throws(() => prefix.push(delta('text.done', { text: 'different' })), StreamProtocolError);
  const noStop = translator();
  assert.throws(() => noStop.result(), StreamProtocolError);
  assert.throws(() => noStop.push(stop('stop', { usage_metadata: null })), StreamProtocolError);
  const duplicate = translator();
  duplicate.push(delta('text.delta', { text: 'x' }));
  duplicate.push(delta('text.done', { text: 'x' }));
  duplicate.push(stop());
  assert.throws(() => duplicate.push(stop()), StreamProtocolError);
  assert.throws(() => translator().push({ ...stop(), event_type: 'delta' }), StreamProtocolError);
});

test('length finish reason takes priority over tool calls', () => {
  const turn = translator();
  turn.push(delta('tool_call.delta', { name: 'f', tool_call_id: 'id', arguments: '{}' }));
  turn.push(delta('tool_call.done', { name: 'f', tool_call_id: 'id', arguments: '{}' }));
  const chunks = turn.push(stop('length'));
  assert.equal(chunks[0].choices[0].finish_reason, 'length');
});

test('thinking-only stop raises EmptyResponseError and inline thinking remains opaque', () => {
  const turn = translator();
  turn.push(delta('thinking.delta', { thinking: 'secret', fidelity: { signature: 'opaque' } }));
  turn.push(delta('thinking.done', { thinking: 'secret', fidelity: { signature: 'opaque' } }));
  turn.push(delta('inline_thinking.delta', { data: 'AQI=', mime_type: 'application/octet-stream' }));
  turn.push(delta('inline_thinking.done', { data: 'AQI=', mime_type: 'application/octet-stream' }));
  assert.throws(() => turn.push(stop()), EmptyResponseError);
  const visible = translator();
  visible.push(delta('inline_thinking.delta', { data: 'AQI=', mime_type: 'application/octet-stream', fidelity: { blob: 'kept' } }));
  visible.push(delta('inline_thinking.done', { data: 'AQI=', mime_type: 'application/octet-stream', fidelity: { blob: 'kept' } }));
  visible.push(delta('text.delta', { text: 'answer' }));
  visible.push(delta('text.done', { text: 'answer' }));
  visible.push(stop());
  assert.equal(visible.result().items[0].fidelity.blob, 'kept');
});

test('inline thinking buffers are combined as bytes without base64 string concatenation', () => {
  const turn = translator();
  turn.push(delta('inline_thinking.delta', { data: Buffer.from([0xff]), mime_type: 'application/octet-stream' }));
  turn.push(delta('inline_thinking.delta', { data: Buffer.from([0x00, 0x41]), mime_type: 'application/octet-stream' }));
  turn.push(delta('inline_thinking.done', { data: Buffer.from([0xff, 0x00, 0x41]), mime_type: 'application/octet-stream' }));
  turn.push(delta('text.delta', { text: 'answer' }));
  turn.push(delta('text.done', { text: 'answer' }));
  turn.push(stop());
  assert.equal(turn.result().items[0].type, 'inline_thinking.done');
});

test('unsupported generated media, embeddings and webtool output fail explicitly', () => {
  for (const [type, item] of [
    ['inline_data.delta', { data: 'AQI=', mime_type: 'image/png' }],
    ['embedding.delta', { embedding: [0.1] }],
    ['webtool.delta', { webdata: [] }],
  ]) assert.throws(() => translator().push(delta(type, item)), StreamProtocolError);
});

test('stop requires a valid finish reason and usage; post-stop and oversized streams fail', () => {
  for (const finish_reason of [null, 'unknown-finish']) {
    assert.throws(() => translator().push(stop(finish_reason)), StreamProtocolError);
  }
  assert.throws(() => translator().push(stop('stop', { usage_metadata: { ...usage, prompt_tokens: -1 } })), StreamProtocolError);
  const turn = translator('reasoning_content', { maxBytes: 30 });
  assert.throws(() => turn.push(delta('text.delta', { text: 'x'.repeat(40) })), StreamProtocolError);
});
