import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { build } from 'esbuild';
const require = createRequire(import.meta.url);
await build({ entryPoints: ['src/mmsp-client.ts'], bundle: true, platform: 'node', format: 'cjs', outfile: 'build-test/http.cjs' });
const { listModels, streamResponse, normalizeBaseUrl, sseData } = require('../build-test/http.cjs');
async function server(t, handler) {
  const app = http.createServer(handler);
  app.listen(0, '127.0.0.1');
  await once(app, 'listening');
  t.after(() => { app.closeAllConnections(); app.close(); });
  return `http://127.0.0.1:${app.address().port}/v1`;
}
const body = {model:'demo',messages:[{role:'user',content_items:[{type:'text.done',text:'hi'}]}],config:{}};
const stop = {role:'assistant',event_type:'stop',content_items:[],usage_metadata:{cached_tokens:0,prompt_tokens:1,thoughts_tokens:0,response_tokens:1},finish_reason:'stop'};
async function collect(iter) { const out=[]; for await(const item of iter) out.push(item); return out; }
test('reject embedded credentials, query, plaintext remote and inference routes', () => {
  for (const url of ['https://u:p@a.test/v1','https://a.test/v1?key=x','http://remote.test/v1','https://a.test/v1/stream','file:///etc/passwd']) assert.throws(()=>normalizeBaseUrl(url));
  assert.equal(normalizeBaseUrl('https://mmsp.example.com/api/v1/'),'https://mmsp.example.com/api/v1');
});
test('models auth and malformed listing do not silently succeed', async t => {
  const url = await server(t,(req,res)=>{ assert.equal(req.headers.authorization,'Bearer test-upstream'); res.end('{"oops":[]}'); });
  await assert.rejects(listModels({baseUrl:url,apiKey:'test-upstream',timeoutMs:1000}),/model/i);
});
test('model fields are validated and metadata preserved',async t=>{
  const url = await server(t,(req,res)=>res.end(JSON.stringify({data:[{id:'demo',context_window:32768,owned_by:'fixture'}]})));
  const models=await listModels({baseUrl:url,apiKey:'test-upstream',timeoutMs:1000});
  assert.equal(models[0].context_window,32768);
});
test('HTTP refusals preserve status and redact keys',async t=>{
  const url=await server(t,(req,res)=>{res.writeHead(403);res.end(JSON.stringify({error:{type:'permission_error',code:'vip_required',message:'test-upstream rejected'}}));});
  await assert.rejects(listModels({baseUrl:url,apiKey:'test-upstream',timeoutMs:1000}),e=>e.status===403&&!e.message.includes('test-upstream')&&e.detail.code==='vip_required');
});
test('upstream keys echoed in error type and code are not returned',async t=>{
  const url=await server(t,(_req,res)=>{res.writeHead(403);res.end(JSON.stringify({error:{type:'test-upstream',code:'test-upstream',message:'test-upstream'}}));});
  await assert.rejects(listModels({baseUrl:url,apiKey:'test-upstream',timeoutMs:1000}),e=>!JSON.stringify(e).includes('test-upstream')&&!e.message.includes('test-upstream'));
});
test('redirects are refused without credential forwarding',async t=>{
  let next=0;
  const dst=await server(t,(_req,res)=>{next++;res.end('{"data":[]}');});
  const url=await server(t,(_req,res)=>{res.writeHead(307,{Location:dst+'/models'});res.end();});
  await assert.rejects(listModels({baseUrl:url,apiKey:'test-upstream',timeoutMs:1000})); assert.equal(next,0);
});
test('SSE UTF8 and CRLF chunk boundaries, comments and multiline data',async()=>{
  const text=': ping\r\ndata: {"s":\r\ndata: "你好"}\r\n\r\ndata: [DONE]\r\n\r\n';
  const bytes=Buffer.from(text);
  const input=new ReadableStream({start(c){for(const byte of bytes)c.enqueue(Uint8Array.of(byte));c.close();}});
  assert.deepEqual(await collect(sseData(input)),['{"s":\n"你好"}','[DONE]']);
});
test('SSE event size is bounded',async()=>{
  const input=new ReadableStream({start(c){c.enqueue(Buffer.from('data: '+ 'x'.repeat(80)));c.close();}});
  await assert.rejects(collect(sseData(input,32)),/limit|large/i);
});
test('unfinished SSE block and invalid UTF8 fail explicitly',async()=>{
  for(const bytes of [Buffer.from('data: {}'),Uint8Array.from([100,97,116,97,58,32,255,10,10])]){
    const input=new ReadableStream({start(c){c.enqueue(bytes);c.close();}});await assert.rejects(collect(sseData(input)));
  }
});
test('events after stop are rejected instead of reported as success',async t=>{
  const url=await server(t,(_req,res)=>{res.writeHead(200,{'Content-Type':'text/event-stream'});res.end(`data: ${JSON.stringify(stop)}\n\ndata: ${JSON.stringify(stop)}\n\n`);});
  await assert.rejects(collect(streamResponse(body,{baseUrl:url,apiKey:'test-upstream',timeoutMs:1000})),/after stop/);
});
test('missing stop and wrong content type are explicit failures',async t=>{
  const url=await server(t,(req,res)=>{res.writeHead(200,{'Content-Type':'text/event-stream'});res.end('data: [DONE]\n\n');});
  await assert.rejects(collect(streamResponse(body,{baseUrl:url,apiKey:'test-upstream',timeoutMs:1000})),/stop/i);
  const html=await server(t,(req,res)=>res.end('<html>not SSE</html>'));
  await assert.rejects(collect(streamResponse(body,{baseUrl:html,apiKey:'test-upstream',timeoutMs:1000})),/content|SSE/i);
});
test('total timeout applies after headers and closes silent upstream',async t=>{
  let closed;const done=new Promise(resolve=>{closed=resolve;});
  const url=await server(t,(req,res)=>{res.writeHead(200,{'Content-Type':'text/event-stream'});res.flushHeaders();res.on('close',closed);});
  await assert.rejects(collect(streamResponse(body,{baseUrl:url,apiKey:'test-upstream',timeoutMs:80})),/timeout|timed/i);
  await Promise.race([done,new Promise((_,reject)=>{const id=setTimeout(()=>reject(new Error('connection leaked')),1000);id.unref();})]);
});
test('model listing filters out ASR/TTS/embedding/search/image/video non-chat models',async t=>{
  const url=await server(t,(_req,res)=>res.end(JSON.stringify({data:[
    {id:'deepseek-asr'},{id:'deepseek-fetch'},{id:'deepseek-flash'},{id:'deepseek-search'},{id:'deepseek-tts'},
    {id:'gemini-3.8-flash'},{id:'gemini-3.8-flash-tts'},{id:'gemini-embedding-2'},{id:'gemini-nano-banana-3'},{id:'gemini-omni-1.2-flash'}
  ]})));
  const models=await listModels({baseUrl:url,apiKey:'test-upstream',timeoutMs:1000});
  assert.deepEqual(models.map(m=>m.id),['deepseek-flash','gemini-3.8-flash']);
});
test('non-chat-only catalogs stay empty',async t=>{
  const url=await server(t,(_req,res)=>res.end(JSON.stringify({data:[{id:'demo-tts'},{id:'voice-asr'}]})));
  assert.deepEqual(await listModels({baseUrl:url,apiKey:'test-upstream'}),[]);
});
test('abort cancels stream and successful stop is accepted',async t=>{
  const abort=new AbortController();abort.abort();
  const url=await server(t,(_req,res)=>{res.writeHead(200,{'Content-Type':'text/event-stream'});res.end(`data: ${JSON.stringify(stop)}\n\ndata: [DONE]\n\n`);});
  await assert.rejects(collect(streamResponse(body,{baseUrl:url,apiKey:'test-upstream',signal:abort.signal,timeoutMs:1000})));
  assert.equal((await collect(streamResponse(body,{baseUrl:url,apiKey:'test-upstream',timeoutMs:1000}))).length,1);
});
