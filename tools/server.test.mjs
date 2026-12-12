import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { build } from 'esbuild';
const require=createRequire(import.meta.url);
await build({entryPoints:['src/bridge-server.ts','src/runtime.ts','src/types.ts'],bundle:true,platform:'node',format:'cjs',outdir:'build-test/server'});
const {BridgeServer}=require('../build-test/server/bridge-server.js');
const {PluginRuntime}=require('../build-test/server/runtime.js');
const {DEFAULT_CONFIG}=require('../build-test/server/types.js');
const key='fixture-local-credential-01234567890123456789';
const upstreamKey='fixture-upstream-credential-0123456789';
const headers={Authorization:`Bearer ${key}`,'Content-Type':'application/json','X-MMSP-Session-Id':'session-a'};
const user={role:'user',content:'hello'};
const request={model:'demo',messages:[user]};
const usage={cached_tokens:2,prompt_tokens:3,thoughts_tokens:5,response_tokens:7};
const delta=item=>({role:'assistant',event_type:'delta',content_items:[item],usage_metadata:null,finish_reason:null});
const stop={role:'assistant',event_type:'stop',content_items:[],usage_metadata:usage,finish_reason:'stop'};
const textEvents=[delta({type:'text.delta',text:'你好',fidelity:{signature:'fixture-signature'}}),delta({type:'text.done',text:'你好',fidelity:{signature:'fixture-signature'}}),stop];
function send(res,events=textEvents){res.writeHead(200,{'Content-Type':'text/event-stream'});res.end(events.map(e=>`data: ${JSON.stringify(e)}\n\n`).join('')+'data: [DONE]\n\n');}
async function port(){const s=http.createServer();s.listen(0,'127.0.0.1');await once(s,'listening');const p=s.address().port;await new Promise(r=>s.close(r));return p;}
async function fixture(t,handler){
  const seen=[];
  const upstream=http.createServer(async(req,res)=>{
    const chunks=[];for await(const chunk of req)chunks.push(chunk);
    const body=chunks.length?JSON.parse(Buffer.concat(chunks)):null;
    seen.push({path:req.url,body,auth:req.headers.authorization});
    if(handler)return handler(req,res,body,seen.length);
    if(req.url==='/v1/models'){res.end(JSON.stringify({data:[{id:'demo',context_window:32768}]}));return;}
    send(res);
  });
  upstream.listen(0,'127.0.0.1');await once(upstream,'listening');
  const config={...DEFAULT_CONFIG,port:await port(),upstream:`http://127.0.0.1:${upstream.address().port}/v1`};
  const bridge=new BridgeServer({config,credentials:{upstream:config.upstream,apiKey:upstreamKey},localKey:key});
  await bridge.start();
  t.after(async()=>{await bridge.stop();upstream.closeAllConnections();await new Promise(r=>upstream.close(r));});
  return {bridge,seen,config,url:bridge.baseUrl};
}
const post=(url,body,h=headers)=>fetch(url+'/chat/completions',{method:'POST',headers:h,body:JSON.stringify(body)});
test('local auth gates both chat and model listing',async t=>{
  const f=await fixture(t);
  assert.equal((await fetch(f.url+'/models')).status,401);
  assert.equal((await post(f.url,request,{'Content-Type':'application/json'})).status,401);
  assert.equal(f.seen.length,0);
});
test('models and nonstream chat roundtrip correct routes, text, usage',async t=>{
  const f=await fixture(t);
  const models=await(await fetch(f.url+'/models',{headers})).json();assert.equal(models.data[0].context_window,32768);
  const res=await post(f.url,request);assert.equal(res.status,200);
  const data=await res.json();assert.equal(data.choices[0].message.content,'你好');assert.equal(data.usage.total_tokens,17);
  assert.deepEqual(f.seen.map(x=>x.path),['/v1/models','/v1/stream']);
  assert.equal(f.seen[1].body.messages[0].content_items[0].type,'text.done');
  assert.equal(f.seen[1].body.messages[0].content,undefined);
  assert.equal(f.seen[1].auth,`Bearer ${upstreamKey}`);
});
test('SSE renders once and usage chunk closes before DONE',async t=>{
  const f=await fixture(t);const res=await post(f.url,{...request,stream:true,stream_options:{include_usage:true}});
  assert.equal(res.status,200);const text=await res.text();
  const parts=text.split('\n').filter(x=>x.startsWith('data: ')).map(x=>x.slice(6));
  assert.equal(parts.at(-1),'[DONE]');
  const parsed=parts.slice(0,-1).map(JSON.parse);
  assert.equal(parsed.flatMap(x=>x.choices).map(c=>c.delta.content??'').join(''),'你好');
  assert.equal(parsed.at(-1).usage.total_tokens,17);
});
test('signed reply is replayed whole only in the original session',async t=>{
  const f=await fixture(t);const data=await(await post(f.url,request)).json();
  const next={model:'demo',messages:[user,data.choices[0].message,{role:'user',content:'again'}]};
  await(await post(f.url,next)).text();
  assert.equal(f.seen[1].body.messages[1].content_items[0].fidelity.signature,'fixture-signature');
  await(await post(f.url,next,{...headers,'X-MMSP-Session-Id':'other'})).text();
  assert.equal(f.seen[2].body.messages[1].content_items[0].fidelity,undefined);
});
test('tool declarations, signed tool calls and results roundtrip across two turns',async t=>{
  const argumentsText='{"amount":900719925474099312345}';
  const think={type:'thinking.done',thinking:'fixture thought',fidelity:{signature:'fixture-thought-signature'}};
  const call={type:'tool_call.done',name:'calculate',tool_call_id:'call-1',arguments:argumentsText};
  const f=await fixture(t,(_req,res,body)=>{
    if(body.messages.at(-1).content_items.some(x=>x.type==='tool_result.done'))return send(res);
    send(res,[delta({type:'thinking.delta',thinking:'fixture thought',fidelity:think.fidelity}),delta(think),delta({type:'text.delta',text:'checking'}),delta({type:'text.done',text:'checking'}),delta({type:'tool_call.delta',name:call.name,tool_call_id:call.tool_call_id,arguments:argumentsText}),delta(call),{...stop,finish_reason:'tool_call'}]);
  });
  const tools=[{type:'function',function:{name:'calculate',description:'test',parameters:{type:'object',properties:{amount:{type:'number'}}}}}];
  const first=await(await post(f.url,{...request,tools})).json();
  const assistant=first.choices[0].message;
  assert.equal(assistant.tool_calls[0].function.arguments,argumentsText);
  assert.equal(first.choices[0].finish_reason,'tool_calls');
  assert.equal(f.seen[0].body.config.tools[0].name,'calculate');
  const second=await post(f.url,{...request,tools,messages:[user,assistant,{role:'tool',tool_call_id:'call-1',content:'42'}]});
  assert.equal(second.status,200);await second.text();
  assert.deepEqual(f.seen[1].body.messages[1].content_items.map(x=>x.type),['thinking.done','text.done','tool_call.done']);
  assert.equal(f.seen[1].body.messages[1].content_items[0].fidelity.signature,think.fidelity.signature);
  assert.equal(f.seen[1].body.messages[2].content_items[0].tool_call_id,'call-1');
});
test('identical replies in later turns retain the right signature for each history',async t=>{
  const f=await fixture(t,(_req,res,_body,n)=>send(res,[delta({type:'text.delta',text:'OK',fidelity:{signature:`sig-${n}`}}),delta({type:'text.done',text:'OK',fidelity:{signature:`sig-${n}`}}),stop]));
  const system={role:'system',content:'use short replies'};
  const first=await(await post(f.url,{model:'demo',messages:[system,user]})).json();
  const secondMessages=[system,user,first.choices[0].message,{role:'user',content:'second question'}];
  const second=await(await post(f.url,{model:'demo',messages:secondMessages})).json();
  await(await post(f.url,{model:'demo',messages:[...secondMessages,second.choices[0].message,{role:'user',content:'third question'}]})).text();
  const assistantItems=f.seen[2].body.messages.filter(m=>m.role==='assistant').map(m=>m.content_items[0]);
  assert.deepEqual(assistantItems.map(i=>i.fidelity.signature),['sig-1','sig-2']);
});
test('unsupported inputs fail before upstream and no invented results',async t=>{
  const f=await fixture(t);
  for(const body of [ {...request,stream:'yes'}, {...request,stop:'END'}, {model:'demo',messages:[{role:'tool',tool_call_id:'orphan',content:'x'}]} ]){
    const res=await post(f.url,body);assert.equal(res.status,400);await res.text();
  }
  assert.equal(f.seen.length,0);
});
test('upstream rejection retains HTTP status for streaming and listing',async t=>{
  const f=await fixture(t,(_req,res)=>{res.writeHead(429);res.end(JSON.stringify({error:{type:'RateLimitError',message:`rate limited ${upstreamKey}`,code:'rate_limit'}}));});
  for(const res of [await post(f.url,{...request,stream:true}),await fetch(f.url+'/models',{headers})]){assert.equal(res.status,429);const text=await res.text();assert(!text.includes(upstreamKey));}
});
test('midstream errors never end as successful finish',async t=>{
  const f=await fixture(t,(_req,res)=>send(res,[delta({type:'text.delta',text:'partial'}),{error:{type:'Failure',message:'failed'}}]));
  const res=await post(f.url,{...request,stream:true});const text=await res.text();
  assert(text.includes('"error"'));assert(!text.includes('"finish_reason":"stop"'));
});
test('incomplete tool arguments are never exposed to the host as a tool call',async t=>{
  const f=await fixture(t,(_req,res)=>send(res,[delta({type:'tool_call.delta',name:'read',tool_call_id:'c1',arguments:'{"a":'}),{error:{type:'ToolCallArgumentParseError',message:'bad arguments'}}]));
  const res=await post(f.url,{...request,stream:true});const text=await res.text();assert(!text.includes('"tool_calls"'));assert(text.includes('"error"'));
});
test('completed tools are withheld if a later stream error invalidates the turn',async t=>{
  const f=await fixture(t,(_req,res)=>send(res,[delta({type:'tool_call.delta',name:'read',tool_call_id:'c1',arguments:'{}'}),delta({type:'tool_call.done',name:'read',tool_call_id:'c1',arguments:'{}'}),{error:{type:'Failure',message:'failed after tool'}}]));
  const res=await post(f.url,{...request,stream:true});const text=await res.text();
  assert(text.includes('"error"'));assert(!text.includes('"tool_calls"'));
});
test('stop cancels an active stream and releases listener',async t=>{
  let opened;const ready=new Promise(r=>opened=r);let closed;const done=new Promise(r=>closed=r);
  const f=await fixture(t,(_req,res)=>{res.writeHead(200,{'Content-Type':'text/event-stream'});res.flushHeaders();res.on('close',closed);opened();});
  const pending=post(f.url,{...request,stream:true}).then(r=>r.text()).catch(()=>null);
  await ready;await f.bridge.stop();await pending;await done;
  assert.equal(f.bridge.status().running,false);
});
test('client disconnect cancels the upstream request',async t=>{
  let opened;const ready=new Promise(r=>opened=r);let closed;const done=new Promise(r=>closed=r);
  const f=await fixture(t,(_req,res)=>{res.writeHead(200,{'Content-Type':'text/event-stream'});res.flushHeaders();res.once('close',closed);opened();});
  const abort=new AbortController();
  const requestPromise=fetch(f.url+'/chat/completions',{method:'POST',headers,body:JSON.stringify(request),signal:abort.signal}).then(r=>r.text());
  await ready;abort.abort();await assert.rejects(requestPromise);await done;
});
test('silent accepted upstream sends a local keep-alive before first model token',async t=>{
  const f=await fixture(t,(_req,res)=>{res.writeHead(200,{'Content-Type':'text/event-stream'});res.flushHeaders();});
  const controller=new AbortController();
  const res=await fetch(f.url+'/chat/completions',{method:'POST',headers,body:JSON.stringify({...request,stream:true}),signal:controller.signal});
  assert.equal(res.status,200);
  const reader=res.body.getReader();
  try {const first=await reader.read();assert.match(new TextDecoder().decode(first.value),/: keep-alive/);}
  finally {controller.abort();await reader.cancel().catch(()=>{});reader.releaseLock();}
});
test('model lookup failure never writes success headers',async t=>{
  const f=await fixture(t,(_req,res)=>{res.writeHead(401);res.end(JSON.stringify({error:'wrong key'}));});
  const res=await fetch(f.url+'/models',{headers});assert.equal(res.status,401);assert((await res.json()).error);
});
test('eight active requests cap the ninth and release slots on stop',async t=>{
  let opened=0,all;const ready=new Promise(r=>all=r);
  const f=await fixture(t,(_req,res)=>{res.writeHead(200,{'Content-Type':'text/event-stream'});res.flushHeaders();if(++opened===8)all();});
  const pending=Array.from({length:8},()=>post(f.url,request).then(r=>r.text()).catch(()=>null));
  await ready;const ninth=await post(f.url,request);assert.equal(ninth.status,503);await ninth.text();assert.equal(opened,8);
  await f.bridge.stop();await Promise.all(pending);
});
test('busy port fails without choosing a new port',async t=>{
  const f=await fixture(t);
  const second=new BridgeServer({config:f.config,credentials:{upstream:f.config.upstream,apiKey:upstreamKey},localKey:key});
  await assert.rejects(second.start(),e=>e.code==='EADDRINUSE');assert.equal(second.status().running,false);await second.stop();
});
function hostFixture(){
  const files=new Map();const secrets=new Map();let clipboard='';let writes=0;let failWrite=false;
  const host=async(method,args)=>{
    if(method==='host.fs.stat')return {exists:files.has(args.path)};
    if(method==='host.fs.read')return {content:files.get(args.path),size:1};
    if(method==='host.fs.write'){if(failWrite)throw new Error('disk full');files.set(args.path,args.content);writes++;return {ok:true};}
    if(method==='host.secrets.get')return {value:secrets.get(args.key)??''};
    if(method==='host.secrets.set'){secrets.set(args.key,args.value);return {ok:true};}
    if(method==='host.clipboard.write'){clipboard=args.text;return {ok:true};}
    throw new Error(`unexpected ${method}`);
  };
  const runtime=new PluginRuntime(host);return {runtime,handlers:runtime.handlers(),files,secrets,get clipboard(){return clipboard;},get writes(){return writes;},set failWrite(v){failWrite=v;}};
}
function configArgs(){return {upstream:DEFAULT_CONFIG.upstream,port:8791,autoStart:true,timeoutMs:180000,maxTokensCap:8192,temperature:'drop'};}
test('runtime stores only configuration, keeps secrets out of status, serializes bind',async()=>{
  const f=hostFixture();const h=f.handlers;
  f.secrets.set('mmsp-credentials',JSON.stringify({upstream:DEFAULT_CONFIG.upstream,apiKey:upstreamKey}));
  await h['ui.save'](configArgs());
  await Promise.all([h['ui.bind']({}),h['ui.bind']({})]);
  assert.equal(f.clipboard,f.secrets.get('bridge-api-key'));
  assert(!JSON.stringify(await h['ui.status']({})).includes(upstreamKey));
  assert(![...f.files.values()].join('').includes(upstreamKey));
  assert.equal((await h['ui.status']({})).configured,true);await f.runtime.shutdown();
});
test('credential is bound to upstream and not reused on URL change',async()=>{
  const f=hostFixture();f.secrets.set('mmsp-credentials',JSON.stringify({upstream:DEFAULT_CONFIG.upstream,apiKey:upstreamKey}));
  await f.handlers['ui.save']({...configArgs(),upstream:'https://other.test/v1'});
  assert.equal((await f.handlers['ui.status']({})).configured,false);
  await assert.rejects(f.handlers['ui.start']({}),/API Key/);await f.runtime.shutdown();
});
test('corrupt config and persistence errors are not silently reset',async()=>{
  const f=hostFixture();f.files.set('data://settings.json','{');await assert.rejects(f.handlers['ui.status']({}),/invalid/i);assert.equal(f.writes,0);
  const g=hostFixture();await g.handlers['ui.status']({});g.failWrite=true;await assert.rejects(g.handlers['ui.save'](configArgs()),/disk full/);
  assert.equal(g.writes,0);await g.runtime.shutdown();
});
test('runtime host request timeout fails explicitly and does not queue more host calls',async()=>{
  let calls=0;
  const runtime=new PluginRuntime(async(method)=>{
    calls++;
    if(method==='host.fs.stat')return {exists:false};
    return new Promise(()=>{});
  },30);
  const handlers=runtime.handlers();
  await assert.rejects(handlers['ui.status']({}),e=>e.code==='HOST_TIMEOUT'&&e.message.includes('host.secrets.get'));
  const before=calls;
  await assert.rejects(handlers['ui.status']({}),e=>e.code==='HOST_TIMEOUT');
  assert.equal(calls,before);
  await runtime.shutdown();
});
test('runtime preserves host error codes instead of reporting an unconfigured key',async()=>{
  const runtime=new PluginRuntime(async(method)=>{
    if(method==='host.fs.stat')return {exists:false};
    throw Object.assign(new Error('未绑定二进制 host 请求: host.secrets.get'),{code:'BINARY_UNSUPPORTED'});
  });
  await assert.rejects(runtime.handlers()['ui.status']({}),e=>e.code==='BINARY_UNSUPPORTED');
  await runtime.shutdown();
});
test('upstream key is not accepted as the local bridge credential',async t=>{
  const f=await fixture(t);
  const response=await fetch(f.url+'/models',{headers:{Authorization:`Bearer ${upstreamKey}`}});
  assert.equal(response.status,401);
  assert.match((await response.json()).error.message,/本机连接密钥/);
  assert.equal(f.seen.length,0);
});
test('connectivity test probe max_tokens=1 lifts upstream limit and survives thinking-only response without 502',async t=>{
  const f=await fixture(t,(_req,res,body)=>{
    assert.equal(body.config.max_tokens,512);
    assert.equal(body.config.thinking_level,'none');
    send(res,[delta({type:'thinking.delta',thinking:'thinking'}),delta({type:'thinking.done',thinking:'thinking'}),stop]);
  });
  const res=await post(f.url,{...request,max_tokens:1});
  assert.equal(res.status,200);
  const data=await res.json();
  assert.equal(data.choices[0].message.content,'OK');
});
test('multi-upstream configuration starts independent listeners and supports ui.test',async t=>{
  const up1=http.createServer((req,res)=>{
    if(req.url==='/v1/models'){res.end(JSON.stringify({data:[{id:'gemini-3.8-flash'}]}));return;}
    send(res,[delta({type:'text.delta',text:'from-1'}),delta({type:'text.done',text:'from-1'}),stop]);
  });
  const up2=http.createServer((req,res)=>{
    if(req.url==='/v1/models'){res.end(JSON.stringify({data:[{id:'deepseek-flash'}]}));return;}
    send(res,[delta({type:'text.delta',text:'from-2'}),delta({type:'text.done',text:'from-2'}),stop]);
  });
  up1.listen(0,'127.0.0.1');up2.listen(0,'127.0.0.1');
  await Promise.all([once(up1,'listening'),once(up2,'listening')]);
  const p1=await port(),p2=await port();
  const f=hostFixture();const h=f.handlers;
  t.after(async()=>{await f.runtime.shutdown();up1.closeAllConnections();up2.closeAllConnections();await Promise.all([new Promise(r=>up1.close(r)),new Promise(r=>up2.close(r))]);});
  const u1=`http://127.0.0.1:${up1.address().port}/v1`,u2=`http://127.0.0.1:${up2.address().port}/v1`;
  f.secrets.set('mmsp-credentials',JSON.stringify({upstream:u1,apiKey:'key-1'}));
  f.secrets.set('mmsp-cred-up-2',JSON.stringify({upstream:u2,apiKey:'key-2'}));
  await h['ui.save']({
    upstream:u1,port:p1,autoStart:true,timeoutMs:180000,maxTokensCap:8192,temperature:'drop',
    upstreams:[
      {id:'default',name:'站1',upstream:u1,port:p1,enabled:true,timeoutMs:180000,maxTokensCap:8192,temperature:'drop'},
      {id:'up-2',name:'站2',upstream:u2,port:p2,enabled:true,timeoutMs:180000,maxTokensCap:8192,temperature:'drop'}
    ]
  });
  const st=await h['ui.start']({});
  assert.equal(st.upstreams.length,2);
  assert(st.upstreams.every(u=>u.running&&u.configured));
  const localKey=f.secrets.get('bridge-api-key');
  const r1=await(await fetch(`http://127.0.0.1:${p1}/v1/chat/completions`,{method:'POST',headers:{Authorization:`Bearer ${localKey}`,'Content-Type':'application/json'},body:JSON.stringify({model:'gemini-3.8-flash',messages:[user]})})).json();
  const r2=await(await fetch(`http://127.0.0.1:${p2}/v1/chat/completions`,{method:'POST',headers:{Authorization:`Bearer ${localKey}`,'Content-Type':'application/json'},body:JSON.stringify({model:'deepseek-flash',messages:[user]})})).json();
  assert.equal(r1.choices[0].message.content,'from-1');
  assert.equal(r2.choices[0].message.content,'from-2');
  const testRes=await h['ui.test']({id:'up-2'});
  assert.equal(testRes.ok,true);
  assert.equal(testRes.model,'deepseek-flash');
  assert.deepEqual(f.runtime.session({method:'POST',url:`http://127.0.0.1:${p2}/v1/chat/completions`,sessionId:'s2'}),{headers:{'X-MMSP-Session-Id':'s2'}});
});
test('session hook only annotates configured local chat route',async()=>{
  const f=hostFixture();await f.handlers['ui.status']({});
  const args={method:'POST',url:'http://127.0.0.1:8791/v1/chat/completions',sessionId:'sid'};
  assert.deepEqual(f.runtime.session(args),{headers:{'X-MMSP-Session-Id':'sid'}});
  assert.deepEqual(f.runtime.session({...args,url:'http://localhost:8791/v1/chat/completions'}),{headers:{'X-MMSP-Session-Id':'sid'}});
  assert.deepEqual(f.runtime.session({...args,url:'http://localhost.evil:8791/v1/chat/completions'}),{});
  assert.deepEqual(f.runtime.session({...args,url:'https://mmsp.example.com/api/v1/stream'}),{});
  assert.deepEqual(f.runtime.session({...args,url:'http://127.0.0.1:8792/v1/chat/completions'}),{});
  await f.runtime.shutdown();
});
