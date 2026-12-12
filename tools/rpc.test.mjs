import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import http from 'node:http';
import readline from 'node:readline';
import { build } from 'esbuild';
import { mkdtemp } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
const runtimeEntry = process.env.MMSP_RUNTIME_ENTRY ?? 'build-test/rpc-main.cjs';
if (!process.env.MMSP_RUNTIME_ENTRY) await build({entryPoints:['src/index.ts'],bundle:true,platform:'node',format:'cjs',outfile:runtimeEntry});
for (const binaryEnv of [false, true]) test(`packaged RPC handles controls with UDS environment ${binaryEnv ? 'present' : 'absent'}`,async t=>{
  const probe=http.createServer();probe.listen(0,'127.0.0.1');await once(probe,'listening');const port=probe.address().port;await new Promise(r=>probe.close(r));
  const files=new Map(),secrets=new Map(),pending=new Map(),events=[];let clipboard='';let seq=0;
  const temporary = await mkdtemp(path.join(os.tmpdir(), 'mmsp-rpc-'));
  const notifications = [];
  const child=spawn(process.execPath,[runtimeEntry],{cwd:process.cwd(),env:{...process.env,AICODE_IPC_SOCKET:binaryEnv?path.join(temporary,'rpc.sock'):'',AICODE_IPC_TOKEN:binaryEnv?'fixture-handshake-token':''},stdio:['pipe','pipe','pipe']});
  let stderr='';child.stderr.on('data',d=>stderr+=d.toString());
  t.after(()=>{child.stdin.end();child.kill();});
  const lines=readline.createInterface({input:child.stdout});
  const send=value=>child.stdin.write(JSON.stringify(value)+'\n');
  lines.on('line',line=>{
    const msg=JSON.parse(line);
    if (msg.method === 'ipc.ready') notifications.push(msg);
    if(msg.method?.startsWith('host.')){
      let result={ok:true};const p=msg.params;
      if(msg.method==='host.fs.stat')result={exists:files.has(p.path)};
      else if(msg.method==='host.fs.read')result={content:files.get(p.path),size:1};
      else if(msg.method==='host.fs.write')files.set(p.path,p.content);
      else if(msg.method==='host.secrets.get')result={value:secrets.get(p.key)??''};
      else if(msg.method==='host.secrets.set')secrets.set(p.key,p.value);
      else if(msg.method==='host.clipboard.write')clipboard=p.text;
      else {send({jsonrpc:'2.0',id:msg.id,error:{code:'UNEXPECTED',message:msg.method}});return;}
      send({jsonrpc:'2.0',id:msg.id,result});
    }else if(pending.has(msg.id)){
      const p=pending.get(msg.id);pending.delete(msg.id);clearTimeout(p.timer);events.push(msg);
      if(msg.error)p.reject(new Error(msg.error.message));else p.resolve(msg.result);
    }
  });
  const invoke=(handler,args={},method='ui.invoke')=>new Promise((resolve,reject)=>{
    const id=++seq;const timer=setTimeout(()=>{pending.delete(id);reject(new Error('RPC deadline'));},4000);
    pending.set(id,{resolve,reject,timer});send({jsonrpc:'2.0',id,method,params:{handler,args}});
  });
  assert.equal((await invoke('ui.status')).configured,false);
  await invoke('ui.bind');assert.equal(clipboard,secrets.get('bridge-api-key'));
  const upstream='http://127.0.0.1:9/v1';
  secrets.set('mmsp-credentials',JSON.stringify({upstream,apiKey:'fixture-rpc-upstream'}));
  await invoke('ui.save',{upstream,port,autoStart:true,timeoutMs:10000,maxTokensCap:8192,temperature:'drop'});
  const results=await Promise.all([invoke('hooks.boot',{},'hook.invoke'),invoke('hooks.boot',{},'hook.invoke')]);assert(results.every(x=>x.started));
  assert.equal((await invoke('ui.status')).running,true);
  const before=await fetch(`http://127.0.0.1:${port}/v1/models`);assert.equal(before.status,401);await before.text();
  await invoke('hooks.stop',{},'hook.invoke');assert.equal((await invoke('ui.status')).running,false);
  assert(!JSON.stringify(events).includes('fixture-rpc-upstream'));
  assert(!JSON.stringify(events).includes(secrets.get('bridge-api-key')));
  assert(!stderr.includes('fixture-rpc-upstream'));
  assert.equal(notifications.length,0,'MMSP control-only plugin must not select the binary transport');
  const exit=once(child,'exit');child.stdin.end();const [code]=await exit;assert.equal(code,0);
});
