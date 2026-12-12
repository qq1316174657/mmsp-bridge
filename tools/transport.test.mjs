import test from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import { once } from 'node:events';
import { spawn } from 'node:child_process';
import readline from 'node:readline';
import { mkdtemp } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { build } from 'esbuild';
import { FrameDecoder, FrameType, encodeFrame } from '@jieapi/plugin-sdk';

await build({stdin:{contents:`import {definePlugin,hostCall} from '@jieapi/plugin-sdk'; definePlugin({handlers:{probe:()=>hostCall('host.secrets.get',{key:'fixture'})}});`,resolveDir:process.cwd(),sourcefile:'sdk-control-probe.ts'},bundle:true,platform:'node',format:'cjs',outfile:'build-test/sdk-control-probe.cjs'});

test('SDK baseline reproduces BINARY_UNSUPPORTED when host secret API is not binary-bound',async t=>{
  const temporary=await mkdtemp(path.join(os.tmpdir(),'mmsp-uds-proof-'));
  const socketPath=path.join(temporary,'rpc.sock');
  const token='fixture-uds-auth';
  const child=spawn(process.execPath,['build-test/sdk-control-probe.cjs'],{env:{...process.env,AICODE_IPC_SOCKET:socketPath,AICODE_IPC_TOKEN:token},stdio:['pipe','pipe','pipe']});
  t.after(()=>child.kill());
  const lines=readline.createInterface({input:child.stdout});
  const replies=new Map();
  let ready;
  const readyPromise=new Promise(resolve=>ready=resolve);
  const ndjsonHostRequests=[];
  lines.on('line',line=>{
    const message=JSON.parse(line);
    if(message.method==='ipc.ready')ready();
    if(message.method?.startsWith('host.'))ndjsonHostRequests.push(message.method);
    if(replies.has(message.id)) { replies.get(message.id)(message); replies.delete(message.id); }
  });
  await readyPromise;
  const socket=net.createConnection(socketPath);
  t.after(()=>socket.destroy());
  await once(socket,'connect');
  const decoder=new FrameDecoder();
  let pong;
  const authenticated=new Promise(resolve=>pong=resolve);
  let binaryCalls=0;
  socket.on('data',chunk=>{
    for(const frame of decoder.push(chunk)){
      if(frame.type===FrameType.PONG)pong();
      if(frame.type===FrameType.REQ){
        binaryCalls++;
        assert.equal(frame.meta.method,'host.secrets.get');
        socket.write(encodeFrame({type:FrameType.ERR,streamId:frame.streamId,meta:{code:'BINARY_UNSUPPORTED',message:'未绑定二进制 host 请求: host.secrets.get'}}));
      }
    }
  });
  socket.write(encodeFrame({type:FrameType.PING,streamId:1,meta:{token}}));
  await authenticated;
  const answer=new Promise(resolve=>replies.set('probe',resolve));
  child.stdin.write(JSON.stringify({jsonrpc:'2.0',id:'probe',method:'ui.invoke',params:{handler:'probe',args:{}}})+'\n');
  const response=await answer;
  assert.equal(response.error.code,'BINARY_UNSUPPORTED');
  assert.equal(binaryCalls,1);
  assert.deepEqual(ndjsonHostRequests,[],'SDK does not retry the failed binary call through NDJSON');
  socket.destroy();child.kill();
});
