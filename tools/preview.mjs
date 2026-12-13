import http from 'node:http';
import { readFile } from 'node:fs/promises';
function mockHost() {
  let entries = [], revision = 0, autoStart = true;
  const pending = new Set();
  const models = [{id:'chat-quick',owned_by:'Demo',context_window:32768},{id:'vision-'+'long-name-'.repeat(12),owned_by:'Demo'}];
  const check = id => ({id,ok:true,model:models[0].id,models,modelsCount:models.length,latencyMs:186,checkedAt:Date.now()});
  const status = () => structuredClone({saved:entries.length>0, config:{autoStart}, revision:String(revision), upstreams: entries.length ? entries : [{id:'default'}]});
  window.__calls=[];
  window.aicode={
    clipboard:{read:async()=>({text:window.__paste||''})},
    secrets:{set:async key=>{pending.add(key);return {ok:true};},delete:async key=>({ok:pending.delete(key)})},
    invoke:async(handler,args={})=>{
      window.__calls.push(handler);
      const item=entries.find(e=>e.id===args.id);
      if (window.__fail===handler) throw new Error('模型目录 · HTTP 401 · invalid credential');
      if (handler==='ui.save' || handler==='ui.saveAndStart') {
        if(args.stagedKey && !pending.has(args.stagedKey))throw new Error('missing staged key');
        revision++;autoStart=args.autoStart;
        const verification=args.verify ? check(args.activeId) : null;
        entries=args.upstreams.map(e=>e.id===args.activeId ? {...e,configured:true,running:handler!=='ui.save',localBaseUrl:`http://127.0.0.1:${e.port}/v1`,requests:0,active:0,successfulChats:0,verification,modelCount:verification?.modelsCount} : entries.find(x=>x.id===e.id));
        return {...status(),verification};
      }
      if(handler==='ui.start')item.running=true;
      if(handler==='ui.stop')item.running=false;
      if(handler==='ui.test'){item.verification=check(item.id);return item.verification;}
      if(handler==='ui.models')return{id:item.id,models};
      if(handler==='ui.remove'){entries=entries.filter(e=>e!==item);revision++;}
      if(handler==='ui.copyUrl')return{ok:true,url:item.localBaseUrl};
      if(handler==='ui.bind'||handler==='ui.copyModel')return{ok:true};
      return status();
    }
  };
}
const css=`:root{--aicode-bg:#f4f6fa;--aicode-surface:#ffffff;--aicode-on-surface:#172235;--aicode-primary:#174aa0;--aicode-error:#aa1a29;--aicode-success:#16734d;--aicode-warning:#8e5200;}@media(prefers-color-scheme:dark){:root{--aicode-bg:#0c1220;--aicode-surface:#172235;--aicode-on-surface:#e9eef7;--aicode-primary:#8cb4ff;--aicode-error:#ff9b9b;--aicode-success:#7cdbb1;--aicode-warning:#edc17a;}}`;
const server=http.createServer(async(req,res)=>{
  if(req.url==='/__aicode/aicode.js'){res.writeHead(200,{'Content-Type':'text/javascript'});res.end(`(${mockHost.toString()})();`);return;}
  if(req.url==='/__aicode/theme.css'){res.writeHead(200,{'Content-Type':'text/css'});res.end(css);return;}
  if(req.url==='/'||req.url==='/config.html'){
    try{const page=await readFile(new URL('../src/pages/config.html',import.meta.url));res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});res.end(page);}catch{res.writeHead(503);res.end('Preview source not ready');}return;
  }
  res.writeHead(404);res.end();
});
server.listen(0,'127.0.0.1',()=>console.log('Mock-only plugin page preview: http://127.0.0.1:'+server.address().port));
process.once('SIGTERM',()=>server.close());
process.once('SIGINT',()=>server.close());
