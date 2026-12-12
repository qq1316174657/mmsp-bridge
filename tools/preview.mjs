import http from 'node:http';
import { readFile } from 'node:fs/promises';
const bridgeScript = `
(() => {
  const config={upstream:'https://mmsp.example.com/api/v1',port:8791,autoStart:true,timeoutMs:180000,maxTokensCap:8192,temperature:'drop'};
  let running=false,configured=false;
  window.__calls=[];
  window.aicode={
    secrets:{set:async(key,value)=>{window.__calls.push({method:'secret.set',key});configured=true;}},
    toast:async()=>{},
    invoke:async(handler,args={})=>{
      window.__calls.push({method:handler,args});
      if(handler==='ui.save'){Object.assign(config,args);running=false;}
      if(handler==='ui.saveAndStart'){Object.assign(config,args);running=true;configured=true;}
      if(handler==='ui.start')running=true;
      if(handler==='ui.stop')running=false;
      if(handler==='ui.test')return{ok:true,model:'gemini-3.8-flash',latencyMs:48,modelsCount:2,models:[{id:'gemini-3.8-flash',owned_by:'google',context_window:1048576},{id:'deepseek-v4-pro',owned_by:'deepseek',context_window:1000000}]};
      if(handler==='ui.copyUrl')return{ok:true,url:'http://127.0.0.1:'+config.port+'/v1'};
      if(handler==='ui.bind'||handler==='ui.copyModel')return{ok:true};
      if(handler==='ui.models')return{models:[{id:'gemini-3.8-flash',owned_by:'google'},{id:'deepseek-v4-pro',owned_by:'deepseek'}]};
      return {running,configured,config:{...config},localBaseUrl:'http://127.0.0.1:'+config.port+'/v1',requests:0,active:0,lastError:null};
    }
  };
})();`;
const css=`:root{--aicode-bg:#f4f6fa;--aicode-surface:#ffffff;--aicode-on-surface:#172235;--aicode-primary:#174aa0;--aicode-error:#aa1a29;--aicode-success:#16734d;--aicode-warning:#8e5200;}@media(prefers-color-scheme:dark){:root{--aicode-bg:#0c1220;--aicode-surface:#172235;--aicode-on-surface:#e9eef7;--aicode-primary:#8cb4ff;--aicode-error:#ff9b9b;--aicode-success:#7cdbb1;--aicode-warning:#edc17a;}}`;
const server=http.createServer(async(req,res)=>{
  if(req.url==='/__aicode/aicode.js'){res.writeHead(200,{'Content-Type':'text/javascript'});res.end(bridgeScript);return;}
  if(req.url==='/__aicode/theme.css'){res.writeHead(200,{'Content-Type':'text/css'});res.end(css);return;}
  if(req.url==='/'||req.url==='/config.html'){
    try{const page=await readFile(new URL('../src/pages/config.html',import.meta.url));res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});res.end(page);}catch{res.writeHead(503);res.end('Preview source not ready');}return;
  }
  res.writeHead(404);res.end();
});
server.listen(0,'127.0.0.1',()=>console.log('Mock-only plugin page preview: http://127.0.0.1:'+server.address().port));
process.once('SIGTERM',()=>server.close());
process.once('SIGINT',()=>server.close());
