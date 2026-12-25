// Existing Chrome + Node's built-in WebSocket; no npm/runtime dependency installation.
import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import net from 'node:net';
import {spawn} from 'node:child_process';
import assert from 'node:assert/strict';

const root=process.cwd(),out=path.join(root,'verification-output/visualizer');
const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
async function wait(test,reason,timeout=20000){const end=Date.now()+timeout;while(Date.now()<end){try{if(await test())return;}catch{}await sleep(80);}throw Error(reason);}
async function port(){const server=net.createServer();await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));const p=server.address().port;await new Promise(resolve=>server.close(resolve));return p;}
await wait(()=>{const file=path.join(out,'browser-ready.json');if(!fs.existsSync(file))return false;const data=JSON.parse(fs.readFileSync(file));return !fs.existsSync(path.join(root,data.directory,'browser-continue'));},'Live demonstration not ready');
const ready=JSON.parse(fs.readFileSync(path.join(out,'browser-ready.json')));
const traceDir=path.join(root,ready.traces),demoDir=path.join(root,ready.directory);
const viewerPort=await port(),chromePort=await port();
const viewerLog=fs.openSync(path.join(out,'browser-viewer.log'),'w');
const viewer=spawn('/usr/bin/python3',['-B','visualizer/viewer.py','--trace-dir',traceDir,'--port',String(viewerPort)],{cwd:root,stdio:['ignore',viewerLog,viewerLog]});
const profile=fs.mkdtempSync(path.join(os.tmpdir(),'stomp-visualizer-chrome-'));
const chromeLog=fs.openSync(path.join(out,'chrome.log'),'w');
const chrome=spawn('/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',['--headless=new','--disable-gpu','--no-first-run','--no-default-browser-check',`--remote-debugging-port=${chromePort}`,`--user-data-dir=${profile}`,'about:blank'],{stdio:['ignore',chromeLog,chromeLog]});
let ws;const checks=[];const errors=[];let nextId=0;const pending=new Map();
try{
 await wait(async()=>{const r=await fetch(`http://127.0.0.1:${viewerPort}/api/runs`);return r.ok;},'Viewer startup');
 let target;await wait(async()=>{const r=await fetch(`http://127.0.0.1:${chromePort}/json/list`);target=(await r.json()).find(t=>t.type==='page');return target;},'Chrome startup');
 ws=new WebSocket(target.webSocketDebuggerUrl);await new Promise((resolve,reject)=>{ws.onopen=resolve;ws.onerror=reject;});
 ws.onmessage=message=>{const data=JSON.parse(message.data);if(data.id){const pair=pending.get(data.id);if(pair){pending.delete(data.id);data.error?pair.reject(Error(JSON.stringify(data.error))):pair.resolve(data.result);}}else if(data.method==='Runtime.exceptionThrown')errors.push(data.params);};
 function call(method,params={}){return new Promise((resolve,reject)=>{const id=++nextId;pending.set(id,{resolve,reject});ws.send(JSON.stringify({id,method,params}));});}
 async function evaluate(expression){const result=await call('Runtime.evaluate',{expression,returnByValue:true,awaitPromise:true});if(result.exceptionDetails)throw Error(JSON.stringify(result.exceptionDetails));return result.result.value;}
 const check=(value,label)=>{assert(value,label);checks.push(label);console.log('PASS '+label);};
 await call('Runtime.enable');await call('Page.enable');await call('Emulation.setDeviceMetricsOverride',{width:1600,height:1100,deviceScaleFactor:1,mobile:false});
 await call('Page.navigate',{url:`http://127.0.0.1:${viewerPort}/`});
 await wait(()=>evaluate('document.getElementById("count-clients")?.textContent === "3"'),'Initial live state');
 check(await evaluate('document.querySelector("#mode-badge").textContent==="REACTOR"'),'Live Reactor run loaded');
 check(await evaluate('document.querySelector("#count-channels").textContent==="2" && document.querySelectorAll(".svg-node").length===5'),'Overview reconstructs three clients and two channels');
 await evaluate('document.querySelector("#pause-live").click()');
 const before=await evaluate('document.querySelector("#position").textContent');
 fs.writeFileSync(path.join(demoDir,'browser-continue'),'resume real client demo\n');
 await wait(()=>{const file=path.join(out,'browser-demo-result.json');return fs.existsSync(file)&&JSON.parse(fs.readFileSync(file)).directory===ready.directory;},'Real client demonstration completion',30000);
 check(await evaluate('document.querySelector("#position").textContent')===before,'Live pause freezes presentation while STOMP demonstration completes');
 await evaluate('document.querySelector("#pause-live").click()');
 await wait(()=>evaluate('document.querySelector("#stream-status").textContent.includes("Capture ended")'),'Resume catch-up');
 check(await evaluate('document.querySelector("#count-clients").textContent==="0"'),'Resume catches up through real disconnects');
 const runId=fs.readdirSync(traceDir).find(n=>n.endsWith('.jsonl')).slice(0,-6);
 const recorded=fs.readFileSync(path.join(traceDir,runId+'.jsonl'),'utf8').trim().split('\n').map(JSON.parse);
 const firstRemoval=recorded.findIndex(e=>e.type==='subscription.removed');
 const send=recorded.find(e=>e.type==='stomp.command_decoded'&&e.details.command==='SEND');
 await evaluate('document.querySelector("#replay-mode").click()');
 await wait(()=>evaluate('document.querySelector("#stream-status").textContent.includes("Replay")'),'Replay loading');
 check(await evaluate('document.querySelector("#position").textContent.startsWith("0 / ")'),'Replay starts at beginning');
 await evaluate('document.querySelector("#next").click()');
 check(await evaluate('document.querySelector("#position").textContent.startsWith("1 / ")'),'Replay next-event control');
 await evaluate('document.querySelector("#previous").click()');
 check(await evaluate('document.querySelector("#position").textContent.startsWith("0 / ")'),'Replay previous-event control');
 await evaluate(`document.querySelector('#seek').value=${firstRemoval};document.querySelector('#seek').dispatchEvent(new Event('input'))`);
 check(await evaluate('document.querySelector("#count-clients").textContent==="3" && document.querySelector("#count-channels").textContent==="2"'),'Replay seeking reconstructs historical memberships');
 const screenshot=await call('Page.captureScreenshot',{format:'png',captureBeyondViewport:false});fs.writeFileSync(path.join(out,'overview.png'),Buffer.from(screenshot.data,'base64'));
 await evaluate(`document.querySelector('[data-view="journey"]').click();document.querySelector('#command-select').value=${JSON.stringify(send.commandId)};document.querySelector('#command-select').dispatchEvent(new Event('change'))`);
 await wait(()=>evaluate('document.querySelectorAll(".recipient").length===2'),'SEND journey recipients');
 check(await evaluate('document.querySelector("#journey-content").textContent.includes("alice")&&document.querySelector("#journey-content").textContent.includes("bob")'),'Message Journey shows real Alice/Bob recipients');
 const journey=await call('Page.captureScreenshot',{format:'png',captureBeyondViewport:false});fs.writeFileSync(path.join(out,'journey.png'),Buffer.from(journey.data,'base64'));
 await evaluate('document.querySelector("[data-view=workers]").click()');
 check(await evaluate('document.querySelectorAll(".queue-bar").length>0 && document.querySelector("#timeline").textContent.includes("pool-")'),'Worker timeline distinguishes actor waiting and actual worker execution');
 await evaluate('document.querySelector("[data-view=log]").click();document.querySelector("#search").value="message.routed";document.querySelector("#search").dispatchEvent(new Event("input"))');
 await wait(()=>evaluate('document.querySelectorAll("#event-rows tr").length===4'),'Log search');
 check(await evaluate('[...document.querySelectorAll("#event-rows tr")].every(row=>row.textContent.includes("message.routed"))'),'Event log filters recorded routing events');
 await evaluate('document.querySelector("#event-rows tr").click()');
 check(await evaluate('document.querySelector("#event-dialog").open && JSON.parse(document.querySelector("#event-json").textContent).type==="message.routed"'),'Event JSON inspection');
 await evaluate('document.querySelector("#inspect-command").click()');
 check(await evaluate('!document.querySelector("#journey").classList.contains("hidden")'),'Event-to-command navigation');
 await evaluate('document.querySelector("#begin").click();document.querySelector("#speed").value="2";document.querySelector("#play").click()');
 await wait(()=>evaluate('!document.querySelector("#position").textContent.startsWith("0 / ")'),'Replay playback');
 await evaluate('if(document.querySelector("#play").textContent==="Pause")document.querySelector("#play").click()');
 check(await evaluate('document.querySelector("#play").textContent==="Play"'),'Replay play/pause and speed selection');
 // Load an actual recorded TPC run from the four-workflow suite, without changing it.
 const systems=JSON.parse(fs.readFileSync(path.join(out,'system-results.json')));
 const tpcDir=path.join(root,systems[3],'traces');const tpcFile=fs.readdirSync(tpcDir).find(n=>n.endsWith('.jsonl'));
 fs.copyFileSync(path.join(tpcDir,tpcFile),path.join(traceDir,tpcFile));
 await evaluate('document.querySelector("#refresh-runs").click()');
 await wait(()=>evaluate('[...document.querySelector("#run-select").options].some(o=>o.textContent.startsWith("TPC"))'),'TPC run discovery');
 await evaluate(`document.querySelector('#run-select').value=${JSON.stringify(tpcFile.slice(0,-6))};document.querySelector('#run-select').dispatchEvent(new Event('change'))`);
 await wait(()=>evaluate('document.querySelector("#mode-badge").textContent==="TPC"'),'TPC replay load');
 const tpc=fs.readFileSync(path.join(tpcDir,tpcFile),'utf8').trim().split('\n').map(JSON.parse);
 const tpcPosition=tpc.findIndex(e=>e.type==='subscription.removed');
 await evaluate(`document.querySelector('#seek').value=${tpcPosition};document.querySelector('#seek').dispatchEvent(new Event('input'));document.querySelector('[data-view="workers"]').click()`);
 check(await evaluate('document.querySelectorAll(".queue-bar").length===0 && document.querySelector("#timeline-note").textContent.includes("no ActorThreadPool")'),'TPC replay has real connection-thread spans and no invented actor queues');
 // Missing-record fixture: remove only browser copies of actual close records.
 // The original trace is never edited and no replacement execution is fabricated.
 await evaluate('events=events.filter(e=>e.type!=="connection.closed");position=events.length;render()');
 check(await evaluate('document.querySelector("#health").textContent.includes("lacking closure records")'),'Replay marks connection state unknown when closure records are missing');
 const resourceDirs=fs.readdirSync(out).filter(name=>name.startsWith('resources-')&&fs.existsSync(path.join(out,name,'overflow'))).sort((a,b)=>fs.statSync(path.join(out,a)).mtimeMs-fs.statSync(path.join(out,b)).mtimeMs);
 const overflowDir=path.join(out,resourceDirs.at(-1),'overflow');
 const lossFile=fs.readdirSync(overflowDir).find(name=>name.endsWith('.jsonl'));
 fs.copyFileSync(path.join(overflowDir,lossFile),path.join(traceDir,lossFile));
 await evaluate('document.querySelector("#refresh-runs").click()');
 await wait(()=>evaluate(`[...document.querySelector('#run-select').options].some(o=>o.value===${JSON.stringify(lossFile.slice(0,-6))})`),'Loss run discovery');
 await evaluate(`document.querySelector('#run-select').value=${JSON.stringify(lossFile.slice(0,-6))};document.querySelector('#run-select').dispatchEvent(new Event('change'))`);
 await wait(()=>evaluate('document.querySelector("#health").textContent.includes("trace events dropped")'),'Known loss indicator');
 check(await evaluate('document.querySelector("#position").textContent.startsWith("0 / ") && document.querySelector("#health").textContent.includes("trace events dropped")'),'Known loss stays visible when replay rewinds before its notification');
 assert.equal(errors.length,0,JSON.stringify(errors));checks.push('No browser runtime exceptions');
 fs.writeFileSync(path.join(out,'browser-results.json'),JSON.stringify({checks,runId,profile},null,2));
 console.log('PASS browser checks: '+checks.length);
}finally{
 // Release only this test's own demo checkpoint if browser verification failed early.
 if(!fs.existsSync(path.join(demoDir,'browser-continue')))fs.writeFileSync(path.join(demoDir,'browser-continue'),'test cleanup\n');
 if(ws)ws.close();chrome.kill('SIGTERM');viewer.kill('SIGTERM');fs.closeSync(viewerLog);fs.closeSync(chromeLog);
}
