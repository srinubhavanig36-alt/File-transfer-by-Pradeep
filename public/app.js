const $=id=>document.getElementById(id);
const CHUNK=64*1024, MAX=1024**3; // 1 GB per batch: the receiver holds files in memory
let ws,pc,dc,ice,queue=[],incoming=[],idx=0,parts=[],hashes=[],got=0,total=0,moved=0,start=0,pausedFor=0,paused=false,done=false,timeout;

const show=id=>{['home','send','receive','transfer'].forEach(s=>$(s).hidden=s!==id);$('home_btn').hidden=id==='home'};
const status=t=>$('status').textContent=t;
const size=n=>n<1e6?(n/1e3).toFixed(1)+' KB':(n/1e6).toFixed(1)+' MB';
const ctrl=m=>dc.send(JSON.stringify(m));
const signal=data=>ws.send(JSON.stringify({t:'signal',data}));
function fail(msg){if(done)return;done=true;clearTimeout(timeout);show('transfer');$('ask').hidden=$('pause').hidden=true;status(msg);ws&&ws.close();pc&&pc.close()}

// Hash of per-chunk SHA-256 hashes, so big files never need one giant buffer
async function digest(list){
  const all=await Promise.all(list), joined=new Uint8Array(all.length*32);
  all.forEach((h,i)=>joined.set(new Uint8Array(h),i*32));
  return [...new Uint8Array(await crypto.subtle.digest('SHA-256',joined))].map(b=>b.toString(16).padStart(2,'0')).join('');
}

function openSocket(first){
  if(!window.isSecureContext||!window.RTCPeerConnection)return fail('Open this app over HTTPS in an up-to-date browser.');
  ws=new WebSocket(location.origin.replace(/^http/,'ws'));
  ws.onopen=()=>ws.send(JSON.stringify(first));
  ws.onerror=()=>fail('Cannot reach the pairing server. Check your connection.');
  let chain=Promise.resolve();
  ws.onmessage=e=>chain=chain.then(()=>onSignal(JSON.parse(e.data))).catch(()=>fail('Could not connect the devices. Try again.'));
}

async function onSignal(m){
  if(m.t==='error')return fail(m.msg);
  if(m.t==='room'){
    ice=m.ice;$('myCode').textContent=m.code;
    if(window.QRCode)new QRCode($('qr'),{text:location.origin+'/?code='+m.code,width:200,height:200});
  }
  if(m.t==='joined'){
    ice=m.ice;newPeer();setup(pc.createDataChannel('files'));
    await pc.setLocalDescription(await pc.createOffer());signal({sdp:pc.localDescription});
  }
  if(m.t==='signal'){
    if(!pc)newPeer();
    const {sdp,candidate}=m.data;
    if(sdp){
      await pc.setRemoteDescription(sdp);
      if(sdp.type==='offer'){await pc.setLocalDescription(await pc.createAnswer());signal({sdp:pc.localDescription})}
    }else if(candidate)await pc.addIceCandidate(candidate);
  }
}

function newPeer(){
  pc=new RTCPeerConnection({iceServers:ice});
  pc.onicecandidate=e=>e.candidate&&signal({candidate:e.candidate});
  pc.ondatachannel=e=>setup(e.channel);
  pc.onconnectionstatechange=()=>{if(pc.connectionState==='failed')fail('Connection failed. Try the same Wi-Fi, or set up TURN.')};
  timeout=setTimeout(()=>fail('Pairing timed out. Try again.'),30000);
  show('transfer');status('Connecting…');
}

function setup(channel){
  dc=channel;dc.binaryType='arraybuffer';dc.bufferedAmountLowThreshold=1<<20;
  dc.onopen=()=>{
    clearTimeout(timeout);
    if(queue.length){list(queue);ctrl({t:'offer',files:queue.map(f=>({name:f.name,size:f.size,type:f.type}))});status('Waiting for the other person to accept…')}
  };
  dc.onmessage=e=>receive(e.data).catch(()=>fail('Transfer failed. Try again.'));
  dc.onclose=()=>fail('Connection closed before the transfer finished.');
}

function list(files){
  total=files.reduce((s,f)=>s+f.size,0);$('list').textContent='';
  for(const f of files){const li=document.createElement('li');li.textContent=f.name+' ('+size(f.size)+')';$('list').append(li)}
}

function progress(bytes){
  $('bar').value=total?bytes/total:1;
  const secs=(Date.now()-start-pausedFor)/1000, speed=bytes/Math.max(secs,.1);
  $('stats').textContent=`${size(bytes)} of ${size(total)}, ${size(speed)}/s, about ${Math.ceil((total-bytes)/Math.max(speed,1))} s left`;
}

async function route(){
  const stats=await pc.getStats();let relay=false;
  stats.forEach(s=>{if(s.type==='transport'&&s.selectedCandidatePairId){const p=stats.get(s.selectedCandidatePairId);relay=[p.localCandidateId,p.remoteCandidateId].some(i=>stats.get(i)?.candidateType==='relay')}});
  return relay?' through a relay server':'';
}

async function receive(data){
  if(typeof data!=='string'){
    if(!incoming[idx]||!start)return;
    got+=data.byteLength;moved+=data.byteLength;
    if(got>incoming[idx].size)return fail('The sender sent more data than declared.');
    parts.push(data);hashes.push(crypto.subtle.digest('SHA-256',data));
    return progress(moved);
  }
  const m=JSON.parse(data);
  if(m.t==='offer'){
    const ok=Array.isArray(m.files)&&m.files.length&&m.files.every(f=>typeof f.name==='string'&&Number.isSafeInteger(f.size)&&f.size>=0);
    if(!ok||m.files.reduce((s,f)=>s+f.size,0)>MAX)return fail('These files are invalid or over the 1 GB limit.');
    incoming=m.files;list(incoming);$('ask').hidden=false;status('Accept these files?');
  }else if(m.t==='accept'){sendFiles().catch(()=>fail('Sending failed. Try again.'))}
  else if(m.t==='reject')fail('The other device declined.');
  else if(m.t==='end'){
    const f=incoming[idx], li=$('list').children[idx], p=parts, h=hashes, n=got;
    idx++;parts=[];hashes=[];got=0;
    if(n!==f.size||await digest(h)!==m.hash)return fail('Integrity check failed for '+f.name+'. Send it again.');
    const a=document.createElement('a');
    a.href=URL.createObjectURL(new Blob(p,{type:'application/octet-stream'}));a.download=f.name;a.textContent='Save';
    li.append(' ',a);
    if(li===$('list').lastElementChild){done=true;ctrl({t:'done'});status('All files received and verified. Tap Save for each one.')}
  }else if(m.t==='done'){done=true;$('pause').hidden=true;progress(total);status('Sent and verified.')}
}

async function sendFiles(){
  start=Date.now();$('pause').hidden=false;status('Sending'+await route()+'…');
  for(const file of queue){
    const h=[];
    for(let at=0;at<file.size;at+=CHUNK){
      while(paused&&!done)await new Promise(r=>setTimeout(r,200));
      if(dc.bufferedAmount>4<<20)await new Promise(r=>{dc.onbufferedamountlow=r;dc.addEventListener('close',r,{once:true})});
      const buf=await file.slice(at,at+CHUNK).arrayBuffer();
      if(done)return;
      h.push(await crypto.subtle.digest('SHA-256',buf));dc.send(buf);
      moved+=buf.byteLength;progress(Math.max(0,moved-dc.bufferedAmount));
    }
    ctrl({t:'end',hash:await digest(h)});
  }
  status('Finishing and verifying…');
}

$('goSend').onclick=()=>show('send');
$('goReceive').onclick=()=>{show('receive');openSocket({t:'create'})};
$('connect').onclick=()=>{
  queue=[...$('files').files];const code=$('code').value.trim();
  if(!/^\d{6}$/.test(code)||!queue.length)return alert('Enter the 6-digit code and choose at least one file.');
  if(queue.reduce((s,f)=>s+f.size,0)>MAX)return alert('Choose 1 GB or less in total.');
  show('transfer');status('Finding the other device…');openSocket({t:'join',code});
};
$('accept').onclick=async()=>{$('ask').hidden=true;start=Date.now();ctrl({t:'accept'});status('Receiving'+await route()+'…')};
$('reject').onclick=()=>{ctrl({t:'reject'});setTimeout(()=>fail('You declined the files.'),300)};
let pausedAt;
$('pause').onclick=()=>{paused=!paused;if(paused)pausedAt=Date.now();else pausedFor+=Date.now()-pausedAt;$('pause').textContent=paused?'Resume':'Pause'};
$('home_btn').onclick=()=>location.href='/';

const preset=new URLSearchParams(location.search).get('code');
if(preset){$('code').value=preset;show('send')}
if('serviceWorker' in navigator)navigator.serviceWorker.register('sw.js');
