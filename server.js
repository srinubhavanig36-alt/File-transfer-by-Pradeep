const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const {WebSocketServer}=require('ws');
const ROOT=path.join(__dirname,'public');
const TYPES={'.html':'text/html','.css':'text/css','.js':'text/javascript','.json':'application/json','.png':'image/png'};
const ice=[{urls:'stun:stun.l.google.com:19302'}];
if(process.env.TURN_URL)ice.push({urls:process.env.TURN_URL,username:process.env.TURN_USER,credential:process.env.TURN_PASS});

const server=http.createServer((req,res)=>{
  const p=req.url.split('?')[0];
  const file=path.join(ROOT,p==='/'?'index.html':p);
  if(!file.startsWith(ROOT+path.sep)){res.writeHead(403);return res.end()}
  fs.readFile(file,(err,data)=>{
    if(err){res.writeHead(404);return res.end('Not found')}
    res.writeHead(200,{'Content-Type':TYPES[path.extname(file)]||'application/octet-stream','X-Content-Type-Options':'nosniff'});
    res.end(data);
  });
});

const rooms=new Map(),fails=new Map();
setInterval(()=>fails.clear(),60000);
const send=(ws,m)=>ws&&ws.readyState===1&&ws.send(JSON.stringify(m));

new WebSocketServer({server,maxPayload:64*1024}).on('connection',(ws,req)=>{
  const ip=(req.headers['x-forwarded-for']||req.socket.remoteAddress).split(',').pop().trim();
  let code,timer;
  ws.on('message',raw=>{
    let m;try{m=JSON.parse(raw)}catch{return}
    if(!m)return;
    if(m.t==='create'&&!code){
      do code=String(crypto.randomInt(100000,1000000));while(rooms.has(code));
      rooms.set(code,[ws]);
      timer=setTimeout(()=>{if(rooms.get(code)?.length<2){send(ws,{t:'error',msg:'Code expired. Create a new one.'});ws.close()}},600000);
      send(ws,{t:'room',code,ice});
    }else if(m.t==='join'&&!code){
      if((fails.get(ip)||0)>=10)return send(ws,{t:'error',msg:'Too many attempts. Wait a minute.'});
      const r=rooms.get(String(m.code));
      if(!r||r.length!==1){fails.set(ip,(fails.get(ip)||0)+1);return send(ws,{t:'error',msg:'That code is invalid or expired.'})}
      code=String(m.code);r.push(ws);send(ws,{t:'joined',ice});
    }else if(m.t==='signal'){
      const r=rooms.get(code);
      if(r&&r.includes(ws))send(r.find(x=>x!==ws),{t:'signal',data:m.data});
    }
  });
  ws.on('close',()=>{clearTimeout(timer);if(rooms.get(code)?.includes(ws))rooms.delete(code)});
});
server.listen(process.env.PORT||3000,()=>console.log('Running on port '+(process.env.PORT||3000)));
