const C='ftp-v1';
self.addEventListener('install',e=>e.waitUntil(caches.open(C).then(c=>c.addAll(['/','style.css','app.js','manifest.json']))));
// Network first, cache only as offline fallback
self.addEventListener('fetch',e=>{if(e.request.method==='GET'&&e.request.url.startsWith(location.origin))e.respondWith(fetch(e.request).catch(()=>caches.match(e.request,{ignoreSearch:true})))});
