'use strict';

// New versions take over right away instead of waiting for every tab to close.
self.addEventListener('install', () => { self.skipWaiting(); });
self.addEventListener('activate', (event) => { event.waitUntil(self.clients.claim()); });

self.addEventListener('push', (event) => {
  let data = {};
  try { data = event.data ? event.data.json() : {}; } catch (e) { data = {}; }
  const title = String(data.title || 'RU Strangers').slice(0, 80);
  const options = {
    body: String(data.body || 'আপনার নতুন মেসেজ এসেছে').slice(0, 140),
    tag: String(data.tag || 'ru-strangers').slice(0, 120),
    data: { url: typeof data.url === 'string' && data.url.startsWith('/') ? data.url : '/' },
    renotify: true
  };
  event.waitUntil((async () => {
    // The app is open on screen: it already shows the message itself, so skip the system notification.
    const open = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
    if (open.some((client) => client.visibilityState === 'visible')) return;
    await self.registration.showNotification(title, options);
  })());
});

self.addEventListener('notificationclick', (event) => {
  event.notification.close();
  const url = event.notification.data && event.notification.data.url || '/';
  event.waitUntil((async () => {
    const clientsList = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
    for (const client of clientsList) {
      if (!('focus' in client)) continue;
      // Reloading would drop a running chat, so only navigate when the open page is somewhere else.
      const here = new URL(client.url);
      const target = new URL(url, self.location.origin);
      if (here.origin === target.origin && here.pathname !== target.pathname && 'navigate' in client) await client.navigate(target.href);
      return client.focus();
    }
    return self.clients.openWindow ? self.clients.openWindow(url) : undefined;
  })());
});

// Cache static presentation only; never cache conversations, config or admin data.
const presentation='ru-presentation-2';
self.addEventListener('fetch',event=>{
  const request=event.request,url=new URL(request.url);
  if(request.method!=='GET'||url.origin!==location.origin)return;
  if(request.mode==='navigate'&&url.pathname==='/'){
    event.respondWith(fetch(request).catch(()=>new Response(`<!doctype html><html lang="bn"><meta name="viewport" content="width=device-width, initial-scale=1"><meta charset="utf-8"><title>RU Strangers</title><body style="background:#090d18;color:#f8fafc;font:18px system-ui;text-align:center;padding:22vh 6vw"><h1>RU Strangers</h1><p>ইন্টারনেট সংযোগ নেই।</p><p>You're offline.</p><a style="color:#2dd4bf" href="/">আবার চেষ্টা করুন · Retry</a><script>addEventListener('online',()=>location.reload())</script></body></html>`,{headers:{'Content-Type':'text/html; charset=utf-8'}})));
  }else if(['/refresh.css','/icon-192.png','/icon-512.png'].includes(url.pathname)&&!url.search){
    event.respondWith((async()=>{const cache=await caches.open(presentation);const old=await cache.match(request);if(old)return old;const response=await fetch(request);if(response.ok)await cache.put(request,response.clone());return response;})());
  }
});
