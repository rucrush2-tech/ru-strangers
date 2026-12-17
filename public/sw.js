// Never put personal data, API responses or chats in the offline cache.
const version='ru-icons-v1';
const icons=['/icon-192.png','/icon-512.png','/apple-touch-icon.png'];
self.addEventListener('install',event=>event.waitUntil(caches.open(version).then(cache=>cache.addAll(icons))));
self.addEventListener('fetch',event=>{
  const u=new URL(event.request.url);
  if(event.request.method==='GET'&&u.origin===location.origin&&icons.includes(u.pathname))
    event.respondWith(caches.match(event.request).then(hit=>hit||fetch(event.request)));
});
