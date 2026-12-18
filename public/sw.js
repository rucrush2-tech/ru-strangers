'use strict';

self.addEventListener('push', (event) => {
  let data = {};
  try { data = event.data ? event.data.json() : {}; } catch (e) { data = {}; }
  const title = String(data.title || 'RU Strangers').slice(0, 80);
  const options = {
    body: String(data.body || 'আপনার নতুন মেসেজ এসেছে').slice(0, 140),
    tag: String(data.tag || 'ru-strangers').slice(0, 120),
    data: { url: typeof data.url === 'string' && data.url.startsWith('/') ? data.url : '/' },
    renotify: false
  };
  event.waitUntil(self.registration.showNotification(title, options));
});

self.addEventListener('notificationclick', (event) => {
  event.notification.close();
  const url = event.notification.data && event.notification.data.url || '/';
  event.waitUntil((async () => {
    const clientsList = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
    for (const client of clientsList) {
      if ('focus' in client) {
        if ('navigate' in client && new URL(client.url).origin === self.location.origin) await client.navigate(url);
        return client.focus();
      }
    }
    return self.clients.openWindow ? self.clients.openWindow(url) : undefined;
  })());
});
