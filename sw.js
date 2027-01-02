// MY MONEY DIARY Service Worker v32 (Real Background Mobile Push + Sound)
const PUSH_META_CACHE = "mmd-push-meta-v1";
const ICON_SVG = "data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 180 180'%3E%3Crect width='180' height='180' rx='44' fill='%23F3DDE5'/%3E%3Ccircle cx='90' cy='90' r='64' fill='%23FFFCFA'/%3E%3Ccircle cx='90' cy='90' r='20' fill='%23F7D08A'/%3E%3Ccircle cx='90' cy='56' r='18' fill='%23F2A7BB'/%3E%3Ccircle cx='122' cy='79' r='18' fill='%23F2A7BB'/%3E%3Ccircle cx='110' cy='116' r='18' fill='%23F2A7BB'/%3E%3Ccircle cx='70' cy='116' r='18' fill='%23F2A7BB'/%3E%3Ccircle cx='58' cy='79' r='18' fill='%23F2A7BB'/%3E%3C/svg%3E";

self.addEventListener("install", () => self.skipWaiting());
self.addEventListener("activate", (event) => event.waitUntil(self.clients.claim()));

self.addEventListener("push", (event) => {
  event.waitUntil((async () => {
    let title = "MY MONEY DIARY";
    let body = "คุณมีข้อความหรือการแจ้งเตือนใหม่";
    let data = { refType: "notifications", refId: "" };
    let tag = "mmd_push_latest";

    try {
      if (event.data) {
        const parsed = event.data.json();
        if (parsed?.title) title = parsed.title;
        if (parsed?.body) body = parsed.body;
        if (parsed?.data) data = parsed.data;
        if (parsed?.tag) tag = parsed.tag;
      } else {
        const cache = await caches.open(PUSH_META_CACHE);
        const codeResp = await cache.match("/_mmd_user_code");
        const code = codeResp ? (await codeResp.text()).trim() : "";
        if (code) {
          const r = await fetch(`/api/social?action=latestNotif&code=${encodeURIComponent(code)}`, { cache: "no-store" });
          if (r.ok) {
            const j = await r.json();
            if (j?.notif) {
              title = j.notif.title || title;
              body = j.notif.body || body;
              data = { refType: j.notif.refType || "notifications", refId: j.notif.refId || "" };
              tag = `mmd_push_${j.notif.id || Date.now()}`;
            }
          }
        }
      }
    } catch {}

    return self.registration.showNotification(title, {
      body,
      icon: ICON_SVG,
      badge: ICON_SVG,
      vibrate: [180, 70, 180],
      silent: false,
      renotify: true,
      tag,
      data,
    });
  })());
});

self.addEventListener("notificationclick", (event) => {
  event.notification.close();
  const data = event.notification.data || {};
  event.waitUntil(
    self.clients.matchAll({ type: "window", includeUncontrolled: true }).then((clients) => {
      for (const client of clients) {
        if ("focus" in client) {
          client.focus();
          client.postMessage({ type: "MMD_OPEN_NOTIF", data });
          return;
        }
      }
      if (self.clients.openWindow) {
        return self.clients.openWindow("/");
      }
    })
  );
});
