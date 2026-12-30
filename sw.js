/* Service Worker for ДТЕК Одеса (PWA cache + Firebase Cloud Messaging) */
importScripts("https://www.gstatic.com/firebasejs/10.14.1/firebase-app-compat.js");
importScripts("https://www.gstatic.com/firebasejs/10.14.1/firebase-messaging-compat.js");

const CACHE_NAME = "dtek-odesa-v4";
const STATIC_ASSETS = ["./", "./index.html", "./manifest.json"];

firebase.initializeApp({
  apiKey: "AIzaSyCQbDwn3u9sSHqA2lOZOycwcKXewpVVVuE",
  authDomain: "odesa-svitlo.firebaseapp.com",
  databaseURL: "https://odesa-svitlo-default-rtdb.europe-west1.firebasedatabase.app",
  projectId: "odesa-svitlo",
  storageBucket: "odesa-svitlo.firebasestorage.app",
  messagingSenderId: "431378562497",
  appId: "1:431378562497:web:dac73f9a592853bc838340",
  measurementId: "G-PHEL9NKZZ1"
});

const messaging = firebase.messaging();

// Fallback handler for data-only background messages
messaging.onBackgroundMessage((payload) => {
  if (payload && payload.notification) {
    return;
  }
  const data = (payload && payload.data) || {};
  const title = data.title || "ДТЕК Одеса";
  const body = data.body || "Оновлення графіка відключень";
  const tag = data.tag || "dtek-odesa-push";
  self.registration.showNotification(title, {
    body,
    tag,
    renotify: true,
    data: { url: data.url || "./" }
  });
});

self.addEventListener("notificationclick", (event) => {
  event.notification.close();
  const targetUrl = (event.notification.data && event.notification.data.url) || "./";
  event.waitUntil(
    clients.matchAll({ type: "window", includeUncontrolled: true }).then((windowClients) => {
      for (const client of windowClients) {
        if ("focus" in client) {
          return client.focus();
        }
      }
      if (clients.openWindow) {
        return clients.openWindow(targetUrl);
      }
    })
  );
});

self.addEventListener("install", (event) => {
  self.skipWaiting();
  event.waitUntil(
    caches.open(CACHE_NAME).then((cache) => cache.addAll(STATIC_ASSETS)).catch(() => {})
  );
});

self.addEventListener("activate", (event) => {
  event.waitUntil(
    caches.keys().then((keys) =>
      Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k)))
    ).then(() => self.clients.claim())
  );
});

self.addEventListener("fetch", (event) => {
  const req = event.request;
  if (req.method !== "GET") return;
  const url = new URL(req.url);

  // Never cache dynamic schedule, Firebase, or Open-Meteo requests
  if (
    url.pathname.endsWith("live_override.json") ||
    url.pathname.endsWith("schedule.json") ||
    url.hostname.includes("firebasedatabase.app") ||
    url.hostname.includes("googleapis.com") ||
    url.hostname.includes("open-meteo.com")
  ) {
    return;
  }

  if (req.mode === "navigate" || url.pathname.endsWith("index.html")) {
    event.respondWith(
      fetch(req)
        .then((res) => {
          const copy = res.clone();
          caches.open(CACHE_NAME).then((cache) => cache.put(req, copy)).catch(() => {});
          return res;
        })
        .catch(() => caches.match(req).then((r) => r || caches.match("./index.html")))
    );
    return;
  }

  event.respondWith(
    caches.match(req).then((cached) => cached || fetch(req))
  );
});
