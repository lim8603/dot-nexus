// Minimal PWA shell service worker for dot-nexus (`ui_spec.md` SCR-005).
// Strictly caches only static UI shell assets; API, WebSocket, and media routes always bypass cache.
// The Vite build hook injects the exact build hash and emitted JS/CSS bundle paths into `dist/sw.js`.
const CACHE_NAME = "dot-nexus-shell-7bb8348fc0c6";
const SHELL_ASSETS = [
  "/",
  "/manifest.webmanifest",
  "/icons/icon.svg",
  "/assets/index-C1EPEaGg.js",
  "/assets/index-CxuOK8NW.css",
];

self.addEventListener("install", (event) => {
  event.waitUntil(
    caches
      .open(CACHE_NAME)
      .then((cache) => cache.addAll(SHELL_ASSETS))
      .then(() => self.skipWaiting()),
  );
});

self.addEventListener("activate", (event) => {
  event.waitUntil(
    caches
      .keys()
      .then((keys) =>
        Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k))),
      )
      .then(() => self.clients.claim()),
  );
});

self.addEventListener("fetch", (event) => {
  const req = event.request;
  if (req.method !== "GET") return;
  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;
  if (url.pathname.startsWith("/api/") || url.pathname.startsWith("/ws/")) return;

  const isCacheableStatic =
    url.pathname.startsWith("/assets/") ||
    url.pathname.startsWith("/icons/") ||
    SHELL_ASSETS.includes(url.pathname);

  if (!isCacheableStatic && req.mode !== "navigate") {
    return;
  }

  event.respondWith(
    fetch(req)
      .then((res) => {
        if (res.ok && isCacheableStatic) {
          const copy = res.clone();
          caches.open(CACHE_NAME).then((cache) => cache.put(req, copy));
        }
        return res;
      })
      .catch(() =>
        caches.match(req).then((cached) => {
          if (cached) return cached;
          if (req.mode === "navigate") {
            return caches.match("/");
          }
          return Response.error();
        }),
      ),
  );
});
