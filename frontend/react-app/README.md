Quick start:

1. Install dependencies: `npm install`
2. Dev server: `npm run dev` (open http://localhost:9991)
3. Build: `npm run build` and then `docker build -t wildfire-frontend:latest .` to build container

The main UI is the restored **3D India fire map** (`public/map.html`, rendered in an iframe on the default page). A **💬 Chat** button on the right edge opens the Fire Intelligence chat panel.

Services used by the app:

- **Dashboard (this app)**: http://localhost:9991
- **3D map data**: proxied via `/stream` → `http://localhost:9992` (dev) / `dashboard:9992` (nginx) — JSON (`/stream/api/stats`, `/stream/api/alerts`) + SSE (`/stream/api/events`)
- **Inference API**: proxied via `/api` → `http://localhost:8000` (dev) / `inference:8000` (nginx)
- **Agents chat API**: proxied via `/agent` → `http://localhost:6942` (dev) / `agents:6942` (nginx)
  - Chat uses `POST /agent/query` with `{query, conversation_id}`; override the target with `VITE_AGENT_URL`

Notes:
- If you run the frontend inside Docker, you don't need to set the API to a host name — the nginx config proxies `/api/*` to the inference service and `/agent/*` to the agent loop. Use the frontend API URL `/api` or set `VITE_API_URL` if you need a different path.
- The inference API exposes monitoring endpoints at `/monitoring/*` and a drift report at `/monitoring/drift/report` (accessible via `/api/monitoring/drift/report` when using the built frontend/nginx proxy).
