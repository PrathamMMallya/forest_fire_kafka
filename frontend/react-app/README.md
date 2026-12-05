# Wildfire dashboard

The React app serves the streaming dashboard HTML from `streaming/api.py` and
keeps the Fire Intelligence chat beside it. Run the streaming API on port 9992,
the agents service on port 6942, then start the UI:

```bash
cd frontend/react-app
npm install
npm run dev
```

Open [http://localhost:9991](http://localhost:9991). Vite proxies dashboard
data requests to the streaming API and chat requests to the agents API, so the
browser uses the React app's origin for both.

The Docker Compose frontend runs Vite directly on port 9991. It proxies
`/dashboard` and `/api/*` to the streaming service and `/agent/*` to the agents
service using the same routes as local development.
