# Ronokkhetro multiplayer

One Node.js server serves the game (`public/index.html`) and holds the rooms over WebSocket (`/ws`).

## Run locally
    npm install
    npm test
    npm start          # http://localhost:3000

Other devices on the same Wi-Fi: open http://<your-computer-IP>:3000

## Deploy (Render)
1. Put this folder in a Git repository.
2. In Render choose New > Blueprint (uses render.yaml), or New > Web Service with
   build `npm ci`, start `npm start`, health check `/healthz`.
3. Keep exactly ONE instance. Rooms are stored in that process's memory.
4. Open the service URL on both devices.

A Dockerfile is included for other hosts. A restart or redeploy clears all rooms.
Running several instances would need a shared store (for example Redis), which is not implemented.

## Page hosted separately
Set `<meta name="mp-server" content="wss://your-server.example/ws">` in index.html and set
`ALLOWED_ORIGINS=https://your-page.example` on the server.

## Settings
See .env.example. All are optional. Set them in your host's dashboard;
the server does not read a .env file by itself (locally: `node --env-file=.env server.js`).

## Known limits
- Damage and positions are reported by each browser, so a modified client can cheat.
- Bullet tracers of other players are not shown (unchanged from before).
