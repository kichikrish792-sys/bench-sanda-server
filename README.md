# Bench Sanda: Pen Legends — Multiplayer Server

Zero-dependency Node.js WebSocket relay for room-based multiplayer.

## Deploy on Render (free)
1. Push this folder to a GitHub repository.
2. render.com -> New -> Web Service -> connect the repo.
3. Settings: Runtime = Node, Build Command = (leave empty / `echo ok`), Start Command = `node server.js`, Instance = Free, Region = Singapore.
4. Deploy. Your server URL will be like https://bench-sanda-server.onrender.com
   WebSocket address for the game: wss://bench-sanda-server.onrender.com

Health check: open the URL in a browser — it should respond.
