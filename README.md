# 🎨 Gartic LAN

A professional realtime Gartic Phone inspired multiplayer drawing game designed for LAN and VPN play.

Built with Python, FastAPI and WebSockets for fast low latency gameplay without requiring any public server or hosting.

Perfect for:

* LAN parties
* Friends over Hamachi / Radmin VPN / ZeroTier
* Offline networks
* Private multiplayer sessions
* Low latency drawing games

---

## ✨ Features

* Realtime synchronized drawing
* Multiplayer room system
* WebSocket powered networking
* Professional dark theme UI
* Responsive layout for Chrome and Firefox
* LAN / VPN compatible
* Reconnect support
* Host migration
* Live chat system
* Replay-ready architecture
* Drawing tools:

  * Brush
  * Eraser
  * Line
  * Rectangle
  * Circle
  * Fill bucket
* Color palette
* Mobile touch support
* Persian/Farsi text support
* Emoji support
* Tick-based game timers
* Event-driven backend architecture

---

## 🛠 Tech Stack

### Backend

* Python
* FastAPI
* WebSockets
* AsyncIO
* Uvicorn

### Frontend

* Vanilla HTML
* Vanilla CSS
* Vanilla JavaScript
* HTML5 Canvas

No external frameworks or CDNs required.

Works fully offline inside local networks.

---

## 🚀 Running The Server

Install dependencies:

```bash
pip install fastapi uvicorn websockets
```

Run the server:

```bash
python server.py
```

Server will automatically display:

* localhost address
* LAN IP address

Example:

```txt
http://192.168.1.5:8000
```

Other players can join using the same LAN/VPN IP.

---

## 🌐 VPN / Virtual LAN Support

Tested and designed for:

* Hamachi
* Radmin VPN
* ZeroTier
* Local WiFi networks

No internet hosting required.

---

## 📁 Project Structure

```txt
project/
│
├── server.py
│
├── static/
│   └── index.html
│
└── README.md
```

---

## 🎮 Gameplay

1. Create a room
2. Friends join using the room code
3. Players write prompts
4. Next player draws the prompt
5. Next player guesses the drawing
6. The chain continues
7. Final replay shows the full hilarious sequence

---

## ⚡ Architecture

This project is designed with a scalable realtime architecture:

* Queue-based websocket broadcasting
* Async-safe room management
* Server authoritative game logic
* Tick-based synchronization
* Replay-ready event storage
* Realtime stroke batching
* Disconnect handling
* Reconnect tokens
* Heartbeat system

---

## 📌 Notes

This project is optimized for LAN environments and private multiplayer sessions.

It does not require:

* Cloud hosting
* Dedicated servers
* Public IPs
* External APIs
* Internet access after setup

---

## 📜 License

MIT License

---

## ❤️ Inspired By

Inspired by the gameplay style of Gartic and party drawing games.
