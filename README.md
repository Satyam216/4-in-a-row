# 🎯 4 in a Row - Real-Time Multiplayer Game

Backend Engineering - A real-time multiplayer Connect Four game.

## 🚀 Live Demo

frontend url : https://4-in-a-row-murex.vercel.app/
backend url : https://four-in-a-row-avgz.onrender.com

## ✨ Features

✅ Real-time multiplayer via WebSockets  
✅ Competitive AI bot with strategic moves  
✅ 10-second matchmaking timeout  
✅ Persistent game storage (PostgreSQL)  
✅ Live leaderboard tracking  
✅ Beautiful animated UI  
✅ Reconnection support  

## 🛠️ Tech Stack

- **Backend**: Go (Golang) with Gorilla WebSocket
- **Frontend**: React
- **Database**: PostgreSQL
- **Real-time**: WebSockets
- **Containerization**: Docker & Docker Compose

## 🎮 How to Run
```bash
# Clone the repository
git clone https://github.com/imkk21/4-in-a-row.git
cd 4-in-a-row

# Start with Docker
docker-compose up --build

# Open in browser
http://localhost:3000
```

## 🎯 Game Rules

- 7×6 grid
- Drop discs into columns
- Connect 4 discs (horizontal, vertical, or diagonal) to win
- Bot joins automatically after 10 seconds if no player found

## 🤖 Bot Strategy

The bot uses a **strategic AI** that:
- Detects immediate winning moves
- Blocks opponent's winning moves
- Prefers center columns for better positioning
- Makes intelligent decisions (not random)

## 📊 API Endpoints

- `GET /health` - Health check
- `GET /api/leaderboard` - Top players
- `GET /api/stats` - Game statistics
- `WS /ws` - WebSocket connection for gameplay

## 📸 Screenshots

[Add your screenshots here]

## 👨‍💻 Author

Kunal - Backend Engineering 

## 📄 License

MIT