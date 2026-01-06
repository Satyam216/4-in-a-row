import React, { useState, useEffect, useCallback, useRef } from 'react';
import './App.css';

const WS_URL = process.env.REACT_APP_WS_URL || 'ws://localhost:8080/ws';
const API_URL = process.env.REACT_APP_API_URL || 'http://localhost:8080';

function App() {
  const [ws, setWs] = useState(null);
  const [username, setUsername] = useState('');
  const [gameState, setGameState] = useState(null);
  const [message, setMessage] = useState('');
  const [connected, setConnected] = useState(false);
  const [leaderboard, setLeaderboard] = useState([]);
  const [showLeaderboard, setShowLeaderboard] = useState(false);
  const wsRef = useRef(null);

  const connectWebSocket = useCallback(() => {
    const socket = new WebSocket(WS_URL);
    wsRef.current = socket;

    socket.onopen = () => {
      console.log('WebSocket connected');
      setConnected(true);
      setWs(socket);
      
      // Send join message after connection is established
      if (username) {
        socket.send(JSON.stringify({
          type: 'join',
          payload: { username }
        }));
      }
    };

    socket.onmessage = (event) => {
      try {
        const data = JSON.parse(event.data);
        handleMessage(data);
      } catch (err) {
        console.error('Error parsing message:', err);
      }
    };

    socket.onerror = (error) => {
      console.error('WebSocket error:', error);
      setMessage('Connection error. Please refresh.');
    };

    socket.onclose = () => {
      console.log('WebSocket disconnected');
      setConnected(false);
      setWs(null);
      wsRef.current = null;
    };
  }, [username]);

  const handleMessage = (data) => {
    console.log('Received message:', data);
    switch (data.type) {
      case 'waiting':
        setMessage('Waiting for opponent...');
        break;
      case 'game_start':
      case 'game_state':
        setGameState(data.payload);
        setMessage(data.payload.message || 'Game started!');
        break;
      case 'move_result':
        setGameState(data.payload);
        if (data.payload.message) {
          setMessage(data.payload.message);
        }
        break;
      case 'game_over':
        setGameState(data.payload);
        setMessage(data.payload.message || 'Game Over!');
        fetchLeaderboard();
        break;
      case 'error':
        setMessage(data.payload?.message || 'An error occurred');
        break;
      default:
        console.log('Unknown message type:', data.type);
    }
  };

  const joinGame = () => {
    if (!username.trim()) {
      setMessage('Please enter a username');
      return;
    }
    connectWebSocket();
  };

  const makeMove = (col) => {
    if (!ws || !gameState || gameState.status !== 'in_progress') {
      return;
    }

    // Check if WebSocket is open before sending
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify({
        type: 'move',
        payload: { column: col }
      }));
    } else {
      setMessage('Connection lost. Please refresh.');
    }
  };

  const fetchLeaderboard = async () => {
    try {
      const response = await fetch(`${API_URL}/api/leaderboard`);
      const data = await response.json();
      setLeaderboard(data || []);
    } catch (err) {
      console.error('Error fetching leaderboard:', err);
    }
  };

  useEffect(() => {
    fetchLeaderboard();
  }, []);

  const resetGame = () => {
    if (ws) {
      ws.close();
    }
    setWs(null);
    setGameState(null);
    setMessage('');
    setConnected(false);
  };

  if (!connected || !gameState) {
    return (
      <div className="app">
        <h1>🎯 4 in a Row</h1>
        <div className="join-container">
          <input
            type="text"
            placeholder="Enter your username"
            value={username}
            onChange={(e) => setUsername(e.target.value)}
            onKeyPress={(e) => e.key === 'Enter' && joinGame()}
          />
          <button onClick={joinGame}>Join Game</button>
          {message && <p className="message">{message}</p>}
        </div>
        <button onClick={() => setShowLeaderboard(!showLeaderboard)}>
          {showLeaderboard ? 'Hide' : 'Show'} Leaderboard
        </button>
        {showLeaderboard && <Leaderboard data={leaderboard} />}
      </div>
    );
  }

  return (
    <div className="app">
      <h1>🎯 4 in a Row</h1>
      <GameInfo gameState={gameState} username={username} />
      {message && <p className="message">{message}</p>}
      <Board 
        board={gameState.board} 
        onMove={makeMove}
        disabled={gameState.status !== 'in_progress'}
        winningLine={gameState.winningLine}
      />
      <button onClick={resetGame}>New Game</button>
      <button onClick={() => setShowLeaderboard(!showLeaderboard)}>
        {showLeaderboard ? 'Hide' : 'Show'} Leaderboard
      </button>
      {showLeaderboard && <Leaderboard data={leaderboard} />}
    </div>
  );
}

function GameInfo({ gameState, username }) {
  const isMyTurn = () => {
    if (gameState.currentTurn === 1 && gameState.player1.username === username) {
      return true;
    }
    if (gameState.currentTurn === 2 && gameState.player2?.username === username) {
      return true;
    }
    return false;
  };

  const getOpponent = () => {
    if (gameState.player1.username === username) {
      return gameState.player2;
    }
    return gameState.player1;
  };

  return (
    <div className="game-info">
      <div className="players">
        <div className={`player ${gameState.currentTurn === 1 ? 'active' : ''}`}>
          <span className="disc player1"></span>
          {gameState.player1.username}
        </div>
        <div className={`player ${gameState.currentTurn === 2 ? 'active' : ''}`}>
          <span className="disc player2"></span>
          {gameState.player2?.username || 'Waiting...'}
          {gameState.player2?.isBot && ' 🤖'}
        </div>
      </div>
      {gameState.status === 'in_progress' && (
        <p className="turn-indicator">
          {isMyTurn() ? "Your turn!" : `${getOpponent()?.username}'s turn`}
        </p>
      )}
    </div>
  );
}

function Board({ board, onMove, disabled, winningLine = [] }) {
  const isWinningCell = (row, col) => {
    return winningLine && winningLine.some(pos => pos.row === row && pos.col === col);
  };

  return (
    <div className="board">
      {[0, 1, 2, 3, 4, 5, 6].map(col => (
        <div key={col} className="column">
          <button 
            className="drop-button"
            onClick={() => onMove(col)}
            disabled={disabled}
          >
            ↓
          </button>
          {[0, 1, 2, 3, 4, 5].map(row => (
            <div 
              key={`${row}-${col}`} 
              className={`cell ${isWinningCell(row, col) ? 'winning' : ''}`}
            >
              {board[row][col] !== 0 && (
                <div className={`disc player${board[row][col]}`}></div>
              )}
            </div>
          ))}
        </div>
      ))}
    </div>
  );
}

function Leaderboard({ data }) {
  return (
    <div className="leaderboard">
      <h2>🏆 Leaderboard</h2>
      {data.length === 0 ? (
        <p>No games played yet</p>
      ) : (
        <table>
          <thead>
            <tr>
              <th>Rank</th>
              <th>Player</th>
              <th>Wins</th>
            </tr>
          </thead>
          <tbody>
            {data.map((player, index) => (
              <tr key={player.username}>
                <td>{index + 1}</td>
                <td>{player.username}</td>
                <td>{player.wins}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

export default App;