package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/handlers"
	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
	"github.com/joho/godotenv"
	_ "github.com/lib/pq"
	"github.com/segmentio/kafka-go"
)

// Game constants
const (
	Rows    = 6
	Cols    = 7
	Empty   = 0
	Player1 = 1
	Player2 = 2
)

// Game structs
type Game struct {
	ID          string
	Player1     *Player
	Player2     *Player
	Board       [Rows][Cols]int
	CurrentTurn int
	Status      string
	Winner      int
	StartTime   time.Time
	EndTime     *time.Time
	MoveCount   int
	mu          sync.RWMutex
}

type Player struct {
	ID       string
	Username string
	IsBot    bool
}

type Client struct {
	ID       string
	Username string
	Conn     *websocket.Conn
	Send     chan []byte
	GameID   string
	mu       sync.RWMutex
}

type GameManager struct {
	games   map[string]*Game
	clients map[string]*Client
	mu      sync.RWMutex
	db      *sql.DB
	kafka   *kafka.Writer
}

type Matchmaker struct {
	queue       []*QueueEntry
	mu          sync.RWMutex
	gameManager *GameManager
}

type QueueEntry struct {
	ClientID string
	Username string
	JoinedAt time.Time
	Matched  bool
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

var gameManager *GameManager
var matchmaker *Matchmaker

func main() {
	godotenv.Load()

	// Initialize database
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://postgres:postgres@localhost:5432/connect4?sslmode=disable"
	}

	db, err := sql.Open("postgres", dbURL)
	if err != nil {
		log.Printf("Database connection failed (continuing without DB): %v", err)
	} else {
		log.Println("Database connected successfully")
		createTables(db)
	}

	// Initialize Kafka (optional)
	var kafkaWriter *kafka.Writer
	if os.Getenv("KAFKA_ENABLED") == "true" {
		brokers := os.Getenv("KAFKA_BROKERS")
		if brokers == "" {
			brokers = "localhost:9092"
		}
		kafkaWriter = &kafka.Writer{
			Addr:     kafka.TCP(brokers),
			Topic:    "game-events",
			Balancer: &kafka.LeastBytes{},
		}
		log.Println("Kafka initialized")
	}

	// Initialize game manager
	gameManager = &GameManager{
		games:   make(map[string]*Game),
		clients: make(map[string]*Client),
		db:      db,
		kafka:   kafkaWriter,
	}

	// Initialize matchmaker
	matchmaker = &Matchmaker{
		queue:       make([]*QueueEntry, 0),
		gameManager: gameManager,
	}
	go matchmaker.Start()

	// Setup routes
	router := mux.NewRouter()
	router.HandleFunc("/health", healthHandler).Methods("GET")
	router.HandleFunc("/ws", wsHandler)
	router.HandleFunc("/api/leaderboard", leaderboardHandler).Methods("GET")
	router.HandleFunc("/api/stats", statsHandler).Methods("GET")

	// CORS
	corsHandler := handlers.CORS(
		handlers.AllowedOrigins([]string{"*"}),
		handlers.AllowedMethods([]string{"GET", "POST", "OPTIONS"}),
		handlers.AllowedHeaders([]string{"Content-Type"}),
	)(router)

	// Start server
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	server := &http.Server{
		Addr:    ":" + port,
		Handler: corsHandler,
	}

	go func() {
		log.Printf("🚀 Server running on port %s", port)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down...")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	server.Shutdown(ctx)
}

func createTables(db *sql.DB) {
	query := `
	CREATE TABLE IF NOT EXISTS games (
		id VARCHAR(255) PRIMARY KEY,
		player1 VARCHAR(255) NOT NULL,
		player2 VARCHAR(255) NOT NULL,
		winner INTEGER DEFAULT 0,
		duration INTEGER NOT NULL,
		move_count INTEGER NOT NULL,
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
	)`
	_, err := db.Exec(query)
	if err != nil {
		log.Printf("Failed to create tables: %v", err)
	}
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "healthy"})
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("Upgrade error: %v", err)
		return
	}

	client := &Client{
		ID:   uuid.New().String(),
		Conn: conn,
		Send: make(chan []byte, 256),
	}

	go client.writePump()
	client.readPump()
}

func (c *Client) readPump() {
	defer func() {
		gameManager.handleDisconnect(c)
		c.Conn.Close()
	}()

	for {
		_, message, err := c.Conn.ReadMessage()
		if err != nil {
			break
		}

		var msg map[string]interface{}
		if err := json.Unmarshal(message, &msg); err != nil {
			continue
		}

		msgType, _ := msg["type"].(string)
		payload, _ := msg["payload"].(map[string]interface{})

		switch msgType {
		case "join":
			username, _ := payload["username"].(string)
			c.Username = username
			gameManager.registerClient(c)
			matchmaker.addToQueue(c)

		case "move":
			col := int(payload["column"].(float64))
			gameManager.handleMove(c, col)
		}
	}
}

func (c *Client) writePump() {
	ticker := time.NewTicker(54 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case message := <-c.Send:
			c.Conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			c.Conn.WriteMessage(websocket.TextMessage, message)
		case <-ticker.C:
			c.Conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			c.Conn.WriteMessage(websocket.PingMessage, nil)
		}
	}
}

func (c *Client) sendMessage(msgType string, payload interface{}) {
	data, _ := json.Marshal(map[string]interface{}{
		"type":    msgType,
		"payload": payload,
	})
	select {
	case c.Send <- data:
	default:
	}
}

// GameManager methods
func (gm *GameManager) registerClient(client *Client) {
	gm.mu.Lock()
	defer gm.mu.Unlock()
	gm.clients[client.ID] = client
	log.Printf("Client registered: %s", client.Username)
}

func (gm *GameManager) handleDisconnect(client *Client) {
	gm.mu.Lock()
	defer gm.mu.Unlock()
	delete(gm.clients, client.ID)
	log.Printf("Client disconnected: %s", client.Username)
}

func (gm *GameManager) createGame(player1 *Client) string {
	gm.mu.Lock()
	defer gm.mu.Unlock()

	gameID := uuid.New().String()
	game := &Game{
		ID: gameID,
		Player1: &Player{
			ID:       player1.ID,
			Username: player1.Username,
			IsBot:    false,
		},
		CurrentTurn: Player1,
		Status:      "in_progress",
		StartTime:   time.Now(),
	}

	gm.games[gameID] = game
	player1.GameID = gameID

	log.Printf("Game created: %s", gameID)
	return gameID
}

func (gm *GameManager) addPlayerToGame(gameID string, player2 *Client) {
	gm.mu.Lock()
	defer gm.mu.Unlock()

	game := gm.games[gameID]
	if game == nil {
		return
	}

	game.Player2 = &Player{
		ID:       player2.ID,
		Username: player2.Username,
		IsBot:    false,
	}
	player2.GameID = gameID

	log.Printf("Player2 joined game: %s", gameID)
}

func (gm *GameManager) addBotToGame(gameID string) {
	gm.mu.Lock()
	defer gm.mu.Unlock()

	game := gm.games[gameID]
	if game == nil {
		return
	}

	game.Player2 = &Player{
		ID:       "bot",
		Username: "Bot",
		IsBot:    true,
	}

	log.Printf("Bot joined game: %s", gameID)
}

func (gm *GameManager) notifyGameStart(gameID string) {
	gm.mu.RLock()
	game := gm.games[gameID]
	gm.mu.RUnlock()

	if game == nil {
		return
	}

	gm.broadcastGameState(game)
}

func (gm *GameManager) handleMove(client *Client, col int) {
	gm.mu.RLock()
	game := gm.games[client.GameID]
	gm.mu.RUnlock()

	if game == nil {
		return
	}

	// Make move
	result := game.makeMove(client.ID, col)
	if !result["valid"].(bool) {
		return
	}

	// Broadcast
	gm.broadcastGameState(game)

	// Check if game over
	if result["gameOver"].(bool) {
		gm.saveGame(game)
		return
	}

	// Bot move
	if game.Player2.IsBot && game.CurrentTurn == Player2 {
		go func() {
			time.Sleep(500 * time.Millisecond)
			botCol := getBotMove(game)
			if botCol >= 0 {
				result := game.makeMove("bot", botCol)
				gm.broadcastGameState(game)
				if result["gameOver"].(bool) {
					gm.saveGame(game)
				}
			}
		}()
	}
}

func (gm *GameManager) broadcastGameState(game *Game) {
	gm.mu.RLock()
	defer gm.mu.RUnlock()

	payload := map[string]interface{}{
		"gameId":      game.ID,
		"board":       game.Board,
		"currentTurn": game.CurrentTurn,
		"status":      game.Status,
		"player1": map[string]interface{}{
			"id":       game.Player1.ID,
			"username": game.Player1.Username,
			"isBot":    game.Player1.IsBot,
		},
	}

	if game.Player2 != nil {
		payload["player2"] = map[string]interface{}{
			"id":       game.Player2.ID,
			"username": game.Player2.Username,
			"isBot":    game.Player2.IsBot,
		}
	}

	if game.Winner > 0 {
		payload["winner"] = game.Winner
		if game.Winner == Player1 {
			payload["message"] = game.Player1.Username + " wins!"
		} else {
			payload["message"] = game.Player2.Username + " wins!"
		}
	} else if game.Status == "finished" {
		payload["message"] = "Draw!"
	}

	for _, client := range gm.clients {
		if client.GameID == game.ID {
			client.sendMessage("game_state", payload)
		}
	}
}

func (gm *GameManager) saveGame(game *Game) {
	if gm.db == nil {
		return
	}

	duration := int(time.Since(game.StartTime).Seconds())
	_, err := gm.db.Exec(
		"INSERT INTO games (id, player1, player2, winner, duration, move_count) VALUES ($1, $2, $3, $4, $5, $6)",
		game.ID, game.Player1.Username, game.Player2.Username, game.Winner, duration, game.MoveCount,
	)
	if err != nil {
		log.Printf("Error saving game: %v", err)
	}
}

// Game methods
func (g *Game) makeMove(playerID string, col int) map[string]interface{} {
	g.mu.Lock()
	defer g.mu.Unlock()

	// Validate
	if col < 0 || col >= Cols || g.Board[0][col] != Empty {
		return map[string]interface{}{"valid": false}
	}

	// Find row
	row := -1
	for r := Rows - 1; r >= 0; r-- {
		if g.Board[r][col] == Empty {
			row = r
			break
		}
	}

	if row == -1 {
		return map[string]interface{}{"valid": false}
	}

	// Make move
	g.Board[row][col] = g.CurrentTurn
	g.MoveCount++

	// Check winner
	winner := g.checkWinner(row, col)
	gameOver := winner > 0 || g.isBoardFull()

	if gameOver {
		g.Status = "finished"
		g.Winner = winner
		now := time.Now()
		g.EndTime = &now
	} else {
		g.CurrentTurn = 3 - g.CurrentTurn
	}

	return map[string]interface{}{
		"valid":    true,
		"gameOver": gameOver,
		"winner":   winner,
	}
}

func (g *Game) checkWinner(row, col int) int {
	player := g.Board[row][col]
	directions := [][2]int{{0, 1}, {1, 0}, {1, 1}, {1, -1}}

	for _, dir := range directions {
		count := 1
		// Check positive direction
		r, c := row+dir[0], col+dir[1]
		for r >= 0 && r < Rows && c >= 0 && c < Cols && g.Board[r][c] == player {
			count++
			r += dir[0]
			c += dir[1]
		}
		// Check negative direction
		r, c = row-dir[0], col-dir[1]
		for r >= 0 && r < Rows && c >= 0 && c < Cols && g.Board[r][c] == player {
			count++
			r -= dir[0]
			c -= dir[1]
		}
		if count >= 4 {
			return player
		}
	}
	return 0
}

func (g *Game) isBoardFull() bool {
	for c := 0; c < Cols; c++ {
		if g.Board[0][c] == Empty {
			return false
		}
	}
	return true
}

// Matchmaker methods
func (m *Matchmaker) Start() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		m.processQueue()
	}
}

func (m *Matchmaker) addToQueue(client *Client) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry := &QueueEntry{
		ClientID: client.ID,
		Username: client.Username,
		JoinedAt: time.Now(),
	}
	m.queue = append(m.queue, entry)

	client.sendMessage("waiting", map[string]string{"message": "Waiting for opponent..."})
	log.Printf("Added to queue: %s", client.Username)
}

func (m *Matchmaker) processQueue() {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()
	newQueue := make([]*QueueEntry, 0)

	for i := 0; i < len(m.queue); i++ {
		if m.queue[i].Matched {
			continue
		}

		// Timeout - add bot
		if now.Sub(m.queue[i].JoinedAt) >= 10*time.Second {
			m.matchWithBot(m.queue[i])
			continue
		}

		// Try to match with another player
		matched := false
		for j := i + 1; j < len(m.queue); j++ {
			if !m.queue[j].Matched {
				m.matchPlayers(m.queue[i], m.queue[j])
				m.queue[j].Matched = true
				matched = true
				break
			}
		}

		if !matched {
			newQueue = append(newQueue, m.queue[i])
		}
	}

	m.queue = newQueue
}

func (m *Matchmaker) matchPlayers(e1, e2 *QueueEntry) {
	gameManager.mu.RLock()
	client1 := gameManager.clients[e1.ClientID]
	client2 := gameManager.clients[e2.ClientID]
	gameManager.mu.RUnlock()

	if client1 == nil || client2 == nil {
		return
	}

	gameID := gameManager.createGame(client1)
	gameManager.addPlayerToGame(gameID, client2)
	gameManager.notifyGameStart(gameID)

	e1.Matched = true
	e2.Matched = true
}

func (m *Matchmaker) matchWithBot(entry *QueueEntry) {
	gameManager.mu.RLock()
	client := gameManager.clients[entry.ClientID]
	gameManager.mu.RUnlock()

	if client == nil {
		return
	}

	gameID := gameManager.createGame(client)
	gameManager.addBotToGame(gameID)
	gameManager.notifyGameStart(gameID)

	entry.Matched = true
}

// Bot AI
func getBotMove(game *Game) int {
	game.mu.RLock()
	defer game.mu.RUnlock()

	// Check for immediate win
	for col := 0; col < Cols; col++ {
		if game.Board[0][col] == Empty {
			if checkWinningMove(game, col, Player2) {
				return col
			}
		}
	}

	// Block opponent win
	for col := 0; col < Cols; col++ {
		if game.Board[0][col] == Empty {
			if checkWinningMove(game, col, Player1) {
				return col
			}
		}
	}

	// Prefer center
	if game.Board[0][3] == Empty {
		return 3
	}

	// Random valid move
	validMoves := make([]int, 0)
	for col := 0; col < Cols; col++ {
		if game.Board[0][col] == Empty {
			validMoves = append(validMoves, col)
		}
	}

	if len(validMoves) > 0 {
		return validMoves[rand.Intn(len(validMoves))]
	}

	return -1
}

func checkWinningMove(game *Game, col, player int) bool {
	row := -1
	for r := Rows - 1; r >= 0; r-- {
		if game.Board[r][col] == Empty {
			row = r
			break
		}
	}

	if row == -1 {
		return false
	}

	// Temporarily place piece
	game.Board[row][col] = player
	winner := game.checkWinner(row, col)
	game.Board[row][col] = Empty

	return winner == player
}

// Handlers
func leaderboardHandler(w http.ResponseWriter, r *http.Request) {
	if gameManager.db == nil {
		json.NewEncoder(w).Encode([]interface{}{})
		return
	}

	rows, err := gameManager.db.Query(`
		SELECT username, COUNT(*) as wins
		FROM (
			SELECT player1 as username FROM games WHERE winner = 1
			UNION ALL
			SELECT player2 as username FROM games WHERE winner = 2
		) as winners
		WHERE username != 'Bot'
		GROUP BY username
		ORDER BY wins DESC
		LIMIT 10
	`)

	if err != nil {
		json.NewEncoder(w).Encode([]interface{}{})
		return
	}
	defer rows.Close()

	leaderboard := make([]map[string]interface{}, 0)
	for rows.Next() {
		var username string
		var wins int
		rows.Scan(&username, &wins)
		leaderboard = append(leaderboard, map[string]interface{}{
			"username": username,
			"wins":     wins,
		})
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(leaderboard)
}

func statsHandler(w http.ResponseWriter, r *http.Request) {
	stats := map[string]interface{}{
		"totalGames":   0,
		"avgDuration":  0.0,
		"totalPlayers": 0,
	}

	if gameManager.db != nil {
		var total int
		var avg float64
		gameManager.db.QueryRow("SELECT COUNT(*), COALESCE(AVG(duration), 0) FROM games").Scan(&total, &avg)
		stats["totalGames"] = total
		stats["avgDuration"] = avg
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}
