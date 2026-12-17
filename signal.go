package main

// SMJ File Transfer — WebRTC signaling on the SAME Fiber service.
// GET /signal?room=CODE (WebSocket). Max 2 peers per room; JSON messages
// (offer/answer/ice/bye) relayed verbatim to the other peer. File data
// never touches this server — it flows peer-to-peer over the WebRTC
// data channel. Nothing is stored.

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gofiber/contrib/websocket"
	"github.com/gofiber/fiber/v2"
)

const (
	signalMaxMsg   = 64 * 1024 // SDP/ICE are a few KB; hard cap
	roomWaitExpiry = 15 * time.Minute
	roomMaxAge     = 2 * time.Hour
)

var roomCodeRe = regexp.MustCompile(`^[A-Z0-9]{4,12}$`)

type signalPeer struct {
	conn *websocket.Conn
	mu   sync.Mutex // serializes writes (relay + ping + notices)
	role string
}

func (p *signalPeer) send(b []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_ = p.conn.WriteMessage(websocket.TextMessage, b)
}

func (p *signalPeer) sendJSON(v map[string]interface{}) {
	b, _ := json.Marshal(v)
	p.send(b)
}

type signalRoom struct {
	peers   [2]*signalPeer
	created time.Time
}

var (
	roomsMu sync.Mutex
	rooms   = map[string]*signalRoom{}
)

// joinRoom returns (room, peer, other, ok). ok=false when room is full.
func joinRoom(code string, c *websocket.Conn) (*signalRoom, *signalPeer, *signalPeer, bool) {
	roomsMu.Lock()
	defer roomsMu.Unlock()
	r := rooms[code]
	if r == nil {
		r = &signalRoom{created: time.Now()}
		rooms[code] = r
	}
	for i := 0; i < 2; i++ {
		if r.peers[i] == nil {
			role := "guest"
			if i == 0 {
				role = "host"
			}
			p := &signalPeer{conn: c, role: role}
			r.peers[i] = p
			return r, p, r.peers[1-i], true
		}
	}
	return r, nil, nil, false
}

func leaveRoom(code string, r *signalRoom, p *signalPeer) *signalPeer {
	roomsMu.Lock()
	defer roomsMu.Unlock()
	var other *signalPeer
	for i := 0; i < 2; i++ {
		if r.peers[i] == p {
			r.peers[i] = nil
			other = r.peers[1-i]
		}
	}
	if r.peers[0] == nil && r.peers[1] == nil {
		delete(rooms, code)
	}
	return other
}

func otherPeer(r *signalRoom, p *signalPeer) *signalPeer {
	roomsMu.Lock()
	defer roomsMu.Unlock()
	for i := 0; i < 2; i++ {
		if r.peers[i] != nil && r.peers[i] != p {
			return r.peers[i]
		}
	}
	return nil
}

// Janitor: lone waiting rooms expire in 15 min, any room in 2 h.
func signalJanitor() {
	for range time.Tick(time.Minute) {
		roomsMu.Lock()
		for code, r := range rooms {
			n := 0
			for _, p := range r.peers {
				if p != nil {
					n++
				}
			}
			age := time.Since(r.created)
			if (n < 2 && age > roomWaitExpiry) || age > roomMaxAge {
				for _, p := range r.peers {
					if p != nil {
						p.sendJSON(map[string]interface{}{"t": "error", "error": "room-expired"})
						p.conn.Close()
					}
				}
				delete(rooms, code)
			}
		}
		roomsMu.Unlock()
	}
}

func registerSignal(app *fiber.App) {
	go signalJanitor()
	app.Use("/signal", func(c *fiber.Ctx) error {
		if websocket.IsWebSocketUpgrade(c) {
			return c.Next()
		}
		return c.Status(fiber.StatusUpgradeRequired).JSON(fiber.Map{"ok": false, "error": "WebSocket chahiye: /signal?room=CODE"})
	})
	app.Get("/signal", websocket.New(func(c *websocket.Conn) {
		code := strings.ToUpper(strings.TrimSpace(c.Query("room")))
		if !roomCodeRe.MatchString(code) {
			_ = c.WriteJSON(map[string]interface{}{"t": "error", "error": "bad-room-code"})
			c.Close()
			return
		}
		room, me, other, ok := joinRoom(code, c)
		if !ok {
			_ = c.WriteJSON(map[string]interface{}{"t": "error", "error": "room-full"})
			c.Close()
			return
		}
		fmt.Println("[signal] join", code, me.role)
		peers := 1
		if other != nil {
			peers = 2
		}
		me.sendJSON(map[string]interface{}{"t": "joined", "role": me.role, "peers": peers})
		if other != nil {
			other.sendJSON(map[string]interface{}{"t": "peer-joined"})
		}
		c.SetReadLimit(signalMaxMsg)
		c.SetReadDeadline(time.Now().Add(70 * time.Second))
		c.SetPongHandler(func(string) error {
			c.SetReadDeadline(time.Now().Add(70 * time.Second))
			return nil
		})
		done := make(chan struct{})
		go func() { // keepalive ping
			t := time.NewTicker(30 * time.Second)
			defer t.Stop()
			for {
				select {
				case <-done:
					return
				case <-t.C:
					me.mu.Lock()
					c.SetWriteDeadline(time.Now().Add(10 * time.Second))
					err := c.WriteMessage(websocket.PingMessage, nil)
					me.mu.Unlock()
					if err != nil {
						c.Close()
						return
					}
				}
			}
		}()
		for {
			mt, msg, err := c.ReadMessage()
			if err != nil {
				break
			}
			c.SetReadDeadline(time.Now().Add(70 * time.Second))
			if mt != websocket.TextMessage {
				continue
			}
			// Only relay known signaling types.
			var probe struct {
				T string `json:"t"`
			}
			if json.Unmarshal(msg, &probe) != nil {
				continue
			}
			switch probe.T {
			case "offer", "answer", "ice", "bye":
				if o := otherPeer(room, me); o != nil {
					o.send(msg)
				}
			}
		}
		close(done)
		if o := leaveRoom(code, room, me); o != nil {
			o.sendJSON(map[string]interface{}{"t": "peer-left"})
		}
		fmt.Println("[signal] leave", code, me.role)
		c.Close()
	}))
}
