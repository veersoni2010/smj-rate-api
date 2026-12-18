package main

// SMJ File Transfer — WebRTC signaling + relay fallback, SAME Fiber service.
// GET /signal?room=CODE (WebSocket). Max 2 peers per room. Signaling JSON
// (offer/answer/ice/bye) relayed verbatim. File data normally flows
// peer-to-peer (WebRTC data channel); when ICE fails (mobile CGNAT, no
// TURN), clients switch to relay mode: file meta/ack/done JSON + binary
// chunks pass through this socket in transit only — nothing is stored,
// room relay bytes are capped (Render free bandwidth protection).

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
	signalMaxMsg   = 256 * 1024 // SDP/ICE few KB; relay chunks are 32KB
	relayMaxBytes  = 1 << 30    // 1GB relayed per room, then relay stops
	roomWaitExpiry = 15 * time.Minute
	roomMaxAge     = 2 * time.Hour
)

var roomCodeRe = regexp.MustCompile(`^[A-Z0-9]{4,12}$`)

type signalPeer struct {
	conn   *websocket.Conn
	mu     sync.Mutex // serializes writes (relay + ping + notices)
	role   string
	sid    string // per-page session id: reconnect replaces own stale peer
	legacy bool   // old client without role param
}

func (p *signalPeer) send(b []byte) { p.sendType(websocket.TextMessage, b) }

func (p *signalPeer) sendType(mt int, b []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
	_ = p.conn.WriteMessage(mt, b)
}

func (p *signalPeer) sendJSON(v map[string]interface{}) {
	b, _ := json.Marshal(v)
	p.send(b)
}

type signalRoom struct {
	peers      [2]*signalPeer
	created    time.Time
	relayBytes int64
}

var (
	roomsMu sync.Mutex
	rooms   = map[string]*signalRoom{}
)

// joinRoom returns (room, peer, other, replaced, errCode).
// role=host: slot 0, host-exists if taken by another session (client
// auto-picks a fresh code). role=guest: needs a host already waiting,
// else no-host (prevents sender-first deadlock where nobody offers).
// Same sid reconnecting replaces its own stale peer (page refresh /
// network drop) instead of filling the room. Legacy clients (no role)
// take the first free slot; a real host arriving later swaps a legacy
// first peer into the guest slot.
func joinRoom(code string, c *websocket.Conn, role, sid string) (*signalRoom, *signalPeer, *signalPeer, *signalPeer, string) {
	roomsMu.Lock()
	defer roomsMu.Unlock()
	r := rooms[code]
	if r != nil {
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
			r = nil
		}
	}
	if r == nil {
		r = &signalRoom{created: time.Now()}
		rooms[code] = r
	}
	mk := func(slot int, rname string) (*signalRoom, *signalPeer, *signalPeer, *signalPeer, string) {
		p := &signalPeer{conn: c, role: rname, sid: sid, legacy: role == ""}
		replaced := r.peers[slot]
		r.peers[slot] = p
		return r, p, r.peers[1-slot], replaced, ""
	}
	if sid != "" {
		for i := 0; i < 2; i++ {
			if r.peers[i] != nil && r.peers[i].sid == sid {
				return mk(i, r.peers[i].role)
			}
		}
	}
	switch role {
	case "host":
		if r.peers[0] != nil {
			if r.peers[0].legacy && r.peers[1] == nil {
				r.peers[1] = r.peers[0]
				r.peers[1].role = "guest"
				r.peers[0] = nil
			} else {
				return r, nil, nil, nil, "host-exists"
			}
		}
		return mk(0, "host")
	case "guest":
		if r.peers[0] == nil {
			return r, nil, nil, nil, "no-host"
		}
		if r.peers[1] != nil {
			return r, nil, nil, nil, "room-full"
		}
		return mk(1, "guest")
	default:
		for i := 0; i < 2; i++ {
			if r.peers[i] == nil {
				rname := "guest"
				if i == 0 {
					rname = "host"
				}
				return mk(i, rname)
			}
		}
		return r, nil, nil, nil, "room-full"
	}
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
	for range time.Tick(20 * time.Second) {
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

func (r *signalRoom) addRelay(n int) bool {
	roomsMu.Lock()
	defer roomsMu.Unlock()
	r.relayBytes += int64(n)
	return r.relayBytes <= relayMaxBytes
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
		role := strings.ToLower(strings.TrimSpace(c.Query("role")))
		if role != "host" && role != "guest" {
			role = ""
		}
		sid := strings.TrimSpace(c.Query("sid"))
		if len(sid) > 64 {
			sid = sid[:64]
		}
		room, me, other, replaced, errCode := joinRoom(code, c, role, sid)
		if errCode != "" {
			_ = c.WriteJSON(map[string]interface{}{"t": "error", "error": errCode})
			c.Close()
			return
		}
		if replaced != nil {
			replaced.conn.Close() // own stale socket from before refresh/drop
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
			o := otherPeer(room, me)
			if o == nil {
				continue
			}
			if mt == websocket.BinaryMessage {
				// Relay-mode file chunk: transit only, capped per room.
				if !room.addRelay(len(msg)) {
					me.sendJSON(map[string]interface{}{"t": "error", "error": "relay-limit"})
					continue
				}
				o.sendType(websocket.BinaryMessage, msg)
				continue
			}
			if mt != websocket.TextMessage {
				continue
			}
			var probe struct {
				T string `json:"t"`
			}
			if json.Unmarshal(msg, &probe) != nil {
				continue
			}
			switch probe.T {
			case "offer", "answer", "ice", "bye", "relay", "meta", "ack", "reject", "done":
				o.send(msg)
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
