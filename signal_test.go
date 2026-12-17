package main

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/fasthttp/websocket"
	"github.com/gofiber/fiber/v2"
)

func readT(t *testing.T, c *websocket.Conn) map[string]interface{} {
	t.Helper()
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, b, err := c.ReadMessage()
	if err != nil {
		t.Fatal("read:", err)
	}
	var m map[string]interface{}
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal("json:", err, string(b))
	}
	return m
}

func TestSignalRelay(t *testing.T) {
	app := fiber.New()
	registerSignal(app)
	go app.Listen("127.0.0.1:3199")
	defer app.Shutdown()
	time.Sleep(300 * time.Millisecond)

	d := websocket.Dialer{}
	host, _, err := d.Dial("ws://127.0.0.1:3199/signal?room=TEST42", nil)
	if err != nil {
		t.Fatal("host dial:", err)
	}
	defer host.Close()
	if m := readT(t, host); m["t"] != "joined" || m["role"] != "host" {
		t.Fatal("host joined:", m)
	}
	guest, _, err := d.Dial("ws://127.0.0.1:3199/signal?room=test42", nil)
	if err != nil {
		t.Fatal("guest dial:", err)
	}
	defer guest.Close()
	if m := readT(t, guest); m["t"] != "joined" || m["role"] != "guest" || m["peers"] != float64(2) {
		t.Fatal("guest joined:", m)
	}
	if m := readT(t, host); m["t"] != "peer-joined" {
		t.Fatal("host peer-joined:", m)
	}
	// offer host->guest, answer+ice guest->host
	host.WriteJSON(map[string]interface{}{"t": "offer", "sdp": "OFFER-SDP"})
	if m := readT(t, guest); m["t"] != "offer" || m["sdp"] != "OFFER-SDP" {
		t.Fatal("offer relay:", m)
	}
	guest.WriteJSON(map[string]interface{}{"t": "answer", "sdp": "ANS"})
	guest.WriteJSON(map[string]interface{}{"t": "ice", "candidate": "cand1"})
	if m := readT(t, host); m["t"] != "answer" {
		t.Fatal("answer relay:", m)
	}
	if m := readT(t, host); m["t"] != "ice" || m["candidate"] != "cand1" {
		t.Fatal("ice relay:", m)
	}
	// third peer rejected
	third, _, err := d.Dial("ws://127.0.0.1:3199/signal?room=TEST42", nil)
	if err != nil {
		t.Fatal("third dial:", err)
	}
	defer third.Close()
	if m := readT(t, third); m["error"] != "room-full" {
		t.Fatal("third should be room-full:", m)
	}
	// unknown type not relayed; guest leaves -> peer-left
	guest.WriteJSON(map[string]interface{}{"t": "hack", "x": 1})
	guest.Close()
	if m := readT(t, host); m["t"] != "peer-left" {
		t.Fatal("peer-left:", m)
	}
	// bad code
	bad, _, err := d.Dial("ws://127.0.0.1:3199/signal?room=!!", nil)
	if err != nil {
		t.Fatal("bad dial:", err)
	}
	defer bad.Close()
	if m := readT(t, bad); m["error"] != "bad-room-code" {
		t.Fatal("bad code:", m)
	}
}
