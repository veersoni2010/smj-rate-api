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

func TestSignalRoles(t *testing.T) {
	app := fiber.New()
	registerSignal(app)
	go app.Listen("127.0.0.1:3200")
	defer app.Shutdown()
	time.Sleep(300 * time.Millisecond)
	d := websocket.Dialer{}
	// guest before host -> no-host (no sender-first deadlock)
	g0, _, _ := d.Dial("ws://127.0.0.1:3200/signal?room=ROLE42&role=guest&sid=g0", nil)
	if m := readT(t, g0); m["error"] != "no-host" {
		t.Fatal("guest-first should be no-host:", m)
	}
	g0.Close()
	host, _, _ := d.Dial("ws://127.0.0.1:3200/signal?room=ROLE42&role=host&sid=h1", nil)
	defer host.Close()
	if m := readT(t, host); m["t"] != "joined" || m["role"] != "host" {
		t.Fatal("host:", m)
	}
	// second host same code -> host-exists (client auto new code)
	h2, _, _ := d.Dial("ws://127.0.0.1:3200/signal?room=ROLE42&role=host&sid=h2", nil)
	if m := readT(t, h2); m["error"] != "host-exists" {
		t.Fatal("second host:", m)
	}
	h2.Close()
	guest, _, _ := d.Dial("ws://127.0.0.1:3200/signal?room=ROLE42&role=guest&sid=g1", nil)
	defer guest.Close()
	if m := readT(t, guest); m["t"] != "joined" || m["peers"] != float64(2) {
		t.Fatal("guest:", m)
	}
	if m := readT(t, host); m["t"] != "peer-joined" {
		t.Fatal("host peer-joined:", m)
	}
	// host refresh: same sid reconnect replaces stale, room not full
	host2, _, _ := d.Dial("ws://127.0.0.1:3200/signal?room=ROLE42&role=host&sid=h1", nil)
	defer host2.Close()
	if m := readT(t, host2); m["t"] != "joined" || m["peers"] != float64(2) {
		t.Fatal("host reconnect:", m)
	}
	if m := readT(t, guest); m["t"] != "peer-joined" {
		t.Fatal("guest sees host back:", m)
	}
	host2.WriteJSON(map[string]interface{}{"t": "offer", "sdp": "O2"})
	if m := readT(t, guest); m["sdp"] != "O2" {
		t.Fatal("offer after reconnect:", m)
	}
}

func TestSignalRelayFallback(t *testing.T) {
	app := fiber.New()
	registerSignal(app)
	go app.Listen("127.0.0.1:3201")
	defer app.Shutdown()
	time.Sleep(300 * time.Millisecond)
	d := websocket.Dialer{}
	host, _, _ := d.Dial("ws://127.0.0.1:3201/signal?room=RELAY1&role=host&sid=h1", nil)
	defer host.Close()
	readT(t, host)
	guest, _, _ := d.Dial("ws://127.0.0.1:3201/signal?room=RELAY1&role=guest&sid=g1", nil)
	defer guest.Close()
	readT(t, guest)
	readT(t, host) // peer-joined
	// relay switch + file protocol over WS
	guest.WriteJSON(map[string]interface{}{"t": "relay"})
	if m := readT(t, host); m["t"] != "relay" {
		t.Fatal("relay notice:", m)
	}
	guest.WriteJSON(map[string]interface{}{"t": "meta", "id": "f1", "name": "a.jpg", "size": 70000})
	if m := readT(t, host); m["t"] != "meta" || m["name"] != "a.jpg" {
		t.Fatal("meta relay:", m)
	}
	host.WriteJSON(map[string]interface{}{"t": "ack", "id": "f1"})
	if m := readT(t, guest); m["t"] != "ack" {
		t.Fatal("ack relay:", m)
	}
	chunk := make([]byte, 32768)
	for i := range chunk {
		chunk[i] = byte(i % 251)
	}
	guest.WriteMessage(websocket.BinaryMessage, chunk)
	host.SetReadDeadline(time.Now().Add(5 * time.Second))
	mt, b, err := host.ReadMessage()
	if err != nil || mt != websocket.BinaryMessage || len(b) != 32768 || b[100] != chunk[100] {
		t.Fatal("binary chunk relay:", mt, len(b), err)
	}
	guest.WriteJSON(map[string]interface{}{"t": "done", "id": "f1"})
	if m := readT(t, host); m["t"] != "done" {
		t.Fatal("done relay:", m)
	}
}
