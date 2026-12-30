package main

// SMJ LIVE MCX — Angel One SmartAPI WebSocket se MCX GOLD / SILVER live tick.
//
// Env vars (Render dashboard me lagane hain, code me kabhi nahi):
//   ANGEL_API_KEY, ANGEL_CLIENT_CODE, ANGEL_PIN, ANGEL_TOTP_SECRET
//
// Sirf Go stdlib use hua hai — repo me koi nayi dependency nahi chahiye.
// main.go me jodna:
//   StartMCXLive()                                            // main() ke andar, server start se pehle
//   app.Get("/mcx-live", adaptor.HTTPHandlerFunc(MCXLiveHandler))
//   app.Get("/mcx", adaptor.HTTPHandlerFunc(MCXPageHandler))
// (adaptor = github.com/gofiber/fiber/v2/middleware/adaptor, Fiber ke saath hi aata hai)

import (
	"bufio"
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base32"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

// ---------- state ----------

type mcxTick struct {
	Symbol       string    `json:"symbol"`   // GOLD / SILVER
	Contract     string    `json:"contract"` // e.g. GOLD05FEB26FUT
	Token        string    `json:"token"`    // Angel One instrument token
	LTP          float64   `json:"ltp"`      // ₹ (GOLD per 10g, SILVER per 1kg — MCX quote unit)
	Open         float64   `json:"open"`
	High         float64   `json:"high"`
	Low          float64   `json:"low"`
	Close        float64   `json:"close"` // pichla band bhav
	Change       float64   `json:"change"`
	ChangePct    float64   `json:"change_pct"`
	ExchangeTime time.Time `json:"exchange_time"`
	UpdatedAt    time.Time `json:"updated_at"`
}

var (
	mcxMu         sync.RWMutex
	mcxTicks      = map[string]*mcxTick{} // "GOLD", "SILVER"
	mcxConfigured bool
	mcxConnected  bool
	mcxStatus     = "shuru nahi hua"
)

func mcxSetStatus(connected bool, msg string) {
	mcxMu.Lock()
	mcxConnected = connected
	mcxStatus = msg
	mcxMu.Unlock()
	log.Printf("[mcx] %s", msg)
}

// ---------- entry point ----------

// StartMCXLive background goroutine me login + WebSocket chalata hai.
// Env vars na hon to kuch nahi karta, endpoint saaf bata deta hai.
func StartMCXLive() {
	apiKey := os.Getenv("ANGEL_API_KEY")
	clientCode := os.Getenv("ANGEL_CLIENT_CODE")
	pin := os.Getenv("ANGEL_PIN")
	totpSecret := os.Getenv("ANGEL_TOTP_SECRET")
	if apiKey == "" || clientCode == "" || pin == "" || totpSecret == "" {
		mcxMu.Lock()
		mcxConfigured = false
		mcxStatus = "keys nahi lagi — Render me ANGEL_API_KEY, ANGEL_CLIENT_CODE, ANGEL_PIN, ANGEL_TOTP_SECRET env vars lagao"
		mcxMu.Unlock()
		log.Printf("[mcx] %s", mcxStatus)
		return
	}
	mcxMu.Lock()
	mcxConfigured = true
	mcxMu.Unlock()
	go mcxRunLoop(apiKey, clientCode, pin, totpSecret)
}

func mcxRunLoop(apiKey, clientCode, pin, totpSecret string) {
	backoff := 5 * time.Second
	for {
		err := mcxSession(apiKey, clientCode, pin, totpSecret)
		mcxSetStatus(false, fmt.Sprintf("connection band: %v — %s me dobara try", err, backoff))
		time.Sleep(backoff)
		if backoff < 60*time.Second {
			backoff *= 2
		}
	}
}

// Ek session: scrip lookup -> login -> websocket -> ticks. Token aadhi raat ko
// expire hota hai, isliye har reconnect par fresh login hota hai.
func mcxSession(apiKey, clientCode, pin, totpSecret string) error {
	contracts, err := mcxLookupContracts()
	if err != nil {
		return fmt.Errorf("scrip master: %w", err)
	}
	jwt, feedToken, err := mcxLogin(apiKey, clientCode, pin, totpSecret)
	if err != nil {
		return fmt.Errorf("login: %w", err)
	}
	ws, err := mcxDialWS(jwt, apiKey, clientCode, feedToken)
	if err != nil {
		return fmt.Errorf("websocket: %w", err)
	}
	defer ws.Close()

	tokens := make([]string, 0, len(contracts))
	byToken := map[string]mcxContract{}
	for _, c := range contracts {
		tokens = append(tokens, c.Token)
		byToken[c.Token] = c
	}
	sub, _ := json.Marshal(map[string]any{
		"correlationID": "smj-mcx",
		"action":        1, // subscribe
		"params": map[string]any{
			"mode": 2, // quote: LTP + OHLC + close
			"tokenList": []map[string]any{
				{"exchangeType": 5, "tokens": tokens}, // 5 = MCX
			},
		},
	})
	if err := ws.writeText(sub); err != nil {
		return err
	}
	mcxSetStatus(true, fmt.Sprintf("live hai — %s, %s", contracts[0].Symbol, contracts[1].Symbol))

	// Heartbeat: SmartAPI har 10s me "ping" text maangta hai.
	done := make(chan struct{})
	defer close(done)
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				if err := ws.writeText([]byte("ping")); err != nil {
					ws.Close() // read loop ko jagao, reconnect hoga
					return
				}
			}
		}
	}()

	for {
		op, payload, err := ws.readFrame()
		if err != nil {
			return err
		}
		if op != 0x2 { // sirf binary tick; "pong" text ignore
			continue
		}
		if tick, ok := mcxParseTick(payload, byToken); ok {
			mcxMu.Lock()
			mcxTicks[tick.Symbol] = tick
			mcxMu.Unlock()
		}
	}
}

// ---------- TOTP (RFC 6238, SHA1, 30s, 6 digit) ----------

func mcxTOTP(secret string) (string, error) {
	s := strings.ToUpper(strings.ReplaceAll(secret, " ", ""))
	if pad := len(s) % 8; pad != 0 {
		s += strings.Repeat("=", 8-pad)
	}
	key, err := base32.StdEncoding.DecodeString(s)
	if err != nil {
		return "", fmt.Errorf("TOTP secret base32 nahi hai: %w", err)
	}
	var counter [8]byte
	binary.BigEndian.PutUint64(counter[:], uint64(time.Now().Unix()/30))
	mac := hmac.New(sha1.New, key)
	mac.Write(counter[:])
	sum := mac.Sum(nil)
	offset := sum[len(sum)-1] & 0x0f
	code := (uint32(sum[offset])&0x7f)<<24 | uint32(sum[offset+1])<<16 |
		uint32(sum[offset+2])<<8 | uint32(sum[offset+3])
	return fmt.Sprintf("%06d", code%1000000), nil
}

// ---------- SmartAPI login (generateSession) ----------

func mcxLogin(apiKey, clientCode, pin, totpSecret string) (jwt, feedToken string, err error) {
	code, err := mcxTOTP(totpSecret)
	if err != nil {
		return "", "", err
	}
	body, _ := json.Marshal(map[string]string{
		"clientcode": clientCode,
		"password":   pin, // SmartAPI me password field me MPIN jata hai
		"totp":       code,
	})
	req, err := http.NewRequest(http.MethodPost,
		"https://apiconnect.angelone.in/rest/auth/angelbroking/user/v1/loginByPassword",
		bytes.NewReader(body))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-UserType", "USER")
	req.Header.Set("X-SourceID", "WEB")
	req.Header.Set("X-ClientLocalIP", "127.0.0.1")
	req.Header.Set("X-ClientPublicIP", "127.0.0.1")
	req.Header.Set("X-MACAddress", "00:00:00:00:00:00")
	req.Header.Set("X-PrivateKey", apiKey)

	resp, err := (&http.Client{Timeout: 20 * time.Second}).Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	var out struct {
		Status  bool   `json:"status"`
		Message string `json:"message"`
		Data    struct {
			JWTToken  string `json:"jwtToken"`
			FeedToken string `json:"feedToken"`
		} `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return "", "", fmt.Errorf("login jawab samajh nahi aaya (HTTP %d)", resp.StatusCode)
	}
	if !out.Status || out.Data.JWTToken == "" || out.Data.FeedToken == "" {
		return "", "", fmt.Errorf("login fail: %s", out.Message)
	}
	return out.Data.JWTToken, out.Data.FeedToken, nil
}

// ---------- Scrip master se current GOLD/SILVER contract ----------

type mcxContract struct {
	Symbol string // GOLD / SILVER
	Token  string
	Expiry time.Time
}

func mcxLookupContracts() ([]mcxContract, error) {
	// Scrip master file bahut badi hoti hai — stream karke padho, poori
	// memory me mat rakho, aur timeout zyada rakho.
	resp, err := (&http.Client{Timeout: 240 * time.Second}).Get(
		"https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("scrip master HTTP %d", resp.StatusCode)
	}
	type scripRow struct {
		Token          string `json:"token"`
		Symbol         string `json:"symbol"`
		Name           string `json:"name"`
		Expiry         string `json:"expiry"`
		InstrumentType string `json:"instrumenttype"`
		ExchSeg        string `json:"exch_seg"`
	}
	dec := json.NewDecoder(resp.Body)
	if _, err := dec.Token(); err != nil { // '['
		return nil, err
	}

	ist := time.FixedZone("IST", 5*3600+1800)
	today := time.Now().In(ist).Truncate(24 * time.Hour)
	best := map[string]mcxContract{}
	for dec.More() {
		var r scripRow
		if err := dec.Decode(&r); err != nil {
			return nil, err
		}
		if r.ExchSeg != "MCX" || r.InstrumentType != "FUTCOM" {
			continue
		}
		if r.Name != "GOLD" && r.Name != "SILVER" { // GOLDM/SILVERM nahi, bada contract
			continue
		}
		expiry, err := mcxParseExpiry(r.Expiry)
		if err != nil || expiry.Before(today) {
			continue
		}
		c := mcxContract{Symbol: r.Symbol, Token: r.Token, Expiry: expiry}
		if cur, ok := best[r.Name]; !ok || expiry.Before(cur.Expiry) {
			best[r.Name] = c
		}
	}
	out := make([]mcxContract, 0, 2)
	for _, name := range []string{"GOLD", "SILVER"} {
		c, ok := best[name]
		if !ok {
			return nil, fmt.Errorf("%s ka current contract scrip master me nahi mila", name)
		}
		// Symbol field me contract naam rakho, map key ke liye naam alag se:
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Symbol < out[j].Symbol })
	return out, nil
}

// Scrip master expiry format: "05FEB2026"
func mcxParseExpiry(s string) (time.Time, error) {
	if len(s) != 9 {
		return time.Time{}, fmt.Errorf("expiry format: %q", s)
	}
	norm := s[:2] + strings.ToUpper(s[2:3]) + strings.ToLower(s[3:5]) + s[5:]
	return time.ParseInLocation("02Jan2006", norm, time.FixedZone("IST", 5*3600+1800))
}

// ---------- tick parse (SmartAPI binary, little-endian, paise me) ----------
//
// Quote mode (2) packet layout (official SDK jaisa):
//   0      subscription mode (1 byte)
//   1      exchange type (1 byte)
//   2-26   token (25 byte, null-padded string)
//   27-34  sequence number (int64)
//   35-42  exchange timestamp ms (int64)
//   43-50  LTP (int64, paise)
//   51-58  last traded qty, 59-66 avg price, 67-74 volume,
//   75-82  total buy qty, 83-90 total sell qty
//   91-98  open, 99-106 high, 107-114 low, 115-122 close (sab int64 paise)

func mcxParseTick(p []byte, byToken map[string]mcxContract) (*mcxTick, bool) {
	if len(p) < 51 {
		return nil, false
	}
	token := strings.TrimRight(string(p[2:27]), "\x00 ")
	contract, ok := byToken[token]
	if !ok {
		return nil, false
	}
	i64 := func(off int) float64 {
		return float64(int64(binary.LittleEndian.Uint64(p[off:off+8]))) / 100
	}
	name := "GOLD"
	if strings.HasPrefix(contract.Symbol, "SILVER") {
		name = "SILVER"
	}
	t := &mcxTick{
		Symbol:    name,
		Contract:  contract.Symbol,
		Token:     token,
		LTP:       i64(43),
		UpdatedAt: time.Now(),
	}
	if ts := int64(binary.LittleEndian.Uint64(p[35:43])); ts > 0 {
		t.ExchangeTime = time.UnixMilli(ts)
	}
	if len(p) >= 123 {
		t.Open, t.High, t.Low, t.Close = i64(91), i64(99), i64(107), i64(115)
		if t.Close > 0 {
			t.Change = t.LTP - t.Close
			t.ChangePct = t.Change / t.Close * 100
		}
	}
	return t, true
}

// ---------- minimal WebSocket client (stdlib only) ----------

type mcxWS struct {
	conn net.Conn
	br   *bufio.Reader
	mu   sync.Mutex // write lock (heartbeat + main)
}

func mcxDialWS(jwt, apiKey, clientCode, feedToken string) (*mcxWS, error) {
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 20 * time.Second},
		"tcp", "smartapisocket.angelone.in:443",
		&tls.Config{ServerName: "smartapisocket.angelone.in"})
	if err != nil {
		return nil, err
	}
	keyBytes := make([]byte, 16)
	if _, err := rand.Read(keyBytes); err != nil {
		conn.Close()
		return nil, err
	}
	// Authorization me raw JWT jata hai, "Bearer " prefix SmartAPI reject karta hai.
	handshake := "GET /smart-stream HTTP/1.1\r\n" +
		"Host: smartapisocket.angelone.in\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + base64.StdEncoding.EncodeToString(keyBytes) + "\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		"Authorization: " + jwt + "\r\n" +
		"x-api-key: " + apiKey + "\r\n" +
		"x-client-code: " + clientCode + "\r\n" +
		"x-feed-token: " + feedToken + "\r\n\r\n"
	conn.SetDeadline(time.Now().Add(20 * time.Second))
	if _, err := io.WriteString(conn, handshake); err != nil {
		conn.Close()
		return nil, err
	}
	br := bufio.NewReader(conn)
	status, err := br.ReadString('\n')
	if err != nil {
		conn.Close()
		return nil, err
	}
	if !strings.Contains(status, "101") {
		conn.Close()
		return nil, fmt.Errorf("handshake jawab: %s", strings.TrimSpace(status))
	}
	for { // headers khatm karo
		line, err := br.ReadString('\n')
		if err != nil {
			conn.Close()
			return nil, err
		}
		if line == "\r\n" {
			break
		}
	}
	conn.SetDeadline(time.Time{})
	return &mcxWS{conn: conn, br: br}, nil
}

func (w *mcxWS) Close() { w.conn.Close() }

func (w *mcxWS) writeText(payload []byte) error {
	return w.writeFrame(0x1, payload)
}

func (w *mcxWS) writeFrame(op byte, payload []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	var hdr []byte
	hdr = append(hdr, 0x80|op)
	switch n := len(payload); {
	case n < 126:
		hdr = append(hdr, 0x80|byte(n))
	case n <= 0xffff:
		hdr = append(hdr, 0x80|126, byte(n>>8), byte(n))
	default:
		hdr = append(hdr, 0x80|127)
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(n))
		hdr = append(hdr, b[:]...)
	}
	hdr = append(hdr, mask[:]...)
	masked := make([]byte, len(payload))
	for i, c := range payload {
		masked[i] = c ^ mask[i%4]
	}
	w.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if _, err := w.conn.Write(hdr); err != nil {
		return err
	}
	_, err := w.conn.Write(masked)
	return err
}

// readFrame ek poora message deta hai (fragmentation jod kar).
// Ping ka pong khud bhej deta hai.
func (w *mcxWS) readFrame() (op byte, payload []byte, err error) {
	var msgOp byte
	var msg []byte
	for {
		b0, err := w.br.ReadByte()
		if err != nil {
			return 0, nil, err
		}
		b1, err := w.br.ReadByte()
		if err != nil {
			return 0, nil, err
		}
		fin := b0&0x80 != 0
		frameOp := b0 & 0x0f
		masked := b1&0x80 != 0
		length := uint64(b1 & 0x7f)
		switch length {
		case 126:
			var b [2]byte
			if _, err := io.ReadFull(w.br, b[:]); err != nil {
				return 0, nil, err
			}
			length = uint64(binary.BigEndian.Uint16(b[:]))
		case 127:
			var b [8]byte
			if _, err := io.ReadFull(w.br, b[:]); err != nil {
				return 0, nil, err
			}
			length = binary.BigEndian.Uint64(b[:])
		}
		if length > 1<<20 {
			return 0, nil, fmt.Errorf("frame bahut bada: %d", length)
		}
		var mask [4]byte
		if masked {
			if _, err := io.ReadFull(w.br, mask[:]); err != nil {
				return 0, nil, err
			}
		}
		data := make([]byte, length)
		if _, err := io.ReadFull(w.br, data); err != nil {
			return 0, nil, err
		}
		if masked {
			for i := range data {
				data[i] ^= mask[i%4]
			}
		}
		switch frameOp {
		case 0x9: // ping -> pong
			_ = w.writeFrame(0xA, data)
			continue
		case 0x8: // close
			return 0, nil, fmt.Errorf("server ne connection band kiya")
		case 0x0: // continuation
			msg = append(msg, data...)
		default:
			msgOp = frameOp
			msg = append(msg[:0], data...)
		}
		if fin {
			return msgOp, msg, nil
		}
	}
}

// ---------- HTTP handlers ----------

// MCXLiveHandler: GET /mcx-live — JSON me gold/silver live tick.
func MCXLiveHandler(w http.ResponseWriter, r *http.Request) {
	mcxMu.RLock()
	resp := map[string]any{
		"configured":  mcxConfigured,
		"connected":   mcxConnected,
		"status":      mcxStatus,
		"server_time": time.Now().Format(time.RFC3339),
		"gold":        mcxTicks["GOLD"],
		"silver":      mcxTicks["SILVER"],
	}
	mcxMu.RUnlock()
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(resp)
}

// MCXPageHandler: GET /mcx — bada bhav, hara/laal flash, Hindi.
func MCXPageHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	io.WriteString(w, mcxPageHTML)
}

const mcxPageHTML = `<!DOCTYPE html>
<html lang="hi">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>श्री मोहन ज्वैलर्स — MCX लाइव भाव</title>
<link href="https://fonts.googleapis.com/css2?family=Noto+Sans+Devanagari:wght@400;600;800&display=swap" rel="stylesheet">
<style>
*{margin:0;padding:0;box-sizing:border-box}
body{font-family:'Noto Sans Devanagari',sans-serif;color:#fff;min-height:100vh;
background:radial-gradient(ellipse at 50% 0%,#5a1220 0%,#3d0d16 55%,#260810 100%);
display:flex;flex-direction:column;align-items:center;padding:24px 16px}
h1{color:#f5c542;font-size:26px;text-align:center}
.sub{color:#e8d9b0;font-size:15px;margin:4px 0 18px;text-align:center}
.card{width:100%;max-width:480px;background:rgba(255,255,255,.06);border:1px solid rgba(245,197,66,.35);
border-radius:16px;padding:18px;margin-bottom:14px;transition:background .35s}
.card.up{background:rgba(22,163,74,.35)}
.card.down{background:rgba(220,38,38,.35)}
.label{font-size:17px;color:#f5c542;font-weight:600}
.price{font-size:44px;font-weight:800;line-height:1.15}
.meta{font-size:14px;color:#e8d9b0}
#status{font-size:14px;color:#e8d9b0;text-align:center;margin-top:6px}
</style>
</head>
<body>
<h1>श्री मोहन ज्वैलर्स</h1>
<div class="sub">MCX लाइव भाव — हर सेकंड ताज़ा</div>
<div class="card" id="goldCard">
  <div class="label">🥇 सोना MCX · 10 ग्राम</div>
  <div class="price" id="goldPrice">—</div>
  <div class="meta" id="goldMeta"></div>
</div>
<div class="card" id="silverCard">
  <div class="label">🥈 चाँदी MCX · 1 किलो</div>
  <div class="price" id="silverPrice">—</div>
  <div class="meta" id="silverMeta"></div>
</div>
<div id="status">भाव आ रहा है…</div>
<script>
const prev = {};
function fmt(n){ return "₹" + Math.round(n).toLocaleString("en-IN"); }
function show(key, tick){
  if(!tick) return;
  const card = document.getElementById(key + "Card");
  document.getElementById(key + "Price").textContent = fmt(tick.ltp);
  const sign = tick.change >= 0 ? "+" : "";
  document.getElementById(key + "Meta").textContent =
    tick.contract + " · बदलाव " + sign + fmt(tick.change).slice(0) +
    " (" + sign + tick.change_pct.toFixed(2) + "%) · ऊँचा " + fmt(tick.high) +
    " · नीचा " + fmt(tick.low);
  if(prev[key] !== undefined && tick.ltp !== prev[key]){
    card.classList.remove("up","down");
    void card.offsetWidth;
    card.classList.add(tick.ltp > prev[key] ? "up" : "down");
    setTimeout(() => card.classList.remove("up","down"), 600);
  }
  prev[key] = tick.ltp;
}
async function load(){
  try{
    const r = await fetch("/mcx-live?t=" + Date.now(), {cache:"no-store"});
    const d = await r.json();
    show("gold", d.gold);
    show("silver", d.silver);
    const t = new Date().toLocaleTimeString("hi-IN");
    document.getElementById("status").textContent =
      (d.connected ? "🟢 लाइव" : "🔴 " + d.status) + " · " + t;
  }catch(e){
    document.getElementById("status").textContent = "🔴 भाव नहीं आ रहा, फिर कोशिश हो रही है…";
  }
}
load();
setInterval(load, 1000);
</script>
</body>
</html>`
