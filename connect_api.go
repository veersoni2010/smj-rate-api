package main

// SMJ Connect direct-call API (Veer order 2026-12-20: no manual room join —
// mobile number + name register, search by number, direct call, other phone
// rings, accept auto-opens the MiroTalk room on our own Render server).
//
// Routes (handled by front proxy before MiroTalk/rate routing; भाव API
// untouched):
//   POST /connect-api/register {number,name,pin,fcmToken,deviceId}
//        -> {ok, token}   token = device-bound bearer, shown once
//   GET  /connect-api/search?number=XXXXXXXXXX   (Bearer token required)
//        -> {found:true,name:"..."} | {found:false}  exact number only
//   POST /connect-api/call {to}                  (Bearer token required)
//        -> {ok,callId,roomId,roomUrl,pushSent}  + FCM data push to callee
//   POST /connect-api/respond {callId,accept}    (callee Bearer token)
//        -> {ok,status,roomId,roomUrl}
//   GET  /connect-api/call?id=...                (caller/callee token) poll
//   POST /connect-api/cancel {callId}            (caller token)
//   GET  /connect-api/health -> {ok,users,storage,fcm}
//
// v1 identity (no OTP yet — real SMS OTP needs Firebase Blaze, see
// CONNECT_API.md): number+name+PIN. First registration claims the number;
// re-register/update needs the same PIN. Search/call need a valid device
// token, search is rate-limited, no listing/enumeration endpoint exists.
// Known risk: someone can claim a number that is not theirs before the real
// owner registers. OTP verification is the fix when Blaze is approved.
//
// Storage: in-memory by default (Render free has no persistent disk —
// registrations are lost on restart/redeploy; phones re-register silently
// on app open with saved number+PIN, so this is survivable for v1).
// Set CONNECT_DATA_FILE=/path/file.json for JSON file persistence (local /
// any host with a disk). Firestore adapter is the planned durable store
// once the SMJ Connect Firebase project exists (see CONNECT_API.md).
//
// Ringing: FCM HTTP v1 data push when CONNECT_FCM_SA_JSON (service-account
// JSON, Render env only) + CONNECT_FCM_PROJECT are set; otherwise pushSent
// is false and the callee only sees the call if the app is open/polling.
// The push is data-only/high-priority so the app can show a full-screen
// incoming-call UI; payload keys: type=incoming_call, callId, roomId,
// roomUrl, fromNumber, fromName.

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"crypto"
	"encoding/base64"
)

type connectUser struct {
	Number    string `json:"number"`
	Name      string `json:"name"`
	PinHash   string `json:"pinHash"` // salt:hex(sha256(salt+pin))
	TokenHash string `json:"tokenHash"`
	FCMToken  string `json:"fcmToken,omitempty"`
	DeviceID  string `json:"deviceId,omitempty"`
	UpdatedAt int64  `json:"updatedAt"`
}

type connectCall struct {
	ID        string `json:"callId"`
	From      string `json:"from"`
	FromName  string `json:"fromName"`
	To        string `json:"to"`
	RoomID    string `json:"roomId"`
	Status    string `json:"status"` // ringing|accepted|rejected|cancelled|expired
	CreatedAt int64  `json:"createdAt"`
	ExpiresAt int64  `json:"expiresAt"`
	PushSent  bool   `json:"pushSent"`
}

type connectStore struct {
	mu        sync.Mutex
	users     map[string]*connectUser // by number
	byToken   map[string]string       // tokenHash -> number
	calls     map[string]*connectCall
	dataFile  string
	rateHits  map[string][]int64 // key -> unix seconds of hits
	fcm       *fcmSender
	publicURL string
}

var numberRe = regexp.MustCompile(`^[6-9]\d{9}$`)

func normalizeNumber(s string) string {
	s = strings.Map(func(r rune) rune {
		if r >= '0' && r <= '9' {
			return r
		}
		return -1
	}, s)
	if len(s) == 12 && strings.HasPrefix(s, "91") {
		s = s[2:]
	}
	if len(s) == 11 && strings.HasPrefix(s, "0") {
		s = s[1:]
	}
	if numberRe.MatchString(s) {
		return s
	}
	return ""
}

func randHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func hashSecret(salt, secret string) string {
	h := sha256.Sum256([]byte(salt + ":" + secret))
	return salt + ":" + hex.EncodeToString(h[:])
}

func checkSecret(stored, secret string) bool {
	parts := strings.SplitN(stored, ":", 2)
	if len(parts) != 2 {
		return false
	}
	want := hashSecret(parts[0], secret)
	return subtle.ConstantTimeCompare([]byte(want), []byte(stored)) == 1
}

func tokenHash(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

func newConnectStore() *connectStore {
	s := &connectStore{
		users:     map[string]*connectUser{},
		byToken:   map[string]string{},
		calls:     map[string]*connectCall{},
		rateHits:  map[string][]int64{},
		dataFile:  os.Getenv("CONNECT_DATA_FILE"),
		publicURL: strings.TrimRight(os.Getenv("CONNECT_PUBLIC_URL"), "/"),
	}
	if s.publicURL == "" {
		s.publicURL = "https://smj-rate-api.onrender.com"
	}
	s.fcm = newFCMSender()
	s.load()
	return s
}

func (s *connectStore) load() {
	if s.dataFile == "" {
		return
	}
	data, err := os.ReadFile(s.dataFile)
	if err != nil {
		return
	}
	var users map[string]*connectUser
	if json.Unmarshal(data, &users) == nil {
		s.users = users
		for num, u := range users {
			if u.TokenHash != "" {
				s.byToken[u.TokenHash] = num
			}
		}
	}
}

// saveLocked: caller holds s.mu. Best-effort; in-memory remains source.
func (s *connectStore) saveLocked() {
	if s.dataFile == "" {
		return
	}
	data, err := json.Marshal(s.users)
	if err != nil {
		return
	}
	tmp := s.dataFile + ".tmp"
	if os.WriteFile(tmp, data, 0o600) == nil {
		_ = os.Rename(tmp, s.dataFile)
	}
}

func (s *connectStore) rateOK(key string, limit int, windowSec int64) bool {
	now := time.Now().Unix()
	s.mu.Lock()
	defer s.mu.Unlock()
	hits := s.rateHits[key][:0]
	for _, t := range s.rateHits[key] {
		if now-t < windowSec {
			hits = append(hits, t)
		}
	}
	if len(hits) >= limit {
		s.rateHits[key] = hits
		return false
	}
	s.rateHits[key] = append(hits, now)
	return true
}

func (s *connectStore) authUser(r *http.Request) *connectUser {
	tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if tok == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	num, ok := s.byToken[tokenHash(tok)]
	if !ok {
		return nil
	}
	return s.users[num]
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func readJSON(r *http.Request, v any) bool {
	body, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	if err != nil {
		return false
	}
	return json.Unmarshal(body, v) == nil
}

func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		return strings.TrimSpace(strings.Split(xff, ",")[0])
	}
	return r.RemoteAddr
}

func (s *connectStore) roomURL(roomID string) string {
	return s.publicURL + "/join/" + roomID
}

// --- handlers ---

func (s *connectStore) handleRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]any{"ok": false, "error": "POST only"})
		return
	}
	if !s.rateOK("register:"+clientIP(r), 10, 60) {
		writeJSON(w, 429, map[string]any{"ok": false, "error": "Bahut zyada try, thodi der baad"})
		return
	}
	var in struct {
		Number   string `json:"number"`
		Name     string `json:"name"`
		Pin      string `json:"pin"`
		FCMToken string `json:"fcmToken"`
		DeviceID string `json:"deviceId"`
	}
	if !readJSON(r, &in) {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "Galat data"})
		return
	}
	num := normalizeNumber(in.Number)
	name := strings.TrimSpace(in.Name)
	if num == "" || name == "" || len(name) > 60 {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "Sahi mobile number aur naam daalo"})
		return
	}
	if len(in.Pin) < 4 || len(in.Pin) > 8 {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "PIN 4-8 ank ka rakho"})
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	existing := s.users[num]
	if existing != nil && !checkSecret(existing.PinHash, in.Pin) {
		// Number already claimed with a different PIN.
		writeJSON(w, 409, map[string]any{"ok": false, "error": "Ye number pehle se registered hai, sahi PIN daalo"})
		return
	}
	token := randHex(32)
	u := &connectUser{
		Number: num, Name: name,
		PinHash:   hashSecret(randHex(8), in.Pin),
		TokenHash: tokenHash(token),
		FCMToken:  strings.TrimSpace(in.FCMToken),
		DeviceID:  strings.TrimSpace(in.DeviceID),
		UpdatedAt: time.Now().Unix(),
	}
	if existing != nil {
		delete(s.byToken, existing.TokenHash)
		if u.FCMToken == "" {
			u.FCMToken = existing.FCMToken
		}
	}
	s.users[num] = u
	s.byToken[u.TokenHash] = num
	s.saveLocked()
	writeJSON(w, 200, map[string]any{"ok": true, "token": token, "number": num, "name": name})
}

func (s *connectStore) handleSearch(w http.ResponseWriter, r *http.Request) {
	me := s.authUser(r)
	if me == nil {
		writeJSON(w, 401, map[string]any{"ok": false, "error": "Pehle register karo"})
		return
	}
	if !s.rateOK("search:"+me.Number, 20, 60) || !s.rateOK("search-ip:"+clientIP(r), 60, 60) {
		writeJSON(w, 429, map[string]any{"ok": false, "error": "Bahut zyada search, thodi der baad"})
		return
	}
	num := normalizeNumber(r.URL.Query().Get("number"))
	if num == "" {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "Sahi 10 ank ka number daalo"})
		return
	}
	s.mu.Lock()
	u := s.users[num]
	s.mu.Unlock()
	if u == nil {
		writeJSON(w, 200, map[string]any{"ok": true, "found": false})
		return
	}
	// Name only — never return other numbers, tokens or device info.
	writeJSON(w, 200, map[string]any{"ok": true, "found": true, "name": u.Name, "number": num})
}

func (s *connectStore) handleCall(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		s.handleCallStatus(w, r)
		return
	}
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]any{"ok": false, "error": "POST only"})
		return
	}
	me := s.authUser(r)
	if me == nil {
		writeJSON(w, 401, map[string]any{"ok": false, "error": "Pehle register karo"})
		return
	}
	if !s.rateOK("call:"+me.Number, 10, 60) {
		writeJSON(w, 429, map[string]any{"ok": false, "error": "Bahut zyada call try, thodi der baad"})
		return
	}
	var in struct {
		To string `json:"to"`
	}
	if !readJSON(r, &in) {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "Galat data"})
		return
	}
	to := normalizeNumber(in.To)
	if to == "" || to == me.Number {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "Sahi dusra number daalo"})
		return
	}
	s.mu.Lock()
	callee := s.users[to]
	if callee == nil {
		s.mu.Unlock()
		writeJSON(w, 404, map[string]any{"ok": false, "error": "Ye number SMJ Connect par registered nahi hai"})
		return
	}
	now := time.Now().Unix()
	call := &connectCall{
		ID: randHex(12), From: me.Number, FromName: me.Name, To: to,
		RoomID: "smj-" + randHex(6), Status: "ringing",
		CreatedAt: now, ExpiresAt: now + 60,
	}
	s.calls[call.ID] = call
	fcmToken := callee.FCMToken
	s.mu.Unlock()

	pushSent := false
	if s.fcm != nil && fcmToken != "" {
		err := s.fcm.sendData(fcmToken, map[string]string{
			"type": "incoming_call", "callId": call.ID, "roomId": call.RoomID,
			"roomUrl":    s.roomURL(call.RoomID),
			"fromNumber": me.Number, "fromName": me.Name,
		})
		pushSent = err == nil
		if err != nil {
			fmt.Println("connect-api FCM push failed:", err)
		}
	}
	s.mu.Lock()
	call.PushSent = pushSent
	s.mu.Unlock()
	writeJSON(w, 200, map[string]any{
		"ok": true, "callId": call.ID, "roomId": call.RoomID,
		"roomUrl": s.roomURL(call.RoomID), "status": "ringing",
		"pushSent": pushSent, "toName": callee.Name,
	})
}

func (s *connectStore) getCall(id string) *connectCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.calls[id]
	if c != nil && c.Status == "ringing" && time.Now().Unix() > c.ExpiresAt {
		c.Status = "expired"
	}
	return c
}

func (s *connectStore) handleCallStatus(w http.ResponseWriter, r *http.Request) {
	me := s.authUser(r)
	if me == nil {
		writeJSON(w, 401, map[string]any{"ok": false, "error": "Pehle register karo"})
		return
	}
	c := s.getCall(r.URL.Query().Get("id"))
	if c == nil || (c.From != me.Number && c.To != me.Number) {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "Call nahi mili"})
		return
	}
	writeJSON(w, 200, map[string]any{
		"ok": true, "callId": c.ID, "status": c.Status,
		"roomId": c.RoomID, "roomUrl": s.roomURL(c.RoomID),
		"fromNumber": c.From, "fromName": c.FromName, "to": c.To,
	})
}

func (s *connectStore) handleRespond(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]any{"ok": false, "error": "POST only"})
		return
	}
	me := s.authUser(r)
	if me == nil {
		writeJSON(w, 401, map[string]any{"ok": false, "error": "Pehle register karo"})
		return
	}
	var in struct {
		CallID string `json:"callId"`
		Accept bool   `json:"accept"`
	}
	if !readJSON(r, &in) {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "Galat data"})
		return
	}
	c := s.getCall(in.CallID)
	if c == nil || c.To != me.Number {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "Call nahi mili"})
		return
	}
	s.mu.Lock()
	if c.Status == "ringing" {
		if in.Accept {
			c.Status = "accepted"
		} else {
			c.Status = "rejected"
		}
	}
	status := c.Status
	s.mu.Unlock()
	writeJSON(w, 200, map[string]any{
		"ok": true, "status": status,
		"roomId": c.RoomID, "roomUrl": s.roomURL(c.RoomID),
	})
}

func (s *connectStore) handleCancel(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]any{"ok": false, "error": "POST only"})
		return
	}
	me := s.authUser(r)
	if me == nil {
		writeJSON(w, 401, map[string]any{"ok": false, "error": "Pehle register karo"})
		return
	}
	var in struct {
		CallID string `json:"callId"`
	}
	if !readJSON(r, &in) {
		writeJSON(w, 400, map[string]any{"ok": false, "error": "Galat data"})
		return
	}
	c := s.getCall(in.CallID)
	if c == nil || c.From != me.Number {
		writeJSON(w, 404, map[string]any{"ok": false, "error": "Call nahi mili"})
		return
	}
	s.mu.Lock()
	if c.Status == "ringing" {
		c.Status = "cancelled"
	}
	status := c.Status
	s.mu.Unlock()
	writeJSON(w, 200, map[string]any{"ok": true, "status": status})
}

func (s *connectStore) handleHealth(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	n := len(s.users)
	s.mu.Unlock()
	storage := "memory"
	if s.dataFile != "" {
		storage = "file"
	}
	writeJSON(w, 200, map[string]any{
		"ok": true, "users": n, "storage": storage, "fcm": s.fcm != nil,
	})
}

// connectAPIHandler returns the /connect-api/* handler for the front proxy.
func connectAPIHandler() http.Handler {
	s := newConnectStore()
	mux := http.NewServeMux()
	mux.HandleFunc("/connect-api/register", s.handleRegister)
	mux.HandleFunc("/connect-api/search", s.handleSearch)
	mux.HandleFunc("/connect-api/call", s.handleCall)
	mux.HandleFunc("/connect-api/respond", s.handleRespond)
	mux.HandleFunc("/connect-api/cancel", s.handleCancel)
	mux.HandleFunc("/connect-api/health", s.handleHealth)
	return mux
}

// --- FCM HTTP v1 sender (stdlib only, service-account JWT -> OAuth) ---

type fcmSender struct {
	project string
	email   string
	key     *rsa.PrivateKey
	mu      sync.Mutex
	token   string
	exp     time.Time
	client  *http.Client
}

func newFCMSender() *fcmSender {
	raw := os.Getenv("CONNECT_FCM_SA_JSON")
	if raw == "" {
		if f := os.Getenv("CONNECT_FCM_SA_FILE"); f != "" {
			if b, err := os.ReadFile(f); err == nil {
				raw = string(b)
			}
		}
	}
	project := os.Getenv("CONNECT_FCM_PROJECT")
	if raw == "" {
		return nil
	}
	var sa struct {
		ProjectID   string `json:"project_id"`
		ClientEmail string `json:"client_email"`
		PrivateKey  string `json:"private_key"`
	}
	if json.Unmarshal([]byte(raw), &sa) != nil || sa.ClientEmail == "" {
		fmt.Println("connect-api: CONNECT_FCM_SA_JSON galat hai, FCM band")
		return nil
	}
	if project == "" {
		project = sa.ProjectID
	}
	block, _ := pem.Decode([]byte(sa.PrivateKey))
	if block == nil {
		fmt.Println("connect-api: FCM private key parse nahi hui, FCM band")
		return nil
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		fmt.Println("connect-api: FCM private key parse nahi hui, FCM band")
		return nil
	}
	key, ok := parsed.(*rsa.PrivateKey)
	if !ok || project == "" {
		return nil
	}
	return &fcmSender{project: project, email: sa.ClientEmail, key: key,
		client: &http.Client{Timeout: 10 * time.Second}}
}

func b64url(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func (f *fcmSender) accessToken() (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.token != "" && time.Until(f.exp) > time.Minute {
		return f.token, nil
	}
	now := time.Now().Unix()
	header := b64url([]byte(`{"alg":"RS256","typ":"JWT"}`))
	claims, _ := json.Marshal(map[string]any{
		"iss": f.email, "sub": f.email,
		"aud":   "https://oauth2.googleapis.com/token",
		"scope": "https://www.googleapis.com/auth/firebase.messaging",
		"iat":   now, "exp": now + 3600,
	})
	unsigned := header + "." + b64url(claims)
	h := sha256.Sum256([]byte(unsigned))
	sig, err := rsa.SignPKCS1v15(rand.Reader, f.key, crypto.SHA256, h[:])
	if err != nil {
		return "", err
	}
	jwt := unsigned + "." + b64url(sig)
	form := url.Values{
		"grant_type": {"urn:ietf:params:oauth:grant-type:jwt-bearer"},
		"assertion":  {jwt},
	}
	resp, err := f.client.PostForm("https://oauth2.googleapis.com/token", form)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var out struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&out) != nil || out.AccessToken == "" {
		return "", fmt.Errorf("oauth token nahi mila (status %d)", resp.StatusCode)
	}
	f.token = out.AccessToken
	f.exp = time.Now().Add(time.Duration(out.ExpiresIn) * time.Second)
	return f.token, nil
}

func (f *fcmSender) sendData(deviceToken string, data map[string]string) error {
	tok, err := f.accessToken()
	if err != nil {
		return err
	}
	payload, _ := json.Marshal(map[string]any{
		"message": map[string]any{
			"token": deviceToken,
			"data":  data,
			"android": map[string]any{
				"priority": "HIGH",
				"ttl":      "60s",
			},
		},
	})
	req, err := http.NewRequest(http.MethodPost,
		"https://fcm.googleapis.com/v1/projects/"+f.project+"/messages:send",
		strings.NewReader(string(payload)))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	resp, err := f.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("FCM status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}
