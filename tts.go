package main

// Natural Hindi voice for Lizard app: GET /tts?text=...
// Layer 1: Microsoft Edge Read Aloud neural voice hi-IN-SwaraNeural
//          (free service behind Edge browser; unofficial endpoint —
//           may 403 from datacenter IPs, hence layer 2).
// Layer 2: Google Translate TTS Hindi (unofficial, free).
// App falls back to on-device TTS if this endpoint fails entirely.
// Text is only forwarded to the voice service; nothing is stored
// except a small in-memory cache keyed by hash.

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/fasthttp/websocket"
	"github.com/gofiber/fiber/v2"
)

const edgeToken = "6A5AA1D4EAFF4E9FB37E23D68491D6F4"

var (
	ttsCacheMu sync.Mutex
	ttsCache   = map[string][]byte{}
	ttsSem     = make(chan struct{}, 4)
)

func edgeGEC() string {
	ticks := time.Now().Unix() + 11644473600
	ticks -= ticks % 300
	ticks *= 10000000
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d%s", ticks, edgeToken)))
	return strings.ToUpper(hex.EncodeToString(sum[:]))
}

func xmlEscape(s string) string {
	r := strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", "'", "&apos;", `"`, "&quot;")
	return r.Replace(s)
}

func edgeTTS(text string) ([]byte, error) {
	u := "wss://speech.platform.bing.com/consumer/speech/synthesize/readaloud/edge/v1" +
		"?TrustedClientToken=" + edgeToken +
		"&Sec-MS-GEC=" + edgeGEC() +
		"&Sec-MS-GEC-Version=1-143.0.3650.75" +
		"&ConnectionId=" + strings.ReplaceAll(fmt.Sprintf("%x", sha256.Sum256([]byte(text+fmt.Sprint(time.Now().UnixNano())))), " ", "")[:32]
	hdr := http.Header{}
	hdr.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36 Edg/143.0.0.0")
	hdr.Set("Origin", "chrome-extension://jdiccldimpdaibmpdkjnbmckianbfold")
	d := websocket.Dialer{HandshakeTimeout: 6 * time.Second}
	conn, _, err := d.Dial(u, hdr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	ts := time.Now().UTC().Format("Mon Jan 02 2006 15:04:05 GMT+0000 (Coordinated Universal Time)")
	cfg := "X-Timestamp:" + ts + "\r\nContent-Type:application/json; charset=utf-8\r\nPath:speech.config\r\n\r\n" +
		`{"context":{"synthesis":{"audio":{"metadataoptions":{"sentenceBoundaryEnabled":"false","wordBoundaryEnabled":"true"},"outputFormat":"audio-24khz-48kbitrate-mono-mp3"}}}}`
	if err := conn.WriteMessage(websocket.TextMessage, []byte(cfg)); err != nil {
		return nil, err
	}
	// pitch +10% / rate -5%  ==  device pitch 1.1, rate 0.95
	ssml := "<speak version='1.0' xmlns='http://www.w3.org/2001/10/synthesis' xml:lang='hi-IN'>" +
		"<voice name='hi-IN-SwaraNeural'><prosody pitch='+10%' rate='-5%'>" +
		xmlEscape(text) + "</prosody></voice></speak>"
	reqID := fmt.Sprintf("%x", sha256.Sum256([]byte(text)))[:32]
	msg := "X-RequestId:" + reqID + "\r\nContent-Type:application/ssml+xml\r\nX-Timestamp:" + ts + "Z\r\nPath:ssml\r\n\r\n" + ssml
	if err := conn.WriteMessage(websocket.TextMessage, []byte(msg)); err != nil {
		return nil, err
	}
	var audio []byte
	for {
		mt, data, err := conn.ReadMessage()
		if err != nil {
			if len(audio) > 0 {
				return audio, nil
			}
			return nil, err
		}
		if mt == websocket.BinaryMessage {
			if len(data) > 2 {
				hlen := int(data[0])<<8 | int(data[1])
				if 2+hlen < len(data) {
					audio = append(audio, data[2+hlen:]...)
				}
			}
		} else if strings.Contains(string(data), "Path:turn.end") {
			break
		}
	}
	if len(audio) == 0 {
		return nil, fmt.Errorf("edge tts: empty audio")
	}
	return audio, nil
}

func splitChunks(text string, max int) []string {
	var out []string
	cur := ""
	flush := func() {
		if strings.TrimSpace(cur) != "" {
			out = append(out, strings.TrimSpace(cur))
		}
		cur = ""
	}
	for _, part := range strings.FieldsFunc(text, func(r rune) bool { return r == '।' || r == '.' || r == '!' || r == '?' || r == '\n' }) {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		for utf8.RuneCountInString(part) > max {
			r := []rune(part)
			cut := max
			for cut > 0 && r[cut] != ' ' {
				cut--
			}
			if cut == 0 {
				cut = max
			}
			flush()
			out = append(out, strings.TrimSpace(string(r[:cut])))
			part = strings.TrimSpace(string(r[cut:]))
		}
		if utf8.RuneCountInString(cur)+utf8.RuneCountInString(part)+2 > max {
			flush()
		}
		if cur != "" {
			cur += "। "
		}
		cur += part
	}
	flush()
	return out
}

func googleTTS(text string) ([]byte, error) {
	chunks := splitChunks(text, 180)
	if len(chunks) == 0 {
		return nil, fmt.Errorf("empty text")
	}
	client := &http.Client{Timeout: 10 * time.Second}
	var audio []byte
	for i, ch := range chunks {
		u := "https://translate.google.com/translate_tts?ie=UTF-8&client=tw-ob&tl=hi" +
			fmt.Sprintf("&total=%d&idx=%d&textlen=%d&q=%s", len(chunks), i, utf8.RuneCountInString(ch), url.QueryEscape(ch))
		req, _ := http.NewRequest("GET", u, nil)
		req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36")
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 || len(body) < 500 {
			return nil, fmt.Errorf("google tts status %d", resp.StatusCode)
		}
		audio = append(audio, body...)
	}
	return audio, nil
}

func ttsHandler(c *fiber.Ctx) error {
	text := strings.TrimSpace(c.Query("text"))
	if text == "" {
		return c.Status(400).JSON(fiber.Map{"ok": false, "error": "text chahiye", "voice": "hi-IN-SwaraNeural"})
	}
	if utf8.RuneCountInString(text) > 600 {
		text = string([]rune(text)[:600])
	}
	keySum := sha256.Sum256([]byte(text))
	key := hex.EncodeToString(keySum[:])
	ttsCacheMu.Lock()
	cached := ttsCache[key]
	ttsCacheMu.Unlock()
	c.Set("Content-Type", "audio/mpeg")
	c.Set("Cache-Control", "private, max-age=86400")
	if cached != nil {
		c.Set("X-Voice-Source", "cache")
		return c.Send(cached)
	}
	select {
	case ttsSem <- struct{}{}:
		defer func() { <-ttsSem }()
	default:
		return c.Status(429).JSON(fiber.Map{"ok": false, "error": "busy"})
	}
	audio, err := edgeTTS(text)
	source := "edge-swara"
	if err != nil {
		fmt.Println("[tts] edge failed:", err)
		audio, err = googleTTS(text)
		source = "google"
		if err != nil {
			fmt.Println("[tts] google failed:", err)
			return c.Status(502).JSON(fiber.Map{"ok": false, "error": "voice service fail"})
		}
	}
	ttsCacheMu.Lock()
	if len(ttsCache) > 100 {
		ttsCache = map[string][]byte{}
	}
	ttsCache[key] = audio
	ttsCacheMu.Unlock()
	c.Set("X-Voice-Source", source)
	return c.Send(audio)
}
