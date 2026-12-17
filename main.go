package main

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/cors"
)

// SMJ Gold Rate API — Fiber (Go) port of Netlify prices.js v8.
// Same response shape. Premiums from env (PREMIUM_GOLD etc.), defaults
// = code defaults; Veer's raised premiums (3200/3350/470/630) set via env.
// MCX anchor activates only if INDIANAPI_KEY env set (never hardcoded).

const (
	troyOz       = 31.1035
	goldFactor   = 1.1555
	silverFactor = 1.1898
	cacheTTL     = 5 * time.Minute
	staleMax     = 24 * time.Hour
)

type Premium struct {
	Gold        float64 `json:"gold"`
	Silver      float64 `json:"silver"`
	Jewellery   float64 `json:"jewellery"`
	Jewellery18 float64 `json:"jewellery18"`
}

func envFloat(k string, d float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(k), 64); err == nil {
		return v
	}
	return d
}

var (
	mu        sync.Mutex
	premium   = Premium{envFloat("PREMIUM_GOLD", 3200), envFloat("PREMIUM_SILVER", 3350), envFloat("PREMIUM_JEWELLERY", 470), envFloat("PREMIUM_JEWELLERY18", 630)}
	cacheBody map[string]interface{}
	cacheTs   time.Time
	anchor    *mcxAnchor
)

type mcxAnchor struct {
	GoldG, SilverG, Gold10g, SilverKg, RawGoldG, RawSilverG float64
	Ts                                                      time.Time
}

var client = &http.Client{Timeout: 8 * time.Second}

func fetchJSON(u string, headers map[string]string) (interface{}, error) {
	req, _ := http.NewRequest("GET", u, nil)
	req.Header.Set("User-Agent", "SMJ-Rate-Fiber/1.0")
	req.Header.Set("Accept", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if res.StatusCode != 200 {
		return nil, fmt.Errorf("HTTP %d: %.160s", res.StatusCode, b)
	}
	var out interface{}
	return out, json.Unmarshal(b, &out)
}

func num(v interface{}) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case string:
		f, _ := strconv.ParseFloat(n, 64)
		return f
	}
	return 0
}
func obj(v interface{}) map[string]interface{} {
	m, _ := v.(map[string]interface{})
	return m
}
func arr(v interface{}) []interface{} {
	a, _ := v.([]interface{})
	return a
}

func getSpot() (xau, xag float64, via string, err error) {
	if d, e := fetchJSON("https://api.goldprice.dev/v1/prices", nil); e == nil {
		for _, s := range arr(obj(d)["symbols"]) {
			m := obj(s)
			if qc, ok := m["quote_currency"].(string); ok && qc != "USD" {
				continue
			}
			if m["symbol"] == "XAU" {
				xau = num(m["price"])
			}
			if m["symbol"] == "XAG" {
				xag = num(m["price"])
			}
		}
		if xau > 0 && xag > 0 {
			return xau, xag, "goldprice.dev", nil
		}
	} else {
		fmt.Println("[prices] goldprice.dev failed:", e)
	}
	d1, e1 := fetchJSON("https://api.gold-api.com/price/XAU", nil)
	d2, e2 := fetchJSON("https://api.gold-api.com/price/XAG", nil)
	if e1 == nil && e2 == nil {
		xau, xag = num(obj(d1)["price"]), num(obj(d2)["price"])
		if xau > 0 && xag > 0 {
			return xau, xag, "gold-api.com", nil
		}
	}
	fmt.Println("[prices] gold-api.com failed:", e1, e2)
	yahoo := func(sym string) float64 {
		d, e := fetchJSON("https://query1.finance.yahoo.com/v8/finance/chart/"+url.PathEscape(sym)+"?interval=1d&range=1d", nil)
		if e != nil {
			return 0
		}
		r := arr(obj(obj(d)["chart"])["result"])
		if len(r) == 0 {
			return 0
		}
		return num(obj(obj(r[0])["meta"])["regularMarketPrice"])
	}
	xau, xag = yahoo("GC=F"), yahoo("SI=F")
	if xau > 0 && xag > 0 {
		return xau, xag, "yahoo-futures", nil
	}
	return 0, 0, "", fmt.Errorf("spot fetch failed")
}

func getFX() (float64, error) {
	for _, u := range []string{"https://open.er-api.com/v6/latest/USD", "https://api.exchangerate-api.com/v4/latest/USD"} {
		if d, e := fetchJSON(u, nil); e == nil {
			if r := num(obj(obj(d)["rates"])["INR"]); r > 0 {
				return r, nil
			}
		} else {
			fmt.Println("[prices] FX failed", u, e)
		}
	}
	return 0, fmt.Errorf("FX fetch failed")
}

func yahooMeta(sym string) (prev, high, low *float64) {
	d, e := fetchJSON("https://query1.finance.yahoo.com/v8/finance/chart/"+url.PathEscape(sym)+"?interval=1d&range=1d", nil)
	if e != nil {
		return nil, nil, nil
	}
	r := arr(obj(obj(d)["chart"])["result"])
	if len(r) == 0 {
		return nil, nil, nil
	}
	m := obj(obj(r[0])["meta"])
	p := func(k string) *float64 {
		if v := num(m[k]); v > 0 {
			return &v
		}
		return nil
	}
	prev = p("previousClose")
	if prev == nil {
		prev = p("chartPreviousClose")
	}
	return prev, p("regularMarketDayHigh"), p("regularMarketDayLow")
}

func mcxOpen() bool {
	ist := time.Now().UTC().Add(5*time.Hour + 30*time.Minute)
	d, mins := ist.Weekday(), ist.Hour()*60+ist.Minute()
	return d >= time.Monday && d <= time.Friday && mins >= 540 && mins <= 1410
}

func pickCommodity(d interface{}, name string) float64 {
	best, bestExp := 0.0, int64(math.MaxInt64)
	var walk func(v interface{})
	walk = func(v interface{}) {
		switch t := v.(type) {
		case map[string]interface{}:
			if p, _ := t["product"].(string); p == name {
				price := num(t["last_traded_price"])
				exp := int64(math.MaxInt64)
				if s, ok := t["expiry"].(string); ok {
					if tm, e := time.Parse("02 Jan 2006", s); e == nil {
						exp = tm.Unix()
					}
				}
				if price > 0 && exp >= time.Now().Add(-24*time.Hour).Unix() && exp < bestExp {
					best, bestExp = price, exp
				}
			}
			for _, val := range t {
				walk(val)
			}
		case []interface{}:
			for _, val := range t {
				walk(val)
			}
		}
	}
	walk(d)
	return best
}

func getAnchor(rawG, rawS float64) *mcxAnchor {
	key := os.Getenv("INDIANAPI_KEY")
	if key == "" {
		return nil
	}
	mu.Lock()
	defer mu.Unlock()
	if (anchor == nil || time.Since(anchor.Ts) >= 50*time.Minute) && mcxOpen() {
		if d, e := fetchJSON("https://stock.indianapi.in/commodities", map[string]string{"X-Api-Key": key}); e == nil {
			g, s := pickCommodity(d, "GOLD"), pickCommodity(d, "SILVER")
			if g > 50000 && g < 300000 && s > 50000 && s < 400000 {
				anchor = &mcxAnchor{g / 10, s / 1000, g, s, rawG, rawS, time.Now()}
			}
		} else {
			fmt.Println("[prices] MCX failed:", e)
		}
	}
	if anchor == nil || time.Since(anchor.Ts) > 3*time.Hour {
		return nil
	}
	return anchor
}

func round2(v float64) float64 { return math.Round(v*100) / 100 }

func buildBody() (map[string]interface{}, error) {
	xau, xag, via, err := getSpot()
	if err != nil {
		return nil, err
	}
	fx, err := getFX()
	if err != nil {
		return nil, err
	}
	rawG, rawS := xau*fx/troyOz, xag*fx/troyOz
	goldBuy, silverBuy := round2(rawG*goldFactor), round2(rawS*silverFactor)
	method := fmt.Sprintf("%s spot + FX (India factor gold %v, silver %v)", via, goldFactor, silverFactor)
	var mcxInfo interface{}
	if a := getAnchor(rawG, rawS); a != nil {
		g := a.GoldG + (rawG-a.RawGoldG)*goldFactor
		s := a.SilverG + (rawS-a.RawSilverG)*silverFactor
		if math.Abs(g-goldBuy)/goldBuy <= 0.02 && math.Abs(s-silverBuy)/silverBuy <= 0.02 {
			goldBuy, silverBuy = round2(g), round2(s)
			method = "MCX futures (IndianAPI) anchored, live spot delta between refreshes"
			mcxInfo = map[string]interface{}{"gold_10g": a.Gold10g, "silver_kg": a.SilverKg, "ts": a.Ts.UnixMilli()}
		}
	}
	xauPrev, xauHigh, xauLow := yahooMeta("GC=F")
	xagPrev, xagHigh, xagLow := yahooMeta("SI=F")
	chg := func(now float64, prev *float64) interface{} {
		if prev == nil {
			return nil
		}
		return round2((now - *prev) / *prev * 100)
	}
	mu.Lock()
	p := premium
	mu.Unlock()
	return map[string]interface{}{
		"ok": true, "gold_buy": goldBuy, "silver_buy": silverBuy,
		"gold_chg": chg(xau, xauPrev), "silver_chg": chg(xag, xagPrev),
		"intl": map[string]interface{}{"xau_usd": xau, "xag_usd": xag, "usd_inr": fx,
			"xau_high": xauHigh, "xau_low": xauLow, "xag_high": xagHigh, "xag_low": xagLow},
		"premium": p, "mcx": mcxInfo, "ticker": nil,
		"ts": time.Now().UnixMilli(), "source": method,
	}, nil
}

//go:embed tv.html
var tvHTML []byte

func main() {
	app := fiber.New()
	app.Use(cors.New())
	app.Get("/", func(c *fiber.Ctx) error { return c.SendString("SMJ Gold Rate API (Fiber) — GET /prices") })
	app.Get("/tv", func(c *fiber.Ctx) error { c.Set("Content-Type","text/html; charset=utf-8"); return c.Send(tvHTML) })
	app.Get("/health", func(c *fiber.Ctx) error { return c.JSON(fiber.Map{"ok": true}) })
	prices := func(c *fiber.Ctx) error {
		c.Set("Cache-Control", "public, max-age=60, stale-while-revalidate=300")
		mu.Lock()
		cached, ts, p := cacheBody, cacheTs, premium
		mu.Unlock()
		if cached != nil && time.Since(ts) < cacheTTL {
			out := map[string]interface{}{}
			for k, v := range cached {
				out[k] = v
			}
			out["premium"], out["cached"], out["stale"] = p, true, false
			return c.JSON(out)
		}
		body, err := buildBody()
		if err != nil {
			fmt.Println("[prices] rebuild FAILED:", err)
			if cached != nil && time.Since(ts) < staleMax {
				out := map[string]interface{}{}
				for k, v := range cached {
					out[k] = v
				}
				out["premium"], out["cached"], out["stale"] = p, true, true
				out["stale_age_sec"] = int(time.Since(ts).Seconds())
				return c.JSON(out)
			}
			return c.Status(502).JSON(fiber.Map{"ok": false, "error": err.Error()})
		}
		mu.Lock()
		cacheBody, cacheTs = body, time.Now()
		mu.Unlock()
		body["cached"], body["stale"] = false, false
		return c.JSON(body)
	}
	app.Get("/prices", prices)
	app.Get("/.netlify/functions/prices", prices) // drop-in path compatibility
	app.Post("/premium", func(c *fiber.Ctx) error {
		var in struct {
			PIN string `json:"pin"`
			Premium
		}
		if err := c.BodyParser(&in); err != nil {
			return c.Status(400).JSON(fiber.Map{"ok": false, "error": "Galat data"})
		}
		pin := os.Getenv("PREMIUM_PIN")
		if pin == "" {
			return c.Status(500).JSON(fiber.Map{"ok": false, "error": "PIN set nahi hai — PREMIUM_PIN env set karo"})
		}
		if in.PIN != pin {
			return c.Status(403).JSON(fiber.Map{"ok": false, "error": "Galat PIN"})
		}
		mu.Lock()
		premium = in.Premium
		mu.Unlock()
		return c.JSON(fiber.Map{"ok": true})
	})
	registerSignal(app) // SMJ File Transfer WebRTC signaling: /signal?room=CODE
	port := os.Getenv("PORT")
	if port == "" {
		port = "3000"
	}
	fmt.Println("SMJ Fiber API on :" + port)
	app.Listen(":" + port)
}
