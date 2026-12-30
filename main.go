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
	"strings"
	"sync"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/cors"
	"github.com/gofiber/fiber/v2/middleware/adaptor"
)

// SMJ Gold Rate API — Fiber (Go) port of Netlify prices.js v8.
// Same response shape. Premiums from env (PREMIUM_GOLD etc.), defaults
// = code defaults; Veer's raised premiums (3200/3350/470/630) set via env.
// MCX anchor activates only if INDIANAPI_KEY env set (never hardcoded).

const (
	troyOz       = 31.1035
	goldFactor   = 1.1555
	silverFactor = 1.1898
	cacheTTL     = 30 * time.Second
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

// yahooQuote: live price + day change % from Yahoo chart meta.
// Change %: regularMarketChangePercent first (always present), else
// computed vs previousClose/chartPreviousClose, else vs prior daily close.
const browserUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"

func yahooQuote(sym string) (price float64, chgPct, high, low *float64) {
	var d interface{}
	var e error
	for _, host := range []string{"query1", "query2"} {
		d, e = fetchJSON("https://"+host+".finance.yahoo.com/v8/finance/chart/"+url.PathEscape(sym)+"?interval=1d&range=5d", map[string]string{"User-Agent": browserUA})
		if e == nil {
			break
		}
		fmt.Println("[yahoo]", host, sym, "failed:", e)
	}
	if e != nil {
		return 0, nil, nil, nil
	}
	r := arr(obj(obj(d)["chart"])["result"])
	if len(r) == 0 {
		return 0, nil, nil, nil
	}
	res := obj(r[0])
	m := obj(res["meta"])
	price = num(m["regularMarketPrice"])
	p := func(k string) *float64 {
		if v, ok := m[k].(float64); ok && v != 0 {
			return &v
		}
		return nil
	}
	high, low = p("regularMarketDayHigh"), p("regularMarketDayLow")
	if price <= 0 {
		return 0, nil, high, low
	}
	if v := p("regularMarketChangePercent"); v != nil {
		c := round2(*v)
		return price, &c, high, low
	}
	prev := p("previousClose")
	if prev == nil {
		prev = p("chartPreviousClose")
	}
	if prev == nil { // prior close from daily series
		var closes []interface{}
		if q := arr(obj(res["indicators"])["quote"]); len(q) > 0 {
			closes = arr(obj(q[0])["close"])
		}
		for i := len(closes) - 2; i >= 0; i-- {
			if v := num(closes[i]); v > 0 {
				prev = &v
				break
			}
		}
	}
	if prev != nil && *prev > 0 {
		c := round2((price - *prev) / *prev * 100)
		chgPct = &c
	}
	return price, chgPct, high, low
}

// stooqQuote: free CSV fallback. chg vs open (daily bar).
func stooqQuote(syms []string) (float64, *float64) {
	for _, sym := range syms {
		req, _ := http.NewRequest("GET", "https://stooq.com/q/l/?s="+url.QueryEscape(sym)+"&f=sd2t2ohlcv&h&e=csv", nil)
		req.Header.Set("User-Agent", browserUA)
		res, err := client.Do(req)
		if err != nil {
			continue
		}
		b, _ := io.ReadAll(io.LimitReader(res.Body, 1<<16))
		res.Body.Close()
		lines := strings.Split(strings.TrimSpace(string(b)), "\n")
		if len(lines) < 2 {
			continue
		}
		f := strings.Split(strings.TrimSpace(lines[1]), ",")
		if len(f) < 7 {
			continue
		}
		open, _ := strconv.ParseFloat(f[3], 64)
		closeP, _ := strconv.ParseFloat(f[6], 64)
		if closeP <= 0 {
			continue
		}
		var chg *float64
		if open > 0 {
			c := round2((closeP - open) / open * 100)
			chg = &c
		}
		return closeP, chg
	}
	return 0, nil
}

func coingeckoBTC(fx float64) map[string]interface{} {
	d, e := fetchJSON("https://api.coingecko.com/api/v3/simple/price?ids=bitcoin&vs_currencies=usd,inr&include_24hr_change=true", nil)
	if e != nil {
		fmt.Println("[coingecko] failed:", e)
		return nil
	}
	b := obj(obj(d)["bitcoin"])
	usd, inr := num(b["usd"]), num(b["inr"])
	if usd <= 0 {
		return nil
	}
	if inr <= 0 {
		inr = usd * fx
	}
	return map[string]interface{}{"inr": round2(inr), "usd": round2(usd), "chg": round2(num(b["usd_24h_change"]))}
}

var (
	tickerMu    sync.Mutex
	tickerCache map[string]interface{}
	tickerTs    time.Time
)

// getTicker: Sensex/Nifty/Crude/BTC. Yahoo q1->q2 (browser UA), then
// Stooq / CoinGecko. 15-min separate cache, stale-if-error: a 429
// never nulls the ticker once it has succeeded once.
func getTicker(fx float64) map[string]interface{} {
	tickerMu.Lock()
	cached, ts := tickerCache, tickerTs
	tickerMu.Unlock()
	if cached != nil && time.Since(ts) < 15*time.Minute {
		return cached
	}
	type q struct {
		key, sym string
		stooq    []string
	}
	qs := []q{
		{"sensex", "^BSESN", []string{"^sensex", "^bse", "^snx"}},
		{"nifty", "^NSEI", []string{"^nifty", "^nse", "^nsei"}},
		{"crude", "CL=F", []string{"cl.f"}},
		{"btc", "BTC-USD", []string{"btcusd"}},
	}
	out := map[string]interface{}{}
	var wg sync.WaitGroup
	var tmu sync.Mutex
	for _, it := range qs {
		wg.Add(1)
		go func(it q) {
			defer wg.Done()
			price, chgPct, _, _ := yahooQuote(it.sym)
			if price <= 0 && it.key == "btc" {
				if cg := coingeckoBTC(fx); cg != nil {
					tmu.Lock()
					out[it.key] = cg
					tmu.Unlock()
					return
				}
			}
			if price <= 0 {
				price, chgPct = stooqQuote(it.stooq)
			}
			if price <= 0 {
				return
			}
			var chg interface{}
			if chgPct != nil {
				chg = *chgPct
			}
			tmu.Lock()
			if it.key == "btc" {
				out[it.key] = map[string]interface{}{"inr": round2(price * fx), "usd": round2(price), "chg": chg}
			} else {
				out[it.key] = map[string]interface{}{"price": round2(price), "chg": chg}
			}
			tmu.Unlock()
		}(it)
	}
	wg.Wait()
	fresh := len(out)
	// merge stale fields for anything that failed this round
	for k, v := range cached {
		if _, ok := out[k]; !ok {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	if fresh > 0 {
		tickerMu.Lock()
		tickerCache, tickerTs = out, time.Now()
		tickerMu.Unlock()
	}
	return out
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
	_, goldChg, xauHigh, xauLow := yahooQuote("GC=F")
	_, silverChg, xagHigh, xagLow := yahooQuote("SI=F")
	chg := func(c *float64) interface{} {
		if c == nil {
			return nil
		}
		return *c
	}
	ticker := getTicker(fx)
	mu.Lock()
	p := premium
	mu.Unlock()
	return map[string]interface{}{
		"ok": true, "gold_buy": goldBuy, "silver_buy": silverBuy,
		"gold_chg": chg(goldChg), "silver_chg": chg(silverChg),
		"intl": map[string]interface{}{"xau_usd": xau, "xag_usd": xag, "usd_inr": fx,
			"xau_high": xauHigh, "xau_low": xauLow, "xag_high": xagHigh, "xag_low": xagLow},
		"premium": p, "mcx": mcxInfo, "ticker": ticker,
		"ts": time.Now().UnixMilli(), "source": method,
	}, nil
}

//go:embed create.html
var createHTML []byte

//go:embed tv.html
var tvHTML []byte
//go:embed live.html
var liveHTML []byte

//go:embed delete-account.html
var deleteAccountHTML []byte

//go:embed delete-data.html
var deleteDataHTML []byte


func main() {
	app := fiber.New()
	app.Use(cors.New())
	app.Get("/", func(c *fiber.Ctx) error {
		c.Set("Content-Type", "text/html; charset=utf-8")
		return c.SendString(`<h2>SMJ Fiber</h2><ul><li><a href="/tv">TV Bhav</a></li><li><a href="/prices">Rates API</a></li><li><a href="/create">Create</a></li></ul>`)
	})
	app.Get("/create", func(c *fiber.Ctx) error { c.Set("Content-Type", "text/html; charset=utf-8"); return c.Send(createHTML) })
	app.Get("/tv", func(c *fiber.Ctx) error { c.Set("Content-Type", "text/html; charset=utf-8"); return c.Send(tvHTML) })
	app.Get("/live", func(c *fiber.Ctx) error { c.Set("Content-Type", "text/html; charset=utf-8"); return c.Send(liveHTML) })
	app.Get("/smj-khatabahi/delete-account", func(c *fiber.Ctx) error { c.Set("Content-Type", "text/html; charset=utf-8"); return c.Send(deleteAccountHTML) })
	app.Get("/smj-khatabahi/delete-account/", func(c *fiber.Ctx) error { c.Set("Content-Type", "text/html; charset=utf-8"); return c.Send(deleteAccountHTML) })
	app.Get("/smj-khatabahi/delete-data", func(c *fiber.Ctx) error { c.Set("Content-Type", "text/html; charset=utf-8"); return c.Send(deleteDataHTML) })
	app.Get("/smj-khatabahi/delete-data/", func(c *fiber.Ctx) error { c.Set("Content-Type", "text/html; charset=utf-8"); return c.Send(deleteDataHTML) })
	app.Get("/tts", ttsHandler)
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
	StartMCXLive()
	app.Get("/mcx-live", adaptor.HTTPHandlerFunc(MCXLiveHandler))
	app.Get("/mcx", adaptor.HTTPHandlerFunc(MCXPageHandler))
	port := os.Getenv("PORT")
	if port == "" {
		port = "3000"
	}
	go startFront(port)
	fmt.Println("SMJ Fiber API on 127.0.0.1:3002")
	app.Listen("127.0.0.1:3002")
}
