package main

// SMJ Connect front proxy: one Render port serves both services.
// Rate API (Fiber) stays on 127.0.0.1:3002, MiroTalk (Node) on 127.0.0.1:3001.
// MiroTalk paths are proxied as-is (its client uses absolute /socket.io,
// /join, /api/v1, /css ... paths), everything else goes to the rate API.
// /connect and /connect/* are friendly aliases into MiroTalk root.

import (
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
)

func proxyTo(target string) *httputil.ReverseProxy {
	u, _ := url.Parse(target)
	p := httputil.NewSingleHostReverseProxy(u)
	orig := p.Director
	p.Director = func(r *http.Request) {
		orig(r)
		r.Header.Set("X-Forwarded-Host", r.Host)
		if r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") {
			r.Header.Set("X-Forwarded-Proto", "https")
		}
	}
	p.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		http.Error(w, "SMJ Connect server taiyaar ho raha hai, thodi der me dobara try karo", http.StatusBadGateway)
	}
	return p
}

var miroPrefixes = []string{
	"/socket.io", "/join", "/newcall", "/api/", "/css/", "/js/", "/images/",
	"/lang/", "/sounds/", "/svg/", "/views/", "/advertisers/", "/sponsors/",
	"/sw.js", "/brand", "/hostIdentity", "/oidcIdentity",
	"/createRoomToken", "/oidcPresenterToken", "/mattermost",
	"/robots.txt", "/sitemap.xml", "/manifest", "/favicon",
}

func isMiroPath(p string) bool {
	for _, pre := range miroPrefixes {
		if p == strings.TrimSuffix(pre, "/") || strings.HasPrefix(p, pre) {
			return true
		}
	}
	return false
}

func startFront(port string) {
	miro := proxyTo("http://127.0.0.1:3001")
	rate := proxyTo("http://127.0.0.1:3002")
	connectAPI := connectAPIHandler()
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if strings.HasPrefix(p, "/connect-api/") {
			connectAPI.ServeHTTP(w, r)
			return
		}
		if p == "/connect" {
			http.Redirect(w, r, "/newcall", http.StatusFound)
			return
		}
		if strings.HasPrefix(p, "/connect/") {
			r.URL.Path = strings.TrimPrefix(p, "/connect")
			miro.ServeHTTP(w, r)
			return
		}
		if isMiroPath(p) {
			miro.ServeHTTP(w, r)
			return
		}
		rate.ServeHTTP(w, r)
	})
	fmt.Println("SMJ front proxy on :" + port + " (rate :3002, connect :3001)")
	if err := http.ListenAndServe(":"+port, mux); err != nil {
		fmt.Println("front proxy failed:", err)
		os.Exit(1)
	}
}
