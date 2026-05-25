package main

import (
	"encoding/json"
	"flag"
	"hash/fnv"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"

	"golang.org/x/time/rate"
)

const shardCount = 256

type shard struct {
	mu       sync.Mutex
	visitors map[string]*rate.Limiter
}

type IPRateLimiter struct {
	shards    [shardCount]*shard
	configMu  sync.RWMutex
	r         rate.Limit
	b         int
}

func NewIPRateLimiter(r rate.Limit, b int) *IPRateLimiter {
	limiter := &IPRateLimiter{
		r: r,
		b: b,
	}
	for i := 0; i < shardCount; i++ {
		limiter.shards[i] = &shard{
			visitors: make(map[string]*rate.Limiter),
		}
	}
	return limiter
}

func (l *IPRateLimiter) getShard(ip string) *shard {
	h := fnv.New32a()
	h.Write([]byte(ip))
	return l.shards[h.Sum32()%shardCount]
}

func (l *IPRateLimiter) getLimiter(ip string) *rate.Limiter {
	s := l.getShard(ip)
	s.mu.Lock()
	defer s.mu.Unlock()

	limiter, exists := s.visitors[ip]
	if !exists {
		l.configMu.RLock()
		curR, curB := l.r, l.b
		l.configMu.RUnlock()
		limiter = rate.NewLimiter(curR, curB)
		s.visitors[ip] = limiter
	}
	return limiter
}

func (l *IPRateLimiter) Allow(ip string) bool {
	return l.getLimiter(ip).Allow()
}

func (l *IPRateLimiter) SetConfig(r rate.Limit, b int) {
	l.configMu.Lock()
	l.r = r
	l.b = b
	l.configMu.Unlock()

	for i := 0; i < shardCount; i++ {
		s := l.shards[i]
		s.mu.Lock()
		limiters := make([]*rate.Limiter, 0, len(s.visitors))
		for _, lim := range s.visitors {
			limiters = append(limiters, lim)
		}
		s.mu.Unlock()

		for _, lim := range limiters {
			lim.SetLimit(r)
			lim.SetBurst(b)
		}
	}
}

func (l *IPRateLimiter) GetConfig() (rate.Limit, int) {
	l.configMu.RLock()
	defer l.configMu.RUnlock()
	return l.r, l.b
}

type ConfigPayload struct {
	RPS   float64 `json:"rps"`
	Burst int     `json:"burst"`
}

func configHandler(limiter *IPRateLimiter) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			rps, burst := limiter.GetConfig()
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(ConfigPayload{
				RPS:   float64(rps),
				Burst: burst,
			})

		case http.MethodPut, http.MethodPost:
			var payload ConfigPayload
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				http.Error(w, "invalid JSON body", http.StatusBadRequest)
				return
			}
			if payload.RPS <= 0 {
				http.Error(w, "rps must be positive", http.StatusBadRequest)
				return
			}
			if payload.Burst <= 0 {
				http.Error(w, "burst must be positive", http.StatusBadRequest)
				return
			}
			limiter.SetConfig(rate.Limit(payload.RPS), payload.Burst)
			log.Printf("config updated: rps=%.2f burst=%d", payload.RPS, payload.Burst)
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(ConfigPayload{
				RPS:   payload.RPS,
				Burst: payload.Burst,
			})

		default:
			w.Header().Set("Allow", "GET, PUT, POST")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}
}

func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		return xff
	}
	if xri := r.Header.Get("X-Real-IP"); xri != "" {
		return xri
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func rateLimitMiddleware(limiter *IPRateLimiter, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip := clientIP(r)
		if !limiter.Allow(ip) {
			http.Error(w, "Too Many Requests", http.StatusTooManyRequests)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func main() {
	target := flag.String("target", "http://127.0.0.1:8080", "upstream target URL")
	addr := flag.String("addr", ":8000", "gateway listen address")
	rps := flag.Float64("rps", 10, "requests per second per IP")
	burst := flag.Int("burst", 10, "burst size per IP")
	flag.Parse()

	upstream, err := url.Parse(*target)
	if err != nil {
		log.Fatalf("invalid target URL: %v", err)
	}

	proxy := httputil.NewSingleHostReverseProxy(upstream)
	originalDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		originalDirector(req)
		req.Host = upstream.Host
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Printf("proxy error: %v", err)
		http.Error(w, "Bad Gateway", http.StatusBadGateway)
	}

	limiter := NewIPRateLimiter(rate.Limit(*rps), *burst)

	mux := http.NewServeMux()
	mux.Handle("/api/config", configHandler(limiter))
	mux.Handle("/", rateLimitMiddleware(limiter, proxy))

	log.Printf("reverse proxy gateway listening on %s, forwarding to %s", *addr, *target)
	log.Printf("rate limit: %.2f req/s, burst: %d per IP", *rps, *burst)

	if err := http.ListenAndServe(*addr, mux); err != nil {
		log.Fatalf("server error: %v", err)
	}
}
