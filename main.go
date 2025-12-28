package main

import (
    "encoding/json"
    "fmt"
    "log"
    "math"
    "net/http"
    "sync"
    "time"
    
    "context"
    
    "github.com/go-redis/redis/v8"
    "github.com/prometheus/client_golang/prometheus"
    "github.com/prometheus/client_golang/prometheus/promauto"
    "github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
    ctx = context.Background()
    rdb *redis.Client
    analytics *AnalyticsEngine
    
    // Prometheus метрики
    requestsProcessed = promauto.NewCounter(prometheus.CounterOpts{
        Name: "service_requests_total",
        Help: "Total number of processed requests",
    })
    
    anomaliesDetected = promauto.NewCounter(prometheus.CounterOpts{
        Name: "service_anomalies_total", 
        Help: "Total number of detected anomalies",
    })
    
    requestDuration = promauto.NewHistogram(prometheus.HistogramOpts{
        Name: "service_request_duration_seconds",
        Help: "Duration of HTTP requests",
        Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1},
    })
)

type Metric struct {
    Timestamp int64   `json:"timestamp"`
    CPU       float64 `json:"cpu"`
    RPS       float64 `json:"rps"`
    DeviceID  string  `json:"device_id"`
}

type AnalyticsEngine struct {
    windowSize  int
    metrics     []Metric
    mu          sync.RWMutex
    anomalyChan chan Metric
    stats       struct {
        RollingAverage float64
        StdDev         float64
        AnomalyCount   int
    }
}

func NewAnalyticsEngine(windowSize int) *AnalyticsEngine {
    return &AnalyticsEngine{
        windowSize:  windowSize,
        metrics:     make([]Metric, 0, windowSize),
        anomalyChan: make(chan Metric, 1000),
    }
}

func (ae *AnalyticsEngine) AddMetric(metric Metric) bool {
    ae.mu.Lock()
    defer ae.mu.Unlock()
    
    // Добавляем метрику в окно
    ae.metrics = append(ae.metrics, metric)
    if len(ae.metrics) > ae.windowSize {
        ae.metrics = ae.metrics[1:]
    }
    
    // Если в окне недостаточно данных, возвращаем false
    if len(ae.metrics) < 10 {
        return false
    }
    
    // Вычисляем статистики
    ae.calculateStats()
    
    // Проверяем на аномалию
    isAnomaly := ae.detectAnomaly(metric)
    
    if isAnomaly {
        anomaliesDetected.Inc()
        select {
        case ae.anomalyChan <- metric:
            log.Printf("🚨 Anomaly detected: Device=%s, RPS=%.2f, Mean=%.2f, StdDev=%.2f", 
                metric.DeviceID, metric.RPS, ae.stats.RollingAverage, ae.stats.StdDev)
        default:
            // Канал переполнен
        }
    }
    
    return isAnomaly
}

func (ae *AnalyticsEngine) calculateStats() {
    var sum float64
    for _, m := range ae.metrics {
        sum += m.RPS
    }
    mean := sum / float64(len(ae.metrics))
    
    var variance float64
    for _, m := range ae.metrics {
        diff := m.RPS - mean
        variance += diff * diff
    }
    variance = variance / float64(len(ae.metrics)-1)
    
    ae.stats.RollingAverage = mean
    ae.stats.StdDev = math.Sqrt(variance)
}

func (ae *AnalyticsEngine) detectAnomaly(metric Metric) bool {
    if ae.stats.StdDev == 0 {
        return false
    }
    
    zScore := math.Abs(metric.RPS-ae.stats.RollingAverage) / ae.stats.StdDev
    return zScore > 2.0
}

func (ae *AnalyticsEngine) GetStats() map[string]interface{} {
    ae.mu.RLock()
    defer ae.mu.RUnlock()
    
    return map[string]interface{}{
        "rolling_average":   ae.stats.RollingAverage,
        "std_deviation":     ae.stats.StdDev,
        "window_size":       len(ae.metrics),
        "anomalies_total":   ae.stats.AnomalyCount,
        "timestamp":         time.Now().Unix(),
    }
}

func anomalyWorker(ch <-chan Metric) {
    for anomaly := range ch {
        key := fmt.Sprintf("anomaly:%d:%s", time.Now().UnixNano(), anomaly.DeviceID)
        data, _ := json.Marshal(anomaly)
        
        ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
        defer cancel()
        
        rdb.Set(ctx, key, data, 10*time.Minute)
        log.Printf("Stored anomaly in Redis: %s", key)
    }
}

func initRedis() {
    rdb = redis.NewClient(&redis.Options{
        Addr:     "redis-service:6379",
        Password: "",
        DB:       0,
    })
    
    // Проверяем соединение
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    
    if err := rdb.Ping(ctx).Err(); err != nil {
        log.Printf("Warning: Could not connect to Redis: %v", err)
    } else {
        log.Println("Connected to Redis successfully")
    }
}

func main() {
    // Инициализация Redis
    initRedis()
    
    // Инициализация аналитики
    analytics = NewAnalyticsEngine(50)
    go anomalyWorker(analytics.anomalyChan)
    
    // HTTP сервер
    http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
        if r.URL.Path != "/" {
            http.NotFound(w, r)
            return
        }
        
        w.Header().Set("Content-Type", "application/json")
        json.NewEncoder(w).Encode(map[string]interface{}{
            "service": "Go Highload Analytics Service",
            "version": "1.0.0",
            "endpoints": []string{
                "GET  /stats   - Get analytics statistics",
                "GET  /metrics - Prometheus metrics",
                "POST /metric  - Submit metric data",
            },
            "analytics": map[string]interface{}{
                "window_size": 50,
                "anomaly_threshold": 2.0,
                "algorithms": []string{"rolling_average", "z_score_anomaly_detection"},
            },
            "timestamp": time.Now().Unix(),
        })
    })
    
    http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
        w.Header().Set("Content-Type", "application/json")
        json.NewEncoder(w).Encode(map[string]interface{}{
            "status":    "healthy",
            "service":   "Go Highload Analytics Service",
            "version":   "1.0.0",
            "timestamp": time.Now().Unix(),
        })
    })
    
    http.HandleFunc("/metric", func(w http.ResponseWriter, r *http.Request) {
        start := time.Now()
        
        if r.Method != "POST" {
            http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
            return
        }
        
        var metric Metric
        if err := json.NewDecoder(r.Body).Decode(&metric); err != nil {
            http.Error(w, err.Error(), http.StatusBadRequest)
            return
        }
        
        metric.Timestamp = time.Now().Unix()
        
        // Обрабатываем асинхронно
        go func(m Metric) {
            isAnomaly := analytics.AddMetric(m)
            
            // Кэшируем в Redis
            key := fmt.Sprintf("metric:%s:%d", m.DeviceID, m.Timestamp)
            data, _ := json.Marshal(m)
            
            ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
            defer cancel()
            
            if err := rdb.Set(ctx, key, data, 5*time.Minute).Err(); err != nil {
                log.Printf("Failed to cache metric: %v", err)
            }
            
            if isAnomaly {
                log.Printf("Anomaly processed for device: %s", m.DeviceID)
            }
        }(metric)
        
        // Обновляем метрики Prometheus
        requestsProcessed.Inc()
        requestDuration.Observe(time.Since(start).Seconds())
        
        w.WriteHeader(http.StatusAccepted)
        json.NewEncoder(w).Encode(map[string]string{
            "status":   "accepted",
            "message":  "Metric processed",
        })
    })
    
    http.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
        stats := analytics.GetStats()
        
        // Получаем количество аномалий из Redis
        ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
        defer cancel()
        
        keys, _ := rdb.Keys(ctx, "anomaly:*").Result()
        stats["anomalies_in_redis"] = len(keys)
        
        w.Header().Set("Content-Type", "application/json")
        json.NewEncoder(w).Encode(stats)
    })
    
    http.Handle("/metrics", promhttp.Handler())
    
    log.Println("🚀 Server starting on :8080")
    log.Println("📊 Analytics: 50-event window, Z-score anomaly detection (threshold=2σ)")
    log.Println("📈 Endpoints: GET /stats, GET /metrics, POST /metric")
    
    if err := http.ListenAndServe(":8080", nil); err != nil {
        log.Fatal("Server failed to start: ", err)
    }
}