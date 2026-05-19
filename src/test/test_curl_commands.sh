# [Endpoint 1] 验证 GET /api/v1/health — 健康检查
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" http://localhost:5000/api/v1/health

# [Endpoint 2] 验证 GET /api/v1/sensors — 领域白名单发现
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" http://localhost:5000/api/v1/sensors

# [Endpoint 3] 验证 GET /api/v1/sensors/temperature/latest — 实时 Kafka 尾端数据检索
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" http://localhost:5000/api/v1/sensors/temperature/latest

# [Endpoint 4] 验证 GET /api/v1/sensors/temperature/stats?days=N — 数据湖聚合消费
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" http://localhost:5000/api/v1/sensors/temperature/stats?days=7

# [Endpoint 5] 验证 GET /api/v1/anomalies — 异常名单提取
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" "http://localhost:5000/api/v1/anomalies?sensor=temperature&limit=5"

# [Endpoint 6] 验证 POST /api/v1/readings — 下游注入上报
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" -X POST http://localhost:5000/api/v1/readings -H "Content-Type: application/json" -d "{\`"sensor\`":\`"temperature\`",\`"value\`":28.5}"

# [Supplementary Test 7] 验证 400 畸形参数阻断 (Malformed Parameters)
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" http://localhost:5000/api/v1/sensors/temperature/stats?days=not_an_int

# [Supplementary Test 8] 验证 422 业务语义越界阻断 (Semantic Invalid Range)
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" http://localhost:5000/api/v1/sensors/temperature/stats?days=150

# [Supplementary Test 9] 验证 POST 载荷白名单语义越界阻断 (Payload Whitelist validation)
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" -X POST http://localhost:5000/api/v1/readings -H "Content-Type: application/json" -d "{\`"sensor\`":\`"invalid_type\`",\`"value\`":12.3}"

# [Supplementary Test 10] 验证全局 404 错误拦截器 (Global Error Interceptor)
curl.exe -s -w "\nHTTP Status: %{http_code}\n\n" http://localhost:5000/api/v1/invalid_route