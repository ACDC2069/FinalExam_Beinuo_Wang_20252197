import logging
from flask import Flask, jsonify, request
from lake_utils import fetch_daily_stats, fetch_recent_anomalies
from kafka_utils import publish_reading, fetch_latest_reading

app = Flask(__name__)

# 配置 Server-side 错误日志 (Requirement 5)
logging.basicConfig(level=logging.INFO)
app.logger.setLevel(logging.INFO)

VALID_SENSORS = ["temperature", "humidity", "pressure"]

def make_response(status, data=None, message=None, code=200):
    """统一规范 Success 和 Error 的 JSON 输出结构 (Requirement 1)"""
    res = {"status": status}
    if data is not None: res["data"] = data
    if message: res["message"] = message
    return jsonify(res), code

# =========================================================================
# ENDPOINT 1: GET /api/v1/health (200)
# =========================================================================
@app.route("/api/v1/health", methods=["GET"])
def health(): 
    return make_response("success", data={"service": "AeroSense API Gateway", "status": "UP"})

# =========================================================================
# ENDPOINT 2: GET /api/v1/sensors (200)
# =========================================================================
@app.route("/api/v1/sensors", methods=["GET"])
def get_sensors(): 
    return make_response("success", data=VALID_SENSORS)

# =========================================================================
# ENDPOINT 3: GET /api/v1/sensors/<sensor>/latest (200/404)
# =========================================================================
@app.route("/api/v1/sensors/<sensor>/latest", methods=["GET"])
def latest(sensor):
    # 严格校验资源是否存在
    if sensor not in VALID_SENSORS: 
        return make_response("error", message=f"Sensor type '{sensor}' not found", code=404)
    
    data = fetch_latest_reading(sensor)
    if not data: 
        return make_response("error", message=f"No real-time data found in Kafka for '{sensor}'", code=404)
    return make_response("success", data=data)

# =========================================================================
# ENDPOINT 4: GET /api/v1/sensors/<sensor>/stats?days=N (200/400/404/422)
# =========================================================================
@app.route("/api/v1/sensors/<sensor>/stats", methods=["GET"])
def stats(sensor):
    if sensor not in VALID_SENSORS: 
        return make_response("error", message=f"Sensor type '{sensor}' not found", code=404)
        
    days_str = request.args.get("days")
    if not days_str: 
        app.logger.warning("Validation failed: Missing 'days' parameter")
        return make_response("error", message="Missing required query parameter 'days'", code=400) # 400 Malformed
        
    try:
        days = int(days_str)
    except ValueError:
        app.logger.warning(f"Validation failed: 'days' parameter '{days_str}' is not an integer")
        return make_response("error", message="Query parameter 'days' must be a valid integer", code=400) # 400 Malformed
    
    # 严格的业务边界检查 (Requirement 2 & 3)
    if not 1 <= days <= 90:
        app.logger.warning(f"Validation failed: 'days' value {days} out of bounds (1-90)")
        return make_response("error", message="Query parameter 'days' must be semantically bounded between 1 and 90", code=422) # 422 Invalid
        
    return make_response("success", data=fetch_daily_stats(sensor, days))

# =========================================================================
# ENDPOINT 5: GET /api/v1/anomalies?sensor=&limit=N (200/400)
# =========================================================================
@app.route("/api/v1/anomalies", methods=["GET"])
def anomalies():
    sensor = request.args.get("sensor")
    if sensor and sensor not in VALID_SENSORS: 
        app.logger.warning(f"Validation failed: Invalid query sensor '{sensor}'")
        return make_response("error", message=f"Query sensor must be one of {VALID_SENSORS}", code=400)
        
    limit_str = request.args.get("limit", "10")
    try:
        limit = int(limit_str)
    except ValueError:
        return make_response("error", message="'limit' must be an integer", code=400)
        
    return make_response("success", data=fetch_recent_anomalies(sensor, limit))

# =========================================================================
# ENDPOINT 6: POST /api/v1/readings (201/400/422)
# =========================================================================
@app.route("/api/v1/readings", methods=["POST"])
def post_reading():
    body = request.get_json(silent=True)
    if body is None: 
        app.logger.warning("Malformed JSON structure received")
        return make_response("error", message="Malformed Request: Invalid JSON body", code=400) # 400 Malformed
    
    if "sensor" not in body or "value" not in body: 
        app.logger.warning("Missing mandatory fields in payload")
        return make_response("error", message="Malformed Request: Missing required fields 'sensor' and 'value'", code=400) # 400 Malformed
    
    # 语义有效性检验：数据格式正确，但业务含义非法 (Requirement 3)
    if body["sensor"] not in VALID_SENSORS: 
        app.logger.error(f"Semantic validation failed: Unknown sensor type '{body['sensor']}'")
        return make_response("error", message=f"Invalid sensor type. Must be one of {VALID_SENSORS}", code=422) # 422 Semantically Invalid
        
    if not isinstance(body["value"], (int, float)) or isinstance(body["value"], bool): 
        app.logger.error("Semantic validation failed: Field 'value' is non-numeric")
        return make_response("error", message="Invalid type: 'value' must be a numeric float or integer", code=422) # 422 Semantically Invalid
    
    res = publish_reading(body)
    return make_response("success", data=res, code=201)

# =========================================================================
# GLOBAL ERROR HANDLERS (Requirement 4)
# =========================================================================
@app.errorhandler(404)
def e404(e): 
    return make_response("error", message="Endpoint resource route not found", code=404)

@app.errorhandler(405)
def e405(e): 
    return make_response("error", message="HTTP Method not allowed for this endpoint", code=405)

@app.errorhandler(500)
def e500(e): 
    app.logger.error(f"Internal critical crash handler caught: {e}")
    return make_response("error", message="Internal Server Error: Database or broker connection dropped", code=500)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)