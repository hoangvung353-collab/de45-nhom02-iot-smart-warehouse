/*
  =====================================================================
  Đề tài 45 - Hệ thống chiếu sáng kho theo khu vực xe nâng - Nhóm 02
  Firmware ESP32 V4 - SV1 (Sensing/Embedded + MQTT client phía ESP32)
  ESP32 DevKit V1, Arduino framework, thư viện PubSubClient

  Phân tầng theo Excel đề tài 45:
    Tầng 1 Sensing/Output : 3 PIR + 3 LED 
    Tầng 2 Network        : ESP32 + Wi-Fi + MQTT client 
    Tầng 3 Middleware     : MQTT Broker + Node-RED 
    Tầng 4 Application    : Dashboard 

  Mỗi Zone chạy state machine riêng:
    ZONE_IDLE   : LED tắt, chờ chuyển động
    ZONE_MOTION : PIR đang HIGH (đã debounce 50 ms), LED sáng
    ZONE_HOLD   : PIR đã LOW, LED vẫn sáng, đếm timeout 5000 ms

  AUTO / MANUAL (lệnh qua MQTT, áp dụng cho từng Zone và cho all/cmd):
    ON     -> MANUAL, bật đèn          OFF  -> MANUAL, tắt đèn
    MANUAL -> MANUAL, GIỮ NGUYÊN đèn   AUTO -> về AUTO, đồng bộ PIR/LED/timer
    - MANUAL giữ đến khi nhận lệnh AUTO hoặc mất Wi-Fi/MQTT (fallback về AUTO).
    - Trong MANUAL, PIR vẫn được đọc (motion vẫn cập nhật/publish) nhưng KHÔNG
      đổi mode và KHÔNG bật/tắt LED. PIR không còn tự đưa MANUAL về AUTO.

  MQTT (prefix huit/iot/nhom02/de45/):
    publish  zone/1..3/state   JSON {"zone","motion","led","mode"}  (không retained)
    subscribe zone/1..3/cmd, all/cmd   payload "ON"|"OFF"|"MANUAL"|"AUTO" (không retained)
    device/status  ONLINE/OFFLINE (retained) + Last Will OFFLINE QoS 1

  Không dùng delay(): mọi thời gian dùng millis(); PIR luôn được xử lý trước,
  mạng xử lý sau nên mất Wi-Fi/MQTT không làm dừng điều khiển cục bộ.
  =====================================================================
*/
#include <Arduino.h>
#include <WiFi.h>
#include <PubSubClient.h>   // Thư viện: "PubSubClient" (Nick O'Leary)
#include <stdarg.h>
#include <string.h>
#include <ctype.h>

// =====================================================================
//  KHU VỰC CẤU HÌNH - sửa tại đây khi đổi Wi-Fi / Broker / Topic
// =====================================================================
#define WIFI_SSID   "Wokwi-GUEST"
#define WIFI_PASS   ""
#define WIFI_CHANNEL 6              // 6 giúp Wokwi nối nhanh; đặt 0 nếu dùng mạng thật

#define MQTT_HOST   "broker.hivemq.com"   // Broker thử nghiệm (public, KHÔNG riêng tư)
#define MQTT_PORT   1883
// Client ID CỐ ĐỊNH, duy nhất cho thiết bị (khác Client ID của Node-RED).
// Phải cố định khi dùng LWT: sau khi ESP32 reset, broker "chiếm phiên" cũ ngay,
// tránh bản tin LWT của phiên cũ bắn OFFLINE trễ sau khi ESP32 đã ONLINE lại.
// LƯU Ý: chỉ chạy MỘT ESP32/Wokwi tại một thời điểm, nếu không hai bên ngắt nhau.
#define MQTT_CLIENT_ID "huit-nhom02-de45-esp32"

#define TOPIC_PREFIX "huit/iot/nhom02/de45/"
#define TOPIC_ALL_CMD            TOPIC_PREFIX "all/cmd"
#define TOPIC_STATUS             TOPIC_PREFIX "device/status"   // availability (retained)
#define STATUS_ONLINE            "ONLINE"
#define STATUS_OFFLINE           "OFFLINE"
#define ZONE_STATE_TOPIC(n)      TOPIC_PREFIX "zone/" #n "/state"
#define ZONE_CMD_TOPIC(n)        TOPIC_PREFIX "zone/" #n "/cmd"

// ---- Thời gian (ms) ----
const unsigned long TIMEOUT_MS        = 5000;   // Tắt LED sau 5 s kể từ khi PIR về LOW (V2)
const unsigned long DEBOUNCE_MS       = 50;     // Lọc PIR (V2)
const unsigned long WIFI_RETRY_MS     = 10000;  // Chu kỳ thử lại Wi-Fi
const unsigned long MQTT_RETRY_MIN_MS = 5000;   // Chu kỳ thử lại MQTT ban đầu
const unsigned long MQTT_RETRY_MAX_MS = 30000;  // Backoff tối đa khi broker không phản hồi
const unsigned long PUBLISH_RETRY_MS  = 1000;   // Nghỉ giữa các lần publish thất bại
const uint16_t      MQTT_SOCKET_TIMEOUT_S = 2;  // Timeout chờ CONNACK/đọc socket (giây)
const uint16_t      MQTT_KEEPALIVE_S      = 15; // Broker phát LWT sau ~1.5 x keepalive nếu im lặng

// =====================================================================
//  KIỂU DỮ LIỆU
// =====================================================================
enum ZoneState   : uint8_t { ZONE_IDLE, ZONE_MOTION, ZONE_HOLD };  // state machine V2
enum ControlMode : uint8_t { MODE_AUTO, MODE_MANUAL };             // mới ở Tuần 4
enum Command     : int8_t   { CMD_INVALID = -1, CMD_ON, CMD_OFF, CMD_MANUAL, CMD_AUTO };  // payload lệnh

struct Zone {
  uint8_t       id;             // 1..3, dùng trong JSON
  const char*   name;           // Tên hiển thị trong log
  uint8_t       pirPin;         // Chân PIR (input)
  uint8_t       ledPin;         // Chân LED (output)
  const char*   stateTopic;     // Topic publish trạng thái
  const char*   cmdTopic;       // Topic nhận lệnh
  ZoneState     state;          // Trạng thái AUTO (chỉ có ý nghĩa khi mode = AUTO)
  ControlMode   mode;           // AUTO hoặc MANUAL
  bool          ledOn;          // Trạng thái LED thực tế
  bool          rawPir;         // PIR đọc thô lần gần nhất
  bool          stablePir;      // PIR đã lọc debounce (= "motion")
  bool          prevPir;        // stablePir của vòng lặp trước (để phát hiện motion đổi -> publish)
  unsigned long rawChangedAt;   // Thời điểm rawPir đổi giá trị
  unsigned long lowSince;       // Mốc bắt đầu timeout (PIR HIGH -> LOW)
  bool          publishPending; // Có thay đổi chưa publish lên MQTT
};

Zone zones[] = {
  { 1, "Zone 1", 13, 23, ZONE_STATE_TOPIC(1), ZONE_CMD_TOPIC(1), ZONE_IDLE, MODE_AUTO, false, false, false, false, 0, 0, false },
  { 2, "Zone 2", 27, 22, ZONE_STATE_TOPIC(2), ZONE_CMD_TOPIC(2), ZONE_IDLE, MODE_AUTO, false, false, false, false, 0, 0, false },
  { 3, "Zone 3", 14, 21, ZONE_STATE_TOPIC(3), ZONE_CMD_TOPIC(3), ZONE_IDLE, MODE_AUTO, false, false, false, false, 0, 0, false }
};
const uint8_t NUM_ZONES = sizeof(zones) / sizeof(zones[0]);

// ---- Đối tượng và biến mạng ----
WiFiClient   wifiClient;
PubSubClient mqttClient(wifiClient);

bool          wifiWasUp       = false;
bool          mqttWasUp       = false;
unsigned long lastWifiAttempt = 0;
unsigned long lastMqttAttempt = 0;
unsigned long mqttRetryMs     = MQTT_RETRY_MIN_MS;
bool          publishFailed   = false;
unsigned long lastPublishFail = 0;

// =====================================================================
//  LOG
// =====================================================================
// Log theo Zone: [thời gian ms] [Zone x] nội dung (giống V2)
void logEvent(const Zone &z, unsigned long now, const char* msg) {
  Serial.printf("[%lu ms] [%s] %s\n", now, z.name, msg);
}

// Log mạng có định dạng printf
void logNet(const char* fmt, ...) {
  char buf[160];
  va_list ap;
  va_start(ap, fmt);
  vsnprintf(buf, sizeof(buf), fmt, ap);
  va_end(ap);
  Serial.printf("[%lu ms] %s\n", millis(), buf);
}

// =====================================================================
//  ĐIỀU KHIỂN LED / CHẾ ĐỘ (mọi thay đổi đều đánh dấu cần publish)
// =====================================================================
void setLed(Zone &z, bool on) {
  if (z.ledOn != on) {
    z.ledOn = on;
    z.publishPending = true;
  }
  digitalWrite(z.ledPin, on ? HIGH : LOW);
}

void setMode(Zone &z, ControlMode m) {
  if (z.mode != m) {
    z.mode = m;
    z.publishPending = true;
  }
}

// Đưa Zone về AUTO và ĐỒNG BỘ state/timer/LED theo thực tế, tránh bật/tắt bất ngờ:
//   PIR HIGH            -> MOTION, LED ON
//   PIR LOW, LED đang ON -> HOLD, bắt đầu đếm timeout 5 s từ bây giờ (LED giữ nguyên)
//   PIR LOW, LED đang OFF-> IDLE
void enterAuto(Zone &z, unsigned long now, const char* reason) {
  setMode(z, MODE_AUTO);
  if (z.stablePir) {
    z.state = ZONE_MOTION;
    setLed(z, true);
  } else if (z.ledOn) {
    z.state = ZONE_HOLD;
    z.lowSince = now;
  } else {
    z.state = ZONE_IDLE;
  }
  Serial.printf("[%lu ms] [%s] %s -> AUTO (PIR=%s, LED=%s)\n", now, z.name, reason,
                z.stablePir ? "HIGH" : "LOW", z.ledOn ? "ON" : "OFF");
}

// =====================================================================
//  XỬ LÝ PIR + STATE MACHINE (V2, thêm nhánh MANUAL)
// =====================================================================
// Đọc PIR có lọc debounce (non-blocking) - nguyên bản V2
bool readStablePir(Zone &z, unsigned long now) {
  bool raw = (digitalRead(z.pirPin) == HIGH);

  if (raw != z.rawPir) {
    z.rawPir = raw;
    z.rawChangedAt = now;
  }
  if (raw != z.stablePir && (now - z.rawChangedAt >= DEBOUNCE_MS)) {
    z.stablePir = raw;
  }
  return z.stablePir;
}

void updateZone(Zone &z, unsigned long now) {
  bool pir = readStablePir(z, now);
  if (pir != z.prevPir) z.publishPending = true;   // "motion" thay đổi -> publish (cả khi MANUAL)
  z.prevPir = pir;

  // ---- MANUAL: PIR vẫn được đọc/cập nhật motion nhưng KHÔNG đổi mode, KHÔNG bật/tắt LED.
  //      Chỉ lệnh AUTO hoặc mất kết nối (fallback) mới đưa Zone về AUTO. ----
  if (z.mode == MODE_MANUAL) return;

  // ---- AUTO: state machine V2 giữ nguyên ----
  switch (z.state) {

    case ZONE_IDLE:
      if (pir) {
        z.state = ZONE_MOTION;
        setLed(z, true);
        logEvent(z, now, "Motion detected -> LED ON");
      }
      break;

    case ZONE_MOTION:
      if (!pir) {
        z.state = ZONE_HOLD;
        z.lowSince = now;
        logEvent(z, now, "PIR LOW -> timeout started, LED stays ON");
      }
      break;

    case ZONE_HOLD:
      if (pir) {
        z.state = ZONE_MOTION;
        logEvent(z, now, "Motion again -> timer reset, LED stays ON");
      } else if (now - z.lowSince >= TIMEOUT_MS) {
        z.state = ZONE_IDLE;
        setLed(z, false);
        logEvent(z, now, "Timeout -> LED OFF");
      }
      break;
  }
}

// =====================================================================
//  NHẬN LỆNH MQTT
// =====================================================================
// So khớp CHÍNH XÁC (chữ in hoa): ON, OFF, MANUAL, AUTO; khác -> CMD_INVALID
Command parseCommand(const char* msg) {
  if (strcmp(msg, "ON") == 0)     return CMD_ON;
  if (strcmp(msg, "OFF") == 0)    return CMD_OFF;
  if (strcmp(msg, "MANUAL") == 0) return CMD_MANUAL;
  if (strcmp(msg, "AUTO") == 0)   return CMD_AUTO;
  return CMD_INVALID;
}

const char* commandName(Command c) {
  switch (c) {
    case CMD_ON:     return "ON";
    case CMD_OFF:    return "OFF";
    case CMD_MANUAL: return "MANUAL";
    case CMD_AUTO:   return "AUTO";
    default:         return "?";
  }
}

// Thực hiện 1 lệnh hợp lệ cho 1 Zone (mỗi Zone xử lý độc lập):
//   ON / OFF -> MANUAL + đặt LED          MANUAL -> MANUAL, giữ nguyên LED
//   AUTO     -> về AUTO, đồng bộ theo PIR đã debounce / LED / timer (enterAuto)
//              Nếu Zone đã ở AUTO thì giữ nguyên state và timer (không kéo dài đèn).
void applyRemoteCommand(Zone &z, Command cmd, unsigned long now) {
  switch (cmd) {
    case CMD_ON:
    case CMD_OFF:
      setMode(z, MODE_MANUAL);
      setLed(z, cmd == CMD_ON);
      break;
    case CMD_MANUAL:
      setMode(z, MODE_MANUAL);          // chỉ đổi mode; LED giữ nguyên
      break;
    case CMD_AUTO:
      if (z.mode == MODE_MANUAL) enterAuto(z, now, "CMD AUTO");
      break;
    default:
      return;
  }
  z.publishPending = true;   // luôn publish lại trạng thái để xác nhận lệnh
  Serial.printf("[%lu ms] [%s] CMD %s executed -> %s, LED %s\n", now, z.name, commandName(cmd),
                z.mode == MODE_AUTO ? "AUTO" : "MANUAL", z.ledOn ? "ON" : "OFF");
}

// Callback của PubSubClient: chỉ cập nhật biến, KHÔNG publish tại đây
void onMqttMessage(char* topic, byte* payload, unsigned int length) {
  unsigned long now = millis();

  // 1) Cắt khoảng trắng/xuống dòng hai đầu, chép vào bộ đệm cố định
  unsigned int start = 0, end = length;
  while (start < end && isspace(payload[start])) start++;
  while (end > start && isspace(payload[end - 1])) end--;
  unsigned int n = end - start;

  char msg[16];
  if (n >= sizeof(msg)) {
    logNet("[MQTT] RX %s : payload too long (%u bytes) -> ignored", topic, length);
    return;
  }
  memcpy(msg, payload + start, n);
  msg[n] = '\0';
  for (unsigned int i = 0; i < n; i++) {          // ký tự lạ -> '?' để log an toàn
    if (msg[i] < 32 || msg[i] > 126) msg[i] = '?';
  }
  logNet("[MQTT] RX %s : \"%s\"", topic, msg);

  Command cmd = parseCommand(msg);

  // 2) Lệnh toàn hệ thống
  if (strcmp(topic, TOPIC_ALL_CMD) == 0) {
    if (cmd == CMD_INVALID) { logNet("[MQTT] Invalid payload for ALL -> ignored"); return; }
    logNet("[MQTT] ALL %s -> applying to 3 zones", commandName(cmd));
    for (uint8_t i = 0; i < NUM_ZONES; i++) applyRemoteCommand(zones[i], cmd, now);
    return;
  }

  // 3) Lệnh từng Zone: ánh xạ topic -> Zone
  for (uint8_t i = 0; i < NUM_ZONES; i++) {
    if (strcmp(topic, zones[i].cmdTopic) == 0) {
      if (cmd == CMD_INVALID) { logNet("[%s] Invalid payload -> ignored", zones[i].name); return; }
      applyRemoteCommand(zones[i], cmd, now);
      return;
    }
  }
  logNet("[MQTT] Unknown topic -> ignored");
}

// =====================================================================
//  PUBLISH TRẠNG THÁI
// =====================================================================
bool publishZoneState(Zone &z, unsigned long now) {
  char buf[96];
  int n = snprintf(buf, sizeof(buf), "{\"zone\":%u,\"motion\":%s,\"led\":%s,\"mode\":\"%s\"}",
                   (unsigned)z.id,
                   z.stablePir ? "true" : "false",
                   z.ledOn ? "true" : "false",
                   z.mode == MODE_AUTO ? "AUTO" : "MANUAL");
  if (n <= 0 || n >= (int)sizeof(buf)) {
    logNet("[MQTT] Payload build error for %s", z.name);
    return false;
  }
  bool ok = mqttClient.publish(z.stateTopic, buf);
  Serial.printf("[%lu ms] [MQTT] TX %s : %s %s\n", now, z.stateTopic, buf, ok ? "" : "(FAILED)");
  return ok;
}

// Chỉ publish Zone nào có thay đổi (không publish liên tục)
void publishPendingStates(unsigned long now) {
  if (publishFailed && (now - lastPublishFail < PUBLISH_RETRY_MS)) return;
  for (uint8_t i = 0; i < NUM_ZONES; i++) {
    if (!zones[i].publishPending) continue;
    if (publishZoneState(zones[i], now)) {
      zones[i].publishPending = false;
      publishFailed = false;
    } else {
      publishFailed = true;
      lastPublishFail = now;
      break;
    }
  }
}

// Mất MQTT hoặc Wi-Fi: mọi Zone MANUAL về AUTO để điều khiển cục bộ tiếp tục
void handleMqttLost(unsigned long now, const char* reason) {
  mqttWasUp = false;

  // Mất kết nối bất thường: KHÔNG publish OFFLINE và KHÔNG gọi mqttClient.disconnect()
  // (MQTT DISCONNECT sạch khiến broker hủy LWT). Chỉ đóng TCP bên dưới để Broker thấy
  // kết nối đứt bất thường và có thể phát LWT OFFLINE (thời điểm phụ thuộc broker/keepalive).
  wifiClient.stop();

  mqttRetryMs = MQTT_RETRY_MIN_MS;
  lastMqttAttempt = now;

  logNet("[MQTT] Disconnected (%s) -> zones return to local AUTO control", reason);

  for (uint8_t i = 0; i < NUM_ZONES; i++) {
    if (zones[i].mode == MODE_MANUAL) {
      enterAuto(zones[i], now, "Link lost");
    }
  }
}

// Subscribe 1 topic và ghi log kết quả.
// LƯU Ý: subscribe() của PubSubClient chỉ cho biết gói SUBSCRIBE đã ghi ra socket;
// thư viện không báo SUBACK, nên "sent" KHÔNG có nghĩa broker đã xác nhận.
bool subscribeTopic(const char* topic) {
  bool ok = mqttClient.subscribe(topic);
  logNet("[MQTT] Subscribe %s : %s", topic, ok ? "sent (SUBACK not verified)" : "FAILED (write error)");
  return ok;
}

// Tăng chu kỳ thử lại sau một lần kết nối thất bại
void backoffMqttRetry() {
  mqttRetryMs = (mqttRetryMs * 2 > MQTT_RETRY_MAX_MS) ? MQTT_RETRY_MAX_MS : mqttRetryMs * 2;
}

// GIỚI HẠN: connect() của PubSubClient CÓ THỂ CHẶN loop() tối đa vài giây
// (DNS + TCP connect + chờ CONNACK). CONNACK bị giới hạn 2 s bằng setSocketTimeout();
// TCP connect dùng timeout mặc định của core (chưa đo); backoff giảm tần suất thử.
void tryMqttConnect() {
  logNet("[MQTT] Connecting to %s:%d as %s ...", MQTT_HOST, MQTT_PORT, MQTT_CLIENT_ID);
  unsigned long t0 = millis();
  // Last Will: nếu ESP32 mất kết nối bất ngờ, BROKER tự phát OFFLINE (QoS1, retained)
  bool ok = mqttClient.connect(MQTT_CLIENT_ID, TOPIC_STATUS, 1, true, STATUS_OFFLINE);
  unsigned long took = millis() - t0;
  lastMqttAttempt = millis();   // tính chu kỳ retry từ lúc kết thúc lần thử

  if (!ok) {
    logNet("[MQTT] Connect FAILED rc=%d (took %lu ms), retry in %lu ms",
           mqttClient.state(), took, mqttRetryMs);
    backoffMqttRetry();
    return;
  }
  logNet("[MQTT] Connected (took %lu ms), LWT %s -> %s (retained)", took, TOPIC_STATUS, STATUS_OFFLINE);

  // Subscribe lại ĐỦ 4 topic mỗi lần kết nối; thiếu topic nào thì bỏ kết nối và thử lại,
  // không công bố ONLINE khi thiết bị chưa nhận được lệnh.
  bool subOk = subscribeTopic(TOPIC_ALL_CMD);
  for (uint8_t i = 0; i < NUM_ZONES; i++) {
    subOk = subscribeTopic(zones[i].cmdTopic) && subOk;
  }
  if (!subOk) {
    logNet("[MQTT] Subscribe incomplete -> dropping connection, retry in %lu ms", mqttRetryMs);

    // Thiết bị chưa sẵn sàng nhận lệnh nên không được để ONLINE cũ còn lưu trên broker:
    // gửi được OFFLINE retained thì ngắt MQTT sạch; không gửi được thì đóng TCP để broker phát LWT.
    bool offline = mqttClient.publish(TOPIC_STATUS, STATUS_OFFLINE, true);
    logNet("[MQTT] Status OFFLINE publish: %s", offline ? "OK" : "FAILED");

    if (offline) {
      mqttClient.disconnect();
    } else {
      wifiClient.stop();
    }

    mqttWasUp = false;
    lastMqttAttempt = millis();
    backoffMqttRetry();
    return;
  }

  // Chỉ công nhận MQTT hoạt động sau khi publish ONLINE thành công
  // (publish() chỉ xác nhận đã ghi ra socket, chưa phải broker đã nhận).
  bool online = mqttClient.publish(TOPIC_STATUS, STATUS_ONLINE, true);
  logNet("[MQTT] Status %s published (retained): %s", STATUS_ONLINE, online ? "OK" : "FAILED");

  if (!online) {
    logNet("[MQTT] ONLINE publish failed -> dropping connection");

    mqttWasUp = false;
    wifiClient.stop();            // đóng TCP bất thường để broker phát LWT

    lastMqttAttempt = millis();
    backoffMqttRetry();
    return;
  }

  mqttWasUp = true;
  mqttRetryMs = MQTT_RETRY_MIN_MS;

  for (uint8_t i = 0; i < NUM_ZONES; i++) {
    zones[i].publishPending = true;   // publish trạng thái hiện tại cả 3 Zone sau (re)connect
  }
}

void networkService(unsigned long now) {
  // ---- Wi-Fi ----
  if (WiFi.status() != WL_CONNECTED) {
    if (wifiWasUp) { wifiWasUp = false; logNet("[WiFi] Disconnected"); }
    if (mqttWasUp) handleMqttLost(now, "Wi-Fi lost");
    if (now - lastWifiAttempt >= WIFI_RETRY_MS) {
      lastWifiAttempt = now;
      logNet("[WiFi] Reconnecting to %s ...", WIFI_SSID);
      WiFi.disconnect();
      WiFi.begin(WIFI_SSID, WIFI_PASS, WIFI_CHANNEL);   // không chặn
    }
    return;   // Chỉ thử MQTT khi Wi-Fi đã lên
  }
  if (!wifiWasUp) {
    wifiWasUp = true;
    logNet("[WiFi] Connected, IP=%s", WiFi.localIP().toString().c_str());
    lastMqttAttempt = now - mqttRetryMs;   // thử MQTT ngay lần đầu
  }

  // ---- MQTT ----
  if (mqttClient.connected()) mqttClient.loop();
  if (mqttClient.connected()) {
    publishPendingStates(now);
    return;
  }
  if (mqttWasUp) handleMqttLost(now, "broker connection closed");
  if (now - lastMqttAttempt >= mqttRetryMs) tryMqttConnect();
}

// =====================================================================
//  SETUP / LOOP
// =====================================================================
void setup() {
  Serial.begin(115200);

  for (uint8_t i = 0; i < NUM_ZONES; i++) {
    pinMode(zones[i].pirPin, INPUT);
    pinMode(zones[i].ledPin, OUTPUT);
    setLed(zones[i], false);
  }

  Serial.println("=== Warehouse Lighting V4 (Wi-Fi + MQTT + LWT) - 3 Zone ===");
  Serial.printf("Timeout = %lu ms, Debounce = %lu ms\n", TIMEOUT_MS, DEBOUNCE_MS);

  WiFi.mode(WIFI_STA);
  // Không đặt timeout kết nối TCP cho WiFiClient (wifiClient.setTimeout() không phải API đó).
  // Chưa xác định được core có setConnectionTimeout() nên không thêm; dùng timeout mặc định.
  mqttClient.setServer(MQTT_HOST, MQTT_PORT);
  mqttClient.setCallback(onMqttMessage);
  mqttClient.setSocketTimeout(MQTT_SOCKET_TIMEOUT_S);
  mqttClient.setKeepAlive(MQTT_KEEPALIVE_S);
  if (!mqttClient.setBufferSize(256)) {           // đủ cho topic + JSON (~60 byte)
    logNet("[MQTT] WARNING: setBufferSize(256) failed");
  }

  lastWifiAttempt = millis();
  logNet("[WiFi] Connecting to %s ...", WIFI_SSID);
  WiFi.begin(WIFI_SSID, WIFI_PASS, WIFI_CHANNEL); // không chặn: loop() chạy ngay
}

void loop() {
  unsigned long now = millis();

  // 1) CẢM BIẾN LUÔN ĐƯỢC XỬ LÝ TRƯỚC, bất kể mạng
  for (uint8_t i = 0; i < NUM_ZONES; i++) {
    updateZone(zones[i], now);
  }

  // 2) Mạng chạy sau; mất mạng không làm dừng bước 1
  networkService(now);
}
