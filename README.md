# IoT Smart Warehouse Lighting

Hệ thống giám sát và điều khiển chiếu sáng kho hàng theo 3 khu vực
dùng ESP32 + cảm biến PIR + MQTT + Node-RED Dashboard.

## Thành phần
- ESP32 (mô phỏng trên Wokwi): https://wokwi.com/projects/476126405485005825
- MQTT Broker: broker.hivemq.com
- Node-RED:http://localhost:1880/#flow/8b4f48e5228fce2e
- Dashboard:http://localhost:1880/dashboard-nguyen/warehouse

## Topic MQTT
- `huit/iot/nhom02/de45/zone/+/state` – trạng thái từng zone
- `huit/iot/nhom02/de45/device/status` – ONLINE/OFFLINE

## Cách chạy
1. Mở project Wokwi và nhấn Run
2. Import `node-red/flows.json` vào Node-RED
3. Deploy và mở `http://localhost:1880/dashboard-nguyen/warehouse`