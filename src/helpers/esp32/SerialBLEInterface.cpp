#include "SerialBLEInterface.h"
#include "esp_mac.h"
#if defined(EVENT_DRIVEN_LOOP)
  #include "esp_bt.h"

  // The light sleep profile blocks its main loop; BLE events resume it
  // (helpers/esp32/ESP32EventLoop.cpp).
  extern "C" void meshcore_wake_main_loop(void);
  #define BLE_WAKE_MAIN_LOOP() meshcore_wake_main_loop()
#else
  #define BLE_WAKE_MAIN_LOOP() ((void)0)
#endif

// See the following for generating UUIDs:
// https://www.uuidgenerator.net/

#define SERVICE_UUID           "6E400001-B5A3-F393-E0A9-E50E24DCCA9E" // UART service UUID
#define CHARACTERISTIC_UUID_RX "6E400002-B5A3-F393-E0A9-E50E24DCCA9E"
#define CHARACTERISTIC_UUID_TX "6E400003-B5A3-F393-E0A9-E50E24DCCA9E"

#define ADVERT_RESTART_DELAY  1000   // millis

#ifndef BLE_WRITE_MIN_INTERVAL
  #define BLE_WRITE_MIN_INTERVAL   60
#endif

// Sets the (slow) advertising interval when the build asks for one.
static void applyAdvertisingInterval(BLEAdvertising* adv) {
#if defined(BLE_ADV_INTERVAL_MIN) && defined(BLE_ADV_INTERVAL_MAX)
  adv->setMinInterval(BLE_ADV_INTERVAL_MIN);
  adv->setMaxInterval(BLE_ADV_INTERVAL_MAX);
#else
  (void)adv;
#endif
}

void SerialBLEInterface::begin(const char* prefix, char* name, uint32_t pin_code) {
  _pin_code = pin_code;

  if (strcmp(name, "@@MAC") == 0) {
    uint8_t addr[8];
    memset(addr, 0, sizeof(addr));
    esp_efuse_mac_get_default(addr);
    sprintf(name, "%02X%02X%02X%02X%02X%02X",    // modify (IN-OUT param)
          addr[5], addr[4], addr[3], addr[2], addr[1], addr[0]);
  }
  char dev_name[32+16];
  sprintf(dev_name, "%s%s", prefix, name);

#if defined(EVENT_DRIVEN_LOOP)
  // Only BLE is used: give the Classic BT controller memory back.
  (void)esp_bt_controller_mem_release(ESP_BT_MODE_CLASSIC_BT);
#endif

  // Create the BLE Device
  BLEDevice::init(dev_name);
#ifdef BLE_TX_POWER
  BLEDevice::setPower((esp_power_level_t)BLE_TX_POWER);
#endif
  BLEDevice::setSecurityCallbacks(this);
  BLEDevice::setMTU(MAX_FRAME_SIZE);

  BLESecurity  sec;
  sec.setStaticPIN(pin_code);
  sec.setAuthenticationMode(ESP_LE_AUTH_REQ_SC_MITM_BOND);

  //BLEDevice::setPower(ESP_PWR_LVL_N8);

  // Create the BLE Server
  pServer = BLEDevice::createServer();
  pServer->setCallbacks(this);

  // Create the BLE Service
  pService = pServer->createService(SERVICE_UUID);

  // Create a BLE Characteristic
  pTxCharacteristic = pService->createCharacteristic(CHARACTERISTIC_UUID_TX, BLECharacteristic::PROPERTY_READ | BLECharacteristic::PROPERTY_NOTIFY);
  pTxCharacteristic->setAccessPermissions(ESP_GATT_PERM_READ_ENC_MITM);
  pTxCharacteristic->addDescriptor(new BLE2902());

  BLECharacteristic * pRxCharacteristic = pService->createCharacteristic(CHARACTERISTIC_UUID_RX, BLECharacteristic::PROPERTY_WRITE);
  pRxCharacteristic->setAccessPermissions(ESP_GATT_PERM_WRITE_ENC_MITM);
  pRxCharacteristic->setCallbacks(this);

  pServer->getAdvertising()->addServiceUUID(SERVICE_UUID);

#if defined(EVENT_DRIVEN_LOOP) && defined(CONFIG_BT_CTRL_MODEM_SLEEP)
  // Let the BT controller use modem sleep when idle. Until it does, it holds an
  // ESP_PM_APB_FREQ_MAX lock, which pins the CPU clock and blocks automatic
  // light sleep.
  (void)esp_bt_sleep_enable();
#endif
}

// -------- BLESecurityCallbacks methods

uint32_t SerialBLEInterface::onPassKeyRequest() {
  BLE_DEBUG_PRINTLN("onPassKeyRequest()");
  return _pin_code;
}

void SerialBLEInterface::onPassKeyNotify(uint32_t pass_key) {
  BLE_DEBUG_PRINTLN("onPassKeyNotify(%u)", pass_key);
}

bool SerialBLEInterface::onConfirmPIN(uint32_t pass_key) {
  BLE_DEBUG_PRINTLN("onConfirmPIN(%u)", pass_key);
  return true;
}

bool SerialBLEInterface::onSecurityRequest() {
  BLE_DEBUG_PRINTLN("onSecurityRequest()");
  return true;  // allow
}

void SerialBLEInterface::onAuthenticationComplete(esp_ble_auth_cmpl_t cmpl) {
  if (cmpl.success) {
    BLE_DEBUG_PRINTLN(" - SecurityCallback - Authentication Success");
    deviceConnected = true;
#if defined(BLE_REQUEST_CONN_PARAMS)
    if (_conn_params_pending) {
      pServer->updateConnParams(_pending_bda, BLE_CONN_INTERVAL_MIN, BLE_CONN_INTERVAL_MAX,
                                BLE_CONN_LATENCY, BLE_CONN_TIMEOUT);
      _conn_params_pending = false;
    }
#endif
    BLE_WAKE_MAIN_LOOP();
  } else {
    BLE_DEBUG_PRINTLN(" - SecurityCallback - Authentication Failure*");
#if defined(BLE_REQUEST_CONN_PARAMS)
    _conn_params_pending = false;
#endif

    //pServer->removePeerDevice(pServer->getConnId(), true);
    pServer->disconnect(pServer->getConnId());
    adv_restart_time = millis() + ADVERT_RESTART_DELAY;
  }
}

// -------- BLEServerCallbacks methods

void SerialBLEInterface::onConnect(BLEServer* pServer) {
}

void SerialBLEInterface::onConnect(BLEServer* pServer, esp_ble_gatts_cb_param_t *param) {
  BLE_DEBUG_PRINTLN("onConnect(), conn_id=%d, mtu=%d", param->connect.conn_id, pServer->getPeerMTU(param->connect.conn_id));
  last_conn_id = param->connect.conn_id;
#if defined(BLE_REQUEST_CONN_PARAMS)
  memcpy(_pending_bda, param->connect.remote_bda, sizeof(_pending_bda));
  _conn_params_pending = true;
#endif
}

void SerialBLEInterface::onMtuChanged(BLEServer* pServer, esp_ble_gatts_cb_param_t* param) {
  BLE_DEBUG_PRINTLN("onMtuChanged(), mtu=%d", pServer->getPeerMTU(param->mtu.conn_id));
}

void SerialBLEInterface::onDisconnect(BLEServer* pServer) {
  BLE_DEBUG_PRINTLN("onDisconnect()");
  deviceConnected = false;
#if defined(BLE_REQUEST_CONN_PARAMS)
  _conn_params_pending = false;
#endif
  if (_isEnabled) {
    adv_restart_time = millis() + ADVERT_RESTART_DELAY;
  }
  BLE_WAKE_MAIN_LOOP();   // so advertising restarts on time
}

// -------- BLECharacteristicCallbacks methods

void SerialBLEInterface::onWrite(BLECharacteristic* pCharacteristic, esp_ble_gatts_cb_param_t* param) {
  uint8_t* rxValue = pCharacteristic->getData();
  int len = pCharacteristic->getLength();

  if (len > MAX_FRAME_SIZE) {
    BLE_DEBUG_PRINTLN("ERROR: onWrite(), frame too big, len=%d", len);
  } else {
    Frame frame = {};
    frame.len = len;
    memcpy(frame.buf, rxValue, len);

    if (xQueueSend(recv_queue, &frame, 0) != pdTRUE) {
      BLE_DEBUG_PRINTLN("ERROR: onWrite(), recv_queue is full!");
    }
  }
  BLE_WAKE_MAIN_LOOP();   // handle the frame now, not at the idle timeout
}

// ---------- public methods

void SerialBLEInterface::clearBuffers() {
  xQueueReset(recv_queue);
  send_queue_len = 0;
}

void SerialBLEInterface::enable() { 
  if (_isEnabled) return;

  _isEnabled = true;
  clearBuffers();

  // Start the service
  pService->start();

  // Start advertising

  //pServer->getAdvertising()->setMinInterval(500);
  //pServer->getAdvertising()->setMaxInterval(1000);

#if defined(BLE_ADAPTIVE_ADVERTISING)
  startAdvertising(true);
#else
  applyAdvertisingInterval(pServer->getAdvertising());
  pServer->getAdvertising()->start();
#endif
  adv_restart_time = 0;
}

#if defined(BLE_ADAPTIVE_ADVERTISING)
void SerialBLEInterface::startAdvertising(bool fast) {
  BLEAdvertising* adv = pServer->getAdvertising();
  adv->stop();
  if (fast) {
    adv->setMinInterval(BLE_ADV_FAST_INTERVAL_MIN);
    adv->setMaxInterval(BLE_ADV_FAST_INTERVAL_MAX);
    adv_fast_until = millis() + BLE_ADV_FAST_DURATION_MS;
    if (adv_fast_until == 0) adv_fast_until = 1;  // 0 is the "not fast" sentinel
  } else {
    applyAdvertisingInterval(adv);
    adv_fast_until = 0;
  }
  adv->start();
}
#endif

void SerialBLEInterface::disable() {
  _isEnabled = false;

  BLE_DEBUG_PRINTLN("SerialBLEInterface::disable");

  pServer->getAdvertising()->stop();
  pServer->disconnect(last_conn_id);
  pService->stop();
  oldDeviceConnected = deviceConnected = false;
  adv_restart_time = 0;
#if defined(BLE_ADAPTIVE_ADVERTISING)
  adv_fast_until = 0;
#endif
}

size_t SerialBLEInterface::writeFrame(const uint8_t src[], size_t len) {
  if (len > MAX_FRAME_SIZE) {
    BLE_DEBUG_PRINTLN("writeFrame(), frame too big, len=%d", len);
    return 0;
  }

  if (deviceConnected && len > 0) {
    if (send_queue_len >= FRAME_QUEUE_SIZE) {
      BLE_DEBUG_PRINTLN("writeFrame(), send_queue is full!");
      return 0;
    }

    send_queue[send_queue_len].len = len;  // add to send queue
    memcpy(send_queue[send_queue_len].buf, src, len);
    send_queue_len++;

    return len;
  }
  return 0;
}

bool SerialBLEInterface::isWriteBusy() const {
  return millis() < _last_write + BLE_WRITE_MIN_INTERVAL;   // still too soon to start another write?
}

size_t SerialBLEInterface::checkRecvFrame(uint8_t dest[]) {
  if (send_queue_len > 0   // first, check send queue
    && millis() >= _last_write + BLE_WRITE_MIN_INTERVAL    // space the writes apart
  ) {
    _last_write = millis();
    pTxCharacteristic->setValue(send_queue[0].buf, send_queue[0].len);
    pTxCharacteristic->notify();

    BLE_DEBUG_PRINTLN("writeBytes: sz=%d, hdr=%d", (uint32_t)send_queue[0].len, (uint32_t) send_queue[0].buf[0]);

    send_queue_len--;
    for (int i = 0; i < send_queue_len; i++) {   // delete top item from queue
      send_queue[i] = send_queue[i + 1];
    }
  }

  Frame frame;
  if (xQueueReceive(recv_queue, &frame, 0) == pdTRUE) {
    memcpy(dest, frame.buf, frame.len);
    BLE_DEBUG_PRINTLN("readBytes: sz=%d, hdr=%d", (uint32_t) frame.len, (uint32_t) dest[0]);
    return frame.len;
  }

  if (deviceConnected != oldDeviceConnected) {
    if (!deviceConnected) {    // disconnecting
      clearBuffers();

      BLE_DEBUG_PRINTLN("SerialBLEInterface -> disconnecting...");

      //pServer->getAdvertising()->setMinInterval(500);
      //pServer->getAdvertising()->setMaxInterval(1000);

      adv_restart_time = millis() + ADVERT_RESTART_DELAY;
    } else {
      BLE_DEBUG_PRINTLN("SerialBLEInterface -> stopping advertising");
      BLE_DEBUG_PRINTLN("SerialBLEInterface -> connecting...");
      // connecting
      // do stuff here on connecting
      pServer->getAdvertising()->stop();
      adv_restart_time = 0;
    }
    oldDeviceConnected = deviceConnected;
  }

  if (adv_restart_time && millis() >= adv_restart_time) {
    if (pServer->getConnectedCount() == 0) {
      BLE_DEBUG_PRINTLN("SerialBLEInterface -> re-starting advertising");
#if defined(BLE_ADAPTIVE_ADVERTISING)
      startAdvertising(true);   // fast again, for a quick reconnect
#else
      pServer->getAdvertising()->start();  // re-Start advertising
#endif
    }
    adv_restart_time = 0;
  }

#if defined(BLE_ADAPTIVE_ADVERTISING)
  // fast -> slow once the fast window has elapsed
  if (adv_fast_until != 0 && (int32_t)(millis() - adv_fast_until) >= 0) {
    if (_isEnabled && pServer->getConnectedCount() == 0) {
      BLE_DEBUG_PRINTLN("SerialBLEInterface -> advertising fast->slow");
      startAdvertising(false);
    } else {
      adv_fast_until = 0;
    }
  }
#endif
  return 0;
}

bool SerialBLEInterface::isConnected() const {
  return deviceConnected;  //pServer != NULL && pServer->getConnectedCount() > 0;
}
