#pragma once

#include "../BaseSerialInterface.h"
#include <BLEDevice.h>
#include <BLEServer.h>
#include <BLEUtils.h>
#include <BLE2902.h>
#include <freertos/FreeRTOS.h>
#include <freertos/queue.h>

// Low-power options, all opt-in from the build flags; without them the interface
// behaves as before (stack default TX power, advertising and connection parameters).
//   BLE_TX_POWER                      esp_power_level_t for advertising and connections
//   BLE_ADV_INTERVAL_MIN/MAX          advertising interval, units of 0.625 ms
//   BLE_ADV_FAST_INTERVAL_MIN/MAX +   adaptive advertising: the fast interval for
//   BLE_ADV_FAST_DURATION_MS          that long after enable/disconnect, then the one above
//   BLE_CONN_INTERVAL_MIN/MAX         connection interval asked of the central once it is
//   (BLE_CONN_LATENCY, _TIMEOUT)      authenticated, units of 1.25 ms (timeout: 10 ms)
//   BLE_WRITE_MIN_INTERVAL            ms between two notifications (default 60)
//   BLE_FRAME_QUEUE_SIZE              frames buffered each way (default 4)
#if defined(BLE_ADV_FAST_INTERVAL_MIN) && defined(BLE_ADV_FAST_INTERVAL_MAX) && defined(BLE_ADV_FAST_DURATION_MS)
  #if !defined(BLE_ADV_INTERVAL_MIN) || !defined(BLE_ADV_INTERVAL_MAX)
    #error "adaptive BLE advertising also needs BLE_ADV_INTERVAL_MIN/MAX (the slow interval)"
  #endif
  #define BLE_ADAPTIVE_ADVERTISING 1
#endif
#if defined(BLE_CONN_INTERVAL_MIN) && defined(BLE_CONN_INTERVAL_MAX)
  #define BLE_REQUEST_CONN_PARAMS 1
  #ifndef BLE_CONN_LATENCY
    #define BLE_CONN_LATENCY 0
  #endif
  #ifndef BLE_CONN_TIMEOUT
    #define BLE_CONN_TIMEOUT 600   // 6s
  #endif
#endif
#ifndef BLE_FRAME_QUEUE_SIZE
  #define BLE_FRAME_QUEUE_SIZE 4
#endif

class SerialBLEInterface : public BaseSerialInterface, BLESecurityCallbacks, BLEServerCallbacks, BLECharacteristicCallbacks {
  BLEServer *pServer;
  BLEService *pService;
  BLECharacteristic * pTxCharacteristic;
  bool deviceConnected;
  bool oldDeviceConnected;
  bool _isEnabled;
  uint16_t last_conn_id;
  uint32_t _pin_code;
  unsigned long _last_write;
  unsigned long adv_restart_time;
#if defined(BLE_ADAPTIVE_ADVERTISING)
  unsigned long adv_fast_until = 0;   // millis() deadline of the fast advertising window; 0 = slow
  void startAdvertising(bool fast);
#endif
#if defined(BLE_REQUEST_CONN_PARAMS)
  bool _conn_params_pending = false;
  esp_bd_addr_t _pending_bda = {};
#endif

  struct Frame {
    uint8_t len;
    uint8_t buf[MAX_FRAME_SIZE];
  };

  #define FRAME_QUEUE_SIZE  BLE_FRAME_QUEUE_SIZE
  StaticQueue_t recv_queue_state;
  uint8_t recv_queue_storage[FRAME_QUEUE_SIZE * sizeof(Frame)];
  QueueHandle_t recv_queue;
  int send_queue_len;
  Frame send_queue[FRAME_QUEUE_SIZE];

  void clearBuffers();

protected:
  // BLESecurityCallbacks methods
  uint32_t onPassKeyRequest() override;
  void onPassKeyNotify(uint32_t pass_key) override;
  bool onConfirmPIN(uint32_t pass_key) override;
  bool onSecurityRequest() override;
  void onAuthenticationComplete(esp_ble_auth_cmpl_t cmpl) override;

  // BLEServerCallbacks methods
  void onConnect(BLEServer* pServer) override;
  void onConnect(BLEServer* pServer, esp_ble_gatts_cb_param_t *param) override;
  void onMtuChanged(BLEServer* pServer, esp_ble_gatts_cb_param_t* param) override;
  void onDisconnect(BLEServer* pServer) override;

  // BLECharacteristicCallbacks methods
  void onWrite(BLECharacteristic* pCharacteristic, esp_ble_gatts_cb_param_t* param) override;

public:
  SerialBLEInterface() {
    pServer = NULL;
    pService = NULL;
    deviceConnected = false;
    oldDeviceConnected = false;
    adv_restart_time = 0;
    _isEnabled = false;
    _last_write = 0;
    last_conn_id = 0;
    recv_queue = xQueueCreateStatic(
      FRAME_QUEUE_SIZE, sizeof(Frame), recv_queue_storage, &recv_queue_state
    );
    send_queue_len = 0;
  }

  /**
   * init the BLE interface.
   * @param prefix   a prefix for the device name
   * @param name  IN/OUT - a name for the device (combined with prefix). If "@@MAC", is modified and returned
   * @param pin_code   the BLE security pin
   */
  void begin(const char* prefix, char* name, uint32_t pin_code);

  // BaseSerialInterface methods
  void enable() override;
  void disable() override;
  bool isEnabled() const override { return _isEnabled; }

  bool isConnected() const override;

  bool isWriteBusy() const override;
  size_t writeFrame(const uint8_t src[], size_t len) override;
  size_t checkRecvFrame(uint8_t dest[]) override;
};

#if BLE_DEBUG_LOGGING && ARDUINO
  #include <Arduino.h>
  #define BLE_DEBUG_PRINT(F, ...) Serial.printf("BLE: " F, ##__VA_ARGS__)
  #define BLE_DEBUG_PRINTLN(F, ...) Serial.printf("BLE: " F "\n", ##__VA_ARGS__)
#else
  #define BLE_DEBUG_PRINT(...) {}
  #define BLE_DEBUG_PRINTLN(...) {}
#endif
