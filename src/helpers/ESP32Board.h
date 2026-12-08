#pragma once

#include <MeshCore.h>
#include <Arduino.h>

#ifndef USER_BTN_PRESSED
#define USER_BTN_PRESSED LOW
#endif

#if defined(ESP_PLATFORM)

#include <rom/rtc.h>
#include <sys/time.h>
#include <Wire.h>
#include "soc/rtc.h"
#include "esp_system.h"
#include <driver/rtc_io.h>
#include <helpers/KeyValueStore.h>
#ifdef MESH_LORA_OTA
#include <helpers/ESP32OTA.h>
#include <helpers/ESP32OTARollback.h>

// The board's OTA controller: ESP32OTAController plus what ties it to the
// deferred validation of a new image (see ESP32OTARollback.h). Done through the
// backend hooks so that neither the protocol nor the flash backend know about it.
class ESP32BoardOTAController : public ESP32OTAController {
protected:
  // 'ota status' outside a session also tells whether the running image is
  // still waiting for its proof of life, or was rolled back. The reply keeps
  // starting with 'OTA idle', which is what tools match on.
  void backendIdleStatus(char reply[]) override {
    ESP32OTAController::backendIdleStatus(reply);
    ESP32OTARollback::appendStatus(reply, 80);
  }
  // 'ota confirm': keep a new image that cannot get its proof by itself, e.g. a
  // node updated on the bench with no mesh traffic in range.
  bool backendCommand(const char* sub, char reply[]) override {
    if (strcmp(sub, "confirm") == 0) {
      strcpy(reply, ESP32OTARollback::confirm() ? "OK - image confirmed" : "OK - nothing to confirm");
      return true;
    }
    return ESP32OTAController::backendCommand(sub, reply);
  }
};
#endif

class ESP32Board : public mesh::MainBoard {
protected:
  uint8_t startup_reason;
  bool inhibit_sleep = false;
#ifdef MESH_LORA_OTA
  ESP32BoardOTAController ota;
#endif
  static inline portMUX_TYPE sleepMux = portMUX_INITIALIZER_UNLOCKED;

public:
  void begin() {
    // for future use, sub-classes SHOULD call this from their begin()
    startup_reason = BD_STARTUP_NORMAL;    

  #ifdef ESP32_CPU_FREQ
    setCpuFrequencyMhz(ESP32_CPU_FREQ);
  #endif

  #ifdef PIN_VBAT_READ
    // battery read support
    pinMode(PIN_VBAT_READ, INPUT);
    adcAttachPin(PIN_VBAT_READ);
  #endif

  #ifdef P_LORA_TX_LED
    pinMode(P_LORA_TX_LED, OUTPUT);
    digitalWrite(P_LORA_TX_LED, LOW);
  #endif

  #if defined(PIN_BOARD_SDA) && defined(PIN_BOARD_SCL)
   #if PIN_BOARD_SDA >= 0 && PIN_BOARD_SCL >= 0
    Wire.begin(PIN_BOARD_SDA, PIN_BOARD_SCL);
   #endif
  #else
    Wire.begin();
  #endif    
  }

  void attachDynamicPrefs(KeyValueStore* prefs) { }  // no-op

  // Temperature from ESP32 MCU
  float getMCUTemperature() override {
    uint32_t raw = 0;

    // To get and average the temperature so it is more accurate, especially in low temperature
    for (int i = 0; i < 4; i++) {
      raw += temperatureRead();
    }

    return raw / 4;
  }

  virtual void powerOff() override;
  void enterDeepSleep(uint32_t secs, int wake_pin = -1, int wake_level = HIGH);

#ifdef P_LORA_DIO_1
  uint32_t getIRQGpio() override {
    return P_LORA_DIO_1; // default for SX1262
  }
#endif

  void sleep(uint32_t secs) override {
    // Skip if not allow to sleep. On MESH_LORA_OTA builds an armed/active mesh
    // OTA session also inhibits sleep: light sleep between chunk bursts adds
    // wake latency and loses packets mid-transfer. (isOTASessionActive() is a
    // no-op returning false on builds without the mesh OTA controller.)
    if (inhibit_sleep || isOTASessionActive()) {
      delay(1); // Give MCU to OTA to run
      return;
    }

    // Set GPIO wakeup
    gpio_num_t wakeupPin = (gpio_num_t)getIRQGpio();    
    if (wakeupPin == GPIO_NUM_NC) {  // no radio IRQ pin to wake on
      delay(1);
      return;
    }

#if defined(EVENT_DRIVEN_LOOP)
    // The event-driven profile blocks its loop and lets the SoC light-sleep by
    // itself; a manual esp_light_sleep_start() here would only fight the DIO1
    // wake handshake of ESP32EventLoop.
    return;
#endif

    // Configure timer wakeup
    if (secs > 0) {
      esp_sleep_enable_timer_wakeup(secs * 1000000ULL); // Wake up periodically to do scheduled jobs
    }

    // Disable CPU interrupt servicing
    portENTER_CRITICAL(&sleepMux);

    // Skip sleep if there is a LoRa packet
    if (gpio_get_level(wakeupPin) == HIGH) {
      portEXIT_CRITICAL(&sleepMux);
      delay(1);
      return;
    }

    // Configure GPIO wakeup
    esp_sleep_enable_gpio_wakeup();
    gpio_wakeup_enable((gpio_num_t)wakeupPin, GPIO_INTR_HIGH_LEVEL); // Wake up when receiving a LoRa packet

    // MCU enters light sleep
    esp_light_sleep_start();

    // Avoid ISR flood during wakeup due to HIGH LEVEL interrupt
    gpio_wakeup_disable(wakeupPin);
    gpio_set_intr_type(wakeupPin, GPIO_INTR_POSEDGE);

    // Enable CPU interrupt servicing
    portEXIT_CRITICAL(&sleepMux);
  }

  uint8_t getStartupReason() const override { return startup_reason; }

#if defined(P_LORA_TX_LED)
  void onBeforeTransmit() override {
    digitalWrite(P_LORA_TX_LED, HIGH);   // turn TX LED on
  }
  void onAfterTransmit() override {
    digitalWrite(P_LORA_TX_LED, LOW);   // turn TX LED off
  }
#elif defined(P_LORA_TX_NEOPIXEL_LED)
  #define NEOPIXEL_BRIGHTNESS    64  // white brightness (max 255)

  void onBeforeTransmit() override {
    neopixelWrite(P_LORA_TX_NEOPIXEL_LED, NEOPIXEL_BRIGHTNESS, NEOPIXEL_BRIGHTNESS, NEOPIXEL_BRIGHTNESS);   // turn TX neopixel on (White)
  }
  void onAfterTransmit() override {
    neopixelWrite(P_LORA_TX_NEOPIXEL_LED, 0, 0, 0);   // turn TX neopixel off
  }
#endif

  uint16_t getBattMilliVolts() override {
    #ifdef PIN_VBAT_READ
    analogReadResolution(12);

    uint32_t raw = 0;
    for (int i = 0; i < 4; i++) {
      raw += analogReadMilliVolts(PIN_VBAT_READ);
    }
    raw = raw / 4;

    return (2 * raw);
  #else
    return 0;  // not supported
  #endif
  }

  const char* getManufacturerName() const override {
    return "Generic ESP32";
  }

  void reboot() override {
  #ifdef MESH_LORA_OTA
    // Resetting an unconfirmed image rolls it back: commit a proof of life that
    // has already arrived (a 'reboot' sent over the mesh is one) before going down.
    ESP32OTARollback::beforeReset();
  #endif
    esp_restart();
  }

  bool startOTAUpdate(const char* id, char reply[]) override;
#ifdef MESH_LORA_OTA
  bool handleOTACommand(const char* command, char reply[]) override {
    return ota.handleCommand(command, reply);
  }
  bool handleOTABinaryCommand(uint8_t opcode, const uint8_t* payload, size_t payload_len, char reply[]) override {
    return ota.handleBinaryCommand(opcode, payload, payload_len, reply);
  }
  bool isOTASessionActive() const override { return ota.isSleepInhibited(); }
  // Housekeeping for the OTA controller, run from the firmware's main loop: a
  // session whose client went away is dropped here, which gives back the staging
  // buffer and the gzip inflater (~60 KiB) without waiting for the next OTA
  // command. A variant that overrides loop() itself has to call tickOTA() too.
  void tickOTA() { ota.tick(); ESP32OTARollback::loop(); }
  void loop() override { tickOTA(); }
#endif

  void setInhibitSleep(bool inhibit) {
    inhibit_sleep = inhibit;
  }

  uint32_t getResetReason() const override {
    return esp_reset_reason();
  }

  // https://docs.espressif.com/projects/esp-idf/en/v4.4.7/esp32/api-reference/system/system.html
  const char* getResetReasonString(uint32_t reason) {
    switch (reason) {
      case ESP_RST_UNKNOWN:
        return "Unknown or first boot";
      case ESP_RST_POWERON:
        return "Power-on reset";
      case ESP_RST_EXT:
        return "External reset";
      case ESP_RST_SW:
        return "Software reset";
      case ESP_RST_PANIC:
        return "Panic / exception reset";
      case ESP_RST_INT_WDT:
        return "Interrupt watchdog reset";
      case ESP_RST_TASK_WDT:
        return "Task watchdog reset";
      case ESP_RST_WDT:
        return "Other watchdog reset";
      case ESP_RST_DEEPSLEEP:
        return "Wake from deep sleep";
      case ESP_RST_BROWNOUT:
        return "Brownout (low voltage)";
      case ESP_RST_SDIO:
        return "SDIO reset";
      default:
        static char buf[40];
        snprintf(buf, sizeof(buf), "Unknown reset reason (%d)", reason);
        return buf;
    }
  }
};

// The time ESP32RTCClock restores after a reset, in RTC memory that a reset does
// not clear. Defined once, in ESP32Board.cpp: the inline members below run in
// every translation unit that uses them and must all see the same backup.
extern uint32_t _rtc_backup_time;
extern uint32_t _rtc_backup_magic;
#define RTC_BACKUP_MAGIC  0xAA55CC33
#define RTC_TIME_MIN      1772323200  // 1 Mar 2026

class ESP32RTCClock : public mesh::RTCClock {
public:
  ESP32RTCClock() { }
  void begin() {
    esp_reset_reason_t reason = esp_reset_reason();
    if (reason == ESP_RST_DEEPSLEEP) {
      return;  // ESP-IDF preserves system time across deep sleep
    }
    // All other resets (power-on, crash, WDT, brownout) lose system time.
    // Restore from RTC backup if valid, otherwise use hardcoded seed.
    struct timeval tv;
    if (_rtc_backup_magic == RTC_BACKUP_MAGIC && _rtc_backup_time > RTC_TIME_MIN) {
      tv.tv_sec = _rtc_backup_time;
    } else {
      tv.tv_sec = RTC_TIME_MIN;
    }
    tv.tv_usec = 0;
    settimeofday(&tv, NULL);
  }
  uint32_t getCurrentTime() override {
    time_t _now;
    time(&_now);
    return _now;
  }
  void setCurrentTime(uint32_t time) override {
    struct timeval tv;
    tv.tv_sec = time;
    tv.tv_usec = 0;
    settimeofday(&tv, NULL);
    _rtc_backup_time = time;
    _rtc_backup_magic = RTC_BACKUP_MAGIC;
  }
  void tick() override {
    time_t now;
    time(&now);
    if (now > RTC_TIME_MIN && (uint32_t)now != _rtc_backup_time) {
      _rtc_backup_time = (uint32_t)now;
      _rtc_backup_magic = RTC_BACKUP_MAGIC;
    }
  }
};

#endif
