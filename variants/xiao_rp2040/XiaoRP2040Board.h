#pragma once

#include <Arduino.h>
#include <MeshCore.h>
#include <helpers/KeyValueStore.h>
#include <helpers/RP2040OTA.h>

/*
 * This board has no built-in way to read battery voltage.
 * Nevertheless it's very easy to make it work, you only require two 1% resistors.
 * If your using the WIO SX1262 Addon for xaio, make sure you dont connect D0!
 *
 *    BAT+ -----+
 *              |
 *       VSYS --+ -/\/\/\/\- --+
 *                   200k      |
 *                             +-- D0
 *                             |
 *        GND --+ -/\/\/\/\- --+
 *              |    100k
 *    BAT- -----+
 */
#define PIN_VBAT_READ     26 // D0
#define BATTERY_SAMPLES   8
#define ADC_MULTIPLIER    (3.0f * 3.3f * 1000)

class XiaoRP2040Board : public mesh::MainBoard {
protected:
  uint8_t startup_reason;
  RP2040OTAController ota;

public:
  void begin();
  uint8_t getStartupReason() const override { return startup_reason; }

  void attachDynamicPrefs(KeyValueStore* prefs) { }  // no-op

#ifdef P_LORA_TX_LED
  void onBeforeTransmit() override { digitalWrite(P_LORA_TX_LED, HIGH); }
  void onAfterTransmit() override { digitalWrite(P_LORA_TX_LED, LOW); }
#endif


  uint16_t getBattMilliVolts() override {
#if defined(PIN_VBAT_READ) && defined(ADC_MULTIPLIER)
    analogReadResolution(12);

    uint32_t raw = 0;
    for (int i = 0; i < BATTERY_SAMPLES; i++) {
      raw += analogRead(PIN_VBAT_READ);
    }
    raw = raw / BATTERY_SAMPLES;

    return (ADC_MULTIPLIER * raw) / 4096;
#else
    return 0;
#endif
  }

  const char *getManufacturerName() const override { return "Xiao RP2040"; }

  void reboot() override { rp2040.reboot(); }

  bool startOTAUpdate(const char *id, char reply[]) override;
  bool handleOTACommand(const char *command, char reply[]) override { return ota.handleCommand(command, reply); }
  bool handleOTABinaryCommand(uint8_t opcode, const uint8_t *payload, size_t payload_len, char reply[]) override {
    return ota.handleBinaryCommand(opcode, payload, payload_len, reply);
  }
  bool isOTASessionActive() const override { return ota.isSleepInhibited(); }
  // LittleFS is mounted by setup() after begin(), hence the boot-complete hook:
  // reclaims the image a finished or interrupted update left on the filesystem.
  void onBootComplete() override { ota.cleanupAfterBoot(); }
  // Expires an abandoned OTA session without waiting for the next OTA command.
  void loop() override { ota.tick(); }
};
