#pragma once

// Opt-in: only built when the target asks for mesh OTA over LoRa with
// -D MESH_LORA_OTA. Without it 'start ota' keeps its stock ESP32 behavior (the
// WiFi + ElegantOTA portal) and none of this is linked in.
#if defined(ESP_PLATFORM) && defined(MESH_LORA_OTA)

#include "LoRaOTASession.h"

class ESP32OTAGzInflater;

// Mesh OTA controller for ESP32 targets: the protocol is LoRaOTASession, shared
// with the RP2040 and nRF52 controllers, so the web OTA tool drives all of them
// identically. What is particular to the ESP32:
//  - firmware bytes go straight to the inactive OTA app partition via the
//    arduino-esp32 Update library (no LittleFS staging file), and the boot
//    partition switch only happens after a fully verified 'end'
//  - gzip streams are inflated on the fly using the ROM tinfl decompressor
//    (when available for the SoC), with MD5 checked over the received
//    compressed stream
class ESP32OTAController : public LoRaOTASession {
public:
  ESP32OTAController();

protected:
  bool backendStart(char reply[]) override;
  void backendStartInfo(StartInfo &info) override;
  bool backendBegin(size_t size, const char *md5_hex, char reply[]) override;
  bool backendWrite(const uint8_t *data, size_t len, char reply[]) override;
  bool backendEnd(char reply[]) override;
  void backendAbort(bool by_client) override;
  void backendCleared() override;

private:
  bool _update_started;   // Update.begin() done (deferred to the first write, see beginUpdater)
  bool _gz_mode;
  ESP32OTAGzInflater *_gz;   // from 'begin' until the stream turns out to be raw, or the session ends

  struct BoardTap;
  static bool boardTap(void *ctx, const uint8_t *data, size_t len);

  bool beginUpdater(const uint8_t *first_bytes, size_t first_len, char reply[]);
  void freeInflater();
};

#endif
