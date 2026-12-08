#pragma once

#if defined(RP2040_PLATFORM)

#include "LoRaOTASession.h"

// Mesh OTA controller for RP2040 targets: the protocol is LoRaOTASession, this
// is where the bytes go. The image is stored in LittleFS by the arduino-pico
// Updater (firmware.bin), which on a verified 'end' writes the command
// (otacommand.bin) that the OTA stub executes at the next boot.
class RP2040OTAController : public LoRaOTASession {
public:
  RP2040OTAController();

  // Call once at boot, after LittleFS is mounted: removes the image a finished
  // or interrupted update left behind, unless an OTA command is still armed.
  // Does nothing when the filesystem is not mounted.
  void cleanupAfterBoot();

protected:
  bool backendStart(char reply[]) override;
  void backendStartInfo(StartInfo &info) override;
  bool backendBegin(size_t size, const char *md5_hex, char reply[]) override;
  bool backendWrite(const uint8_t *data, size_t len, char reply[]) override;
  bool backendEnd(char reply[]) override;
  void backendAbort(bool by_client) override;
  bool backendReady() const override;
  // Enough of the image to read its vector table, boot2 included.
  size_t headCheckBytes() const override { return 0x108; }
  bool backendCheckHead(const uint8_t *head, size_t len, char reply[]) override;
  void backendIdleStatus(char reply[]) override;

private:
  char _last_error[72];   // why the last session was dropped; reported by 'status' until the next start

  void abortUpdate();
  void discardUpdate();
};

#endif
