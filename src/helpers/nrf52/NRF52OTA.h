#pragma once

// Opt-in: only built when the target asks for mesh OTA over LoRa with
// -D MESH_LORA_OTA and a linker script that reserves a staging area (see
// boards/nrf52840_s140_v6_lora_ota.ld). Without it 'start ota' keeps its stock
// nRF52 behavior (BLE DFU advertising) and none of this is linked in.
#if defined(NRF52_PLATFORM) && defined(MESH_LORA_OTA)

#include "../LoRaOTASession.h"

// Mesh OTA controller for nRF52840 targets: the protocol is LoRaOTASession,
// shared with the RP2040 and ESP32 controllers, so the web OTA tool drives all
// three platforms identically.
//
// What differs, and why: the ESP32 inflates the gzip stream as it arrives and
// writes straight into the spare app partition. The nRF52 has no spare
// partition - the app region is the one it is executing from - so the stream is
// stored verbatim in the staging area and only decompressed at the next boot,
// by NRF52OTAApply.cpp. Consequences visible from the protocol:
//   - gzip is mandatory, not opportunistic: a raw image does not fit alongside
//     the running one (see the layout comment in the linker script)
//   - 'end' costs several seconds: the image is fully decompressed with a
//     throwaway sink before the update is armed, so a bad image is reported to
//     the client instead of being discovered at the next boot
class NRF52OTAController : public LoRaOTASession {
public:
  NRF52OTAController();

protected:
  bool backendStart(char reply[]) override;
  void backendStartInfo(StartInfo &info) override;
  bool backendBegin(size_t size, const char *md5_hex, char reply[]) override;
  bool backendWrite(const uint8_t *data, size_t len, char reply[]) override;
  bool backendEnd(char reply[]) override;
  void backendAbort(bool by_client) override;
  void backendCleared() override;
  void backendIdleStatus(char reply[]) override;
  const char *helpText() const override { return "OTA: begin/write/end/status/abort/dryrun"; }
  bool backendCommand(const char *sub, char reply[]) override;

private:
  bool _stream_started;   // first bytes seen, gzip magic checked
  size_t _flashed_size;   // bytes already committed to the staging area
  void *_md5_ctx;         // ota_md5_ctx, allocated for the duration of a transfer

  struct BoardTap;
  static void boardTap(void *ctx, const uint8_t *data, size_t len);

  bool armRecord(char reply[]);
};

#endif
