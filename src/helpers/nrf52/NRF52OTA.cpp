#if defined(NRF52_PLATFORM) && defined(MESH_LORA_OTA)

#include "NRF52OTA.h"

#include "NRF52OTAApply.h"
#include "NRF52OTAInflate.h"
#include "NRF52OTALayout.h"
#include "NRF52OTAMD5.h"

#include <Arduino.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

// Declared here rather than through <flash/flash_nrf5x.h> so this file does not
// depend on the framework library's include path being exported. Both are
// SoftDevice-aware: with BLE up they go through sd_flash_*, otherwise straight
// to the NVMC.
extern "C" {
  int  flash_nrf5x_write(uint32_t dst, void const *src, uint32_t len);
  void flash_nrf5x_flush(void);
  bool flash_nrf5x_erase(uint32_t addr);
}

// A session that stays armed/active with no OTA traffic (client gone, lost
// abort packet) would otherwise hold the OTA state forever. After this idle
// window the session is discarded: by tick() if the board calls it from its
// loop, otherwise on the next OTA command.
#ifndef NRF52_OTA_SESSION_TIMEOUT_MS
  #define NRF52_OTA_SESSION_TIMEOUT_MS (5UL * 60UL * 1000UL)
#endif

// A successful 'end' leaves the image staged but the node still has to reset to
// run it, and the client's reboot command is a plain fire-and-forget packet.
#ifndef NRF52_OTA_REBOOT_GRACE_MS
  #define NRF52_OTA_REBOOT_GRACE_MS (60UL * 1000UL)
#endif

// RAM staging buffer: chunks accumulate here and hit the flash only once per
// buffer-full. One flash page per flush is deliberate - an nRF52 page erase
// stalls every flash access, interrupt vectors included, for tens of ms, so a
// bigger block would blind the radio for that much longer in one go. The active
// block size is advertised in the 'start ota' reply as 'blk=' so the client
// aligns its checkpoints on it.
#ifndef NRF52_OTA_STAGE_BUFFER_BYTES
  #define NRF52_OTA_STAGE_BUFFER_BYTES NRF52_OTA_PAGE_SIZE
#endif

static_assert(NRF52_OTA_STAGE_BUFFER_BYTES <= 65535,
              "stage buffer must fit the session's uint16_t segment offsets");

NRF52OTAController::NRF52OTAController()
  : LoRaOTASession({ NRF52_OTA_STAGE_BUFFER_BYTES, NRF52_OTA_PAGE_SIZE,
                     NRF52_OTA_SESSION_TIMEOUT_MS, NRF52_OTA_REBOOT_GRACE_MS }) {
  _stream_started = false;
  _flashed_size = 0;
  _md5_ctx = NULL;
}

void NRF52OTAController::backendCleared() {
  _stream_started = false;
  _flashed_size = 0;
  if (_md5_ctx) {
    free(_md5_ctx);
    _md5_ctx = NULL;
  }
}

// Nothing to undo in flash: an aborted transfer just leaves bytes in the
// staging area, which the next 'begin' overwrites. What must not survive is an
// armed record: 'begin' clears that before the first byte lands, and an
// explicit abort also clears the one a completed 'end' wrote.
void NRF52OTAController::backendAbort(bool by_client) {
  flash_nrf5x_flush();
  if (by_client) flash_nrf5x_erase(nrf52OtaRecordPage());
}

bool NRF52OTAController::backendStart(char reply[]) {
  if (isActive()) {
    strcpy(reply, "Err - OTA already running");
    return false;
  }
  return true;
}

void NRF52OTAController::backendStartInfo(StartInfo &info) {
  info.has_free = true;
  info.free_kb = nrf52OtaStageSize() / 1024UL;
  // gz=1 means 'send me a gzip stream'. Unlike the ESP32 it is not optional
  // here: a raw image does not fit alongside the running firmware.
  info.gz = 1;
}

void NRF52OTAController::backendIdleStatus(char reply[]) {
  if (nrf52OtaLastApplyResult()[0]) {
    snprintf(reply, 140, "OTA idle (last apply %s)", nrf52OtaLastApplyResult());
  } else {
    strcpy(reply, "OTA idle");
  }
}

bool NRF52OTAController::backendCommand(const char *sub, char reply[]) {
  if (strncmp(sub, "dryrun", 6) == 0 && (sub[6] == 0 || sub[6] == ' ')) {
    char cause[48];
    bool ok = nrf52OtaDryRun(cause, sizeof(cause));
    snprintf(reply, 140, "%s - dryrun %s", ok ? "OK" : "Err", cause);
    return true;
  }
  return false;
}

// The dry run shows the decompressed image to the session's board check. It
// cannot stop the inflate, so a refusal is remembered and acted on afterwards.
struct NRF52OTAController::BoardTap {
  NRF52OTAController *self;
  char reply[140];
  bool refused;
};

void NRF52OTAController::boardTap(void *ctx, const uint8_t *data, size_t len) {
  BoardTap *t = (BoardTap *) ctx;
  if (!t->refused && !t->self->checkImageBytes(data, len, t->reply)) t->refused = true;
}

// Everything received is verified, then recorded so the applier picks it up at
// the next boot. This is where an update actually becomes pending.
bool NRF52OTAController::armRecord(char reply[]) {
  flash_nrf5x_flush();

  const uint8_t *stream = (const uint8_t *) nrf52OtaStageStart();

  uint8_t digest[16];
  char got[33];
  ota_md5_final((ota_md5_ctx *) _md5_ctx, digest);
  bytesToHex(digest, 16, got);
  if (strcasecmp(got, sessionMd5()) != 0) {
    OTA_DEBUG_PRINTLN("end failed: MD5 mismatch (%s != %s)", got, sessionMd5());
    strcpy(reply, "Err - MD5 mismatch");
    return false;
  }

  uint32_t isize = 0;
  if (ota_inflate_gzip_isize(stream, _flashed_size, &isize) != OTA_INFLATE_OK) {
    OTA_DEBUG_PRINTLN("end failed: not a gzip stream");
    strcpy(reply, "Err - not a gzip stream");
    return false;
  }
  if (isize == 0 || isize > nrf52OtaAppSize()) {
    OTA_DEBUG_PRINTLN("end failed: image %lu > app region %lu",
                      (unsigned long) isize, (unsigned long) nrf52OtaAppSize());
    sprintf(reply, "Err - image too big (%lu > %lu)",
            (unsigned long) isize, (unsigned long) nrf52OtaAppSize());
    return false;
  }

  NRF52OTARecord rec;
  memset(&rec, 0, sizeof(rec));
  rec.magic = NRF52_OTA_RECORD_MAGIC;
  rec.stream_len = (uint32_t) _flashed_size;
  rec.image_size = isize;
  memcpy(rec.md5, digest, sizeof(rec.md5));   // just checked against the session's
  rec.flags |= NRF52_OTA_FLAG_HAS_MD5;
  rec.check = nrf52OtaRecordCheck(&rec);

  // Decompress the whole thing before arming anything. Several seconds of CPU,
  // and worth every one of them: it is the difference between a bad image
  // being reported here and being discovered halfway through erasing the app.
  OTA_DEBUG_PRINTLN("verifying image (%lu -> %lu bytes), this takes a moment",
                    (unsigned long) _flashed_size, (unsigned long) isize);

  // The record has to be readable by the dry run, which reads it from flash.
  // No explicit erase first: flash_nrf5x_write() goes through the core's page
  // cache, and the flush below already erases the page before programming it
  // whenever its content changes. Erasing here as well just wore the record
  // page twice per update ('begin' has left it blank in any case).
  if (flash_nrf5x_write(nrf52OtaRecordPage(), &rec, sizeof(rec)) < 0) {
    OTA_DEBUG_PRINTLN("end failed: cannot write the OTA record");
    strcpy(reply, "Err - record write failed");
    return false;
  }
  flash_nrf5x_flush();

  char cause[48];
  BoardTap tap;
  tap.self = this;
  tap.reply[0] = 0;
  tap.refused = false;
  if (!nrf52OtaDryRun(cause, sizeof(cause), boardTap, &tap)) {
    OTA_DEBUG_PRINTLN("end failed: %s", cause);
    flash_nrf5x_erase(nrf52OtaRecordPage());   // disarm, keep running the old firmware
    snprintf(reply, 96, "Err - %s", cause);
    return false;
  }
  // A perfectly valid image, but one that says it was built for another board:
  // applying it is how a node goes deaf with no way to report it. This is the
  // last point at which refusing costs nothing - nothing has been erased, and
  // the applier at boot would not look.
  if (tap.refused) {
    OTA_DEBUG_PRINTLN("end failed: %s", tap.reply);
    flash_nrf5x_erase(nrf52OtaRecordPage());
    strcpy(reply, tap.reply);
    return false;
  }

  OTA_DEBUG_PRINTLN("image verified and armed, %lu -> %lu bytes",
                    (unsigned long) _flashed_size, (unsigned long) isize);
  return true;
}

bool NRF52OTAController::backendBegin(size_t size, const char *md5_hex, char reply[]) {
  (void) md5_hex;   // compared at 'end', from the session

  if (size > nrf52OtaStageSize()) {
    OTA_DEBUG_PRINTLN("begin failed: stream larger than the staging area (%lu > %lu)",
                      (unsigned long) size, (unsigned long) nrf52OtaStageSize());
    strcpy(reply, "Err - image too big");
    return false;
  }

  if (_md5_ctx == NULL) _md5_ctx = malloc(sizeof(ota_md5_ctx));
  if (_md5_ctx == NULL) {
    OTA_DEBUG_PRINTLN("begin failed: no RAM for the hash context");
    strcpy(reply, "Err - no mem");
    return false;
  }
  ota_md5_init((ota_md5_ctx *) _md5_ctx);

  // Any previously armed update is superseded by this transfer. Clear it now
  // so an aborted transfer can never leave the old record pointing at a
  // staging area that is being overwritten underneath it.
  flash_nrf5x_flush();
  flash_nrf5x_erase(nrf52OtaRecordPage());

  _stream_started = false;
  _flashed_size = 0;
  return true;
}

// Append the next slice of the stream to the staging area. Strictly
// sequential: _flashed_size is the write cursor.
bool NRF52OTAController::backendWrite(const uint8_t *data, size_t len, char reply[]) {
  if (!_stream_started) {
    // The applier can only deal with gzip, and the size budget assumes it: a
    // raw image the size of the running firmware does not fit in staging.
    if (len < 2 || data[0] != 0x1f || data[1] != 0x8b) {
      strcpy(reply, "Err - gzip image required");
      return false;
    }
    _stream_started = true;
  }

  if (_flashed_size + len > nrf52OtaStageSize()) {
    strcpy(reply, "Err - staging overflow");
    return false;
  }

  ota_md5_update((ota_md5_ctx *) _md5_ctx, data, len);

  if (flash_nrf5x_write(nrf52OtaStageStart() + _flashed_size, data, len) < 0) {
    strcpy(reply, "Err - flash write failed");
    return false;
  }
  _flashed_size += len;
  return true;
}

// Everything is in the staging area: verify it and arm the update.
bool NRF52OTAController::backendEnd(char reply[]) {
  if (!_stream_started || _flashed_size != expectedSize()) {
    OTA_DEBUG_PRINTLN("end rejected: %lu of %lu bytes reached flash",
                      (unsigned long) _flashed_size, (unsigned long) expectedSize());
    strcpy(reply, "Err - OTA not started");
    return false;
  }
  return armRecord(reply);
}

#endif
