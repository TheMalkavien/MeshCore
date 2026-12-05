#if defined(NRF52_PLATFORM) && defined(MESH_LORA_OTA)

#include "NRF52OTA.h"

#include "NRF52OTAApply.h"
#include "NRF52OTAInflate.h"
#include "NRF52OTALayout.h"
#include "NRF52OTAMD5.h"

#include <Arduino.h>
#include <ctype.h>
#include <stdlib.h>
#include <string.h>

// Declared here rather than through <flash/flash_nrf5x.h> so this file does not
// depend on the framework library's include path being exported. Both are
// SoftDevice-aware: with BLE up they go through sd_flash_*, otherwise straight
// to the NVMC.
extern "C" {
  int  flash_nrf5x_write(uint32_t dst, void const *src, uint32_t len);
  void flash_nrf5x_flush(void);
  bool flash_nrf5x_erase(uint32_t addr);
}

#define OTA_CMD_MAX_CHUNK_BYTES  160
#define OTA_PROGRESS_LOG_STEP_BYTES 4096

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

// Off by default, as on RP2040: these go to USB Serial, and a host that holds
// the port open without reading makes each print block for up to a second -
// mid-transfer, that is a deaf receiver.
#ifndef NRF52_OTA_SERIAL_DEBUG
  #define NRF52_OTA_SERIAL_DEBUG 0
#endif

#if NRF52_OTA_SERIAL_DEBUG
  #define OTA_DEBUG_PRINTLN(F, ...) Serial.printf("[OTA] " F "\n", ##__VA_ARGS__)
#else
  #define OTA_DEBUG_PRINTLN(...)
#endif

NRF52OTAController::NRF52OTAController() {
  _stage = NULL;
  _stage_size = 0;
  _stage_base = 0;
  _stage_range_count = 0;
  _md5_ctx = NULL;
  clearState();
}

void NRF52OTAController::clearState() {
  _armed = false;
  _active = false;
  _awaiting_reboot_since = 0;
  _stream_started = false;
  _md5[0] = 0;
  _expected_size = 0;
  _received_size = 0;
  _flashed_size = 0;
  _next_progress_log = 0;
  _ack_every_chunks = 1;
  _chunks_since_ack = 0;
  _last_activity_millis = millis();
  if (_stage) {
    free(_stage);
    _stage = NULL;
  }
  _stage_size = 0;
  _stage_base = 0;
  _stage_range_count = 0;
  if (_md5_ctx) {
    free(_md5_ctx);
    _md5_ctx = NULL;
  }
}

// Size of the staging block currently being received (the last block of the
// transfer can be shorter than the buffer).
size_t NRF52OTAController::stageExtent() const {
  if (_stage_size == 0 || _expected_size <= _stage_base) return 0;
  size_t left = _expected_size - _stage_base;
  return left < _stage_size ? left : _stage_size;
}

// Contiguous bytes received from the start of the current block.
size_t NRF52OTAController::stagePrefix() const {
  if (_stage_range_count == 0 || _stage_ranges[0].start != 0) return 0;
  return _stage_ranges[0].end;
}

// Insert [start,end) into the sorted disjoint range set, merging overlapping
// and adjacent segments. Returns false only when a brand-new hole-bounded
// segment would overflow the table (the caller then degrades to
// sequential-only acceptance; strictly in-order streams always merge into
// ranges[0] and cannot fail).
bool NRF52OTAController::insertStageRange(size_t start, size_t end) {
  int i = 0;
  while (i < _stage_range_count && _stage_ranges[i].end < start) {
    i++;
  }

  if (i == _stage_range_count || _stage_ranges[i].start > end) {
    if (_stage_range_count >= MAX_STAGE_RANGES) return false;
    memmove(&_stage_ranges[i + 1], &_stage_ranges[i],
            (_stage_range_count - i) * sizeof(StageRange));
    _stage_ranges[i].start = (uint16_t) start;
    _stage_ranges[i].end = (uint16_t) end;
    _stage_range_count++;
    return true;
  }

  if (start < _stage_ranges[i].start) _stage_ranges[i].start = (uint16_t) start;
  if (end > _stage_ranges[i].end) _stage_ranges[i].end = (uint16_t) end;

  int j = i + 1;
  while (j < _stage_range_count && _stage_ranges[j].start <= _stage_ranges[i].end) {
    if (_stage_ranges[j].end > _stage_ranges[i].end) {
      _stage_ranges[i].end = _stage_ranges[j].end;
    }
    j++;
  }
  if (j > i + 1) {
    memmove(&_stage_ranges[i + 1], &_stage_ranges[j],
            (_stage_range_count - j) * sizeof(StageRange));
    _stage_range_count -= (uint8_t)(j - i - 1);
  }
  return true;
}

// Append ' miss=<abs>+<len>,...' for the holes of the current block. One pass
// past the last range reports the hole between it and the end of the block
// too, as on RP2040: without it the tail of a block was never listed and had
// to be recovered by a rewind. The client only repairs holes in data it has
// already sent, so a tail it hasn't sent yet is not replayed.
void NRF52OTAController::appendMissList(char reply[], size_t max_len) const {
  if (_stage_range_count == 0) return;

  size_t len = strlen(reply);
  int added = 0;
  size_t hole_start = 0;  // block-relative
  const size_t extent = stageExtent();
  for (int k = 0; k <= _stage_range_count; k++) {
    size_t next_start = k < _stage_range_count ? _stage_ranges[k].start : extent;
    if (next_start > hole_start) {
      char item[32];
      snprintf(item, sizeof(item), "%s%lu+%lu",
               added == 0 ? " miss=" : ",",
               (unsigned long)(_stage_base + hole_start),
               (unsigned long)(next_start - hole_start));
      size_t item_len = strlen(item);
      if (len + item_len >= max_len) break;
      strcpy(reply + len, item);
      len += item_len;
      if (++added >= 8) break;
    }
    if (k < _stage_range_count) hole_start = _stage_ranges[k].end;
  }
}

size_t NRF52OTAController::flushBlockBytes() const {
  return _stage_size > 0 ? _stage_size : NRF52_OTA_PAGE_SIZE;
}

bool NRF52OTAController::isSleepInhibited() const {
  if (_awaiting_reboot_since != 0
      && (uint32_t)(millis() - _awaiting_reboot_since) < NRF52_OTA_REBOOT_GRACE_MS) {
    return true;
  }
  return (_armed || _active) && !sessionExpired();
}

bool NRF52OTAController::sessionExpired() const {
  if (!_armed && !_active) return false;
  return (uint32_t)(millis() - _last_activity_millis) > NRF52_OTA_SESSION_TIMEOUT_MS;
}

void NRF52OTAController::expireIfIdle() {
  if (!sessionExpired()) return;
  OTA_DEBUG_PRINTLN("session idle > %lu ms, auto-abort", (unsigned long) NRF52_OTA_SESSION_TIMEOUT_MS);
  abortUpdate();
  clearState();
}

// Without this the expiry above only happens when another OTA command shows
// up - which, for a client that walked away, may be never: the 4KB staging
// buffer and the hash context then stay allocated until the next reboot.
// Cheap enough to call on every pass of the main loop (two compares when
// nothing is running).
void NRF52OTAController::tick() {
  expireIfIdle();
}

// Nothing to undo in flash: an aborted transfer just leaves bytes in the
// staging area, which the next 'begin' overwrites. What must not survive is an
// armed record, and 'begin' clears that before the first byte lands.
void NRF52OTAController::abortUpdate() {
  flash_nrf5x_flush();
}

const char *NRF52OTAController::skipSpaces(const char *p) {
  while (*p == ' ') {
    p++;
  }
  return p;
}

bool NRF52OTAController::isValidHexChar(char c) {
  return (c >= '0' && c <= '9') ||
         (c >= 'a' && c <= 'f') ||
         (c >= 'A' && c <= 'F');
}

bool NRF52OTAController::decodeHex(const char *hex, size_t hex_len, uint8_t *out, size_t max_out, size_t *out_len) {
  if ((hex_len & 1) != 0) return false;
  size_t bytes = hex_len / 2;
  if (bytes > max_out) return false;

  for (size_t i = 0; i < bytes; i++) {
    char hi = hex[i * 2];
    char lo = hex[i * 2 + 1];
    if (!isValidHexChar(hi) || !isValidHexChar(lo)) {
      return false;
    }

    uint8_t hv = (uint8_t)(isdigit((unsigned char)hi) ? (hi - '0') : (tolower((unsigned char)hi) - 'a' + 10));
    uint8_t lv = (uint8_t)(isdigit((unsigned char)lo) ? (lo - '0') : (tolower((unsigned char)lo) - 'a' + 10));
    out[i] = (uint8_t)((hv << 4) | lv);
  }

  *out_len = bytes;
  return true;
}

static void bytesToHex(const uint8_t *src, size_t len, char *dst) {
  static const char kHex[] = "0123456789abcdef";
  for (size_t i = 0; i < len; i++) {
    dst[i * 2] = kHex[(src[i] >> 4) & 0x0F];
    dst[i * 2 + 1] = kHex[src[i] & 0x0F];
  }
  dst[len * 2] = 0;
}

bool NRF52OTAController::startSession(const char *id, char reply[]) {
  OTA_DEBUG_PRINTLN("start requested by %s", id ? id : "?");
  expireIfIdle();

  if (_active) {
    strcpy(reply, "Err - OTA already running");
    OTA_DEBUG_PRINTLN("rejected: OTA already running");
    return true;
  }

  clearState();
  _armed = true;
  _last_activity_millis = millis();

  _stage = (uint8_t *) malloc(NRF52_OTA_STAGE_BUFFER_BYTES);
  _stage_size = _stage ? NRF52_OTA_STAGE_BUFFER_BYTES : 0;
  _stage_base = 0;
  _stage_range_count = 0;
  if (_stage_size == 0) {
    OTA_DEBUG_PRINTLN("stage buffer alloc failed, falling back to unbuffered writes");
  }

  uint32_t free_kb = nrf52OtaStageSize() / 1024UL;
  // gz=1 means 'send me a gzip stream'. Unlike the ESP32 it is not optional
  // here: a raw image does not fit alongside the running firmware.
  sprintf(reply, "OK - OTA ready (%lukB free, blk=%u, gz=1, nack=miss)",
          (unsigned long) free_kb, (unsigned int) flushBlockBytes());
  OTA_DEBUG_PRINTLN("session armed, stage=%lu kB, blk=%u",
                    (unsigned long) free_kb, (unsigned int) flushBlockBytes());
  return true;
}

// Everything received is verified, then recorded so the applier picks it up at
// the next boot. This is where an update actually becomes pending.
bool NRF52OTAController::armRecord(char reply[]) {
  flash_nrf5x_flush();

  const uint8_t *stream = (const uint8_t *) nrf52OtaStageStart();

  if (_md5[0]) {
    uint8_t digest[16];
    char got[33];
    ota_md5_final((ota_md5_ctx *) _md5_ctx, digest);
    bytesToHex(digest, 16, got);
    if (strcasecmp(got, _md5) != 0) {
      OTA_DEBUG_PRINTLN("end failed: MD5 mismatch (%s != %s)", got, _md5);
      strcpy(reply, "Err - MD5 mismatch");
      return false;
    }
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
  if (_md5[0]) {
    size_t n = 0;
    decodeHex(_md5, 32, rec.md5, sizeof(rec.md5), &n);
    rec.flags |= NRF52_OTA_FLAG_HAS_MD5;
  }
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
  if (!nrf52OtaDryRun(cause, sizeof(cause))) {
    OTA_DEBUG_PRINTLN("end failed: %s", cause);
    flash_nrf5x_erase(nrf52OtaRecordPage());   // disarm, keep running the old firmware
    snprintf(reply, 96, "Err - %s", cause);
    return false;
  }

  OTA_DEBUG_PRINTLN("image verified and armed, %lu -> %lu bytes",
                    (unsigned long) _flashed_size, (unsigned long) isize);
  return true;
}

bool NRF52OTAController::handleCommand(const char *command, char reply[]) {
  expireIfIdle();
  if (_armed || _active) {
    _last_activity_millis = millis();
  }
  const char *sub = skipSpaces(command);

  if (*sub == 0 || strcmp(sub, "help") == 0) {
    strcpy(reply, "OTA: begin/write/end/status/abort/dryrun");
    return true;
  }

  if (strncmp(sub, "status", 6) == 0 && (sub[6] == 0 || sub[6] == ' ')) {
    if (_active) {
      // A complete block is written to flash here, when the client asks for
      // status, rather than from the write that completed it: that write
      // usually arrives in the middle of a burst, and every chunk behind the
      // flush was lost. A client waiting for this reply is silent.
      if (_stage_size > 0 && !flushStage(reply)) return true;   // reply set by the failed flush
      sprintf(reply, "OTA active %lu/%lu nack=miss blk=%u",
              (unsigned long) _received_size, (unsigned long) _expected_size,
              (unsigned int) flushBlockBytes());
      appendMissList(reply, 140);
    } else if (_awaiting_reboot_since != 0) {
      strcpy(reply, "OTA staged, reboot now");
    } else if (_armed) {
      strcpy(reply, "OTA armed");
    } else if (nrf52OtaLastApplyResult()[0]) {
      snprintf(reply, 140, "OTA idle (last apply %s)", nrf52OtaLastApplyResult());
    } else {
      strcpy(reply, "OTA idle");
    }
    return true;
  }

  if (strncmp(sub, "dryrun", 6) == 0 && (sub[6] == 0 || sub[6] == ' ')) {
    char cause[48];
    bool ok = nrf52OtaDryRun(cause, sizeof(cause));
    snprintf(reply, 140, "%s - dryrun %s", ok ? "OK" : "Err", cause);
    return true;
  }

  if (strncmp(sub, "abort", 5) == 0 && (sub[5] == 0 || sub[5] == ' ')) {
    abortUpdate();
    flash_nrf5x_erase(nrf52OtaRecordPage());
    clearState();
    OTA_DEBUG_PRINTLN("aborted");
    strcpy(reply, "OK - OTA aborted");
    return true;
  }

  if (strncmp(sub, "begin", 5) == 0 && (sub[5] == 0 || sub[5] == ' ')) {
    if (!_armed) {
      OTA_DEBUG_PRINTLN("begin rejected: not armed");
      strcpy(reply, "Err - run 'start ota' first");
      return true;
    }
    // The reply to 'begin' gets lost like any other packet. As long as not a
    // single byte has arrived, a second 'begin' may be the client retrying the
    // first one: let it through to the parser, and compare below. Once data
    // has come in, a 'begin' can only be a mistake.
    const bool begin_retry = _active;
    if (_active && (_received_size != 0 || _flashed_size != 0
                    || _stage_range_count != 0 || _stream_started)) {
      OTA_DEBUG_PRINTLN("begin rejected: OTA already running");
      strcpy(reply, "Err - OTA already running");
      return true;
    }

    sub = skipSpaces(sub + 5);
    if (*sub == 0) {
      strcpy(reply, "Err - ota begin <size> [md5] [ack_every]");
      return true;
    }

    char *endptr = nullptr;
    unsigned long size_ul = strtoul(sub, &endptr, 10);
    if (endptr == sub || size_ul == 0) {
      OTA_DEBUG_PRINTLN("begin rejected: bad size");
      strcpy(reply, "Err - bad OTA size");
      return true;
    }
    sub = skipSpaces(endptr);

    bool has_md5 = false;
    uint16_t ack_every = 1;
    char md5[33];
    memset(md5, 0, sizeof(md5));
    if (*sub != 0) {
      const char *tok1 = sub;
      const char *tok1_end = tok1;
      while (*tok1_end && *tok1_end != ' ') {
        tok1_end++;
      }
      size_t tok1_len = (size_t)(tok1_end - tok1);

      bool tok1_is_md5 = (tok1_len == 32);
      if (tok1_is_md5) {
        for (size_t i = 0; i < tok1_len; i++) {
          if (!isValidHexChar(tok1[i])) {
            tok1_is_md5 = false;
            break;
          }
        }
      }

      if (tok1_is_md5) {
        memcpy(md5, tok1, 32);
        has_md5 = true;
        sub = skipSpaces(tok1_end);
      } else {
        char *ack_end = nullptr;
        unsigned long ack_ul = strtoul(tok1, &ack_end, 10);
        if (ack_end == tok1 || ack_end != tok1_end) {
          if (tok1_len == 32) {
            OTA_DEBUG_PRINTLN("begin rejected: bad md5 value");
            strcpy(reply, "Err - bad MD5 value");
          } else {
            OTA_DEBUG_PRINTLN("begin rejected: bad ack_every token");
            strcpy(reply, "Err - bad ack_every");
          }
          return true;
        }
        if (ack_ul < 1 || ack_ul > 64) {
          OTA_DEBUG_PRINTLN("begin rejected: bad ack_every %lu", ack_ul);
          strcpy(reply, "Err - ack_every range 1..64");
          return true;
        }
        ack_every = (uint16_t) ack_ul;
        sub = skipSpaces(tok1_end);
      }

      if (*sub != 0) {
        const char *tok2 = sub;
        const char *tok2_end = tok2;
        while (*tok2_end && *tok2_end != ' ') {
          tok2_end++;
        }
        char *ack_end = nullptr;
        unsigned long ack_ul = strtoul(tok2, &ack_end, 10);
        if (ack_end == tok2 || ack_end != tok2_end) {
          OTA_DEBUG_PRINTLN("begin rejected: bad ack_every token");
          strcpy(reply, "Err - bad ack_every");
          return true;
        }
        if (ack_ul < 1 || ack_ul > 64) {
          OTA_DEBUG_PRINTLN("begin rejected: bad ack_every %lu", ack_ul);
          strcpy(reply, "Err - ack_every range 1..64");
          return true;
        }
        ack_every = (uint16_t) ack_ul;
        sub = skipSpaces(tok2_end);
      }

      if (*sub != 0) {
        OTA_DEBUG_PRINTLN("begin rejected: too many args");
        strcpy(reply, "Err - too many args");
        return true;
      }
    }

    if (begin_retry) {
      // Same size, same MD5, same ack cadence: this is the 'begin' already
      // accepted, so it gets the answer the first one got and changes
      // nothing. Anything else is a different transfer trying to start on top
      // of this one.
      if ((size_t) size_ul == _expected_size
          && ack_every == _ack_every_chunks
          && strcasecmp(md5, _md5) == 0) {
        OTA_DEBUG_PRINTLN("begin repeated, nothing received yet: same answer");
        strcpy(reply, "OK - OTA begin");
      } else {
        OTA_DEBUG_PRINTLN("begin rejected: OTA already running");
        strcpy(reply, "Err - OTA already running");
      }
      return true;
    }

    if ((size_t) size_ul > nrf52OtaStageSize()) {
      OTA_DEBUG_PRINTLN("begin failed: stream larger than the staging area (%lu > %lu)",
                        size_ul, (unsigned long) nrf52OtaStageSize());
      strcpy(reply, "Err - image too big");
      return true;
    }

    _md5_ctx = malloc(sizeof(ota_md5_ctx));
    if (_md5_ctx == NULL) {
      OTA_DEBUG_PRINTLN("begin failed: no RAM for the hash context");
      strcpy(reply, "Err - no mem");
      return true;
    }
    ota_md5_init((ota_md5_ctx *) _md5_ctx);

    // Any previously armed update is superseded by this transfer. Clear it now
    // so an aborted transfer can never leave the old record pointing at a
    // staging area that is being overwritten underneath it.
    flash_nrf5x_flush();
    flash_nrf5x_erase(nrf52OtaRecordPage());

    _active = true;
    _stream_started = false;
    memcpy(_md5, md5, sizeof(_md5));
    _expected_size = (size_t) size_ul;
    _received_size = 0;
    _flashed_size = 0;
    _stage_base = 0;
    _stage_range_count = 0;
    _next_progress_log = OTA_PROGRESS_LOG_STEP_BYTES;
    _ack_every_chunks = ack_every;
    _chunks_since_ack = 0;
    OTA_DEBUG_PRINTLN("begin ok, size=%lu md5=%s ack_every=%u",
                      (unsigned long) _expected_size,
                      has_md5 ? md5 : "(none)",
                      (unsigned int) _ack_every_chunks);
    strcpy(reply, "OK - OTA begin");
    return true;
  }

  if (strncmp(sub, "write", 5) == 0 && (sub[5] == 0 || sub[5] == ' ')) {
    if (!_active) {
      OTA_DEBUG_PRINTLN("write rejected: not started");
      strcpy(reply, "Err - OTA not started");
      return true;
    }

    sub = skipSpaces(sub + 5);
    if (*sub == 0) {
      OTA_DEBUG_PRINTLN("write rejected: missing chunk");
      strcpy(reply, "Err - missing OTA chunk");
      return true;
    }

    const char *hex_start = sub;
    size_t expected_offset = _received_size;

    // optional format: ota write <offset> <hex>
    const char *sp = sub;
    while (*sp && *sp != ' ') {
      sp++;
    }
    if (*sp == ' ') {
      char *endptr = nullptr;
      unsigned long offset = strtoul(sub, &endptr, 10);
      if (endptr && endptr > sub && endptr == sp) {
        expected_offset = (size_t) offset;
        hex_start = skipSpaces(sp);
      }
    }

    size_t hex_len = strlen(hex_start);
    sub = hex_start;
    while (hex_len > 0 && sub[hex_len - 1] == ' ') {
      hex_len--;
    }
    if (hex_len == 0) {
      OTA_DEBUG_PRINTLN("write rejected: empty hex");
      strcpy(reply, "Err - missing OTA chunk");
      return true;
    }

    uint8_t chunk[OTA_CMD_MAX_CHUNK_BYTES];
    size_t chunk_len = 0;
    if (!decodeHex(sub, hex_len, chunk, sizeof(chunk), &chunk_len)) {
      OTA_DEBUG_PRINTLN("write rejected: bad hex");
      strcpy(reply, "Err - bad OTA hex");
      return true;
    }

    return writeChunk(expected_offset, chunk, chunk_len, reply);
  }

  if (strncmp(sub, "end", 3) == 0 && (sub[3] == 0 || sub[3] == ' ')) {
    if (!_active) {
      // 'end' costs several seconds here (the image is decompressed before
      // being armed), which is ample time for the reply to be lost and the
      // client to retry. Answering the retry with 'not started' would fail a
      // transfer that in fact succeeded, so a repeat of 'end' while an update
      // is already armed simply repeats the answer.
      if (_awaiting_reboot_since != 0) {
        OTA_DEBUG_PRINTLN("end repeated: image already staged");
        strcpy(reply, "OK - OTA staged, reboot now");
        return true;
      }
      OTA_DEBUG_PRINTLN("end rejected: not started");
      strcpy(reply, "Err - OTA not started");
      return true;
    }
    if (_received_size != _expected_size) {
      OTA_DEBUG_PRINTLN("end rejected: size mismatch %lu/%lu",
                        (unsigned long) _received_size,
                        (unsigned long) _expected_size);
      sprintf(reply, "Err - size mismatch (%lu/%lu)", (unsigned long)_received_size, (unsigned long)_expected_size);
      return true;
    }

    if (!flushStage(reply)) {
      return true;  // reply set by the failed flush
    }

    if (!_stream_started || _flashed_size != _expected_size) {
      OTA_DEBUG_PRINTLN("end rejected: %lu of %lu bytes reached flash",
                        (unsigned long) _flashed_size, (unsigned long) _expected_size);
      strcpy(reply, "Err - OTA not started");
      return true;
    }

    if (!armRecord(reply)) {
      clearState();
      return true;   // reply set by armRecord
    }

    OTA_DEBUG_PRINTLN("end ok, image staged");
    clearState();
    // Stay awake for the reboot command that follows (see NRF52_OTA_REBOOT_GRACE_MS).
    _awaiting_reboot_since = millis();
    if (_awaiting_reboot_since == 0) _awaiting_reboot_since = 1;   // 0 means 'not waiting'
    strcpy(reply, "OK - OTA staged, reboot now");
    return true;
  }

  OTA_DEBUG_PRINTLN("unknown command: %s", sub);
  strcpy(reply, "Err - unknown OTA cmd");
  return true;
}

bool NRF52OTAController::writeChunk(size_t offset, const uint8_t *chunk, size_t chunk_len, char reply[]) {
  if (!_active) {
    OTA_DEBUG_PRINTLN("write rejected: not started");
    strcpy(reply, "Err - OTA not started");
    return true;
  }
  if (chunk_len == 0) {
    OTA_DEBUG_PRINTLN("write rejected: empty chunk");
    strcpy(reply, "Err - empty OTA chunk");
    return true;
  }
  // Written as two compares so a huge offset cannot wrap 'offset + chunk_len'
  // around 32 bits and slip under the limit.
  if (offset > _expected_size || chunk_len > _expected_size - offset) {
    OTA_DEBUG_PRINTLN("write rejected: overflow");
    strcpy(reply, "Err - OTA overflow");
    return true;
  }

  bool was_contiguous = (offset == _received_size);

  if (_stage_size > 0) {
    // Out-of-order acceptance within the current staging block: the stage is
    // random-access RAM, so a chunk landing past a lost one is stored at its
    // place instead of being rejected (holes are advertised via 'miss=' in the
    // status reply). Data leaves the stage - towards the flash, which is
    // strictly sequential - only as complete blocks.
    const uint8_t *src = chunk;
    size_t off = offset;
    size_t remaining = chunk_len;
    bool consumed_any = false;

    while (remaining > 0) {
      if (off < _stage_base) {  // duplicate of already-flushed data: idempotent
        size_t skip = _stage_base - off;
        if (skip > remaining) skip = remaining;
        off += skip;
        src += skip;
        remaining -= skip;
        consumed_any = true;
        continue;
      }

      size_t extent = stageExtent();
      size_t win_end = _stage_base + extent;
      if (extent != 0 && off >= win_end && stagePrefix() == extent) {
        // The complete block normally waits for the STATUS that flushes it.
        // Data for the next one means the client moved on without asking:
        // flush now rather than drop it.
        if (!flushStage(reply)) return true;  // reply set by the failed flush
        continue;
      }
      if (extent == 0 || off >= win_end) {
        if (!consumed_any) {
          OTA_DEBUG_PRINTLN("write rejected: bad offset %lu expected %lu",
                            (unsigned long) off, (unsigned long) _received_size);
          sprintf(reply, "Err - offset %lu expected %lu",
                  (unsigned long) off, (unsigned long) _received_size);
          return true;
        }
        OTA_DEBUG_PRINTLN("write tail dropped at %lu (window end %lu)",
                          (unsigned long) off, (unsigned long) win_end);
        break;
      }

      size_t n = win_end - off;
      if (n > remaining) n = remaining;
      size_t rel = off - _stage_base;
      if (!insertStageRange(rel, rel + n)) {
        // Range table full: degrade to sequential-only for this chunk.
        if (!consumed_any) {
          OTA_DEBUG_PRINTLN("write rejected: range table full at %lu (done %lu)",
                            (unsigned long) off, (unsigned long) _received_size);
          sprintf(reply, "Err - offset %lu expected %lu",
                  (unsigned long) off, (unsigned long) _received_size);
          return true;
        }
        break;
      }
      memcpy(_stage + rel, src, n);
      off += n;
      src += n;
      remaining -= n;
      consumed_any = true;

      _received_size = _stage_base + stagePrefix();
    }
  } else {
    // No staging buffer (alloc failed): strict sequential mode.
    if (!was_contiguous) {
      OTA_DEBUG_PRINTLN("write rejected: bad offset %lu expected %lu",
                        (unsigned long) offset,
                        (unsigned long) _received_size);
      sprintf(reply, "Err - offset %lu expected %lu", (unsigned long) offset, (unsigned long) _received_size);
      return true;
    }
    if (!writePayload(chunk, chunk_len, reply)) {
      return true;
    }
    _received_size += chunk_len;
  }

  if (_received_size >= _next_progress_log || _received_size == _expected_size) {
    OTA_DEBUG_PRINTLN("progress %lu/%lu",
                      (unsigned long) _received_size,
                      (unsigned long) _expected_size);
    _next_progress_log = _received_size + OTA_PROGRESS_LOG_STEP_BYTES;
  }

  if (!was_contiguous) {
    // Accepted into the block, but not contiguous: reply the legacy offset
    // error so rewind-based clients resync as they always did (suppressed in
    // binary transport, where recovery is 'miss='-driven instead).
    sprintf(reply, "Err - offset %lu expected %lu",
            (unsigned long) offset, (unsigned long) _received_size);
    return true;
  }

  _chunks_since_ack++;

  bool should_ack_now = (_ack_every_chunks <= 1)
                     || (_chunks_since_ack >= _ack_every_chunks)
                     || (_received_size == _expected_size);
  if (should_ack_now) {
    _chunks_since_ack = 0;
    strcpy(reply, "OK");
  } else {
    reply[0] = 0;  // suppress intermediate ack to reduce return traffic
  }
  return true;
}

// Append the next slice of the stream to the staging area. Strictly
// sequential: _flashed_size is the write cursor.
bool NRF52OTAController::writePayload(const uint8_t *data, size_t len, char reply[]) {
  if (!_stream_started) {
    // The applier can only deal with gzip, and the size budget assumes it: a
    // raw image the size of the running firmware does not fit in staging.
    if (len < 2 || data[0] != 0x1f || data[1] != 0x8b) {
      OTA_DEBUG_PRINTLN("write rejected: not a gzip stream");
      strcpy(reply, "Err - gzip image required");
      clearState();
      return false;
    }
    _stream_started = true;
  }

  if (_flashed_size + len > nrf52OtaStageSize()) {
    OTA_DEBUG_PRINTLN("write failed: staging area overflow at %lu",
                      (unsigned long) _flashed_size);
    strcpy(reply, "Err - staging overflow");
    clearState();
    return false;
  }

  ota_md5_update((ota_md5_ctx *) _md5_ctx, data, len);

  if (flash_nrf5x_write(nrf52OtaStageStart() + _flashed_size, data, len) < 0) {
    OTA_DEBUG_PRINTLN("write failed: flash error at %lu", (unsigned long) _flashed_size);
    strcpy(reply, "Err - flash write failed");
    clearState();
    return false;
  }
  _flashed_size += len;
  return true;
}

bool NRF52OTAController::flushStage(char reply[]) {
  size_t extent = stageExtent();
  if (extent == 0 || stagePrefix() < extent) {
    return true;  // block incomplete (holes or nothing staged): nothing to flush
  }
  if (!writePayload(_stage, extent, reply)) {
    return false;  // fatal, state cleared by writePayload
  }
  _stage_base += extent;
  _stage_range_count = 0;
  _received_size = _stage_base;
  return true;
}

bool NRF52OTAController::handleBinaryCommand(uint8_t opcode, const uint8_t *payload, size_t payload_len, char reply[]) {
  if (reply == NULL) {
    return false;
  }

  if (payload == NULL && payload_len > 0) {
    strcpy(reply, "Err - bad payload");
    return true;
  }

  expireIfIdle();
  if (_armed || _active) {
    _last_activity_millis = millis();
  }

  switch (opcode) {
    case BIN_OP_START:
      return startSession("binary", reply);

    case BIN_OP_BEGIN: {
      if (payload_len < 5) {
        strcpy(reply, "Err - bad begin payload");
        return true;
      }

      uint32_t size = (uint32_t) payload[0]
                    | ((uint32_t) payload[1] << 8)
                    | ((uint32_t) payload[2] << 16)
                    | ((uint32_t) payload[3] << 24);
      uint8_t ack_every = payload[4];
      if (ack_every < 1 || ack_every > 64) {
        strcpy(reply, "Err - ack_every range 1..64");
        return true;
      }

      if (payload_len >= 21) {
        char md5_hex[33];
        bytesToHex(&payload[5], 16, md5_hex);

        char cmd[96];
        snprintf(cmd, sizeof(cmd), "begin %lu %s %u",
                 (unsigned long) size, md5_hex, (unsigned int) ack_every);
        return handleCommand(cmd, reply);
      }

      char cmd[48];
      snprintf(cmd, sizeof(cmd), "begin %lu %u",
               (unsigned long) size, (unsigned int) ack_every);
      return handleCommand(cmd, reply);
    }

    case BIN_OP_WRITE: {
      // Binary write payload layout:
      //   <offset:u32 little-endian><chunk_len:u8><chunk_bytes...>
      bool ok = true;
      if (payload_len >= 6) {
        uint32_t offset = (uint32_t) payload[0]
                        | ((uint32_t) payload[1] << 8)
                        | ((uint32_t) payload[2] << 16)
                        | ((uint32_t) payload[3] << 24);
        uint8_t declared_len = payload[4];
        if (declared_len >= 1 && declared_len <= OTA_CMD_MAX_CHUNK_BYTES
            && payload_len >= (size_t)(5 + declared_len)) {
          ok = writeChunk((size_t) offset, &payload[5], declared_len, reply);
        }
      }
      // Binary transport: suppress EVERY per-write reply. The radio is
      // half-duplex, so replying mid-batch blinds the receiver while the client
      // is still streaming. Progress and resync go through BIN_OP_STATUS.
      reply[0] = 0;
      return ok;
    }

    case BIN_OP_END:
      return handleCommand("end", reply);

    case BIN_OP_STATUS:
      return handleCommand("status", reply);

    case BIN_OP_ABORT:
      return handleCommand("abort", reply);

    default:
      strcpy(reply, "Err - unknown OTA bin cmd");
      return true;
  }
}

#endif
