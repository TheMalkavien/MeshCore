#if defined(RP2040_PLATFORM)

#include "RP2040OTA.h"

#include <Arduino.h>
#include <LittleFS.h>
#include <Updater.h>
#if __has_include(<pico_base/pico/ota_command.h>)
  #include <pico_base/pico/ota_command.h>   // _OTA_COMMAND_FILE, as PicoOTA and the OTA stub use it
#endif
#include <ctype.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

#define OTA_CMD_MAX_CHUNK_BYTES  160
#define OTA_PROGRESS_LOG_STEP_BYTES 4096

// A session that stays armed/active with no OTA traffic (client gone, lost
// abort packet) would otherwise inhibit sleep and hold the OTA clock profile
// forever. After this idle window the session is safely discarded on the next
// OTA command, and isSleepInhibited() reports false so boards restore their
// active clock profile.
#ifndef RP2040_OTA_SESSION_TIMEOUT_MS
  #define RP2040_OTA_SESSION_TIMEOUT_MS (5UL * 60UL * 1000UL)
#endif

// A successful 'end' leaves the UF2 staged but the node still has to reset to
// flash it, and the client's reboot command is a plain fire-and-forget packet.
// The session is over at that point, so power management would resume immediately
// (dropping the clock and core voltage) and the node could miss exactly that
// packet - leaving a verified image waiting for a manual reset. Hold the active
// profile for this long afterwards; if the reboot never comes the node simply
// resumes normal behaviour.
#ifndef RP2040_OTA_REBOOT_GRACE_MS
  #define RP2040_OTA_REBOOT_GRACE_MS (60UL * 1000UL)
#endif

// RAM staging buffer: chunks accumulate here and hit the flash (LittleFS) only
// once per buffer-full. Every flash flush freezes the RP2040 (~50ms per 4KB
// sector) and the OTA client must checkpoint around each freeze, so a bigger
// staging block means 4x fewer mandatory checkpoints (the dominant transfer
// cost over slow links). The active block size is advertised in the 'start
// ota' reply as 'blk=' so the client aligns its checkpoints.
#ifndef RP2040_OTA_STAGE_BUFFER_BYTES
  #define RP2040_OTA_STAGE_BUFFER_BYTES 16384
#endif

// Stage ranges are stored as uint16_t offsets into the buffer (end inclusive of
// the buffer size itself).
static_assert(RP2040_OTA_STAGE_BUFFER_BYTES <= 65535,
              "stage buffer must fit StageRange's uint16_t offsets");

// The Updater library's own internal buffer: flash gels happen at this
// granularity when staging is unavailable.
#define OTA_UPDATER_INTERNAL_BLOCK 4096

// The two files the framework works with: Update stores the image in the first
// and, on a verified 'end', PicoOTA writes the second - the command the OTA stub
// executes at the next boot, copying the image over the application.
#define OTA_IMAGE_FILE "firmware.bin"   // fixed by the framework's Updater
#ifndef _OTA_COMMAND_FILE
  #define _OTA_COMMAND_FILE "otacommand.bin"
#endif

// Off by default: these go to USB Serial, and a host that holds the port open
// without reading makes each print block for up to a second - mid-transfer,
// that is a deaf receiver.
#ifndef RP2040_OTA_SERIAL_DEBUG
  #define RP2040_OTA_SERIAL_DEBUG 0
#endif

#if RP2040_OTA_SERIAL_DEBUG
  #define OTA_DEBUG_PRINTLN(F, ...) Serial.printf("[OTA] " F "\n", ##__VA_ARGS__)
#else
  #define OTA_DEBUG_PRINTLN(...)
#endif

RP2040OTAController::RP2040OTAController() {
  _stage = NULL;
  _stage_size = 0;
  _stage_base = 0;
  _stage_range_count = 0;
  _last_error[0] = 0;
  clearState();
}

void RP2040OTAController::clearState() {
  _armed = false;
  _active = false;
  _staged = false;
  _reboot_grace = false;
  _awaiting_reboot_since = 0;
  _begin_has_md5 = false;
  _begin_md5[0] = 0;
  _expected_size = 0;
  _received_size = 0;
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
  _image_checked = false;
}

size_t RP2040OTAController::stageExtent() const {
  if (_stage_size == 0 || _expected_size <= _stage_base) return 0;
  size_t left = _expected_size - _stage_base;
  return left < _stage_size ? left : _stage_size;
}

size_t RP2040OTAController::stagePrefix() const {
  if (_stage_range_count == 0 || _stage_ranges[0].start != 0) return 0;
  return _stage_ranges[0].end;
}

bool RP2040OTAController::insertStageRange(size_t start, size_t end) {
  int i = 0;
  while (i < _stage_range_count && _stage_ranges[i].end < start) i++;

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
    if (_stage_ranges[j].end > _stage_ranges[i].end) _stage_ranges[i].end = _stage_ranges[j].end;
    j++;
  }
  if (j > i + 1) {
    memmove(&_stage_ranges[i + 1], &_stage_ranges[j],
            (_stage_range_count - j) * sizeof(StageRange));
    _stage_range_count -= (uint8_t)(j - i - 1);
  }
  return true;
}

void RP2040OTAController::appendMissList(char reply[], size_t max_len) const {
  if (_stage_range_count == 0) return;
  size_t len = strlen(reply);
  int added = 0;
  size_t hole_start = 0;
  const size_t extent = stageExtent();
  // One pass past the last range reports the hole between it and the end of
  // the block too: without it the tail of a block was never listed and had to
  // be recovered by a rewind.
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

bool RP2040OTAController::stageCovers(size_t start, size_t end) const {
  for (int k = 0; k < _stage_range_count; k++) {
    if (_stage_ranges[k].start <= start && _stage_ranges[k].end >= end) return true;
  }
  return false;
}

// ' mb=<base>:<chunk>:<hex>' - one bit per client chunk slot of the current
// block, slot i = [base + i*chunk, +chunk), set when it is not fully received.
// Least significant bit first, four bits per hex digit. Unlike the hole list it
// is complete (every slot, tail included) in ~32 chars for a 16 KiB block of
// 132 B chunks. Omitted when it does not fit; the client then has 'done'.
void RP2040OTAController::appendMissBitmap(char reply[], size_t max_len, uint8_t chunk) const {
  const size_t extent = stageExtent();
  if (extent == 0 || chunk == 0) return;
  const size_t slots = (extent + chunk - 1) / chunk;
  const size_t digits = (slots + 3) / 4;
  size_t len = strlen(reply);
  char head[32];
  int n = snprintf(head, sizeof(head), " mb=%lu:%u:", (unsigned long) _stage_base, (unsigned int) chunk);
  if (n <= 0 || len + (size_t) n + digits >= max_len) return;
  strcpy(reply + len, head);
  char *dst = reply + len + n;
  static const char kHex[] = "0123456789abcdef";
  for (size_t d = 0; d < digits; d++) {
    uint8_t nibble = 0;
    for (size_t b = 0; b < 4; b++) {
      size_t slot = d * 4 + b;
      if (slot >= slots) break;
      size_t start = slot * chunk;
      size_t end = start + chunk < extent ? start + chunk : extent;
      if (!stageCovers(start, end)) nibble |= (uint8_t)(1u << b);
    }
    dst[d] = kHex[nibble];
  }
  dst[digits] = 0;
}

// A complete block is written to flash here, when the client asks for status,
// rather than from the write that completed it. The write usually arrives in
// the middle of a burst, and a flush keeps interrupts off for ~0.25 s (up to
// ~2 s): every chunk behind it was lost. A client waiting for this reply is
// silent, so nothing is missed.
void RP2040OTAController::buildStatus(char reply[], uint8_t bitmap_chunk) {
  if (_active) {
    if (_stage_size > 0 && !flushStage(reply)) return;   // reply set by the failed flush
    sprintf(reply, "OTA active %lu/%lu nack=miss blk=%u",
            (unsigned long) _received_size, (unsigned long) _expected_size,
            (unsigned int) flushBlockBytes());
    if (bitmap_chunk) {
      appendMissBitmap(reply, 150, bitmap_chunk);
    } else {
      appendMissList(reply, 140);
    }
  } else if (_staged) {
    strcpy(reply, "OTA staged, reboot now");
  } else if (_armed) {
    strcpy(reply, "OTA armed");
  } else if (_last_error[0]) {
    strcpy(reply, _last_error);
  } else {
    strcpy(reply, "OTA idle");
  }
}

// Address of the vector table an image expects to run from, read from its first
// bytes. A standard image starts with the 256 B boot2 and keeps its vectors at
// +0x100; images linked behind a bootloader (ESP32 flasher, dual OTA) start with
// them. The reset handler follows the table, so its 4 KiB page is the link origin.
// 0 when the bytes do not look like an RP2040 image.
static uint32_t imageVectorTable(const uint8_t *p, size_t len) {
  auto rd = [p](size_t o) { uint32_t v; memcpy(&v, p + o, 4); return v; };
  auto looks = [&](size_t o) {
    if (len < o + 8) return false;
    uint32_t sp = rd(o), reset = rd(o + 4), addr = reset & ~1u;
    return (sp & 3u) == 0 && sp >= 0x20000000u && sp <= 0x20082000u
        && (reset & 1u) && addr >= 0x10000000u && addr < 0x11000000u;
  };
  if (looks(0)) return rd(4) & ~0xFFFu;
  if (looks(0x100)) return (rd(0x104) & ~0xFFFu) + 0x100;
  return 0;
}

// Start of this node's own image in flash (every linker script defines it at
// the FLASH origin: 0x10000000, 0x10004000 behind the ESP32 flasher, 0x10007000
// for dual OTA).
extern "C" uint8_t __flash_binary_start[];

// The layout this node runs from: the same rule applied to its own image, so it
// compares like for like with an incoming one. Not VTOR: the SDK copies the
// vector table to RAM at boot (runtime_init_install_ram_vector_table), and VTOR
// then reads 0x20000000 on every build - which made every image look foreign.
static uint32_t nodeVectorTable() {
  return imageVectorTable(__flash_binary_start, 0x108);
}

// Refuses, as soon as the first bytes are in, an image linked for another flash
// layout: a standard image on a node behind the ESP32 flasher or the dual OTA
// shim (or the reverse) does not boot. Better to stop now than after a transfer.
bool RP2040OTAController::checkImageVectors(char reply[]) {
  if (_image_checked || _stage_base != 0 || stagePrefix() < 0x108) return true;
  _image_checked = true;
  if (_stage[0] == 0x1f && _stage[1] == 0x8b) return true;   // gzip: decompressed by the bootloader
  const uint32_t image_vtor = imageVectorTable(_stage, stagePrefix());
  const uint32_t node_vtor = nodeVectorTable();
  if (node_vtor == 0 || image_vtor == node_vtor) return true;   // own layout unknown: do not block
  snprintf(_last_error, sizeof(_last_error), "Err - wrong image: vtor %08lx, node %08lx",
           (unsigned long) image_vtor, (unsigned long) node_vtor);
  OTA_DEBUG_PRINTLN("%s", _last_error);
  discardUpdate();
  clearState();
  strcpy(reply, _last_error);
  return false;
}

size_t RP2040OTAController::flushBlockBytes() const {
  return _stage_size > 0 ? _stage_size : OTA_UPDATER_INTERNAL_BLOCK;
}

// One-shot: once the window has elapsed the flag is dropped for good, so the
// comparison is never evaluated again after millis() has wrapped.
bool RP2040OTAController::rebootGraceActive() const {
  if (!_reboot_grace) return false;
  if ((uint32_t)(millis() - _awaiting_reboot_since) < RP2040_OTA_REBOOT_GRACE_MS) return true;
  _reboot_grace = false;
  return false;
}

bool RP2040OTAController::isSleepInhibited() const {
  if (rebootGraceActive()) {
    return true;
  }
  return (_armed || _active) && !sessionExpired();
}

bool RP2040OTAController::sessionExpired() const {
  if (!_armed && !_active) return false;
  return (uint32_t)(millis() - _last_activity_millis) > RP2040_OTA_SESSION_TIMEOUT_MS;
}

void RP2040OTAController::expireIfIdle() {
  if (!sessionExpired()) return;
  OTA_DEBUG_PRINTLN("session idle > %lu ms, auto-abort", (unsigned long) RP2040_OTA_SESSION_TIMEOUT_MS);
  discardUpdate();
  clearState();
}

void RP2040OTAController::tick() {
  rebootGraceActive();   // retires an elapsed reboot grace even if nobody asks isSleepInhibited()
  if (_armed || _active) expireIfIdle();
}

// True when the command file holds a command the OTA stub would still act on.
// Its mere presence proves nothing: after flashing, the stub erases the file's
// data block behind LittleFS's back, so a spent command still has its directory
// entry and reads back as 0xFF. Same signature test as the stub's has_ota().
static bool otaCommandArmed() {
  File f = LittleFS.open(_OTA_COMMAND_FILE, "r");   // invalid when the fs is not mounted
  if (!f) return false;
  uint8_t sign[8];
  bool armed = f.read(sign, sizeof(sign)) == (int) sizeof(sign) && memcmp(sign, "Pico OTA", sizeof(sign)) == 0;
  f.close();
  return armed;
}

void RP2040OTAController::cleanupAfterBoot() {
  // Meant for boot; called any later it must not touch a live or staged update.
  if (_armed || _active || _staged || Update.isRunning()) return;
  // The stock OTA stub only runs when the image sits at the start of flash.
  // There, a command still armed once the application is up is one the stub
  // did not get through: leave it and its image alone. Behind another
  // bootloader (UART bootloader, dual OTA shim) nothing ever executes a stock
  // command, and whatever does consume firmware.bin did so before this
  // application started - so the leftovers are always dead weight.
  const bool stock_layout = ((uintptr_t) __flash_binary_start == 0x10000000u);
  if (stock_layout && otaCommandArmed()) return;
  // Both are no-ops (no flash write) when the file is absent, and fail harmlessly
  // when LittleFS is not mounted. The image is otherwise never reclaimed: it
  // would keep a firmware's worth of the small filesystem busy until the next OTA.
  LittleFS.remove(_OTA_COMMAND_FILE);   // spent command, if any
  LittleFS.remove(OTA_IMAGE_FILE);
}

// Abandons the update and everything it left on the filesystem. The command goes
// first: while it is armed the stub flashes whatever firmware.bin holds at the
// next boot, and a power cut between the two removals must not leave it pointing
// at a missing or partial image. Never used after a successful 'end' - the stub
// needs both files at the reboot. Update may still hold firmware.bin open (it
// only closes it on success); LittleFS detaches such a handle on removal, and
// its blocks are released when the next Update.begin() replaces it.
void RP2040OTAController::discardUpdate() {
  abortUpdate();
  LittleFS.remove(_OTA_COMMAND_FILE);
  LittleFS.remove(OTA_IMAGE_FILE);
}

void RP2040OTAController::abortUpdate() {
  // Update.end(true) must NEVER be used to abandon a session: with
  // evenIfRemaining=true the framework finalizes whatever was received and,
  // if no MD5 mismatch stops it, stages the truncated image for flashing on
  // the next boot. end(false) takes the reset path mid-transfer. If the
  // transfer happens to be 100% received, the poisoned MD5 below forces the
  // verification to fail. In arduino-pico 5.6.0 every failure goes through
  // _setError(), which resets the Updater, so one end() always leaves it idle;
  // the second one is only a guard for a framework whose MD5-mismatch branch
  // would return without resetting.
  if (!Update.isRunning()) {
    Update.clearError();
    return;
  }
  Update.setMD5("00000000000000000000000000000000");
  if (!Update.end(false) && Update.isRunning()) {
    Update.end(false);
  }
  Update.clearError();
}

const char *RP2040OTAController::skipSpaces(const char *p) {
  while (*p == ' ') {
    p++;
  }
  return p;
}

bool RP2040OTAController::isValidHexChar(char c) {
  return (c >= '0' && c <= '9') ||
         (c >= 'a' && c <= 'f') ||
         (c >= 'A' && c <= 'F');
}

bool RP2040OTAController::decodeHex(const char *hex, size_t hex_len, uint8_t *out, size_t max_out, size_t *out_len) {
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

bool RP2040OTAController::startSession(const char *id, char reply[]) {
  OTA_DEBUG_PRINTLN("start requested by %s", id ? id : "?");
  expireIfIdle();

  if (!LittleFS.begin()) {
    strcpy(reply, "Err - LittleFS unavailable");
    OTA_DEBUG_PRINTLN("LittleFS unavailable");
    clearState();
    return true;
  }

  if (Update.isRunning()) {
    strcpy(reply, "Err - OTA already running");
    OTA_DEBUG_PRINTLN("rejected: OTA already running");
    return true;
  }

  // A new session supersedes an image staged earlier but not yet rebooted into:
  // left armed, its command would make a reset in the middle of this transfer
  // flash the half-written firmware.bin. Removing a leftover image here also
  // makes the free space reported below the space 'begin' will really have.
  discardUpdate();
  clearState();
  _last_error[0] = 0;
  _armed = true;
  _last_activity_millis = millis();

  _stage = (uint8_t *) malloc(RP2040_OTA_STAGE_BUFFER_BYTES);
  _stage_size = _stage ? RP2040_OTA_STAGE_BUFFER_BYTES : 0;
  _stage_base = 0;
  _stage_range_count = 0;
  if (_stage_size == 0) {
    OTA_DEBUG_PRINTLN("stage buffer alloc failed, falling back to %u", OTA_UPDATER_INTERNAL_BLOCK);
  }

  // mb=1: STATUS can answer with a complete miss bitmap (see appendMissBitmap).
  // vtor=: where this node's vector table lives, so the client can refuse an
  // image linked for another flash layout before sending it.
  const unsigned long vtor = (unsigned long) nodeVectorTable();
  FSInfo fs_info;
  if (LittleFS.info(fs_info) && fs_info.totalBytes >= fs_info.usedBytes) {
    uint32_t free_kb = (uint32_t)((fs_info.totalBytes - fs_info.usedBytes) / 1024ULL);
    sprintf(reply, "OK - OTA ready (%lukB free, blk=%u, nack=miss, mb=1, vtor=%08lx)",
            (unsigned long) free_kb, (unsigned int) flushBlockBytes(), vtor);
    OTA_DEBUG_PRINTLN("session armed, free=%lu kB, blk=%u", (unsigned long) free_kb, (unsigned int) flushBlockBytes());
  } else {
    sprintf(reply, "OK - OTA ready (blk=%u, nack=miss, mb=1, vtor=%08lx)", (unsigned int) flushBlockBytes(), vtor);
    OTA_DEBUG_PRINTLN("session armed, fs info unavailable");
  }
  return true;
}

bool RP2040OTAController::handleCommand(const char *command, char reply[]) {
  expireIfIdle();
  if (_armed || _active) {
    _last_activity_millis = millis();
  }
  const char *sub = skipSpaces(command);

  if (*sub == 0 || strcmp(sub, "help") == 0) {
    strcpy(reply, "OTA: begin/write/end/status/abort");
    return true;
  }

  if (strncmp(sub, "status", 6) == 0 && (sub[6] == 0 || sub[6] == ' ')) {
    buildStatus(reply, 0);
    return true;
  }

  if (strncmp(sub, "abort", 5) == 0 && (sub[5] == 0 || sub[5] == ' ')) {
    // Also disarms an image already staged by 'end': 'aborted' must mean that
    // the next reboot flashes nothing.
    discardUpdate();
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
    // A 'begin' whose reply was lost is sent again. As long as no data has been
    // received it may be that repeat: decided below, once its parameters are known.
    const bool maybe_repeat = _active && _received_size == 0 && _stage_range_count == 0;
    if (Update.isRunning() && !maybe_repeat) {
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

    if (Update.isRunning()) {
      if (_expected_size == (size_t) size_ul && _ack_every_chunks == ack_every
          && _begin_has_md5 == has_md5 && (!has_md5 || strcasecmp(_begin_md5, md5) == 0)) {
        OTA_DEBUG_PRINTLN("begin repeated: same parameters, nothing received yet");
        strcpy(reply, "OK - OTA begin");
        return true;
      }
      OTA_DEBUG_PRINTLN("begin rejected: OTA already running");
      strcpy(reply, "Err - OTA already running");
      return true;
    }

    // Nothing of an earlier update may survive into this one (see startSession,
    // which normally did this already). The old image has to be removed, not
    // just truncated by Update.begin(): until the new file is first synced -
    // which Update only does at 'end' - LittleFS still counts the old blocks as
    // used, and a transfer that fits would run out of space.
    LittleFS.remove(_OTA_COMMAND_FILE);
    LittleFS.remove(OTA_IMAGE_FILE);

    if (!Update.begin((size_t) size_ul, U_FLASH)) {
      sprintf(reply, "Err - begin failed (%u)", (uint32_t) Update.getError());
      OTA_DEBUG_PRINTLN("begin failed, err=%u", (uint32_t) Update.getError());
      clearState();
      return true;
    }

    // Update.begin() only compares the image with the size of the whole
    // filesystem; what matters is what the node's own files leave free, or the
    // transfer fails at its very end. Measured after Update.begin() on purpose:
    // that is where the handle of an earlier aborted transfer is finally closed
    // and its blocks stop counting as used. Room is needed for the image, its
    // block-list overhead (2 words per block on average) and the one block of
    // the OTA command written at 'end'.
    FSInfo fs_info;
    if (LittleFS.info(fs_info) && fs_info.blockSize > 0) {
      const uint64_t free_bytes = fs_info.totalBytes > fs_info.usedBytes
                                ? fs_info.totalBytes - fs_info.usedBytes : 0;
      const uint64_t image_bytes = (uint64_t) size_ul + size_ul / 256;
      const uint64_t need_bytes = ((image_bytes + fs_info.blockSize - 1) / fs_info.blockSize + 1)
                                * fs_info.blockSize;
      if (need_bytes > free_bytes) {
        OTA_DEBUG_PRINTLN("begin rejected: need %lu B, %lu B free",
                          (unsigned long) need_bytes, (unsigned long) free_bytes);
        discardUpdate();
        clearState();
        sprintf(reply, "Err - begin failed (%u)", (uint32_t) UPDATE_ERROR_SPACE);
        return true;
      }
    }

    if (has_md5 && !Update.setMD5(md5)) {
      discardUpdate();
      clearState();
      OTA_DEBUG_PRINTLN("begin failed: invalid md5 format");
      strcpy(reply, "Err - invalid MD5");
      return true;
    }

    _active = true;
    _expected_size = (size_t) size_ul;
    _received_size = 0;
    _stage_base = 0;
    _stage_range_count = 0;
    _next_progress_log = OTA_PROGRESS_LOG_STEP_BYTES;
    _ack_every_chunks = ack_every;
    _chunks_since_ack = 0;
    _begin_has_md5 = has_md5;
    memcpy(_begin_md5, md5, sizeof(_begin_md5));
    OTA_DEBUG_PRINTLN("begin ok, size=%lu md5=%s ack_every=%u",
                      (unsigned long) _expected_size,
                      has_md5 ? md5 : "(none)",
                      (unsigned int) _ack_every_chunks);
    strcpy(reply, "OK - OTA begin");
    return true;
  }

  if (strncmp(sub, "write", 5) == 0 && (sub[5] == 0 || sub[5] == ' ')) {
    if (!_active || !Update.isRunning()) {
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
    if (!_active || !Update.isRunning()) {
      // The reply to a successful 'end' can be lost like any packet, and the
      // client then retries. Answering the retry with 'not started' would fail
      // a transfer that in fact succeeded, so a repeat of 'end' while an image
      // is staged simply repeats the answer.
      if (!_active && _staged) {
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

    if (!Update.end(false)) {
      uint32_t err = (uint32_t) Update.getError();
      sprintf(reply, "Err - end failed (%u)", err);
      OTA_DEBUG_PRINTLN("end failed, err=%u", err);
      // The rejected image is of no use and would keep the filesystem full;
      // going through the abort path also guarantees the Updater is idle, so
      // the next 'start ota' is accepted without a manual 'ota abort'.
      discardUpdate();
      clearState();
      return true;
    }

#if !defined(MLK_DUAL_OTA)   // that layout replaces the stock command with its own right here
    // Update.end() ignores the result of PicoOTA's commit: on a full filesystem
    // it reports success with no command written, and the reboot would then
    // flash nothing while the client was told 'staged'. Reported with the
    // Updater's own 'no space' code, the only way that commit fails.
    if (!otaCommandArmed()) {
      OTA_DEBUG_PRINTLN("end failed: OTA command not written");
      sprintf(reply, "Err - end failed (%u)", (uint32_t) UPDATE_ERROR_SPACE);
      discardUpdate();
      clearState();
      return true;
    }
#endif

    OTA_DEBUG_PRINTLN("end ok, image staged");
    clearState();
    _staged = true;
    // Stay at the active profile for the reboot command that follows
    // (see RP2040_OTA_REBOOT_GRACE_MS).
    _awaiting_reboot_since = millis();
    _reboot_grace = true;
    strcpy(reply, "OK - OTA staged, reboot now");
    return true;
  }

  OTA_DEBUG_PRINTLN("unknown command: %s", sub);
  strcpy(reply, "Err - unknown OTA cmd");
  return true;
}

bool RP2040OTAController::writeChunk(size_t offset, const uint8_t *chunk, size_t chunk_len, char reply[]) {
  if (!_active || !Update.isRunning()) {
    OTA_DEBUG_PRINTLN("write rejected: not started");
    strcpy(reply, "Err - OTA not started");
    return true;
  }
  if (chunk_len == 0) {
    OTA_DEBUG_PRINTLN("write rejected: empty chunk");
    strcpy(reply, "Err - empty OTA chunk");
    return true;
  }
  // Written so that it cannot wrap: 'offset' comes straight from the packet, and
  // offset + chunk_len past 2^32 would otherwise pass as a small in-range value.
  if (chunk_len > _expected_size || offset > _expected_size - chunk_len) {
    OTA_DEBUG_PRINTLN("write rejected: overflow");
    strcpy(reply, "Err - OTA overflow");
    return true;
  }

  bool was_contiguous = (offset == _received_size);

  if (_stage_size > 0) {
    const uint8_t *src = chunk;
    size_t off = offset;
    size_t remaining = chunk_len;
    bool consumed_any = false;
    while (remaining > 0) {
      if (off < _stage_base) {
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
      if (!checkImageVectors(reply)) return true;  // session dropped, reply set
    }
  } else {
    if (!was_contiguous) {
      OTA_DEBUG_PRINTLN("write rejected: bad offset %lu expected %lu",
                        (unsigned long) offset, (unsigned long) _received_size);
      sprintf(reply, "Err - offset %lu expected %lu",
              (unsigned long) offset, (unsigned long) _received_size);
      return true;
    }
    if (!writeToUpdater(chunk, chunk_len, reply)) return true;
    _received_size += chunk_len;
  }

  if (_received_size >= _next_progress_log || _received_size == _expected_size) {
    OTA_DEBUG_PRINTLN("progress %lu/%lu",
                      (unsigned long) _received_size,
                      (unsigned long) _expected_size);
    _next_progress_log = _received_size + OTA_PROGRESS_LOG_STEP_BYTES;
  }

  if (!was_contiguous) {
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

bool RP2040OTAController::writeToUpdater(const uint8_t *data, size_t len, char reply[]) {
  size_t written = Update.write((uint8_t *) data, len);
  if (written != len) {
    uint32_t err = (uint32_t) Update.getError();
    discardUpdate();   // a partial image is useless and may be what filled the filesystem
    sprintf(reply, "Err - write failed (%u)", err);
    OTA_DEBUG_PRINTLN("write failed at %lu, err=%u", (unsigned long) _received_size, err);
    clearState();
    return false;
  }
  return true;
}

bool RP2040OTAController::flushStage(char reply[]) {
  size_t extent = stageExtent();
  if (extent == 0 || stagePrefix() < extent) return true;
  if (!writeToUpdater(_stage, extent, reply)) return false;
  _stage_base += extent;
  _stage_range_count = 0;
  _received_size = _stage_base;
  return true;
}

bool RP2040OTAController::handleBinaryCommand(uint8_t opcode, const uint8_t *payload, size_t payload_len, char reply[]) {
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
      // ack_every is validated and stored for parity with the text transport,
      // but it has no effect in binary transport: every intermediate write ACK
      // is suppressed there (see BIN_OP_WRITE), so the checkpoint cadence is
      // decided entirely by the client via BIN_OP_STATUS.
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
      // The packet payload can include trailing cipher padding bytes.
      // Use explicit chunk_len so we ignore padding.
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
      // Binary transport: suppress EVERY per-write reply — the OK acks AND the
      // "Err - offset" rejections. The radio is half-duplex: replying mid-batch
      // blinds the receiver while the client is still streaming, so one RF-lost
      // chunk would trigger an error reply for each subsequent chunk of the
      // batch, each TX losing yet more incoming chunks (loss amplification).
      // Progress and resync are handled exclusively via BIN_OP_STATUS.
      reply[0] = 0;
      return ok;
    }

    case BIN_OP_END:
      return handleCommand("end", reply);

    case BIN_OP_STATUS: {
      // Optional payload <flags:u8><chunk:u8>: flags bit 0 asks for the miss
      // bitmap over the client's chunk slots. Older clients send nothing and get
      // the hole list.
      uint8_t bitmap_chunk = 0;
      if (payload_len >= 2 && (payload[0] & 0x01)) bitmap_chunk = payload[1];
      buildStatus(reply, bitmap_chunk);
      return true;
    }

    case BIN_OP_ABORT:
      return handleCommand("abort", reply);

    default:
      strcpy(reply, "Err - unknown OTA bin cmd");
      return true;
  }
}

#endif
