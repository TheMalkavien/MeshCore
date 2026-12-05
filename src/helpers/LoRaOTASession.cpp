// Built only where something derives from it: every RP2040 target, ESP32 and
// nRF52 targets that opt in with -D MESH_LORA_OTA, and the host test. This file
// sits in a source glob shared by all platforms, so elsewhere it must compile
// to nothing.
#if defined(RP2040_PLATFORM) || defined(MESH_LORA_OTA) || defined(LORA_OTA_HOST_TEST)

#include "LoRaOTASession.h"

#if defined(LORA_OTA_HOST_TEST)
  // The host test owns the clock, so that timeouts can be played in an instant.
  extern "C" uint32_t lora_ota_test_millis(void);
  #define OTA_NOW_MS() lora_ota_test_millis()
#else
  #include <Arduino.h>
  #define OTA_NOW_MS() ((uint32_t) millis())
#endif

#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>

#define OTA_CMD_MAX_CHUNK_BYTES  160
#define OTA_PROGRESS_LOG_STEP_BYTES 4096

// Replies travel in 160-byte buffers. The hole list stops at the length older
// clients have always been sent; the bitmap and the trailing capability fields
// may use the little that is left.
#define OTA_STATUS_LIST_MAX 140
#define OTA_STATUS_MAX      150

// ---- board identity ----
//
// The one copy of this build's identity. A client reads "MCOTA-BOARD:<id>\0"
// out of the image file, the node reads <id> out of this very array for its
// 'board=' field and uses its first bytes as the search pattern for the check
// on incoming images - so the image holds the marker text exactly once, and
// what a node announces cannot drift from what its image carries. Referenced
// by the code below, hence kept by --gc-sections; 'used' says so explicitly.
// Lives in this file, which only OTA-capable builds compile to anything.
#if defined(LORA_OTA_HOST_TEST) && !defined(OTA_BOARD_ID)
  #define OTA_BOARD_ID "host_test_board"
#endif

#define OTA_BOARD_MARKER_PREFIX     "MCOTA-BOARD:"
#define OTA_BOARD_MARKER_PREFIX_LEN (sizeof(OTA_BOARD_MARKER_PREFIX) - 1)

#ifdef OTA_BOARD_ID
  // The id travels as a bare field value ('board=<id>' among comma and space
  // separated fields) and is matched by clients as [A-Za-z0-9._+-]+.
  constexpr bool otaBoardIdCharOk(char c) {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
        || c == '.' || c == '_' || c == '+' || c == '-';
  }
  constexpr bool otaBoardIdOk(const char *s) {
    return *s == 0 ? true : (otaBoardIdCharOk(*s) && otaBoardIdOk(s + 1));
  }
  static_assert(sizeof(OTA_BOARD_ID) > 1 && sizeof(OTA_BOARD_ID) - 1 <= LORA_OTA_BOARD_ID_MAX,
                "OTA_BOARD_ID must be a quoted string of 1..32 characters");
  static_assert(otaBoardIdOk(OTA_BOARD_ID), "OTA_BOARD_ID: only A-Z a-z 0-9 . _ + - are allowed");

  extern const char lora_ota_board_marker[];
  __attribute__((used)) const char lora_ota_board_marker[] = OTA_BOARD_MARKER_PREFIX OTA_BOARD_ID;
#endif

const char *LoRaOTASession::boardId() {
#ifdef OTA_BOARD_ID
  return lora_ota_board_marker + OTA_BOARD_MARKER_PREFIX_LEN;
#else
  return NULL;
#endif
}

enum : uint8_t {
  SCAN_PREFIX,   // looking for the marker prefix, _scan_pos chars of it matched
  SCAN_ID,       // prefix seen, collecting the id up to its NUL
  SCAN_OFF       // verdict reached, check waived, or nothing to compare with
};

// True when 'sub' starts with the whole word 'word' (end of string or a space after it).
static bool isCommand(const char *sub, const char *word) {
  size_t n = strlen(word);
  return strncmp(sub, word, n) == 0 && (sub[n] == 0 || sub[n] == ' ');
}

static void appendIfFits(char reply[], size_t max_len, const char *text) {
  size_t len = strlen(reply);
  if (len + strlen(text) < max_len) strcpy(reply + len, text);
}

static uint32_t readU32LE(const uint8_t *p) {
  return (uint32_t) p[0] | ((uint32_t) p[1] << 8) | ((uint32_t) p[2] << 16) | ((uint32_t) p[3] << 24);
}

LoRaOTASession::LoRaOTASession(const Config &config) : _cfg(config) {
  // Not clearSession(): it calls into the backend, which is not constructed yet.
  _armed = false;
  _active = false;
  _staged = false;
  _reboot_grace = false;
  _head_checked = false;
  _any_board = false;
  _refusal[0] = 0;
  resetBoardScan();
  _stage_range_count = 0;
  _ack_every_chunks = 1;
  _chunks_since_ack = 0;
  _awaiting_reboot_since = 0;
  _last_activity_millis = 0;
  _expected_size = 0;
  _received_size = 0;
  _next_progress_log = 0;
  _stage = NULL;
  _stage_size = 0;
  _stage_base = 0;
  _md5[0] = 0;
}

// Boards hold their controller for good, so this only ever runs in tests. The
// backend is already destroyed here: only the base's own buffer is released.
LoRaOTASession::~LoRaOTASession() {
  free(_stage);
}

void LoRaOTASession::clearSession() {
  _armed = false;
  _active = false;
  _staged = false;
  _reboot_grace = false;
  _awaiting_reboot_since = 0;
  _head_checked = false;
  _any_board = false;
  resetBoardScan();   // _refusal is kept: STATUS reports it until the next START
  _md5[0] = 0;
  _expected_size = 0;
  _received_size = 0;
  _next_progress_log = 0;
  _ack_every_chunks = 1;
  _chunks_since_ack = 0;
  _last_activity_millis = OTA_NOW_MS();
  if (_stage) {
    free(_stage);
    _stage = NULL;
  }
  _stage_size = 0;
  _stage_base = 0;
  _stage_range_count = 0;
  backendCleared();
}

void LoRaOTASession::dropSession() {
  backendAbort(false);
  clearSession();
}

void LoRaOTASession::backendIdleStatus(char reply[]) {
  strcpy(reply, "OTA idle");
}

void LoRaOTASession::resetBoardScan() {
  _stream_typed = false;
  _stream_raw = false;
  _scan_pos = 0;
  // A build with no identity of its own has nothing to compare an image with.
  _scan_state = (boardId() != NULL && !_any_board) ? SCAN_PREFIX : SCAN_OFF;
}

// One pass, no buffering of the image: the state carries a marker across the
// boundary of two calls. The prefix has no repeated 'M', so a failed match
// can only restart at the byte that broke it. The first well-formed marker
// decides, exactly as the client's own search does (findImageBoardMarker in
// tools/web_ota_otg/app.js): a prefix followed by anything but a printable id
// and its NUL is some other text and the search goes on.
bool LoRaOTASession::checkImageBytes(const uint8_t *data, size_t len, char reply[]) {
#ifdef OTA_BOARD_ID
  for (size_t i = 0; i < len && _scan_state != SCAN_OFF; i++) {
    const uint8_t c = data[i];
    if (_scan_state == SCAN_ID) {
      if (c == 0 && _scan_pos > 0) {
        _scan_id[_scan_pos] = 0;
        _scan_state = SCAN_OFF;
        if (strcmp(_scan_id, boardId()) != 0) {
          snprintf(_refusal, sizeof(_refusal), "Err - wrong image: board %s, node %s", _scan_id, boardId());
          strcpy(reply, _refusal);
          return false;
        }
        return true;
      }
      if (c >= 0x21 && c <= 0x7e && _scan_pos < LORA_OTA_BOARD_SCAN_ID_MAX) {
        _scan_id[_scan_pos++] = (char) c;
        continue;
      }
      _scan_state = SCAN_PREFIX;   // not a marker; this byte may start one
      _scan_pos = 0;
    }
    if (_scan_pos == 0 && c != (uint8_t) lora_ota_board_marker[0]) {
      // Nothing matched so far: jump to the next candidate rather than walk
      // megabytes of image one state transition at a time.
      const void *next = memchr(data + i, lora_ota_board_marker[0], len - i);
      if (next == NULL) break;
      i = (size_t)((const uint8_t *) next - data);
      _scan_pos = 1;
    } else if (c == (uint8_t) lora_ota_board_marker[_scan_pos]) {
      _scan_pos++;
    } else {
      _scan_pos = (c == (uint8_t) lora_ota_board_marker[0]) ? 1 : 0;
    }
    if (_scan_pos == OTA_BOARD_MARKER_PREFIX_LEN) {
      _scan_state = SCAN_ID;
      _scan_pos = 0;
    }
  }
#else
  (void) data; (void) len; (void) reply;
#endif
  return true;
}

// Size of the block currently being received (the last block of the transfer
// can be shorter than the buffer).
size_t LoRaOTASession::stageExtent() const {
  if (_stage_size == 0 || _expected_size <= _stage_base) return 0;
  size_t left = _expected_size - _stage_base;
  return left < _stage_size ? left : _stage_size;
}

// Contiguous bytes received from the start of the current block.
size_t LoRaOTASession::stagePrefix() const {
  if (_stage_range_count == 0 || _stage_ranges[0].start != 0) return 0;
  return _stage_ranges[0].end;
}

// Insert [start,end) into the sorted disjoint range set, merging overlapping
// and adjacent segments. Returns false only when a brand-new hole-bounded
// segment would overflow the table (the caller then degrades to
// sequential-only acceptance; strictly in-order streams always merge into
// ranges[0] and cannot fail).
bool LoRaOTASession::insertStageRange(size_t start, size_t end) {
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

// Append ' miss=<abs>+<len>,...' for the holes of the current block. Old
// clients ignore the suffix: their status parser only reads the leading
// done/total pair. One pass past the last range reports the hole between it and
// the end of the block too: without it the tail of a block was never listed and
// had to be recovered by a rewind. The client only repairs holes in data it has
// already sent, so a tail it has not sent yet is not replayed.
void LoRaOTASession::appendMissList(char reply[], size_t max_len) const {
  if (_stage_range_count == 0) return;
  size_t len = strlen(reply);
  int added = 0;
  size_t hole_start = 0;   // block-relative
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

bool LoRaOTASession::stageCovers(size_t start, size_t end) const {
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
void LoRaOTASession::appendMissBitmap(char reply[], size_t max_len, uint8_t chunk) const {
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

// A complete block is handed to the backend here, when the client asks for
// status, rather than from the write that completed it. That write usually
// arrives in the middle of a burst, and a flash write stalls the MCU (interrupts
// off for ~0.25 s, up to ~2 s, on RP2040; cache suspended on ESP32; vectors
// unreachable during a page erase on nRF52): every chunk behind it was lost. A
// client waiting for this reply is silent, so nothing is missed.
void LoRaOTASession::buildStatus(char reply[], uint8_t bitmap_chunk) {
  if (_active) {
    if (!flushStage(reply)) return;   // reply set by the failed flush
    sprintf(reply, "OTA active %lu/%lu nack=miss blk=%u",
            (unsigned long) _received_size, (unsigned long) _expected_size,
            (unsigned int) flushBlockBytes());
    if (bitmap_chunk) {
      appendMissBitmap(reply, OTA_STATUS_MAX, bitmap_chunk);
    } else {
      appendMissList(reply, OTA_STATUS_LIST_MAX);
    }
    // What a client resuming this session cannot learn otherwise, having missed
    // the START reply: that the bitmap is available, and which image the session
    // was opened for. Last, and only when there is room: everything before them
    // is what a transfer in progress depends on.
    appendIfFits(reply, OTA_STATUS_MAX, " mb=1");
    char field[40];
    snprintf(field, sizeof(field), " md5=%s", _md5);
    appendIfFits(reply, OTA_STATUS_MAX, field);
  } else if (_staged) {
    strcpy(reply, "OTA staged, reboot now");
  } else if (_armed) {
    strcpy(reply, "OTA armed");
  } else if (_refusal[0]) {
    strcpy(reply, _refusal);
  } else {
    backendIdleStatus(reply);
    // Lets an admin ask a node what it is before choosing a firmware. Only on
    // the plain idle answer, and only whole.
    if (boardId() != NULL && strncmp(reply, "OTA idle", 8) == 0) {
      char field[LORA_OTA_BOARD_ID_MAX + 8];
      snprintf(field, sizeof(field), " board=%s", boardId());
      appendIfFits(reply, OTA_STATUS_LIST_MAX, field);
    }
  }
}

size_t LoRaOTASession::flushBlockBytes() const {
  return _stage_size > 0 ? _stage_size : _cfg.fallback_block;
}

// One-shot: once the window has elapsed the flag is dropped for good, so the
// comparison is never evaluated again after millis() has wrapped.
bool LoRaOTASession::rebootGraceActive() const {
  if (!_reboot_grace) return false;
  if ((uint32_t)(OTA_NOW_MS() - _awaiting_reboot_since) < _cfg.reboot_grace_ms) return true;
  _reboot_grace = false;
  return false;
}

bool LoRaOTASession::isSleepInhibited() const {
  if (rebootGraceActive()) {
    return true;
  }
  return (_armed || _active) && !sessionExpired();
}

bool LoRaOTASession::sessionExpired() const {
  if (!_armed && !_active) return false;
  return (uint32_t)(OTA_NOW_MS() - _last_activity_millis) > _cfg.session_timeout_ms;
}

void LoRaOTASession::expireIfIdle() {
  if (!sessionExpired()) return;
  OTA_DEBUG_PRINTLN("session idle > %lu ms, auto-abort", (unsigned long) _cfg.session_timeout_ms);
  dropSession();
}

void LoRaOTASession::tick() {
  rebootGraceActive();   // retires an elapsed reboot grace even if nobody asks isSleepInhibited()
  if (_armed || _active) expireIfIdle();
}

// Every OTA command first retires a session that sat idle for too long, then
// counts as activity for the one that is left.
void LoRaOTASession::touch() {
  expireIfIdle();
  if (_armed || _active) {
    _last_activity_millis = OTA_NOW_MS();
  }
}

const char *LoRaOTASession::skipSpaces(const char *p) {
  while (*p == ' ') {
    p++;
  }
  return p;
}

bool LoRaOTASession::isValidHexChar(char c) {
  return (c >= '0' && c <= '9') ||
         (c >= 'a' && c <= 'f') ||
         (c >= 'A' && c <= 'F');
}

bool LoRaOTASession::decodeHex(const char *hex, size_t hex_len, uint8_t *out, size_t max_out, size_t *out_len) {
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

void LoRaOTASession::bytesToHex(const uint8_t *src, size_t len, char *dst) {
  static const char kHex[] = "0123456789abcdef";
  for (size_t i = 0; i < len; i++) {
    dst[i * 2] = kHex[(src[i] >> 4) & 0x0F];
    dst[i * 2 + 1] = kHex[src[i] & 0x0F];
  }
  dst[len * 2] = 0;
}

bool LoRaOTASession::startSession(const char *id, char reply[]) {
  OTA_DEBUG_PRINTLN("start requested by %s", id ? id : "?");
  (void) id;
  expireIfIdle();

  if (!backendStart(reply)) {
    OTA_DEBUG_PRINTLN("start rejected: %s", reply);
    return true;
  }

  clearSession();
  _refusal[0] = 0;
  _armed = true;
  _last_activity_millis = OTA_NOW_MS();

  _stage = _cfg.stage_bytes > 0 ? (uint8_t *) malloc(_cfg.stage_bytes) : NULL;
  _stage_size = _stage ? _cfg.stage_bytes : 0;
  if (_stage_size == 0) {
    OTA_DEBUG_PRINTLN("stage buffer alloc failed, falling back to %u", (unsigned int) _cfg.fallback_block);
  }

  StartInfo info;
  memset(&info, 0, sizeof(info));
  info.gz = -1;
  backendStartInfo(info);

  // nack=miss: STATUS reports what is missing in the current block.
  // mb=1: it can do so with a complete bitmap (see appendMissBitmap).
  int n = sprintf(reply, "OK - OTA ready (");
  if (info.has_free) n += sprintf(reply + n, "%lukB free, ", (unsigned long) info.free_kb);
  n += sprintf(reply + n, "blk=%u", (unsigned int) flushBlockBytes());
  if (info.gz >= 0) n += sprintf(reply + n, ", gz=%d", (int) info.gz);
  n += sprintf(reply + n, ", nack=miss, mb=1%s", info.extra);
  // board=: what this node is, for the client to hold against the marker of
  // the image it is about to send. Last, so that it is the field to go if the
  // reply ever ran out of room - whole or not at all, a cut id would name
  // another board. Clients have always picked the fields they know by name and
  // ignored the rest.
  if (boardId() != NULL && (size_t) n + 8 + strlen(boardId()) + 1 < OTA_STATUS_MAX) {
    n += sprintf(reply + n, ", board=%s", boardId());
  }
  strcpy(reply + n, ")");
  OTA_DEBUG_PRINTLN("session armed: %s", reply);
  return true;
}

bool LoRaOTASession::handleCommand(const char *command, char reply[]) {
  touch();
  const char *sub = skipSpaces(command);

  if (*sub == 0 || strcmp(sub, "help") == 0) {
    strcpy(reply, helpText());
    return true;
  }
  if (isCommand(sub, "status")) {
    buildStatus(reply, 0);
    return true;
  }
  if (isCommand(sub, "abort")) {
    commandAbort(reply);
    return true;
  }
  if (isCommand(sub, "begin")) {
    return commandBegin(skipSpaces(sub + 5), reply);
  }
  if (isCommand(sub, "write")) {
    return commandWrite(skipSpaces(sub + 5), reply);
  }
  if (isCommand(sub, "end")) {
    return commandEnd(reply);
  }
  if (backendCommand(sub, reply)) {
    return true;
  }

  OTA_DEBUG_PRINTLN("unknown command: %s", sub);
  strcpy(reply, "Err - unknown OTA cmd");
  return true;
}

// Also disarms an image already staged by 'end' where the backend can:
// 'aborted' must mean that the next reboot flashes nothing.
void LoRaOTASession::commandAbort(char reply[]) {
  backendAbort(true);
  clearSession();
  OTA_DEBUG_PRINTLN("aborted");
  strcpy(reply, "OK - OTA aborted");
}

// The reply to 'begin' gets lost like any other packet, and the client then
// sends it again. As long as not a single byte has arrived, a second 'begin'
// may be that repeat: it is let through here and compared in doBegin(). Once
// data has come in, a 'begin' can only be a mistake.
bool LoRaOTASession::beginAllowed(char reply[]) {
  if (!_armed) {
    OTA_DEBUG_PRINTLN("begin rejected: not armed");
    strcpy(reply, "Err - run 'start ota' first");
    return false;
  }
  if (_active && (_received_size != 0 || _stage_range_count != 0)) {
    OTA_DEBUG_PRINTLN("begin rejected: OTA already running");
    strcpy(reply, "Err - OTA already running");
    return false;
  }
  return true;
}

// ota begin <size> <md5> [ack_every] [anyboard]
bool LoRaOTASession::commandBegin(const char *sub, char reply[]) {
  if (!beginAllowed(reply)) return true;

  if (*sub == 0) {
    strcpy(reply, "Err - ota begin <size> <md5> [ack_every]");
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
  bool any_board = false;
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

    if (*sub != 0 && !isCommand(sub, "anyboard")) {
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

    // The admin's way round the board check, for an image deliberately built
    // for another board id (see checkImageBytes).
    if (isCommand(sub, "anyboard")) {
      any_board = true;
      sub = skipSpaces(sub + 8);
    }

    if (*sub != 0) {
      OTA_DEBUG_PRINTLN("begin rejected: too many args");
      strcpy(reply, "Err - too many args");
      return true;
    }
  }

  return doBegin((size_t) size_ul, has_md5 ? md5 : NULL, ack_every, any_board, reply);
}

bool LoRaOTASession::doBegin(size_t size, const char *md5_hex, uint16_t ack_every, bool any_board, char reply[]) {
  // Every published client has always sent the MD5. Without it nothing checks
  // that the bytes staged are the bytes sent, so an image that arrived damaged
  // would be flashed.
  if (md5_hex == NULL) {
    OTA_DEBUG_PRINTLN("begin rejected: no md5");
    strcpy(reply, "Err - MD5 required");
    return true;
  }

  if (_active) {
    // Same size, same MD5, same ack cadence: this is the 'begin' already
    // accepted, so it gets the answer the first one got and changes nothing.
    // Anything else is a different transfer trying to start on top of this one.
    if (size == _expected_size && ack_every == _ack_every_chunks && any_board == _any_board
        && strcasecmp(md5_hex, _md5) == 0) {
      OTA_DEBUG_PRINTLN("begin repeated, nothing received yet: same answer");
      strcpy(reply, "OK - OTA begin");
    } else {
      OTA_DEBUG_PRINTLN("begin rejected: OTA already running");
      strcpy(reply, "Err - OTA already running");
    }
    return true;
  }

  if (!backendBegin(size, md5_hex, reply)) {
    OTA_DEBUG_PRINTLN("begin failed: %s", reply);
    return true;
  }

  _active = true;
  _head_checked = false;
  _any_board = any_board;
  resetBoardScan();
  memcpy(_md5, md5_hex, 32);
  _md5[32] = 0;
  _expected_size = size;
  _received_size = 0;
  _stage_base = 0;
  _stage_range_count = 0;
  _next_progress_log = OTA_PROGRESS_LOG_STEP_BYTES;
  _ack_every_chunks = ack_every;
  _chunks_since_ack = 0;
  OTA_DEBUG_PRINTLN("begin ok, size=%lu md5=%s ack_every=%u",
                    (unsigned long) _expected_size, _md5, (unsigned int) _ack_every_chunks);
  strcpy(reply, "OK - OTA begin");
  return true;
}

// ota write [<offset>] <hex>
bool LoRaOTASession::commandWrite(const char *sub, char reply[]) {
  if (!_active || !backendReady()) {
    OTA_DEBUG_PRINTLN("write rejected: not started");
    strcpy(reply, "Err - OTA not started");
    return true;
  }

  if (*sub == 0) {
    OTA_DEBUG_PRINTLN("write rejected: missing chunk");
    strcpy(reply, "Err - missing OTA chunk");
    return true;
  }

  const char *hex_start = sub;
  size_t expected_offset = _received_size;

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

bool LoRaOTASession::commandEnd(char reply[]) {
  if (!_active || !backendReady()) {
    // The reply to a successful 'end' can be lost like any packet (all the more
    // when verifying the image took seconds), and the client then retries.
    // Answering the retry with 'not started' would fail a transfer that in fact
    // succeeded, so a repeat of 'end' while an image is staged simply repeats
    // the answer.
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

  if (!backendEnd(reply)) {
    OTA_DEBUG_PRINTLN("end failed: %s", reply);
    // The rejected image is of no use; going through the abort path also leaves
    // the backend idle, so the next 'start ota' is accepted without a manual
    // 'ota abort'.
    dropSession();
    return true;
  }

  OTA_DEBUG_PRINTLN("end ok, image staged");
  clearSession();
  _staged = true;
  // The node still has to reset to run the image, and the client's reboot
  // command is a plain fire-and-forget packet: stay awake for it (see
  // Config::reboot_grace_ms).
  _awaiting_reboot_since = OTA_NOW_MS();
  _reboot_grace = true;
  strcpy(reply, "OK - OTA staged, reboot now");
  return true;
}

bool LoRaOTASession::writeChunk(size_t offset, const uint8_t *chunk, size_t chunk_len, char reply[]) {
  if (!_active || !backendReady()) {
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
    // Out-of-order acceptance within the current block: the stage is
    // random-access RAM, so a chunk landing past a lost one is stored at its
    // place instead of being rejected. Duplicates and rewound resends simply
    // overwrite the same bytes. Data leaves the stage - towards the backend,
    // which is strictly sequential - only as complete blocks.
    //
    // Externally the legacy contract is preserved: any non-contiguous chunk
    // still gets the 'Err - offset' reply (see below) so sequential clients
    // that rely on it keep rewinding exactly as before - they just find the
    // ahead-data already accepted, which shortens their rewind rounds.
    const uint8_t *src = chunk;
    size_t off = offset;
    size_t remaining = chunk_len;
    bool consumed_any = false;
    while (remaining > 0) {
      if (off < _stage_base) {  // duplicate of data already written: idempotent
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
          // Entirely past the receive window: same reject as the legacy
          // sequential rule, so old clients rewind exactly as before.
          OTA_DEBUG_PRINTLN("write rejected: bad offset %lu expected %lu",
                            (unsigned long) off, (unsigned long) _received_size);
          sprintf(reply, "Err - offset %lu expected %lu",
                  (unsigned long) off, (unsigned long) _received_size);
          return true;
        }
        // Straddler tail into a block that can't be flushed yet (holes remain):
        // drop it, the contiguous 'done' will make the client resend it.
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

      // Better to stop now than after a whole transfer, when the backend can
      // tell from the first bytes that it will refuse the image.
      const size_t head_bytes = headCheckBytes();
      if (!_head_checked && head_bytes > 0 && _stage_base == 0 && stagePrefix() >= head_bytes) {
        _head_checked = true;
        if (!backendCheckHead(_stage, stagePrefix(), reply)) {
          OTA_DEBUG_PRINTLN("image refused: %s", reply);
          dropSession();
          return true;
        }
      }
    }
  } else {
    // No staging buffer (alloc failed): strict sequential mode.
    if (!was_contiguous) {
      OTA_DEBUG_PRINTLN("write rejected: bad offset %lu expected %lu",
                        (unsigned long) offset, (unsigned long) _received_size);
      sprintf(reply, "Err - offset %lu expected %lu",
              (unsigned long) offset, (unsigned long) _received_size);
      return true;
    }
    if (!writeBackend(chunk, chunk_len, reply)) return true;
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
    // binary transport, where recovery goes through STATUS instead).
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

bool LoRaOTASession::writeBackend(const uint8_t *data, size_t len, char reply[]) {
  // A raw image is its own uncompressed form, so the board check can read it
  // on its way to the backend, before any of it is stored. A gzip stream means
  // nothing until inflated: that one is the backend's to check, if it inflates
  // on the node at all.
  if (!_stream_typed) {
    _stream_typed = true;
    _stream_raw = !(len >= 2 && data[0] == 0x1f && data[1] == 0x8b);
  }
  if ((!_stream_raw || checkImageBytes(data, len, reply)) && backendWrite(data, len, reply)) return true;
  OTA_DEBUG_PRINTLN("write failed at %lu: %s", (unsigned long) _received_size, reply);
  dropSession();   // a partial image is useless
  return false;
}

bool LoRaOTASession::flushStage(char reply[]) {
  size_t extent = stageExtent();
  if (extent == 0 || stagePrefix() < extent) {
    return true;  // block incomplete (holes or nothing staged): nothing to flush
  }
  if (!writeBackend(_stage, extent, reply)) {
    return false;  // fatal, session dropped
  }
  _stage_base += extent;
  _stage_range_count = 0;
  _received_size = _stage_base;
  return true;
}

bool LoRaOTASession::handleBinaryCommand(uint8_t opcode, const uint8_t *payload, size_t payload_len, char reply[]) {
  if (reply == NULL) {
    return false;
  }

  if (payload == NULL && payload_len > 0) {
    strcpy(reply, "Err - bad payload");
    return true;
  }

  touch();

  switch (opcode) {
    case BIN_OP_START:
      return startSession("binary", reply);

    case BIN_OP_BEGIN: {
      // <size:u32 little-endian><ack_every:u8><md5:16 bytes>
      // Bit 7 of the ack_every byte is the binary form of 'anyboard': the byte
      // was always range-checked to 1..64, so no client ever set it, and it
      // cannot be mistaken for cipher padding the way a trailing byte could.
      if (payload_len < 5) {
        strcpy(reply, "Err - bad begin payload");
        return true;
      }

      // ack_every is validated and stored for parity with the text transport,
      // but it has no effect in binary transport: every intermediate write ACK
      // is suppressed there (see BIN_OP_WRITE), so the checkpoint cadence is
      // decided entirely by the client via BIN_OP_STATUS.
      const bool any_board = (payload[4] & 0x80) != 0;
      uint8_t ack_every = payload[4] & 0x7f;
      if (ack_every < 1 || ack_every > 64) {
        strcpy(reply, "Err - ack_every range 1..64");
        return true;
      }

      if (!beginAllowed(reply)) return true;

      uint32_t size = readU32LE(payload);
      if (size == 0) {
        strcpy(reply, "Err - bad OTA size");
        return true;
      }

      // The payload can carry trailing cipher padding, so its length only says
      // whether the MD5 can be there at all.
      char md5_hex[33];
      if (payload_len >= 21) bytesToHex(&payload[5], 16, md5_hex);
      return doBegin((size_t) size, payload_len >= 21 ? md5_hex : NULL, ack_every, any_board, reply);
    }

    case BIN_OP_WRITE: {
      // Binary write payload layout:
      //   <offset:u32 little-endian><chunk_len:u8><chunk_bytes...>
      // The packet payload can include trailing cipher padding bytes.
      // Use explicit chunk_len so we ignore padding.
      bool ok = true;
      if (payload_len >= 6) {
        uint8_t declared_len = payload[4];
        if (declared_len >= 1 && declared_len <= OTA_CMD_MAX_CHUNK_BYTES
            && payload_len >= (size_t)(5 + declared_len)) {
          ok = writeChunk((size_t) readU32LE(payload), &payload[5], declared_len, reply);
        }
      }
      // Binary transport: suppress EVERY per-write reply - the OK acks AND the
      // "Err - offset" rejections. The radio is half-duplex: replying mid-batch
      // blinds the receiver while the client is still streaming, so one RF-lost
      // chunk would trigger an error reply for each subsequent chunk of the
      // batch, each TX losing yet more incoming chunks (loss amplification).
      // Progress and resync are handled exclusively via BIN_OP_STATUS.
      reply[0] = 0;
      return ok;
    }

    case BIN_OP_END:
      return commandEnd(reply);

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
      commandAbort(reply);
      return true;

    default:
      strcpy(reply, "Err - unknown OTA bin cmd");
      return true;
  }
}

#endif
