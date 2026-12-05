#if defined(ESP_PLATFORM) && defined(MESH_LORA_OTA)

#include "ESP32OTA.h"

#include <Arduino.h>
#include <MD5Builder.h>
#include <Update.h>
#include <esp_ota_ops.h>
#include <string.h>
#include <strings.h>

#include <new>

// Streaming gzip inflate uses the tinfl decompressor baked into the SoC ROM
// (esp32/s2/s3/c3 all export it; the esptool flasher stub relies on the same
// code). SoCs whose Arduino SDK does not expose rom/miniz.h fall back to
// raw-only OTA and advertise 'gz=0' so the web client sends an uncompressed
// image.
#ifndef ESP32_OTA_GZIP
  #if __has_include(<rom/miniz.h>)
    #define ESP32_OTA_GZIP 1
  #else
    #define ESP32_OTA_GZIP 0
  #endif
#endif

#if ESP32_OTA_GZIP
  #include <rom/miniz.h>
#endif

// A session that stays armed/active with no OTA traffic (client gone, lost
// abort packet) would otherwise inhibit sleep forever, and hold the staging
// buffer and the inflater. After this idle window isSleepInhibited() reports
// false, so boards resume normal power management, and the session is
// discarded: by tick(), which ESP32Board calls from its loop, or failing that
// on the next OTA command.
#ifndef ESP32_OTA_SESSION_TIMEOUT_MS
  #define ESP32_OTA_SESSION_TIMEOUT_MS (5UL * 60UL * 1000UL)
#endif

// A successful 'end' leaves the image staged but the node still has to reset to
// run it, and the client's reboot command is a plain fire-and-forget packet. The
// session is over at that point, so power management would resume immediately and
// a light-sleeping node could miss exactly that packet - leaving a verified image
// waiting for a manual reset. Keep sleep inhibited for this long afterwards; if
// the reboot never comes the node simply resumes normal behaviour.
#ifndef ESP32_OTA_REBOOT_GRACE_MS
  #define ESP32_OTA_REBOOT_GRACE_MS (60UL * 1000UL)
#endif

// RAM staging buffer: chunks accumulate here and hit the flash only once per
// buffer-full. Flash erase/write suspends the cache, stalling flash-resident
// code (including radio servicing) for tens of ms per 4KB sector, so the OTA
// client checkpoints around each flush. The active block size is advertised
// in the 'start ota' reply as 'blk=' so the client aligns its checkpoints.
#ifndef ESP32_OTA_STAGE_BUFFER_BYTES
  #define ESP32_OTA_STAGE_BUFFER_BYTES 16384
#endif

// The Update library's own internal buffer: flash writes happen at this
// granularity when staging is unavailable.
#define OTA_UPDATER_INTERNAL_BLOCK 4096

// MD5Builder::add takes a uint16_t length; the staging buffer is the largest
// block ever fed to the gzip-mode hasher in one call.
static_assert(ESP32_OTA_STAGE_BUFFER_BYTES <= 65535,
              "stage buffer must fit MD5Builder's uint16_t add() length");

#if ESP32_OTA_GZIP

// Push-mode gzip decompressor: compressed bytes are fed in arrival order,
// inflated output is written straight to the Update partition. Also hashes
// the compressed stream (the client's MD5 covers the bytes it sent, which in
// gzip mode is the .gz payload — Update's own MD5 would hash the inflated
// image instead) and keeps the trailing 8 bytes so the gzip footer's ISIZE
// can be checked at 'end'.
class ESP32OTAGzInflater {
public:
  MD5Builder md5;

  // Sees every inflated byte, in order, before it is written: the only place
  // where the image exists uncompressed on its way in, which is what the board
  // check needs. A false return stops the transfer; the tap reports the reason
  // itself, feed() then leaves err[] empty.
  bool (*tap)(void *ctx, const uint8_t *data, size_t len);
  void *tap_ctx;
  bool tap_refused;

  ESP32OTAGzInflater() {
    tap = NULL;
    tap_ctx = NULL;
    tap_refused = false;
    tinfl_init(&_inflator);
    _window_pos = 0;
    _total_out = 0;
    _done = false;
    _hdr_state = HDR_FIXED;
    _hdr_fill = 0;
    _hdr_flags = 0;
    _extra_remaining = 0;
    _tail_len = 0;
    md5.begin();
  }

  // Consume 'len' compressed bytes; returns false on error with a short
  // cause in err[] (max ~40 chars).
  bool feed(const uint8_t *data, size_t len, char err[]) {
    md5.add((uint8_t *) data, len);
    updateTail(data, len);

    while (len > 0) {
      if (_done) {
        return true;  // trailing bytes are the gzip footer, already hashed
      }
      if (_hdr_state != HDR_DONE) {
        if (!consumeHeader(&data, &len, err)) return false;
        continue;
      }

      size_t in_sz = len;
      size_t out_sz = TINFL_LZ_DICT_SIZE - _window_pos;
      tinfl_status st = tinfl_decompress(&_inflator, data, &in_sz,
                                         _window, _window + _window_pos, &out_sz,
                                         TINFL_FLAG_HAS_MORE_INPUT);
      if (out_sz > 0) {
        if (tap != NULL && !tap(tap_ctx, _window + _window_pos, out_sz)) {
          tap_refused = true;
          return false;
        }
        size_t written = Update.write(_window + _window_pos, out_sz);
        if (written != out_sz) {
          strcpy(err, "flash write failed");
          return false;
        }
        _total_out += out_sz;
        _window_pos = (_window_pos + out_sz) & (TINFL_LZ_DICT_SIZE - 1);
      }
      data += in_sz;
      len -= in_sz;

      if (st == TINFL_STATUS_DONE) {
        _done = true;
      } else if (st < TINFL_STATUS_DONE) {
        strcpy(err, "gzip data corrupt");
        return false;
      } else if (st == TINFL_STATUS_HAS_MORE_OUTPUT && out_sz == 0 && in_sz == 0) {
        strcpy(err, "gzip decoder stall");
        return false;
      }
    }
    return true;
  }

  bool isDone() const { return _done; }
  uint32_t totalOut() const { return _total_out; }

  // gzip footer: CRC32 (skipped, MD5 already covers the stream) then ISIZE,
  // the decompressed size mod 2^32.
  bool checkFooterSize() const {
    if (_tail_len < 8) return false;
    uint32_t isize = (uint32_t) _tail[4]
                   | ((uint32_t) _tail[5] << 8)
                   | ((uint32_t) _tail[6] << 16)
                   | ((uint32_t) _tail[7] << 24);
    return isize == _total_out;
  }

private:
  enum HdrState : uint8_t { HDR_FIXED, HDR_XLEN, HDR_EXTRA, HDR_NAME, HDR_COMMENT, HDR_HCRC, HDR_DONE };
  enum : uint8_t { FLG_FHCRC = 0x02, FLG_FEXTRA = 0x04, FLG_FNAME = 0x08, FLG_FCOMMENT = 0x10 };

  tinfl_decompressor _inflator;
  uint8_t _window[TINFL_LZ_DICT_SIZE];
  size_t _window_pos;
  uint32_t _total_out;
  bool _done;

  uint8_t _hdr_state;
  uint8_t _hdr_buf[10];
  uint8_t _hdr_fill;
  uint8_t _hdr_flags;
  uint16_t _extra_remaining;

  uint8_t _tail[8];
  uint8_t _tail_len;

  void updateTail(const uint8_t *data, size_t len) {
    if (len >= 8) {
      memcpy(_tail, data + len - 8, 8);
      _tail_len = 8;
      return;
    }
    size_t keep = 8 - len;
    if (_tail_len > keep) {
      memmove(_tail, _tail + (_tail_len - keep), keep);
      _tail_len = keep;
    }
    memcpy(_tail + _tail_len, data, len);
    _tail_len += len;
  }

  // Incremental gzip header parser; fields may span chunk boundaries.
  bool consumeHeader(const uint8_t **pdata, size_t *plen, char err[]) {
    const uint8_t *data = *pdata;
    size_t len = *plen;

    while (len > 0 && _hdr_state != HDR_DONE) {
      uint8_t b = *data;
      switch (_hdr_state) {
        case HDR_FIXED:
          _hdr_buf[_hdr_fill++] = b;
          data++; len--;
          if (_hdr_fill == 10) {
            if (_hdr_buf[0] != 0x1f || _hdr_buf[1] != 0x8b) {
              strcpy(err, "bad gzip magic");
              return false;
            }
            if (_hdr_buf[2] != 8) {  // CM must be deflate
              strcpy(err, "bad gzip method");
              return false;
            }
            _hdr_flags = _hdr_buf[3];
            _hdr_fill = 0;
            _hdr_state = (_hdr_flags & FLG_FEXTRA) ? HDR_XLEN : afterExtra();
          }
          break;

        case HDR_XLEN:
          _hdr_buf[_hdr_fill++] = b;
          data++; len--;
          if (_hdr_fill == 2) {
            _extra_remaining = (uint16_t) _hdr_buf[0] | ((uint16_t) _hdr_buf[1] << 8);
            _hdr_fill = 0;
            _hdr_state = _extra_remaining > 0 ? HDR_EXTRA : afterExtra();
          }
          break;

        case HDR_EXTRA: {
          size_t n = len < _extra_remaining ? len : _extra_remaining;
          data += n; len -= n;
          _extra_remaining -= n;
          if (_extra_remaining == 0) _hdr_state = afterExtra();
          break;
        }

        case HDR_NAME:
          data++; len--;
          if (b == 0) _hdr_state = afterName();
          break;

        case HDR_COMMENT:
          data++; len--;
          if (b == 0) _hdr_state = afterComment();
          break;

        case HDR_HCRC:
          _hdr_fill++;
          data++; len--;
          if (_hdr_fill == 2) {
            _hdr_fill = 0;
            _hdr_state = HDR_DONE;
          }
          break;

        default:
          break;
      }
    }

    *pdata = data;
    *plen = len;
    return true;
  }

  uint8_t afterExtra() const { return (_hdr_flags & FLG_FNAME) ? HDR_NAME : afterName(); }
  uint8_t afterName() const { return (_hdr_flags & FLG_FCOMMENT) ? HDR_COMMENT : afterComment(); }
  uint8_t afterComment() const { return (_hdr_flags & FLG_FHCRC) ? HDR_HCRC : HDR_DONE; }
};

#endif  // ESP32_OTA_GZIP

ESP32OTAController::ESP32OTAController()
  : LoRaOTASession({ ESP32_OTA_STAGE_BUFFER_BYTES, OTA_UPDATER_INTERNAL_BLOCK,
                     ESP32_OTA_SESSION_TIMEOUT_MS, ESP32_OTA_REBOOT_GRACE_MS }) {
  _update_started = false;
  _gz_mode = false;
  _gz = NULL;
}

void ESP32OTAController::freeInflater() {
#if ESP32_OTA_GZIP
  if (_gz) {
    delete _gz;
    _gz = NULL;
  }
#endif
}

void ESP32OTAController::backendCleared() {
  _update_started = false;
  _gz_mode = false;
  freeInflater();
}

void ESP32OTAController::backendAbort(bool by_client) {
  (void) by_client;
  // Unlike the RP2040 Updater, arduino-esp32 has a proper abort: it discards
  // the partially written partition without touching the boot selection.
  if (Update.isRunning()) {
    Update.abort();
  }
  Update.clearError();
}

bool ESP32OTAController::backendStart(char reply[]) {
  if (isActive() || Update.isRunning()) {
    strcpy(reply, "Err - OTA already running");
    return false;
  }

  if (esp_ota_get_next_update_partition(NULL) == NULL) {
    strcpy(reply, "Err - no OTA partition");
    clearSession();
    return false;
  }
  return true;
}

void ESP32OTAController::backendStartInfo(StartInfo &info) {
  const esp_partition_t *part = esp_ota_get_next_update_partition(NULL);
  if (part != NULL) {
    info.has_free = true;
    info.free_kb = (uint32_t)(part->size / 1024UL);
  }
  info.gz = ESP32_OTA_GZIP ? 1 : 0;
}

bool ESP32OTAController::backendBegin(size_t size, const char *md5_hex, char reply[]) {
  (void) md5_hex;   // read back from the session once the stream type is known

  // The received stream can be a raw app image or a gzip stream, and the
  // two need different Update.begin() setups (exact size + framework MD5
  // vs unknown size + own MD5 over compressed bytes). The mode is only
  // known once the first bytes arrive, so Update.begin() is deferred to
  // the first write; here we only sanity-check capacity.
  const esp_partition_t *part = esp_ota_get_next_update_partition(NULL);
  if (part == NULL) {
    strcpy(reply, "Err - no OTA partition");
    clearSession();
    return false;
  }
  if (size > part->size) {
    OTA_DEBUG_PRINTLN("begin failed: image larger than partition (%lu > %lu)",
                      (unsigned long) size, (unsigned long) part->size);
    strcpy(reply, "Err - image too big");
    return false;
  }

#if ESP32_OTA_GZIP
  // Whether the stream is gzip is not known yet, but a client told 'gz=1' sends
  // one, and the inflater is by far the largest allocation of a transfer (32 KiB
  // window). Taken now, a node short of heap says so before the first block is
  // sent rather than after it; a raw stream gives it back at its first block.
  freeInflater();
  _gz = new (std::nothrow) ESP32OTAGzInflater();
  if (_gz == NULL) {
    OTA_DEBUG_PRINTLN("begin failed: gzip state alloc failed");
    strcpy(reply, "Err - no mem for gzip");
    return false;
  }
#endif

  _update_started = false;
  _gz_mode = false;
  return true;
}

// Decide raw vs gzip from the first received bytes and set the Update
// library up accordingly. A raw ESP32 app image starts with the 0xE9 image
// magic, a gzip stream with 1f 8b - no ambiguity.
bool ESP32OTAController::beginUpdater(const uint8_t *first_bytes, size_t first_len, char reply[]) {
  bool is_gzip = first_len >= 2 && first_bytes[0] == 0x1f && first_bytes[1] == 0x8b;

  if (is_gzip) {
#if ESP32_OTA_GZIP
    if (!Update.begin(UPDATE_SIZE_UNKNOWN, U_FLASH)) {
      sprintf(reply, "Err - begin failed (%u)", (uint32_t) Update.getError());
      return false;
    }
    _gz_mode = true;
    OTA_DEBUG_PRINTLN("gzip stream detected, inflating on the fly");
#else
    strcpy(reply, "Err - gzip unsupported");
    return false;
#endif
  } else {
    freeInflater();   // not needed after all
    if (!Update.begin(expectedSize(), U_FLASH)) {
      sprintf(reply, "Err - begin failed (%u)", (uint32_t) Update.getError());
      return false;
    }
    if (!Update.setMD5(sessionMd5())) {
      strcpy(reply, "Err - invalid MD5");
      return false;   // the base aborts the update just begun
    }
  }

  _update_started = true;
  return true;
}

// The inflated image goes through the session's board check (a raw stream is
// checked by the session itself): an image built for another board is refused
// while it arrives, long before 'end' could make it the boot partition.
struct ESP32OTAController::BoardTap {
  ESP32OTAController *self;
  char *reply;
};

bool ESP32OTAController::boardTap(void *ctx, const uint8_t *data, size_t len) {
  BoardTap *t = (BoardTap *) ctx;
  return t->self->checkImageBytes(data, len, t->reply);
}

bool ESP32OTAController::backendWrite(const uint8_t *data, size_t len, char reply[]) {
  if (!_update_started && !beginUpdater(data, len, reply)) {
    return false;
  }

#if ESP32_OTA_GZIP
  if (_gz_mode) {
    char cause[48];
    cause[0] = 0;
    BoardTap tap = { this, reply };
    _gz->tap = boardTap;
    _gz->tap_ctx = &tap;
    if (!_gz->feed(data, len, cause)) {
      // A refusal by the board check has already written its own reply.
      if (!_gz->tap_refused) sprintf(reply, "Err - %s", cause[0] ? cause : "gzip failed");
      return false;
    }
    return true;
  }
#endif

  size_t written = Update.write((uint8_t *) data, len);
  if (written != len) {
    sprintf(reply, "Err - write failed (%u)", (uint32_t) Update.getError());
    return false;
  }
  return true;
}

bool ESP32OTAController::backendEnd(char reply[]) {
  if (!_update_started) {
    strcpy(reply, "Err - OTA not started");
    return false;
  }

#if ESP32_OTA_GZIP
  if (_gz_mode) {
    if (!_gz->isDone()) {
      strcpy(reply, "Err - gzip stream truncated");
      return false;
    }
    _gz->md5.calculate();
    if (strcasecmp(_gz->md5.toString().c_str(), sessionMd5()) != 0) {
      strcpy(reply, "Err - MD5 mismatch");
      return false;
    }
    if (!_gz->checkFooterSize()) {
      OTA_DEBUG_PRINTLN("end failed: gzip ISIZE mismatch (out=%lu)",
                        (unsigned long) _gz->totalOut());
      strcpy(reply, "Err - gzip size mismatch");
      return false;
    }
    OTA_DEBUG_PRINTLN("gzip stream complete, %lu -> %lu bytes",
                      (unsigned long) expectedSize(), (unsigned long) _gz->totalOut());
    // Update.begin() ran with unknown size (decompressed size is only in
    // the gzip footer), so end(true) is required to truncate to what was
    // written. Safe here: the deflate stream is complete and MD5-verified.
    if (!Update.end(true)) {
      sprintf(reply, "Err - end failed (%u)", (uint32_t) Update.getError());
      return false;
    }
    return true;
  }
#endif

  if (!Update.end(false)) {
    sprintf(reply, "Err - end failed (%u)", (uint32_t) Update.getError());
    return false;
  }
  return true;
}

#endif
