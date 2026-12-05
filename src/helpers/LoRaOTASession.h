#pragma once

#include <stddef.h>
#include <stdint.h>

// Debug traces of the OTA code. The switch keeps its per-platform name and
// default: on by default on ESP32 only. On RP2040 and nRF52 the traces go to
// USB Serial, and a host that holds the port open without reading makes each
// print block for up to a second - mid-transfer, that is a deaf receiver.
#ifndef LORA_OTA_SERIAL_DEBUG
  #if defined(LORA_OTA_HOST_TEST)
    #define LORA_OTA_SERIAL_DEBUG 0
  #elif defined(ESP_PLATFORM)
    #ifndef ESP32_OTA_SERIAL_DEBUG
      #define ESP32_OTA_SERIAL_DEBUG 1
    #endif
    #define LORA_OTA_SERIAL_DEBUG ESP32_OTA_SERIAL_DEBUG
  #elif defined(RP2040_PLATFORM)
    #ifndef RP2040_OTA_SERIAL_DEBUG
      #define RP2040_OTA_SERIAL_DEBUG 0
    #endif
    #define LORA_OTA_SERIAL_DEBUG RP2040_OTA_SERIAL_DEBUG
  #elif defined(NRF52_PLATFORM)
    #ifndef NRF52_OTA_SERIAL_DEBUG
      #define NRF52_OTA_SERIAL_DEBUG 0
    #endif
    #define LORA_OTA_SERIAL_DEBUG NRF52_OTA_SERIAL_DEBUG
  #else
    #define LORA_OTA_SERIAL_DEBUG 0
  #endif
#endif

#if LORA_OTA_SERIAL_DEBUG
  #define OTA_DEBUG_PRINTLN(F, ...) Serial.printf("[OTA] " F "\n", ##__VA_ARGS__)
#else
  #define OTA_DEBUG_PRINTLN(...)
#endif

// Board identity. A build that defines OTA_BOARD_ID (a quoted string, injected
// by tools/ota_board_id.py: the variant directory unless the env overrides it)
// carries the marker "MCOTA-BOARD:<id>\0" in its image and advertises
// 'board=<id>' at START. Both come from one array (LoRaOTASession.cpp), so what
// a node announces is by construction what a client finds in its image.
#define LORA_OTA_BOARD_ID_MAX       32   // what a node may be named
#define LORA_OTA_BOARD_SCAN_ID_MAX  48   // longest id recognised in an incoming image

// Receiving side of the LoRa OTA protocol (docs/ota_protocol.md), shared by
// every platform: command parsing on both transports, session state, the block
// window with its out-of-order segments, what STATUS reports, acknowledgements
// and timeouts. What it does not know is where the bytes go: a platform
// controller derives from it and implements the backend hooks below (storage,
// image validation, and whatever is particular to its flash layout).
//
// The stream leaves this class strictly in order, one complete block at a time
// (backendWrite), so a backend never sees a hole or a duplicate.
class LoRaOTASession {
public:
  enum BinaryOpcode : uint8_t {
    BIN_OP_START  = 1,
    BIN_OP_BEGIN  = 2,
    BIN_OP_WRITE  = 3,
    BIN_OP_END    = 4,
    BIN_OP_STATUS = 5,
    BIN_OP_ABORT  = 6
  };

  bool startSession(const char *id, char reply[]);
  bool handleCommand(const char *command, char reply[]);
  bool handleBinaryCommand(uint8_t opcode, const uint8_t *payload, size_t payload_len, char reply[]);
  bool isSleepInhibited() const;

  // This build's board id, or NULL when it was built without OTA_BOARD_ID.
  static const char *boardId();

  // Cheap enough for every loop(): drops a session whose client went away
  // (stage buffer, backend resources, partial image) without waiting for the
  // next OTA command - which, for a client that walked away, may never come.
  void tick();

protected:
  struct Config {
    size_t stage_bytes;            // RAM block window, at most 65535; also the 'blk=' advertised
    size_t fallback_block;         // 'blk=' advertised when the window could not be allocated
    uint32_t session_timeout_ms;   // armed/active session with no OTA traffic is dropped after this
    uint32_t reboot_grace_ms;      // sleep stays inhibited this long after a successful 'end'
  };

  // What a backend adds to the START reply.
  struct StartInfo {
    bool has_free;       // free_kb is meaningful
    uint32_t free_kb;    // room for the image
    int8_t gz;           // 'gz=' value, or -1 when the platform does not advertise it
    char extra[24];      // appended verbatim after the common fields, e.g. ", vtor=10000000"
  };

  explicit LoRaOTASession(const Config &config);
  ~LoRaOTASession();   // not virtual: never destroyed through a base pointer

  // ---- backend interface ----

  // START: check that an update can be received at all and get rid of whatever
  // an earlier one left behind. False refuses the session, with reply[] set.
  virtual bool backendStart(char reply[]) = 0;
  virtual void backendStartInfo(StartInfo &info) = 0;

  // BEGIN, parameters already validated (size > 0, md5_hex is 32 hex digits).
  // False refuses it with reply[] set; the session stays armed unless the
  // backend called dropSession().
  virtual bool backendBegin(size_t size, const char *md5_hex, char reply[]) = 0;

  // The next 'len' bytes of the stream, in order. False is fatal: reply[] is
  // set and the base then drops the session (backendAbort + backendCleared).
  virtual bool backendWrite(const uint8_t *data, size_t len, char reply[]) = 0;

  // END, once the whole stream went through backendWrite: verify and stage the
  // image. False is fatal like a failed write.
  virtual bool backendEnd(char reply[]) = 0;

  // Throw away what the update wrote so far. by_client: an explicit ABORT,
  // which also has to disarm an image an earlier END staged; otherwise an
  // expired or failed session.
  virtual void backendAbort(bool by_client) = 0;

  // The session state was reset: release per-session resources.
  virtual void backendCleared() {}

  // False when the storage behind an active session is not accepting data.
  virtual bool backendReady() const { return true; }

  // Optional early check: once the first headCheckBytes() bytes of the stream
  // are in (0 = no check), backendCheckHead() may refuse the image rather than
  // let a doomed transfer run to its end. False is fatal like a failed write.
  virtual size_t headCheckBytes() const { return 0; }
  virtual bool backendCheckHead(const uint8_t *head, size_t len, char reply[]) {
    (void) head; (void) len; (void) reply;
    return true;
  }

  // STATUS with no session at all.
  virtual void backendIdleStatus(char reply[]);
  virtual const char *helpText() const { return "OTA: begin/write/end/status/abort"; }
  // A sub-command the protocol does not define. False: not handled.
  virtual bool backendCommand(const char *sub, char reply[]) {
    (void) sub; (void) reply;
    return false;
  }

  // ---- services for backends ----

  bool isArmed() const { return _armed; }
  bool isActive() const { return _active; }
  bool isStaged() const { return _staged; }
  size_t expectedSize() const { return _expected_size; }
  size_t receivedSize() const { return _received_size; }
  const char *sessionMd5() const { return _md5; }   // 32 hex digits while active
  void clearSession();   // reset the state only
  void dropSession();    // backendAbort(false), then clearSession()

  // Board check: the next bytes, in order, of the UNCOMPRESSED image. The base
  // feeds it itself when the stream is a raw image; a backend that inflates a
  // gzip stream on the node passes the inflated output here. Looks for another
  // board's "MCOTA-BOARD:<id>\0" (the marker may straddle two calls). False
  // when the image names a different board: reply[] is set, the refusal is kept
  // for STATUS, and the caller must fail the transfer. An image with no marker
  // at all is accepted: it predates the marker, and going back to such a
  // firmware has to stay possible.
  bool checkImageBytes(const uint8_t *data, size_t len, char reply[]);

  static const char *skipSpaces(const char *p);
  static bool isValidHexChar(char c);
  static bool decodeHex(const char *hex, size_t hex_len, uint8_t *out, size_t max_out, size_t *out_len);
  static void bytesToHex(const uint8_t *src, size_t len, char *dst);

private:
  // Received segments inside the current block, sorted and disjoint
  // (block-relative offsets, end exclusive). Out-of-order chunks land here so
  // one lost chunk does not invalidate the rest of its burst: the holes are
  // reported by STATUS and only they get resent.
  struct StageRange {
    uint16_t start;
    uint16_t end;
  };
  // A lossy block can be split into many received runs; when the table is full
  // a received chunk has to be dropped and is then reported missing. 4 bytes each.
  static const int MAX_STAGE_RANGES = 64;

  const Config _cfg;
  bool _armed;
  bool _active;
  bool _staged;                     // image verified and staged: only a reboot is missing
  // The grace flag is one-shot, cleared from the const isSleepInhibited(): a bare
  // timestamp would read as 'just staged' again each time millis() wraps (49.7 days).
  mutable bool _reboot_grace;       // sleep inhibited for the reboot command
  bool _head_checked;
  bool _any_board;                  // 'begin ... anyboard': the admin forces another board's image
  bool _stream_typed;               // first bytes seen: _stream_raw is meaningful
  bool _stream_raw;                 // not gzip: the base runs the board check on the stream itself
  uint8_t _scan_state;              // board check: SCAN_* (see LoRaOTASession.cpp)
  uint8_t _scan_pos;                // chars of the marker prefix / of the id matched so far
  char _scan_id[LORA_OTA_BOARD_SCAN_ID_MAX + 1];
  // Why the last transfer was refused by the board check. Outlives the session
  // it ended, until the next START: in binary transport the write that hits
  // the marker has no reply, so the next STATUS has to carry it.
  char _refusal[128];
  uint8_t _stage_range_count;
  uint16_t _ack_every_chunks;
  uint16_t _chunks_since_ack;
  uint32_t _awaiting_reboot_since;  // when the image was staged (valid while _reboot_grace)
  uint32_t _last_activity_millis;
  size_t _expected_size;
  size_t _received_size;            // contiguous prefix received (the 'done' of status replies)
  size_t _next_progress_log;
  uint8_t *_stage;
  size_t _stage_size;
  size_t _stage_base;               // absolute stream offset of _stage[0] (== bytes handed to the backend)
  char _md5[33];                    // of the accepted 'begin': recognises its repeat, reported by STATUS
  StageRange _stage_ranges[MAX_STAGE_RANGES];

  void touch();
  bool beginAllowed(char reply[]);
  bool commandBegin(const char *args, char reply[]);
  bool doBegin(size_t size, const char *md5_hex, uint16_t ack_every, bool any_board, char reply[]);
  void resetBoardScan();
  bool commandWrite(const char *args, char reply[]);
  bool commandEnd(char reply[]);
  void commandAbort(char reply[]);
  bool writeChunk(size_t offset, const uint8_t *chunk, size_t chunk_len, char reply[]);
  bool writeBackend(const uint8_t *data, size_t len, char reply[]);
  bool flushStage(char reply[]);
  size_t flushBlockBytes() const;
  size_t stageExtent() const;
  size_t stagePrefix() const;
  bool insertStageRange(size_t start, size_t end);
  bool stageCovers(size_t start, size_t end) const;
  void appendMissList(char reply[], size_t max_len) const;
  void appendMissBitmap(char reply[], size_t max_len, uint8_t chunk) const;
  void buildStatus(char reply[], uint8_t bitmap_chunk);
  bool rebootGraceActive() const;
  bool sessionExpired() const;
  void expireIfIdle();
};
