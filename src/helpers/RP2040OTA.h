#pragma once

#if defined(RP2040_PLATFORM)

#include <stddef.h>
#include <stdint.h>

class RP2040OTAController {
public:
  enum BinaryOpcode : uint8_t {
    BIN_OP_START  = 1,
    BIN_OP_BEGIN  = 2,
    BIN_OP_WRITE  = 3,
    BIN_OP_END    = 4,
    BIN_OP_STATUS = 5,
    BIN_OP_ABORT  = 6
  };

  RP2040OTAController();

  bool startSession(const char *id, char reply[]);
  bool handleCommand(const char *command, char reply[]);
  bool handleBinaryCommand(uint8_t opcode, const uint8_t *payload, size_t payload_len, char reply[]);
  bool isSleepInhibited() const;

  // Cheap enough for every loop(): drops a session whose client went away (stage
  // buffer, Updater, partial image) without waiting for the next OTA command.
  void tick();

  // Call once at boot, after LittleFS is mounted: removes the image a finished
  // or interrupted update left behind, unless an OTA command is still armed.
  // Does nothing when the filesystem is not mounted.
  void cleanupAfterBoot();

private:
  struct StageRange {
    uint16_t start;
    uint16_t end;
  };
  // A lossy block can be split into many received runs; when the table is full
  // a received chunk has to be dropped and is then reported missing. 4 bytes each.
  static const int MAX_STAGE_RANGES = 64;

  bool _armed;
  bool _active;
  size_t _expected_size;
  size_t _received_size;  // contiguous prefix received
  size_t _next_progress_log;
  uint16_t _ack_every_chunks;
  uint16_t _chunks_since_ack;
  uint32_t _last_activity_millis;
  bool _staged;                     // image verified and OTA command armed: only a reboot is missing
  // The grace flag is one-shot, cleared from the const isSleepInhibited(): a bare
  // timestamp would read as 'just staged' again each time millis() wraps (49.7 days).
  mutable bool _reboot_grace;       // holding the active profile for the reboot command
  uint32_t _awaiting_reboot_since;  // when the image was staged (valid while _reboot_grace)
  bool _begin_has_md5;              // parameters of the accepted 'begin', to recognise its repeat
  char _begin_md5[33];
  uint8_t *_stage;
  size_t _stage_size;
  size_t _stage_base;
  StageRange _stage_ranges[MAX_STAGE_RANGES];
  uint8_t _stage_range_count;
  bool _image_checked;
  char _last_error[72];   // why the last session was dropped; reported by 'status' until the next start

  static const char *skipSpaces(const char *p);
  static bool decodeHex(const char *hex, size_t hex_len, uint8_t *out, size_t max_out, size_t *out_len);
  static bool isValidHexChar(char c);
  bool writeChunk(size_t offset, const uint8_t *chunk, size_t chunk_len, char reply[]);
  bool writeToUpdater(const uint8_t *data, size_t len, char reply[]);
  bool flushStage(char reply[]);
  size_t flushBlockBytes() const;
  size_t stageExtent() const;
  size_t stagePrefix() const;
  bool insertStageRange(size_t start, size_t end);
  bool stageCovers(size_t start, size_t end) const;
  void appendMissList(char reply[], size_t max_len) const;
  void appendMissBitmap(char reply[], size_t max_len, uint8_t chunk) const;
  void buildStatus(char reply[], uint8_t bitmap_chunk);
  bool checkImageVectors(char reply[]);
  void abortUpdate();
  void discardUpdate();
  bool rebootGraceActive() const;
  bool sessionExpired() const;
  void expireIfIdle();
  void clearState();
};

#endif
