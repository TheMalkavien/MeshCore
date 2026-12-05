// Host test of the platform-independent OTA receiver (src/helpers/LoRaOTASession).
// It drives the session through both transports with an in-memory backend and
// compares every reply with the string the per-platform controllers returned
// before they were merged into the shared base (RP2040OTA.cpp, ESP32OTA.cpp and
// nrf52/NRF52OTA.cpp at b2aab082). The only departures from those strings are
// the trailing ' mb=1' / ' md5=' fields of an active STATUS, 'mb=1' in every
// START reply, the 'Err - MD5 required' of a BEGIN without MD5, and the board
// identity: 'board=' in START and in the idle STATUS, the refusal of an image
// that carries another board's marker.
//
// Build and run: tools/tests/run_lora_ota_session_test.sh

#include "../../src/helpers/LoRaOTASession.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static uint32_t g_now = 1000;
extern "C" uint32_t lora_ota_test_millis(void) { return g_now; }

static int g_checks = 0;
static int g_failed = 0;
static const char *g_case = "";

static void checkStr(const char *got, const char *want, int line) {
  g_checks++;
  if (strcmp(got, want) != 0) {
    g_failed++;
    printf("FAIL [%s] line %d\n   got: \"%s\"\n  want: \"%s\"\n", g_case, line, got, want);
  }
}
static void checkTrue(bool ok, const char *what, int line) {
  g_checks++;
  if (!ok) {
    g_failed++;
    printf("FAIL [%s] line %d: %s\n", g_case, line, what);
  }
}
#define EXPECT_STR(got, want) checkStr((got), (want), __LINE__)
#define EXPECT(cond) checkTrue((cond), #cond, __LINE__)

// The id LoRaOTASession.cpp gives a host build that defines no OTA_BOARD_ID.
#define BOARD "host_test_board"

#define MD5_A "00112233445566778899aabbccddeeff"
#define MD5_B "ffeeddccbbaa99887766554433221100"
static const uint8_t MD5_A_RAW[16] = { 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
                                       0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff };

static const uint32_t SESSION_TIMEOUT_MS = 5UL * 60UL * 1000UL;
static const uint32_t REBOOT_GRACE_MS = 60UL * 1000UL;

// Stores the stream in RAM and records what the session asked of it.
class MemBackend : public LoRaOTASession {
public:
  static const size_t CAPACITY = 100 * 1024;

  uint8_t image[CAPACITY];
  size_t written = 0;
  int writes = 0;            // backendWrite calls
  int aborts = 0;            // backendAbort calls
  int client_aborts = 0;     // ... of which by_client
  int clears = 0;
  bool ended = false;
  long fail_write_at = -1;   // fail the write that would reach this offset
  bool fail_end = false;
  int gz = -1;
  const char *extra = ", vtor=10000000";
  size_t head_bytes = 0;

  MemBackend(size_t stage_bytes, size_t fallback_block = 4096)
    : LoRaOTASession({ stage_bytes, fallback_block, SESSION_TIMEOUT_MS, REBOOT_GRACE_MS }) {}

  using LoRaOTASession::isActive;
  using LoRaOTASession::isArmed;
  using LoRaOTASession::isStaged;
  using LoRaOTASession::checkImageBytes;

protected:
  bool backendStart(char reply[]) override {
    if (isActive()) {
      strcpy(reply, "Err - OTA already running");
      return false;
    }
    return true;
  }
  void backendStartInfo(StartInfo &info) override {
    info.has_free = true;
    info.free_kb = CAPACITY / 1024;
    info.gz = (int8_t) gz;
    strcpy(info.extra, extra);
  }
  bool backendBegin(size_t size, const char *md5_hex, char reply[]) override {
    (void) md5_hex;
    if (size > CAPACITY) {
      strcpy(reply, "Err - image too big");
      return false;
    }
    written = 0;
    writes = 0;
    ended = false;
    return true;
  }
  bool backendWrite(const uint8_t *data, size_t len, char reply[]) override {
    writes++;
    if (fail_write_at >= 0 && written + len > (size_t) fail_write_at) {
      strcpy(reply, "Err - write failed (4)");
      return false;
    }
    memcpy(image + written, data, len);
    written += len;
    return true;
  }
  bool backendEnd(char reply[]) override {
    if (fail_end) {
      strcpy(reply, "Err - end failed (7)");
      return false;
    }
    ended = true;
    return true;
  }
  void backendAbort(bool by_client) override {
    aborts++;
    if (by_client) client_aborts++;
  }
  void backendCleared() override { clears++; }
  size_t headCheckBytes() const override { return head_bytes; }
  bool backendCheckHead(const uint8_t *head, size_t len, char reply[]) override {
    (void) len;
    if (head[0] == 0xBA) {
      strcpy(reply, "Err - wrong image: vtor 00000000, node 10000000");
      return false;
    }
    return true;
  }
  bool backendCommand(const char *sub, char reply[]) override {
    if (strcmp(sub, "dryrun") == 0) {
      strcpy(reply, "OK - dryrun ok");
      return true;
    }
    return false;
  }
};

static char g_reply[200];

// The reply buffer is poisoned first, so that a command which forgets to set
// it does not pass by inheriting the previous reply.
static const char *text(MemBackend &s, const char *sub_command) {
  strcpy(g_reply, "<unset>");
  bool handled = s.handleCommand(sub_command, g_reply);
  return handled ? g_reply : "<unhandled>";
}
static const char *start(MemBackend &s) {
  strcpy(g_reply, "<unset>");
  bool handled = s.startSession("test", g_reply);
  return handled ? g_reply : "<unhandled>";
}
static const char *bin(MemBackend &s, uint8_t opcode, const uint8_t *payload, size_t len) {
  strcpy(g_reply, "<unset>");
  bool handled = s.handleBinaryCommand(opcode, payload, len, g_reply);
  return handled ? g_reply : "<unhandled>";
}

static uint8_t g_fw[MemBackend::CAPACITY];

static void fillFirmware() {
  uint32_t x = 12345;
  for (size_t i = 0; i < sizeof(g_fw); i++) {
    x = x * 1103515245u + 12345u;
    g_fw[i] = (uint8_t)(x >> 16);
  }
  g_fw[0] = 0x1f;   // never the 0xBA the head check refuses
}

static const char *textWrite(MemBackend &s, size_t offset, size_t len, bool with_offset = true) {
  static char cmd[400];
  int n = with_offset ? sprintf(cmd, "write %lu ", (unsigned long) offset) : sprintf(cmd, "write ");
  for (size_t i = 0; i < len; i++) n += sprintf(cmd + n, "%02x", g_fw[offset + i]);
  return text(s, cmd);
}

static const char *binWrite(MemBackend &s, uint32_t offset, size_t len, size_t padding = 0) {
  uint8_t p[5 + 160 + 16];
  p[0] = (uint8_t) offset; p[1] = (uint8_t)(offset >> 8); p[2] = (uint8_t)(offset >> 16); p[3] = (uint8_t)(offset >> 24);
  p[4] = (uint8_t) len;
  memcpy(p + 5, g_fw + (offset < sizeof(g_fw) ? offset : 0), len);
  memset(p + 5 + len, 0, padding);
  return bin(s, LoRaOTASession::BIN_OP_WRITE, p, 5 + len + padding);
}

static const char *binBegin(MemBackend &s, uint32_t size, uint8_t ack_every, const uint8_t *md5, size_t padding = 0) {
  uint8_t p[5 + 16 + 16];
  p[0] = (uint8_t) size; p[1] = (uint8_t)(size >> 8); p[2] = (uint8_t)(size >> 16); p[3] = (uint8_t)(size >> 24);
  p[4] = ack_every;
  size_t n = 5;
  if (md5) { memcpy(p + n, md5, 16); n += 16; }
  memset(p + n, 0, padding);
  return bin(s, LoRaOTASession::BIN_OP_BEGIN, p, n + padding);
}

static const char *binStatus(MemBackend &s, uint8_t bitmap_chunk = 0) {
  if (bitmap_chunk == 0) return bin(s, LoRaOTASession::BIN_OP_STATUS, NULL, 0);
  const uint8_t p[2] = { 0x01, bitmap_chunk };
  return bin(s, LoRaOTASession::BIN_OP_STATUS, p, 2);
}

static void testTextNominal() {
  g_case = "text nominal";
  MemBackend s(16384);
  EXPECT_STR(text(s, "status"), "OTA idle board=" BOARD);
  EXPECT_STR(text(s, ""), "OTA: begin/write/end/status/abort");
  EXPECT_STR(text(s, "help"), "OTA: begin/write/end/status/abort");
  EXPECT_STR(text(s, "frobnicate"), "Err - unknown OTA cmd");
  EXPECT_STR(text(s, "statusx"), "Err - unknown OTA cmd");
  EXPECT_STR(text(s, "dryrun"), "OK - dryrun ok");   // backend command
  EXPECT_STR(text(s, "write 0 00"), "Err - OTA not started");
  EXPECT_STR(text(s, "end"), "Err - OTA not started");
  EXPECT_STR(text(s, "begin 300 " MD5_A), "Err - run 'start ota' first");
  EXPECT(!s.isSleepInhibited());

  EXPECT_STR(start(s), "OK - OTA ready (100kB free, blk=16384, nack=miss, mb=1, vtor=10000000, board=" BOARD ")");
  EXPECT(s.isSleepInhibited());
  EXPECT_STR(text(s, "status"), "OTA armed");
  EXPECT_STR(text(s, "  status  "), "OTA armed");
  EXPECT_STR(text(s, "write 0 00"), "Err - OTA not started");

  EXPECT_STR(text(s, "begin 300 " MD5_A " 2"), "OK - OTA begin");
  EXPECT_STR(text(s, "status"), "OTA active 0/300 nack=miss blk=16384 mb=1 md5=" MD5_A);
  // ack_every=2: every second in-order chunk is acknowledged, and always the last.
  EXPECT_STR(textWrite(s, 0, 100), "");
  EXPECT_STR(textWrite(s, 100, 100, false), "OK");   // no offset: taken at the contiguous position
  EXPECT_STR(textWrite(s, 200, 100), "OK");          // last chunk
  EXPECT(s.writes == 0);   // the block waits for STATUS or END
  EXPECT_STR(text(s, "status"), "OTA active 300/300 nack=miss blk=16384 mb=1 md5=" MD5_A);
  EXPECT(s.writes == 1 && s.written == 300);
  EXPECT_STR(text(s, "end"), "OK - OTA staged, reboot now");
  EXPECT(s.ended && s.written == 300 && memcmp(s.image, g_fw, 300) == 0);
  EXPECT_STR(text(s, "end"), "OK - OTA staged, reboot now");   // lost reply, repeated END
  EXPECT_STR(text(s, "status"), "OTA staged, reboot now");
  EXPECT_STR(text(s, "write 0 00"), "Err - OTA not started");
  EXPECT(s.aborts == 0);

  // A new session can be opened over a staged image.
  EXPECT_STR(start(s), "OK - OTA ready (100kB free, blk=16384, nack=miss, mb=1, vtor=10000000, board=" BOARD ")");
  EXPECT_STR(text(s, "end"), "Err - OTA not started");
}

static void testStartReplies() {
  g_case = "start replies";
  MemBackend esp(16384);   // as ESP32 / nRF52: gz advertised, no extra field
  esp.gz = 1;
  esp.extra = "";
  EXPECT_STR(start(esp), "OK - OTA ready (100kB free, blk=16384, gz=1, nack=miss, mb=1, board=" BOARD ")");
  esp.gz = 0;
  EXPECT_STR(start(esp), "OK - OTA ready (100kB free, blk=16384, gz=0, nack=miss, mb=1, board=" BOARD ")");

  MemBackend page(4096);   // nRF52: one flash page per block
  page.gz = 1;
  page.extra = "";
  EXPECT_STR(start(page), "OK - OTA ready (100kB free, blk=4096, gz=1, nack=miss, mb=1, board=" BOARD ")");
  EXPECT_STR(bin(page, LoRaOTASession::BIN_OP_START, NULL, 0),
             "OK - OTA ready (100kB free, blk=4096, gz=1, nack=miss, mb=1, board=" BOARD ")");

  // START on a transfer in progress is refused (the client resumes from it).
  EXPECT_STR(text(page, "begin 5000 " MD5_A), "OK - OTA begin");
  EXPECT_STR(start(page), "Err - OTA already running");
  EXPECT_STR(bin(page, LoRaOTASession::BIN_OP_START, NULL, 0), "Err - OTA already running");
  EXPECT_STR(text(page, "status"), "OTA active 0/5000 nack=miss blk=4096 mb=1 md5=" MD5_A);
}

static void testBeginParsing() {
  g_case = "begin parsing";
  MemBackend s(16384);
  start(s);
  EXPECT_STR(text(s, "begin"), "Err - ota begin <size> <md5> [ack_every]");
  EXPECT_STR(text(s, "begin abc"), "Err - bad OTA size");
  EXPECT_STR(text(s, "begin 0 " MD5_A), "Err - bad OTA size");
  EXPECT_STR(text(s, "begin 300"), "Err - MD5 required");
  EXPECT_STR(text(s, "begin 300 4"), "Err - MD5 required");
  EXPECT_STR(text(s, "begin 300 zz112233445566778899aabbccddeeff"), "Err - bad MD5 value");
  EXPECT_STR(text(s, "begin 300 abc"), "Err - bad ack_every");
  EXPECT_STR(text(s, "begin 300 " MD5_A " x"), "Err - bad ack_every");
  EXPECT_STR(text(s, "begin 300 0"), "Err - ack_every range 1..64");
  EXPECT_STR(text(s, "begin 300 " MD5_A " 65"), "Err - ack_every range 1..64");
  EXPECT_STR(text(s, "begin 300 " MD5_A " 4 extra"), "Err - too many args");
  EXPECT_STR(text(s, "begin 200000 " MD5_A), "Err - image too big");   // from the backend
  EXPECT_STR(text(s, "status"), "OTA armed");                          // ... and the session stays armed

  // Binary BEGIN: same checks, through the payload.
  const uint8_t short_payload[4] = { 1, 0, 0, 0 };
  EXPECT_STR(bin(s, LoRaOTASession::BIN_OP_BEGIN, short_payload, 4), "Err - bad begin payload");
  EXPECT_STR(binBegin(s, 300, 0, MD5_A_RAW), "Err - ack_every range 1..64");
  EXPECT_STR(binBegin(s, 300, 65, MD5_A_RAW), "Err - ack_every range 1..64");
  EXPECT_STR(binBegin(s, 0, 1, MD5_A_RAW), "Err - bad OTA size");
  EXPECT_STR(binBegin(s, 300, 1, NULL), "Err - MD5 required");
  EXPECT_STR(binBegin(s, 300, 1, NULL, 5), "Err - MD5 required");   // cipher padding is not an MD5
  EXPECT_STR(binBegin(s, 200000, 1, MD5_A_RAW), "Err - image too big");
  EXPECT_STR(binBegin(s, 300, 8, MD5_A_RAW, 11), "OK - OTA begin");
  EXPECT_STR(text(s, "status"), "OTA active 0/300 nack=miss blk=16384 mb=1 md5=" MD5_A);

  MemBackend idle(16384);
  EXPECT_STR(binBegin(idle, 300, 1, MD5_A_RAW), "Err - run 'start ota' first");
  EXPECT_STR(binBegin(idle, 300, 0, MD5_A_RAW), "Err - ack_every range 1..64");   // payload checked first
}

static void testBeginRepeat() {
  g_case = "begin repeat";
  MemBackend s(16384);
  start(s);
  EXPECT_STR(text(s, "begin 300 " MD5_A " 4"), "OK - OTA begin");
  // Lost reply: the same BEGIN again, on either transport, in either case.
  EXPECT_STR(text(s, "begin 300 " MD5_A " 4"), "OK - OTA begin");
  EXPECT_STR(text(s, "begin 300 00112233445566778899AABBCCDDEEFF 4"), "OK - OTA begin");
  EXPECT_STR(binBegin(s, 300, 4, MD5_A_RAW), "OK - OTA begin");
  // Anything else is another transfer.
  EXPECT_STR(text(s, "begin 301 " MD5_A " 4"), "Err - OTA already running");
  EXPECT_STR(text(s, "begin 300 " MD5_B " 4"), "Err - OTA already running");
  EXPECT_STR(text(s, "begin 300 " MD5_A " 5"), "Err - OTA already running");
  EXPECT_STR(text(s, "begin 300 " MD5_A), "Err - OTA already running");   // ack_every defaults to 1
  EXPECT_STR(text(s, "begin 300"), "Err - MD5 required");
  // Once a byte is in, even out of order, BEGIN is refused before it is parsed.
  EXPECT_STR(textWrite(s, 100, 50), "Err - offset 100 expected 0");
  EXPECT_STR(text(s, "begin 300 " MD5_A " 4"), "Err - OTA already running");
  EXPECT_STR(text(s, "begin"), "Err - OTA already running");
  EXPECT_STR(binBegin(s, 300, 4, MD5_A_RAW), "Err - OTA already running");
  EXPECT_STR(text(s, "status"), "OTA active 0/300 nack=miss blk=16384 miss=0+100,150+150 mb=1 md5=" MD5_A);
}

static void testBinaryNominal() {
  g_case = "binary nominal";
  MemBackend s(16384);
  const uint32_t size = 40000;   // 2 full blocks + 7232 bytes; 132 does not divide any of it
  EXPECT_STR(bin(s, LoRaOTASession::BIN_OP_START, NULL, 0),
             "OK - OTA ready (100kB free, blk=16384, nack=miss, mb=1, vtor=10000000, board=" BOARD ")");
  EXPECT_STR(binBegin(s, size, 1, MD5_A_RAW), "OK - OTA begin");

  // Chunks are sent in order, with a STATUS each time a block boundary is crossed.
  // The chunk that straddles the boundary completes the block and carries the
  // first bytes of the next one: the complete block is flushed for them, so the
  // STATUS that follows already describes the next block and its missing tail.
  static const char *const want[3] = {
    "OTA active 16500/40000 nack=miss blk=16384 miss=16500+16268 mb=1 md5=" MD5_A,
    "OTA active 32868/40000 nack=miss blk=16384 miss=32868+7132 mb=1 md5=" MD5_A,
    "OTA active 40000/40000 nack=miss blk=16384 mb=1 md5=" MD5_A,
  };
  static const size_t want_written[3] = { 16384, 32768, 40000 };
  int statuses = 0;
  for (uint32_t off = 0; off < size; off += 132) {
    size_t n = size - off < 132 ? size - off : 132;
    EXPECT_STR(binWrite(s, off, n, off % 7), "");   // WRITE is never answered; padding is ignored
    if ((off + n) / 16384 != off / 16384 || off + n == size) {
      EXPECT(statuses < 3);
      if (statuses >= 3) break;
      EXPECT_STR(binStatus(s), want[statuses]);
      EXPECT(s.written == want_written[statuses]);
      statuses++;
    }
  }
  EXPECT(statuses == 3 && s.writes == 3);
  EXPECT_STR(bin(s, LoRaOTASession::BIN_OP_END, NULL, 0), "OK - OTA staged, reboot now");
  EXPECT(s.written == size && memcmp(s.image, g_fw, size) == 0);
  EXPECT_STR(bin(s, LoRaOTASession::BIN_OP_END, NULL, 0), "OK - OTA staged, reboot now");
  EXPECT_STR(binStatus(s), "OTA staged, reboot now");
  EXPECT_STR(binStatus(s, 132), "OTA staged, reboot now");
}

// A client that never asks for status between blocks: data for the next block
// flushes the complete one instead of being dropped.
static void testFlushOnNextBlock() {
  g_case = "flush on next block";
  MemBackend s(1024);
  const size_t size = 2500;
  EXPECT_STR(start(s), "OK - OTA ready (100kB free, blk=1024, nack=miss, mb=1, vtor=10000000, board=" BOARD ")");
  EXPECT_STR(text(s, "begin 2500 " MD5_A), "OK - OTA begin");
  for (size_t off = 0; off < size; off += 100) {
    EXPECT_STR(textWrite(s, off, size - off < 100 ? size - off : 100), "OK");
  }
  EXPECT(s.writes == 2 && s.written == 2048);   // the last, short block waits for END
  EXPECT_STR(text(s, "end"), "OK - OTA staged, reboot now");
  EXPECT(s.writes == 3 && s.written == size && memcmp(s.image, g_fw, size) == 0);
}

static void testOutOfOrderAndRepair() {
  g_case = "out of order, duplicates, repair";
  MemBackend s(16384);
  start(s);
  EXPECT_STR(binBegin(s, 40000, 1, MD5_A_RAW), "OK - OTA begin");
  EXPECT_STR(binWrite(s, 0, 100), "");
  EXPECT_STR(binWrite(s, 100, 100), "");
  // 200..299 lost
  EXPECT_STR(binWrite(s, 300, 100), "");
  EXPECT_STR(binWrite(s, 400, 100), "");
  EXPECT_STR(binWrite(s, 300, 100), "");   // duplicate
  EXPECT_STR(binWrite(s, 350, 100), "");   // overlapping resend
  EXPECT_STR(binStatus(s),
             "OTA active 200/40000 nack=miss blk=16384 miss=200+100,500+15884 mb=1 md5=" MD5_A);
  EXPECT_STR(text(s, "status"),
             "OTA active 200/40000 nack=miss blk=16384 miss=200+100,500+15884 mb=1 md5=" MD5_A);
  // Bitmap over 100-byte slots: 164 slots, 41 digits; slot 2 and slots 5.. missing.
  EXPECT_STR(binStatus(s, 100),
             "OTA active 200/40000 nack=miss blk=16384 mb=0:100:4efffffffffffffffffffffffffffffffffffffff"
             " mb=1 md5=" MD5_A);
  // In text transport a stored out-of-order chunk is still answered with the resync point.
  EXPECT_STR(textWrite(s, 500, 100), "Err - offset 500 expected 200");
  EXPECT_STR(textWrite(s, 0, 100), "Err - offset 0 expected 200");   // rewound resend
  // Repair.
  EXPECT_STR(binWrite(s, 200, 100), "");
  EXPECT_STR(binStatus(s), "OTA active 600/40000 nack=miss blk=16384 miss=600+15784 mb=1 md5=" MD5_A);
  EXPECT_STR(binStatus(s, 100),
             "OTA active 600/40000 nack=miss blk=16384 mb=0:100:0cfffffffffffffffffffffffffffffffffffffff"
             " mb=1 md5=" MD5_A);
  EXPECT(s.writes == 0);

  // Beyond the window while the block has holes: refused (text shows it).
  EXPECT_STR(textWrite(s, 20000, 100), "Err - offset 20000 expected 600");
  EXPECT_STR(binWrite(s, 20000, 100), "");

  // Fill the block backwards, then check that it is flushed by STATUS only.
  for (uint32_t off = 16300; off >= 600 && off < 16384; off -= 100) {
    EXPECT_STR(binWrite(s, off, off == 16300 ? 84 : 100), "");
    if (off == 600) break;
  }
  EXPECT(s.writes == 0);
  EXPECT_STR(binStatus(s, 100), "OTA active 16384/40000 nack=miss blk=16384"
             " mb=16384:100:fffffffffffffffffffffffffffffffffffffffff mb=1 md5=" MD5_A);
  EXPECT(s.writes == 1 && s.written == 16384 && memcmp(s.image, g_fw, 16384) == 0);
  // A late duplicate of flushed data is ignored.
  EXPECT_STR(binWrite(s, 16300, 84), "");
  EXPECT_STR(textWrite(s, 100, 100), "Err - offset 100 expected 16384");
  EXPECT_STR(binStatus(s), "OTA active 16384/40000 nack=miss blk=16384 mb=1 md5=" MD5_A);

  // A chunk straddling the flushed boundary keeps its part inside the new block.
  EXPECT_STR(binWrite(s, 16334, 100), "");
  EXPECT_STR(binStatus(s), "OTA active 16434/40000 nack=miss blk=16384 miss=16434+16334 mb=1 md5=" MD5_A);
}

static void testLastBlockBitmap() {
  g_case = "short last block";
  MemBackend s(1024);
  start(s);
  EXPECT_STR(text(s, "begin 1100 " MD5_A), "OK - OTA begin");
  for (size_t off = 0; off < 1000; off += 100) binWrite(s, (uint32_t) off, 100);
  EXPECT_STR(binWrite(s, 1000, 24), "");
  EXPECT_STR(binStatus(s, 100), "OTA active 1024/1100 nack=miss blk=1024 mb=1024:100:1 mb=1 md5=" MD5_A);
  // Last block: 76 bytes, one partial slot.
  EXPECT_STR(binWrite(s, 1050, 50), "");
  EXPECT_STR(binStatus(s, 100), "OTA active 1024/1100 nack=miss blk=1024 mb=1024:100:1 mb=1 md5=" MD5_A);
  EXPECT_STR(binStatus(s), "OTA active 1024/1100 nack=miss blk=1024 miss=1024+26 mb=1 md5=" MD5_A);
  EXPECT_STR(bin(s, LoRaOTASession::BIN_OP_END, NULL, 0), "Err - size mismatch (1024/1100)");
  EXPECT_STR(text(s, "end"), "Err - size mismatch (1024/1100)");
  EXPECT_STR(binWrite(s, 1024, 26), "");
  EXPECT_STR(binStatus(s, 100), "OTA active 1100/1100 nack=miss blk=1024 mb=1 md5=" MD5_A);
  EXPECT_STR(bin(s, LoRaOTASession::BIN_OP_END, NULL, 0), "OK - OTA staged, reboot now");
  EXPECT(s.written == 1100 && memcmp(s.image, g_fw, 1100) == 0);
}

static void testMissListLimits() {
  g_case = "miss list limits";
  MemBackend s(16384);
  start(s);
  text(s, "begin 40000 " MD5_A);
  // Ten 10-byte runs, every other one missing: at most 8 holes are listed.
  for (uint32_t off = 0; off < 200; off += 20) binWrite(s, off, 10);
  EXPECT_STR(binStatus(s), "OTA active 10/40000 nack=miss blk=16384"
             " miss=10+10,30+10,50+10,70+10,90+10,110+10,130+10,150+10 mb=1 md5=" MD5_A);
  // Complete the first block, then do the same in the second: the entries are
  // longer, and the trailing fields are only added while they fit in the reply.
  for (uint32_t off = 0; off < 16384; off += 128) binWrite(s, off, 128);
  EXPECT_STR(binStatus(s), "OTA active 16384/40000 nack=miss blk=16384 mb=1 md5=" MD5_A);
  for (uint32_t off = 16384; off < 16584; off += 20) binWrite(s, off, 10);
  EXPECT_STR(binStatus(s), "OTA active 16394/40000 nack=miss blk=16384"
             " miss=16394+10,16414+10,16434+10,16454+10,16474+10,16494+10,16514+10,16534+10 mb=1");
  // A bitmap too long for the reply is left out altogether (16 KiB of 10-byte slots).
  EXPECT_STR(binStatus(s, 10), "OTA active 16394/40000 nack=miss blk=16384 mb=1 md5=" MD5_A);
}

static void testRangeTableFull() {
  g_case = "segment table full";
  MemBackend s(16384);
  start(s);
  text(s, "begin 40000 " MD5_A);
  // 64 disjoint runs fill the table; a 65th is dropped, in order data still merges.
  for (uint32_t i = 0; i < 64; i++) binWrite(s, 100 + i * 20, 10);
  EXPECT_STR(textWrite(s, 5000, 10), "Err - offset 5000 expected 0");
  EXPECT_STR(textWrite(s, 0, 100), "OK");   // merges into the first run
  EXPECT_STR(binStatus(s, 0), "OTA active 110/40000 nack=miss blk=16384"
             " miss=110+10,130+10,150+10,170+10,190+10,210+10,230+10,250+10 mb=1 md5=" MD5_A);
  EXPECT_STR(textWrite(s, 5000, 10), "Err - offset 5000 expected 110");
  EXPECT_STR(binStatus(s, 255), "OTA active 110/40000 nack=miss blk=16384"
             " mb=0:255:ffffffffffffffff1 mb=1 md5=" MD5_A);
}

static void testWriteErrors() {
  g_case = "write errors and overflows";
  MemBackend s(16384);
  start(s);
  text(s, "begin 300 " MD5_A);
  EXPECT_STR(text(s, "write"), "Err - missing OTA chunk");
  EXPECT_STR(text(s, "write 10 "), "Err - missing OTA chunk");   // an offset and nothing else
  EXPECT_STR(text(s, "write 0 zz"), "Err - bad OTA hex");
  EXPECT_STR(text(s, "write 0 abc"), "Err - bad OTA hex");
  EXPECT_STR(textWrite(s, 250, 100), "Err - OTA overflow");
  EXPECT_STR(textWrite(s, 300, 1), "Err - OTA overflow");
  EXPECT_STR(text(s, "write 4294967295 0011"), "Err - OTA overflow");   // offset + len wraps 32 bits
  EXPECT_STR(text(s, "write 4294967200 00112233"), "Err - OTA overflow");
  {
    char cmd[400] = "write 0 ";
    for (int i = 0; i < 161; i++) strcat(cmd, "00");   // more than one chunk can carry
    EXPECT_STR(text(s, cmd), "Err - bad OTA hex");
  }
  EXPECT_STR(text(s, "status"), "OTA active 0/300 nack=miss blk=16384 mb=1 md5=" MD5_A);

  // Binary: malformed WRITEs are dropped without a word, and change nothing.
  const uint8_t tiny[5] = { 0, 0, 0, 0, 10 };
  EXPECT_STR(bin(s, LoRaOTASession::BIN_OP_WRITE, tiny, 5), "");
  const uint8_t zero_len[8] = { 0, 0, 0, 0, 0, 1, 2, 3 };
  EXPECT_STR(bin(s, LoRaOTASession::BIN_OP_WRITE, zero_len, 8), "");
  const uint8_t truncated[8] = { 0, 0, 0, 0, 50, 1, 2, 3 };
  EXPECT_STR(bin(s, LoRaOTASession::BIN_OP_WRITE, truncated, 8), "");
  uint8_t too_long[5 + 161] = { 0, 0, 0, 0, 161 };
  EXPECT_STR(bin(s, LoRaOTASession::BIN_OP_WRITE, too_long, sizeof(too_long)), "");
  EXPECT_STR(binWrite(s, 0xFFFFFFF0u, 100), "");
  EXPECT_STR(binWrite(s, 250, 100), "");
  EXPECT_STR(text(s, "status"), "OTA active 0/300 nack=miss blk=16384 mb=1 md5=" MD5_A);

  EXPECT_STR(bin(s, 0, NULL, 0), "Err - unknown OTA bin cmd");
  EXPECT_STR(bin(s, 7, NULL, 0), "Err - unknown OTA bin cmd");
  EXPECT_STR(bin(s, LoRaOTASession::BIN_OP_STATUS, NULL, 3), "Err - bad payload");
  EXPECT(!s.handleBinaryCommand(LoRaOTASession::BIN_OP_STATUS, NULL, 0, NULL));
}

static void testAbort() {
  g_case = "abort";
  MemBackend s(16384);
  EXPECT_STR(text(s, "abort"), "OK - OTA aborted");   // nothing to abort is not an error
  EXPECT(s.client_aborts == 1);
  start(s);
  text(s, "begin 300 " MD5_A);
  textWrite(s, 0, 100);
  EXPECT_STR(text(s, "abort"), "OK - OTA aborted");
  EXPECT(s.client_aborts == 2 && !s.isActive() && !s.isArmed() && !s.isSleepInhibited());
  EXPECT_STR(text(s, "status"), "OTA idle board=" BOARD);
  EXPECT_STR(textWrite(s, 100, 100), "Err - OTA not started");
  EXPECT_STR(text(s, "begin 300 " MD5_A), "Err - run 'start ota' first");

  // Binary, and on a staged image: the backend is told to disarm it.
  start(s);
  text(s, "begin 100 " MD5_A);
  textWrite(s, 0, 100);
  EXPECT_STR(text(s, "end"), "OK - OTA staged, reboot now");
  EXPECT_STR(bin(s, LoRaOTASession::BIN_OP_ABORT, NULL, 0), "OK - OTA aborted");
  EXPECT(s.client_aborts == 3 && !s.isStaged() && !s.isSleepInhibited());
  EXPECT_STR(text(s, "status"), "OTA idle board=" BOARD);
  EXPECT_STR(text(s, "end"), "Err - OTA not started");
}

static void testExpiry() {
  g_case = "expiry";
  {
    // Dropped by tick(), with no command at all.
    MemBackend s(16384);
    start(s);
    text(s, "begin 300 " MD5_A);
    textWrite(s, 0, 100);
    g_now += SESSION_TIMEOUT_MS;   // exactly the timeout: not expired yet
    s.tick();
    EXPECT(s.isActive() && s.isSleepInhibited() && s.aborts == 0);
    g_now += 1;
    EXPECT(!s.isSleepInhibited());   // reported at once, before any tick
    s.tick();
    EXPECT(!s.isActive() && !s.isArmed() && s.aborts == 1 && s.client_aborts == 0);
    EXPECT_STR(text(s, "status"), "OTA idle board=" BOARD);
  }
  {
    // Without tick(), the next command finds the session expired.
    MemBackend s(16384);
    start(s);
    text(s, "begin 300 " MD5_A);
    g_now += SESSION_TIMEOUT_MS + 1;
    EXPECT_STR(textWrite(s, 0, 100), "Err - OTA not started");
    EXPECT(s.aborts == 1);
    EXPECT_STR(text(s, "begin 300 " MD5_A), "Err - run 'start ota' first");
  }
  {
    // Any OTA command keeps the session alive, a binary WRITE included.
    MemBackend s(16384);
    start(s);
    binBegin(s, 300, 1, MD5_A_RAW);
    for (int i = 0; i < 4; i++) {
      g_now += SESSION_TIMEOUT_MS - 1000;
      s.tick();
      if (i < 3) binWrite(s, (uint32_t) i * 100, 100); else binStatus(s);
    }
    EXPECT_STR(binStatus(s), "OTA active 300/300 nack=miss blk=16384 mb=1 md5=" MD5_A);
    EXPECT(s.aborts == 0);
    // An armed session with no BEGIN expires too, also when START is what comes next.
    g_now += SESSION_TIMEOUT_MS + 1;
    EXPECT_STR(start(s), "OK - OTA ready (100kB free, blk=16384, nack=miss, mb=1, vtor=10000000, board=" BOARD ")");
    EXPECT(s.aborts == 1);
    g_now += SESSION_TIMEOUT_MS + 1;
    EXPECT_STR(binStatus(s), "OTA idle board=" BOARD);
    EXPECT(s.aborts == 2);
  }
  {
    // Reboot grace after END: awake for 60 s, staged for as long as it takes.
    MemBackend s(16384);
    start(s);
    text(s, "begin 100 " MD5_A);
    textWrite(s, 0, 100);
    EXPECT_STR(text(s, "end"), "OK - OTA staged, reboot now");
    EXPECT(s.isSleepInhibited());
    g_now += REBOOT_GRACE_MS - 1;
    s.tick();
    EXPECT(s.isSleepInhibited());
    g_now += 1;
    EXPECT(!s.isSleepInhibited());
    g_now += SESSION_TIMEOUT_MS * 3;
    s.tick();
    EXPECT_STR(text(s, "status"), "OTA staged, reboot now");   // a staged image does not expire
    EXPECT_STR(text(s, "end"), "OK - OTA staged, reboot now");
    EXPECT(s.aborts == 0);
    g_now += 0xFFFFFFFFu - SESSION_TIMEOUT_MS * 3;   // millis() wrapped all the way round
    EXPECT(!s.isSleepInhibited());
  }
}

static void testBackendFailures() {
  g_case = "backend failures";
  {
    // A failed flush is reported by the STATUS that triggered it; the session is gone.
    MemBackend s(1024);
    s.fail_write_at = 1500;
    start(s);
    binBegin(s, 3000, 1, MD5_A_RAW);
    for (uint32_t off = 0; off < 1024; off += 128) binWrite(s, off, 128);
    EXPECT_STR(binStatus(s), "OTA active 1024/3000 nack=miss blk=1024 mb=1 md5=" MD5_A);
    for (uint32_t off = 1024; off < 2048; off += 128) binWrite(s, off, 128);
    EXPECT_STR(binStatus(s), "Err - write failed (4)");
    EXPECT(s.aborts == 1 && s.client_aborts == 0 && !s.isActive() && !s.isArmed());
    EXPECT_STR(binStatus(s), "OTA idle board=" BOARD);
    EXPECT_STR(bin(s, LoRaOTASession::BIN_OP_END, NULL, 0), "Err - OTA not started");
    s.fail_write_at = -1;
    EXPECT_STR(start(s), "OK - OTA ready (100kB free, blk=1024, nack=miss, mb=1, vtor=10000000, board=" BOARD ")");
  }
  {
    // ... or by END, for the last block.
    MemBackend s(1024);
    s.fail_write_at = 100;
    start(s);
    text(s, "begin 200 " MD5_A);
    EXPECT_STR(textWrite(s, 0, 100), "OK");
    EXPECT_STR(textWrite(s, 100, 100), "OK");
    EXPECT_STR(text(s, "end"), "Err - write failed (4)");
    EXPECT(s.aborts == 1 && !s.isActive() && !s.isStaged());
    EXPECT_STR(text(s, "end"), "Err - OTA not started");
  }
  {
    // Image refused at END (bad MD5, bad gzip...): dropped, and a new START is accepted.
    MemBackend s(1024);
    s.fail_end = true;
    start(s);
    text(s, "begin 200 " MD5_A);
    textWrite(s, 0, 100);
    textWrite(s, 100, 100);
    EXPECT_STR(text(s, "end"), "Err - end failed (7)");
    EXPECT(s.aborts == 1 && s.client_aborts == 0 && !s.isActive() && !s.isStaged() && !s.isSleepInhibited());
    EXPECT_STR(text(s, "status"), "OTA idle board=" BOARD);
    EXPECT_STR(start(s), "OK - OTA ready (100kB free, blk=1024, nack=miss, mb=1, vtor=10000000, board=" BOARD ")");
  }
  {
    // Early refusal from the first bytes (the RP2040 vector table check).
    MemBackend s(1024);
    s.head_bytes = 0x108;
    start(s);
    text(s, "begin 2000 " MD5_A);
    g_fw[0] = 0xBA;
    EXPECT_STR(textWrite(s, 100, 100), "Err - offset 100 expected 0");   // not checked until contiguous
    EXPECT_STR(textWrite(s, 200, 100), "Err - offset 200 expected 0");
    EXPECT_STR(textWrite(s, 0, 100), "Err - wrong image: vtor 00000000, node 10000000");
    g_fw[0] = 0x1f;
    EXPECT(s.aborts == 1 && !s.isActive() && !s.isArmed() && s.writes == 0);
    EXPECT_STR(textWrite(s, 300, 100), "Err - OTA not started");
    // An acceptable head is checked once and the transfer goes on.
    start(s);
    text(s, "begin 2000 " MD5_A);
    for (size_t off = 0; off < 2000; off += 100) EXPECT_STR(textWrite(s, off, 100), "OK");
    EXPECT_STR(text(s, "end"), "OK - OTA staged, reboot now");
    EXPECT(memcmp(s.image, g_fw, 2000) == 0);
  }
}

// The staging buffer could not be allocated (here: none configured): chunks go
// straight to the backend, strictly in order.
static void testNoStageBuffer() {
  g_case = "no stage buffer";
  MemBackend s(0, 4096);
  EXPECT_STR(start(s), "OK - OTA ready (100kB free, blk=4096, nack=miss, mb=1, vtor=10000000, board=" BOARD ")");
  EXPECT_STR(text(s, "begin 300 " MD5_A " 2"), "OK - OTA begin");
  EXPECT_STR(textWrite(s, 100, 100), "Err - offset 100 expected 0");
  EXPECT_STR(textWrite(s, 0, 100), "");
  EXPECT(s.writes == 1 && s.written == 100);
  EXPECT_STR(textWrite(s, 0, 100), "Err - offset 0 expected 100");
  EXPECT_STR(text(s, "begin 300 " MD5_A " 2"), "Err - OTA already running");
  EXPECT_STR(textWrite(s, 100, 100), "OK");
  EXPECT_STR(binStatus(s, 100), "OTA active 200/300 nack=miss blk=4096 mb=1 md5=" MD5_A);
  EXPECT_STR(text(s, "end"), "Err - size mismatch (200/300)");
  EXPECT_STR(textWrite(s, 200, 100), "OK");
  EXPECT_STR(text(s, "end"), "OK - OTA staged, reboot now");
  EXPECT(s.written == 300 && memcmp(s.image, g_fw, 300) == 0);
}

// ---- board identity ----

// Plants 'len' bytes in the test firmware; fillFirmware() undoes it.
static void plant(size_t offset, const char *bytes, size_t len) {
  memcpy(g_fw + offset, bytes, len);
}
#define PLANT(offset, literal) plant((offset), (literal), sizeof(literal))   // with its NUL

// Sends g_fw[0..size) over the binary transport, a STATUS after each block as
// a client does. Returns the last STATUS reply (the END reply when it got that far).
static const char *binSendImage(MemBackend &s, uint32_t size, uint8_t ack_byte = 1) {
  if (strcmp(binBegin(s, size, ack_byte, MD5_A_RAW), "OK - OTA begin") != 0) return g_reply;
  for (uint32_t off = 0; off < size; off += 128) {
    size_t n = size - off < 128 ? size - off : 128;
    EXPECT_STR(binWrite(s, off, n), "");
    if ((off + n) % 1024 == 0 || off + n == size) {
      if (strncmp(binStatus(s), "OTA active", 10) != 0) return g_reply;
    }
  }
  return bin(s, LoRaOTASession::BIN_OP_END, NULL, 0);
}

static void testBoardIdentity() {
  g_case = "board identity";
  const uint32_t size = 5000;
  EXPECT(LoRaOTASession::boardId() != NULL && strcmp(LoRaOTASession::boardId(), BOARD) == 0);

  {  // the image of this very board, marker across a block boundary: accepted
    MemBackend s(1024);
    PLANT(1020, "MCOTA-BOARD:" BOARD);
    EXPECT_STR(start(s), "OK - OTA ready (100kB free, blk=1024, nack=miss, mb=1, vtor=10000000, board=" BOARD ")");
    EXPECT_STR(binSendImage(s, size), "OK - OTA staged, reboot now");
    EXPECT(s.written == size && s.aborts == 0);
    fillFirmware();
  }

  {  // another board's image, marker across a block boundary: refused, binary transport
    MemBackend s(1024);
    PLANT(1020, "MCOTA-BOARD:other_board");
    start(s);
    // The write that hits the marker has no reply in binary transport: the
    // STATUS that flushes the second block carries the refusal, and so does
    // every STATUS until the next START.
    EXPECT_STR(binSendImage(s, size), "Err - wrong image: board other_board, node " BOARD);
    EXPECT(s.written == 1024);          // the block holding the end of the marker never reached the backend
    EXPECT(s.aborts == 1 && !s.isActive() && !s.isArmed());
    EXPECT_STR(binStatus(s), "Err - wrong image: board other_board, node " BOARD);
    EXPECT_STR(text(s, "status"), "Err - wrong image: board other_board, node " BOARD);
    EXPECT_STR(binWrite(s, 2048, 100), "");
    EXPECT_STR(text(s, "end"), "Err - OTA not started");
    EXPECT_STR(start(s), "OK - OTA ready (100kB free, blk=1024, nack=miss, mb=1, vtor=10000000, board=" BOARD ")");
    EXPECT_STR(text(s, "status"), "OTA armed");
    EXPECT_STR(text(s, "abort"), "OK - OTA aborted");
    EXPECT_STR(text(s, "status"), "OTA idle board=" BOARD);

    // Same image, forced by the admin: bit 7 of the ack_every byte.
    start(s);
    EXPECT_STR(binSendImage(s, size, 0x80 | 4), "OK - OTA staged, reboot now");
    EXPECT(s.written == size);
    // The waiver is per session.
    start(s);
    EXPECT_STR(binSendImage(s, size, 4), "Err - wrong image: board other_board, node " BOARD);
    fillFirmware();
  }

  {  // text transport: the refusal is the reply of the write that flushes the block
    MemBackend s(1024);
    PLANT(100, "MCOTA-BOARD:other_board");
    start(s);
    EXPECT_STR(text(s, "begin 5000 " MD5_A), "OK - OTA begin");
    for (size_t off = 0; off < 1024; off += 64) EXPECT_STR(textWrite(s, off, 64), "OK");
    EXPECT_STR(textWrite(s, 1024, 64), "Err - wrong image: board other_board, node " BOARD);
    EXPECT(s.written == 0 && s.aborts == 1);
    EXPECT_STR(text(s, "status"), "Err - wrong image: board other_board, node " BOARD);

    // 'anyboard', with and without ack_every; it is part of what makes a
    // repeated 'begin' the same 'begin'.
    start(s);
    EXPECT_STR(text(s, "begin 5000 " MD5_A " anyboard"), "OK - OTA begin");
    EXPECT_STR(text(s, "begin 5000 " MD5_A " anyboard"), "OK - OTA begin");
    EXPECT_STR(text(s, "begin 5000 " MD5_A), "Err - OTA already running");
    for (size_t off = 0; off < 1024; off += 64) EXPECT_STR(textWrite(s, off, 64), "OK");
    EXPECT_STR(textWrite(s, 1024, 64), "OK");
    EXPECT(s.written == 1024);
    EXPECT_STR(text(s, "abort"), "OK - OTA aborted");
    start(s);
    EXPECT_STR(text(s, "begin 5000 " MD5_A " 2 anyboard"), "OK - OTA begin");
    EXPECT_STR(text(s, "begin 5000 " MD5_A " 2 anyboard x"), "Err - too many args");
    EXPECT_STR(text(s, "begin 5000 " MD5_A " anyboardx"), "Err - bad ack_every");
    fillFirmware();
  }

  {  // no stage buffer: each chunk goes straight to the backend, and is checked on the way
    MemBackend s(0, 4096);
    PLANT(90, "MCOTA-BOARD:other_board");   // across the chunks [0,100) and [100,200)
    start(s);
    EXPECT_STR(text(s, "begin 300 " MD5_A), "OK - OTA begin");
    EXPECT_STR(textWrite(s, 0, 100), "OK");
    EXPECT_STR(textWrite(s, 100, 100), "Err - wrong image: board other_board, node " BOARD);
    EXPECT(s.written == 100 && s.aborts == 1);
    fillFirmware();
  }

  {  // what is not a marker does not count, and does not hide the one that follows
    MemBackend s(1024);
    PLANT(200, "MCOTA-BOARD:");                    // the bare prefix, then a NUL
    PLANT(300, "MCOTA-BOARD:%s (format string)");  // a space ends it: not an id
    PLANT(400, "MCOTA-BOARD:0123456789012345678901234567890123456789012345678");   // 49 chars
    PLANT(500, "MCOTA-BOARMCOTA-BOARD:" BOARD);    // a false start runs into the real one
    PLANT(600, "MCOTA-BOARD:other_board");         // the first well-formed marker decided
    start(s);
    EXPECT_STR(binSendImage(s, size), "OK - OTA staged, reboot now");
    PLANT(500, "MCOTA-BOARMCOTA-BOARD:third_board");
    start(s);
    EXPECT_STR(binSendImage(s, size), "Err - wrong image: board third_board, node " BOARD);
    fillFirmware();

    // No marker at all: an image from before the marker existed. Accepted.
    start(s);
    EXPECT_STR(binSendImage(s, size), "OK - OTA staged, reboot now");
  }

  {  // a gzip stream is opaque to the base: checking it is up to a backend that inflates
    MemBackend s(1024);
    g_fw[1] = 0x8b;
    PLANT(100, "MCOTA-BOARD:other_board");
    start(s);
    EXPECT_STR(binSendImage(s, size), "OK - OTA staged, reboot now");
    fillFirmware();

    // ... which hands the inflated bytes to checkImageBytes() in pieces of its
    // own choosing: the marker is found wherever the pieces are cut.
    static const char marker[] = "xxMCOTA-BOARD:other_board\0yy";
    char reply[200];
    for (size_t cut = 0; cut <= sizeof(marker); cut++) {
      text(s, "abort");
      start(s);
      EXPECT_STR(binBegin(s, size, 1, MD5_A_RAW), "OK - OTA begin");
      strcpy(reply, "<unset>");
      bool first = s.checkImageBytes((const uint8_t *) marker, cut, reply);
      bool second = first && s.checkImageBytes((const uint8_t *) marker + cut, sizeof(marker) - cut, reply);
      // "xx" + prefix + id + NUL: the verdict falls in the first piece only when it holds the NUL
      EXPECT(first == (cut < 2 + 12 + 11 + 1));
      EXPECT(!second);
      EXPECT_STR(reply, "Err - wrong image: board other_board, node " BOARD);
    }
    // After the verdict the rest of the image is not looked at again.
    text(s, "abort");
    start(s);
    EXPECT_STR(binBegin(s, size, 1, MD5_A_RAW), "OK - OTA begin");
    static const char two[] = "MCOTA-BOARD:" BOARD "\0MCOTA-BOARD:other_board";
    EXPECT(s.checkImageBytes((const uint8_t *) two, sizeof(two), reply));
    // Forced: nothing is refused.
    text(s, "abort");
    start(s);
    EXPECT_STR(binBegin(s, size, 0x80 | 1, MD5_A_RAW), "OK - OTA begin");
    EXPECT(s.checkImageBytes((const uint8_t *) marker, sizeof(marker), reply));
  }
}

int main() {
  fillFirmware();
  testTextNominal();
  testStartReplies();
  testBeginParsing();
  testBeginRepeat();
  testBinaryNominal();
  testFlushOnNextBlock();
  testOutOfOrderAndRepair();
  testLastBlockBitmap();
  testMissListLimits();
  testRangeTableFull();
  testWriteErrors();
  testAbort();
  testExpiry();
  testBackendFailures();
  testNoStageBuffer();
  testBoardIdentity();
  printf("%d checks, %d failed\n", g_checks, g_failed);
  return g_failed == 0 ? 0 : 1;
}
