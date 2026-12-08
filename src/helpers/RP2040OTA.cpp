#if defined(RP2040_PLATFORM)

#include "RP2040OTA.h"

#include <Arduino.h>
#include <LittleFS.h>
#include <Updater.h>
#if __has_include(<pico_base/pico/ota_command.h>)
  #include <pico_base/pico/ota_command.h>   // _OTA_COMMAND_FILE, as PicoOTA and the OTA stub use it
#endif
#include <string.h>
#include <stddef.h>

#if defined(MLK_DUAL_OTA)
  #include "dual_ota/dual_ota_format.h"
#endif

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

#if defined(MLK_DUAL_OTA)
// Dual OTA layout: UART bootloader (0x10000000) -> immutable shim (0x10004000)
// -> application (0x10007000). The stock PicoOTA command is never executed here;
// the shim consumes its own command (mcota2.cmd) and copies firmware.bin to the
// application slot after checking its CRC. The shim does not inflate gzip.

static uint32_t dualOTACRC32Update(uint32_t crc, const void *source, size_t length) {
  const uint8_t *data = (const uint8_t *) source;
  for (size_t i = 0; i < length; i++) {
    crc ^= data[i];
    for (uint8_t bit = 0; bit < 8; bit++) {
      crc = (crc & 1u) ? ((crc >> 1) ^ 0xedb88320u) : (crc >> 1);
    }
  }
  return crc;
}

// Stage 2 of the ESP32 migration reseals the UART header over the shim alone.
// Until then the header still covers shim+application, so replacing the
// application would make the bootloader refuse the next boot.
static bool dualOTASerialHeaderFinalized() {
  const MLKDualOTAUARTHeaderPrefix *header =
      (const MLKDualOTAUARTHeaderPrefix *) MLK_DUAL_OTA_UART_HEADER_ADDRESS;
  if (header->vtor != MLK_DUAL_OTA_SHIM_ADDRESS ||
      header->size != MLK_DUAL_OTA_SHIM_SIZE) {
    return false;
  }
  uint32_t shim_crc = ~dualOTACRC32Update(
      0xffffffffu, (const void *) MLK_DUAL_OTA_SHIM_ADDRESS, MLK_DUAL_OTA_SHIM_SIZE);
  return header->crc32 == shim_crc;
}

static bool dualOTAAppVectorsOK(const uint32_t vectors[2], size_t image_size) {
  uint32_t stack = vectors[0];
  uint32_t reset = vectors[1];
  uint32_t reset_address = reset & ~1u;
  uint32_t image_end = MLK_DUAL_OTA_APP_ADDRESS + (uint32_t) image_size;
  return (stack & 3u) == 0u
      && stack >= 0x20000000u && stack <= 0x20042000u
      && (reset & 1u) != 0u
      && reset_address >= MLK_DUAL_OTA_APP_ADDRESS
      && reset_address < image_end
      && image_end <= MLK_DUAL_OTA_FS_START;
}

static void removeDualOTACommand() {
  LittleFS.remove(MLK_DUAL_OTA_COMMAND_TEMP);
  LittleFS.remove(MLK_DUAL_OTA_COMMAND_FILE);
}

// Writes mcota2.cmd for the image Update just verified (MD5) in firmware.bin.
static bool commitDualOTACommand(size_t image_size, char reply[]) {
  static const uint8_t command_magic[8] = MLK_DUAL_OTA_COMMAND_MAGIC_BYTES;
  // Core 0 has a 2 KiB stack on RP2040. Keep the CRC work buffer and the
  // intentionally non-inline (656-byte) LittleFS record out of that stack.
  static uint8_t buffer[1024];
  static MLKDualOTACommand command;

  // Updater always creates the stock PicoOTA command targeting XIP_BASE.
  // The immutable shim ignores it, but remove it immediately so this staged
  // image can never be dangerous if the flash layout is changed later.
  LittleFS.remove(_OTA_COMMAND_FILE);
  LittleFS.remove(MLK_DUAL_OTA_COMMAND_TEMP);

  File firmware = LittleFS.open(MLK_DUAL_OTA_STAGED_FILE, "r");
  if (!firmware || firmware.size() != image_size || image_size < 8
      || image_size > MLK_DUAL_OTA_MAX_APP_SIZE) {
    if (firmware) firmware.close();
    strcpy(reply, "Err - invalid dual OTA image size");
    return false;
  }

  uint32_t vectors[2];
  if (firmware.read((uint8_t *) vectors, sizeof(vectors)) != sizeof(vectors)
      || !dualOTAAppVectorsOK(vectors, image_size)
      || !firmware.seek(0)) {
    firmware.close();
    strcpy(reply, "Err - firmware is not a 0x10007000 image");
    return false;
  }

  uint32_t image_crc = 0xffffffffu;
  size_t remaining = image_size;
  while (remaining > 0) {
    size_t length = remaining < sizeof(buffer) ? remaining : sizeof(buffer);
    if (firmware.read(buffer, length) != length) {
      firmware.close();
      strcpy(reply, "Err - staged firmware read failed");
      return false;
    }
    image_crc = dualOTACRC32Update(image_crc, buffer, length);
    remaining -= length;
  }
  firmware.close();

  memset(&command, 0, sizeof(command));
  memcpy(command.magic, command_magic, sizeof(command.magic));
  command.version = MLK_DUAL_OTA_COMMAND_VERSION;
  command.header_size = sizeof(command);
  command.target_address = MLK_DUAL_OTA_APP_ADDRESS;
  command.file_offset = 0;
  command.image_length = (uint32_t) image_size;
  command.image_crc32 = ~image_crc;
  strncpy(command.filename, MLK_DUAL_OTA_STAGED_FILE, sizeof(command.filename) - 1);
  command.command_crc32 = ~dualOTACRC32Update(
      0xffffffffu, &command, offsetof(MLKDualOTACommand, command_crc32));

  File temp = LittleFS.open(MLK_DUAL_OTA_COMMAND_TEMP, "w");
  if (!temp || temp.write((const uint8_t *) &command, sizeof(command)) != sizeof(command)) {
    if (temp) temp.close();
    LittleFS.remove(MLK_DUAL_OTA_COMMAND_TEMP);
    strcpy(reply, "Err - dual OTA command write failed");
    return false;
  }
  temp.close();

  LittleFS.remove(MLK_DUAL_OTA_COMMAND_FILE);
  if (!LittleFS.rename(MLK_DUAL_OTA_COMMAND_TEMP, MLK_DUAL_OTA_COMMAND_FILE)) {
    LittleFS.remove(MLK_DUAL_OTA_COMMAND_TEMP);
    strcpy(reply, "Err - dual OTA command commit failed");
    return false;
  }
  return true;
}
#endif

RP2040OTAController::RP2040OTAController()
  : LoRaOTASession({ RP2040_OTA_STAGE_BUFFER_BYTES, OTA_UPDATER_INTERNAL_BLOCK,
                     RP2040_OTA_SESSION_TIMEOUT_MS, RP2040_OTA_REBOOT_GRACE_MS }) {
  _last_error[0] = 0;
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
bool RP2040OTAController::backendCheckHead(const uint8_t *head, size_t len, char reply[]) {
  if (head[0] == 0x1f && head[1] == 0x8b) {
#if defined(MLK_DUAL_OTA)
    // The shim copies firmware.bin verbatim: a gzip image would brick the slot
    // (commitDualOTACommand's vector check would catch it, but only at 'end').
    strcpy(_last_error, "Err - gzip not supported by dual OTA (gz=0)");
    strcpy(reply, _last_error);
    return false;
#else
    return true;   // gzip: decompressed by the bootloader
#endif
  }
  const uint32_t image_vtor = imageVectorTable(head, len);
  const uint32_t node_vtor = nodeVectorTable();
  if (node_vtor == 0 || image_vtor == node_vtor) return true;   // own layout unknown: do not block
  snprintf(_last_error, sizeof(_last_error), "Err - wrong image: vtor %08lx, node %08lx",
           (unsigned long) image_vtor, (unsigned long) node_vtor);
  strcpy(reply, _last_error);
  return false;
}

// With no session, 'status' keeps reporting why the last one was dropped, until
// the next start: the refusal above happens on a write, which in binary
// transport has no reply to carry it.
void RP2040OTAController::backendIdleStatus(char reply[]) {
  strcpy(reply, _last_error[0] ? _last_error : "OTA idle");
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
  if (isArmed() || isActive() || isStaged() || Update.isRunning()) return;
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
#if defined(MLK_DUAL_OTA)
  removeDualOTACommand();
#endif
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

void RP2040OTAController::backendAbort(bool by_client) {
  (void) by_client;   // an expired session leaves nothing behind either
  discardUpdate();
}

bool RP2040OTAController::backendReady() const {
  return Update.isRunning();
}

bool RP2040OTAController::backendStart(char reply[]) {
#if defined(MLK_DUAL_OTA)
  // Stage 1 of the migration is bootable, but its UART header still covers
  // shim+application: replacing the application now would invalidate it on the
  // next reboot. Stage 2 seals only the immutable shim and makes LoRa OTA safe.
  if (!dualOTASerialHeaderFinalized()) {
    strcpy(reply, "Err - finish ESP32 migration stage 2");
    OTA_DEBUG_PRINTLN("rejected: UART header is not finalized for dual OTA");
    clearSession();
    return false;
  }
#endif

  if (!LittleFS.begin()) {
    strcpy(reply, "Err - LittleFS unavailable");
    clearSession();
    return false;
  }

  if (Update.isRunning()) {
    strcpy(reply, "Err - OTA already running");
    return false;
  }

  // A new session supersedes an image staged earlier but not yet rebooted into:
  // left armed, its command would make a reset in the middle of this transfer
  // flash the half-written firmware.bin. Removing a leftover image here also
  // makes the free space reported below the space 'begin' will really have.
  discardUpdate();
  _last_error[0] = 0;
  return true;
}

void RP2040OTAController::backendStartInfo(StartInfo &info) {
  FSInfo fs_info;
  if (LittleFS.info(fs_info) && fs_info.totalBytes >= fs_info.usedBytes) {
    info.has_free = true;
    info.free_kb = (uint32_t)((fs_info.totalBytes - fs_info.usedBytes) / 1024ULL);
  }
  // vtor=: where this node's vector table lives, so the client can refuse an
  // image linked for another flash layout before sending it.
  snprintf(info.extra, sizeof(info.extra), ", vtor=%08lx", (unsigned long) nodeVectorTable());
#if defined(MLK_DUAL_OTA)
  info.gz = 0;   // the shim copies firmware.bin verbatim
#endif
}

bool RP2040OTAController::backendBegin(size_t size, const char *md5_hex, char reply[]) {
  if (Update.isRunning()) {
    strcpy(reply, "Err - OTA already running");
    return false;
  }

#if defined(MLK_DUAL_OTA)
  if (size > MLK_DUAL_OTA_MAX_APP_SIZE) {
    OTA_DEBUG_PRINTLN("begin rejected: image too large for dual OTA app slot");
    strcpy(reply, "Err - image exceeds dual OTA app slot");
    return false;
  }
  // A newly armed transfer supersedes any command left from an earlier staged
  // image. The running application is still intact at this point.
  removeDualOTACommand();
#endif

  // Nothing of an earlier update may survive into this one (see backendStart,
  // which normally did this already). The old image has to be removed, not
  // just truncated by Update.begin(): until the new file is first synced -
  // which Update only does at 'end' - LittleFS still counts the old blocks as
  // used, and a transfer that fits would run out of space.
  LittleFS.remove(_OTA_COMMAND_FILE);
  LittleFS.remove(OTA_IMAGE_FILE);

  if (!Update.begin(size, U_FLASH)) {
    sprintf(reply, "Err - begin failed (%u)", (uint32_t) Update.getError());
    OTA_DEBUG_PRINTLN("begin failed, err=%u", (uint32_t) Update.getError());
    clearSession();
    return false;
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
    const uint64_t image_bytes = (uint64_t) size + size / 256;
    const uint64_t need_bytes = ((image_bytes + fs_info.blockSize - 1) / fs_info.blockSize + 1)
                              * fs_info.blockSize;
    if (need_bytes > free_bytes) {
      OTA_DEBUG_PRINTLN("begin rejected: need %lu B, %lu B free",
                        (unsigned long) need_bytes, (unsigned long) free_bytes);
      sprintf(reply, "Err - begin failed (%u)", (uint32_t) UPDATE_ERROR_SPACE);
      dropSession();
      return false;
    }
  }

  if (!Update.setMD5(md5_hex)) {
    OTA_DEBUG_PRINTLN("begin failed: invalid md5 format");
    strcpy(reply, "Err - invalid MD5");
    dropSession();
    return false;
  }
  return true;
}

bool RP2040OTAController::backendWrite(const uint8_t *data, size_t len, char reply[]) {
  size_t written = Update.write((uint8_t *) data, len);
  if (written != len) {
    // The base then discards the update: a partial image is useless and may be
    // what filled the filesystem.
    sprintf(reply, "Err - write failed (%u)", (uint32_t) Update.getError());
    return false;
  }
  return true;
}

// On failure the base goes through the abort path: the rejected image is of no
// use and would keep the filesystem full.
bool RP2040OTAController::backendEnd(char reply[]) {
  if (!Update.end(false)) {
    sprintf(reply, "Err - end failed (%u)", (uint32_t) Update.getError());
    return false;
  }

#if defined(MLK_DUAL_OTA)
  // Update verified the MD5; replace the stock command with the shim's own.
  if (!commitDualOTACommand(expectedSize(), reply)) {
    OTA_DEBUG_PRINTLN("end failed: %s", reply);
    return false;
  }
#else
  // Update.end() ignores the result of PicoOTA's commit: on a full filesystem
  // it reports success with no command written, and the reboot would then
  // flash nothing while the client was told 'staged'. Reported with the
  // Updater's own 'no space' code, the only way that commit fails.
  if (!otaCommandArmed()) {
    OTA_DEBUG_PRINTLN("end failed: OTA command not written");
    sprintf(reply, "Err - end failed (%u)", (uint32_t) UPDATE_ERROR_SPACE);
    return false;
  }
#endif
  return true;
}

#endif
