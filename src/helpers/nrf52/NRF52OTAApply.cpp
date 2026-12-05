// Boot-time applier for the nRF52 mesh OTA image.
//
// The nRF52 has neither a second app bank (ESP32) nor a core-provided OTA stub
// (arduino-pico), so the received image is parked, compressed, in a staging
// area carved out of flash by the linker script, and copied over the app
// region at the next boot. The copy cannot run from flash - it is erasing the
// flash it would be executing from - so everything between the first erase and
// the reset lives in .data.ramfunc, which the startup code copies to RAM.
//
// Sequence, in order of how much it costs to get wrong:
//
//   1. record page: magic + FNV check, else nothing happens at all
//   2. if the app region already holds the staged image (CRC32 against the
//      gzip footer), the record is a leftover of an apply that was cut between
//      its last two flash operations: disarm it and boot normally
//   3. power gate, supplied by the board: on a battery that is too low the
//      apply is postponed - the record stays armed for a later boot
//   4. MD5 of the parked stream, re-hashed from flash (not trusted from RAM)
//   5. DRY RUN: the image is fully decompressed with a throwaway sink and must
//      yield exactly the byte count and the CRC32 its gzip footer claims. This
//      is the whole safety argument of design A - a corrupt or undecodable
//      image is thrown away here, with the running firmware still intact.
//      Only a power cut during steps 6-9 can still brick the node.
//   6. page 0 of the app region is erased and held back: from here on the
//      bootloader sees no valid application, so any failure leaves the node
//      waiting in its bootloader rather than boot-looping on a half-written
//      image. With the stock Adafruit bootloader that means USB DFU (serial /
//      UF2 drive): someone has to walk up to the node with a cable. BLE DFU is
//      only there if the bootloader was built with it.
//   7. decompress for real, page by page, into the app region
//   8. read the written flash back and compare its CRC32 with the dry run's.
//      On a mismatch the whole of 6-8 is redone, a few times: the staging
//      area is intact, so there is nothing to lose by trying again
//   9. write the held-back page 0 (the app becomes valid), check it, clear the
//      record, reset into the new firmware
//
// Interrupted between the page 0 write and the record erase, the node boots
// the new firmware with the record still armed. Step 2 of that firmware's
// applier disarms it; one built before step 2 existed re-applies the same
// image instead, which is harmless: the copy is idempotent.

#if defined(NRF52_PLATFORM) && defined(MESH_LORA_OTA)

#include "NRF52OTAApply.h"

#include "NRF52OTAInflate.h"
#include "NRF52OTALayout.h"
#include "NRF52OTAMD5.h"

#include <Arduino.h>
#include <nrf.h>
#include <nrf_sdm.h>
#include <stdlib.h>
#include <string.h>

// SoftDevice-aware flash helper from the core, used only before the point of no
// return; past it the applier drives the NVMC itself.
extern "C" bool flash_nrf5x_erase(uint32_t addr);

#define OTA_RAMFUNC __attribute__((section(".data.ramfunc"), noinline))

#define DRY_RUN_WINDOW  32768u   // max DEFLATE back-reference distance

// How many times the erase/rewrite is attempted before giving up. Anything
// short of a dead flash page is expected to pass on the first.
#define APPLY_MAX_ATTEMPTS  3

static char _last_result[64] = "";

// ---------------------------------------------------------------------------
// Dry run: flash-resident, writes nothing. A plain 32KB ring is enough because
// no back-reference can reach further than that.
// ---------------------------------------------------------------------------

struct DryRunSink {
  uint8_t *window;
  uint32_t pos;
  uint32_t limit;
  uint32_t crc;         // CRC32 of the output, up to the last full window
  NRF52OtaImageTap tap; // optional observer of the output, fed along with the CRC
  void *tap_ctx;
};

static int dryRunPut(void *ctx, uint8_t b) {
  DryRunSink *s = (DryRunSink *) ctx;
  if (s->pos >= s->limit) return -1;
  s->window[s->pos & (DRY_RUN_WINDOW - 1)] = b;
  s->pos++;
  // Hash the ring each time it fills, just before it starts being overwritten,
  // rather than paying a call into the CRC for every single byte.
  if ((s->pos & (DRY_RUN_WINDOW - 1)) == 0) {
    s->crc = ota_crc32_update(s->crc, s->window, DRY_RUN_WINDOW);
    if (s->tap) s->tap(s->tap_ctx, s->window, DRY_RUN_WINDOW);
  }
  return 0;
}

static uint8_t dryRunPeek(void *ctx, uint32_t pos) {
  DryRunSink *s = (DryRunSink *) ctx;
  return s->window[pos & (DRY_RUN_WINDOW - 1)];
}

// ---------------------------------------------------------------------------
// Real apply: everything below runs from RAM.
// ---------------------------------------------------------------------------

struct ApplySink {
  uint8_t *page;        // current output page
  uint8_t *first;       // page 0, held back until the very end
  uint32_t page_base;   // app-relative offset of page[0]
  uint32_t pos;         // total bytes emitted
  uint32_t app_start;
  uint32_t limit;
  int failed;
};

OTA_RAMFUNC
static void nvmcWait() {
  while (NRF_NVMC->READY == NVMC_READY_READY_Busy) {
    // The CPU stalls on flash access here anyway; this loop runs from RAM.
  }
}

OTA_RAMFUNC
static void nvmcErasePage(uint32_t addr) {
  NRF_NVMC->CONFIG = NVMC_CONFIG_WEN_Een;
  nvmcWait();
  NRF_NVMC->ERASEPAGE = addr;
  nvmcWait();
  NRF_NVMC->CONFIG = NVMC_CONFIG_WEN_Ren;
  nvmcWait();
}

// src must be word-aligned and hold exactly NRF52_OTA_PAGE_SIZE bytes.
OTA_RAMFUNC
static void nvmcWritePage(uint32_t addr, const uint8_t *src) {
  const uint32_t *words = (const uint32_t *) src;
  volatile uint32_t *dst = (volatile uint32_t *) addr;

  NRF_NVMC->CONFIG = NVMC_CONFIG_WEN_Wen;
  nvmcWait();
  for (uint32_t i = 0; i < NRF52_OTA_PAGE_SIZE / 4; i++) {
    dst[i] = words[i];
    nvmcWait();
  }
  NRF_NVMC->CONFIG = NVMC_CONFIG_WEN_Ren;
  nvmcWait();
}

// Commit the current page. Page 0 is copied aside instead: writing it last is
// what keeps a failed apply recoverable through the bootloader.
OTA_RAMFUNC
static void applyFlushPage(ApplySink *s) {
  if (s->page_base == 0) {
    // Byte loop through a volatile pointer: a memcpy() call would resolve to
    // libc in flash, which no longer exists at this point.
    volatile uint8_t *dst = s->first;
    const uint8_t *src = s->page;
    for (uint32_t i = 0; i < NRF52_OTA_PAGE_SIZE; i++) dst[i] = src[i];
  } else {
    uint32_t addr = s->app_start + s->page_base;
    nvmcErasePage(addr);
    nvmcWritePage(addr, s->page);
  }
  s->page_base += NRF52_OTA_PAGE_SIZE;
}

OTA_RAMFUNC
static int applyPut(void *ctx, uint8_t b) {
  ApplySink *s = (ApplySink *) ctx;
  if (s->pos >= s->limit) {
    s->failed = 1;
    return -1;
  }
  s->page[s->pos - s->page_base] = b;
  s->pos++;
  if (s->pos - s->page_base == NRF52_OTA_PAGE_SIZE) applyFlushPage(s);
  return 0;
}

// A back-reference can point into the page still being filled, into the
// held-back first page, or into flash that has already been committed.
OTA_RAMFUNC
static uint8_t applyPeek(void *ctx, uint32_t pos) {
  ApplySink *s = (ApplySink *) ctx;
  if (pos >= s->page_base) return s->page[pos - s->page_base];
  if (pos < NRF52_OTA_PAGE_SIZE) return s->first[pos];
  return *(volatile uint8_t *)(s->app_start + pos);
}

// CRC32 of what the apply produced, read back from where it now lives: page 0
// from its RAM copy (it is not in flash yet), the rest from the app region.
OTA_RAMFUNC
static uint32_t applyReadbackCrc(const ApplySink *s, uint32_t len) {
  uint32_t head = len < NRF52_OTA_PAGE_SIZE ? len : NRF52_OTA_PAGE_SIZE;
  uint32_t crc = ota_crc32_update(0, s->first, head);
  if (len > head) {
    crc = ota_crc32_update(crc, (const uint8_t *)(s->app_start + head), len - head);
  }
  return crc;
}

// Word-by-word compare of a flash page against its source. Volatile reads so
// this stays a loop and never becomes a memcmp() call into erased flash.
OTA_RAMFUNC
static int applyPageMatches(uint32_t addr, const uint8_t *src) {
  const uint32_t *words = (const uint32_t *) src;
  volatile uint32_t *flash = (volatile uint32_t *) addr;
  for (uint32_t i = 0; i < NRF52_OTA_PAGE_SIZE / 4; i++) {
    if (flash[i] != words[i]) return 0;
  }
  return 1;
}

// Point of no return: erases and rewrites the app region, then resets. Never
// returns, whatever happens - there is no flash left to return to.
// expect_crc is the CRC32 of the decompressed image, as computed (and checked
// against the gzip footer) by the dry run.
OTA_RAMFUNC
__attribute__((noreturn))
static void applyRun(const uint8_t *gz, uint32_t gz_len,
                     ota_inflate_state *st, ota_inflate_sink *sink,
                     ApplySink *s, uint32_t record_addr, uint32_t expect_crc) {
  int done = 0;

  for (uint32_t attempt = 0; attempt < APPLY_MAX_ATTEMPTS && !done; attempt++) {
    s->page_base = 0;
    s->pos = 0;
    s->failed = 0;

    // Invalidate the app before touching anything else, so an interrupted
    // apply leaves the node in its bootloader instead of jumping into rubble.
    // On a retry this also takes back a page 0 that failed its own check.
    nvmcErasePage(s->app_start);

    uint32_t out_len = 0;
    uint32_t isize = 0;
    int rc = ota_inflate_gzip(gz, gz_len, sink, st, &out_len, &isize);
    if (rc != OTA_INFLATE_OK || s->failed || out_len != isize) {
      // The dry run proved this stream decodes. Back-references are resolved
      // from the flash just written, though, so a bad write can derail the
      // decoder: start over.
      continue;
    }

    // Flush the tail page, padded like erased flash.
    uint32_t tail = s->pos - s->page_base;
    if (tail > 0) {
      volatile uint8_t *pad = s->page;
      for (uint32_t i = tail; i < NRF52_OTA_PAGE_SIZE; i++) pad[i] = 0xFF;
      applyFlushPage(s);
    }

    // Everything but page 0 is in flash now. Prove it before making it
    // bootable: a word the NVMC did not take would otherwise go unnoticed
    // until the new firmware crashed on it, with the record already cleared.
    if (applyReadbackCrc(s, out_len) != expect_crc) continue;

    // The app becomes valid on this write.
    nvmcWritePage(s->app_start, s->first);
    if (applyPageMatches(s->app_start, s->first)) done = 1;
  }

  if (!done) {
    // Out of attempts: this is a flash fault. Make sure no half-good page 0 is
    // left behind - waiting in the bootloader is the only honest outcome.
    nvmcErasePage(s->app_start);
  }

  // Disarm either way. After a success the update is done; after a failure the
  // applier is gone with the app, and whatever gets flashed over USB next must
  // not find a stale record and overwrite itself with this image.
  nvmcErasePage(record_addr);

  NVIC_SystemReset();
  while (1) { }
}

// ---------------------------------------------------------------------------

static bool readRecord(NRF52OTARecord *rec) {
  const NRF52OTARecord *flash_rec = (const NRF52OTARecord *) nrf52OtaRecordPage();
  *rec = *flash_rec;

  if (rec->magic != NRF52_OTA_RECORD_MAGIC) return false;
  if (rec->check != nrf52OtaRecordCheck(rec)) return false;
  if (rec->stream_len == 0 || rec->stream_len > nrf52OtaStageSize()) return false;
  if (rec->image_size == 0 || rec->image_size > nrf52OtaAppSize()) return false;
  return true;
}

static bool verifyStreamMD5(const NRF52OTARecord *rec) {
  if ((rec->flags & NRF52_OTA_FLAG_HAS_MD5) == 0) {
    // No MD5 was supplied for this transfer. The gzip stream still has to
    // decode and match its own footer, which the dry run checks.
    return true;
  }

  ota_md5_ctx md5;
  ota_md5_init(&md5);

  const uint8_t *p = (const uint8_t *) nrf52OtaStageStart();
  uint32_t left = rec->stream_len;
  while (left > 0) {
    uint32_t n = left > 4096 ? 4096 : left;
    ota_md5_update(&md5, p, n);
    p += n;
    left -= n;
  }

  uint8_t digest[16];
  ota_md5_final(&md5, digest);
  return memcmp(digest, rec->md5, 16) == 0;
}

// CRC32 field of the gzip trailer (the 4 bytes before ISIZE). The caller
// guarantees len >= 18, the smallest possible gzip stream.
static uint32_t gzipFooterCrc(const uint8_t *gz, uint32_t len) {
  const uint8_t *p = gz + len - 8;
  return (uint32_t) p[0] | ((uint32_t) p[1] << 8)
       | ((uint32_t) p[2] << 16) | ((uint32_t) p[3] << 24);
}

// True when the app region already holds exactly the staged image, i.e. the
// update this record asks for has been done. Decided on the gzip footer alone
// (size + CRC32 of the decompressed image), so it costs one pass over the app
// region and no decompression.
static bool appMatchesStagedImage(const NRF52OTARecord *rec) {
  const uint8_t *gz = (const uint8_t *) nrf52OtaStageStart();
  uint32_t isize = 0;
  if (rec->stream_len < 18) return false;
  if (ota_inflate_gzip_isize(gz, rec->stream_len, &isize) != OTA_INFLATE_OK) return false;
  if (isize != rec->image_size) return false;   // also bounds isize to the app region
  return ota_crc32_update(0, (const uint8_t *) nrf52OtaAppStart(), isize)
         == gzipFooterCrc(gz, rec->stream_len);
}

// Shared by the boot path and the 'ota dryrun' command. On success *crc_out
// (optional) receives the CRC32 of the decompressed image.
static bool runDryRun(const NRF52OTARecord *rec, char reply[], size_t reply_len,
                      uint32_t *crc_out, NRF52OtaImageTap tap = nullptr, void *tap_ctx = nullptr) {
  uint8_t *window = (uint8_t *) malloc(DRY_RUN_WINDOW);
  ota_inflate_state *st = (ota_inflate_state *) malloc(sizeof(ota_inflate_state));
  if (window == NULL || st == NULL) {
    free(window);
    free(st);
    snprintf(reply, reply_len, "no RAM for dry run");
    return false;
  }

  DryRunSink dry = { window, 0, nrf52OtaAppSize(), 0, tap, tap_ctx };
  ota_inflate_sink sink = { &dry, dryRunPut, dryRunPeek };

  uint32_t out_len = 0, isize = 0;
  int rc = ota_inflate_gzip((const uint8_t *) nrf52OtaStageStart(), rec->stream_len,
                            &sink, st, &out_len, &isize);
  // Whatever is left in the ring since it was last hashed.
  uint32_t crc = ota_crc32_update(dry.crc, window, dry.pos & (DRY_RUN_WINDOW - 1));
  if (tap) tap(tap_ctx, window, dry.pos & (DRY_RUN_WINDOW - 1));
  free(window);
  free(st);

  if (rc != OTA_INFLATE_OK) {
    snprintf(reply, reply_len, "inflate failed (%d)", rc);
    return false;
  }
  if (out_len != isize) {
    snprintf(reply, reply_len, "size mismatch %lu/%lu",
             (unsigned long) out_len, (unsigned long) isize);
    return false;
  }
  if (out_len != rec->image_size) {
    snprintf(reply, reply_len, "record size mismatch %lu/%lu",
             (unsigned long) out_len, (unsigned long) rec->image_size);
    return false;
  }
  if (out_len > nrf52OtaAppSize()) {
    snprintf(reply, reply_len, "image too big (%lu)", (unsigned long) out_len);
    return false;
  }
  // A matching length is not proof of content: a damaged literal decodes to
  // the right number of wrong bytes. The gzip footer carries the CRC32 of
  // what the client compressed, so hold the output to it. (When the transfer
  // carried no MD5, this is the only end-to-end check there is.)
  if (crc != gzipFooterCrc((const uint8_t *) nrf52OtaStageStart(), rec->stream_len)) {
    snprintf(reply, reply_len, "CRC mismatch");
    return false;
  }
  if (crc_out) *crc_out = crc;
  snprintf(reply, reply_len, "ok, %lu bytes", (unsigned long) out_len);
  return true;
}

bool nrf52OtaDryRun(char reply[], size_t reply_len, NRF52OtaImageTap tap, void *tap_ctx) {
  NRF52OTARecord rec;
  if (!readRecord(&rec)) {
    snprintf(reply, reply_len, "no staged image");
    return false;
  }
  if (!verifyStreamMD5(&rec)) {
    snprintf(reply, reply_len, "MD5 mismatch");
    return false;
  }
  return runDryRun(&rec, reply, reply_len, NULL, tap, tap_ctx);
}

const char *nrf52OtaLastApplyResult() {
  return _last_result;
}

// Clear the record page so a rejected image is not retried on every boot.
static void disarmRecord() {
  // Safe to use the SoftDevice-aware path here: nothing has been erased yet.
  flash_nrf5x_erase(nrf52OtaRecordPage());
}

void nrf52OtaApplyPending(NRF52OtaPowerGate power_gate, void *gate_ctx) {
  NRF52OTARecord rec;
  if (!readRecord(&rec)) return;   // nothing armed: the common case, stay silent

  // An apply that lost power after writing page 0 but before clearing the
  // record boots straight into the new firmware with the record still armed.
  // Applying again would be harmless but pointless - and it would reopen, for
  // nothing, the one window in which a power cut costs a trip to the node.
  if (appMatchesStagedImage(&rec)) {
    Serial.println("[OTA] staged image is already the running firmware, disarming");
    disarmRecord();
    return;
  }

  char cause[48];
  cause[0] = 0;

  // Asked before the (slow) verification: a board that is about to brown out
  // should not spend its last seconds hashing either. The record is left
  // alone, so the update simply waits for a boot with a healthier battery.
  if (power_gate != NULL && !power_gate(gate_ctx, cause, sizeof(cause))) {
    snprintf(_last_result, sizeof(_last_result), "deferred: %s", cause);
    Serial.printf("[OTA] staged image %s, still armed\n", _last_result);
    return;
  }

  Serial.println("[OTA] staged image found, verifying...");

  uint32_t image_crc = 0;
  if (!verifyStreamMD5(&rec)) {
    strcpy(cause, "MD5 mismatch");
  } else if (!runDryRun(&rec, cause, sizeof(cause), &image_crc)) {
    // cause already filled
  } else {
    Serial.printf("[OTA] verified (%lu -> %lu bytes), applying - do not power off\n",
                  (unsigned long) rec.stream_len, (unsigned long) rec.image_size);
    Serial.flush();

    uint8_t *page = (uint8_t *) malloc(NRF52_OTA_PAGE_SIZE);
    uint8_t *first = (uint8_t *) malloc(NRF52_OTA_PAGE_SIZE);
    ota_inflate_state *st = (ota_inflate_state *) malloc(sizeof(ota_inflate_state));
    if (page == NULL || first == NULL || st == NULL) {
      free(page);
      free(first);
      free(st);
      strcpy(cause, "no RAM for apply");
    } else {
      ApplySink s;
      s.page = page;
      s.first = first;
      s.page_base = 0;
      s.pos = 0;
      s.app_start = nrf52OtaAppStart();
      s.limit = nrf52OtaAppSize();
      s.failed = 0;

      ota_inflate_sink sink = { &s, applyPut, applyPeek };

      // From here on nothing may touch flash but us: no SoftDevice, no
      // interrupt handler (every vector points into the region being erased).
      sd_softdevice_disable();
      __disable_irq();

      applyRun((const uint8_t *) nrf52OtaStageStart(), rec.stream_len,
               st, &sink, &s, nrf52OtaRecordPage(), image_crc);
      // not reached
    }
  }

  snprintf(_last_result, sizeof(_last_result), "rejected: %s", cause);
  Serial.printf("[OTA] staged image %s\n", _last_result);
  disarmRecord();
}

#endif
