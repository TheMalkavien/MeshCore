#pragma once

// Boot-time applier for the nRF52 mesh OTA image (design A: no bootloader
// change, linker change only). See NRF52OTAApply.cpp for the full sequence.

#if defined(NRF52_PLATFORM) && defined(MESH_LORA_OTA)

#include <stddef.h>
#include <stdint.h>

// Call this as the very first thing at boot, before the SoftDevice is enabled
// and before any peripheral is brought up. If a verified image is parked in
// the staging area it is decompressed over the app region and the chip resets
// into it - this call does not return in that case.
//
// It returns normally (and the node keeps running its current firmware) when
// there is nothing to apply, when the staged image failed verification (the
// record is then cleared), when the app region already holds the staged image
// (record cleared too), or when the power gate said no (record left armed).
//
// The power gate is how the board vetoes an apply it could not finish: it is
// only called when an image is actually waiting, returns true to go ahead, or
// false with a short reason in 'cause' to postpone. Without a gate the image
// is always applied.
typedef bool (*NRF52OtaPowerGate)(void *ctx, char cause[], size_t cause_len);
void nrf52OtaApplyPending(NRF52OtaPowerGate power_gate = nullptr, void *gate_ctx = nullptr);

// Human-readable outcome of the last applyPending() attempt, for 'ota status':
// "rejected: <why>" or "deferred: <why>". "" when nothing was staged (or when
// the staged image turned out to be the running firmware already).
const char *nrf52OtaLastApplyResult();

// Decompress the staged image without writing anything, to prove it decodes
// and yields exactly the size its gzip footer claims. Run automatically before
// every apply; also reachable from the CLI as 'ota dryrun' so an image can be
// validated on the bench before the reboot that commits it.
// Returns true on success; on failure 'reply' holds a short cause.
//
// 'tap', when given, is shown the decompressed image, in order and in pieces:
// the dry run is the one moment the node holds the image uncompressed without
// anything being at stake, so that is where the controller reads the board
// marker out of it. It only observes; the verdict is the caller's business.
typedef void (*NRF52OtaImageTap)(void *ctx, const uint8_t *data, size_t len);
bool nrf52OtaDryRun(char reply[], size_t reply_len,
                    NRF52OtaImageTap tap = nullptr, void *tap_ctx = nullptr);

#endif
