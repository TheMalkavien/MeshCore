#pragma once

// Deferred validation of a freshly OTA'd image on ESP32 (mesh OTA builds only,
// -D MESH_LORA_OTA). Without that flag nothing here is compiled and the Arduino
// core keeps validating a new image as soon as it boots.
//
// Why: the Arduino core marks a PENDING_VERIFY image valid in initArduino(),
// before setup() runs. An image that boots but cannot hear the mesh (built for
// another board, wrong TCXO / RF switch setup) or that dies in setup() is then
// kept for good, and a remote node is lost. Here the image stays PENDING_VERIFY
// until the radio has received one packet; the bootloader goes back to the
// previous image by itself on any reset that happens before that, and this
// module asks for the rollback when the proof never comes.
#if defined(ESP_PLATFORM) && defined(MESH_LORA_OTA)

#include <stdint.h>
#include <stddef.h>

// Minutes a new image may run without receiving a packet before it is rolled
// back. 0 restores the stock behavior (validated at boot, nothing armed).
#ifndef ESP32_OTA_CONFIRM_TIMEOUT_MIN
  #define ESP32_OTA_CONFIRM_TIMEOUT_MIN  60
#endif

class ESP32OTARollback {
public:
  // True while the running image still waits for its proof of life.
  static bool isPending();

  // Main-loop hook: only prints state changes on the console. The decisions are
  // taken on the esp_timer task so that a setup() or loop() that hangs cannot
  // keep a bad image alive.
  static void loop();

  // The radio did not initialise. A pending image is rolled back right away
  // (does not return); otherwise, or when there is no image to go back to, this
  // returns and the caller carries on with what it always did.
  static void radioInitFailed();

  // Call before a deliberate software reset. Any reset while the image is
  // pending makes the bootloader roll it back, so a proof that has arrived but
  // was not acted upon yet (the checks run every few seconds) is committed here:
  // 'reboot' sent over the mesh is itself the first packet received.
  static void beforeReset();

  // Call before deep sleep. False: do not sleep, the image is still pending.
  // Waking from deep sleep is a reset: it would either roll the image back or
  // restart the countdown for ever, depending on the bootloader path taken.
  // secs == 0 is a power-off asked by an operator, which is taken as a
  // confirmation rather than refused (see the .cpp).
  static bool beforeDeepSleep(uint32_t secs);

  // Operator confirmation ('ota confirm'). False: nothing was pending.
  static bool confirm();

  // Appends the validation state to an 'OTA idle' status reply. Appends nothing
  // on an image that was never pending and has no rolled-back neighbour.
  static void appendStatus(char reply[], size_t max_len);
};

#endif
