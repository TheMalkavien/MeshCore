#if defined(ESP_PLATFORM) && defined(MESH_LORA_OTA)

#include "ESP32OTARollback.h"
#include <Arduino.h>
#include <target.h>
#include <esp_ota_ops.h>
#include <esp_timer.h>
#include <freertos/FreeRTOS.h>
#include <freertos/semphr.h>

// Without rollback support in the SDK there is no PENDING_VERIFY state at all:
// everything below collapses to "never pending".
#if defined(CONFIG_APP_ROLLBACK_ENABLE) && (ESP32_OTA_CONFIRM_TIMEOUT_MIN > 0)
  #define OTA_ROLLBACK_ARMED 1
#else
  #define OTA_ROLLBACK_ARMED 0
#endif

enum RollbackState : uint8_t {
  RB_NONE,                // image was not pending at boot: USB flash, already validated, no rollback support
  RB_PENDING,
  RB_CONFIRMED_PACKET,    // the radio received a packet
  RB_CONFIRMED_OPERATOR,  // 'ota confirm' or a power-off
  RB_CONFIRMED_NO_FALLBACK // deadline reached but there is no other image to boot
};

static volatile RollbackState s_state = RB_NONE;

#if OTA_ROLLBACK_ARMED

// How often the proof and the deadline are looked at.
#define CHECK_PERIOD_US  (5 * 1000000ULL)

static RollbackState s_reported = RB_NONE;   // last state printed by loop()
static int64_t s_deadline_us;
static esp_timer_handle_t s_timer;
// Serialises the timer task and the main loop: both can validate, and a
// validation must never race with a rollback on the same otadata entry.
static SemaphoreHandle_t s_lock;

// The proof of life. A CRC-clean packet out of the radio shows that the SPI
// wiring, the reference clock, the RF switch and the receive path of this
// image all work, without asking anything of the OTA tool: an old tool sends
// 'reboot' and never talks to the node again. Admin logins and commands that
// come over the mesh are packets too, so they validate as well.
static bool radioHeardPacket() {
  return radio_driver.getPacketsRecv() != 0;
}

// s_lock held.
static void confirmLocked(RollbackState how) {
  esp_ota_mark_app_valid_cancel_rollback();
  s_state = how;
}

// s_lock held. Does not return when the rollback happens.
static void rollbackLocked(const char *why) {
  Serial.printf("OTA: %s, rolling back to the previous image\n", why);
  delay(20);   // let the line out; flush() could block on a detached USB CDC
  esp_ota_mark_app_invalid_rollback_and_reboot();
}

static void onCheckTimer(void *) {
  // Busy means the main loop is resolving the state right now: look again at
  // the next period rather than stall the esp_timer task.
  if (xSemaphoreTake(s_lock, 0) != pdTRUE) return;
  if (s_state == RB_PENDING) {
    // Proof first: a packet that arrived just before the deadline still wins.
    if (radioHeardPacket()) {
      confirmLocked(RB_CONFIRMED_PACKET);
    } else if (esp_timer_get_time() >= s_deadline_us) {
      rollbackLocked("no packet received since the update");
      // Still here: no other bootable image. Keeping this one beats trying
      // again (and failing again) for ever.
      confirmLocked(RB_CONFIRMED_NO_FALLBACK);
    }
  }
  bool done = (s_state != RB_PENDING);
  xSemaphoreGive(s_lock);
  if (done) esp_timer_stop(s_timer);
}

// Strong definition of the Arduino core's weak hook (cores/esp32/esp32-hal-misc.c):
// initArduino() validates a PENDING_VERIFY image on the spot unless this returns
// true. It runs before setup(), which is also what makes the countdown cover a
// setup() that never returns.
extern "C" bool verifyRollbackLater() {
  const esp_partition_t *running = esp_ota_get_running_partition();
  esp_ota_img_states_t img_state;
  if (esp_ota_get_state_partition(running, &img_state) != ESP_OK || img_state != ESP_OTA_IMG_PENDING_VERIFY) {
    return true;   // nothing to validate; the core would not do anything either
  }

  // Could not arm the checks: let the core validate as it always did. A new
  // image that is never checked is better than one that can never be confirmed.
  s_lock = xSemaphoreCreateMutex();
  if (s_lock == NULL) return false;
  esp_timer_create_args_t args = {};
  args.callback = onCheckTimer;
  args.dispatch_method = ESP_TIMER_TASK;
  args.name = "ota_rb";
  args.skip_unhandled_events = true;   // one catch-up call after light sleep, not one per missed period
  if (esp_timer_create(&args, &s_timer) != ESP_OK) return false;

  // esp_timer time keeps counting across light sleep (it is corrected from the
  // RTC on wake), so the deadline holds on a repeater in powersaving mode. The
  // callback itself only runs once the SoC is awake, which the repeater is at
  // least every 30 s.
  s_deadline_us = esp_timer_get_time() + (int64_t)ESP32_OTA_CONFIRM_TIMEOUT_MIN * 60 * 1000000LL;
  s_state = RB_PENDING;
  if (esp_timer_start_periodic(s_timer, CHECK_PERIOD_US) != ESP_OK) {
    s_state = RB_NONE;
    return false;
  }
  return true;
}

bool ESP32OTARollback::isPending() {
  return s_state == RB_PENDING;
}

void ESP32OTARollback::loop() {
  RollbackState now = s_state;
  if (now == s_reported) return;
  s_reported = now;
  switch (now) {
    case RB_PENDING:
      Serial.printf("OTA: new image unconfirmed, rollback in %d min unless a packet is received\n", ESP32_OTA_CONFIRM_TIMEOUT_MIN);
      break;
    case RB_CONFIRMED_PACKET:
      Serial.println("OTA: new image confirmed (packet received)");
      break;
    case RB_CONFIRMED_OPERATOR:
      Serial.println("OTA: new image confirmed (operator)");
      break;
    case RB_CONFIRMED_NO_FALLBACK:
      Serial.println("OTA: new image kept, no previous image to roll back to");
      break;
    default:
      break;
  }
}

void ESP32OTARollback::radioInitFailed() {
  if (s_state != RB_PENDING) return;
  xSemaphoreTake(s_lock, portMAX_DELAY);
  if (s_state == RB_PENDING) {
    rollbackLocked("radio init failed");
    // No other image: stay pending and let the caller halt as usual.
  }
  xSemaphoreGive(s_lock);
}

void ESP32OTARollback::beforeReset() {
  if (s_state != RB_PENDING) return;
  xSemaphoreTake(s_lock, portMAX_DELAY);
  // No proof yet: leave the image pending on purpose. The reset then makes the
  // bootloader go back to the previous image, which is the documented meaning
  // of rebooting an unconfirmed image.
  if (s_state == RB_PENDING && radioHeardPacket()) confirmLocked(RB_CONFIRMED_PACKET);
  xSemaphoreGive(s_lock);
}

bool ESP32OTARollback::beforeDeepSleep(uint32_t secs) {
  if (s_state != RB_PENDING) return true;
  bool allowed = true;
  xSemaphoreTake(s_lock, portMAX_DELAY);
  if (s_state == RB_PENDING) {
    if (radioHeardPacket()) {
      confirmLocked(RB_CONFIRMED_PACKET);
    } else if (secs == 0) {
      // Power-off: only ever asked by an operator (console, button, or a mesh
      // command, which would have confirmed already), and board subclasses have
      // cut power rails before getting here, so refusing is not an option.
      // Someone is at the node: keep the image rather than downgrade a healthy
      // firmware behind their back at the next power-on.
      confirmLocked(RB_CONFIRMED_OPERATOR);
    } else {
      allowed = false;   // timed deep sleep: stay awake until the image is resolved
    }
  }
  xSemaphoreGive(s_lock);
  return allowed;
}

bool ESP32OTARollback::confirm() {
  if (s_state != RB_PENDING) return false;
  bool was_pending = false;
  xSemaphoreTake(s_lock, portMAX_DELAY);
  if (s_state == RB_PENDING) {
    confirmLocked(RB_CONFIRMED_OPERATOR);
    was_pending = true;
  }
  xSemaphoreGive(s_lock);
  return was_pending;
}

#else   // not armed: validated at boot by the core, as on builds without mesh OTA

bool ESP32OTARollback::isPending() { return false; }
void ESP32OTARollback::loop() { }
void ESP32OTARollback::radioInitFailed() { }
void ESP32OTARollback::beforeReset() { }
bool ESP32OTARollback::beforeDeepSleep(uint32_t) { return true; }
bool ESP32OTARollback::confirm() { return false; }

#endif

void ESP32OTARollback::appendStatus(char reply[], size_t max_len) {
  size_t used = strlen(reply);
  if (used >= max_len) return;
  char *out = reply + used;
  size_t room = max_len - used;
  switch (s_state) {
#if OTA_ROLLBACK_ARMED
    case RB_PENDING: {
      int64_t left_us = s_deadline_us - esp_timer_get_time();
      if (left_us < 0) left_us = 0;
      snprintf(out, room, ", new image unconfirmed (rollback in %dm)", (int)((left_us + 59999999LL) / 60000000LL));
      break;
    }
#endif
    case RB_CONFIRMED_PACKET:
    case RB_CONFIRMED_OPERATOR:
    case RB_CONFIRMED_NO_FALLBACK:
      snprintf(out, room, ", new image confirmed");
      break;
    default:
#ifdef CONFIG_APP_ROLLBACK_ENABLE
      // Running the previous image again: the slot the update went to is marked
      // invalid/aborted in otadata until the next update overwrites it.
      if (esp_ota_get_last_invalid_partition() != NULL) {
        snprintf(out, room, ", last update rolled back");
      }
#endif
      break;
  }
}

#endif
