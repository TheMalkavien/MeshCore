#include "WaveshareBoard.h"

#include <Arduino.h>
#include <SPI.h>
#include <Wire.h>

#if defined(ARDUINO_ARCH_RP2040)
  #include <hardware/clocks.h>
  #include <hardware/sync.h>
#if !defined(NO_USB) && !defined(USE_TINYUSB)
  #include <USB.h>
#endif
#endif

#if defined(ARDUINO_ARCH_RP2040)
#if !defined(NO_USB) && !defined(USE_TINYUSB)
#define WAVESHARE_USB_CONTROL 1

static bool g_usb_attached = true;   // false once we soft-detached from the bus
static bool g_usb_keep_on = false;   // explicit 'usb on': RAM only, held until 'usb off' or reboot

static void usb_attach() {
  if (!g_usb_attached) {
    // Keep the USB stack alive and only re-attach to the host.
    USB.connect();
    delay(20);
    g_usb_attached = true;
  }
}

static void usb_detach() {
  if (g_usb_attached) {
    Serial.flush();
    USB.disconnect();
    g_usb_attached = false;
  }
}

// A host has configured the device and the bus is not suspended. The RP2040 has no VBUS
// sensing here, so an unplugged cable shows up as a suspended bus, not as a disconnect:
// tud_mounted() alone would stay true forever after the first enumeration.
static bool usb_host_active() {
  return g_usb_attached && tud_ready();
}

extern "C" bool meshcore_board_usb_supported(void) {
  return true;
}

extern "C" bool meshcore_board_usb_on_demand(void) {
  g_usb_keep_on = true;   // sleep() leaves USB and the active profile alone from now on
#ifdef MLK_RP2040_LOWPOWER
  // USB needs the active profile (clock + voltage) to enumerate reliably.
  rp2040_restore_active_profile();
#endif
  usb_attach();
  return true;
}

extern "C" bool meshcore_board_usb_off_demand(void) {
  g_usb_keep_on = false;
  usb_detach();   // explicit request: detach even if a host is using the port
#ifdef MLK_RP2040_LOWPOWER
  // Once USB is down, keep the runtime in the lowest clock/voltage profile.
  rp2040_enter_sleep_profile();
#endif
  return true;
}

extern "C" bool meshcore_board_usb_is_connected(void) {
  return g_usb_attached;
}
#else
extern "C" bool meshcore_board_usb_supported(void) { return false; }
extern "C" bool meshcore_board_usb_on_demand(void) { return false; }
extern "C" bool meshcore_board_usb_off_demand(void) { return false; }
extern "C" bool meshcore_board_usb_is_connected(void) { return false; }
#endif
#endif

void WaveshareBoard::sleep(uint32_t secs) {
  if (isOTASessionActive()) {
    return;   // a firmware update in flight needs the full clock and USB
  }
  // NOTE: 'secs' is ignored and there is NO real sleep / wake-timer here. The RP2040 has no
  // usable deep-sleep in this design, so "sleeping" means: detach USB and drop to the low
  // clock/voltage profile, staying there until an incoming 'usb on' command. The radio
  // keeps receiving; there is no timed wake-up.
  //
  // The repeater calls this again every few seconds while it stays idle, so it has to be
  // idempotent, and it must not undo what the operator asked for:
  //  - after 'usb on', USB and the active profile are held until 'usb off' or a reboot;
  //  - while a host is actually talking to the port, nothing is cut. It is re-evaluated at
  //    the next call, so the profile is entered once the cable is pulled (or the host
  //    suspends the bus). Plugging the cable back in does not wake it: 'usb on' does.
  (void)secs;
#if defined(ARDUINO_ARCH_RP2040) && defined(MLK_RP2040_LOWPOWER)
#ifdef WAVESHARE_USB_CONTROL
  if (g_usb_keep_on || usb_host_active()) {
    return;
  }
  usb_detach();
#endif
  rp2040_enter_sleep_profile();   // no-op when already in it
#endif
}

void WaveshareBoard::begin() {
  // for future use, sub-classes SHOULD call this from their begin()
  startup_reason = BD_STARTUP_NORMAL;

#if defined(ARDUINO_ARCH_RP2040)
  rp2040_restore_active_profile();
#endif

#ifdef MLK_ESP32_FLASHER_PIN
  pinMode(MLK_ESP32_FLASHER_PIN, OUTPUT);
  digitalWrite(MLK_ESP32_FLASHER_PIN, LOW); // ensure ESP32Flasher is not woken up by default
#endif

#ifdef P_LORA_TX_LED
  pinMode(P_LORA_TX_LED, OUTPUT);
#endif

#ifdef PIN_VBAT_READ
  pinMode(PIN_VBAT_READ, INPUT);
#endif

#if defined(PIN_BOARD_SDA) && defined(PIN_BOARD_SCL)
  Wire.setSDA(PIN_BOARD_SDA);
  Wire.setSCL(PIN_BOARD_SCL);
#endif

  Wire.begin();

  delay(10); // give sx1262 some time to power up
}

bool WaveshareBoard::startOTAUpdate(const char *id, char reply[]) {
#if defined(ARDUINO_ARCH_RP2040)
  rp2040_enter_ota_profile();
#endif
  return ota.startSession(id, reply);
}

bool WaveshareBoard::handleOTACommand(const char *command, char reply[]) {
#if defined(ARDUINO_ARCH_RP2040)
  // Only switch to the OTA clock profile when not already in it. During an active
  // session isSleepInhibited() stays true, so the profile persists and we avoid
  // re-running set_sys_clock_khz (thrashing the PLL feeding the radio SPI) on
  // every command.
  if (!ota.isSleepInhibited()) {
    rp2040_enter_ota_profile();
  }
#endif
  bool ok = ota.handleCommand(command, reply);
#if defined(ARDUINO_ARCH_RP2040)
  if (!ota.isSleepInhibited()) {
    rp2040_restore_active_profile();
  }
#endif
  return ok;
}

bool WaveshareBoard::handleOTABinaryCommand(uint8_t opcode, const uint8_t *payload, size_t payload_len, char reply[]) {
#if defined(ARDUINO_ARCH_RP2040)
  // See handleOTACommand: skip the profile switch while a session is already active
  // so per-chunk writes don't thrash the system PLL feeding the radio SPI.
  if (!ota.isSleepInhibited()) {
    rp2040_enter_ota_profile();
  }
#endif
  bool ok = ota.handleBinaryCommand(opcode, payload, payload_len, reply);
#if defined(ARDUINO_ARCH_RP2040)
  if (!ota.isSleepInhibited()) {
    rp2040_restore_active_profile();
  }
#endif
  return ok;
}
