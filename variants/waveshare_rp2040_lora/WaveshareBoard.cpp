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
#ifdef MLK_RP2040_LOWPOWER
  #include <pico/time.h>
  #include <hardware/structs/scb.h>
#endif
#endif

#if defined(ARDUINO_ARCH_RP2040)
#if !defined(NO_USB) && !defined(USE_TINYUSB)
#define WAVESHARE_USB_CONTROL 1
#endif

#ifdef MLK_RP2040_LOWPOWER
// arduino-pico's USB.begin() arms a 1ms repeating alarm that pends the tud_task() IRQ, and
// nothing cancels it: USB.disconnect() leaves it running. Left alone it ends every idle WFE
// within 1ms, so the "sleeping" repeater ran its whole main loop a thousand times a second.
// The core keeps no handle on that alarm, so the env links with
// -Wl,--wrap=alarm_pool_add_alarm_at and the wrapper below notes its id as it is created.
// Detaching USB cancels the tick; 'usb on' re-arms it before re-attaching.
static volatile alarm_id_t g_usb_tick_alarm = 0;   // 0: unknown or cancelled

#ifdef WAVESHARE_USB_CONTROL
namespace {
typedef int64_t (*usb_tick_fn_t)(alarm_id_t, void*);
usb_tick_fn_t usb_tick_callback();
// USBClass::timerTask is private. An explicit instantiation may still name it, and the
// friend defined inside hands the pointer out.
template <usb_tick_fn_t Fn> struct UsbTickTap {
  friend usb_tick_fn_t usb_tick_callback() { return Fn; }
};
template struct UsbTickTap<&USBClass::timerTask>;
}

#define USB_TICK_INTERVAL_US 1000   // USB_TASK_INTERVAL in arduino-pico's USB.cpp

static void usb_tick_park() {
  const alarm_id_t id = g_usb_tick_alarm;
  if (id > 0) {
    cancel_alarm(id);
    g_usb_tick_alarm = 0;
  }
}

static void usb_tick_resume() {
  if (g_usb_tick_alarm <= 0) {
    add_alarm_in_us(USB_TICK_INTERVAL_US, usb_tick_callback(), nullptr, true);   // id noted by the wrapper
  }
}
#endif

extern "C" alarm_id_t __real_alarm_pool_add_alarm_at(alarm_pool_t* pool, absolute_time_t time,
                                                      alarm_callback_t callback, void* user_data,
                                                      bool fire_if_past);
extern "C" alarm_id_t __wrap_alarm_pool_add_alarm_at(alarm_pool_t* pool, absolute_time_t time,
                                                      alarm_callback_t callback, void* user_data,
                                                      bool fire_if_past) {
  const alarm_id_t id = __real_alarm_pool_add_alarm_at(pool, time, callback, user_data, fire_if_past);
#ifdef WAVESHARE_USB_CONTROL
  if (id > 0 && callback == usb_tick_callback()) {
    g_usb_tick_alarm = id;   // a repeating alarm keeps its id across reschedules
  }
#endif
  return id;
}
#endif

#ifdef WAVESHARE_USB_CONTROL
static bool g_usb_attached = true;   // false once we soft-detached from the bus
static bool g_usb_keep_on = false;   // explicit 'usb on': RAM only, held until 'usb off' or reboot

static void usb_attach() {
  if (!g_usb_attached) {
#ifdef MLK_RP2040_LOWPOWER
    usb_tick_resume();   // tud_task() has to run again before the host can enumerate us
#endif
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
#ifdef MLK_RP2040_LOWPOWER
    usb_tick_park();   // nothing for tud_task() to do until 'usb on'
#endif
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

#if defined(ARDUINO_ARCH_RP2040) && defined(MLK_RP2040_LOWPOWER)
static bool uart_running(uart_inst_t* uart, uint32_t reset_bit) {
  return (resets_hw->reset & reset_bit) == 0 && uart_is_enabled(uart);
}

// Called by the Dispatcher instead of a bare WFE. In the sleep profile (USB detached) the
// core sleeps with SLEEPDEEP set, so once both cores are asleep (core 1 waits in the boot ROM
// with SLEEPDEEP set when it was never launched) every clock not listed in SLEEP_EN0/1 is
// gated until the next interrupt; the hardware restores them before any handler runs. Kept:
// the timer and the watchdog block that ticks it (the wake-up alarm), IO_BANK0 and the pads
// (the radio DIO1 edge), the regulator / brown-out block, and any UART that is running so
// a console byte still wakes the core. Everything else (SRAM, XIP, bus fabric, SPI, I2C,
// ADC, USB, PIO, DMA...) is only needed by a running core.
extern "C" bool meshcore_board_idle_wait(uint32_t ms) {
#ifdef WAVESHARE_USB_CONTROL
  if (g_usb_attached) {
    return false;   // the USB controller must keep its clocks while a host may talk to it
  }
#endif
  if (!rp2040_in_sleep_profile()) {
    return false;
  }

  uint32_t keep0 = CLOCKS_SLEEP_EN0_CLK_SYS_IO_BITS | CLOCKS_SLEEP_EN0_CLK_SYS_PADS_BITS
                 | CLOCKS_SLEEP_EN0_CLK_SYS_VREG_AND_CHIP_RESET_BITS;
  uint32_t keep1 = CLOCKS_SLEEP_EN1_CLK_SYS_TIMER_BITS | CLOCKS_SLEEP_EN1_CLK_SYS_WATCHDOG_BITS;
  if (uart_running(uart0, RESETS_RESET_UART0_BITS)) {
    keep1 |= CLOCKS_SLEEP_EN1_CLK_SYS_UART0_BITS | CLOCKS_SLEEP_EN1_CLK_PERI_UART0_BITS;
  }
  if (uart_running(uart1, RESETS_RESET_UART1_BITS)) {
    keep1 |= CLOCKS_SLEEP_EN1_CLK_SYS_UART1_BITS | CLOCKS_SLEEP_EN1_CLK_PERI_UART1_BITS;
  }

  const absolute_time_t until = make_timeout_time_ms(ms);
  const uint32_t en0 = clocks_hw->sleep_en0;
  const uint32_t en1 = clocks_hw->sleep_en1;
  clocks_hw->sleep_en0 = keep0;
  clocks_hw->sleep_en1 = keep1;
  scb_hw->scr |= M0PLUS_SCR_SLEEPDEEP_BITS;
  best_effort_wfe_or_timeout(until);
  scb_hw->scr &= ~M0PLUS_SCR_SLEEPDEEP_BITS;
  clocks_hw->sleep_en0 = en0;
  clocks_hw->sleep_en1 = en1;
  return true;
}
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
  return false;
}
