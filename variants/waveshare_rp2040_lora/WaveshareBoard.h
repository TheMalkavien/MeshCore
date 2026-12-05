#pragma once

#include <Arduino.h>
#include <MeshCore.h>
#include <helpers/KeyValueStore.h>
#if defined(MLK_SENSORS) && ENV_INCLUDE_INA219
  #include <helpers/sensors/EnvironmentSensorManager.h>
#endif
#include <helpers/RP2040OTA.h>

#if defined(ARDUINO_ARCH_RP2040)
  #include <hardware/clocks.h>
  #include <hardware/resets.h>
  #include <hardware/uart.h>
#endif
#ifdef MLK_RP2040_LOWPOWER
  #include <hardware/vreg.h>
  #include <hardware/timer.h>
#endif

// LoRa radio module pins for Waveshare RP2040-LoRa-HF/LF
// https://files.waveshare.com/wiki/RP2040-LoRa/Rp2040-lora-sch.pdf

/*
 * This board has no built-in way to read battery voltage.
 * Nevertheless it's very easy to make it work, you only require two 1% resistors.
 *
 *    BAT+ -----+
 *              |
 *       VSYS --+ -/\/\/\/\- --+
 *                   200k      |
 *                             +-- GPIO28
 *                             |
 *        GND --+ -/\/\/\/\- --+
 *              |    100k
 *    BAT- -----+
 */
#ifndef PIN_VBAT_READ
  #define PIN_VBAT_READ          28
#endif
#define BATTERY_SAMPLES          8
#define ADC_MULTIPLIER           (3.0f * 3.3f * 1000)

class WaveshareBoard : public mesh::MainBoard {
protected:
  float adc_mult = ADC_MULTIPLIER;
  uint8_t startup_reason;

public:
  void begin();
  void sleep(uint32_t secs) override;
#if defined(ARDUINO_ARCH_RP2040) && defined(MLK_RP2040_LOWPOWER)
  bool hasIdleSleepProfile() const override { return true; }
#endif
  uint8_t getStartupReason() const override { return startup_reason; }

  void attachDynamicPrefs(KeyValueStore* prefs) { }  // no-op

#ifdef P_LORA_TX_LED
  void onBeforeTransmit() override { digitalWrite(P_LORA_TX_LED, HIGH); }
  void onAfterTransmit() override { digitalWrite(P_LORA_TX_LED, LOW); }
#endif

  uint16_t getBattMilliVolts() override {
#if defined(MLK_SENSORS) && ENV_INCLUDE_INA219
    // A detected INA219 takes priority; otherwise fall through to the ADC pin.
    uint16_t ina_mv;
    if (env_ina219_battery_mv(ina_mv)) return ina_mv;
#endif
#if defined(PIN_VBAT_READ) && defined(ADC_MULTIPLIER)
    analogReadResolution(12);

    uint32_t raw = 0;
    for (int i = 0; i < BATTERY_SAMPLES; i++) {
      raw += analogRead(PIN_VBAT_READ);
    }
    raw = raw / BATTERY_SAMPLES;

    // adc_mult is already a full-scale millivolt multiplier (ADC_MULTIPLIER ~= 9900),
    // matching the convention used by every other board: (mult * raw) / 4096 -> mV.
    return (adc_mult * raw) / 4096;
#else
    return 0;
#endif
  }

  bool setAdcMultiplier(float multiplier) override {
#if defined(PIN_VBAT_READ) && defined(ADC_MULTIPLIER)
    adc_mult = (multiplier == 0.0f) ? ADC_MULTIPLIER : multiplier;
    return true;
#else
    return false;
#endif
  }

  float getAdcMultiplier() const override {
#if defined(PIN_VBAT_READ) && defined(ADC_MULTIPLIER)
    return (adc_mult == 0.0f) ? ADC_MULTIPLIER : adc_mult;
#else
    return 0.0f;
#endif
  }

  const char *getManufacturerName() const override { return "Waveshare RP2040-LoRa"; }

  void reboot() override { rp2040.reboot(); }

  bool startOTAUpdate(const char *id, char reply[]) override;
  bool handleOTACommand(const char *command, char reply[]) override;
  bool handleOTABinaryCommand(uint8_t opcode, const uint8_t *payload, size_t payload_len, char reply[]) override;
  bool isOTASessionActive() const override { return ota.isSleepInhibited(); }
  // LittleFS is mounted by setup() after begin(), hence the boot-complete hook:
  // reclaims the image a finished or interrupted update left on the filesystem.
  void onBootComplete() override { ota.cleanupAfterBoot(); }
  // Expires an abandoned OTA session without waiting for the next OTA command.
  void loop() override { ota.tick(); }

protected:
  RP2040OTAController ota;
};

// Clock / core-voltage profiles. The whole set lives here so a single place owns the
// ordering rule: coming *up*, raise the voltage and let it settle before raising the
// clock; going *down*, lower the clock first and only drop the voltage if it took.
// Getting that backwards under-volts the core at the higher frequency.
// The voltage half compiles in only with -D MLK_RP2040_LOWPOWER.
#if defined(ARDUINO_ARCH_RP2040)
#ifndef RP2040_SLEEP_CLOCK_MHZ
  #define RP2040_SLEEP_CLOCK_MHZ 18
#endif

#ifndef RP2040_ACTIVE_CLOCK_MHZ
  #ifdef RP2040_CPU_FREQ_MHZ
    #define RP2040_ACTIVE_CLOCK_MHZ RP2040_CPU_FREQ_MHZ
  #else
    #define RP2040_ACTIVE_CLOCK_MHZ 125
  #endif
#endif

// clk_adc must be 48MHz whatever clk_sys does: the ADC is specified for that clock only.
// The USB PLL provides it in every profile (it is never stopped here, the sleep profile
// only reprograms PLL_SYS), so battery readings are valid in the sleep profile too.
// A profile that one day stops PLL_USB has to bring it back around each ADC read.
//
// clk_peri (UART, SPI) is pinned to that same 48MHz instead of following clk_sys. A UART
// or SPI divisor is computed once, at begin(), from the clk_peri of that moment; if
// clk_peri then moved with every profile change, a console UART would be at 18/48 of its
// baud rate in the sleep profile. Pinned, no divisor ever needs redoing. It costs nothing
// that was not already spent: PLL_USB runs in every profile regardless, for the ADC and
// USB, and this is where the SDK's own set_sys_clock_khz() leaves clk_peri.
inline bool rp2040_clk_peri_is_pinned() {
  const uint32_t src = (clocks_hw->clk[clk_peri].ctrl & CLOCKS_CLK_PERI_CTRL_AUXSRC_BITS)
                       >> CLOCKS_CLK_PERI_CTRL_AUXSRC_LSB;
  return src == CLOCKS_CLK_PERI_CTRL_AUXSRC_VALUE_CLKSRC_PLL_USB && clock_get_hz(clk_peri) == USB_CLK_HZ;
}

// Baud rate a started UART is running at right now, 0 if it is not started. Waits for
// its transmitter to drain, so the caller may change clk_peri afterwards.
inline uint32_t rp2040_uart_live_baud(uart_inst_t* uart, uint32_t reset_bit) {
  if ((resets_hw->reset & reset_bit) != 0 || !uart_is_enabled(uart)) {
    return 0;
  }
  const uint32_t div = (uart_get_hw(uart)->ibrd << 6) | (uart_get_hw(uart)->fbrd & 0x3f);
  if (div == 0) {
    return 0;
  }
  uart_tx_wait_blocking(uart);
  return (4 * clock_get_hz(clk_peri)) / div;
}

inline void rp2040_fix_derived_clocks() {
  if (!rp2040_clk_peri_is_pinned()) {
    clock_configure(clk_peri, 0, CLOCKS_CLK_PERI_CTRL_AUXSRC_VALUE_CLKSRC_PLL_USB, USB_CLK_HZ, USB_CLK_HZ);
  }
  const uint32_t adc_src = (clocks_hw->clk[clk_adc].ctrl & CLOCKS_CLK_ADC_CTRL_AUXSRC_BITS)
                           >> CLOCKS_CLK_ADC_CTRL_AUXSRC_LSB;
  if (adc_src != CLOCKS_CLK_ADC_CTRL_AUXSRC_VALUE_CLKSRC_PLL_USB || clock_get_hz(clk_adc) != USB_CLK_HZ) {
    clock_configure(clk_adc, 0, CLOCKS_CLK_ADC_CTRL_AUXSRC_VALUE_CLKSRC_PLL_USB, USB_CLK_HZ, USB_CLK_HZ);
  }
  if (clock_get_hz(clk_rtc) != 46875) {
    clock_configure(clk_rtc, 0, CLOCKS_CLK_RTC_CTRL_AUXSRC_VALUE_XOSC_CLKSRC, 12 * MHZ, 46875);
  }
}

inline bool rp2040_apply_clock_profile(uint32_t clock_mhz) {
  // Already there: leave clk_sys alone. set_sys_clock_khz() is not a no-op even for the
  // frequency that is already running - it first parks clk_sys on the 48MHz USB PLL while
  // it reprograms PLL_SYS. Re-applying the sleep profile would therefore run the core at
  // 48MHz on the 0.90V it is already sitting at, every time sleep() is called again.
  const bool sys_ok = clock_get_hz(clk_sys) == clock_mhz * MHZ;
  if (!sys_ok) {
    uint vco, postdiv1, postdiv2;
    if (!check_sys_clock_khz(clock_mhz * KHZ, &vco, &postdiv1, &postdiv2)) {
      return false;   // requested frequency not achievable: nothing was touched
    }
  }

  // clk_peri is about to move only if it is not pinned yet. That happens once, if at all:
  // with an F_CPU of exactly 125MHz the core does not reclock at startup and clk_peri
  // still follows clk_sys. A UART started before then (a console begun ahead of
  // board.begin()) has its baud rate carried across the change.
  uint32_t baud0 = 0, baud1 = 0;
  const uint32_t peri_hz = clock_get_hz(clk_peri);
  if (!rp2040_clk_peri_is_pinned()) {
    baud0 = rp2040_uart_live_baud(uart0, RESETS_RESET_UART0_BITS);
    baud1 = rp2040_uart_live_baud(uart1, RESETS_RESET_UART1_BITS);
  }

  if (!sys_ok) {
    set_sys_clock_khz(clock_mhz * KHZ, false);
  }
  rp2040_fix_derived_clocks();

  if (clock_get_hz(clk_peri) != peri_hz) {
    if (baud0) uart_set_baudrate(uart0, baud0);
    if (baud1) uart_set_baudrate(uart1, baud1);
  }
  return true;
}

#ifdef MLK_RP2040_LOWPOWER
// Settling time after raising the core voltage, before the clock may follow. Same figure
// the SDK uses for its own regulator step (SYS_CLK_VREG_VOLTAGE_AUTO_ADJUST_DELAY_US).
#ifndef RP2040_VREG_SETTLE_US
  #define RP2040_VREG_SETTLE_US 1000
#endif

inline bool rp2040_in_sleep_profile() {
  return clock_get_hz(clk_sys) == RP2040_SLEEP_CLOCK_MHZ * MHZ
      && vreg_get_voltage() == VREG_VOLTAGE_0_90;
}

inline void rp2040_enter_sleep_profile() {
  if (rp2040_in_sleep_profile()) {
    return;   // nothing to redo; sleep() is called again and again while idle
  }
  // Clock first (the switch transits through 48MHz, still at the active voltage), and
  // only drop the core voltage if the clock actually came down; otherwise we'd
  // under-volt the core while it is still running at the higher active frequency.
  if (rp2040_apply_clock_profile(RP2040_SLEEP_CLOCK_MHZ)) {
    vreg_set_voltage(VREG_VOLTAGE_0_90);
  }
}
#endif

inline void rp2040_restore_active_profile() {
#ifdef MLK_RP2040_LOWPOWER
  // Voltage first, settled, then the clock (whose switch transits through 48MHz). Only
  // ever raise it here: a voltage above the default is left alone rather than lowered
  // ahead of a clock that may still be running fast.
  if (vreg_get_voltage() < VREG_VOLTAGE_DEFAULT) {
    vreg_set_voltage(VREG_VOLTAGE_DEFAULT);
    busy_wait_us(RP2040_VREG_SETTLE_US);
  }
#endif
  rp2040_apply_clock_profile(RP2040_ACTIVE_CLOCK_MHZ);
}

// Flash programming and the sustained SPI traffic of an OTA transfer both want the
// full system clock, whatever the board runs at normally. Same ordering rule as
// rp2040_restore_active_profile(): voltage up and settled before the clock.
#ifndef RP2040_OTA_CLOCK_MHZ
  #define RP2040_OTA_CLOCK_MHZ 125
#endif

inline void rp2040_enter_ota_profile() {
#ifdef MLK_RP2040_LOWPOWER
  vreg_set_voltage(VREG_VOLTAGE_DEFAULT);
  busy_wait_us(200);
#endif
  rp2040_apply_clock_profile(RP2040_OTA_CLOCK_MHZ);
}
#endif
