#pragma once

#include <helpers/sensors/NmeaGpsDriver.h>

#if defined(ESP_PLATFORM)
  #include <driver/gpio.h>
  #include <esp_system.h>
#endif

// Heltec V4 GNSS (UC6580 on the GPS header), low-power handling. Used by the
// light sleep profile only (HELTEC_V4_LOW_POWER_PROFILE).
//
// With GPS_USE_SLEEP_PIN_FOR_STOP the receiver is not power-cycled between two
// fixes: EN stays asserted and stop() only pulls GNSS_Wakeup low (standby), so
// ephemeris and RTC are kept and every periodic acquisition is a hot start.
// Without it, EN switches the receiver like the generic NmeaGpsDriver.
//
// Standby is for the pause between two acquisitions. When the board powers off
// (prepareForDeepSleep) the receiver is really cut: EN released, held in reset,
// and the pads latched so they keep those levels through the MCU deep sleep.
//
// GPS_RESET_ON_START=0 skips the reset pulse that LocationProvider::setGpsOn()
// requests on every power-on (it would throw away the hot-start state).

#ifndef PIN_GPS_SLEEP
  #define PIN_GPS_SLEEP (-1)
#endif
#ifndef PIN_GPS_SLEEP_ACTIVE
  #define PIN_GPS_SLEEP_ACTIVE HIGH
#endif
#ifndef GPS_USE_SLEEP_PIN_FOR_STOP
  #define GPS_USE_SLEEP_PIN_FOR_STOP 0
#endif
#ifndef GPS_RESET_ON_START
  #define GPS_RESET_ON_START 1
#endif

class HeltecV4GpsDriver : public NmeaGpsDriver {
  const int _pin_reset;
  const int _pin_en;
  const int _pin_sleep;
  bool _awake = false;

  static void drive(int pin, int level) {
    if (pin == -1) return;
    pinMode(pin, OUTPUT);
    digitalWrite(pin, level);
  }

  bool usesSleepPin() const {
    return GPS_USE_SLEEP_PIN_FOR_STOP && _pin_sleep != -1;
  }

  // Receiver powered and out of reset: tracking (awake) or in standby.
  void applyControlState(bool awake) {
    drive(_pin_reset, !GPS_RESET_ACTIVE);
    drive(_pin_sleep, awake ? PIN_GPS_SLEEP_ACTIVE : !PIN_GPS_SLEEP_ACTIVE);
    drive(_pin_en, (awake || usesSleepPin()) ? GPS_EN_ACTIVE : !GPS_EN_ACTIVE);
  }

  // Receiver unpowered. Reset and wakeup are driven to the level that does not
  // feed the dead chip through its inputs.
  void applyPowerOffState() {
    drive(_pin_reset, GPS_RESET_ACTIVE);
    drive(_pin_sleep, !PIN_GPS_SLEEP_ACTIVE);
    drive(_pin_en, !GPS_EN_ACTIVE);
  }

#if defined(ESP_PLATFORM)
  void forEachControlPin(void (*fn)(int)) {
    fn(_pin_en);
    fn(_pin_reset);
    fn(_pin_sleep);
  }
#endif

public:
  // The base class gets no reset/enable pin: it would hold the receiver in
  // reset and cut EN at construction and on every stop().
  HeltecV4GpsDriver(UART_TYPE& serial)
    : NmeaGpsDriver(serial, PIN_GPS_TX, PIN_GPS_RX, -1, -1),
      _pin_reset(GPS_RESET), _pin_en(GPS_EN), _pin_sleep(PIN_GPS_SLEEP) {
    // Set the levels before releasing a pad latched by prepareForDeepSleep(),
    // so EN/WAKEUP do not glitch after a deep-sleep reset.
    if (usesSleepPin()) {
      applyControlState(false);
    } else {
      applyPowerOffState();
    }
#if defined(ESP_PLATFORM)
    forEachControlPin([](int pin) { if (pin != -1) (void)gpio_hold_dis((gpio_num_t)pin); });
    if (esp_reset_reason() == ESP_RST_DEEPSLEEP) gpio_deep_sleep_hold_dis();
#endif
#if defined(ESP_PLATFORM) && defined(CONFIG_PM_SLP_DISABLE_GPIO)
    // Keep the GPS control pins under normal GPIO control during auto light sleep.
    forEachControlPin([](int pin) { if (pin != -1) gpio_sleep_sel_dis((gpio_num_t)pin); });
#endif
  }

  void begin() override {
    NmeaGpsDriver::begin();
    if (!NmeaGpsDriver::isActive()) return;
    applyControlState(true);
    _awake = true;
  }

  void reset() override {
#if GPS_RESET_ON_START
    if (_awake && _pin_reset != -1) {
      digitalWrite(_pin_reset, GPS_RESET_ACTIVE);
      delay(10);
      digitalWrite(_pin_reset, !GPS_RESET_ACTIVE);
    }
#endif
  }

  void stop() override {
    applyControlState(false);
    _awake = false;
    NmeaGpsDriver::stop();
  }

  void prepareForDeepSleep() override {
    NmeaGpsDriver::stop();
    _awake = false;
    applyPowerOffState();
#if defined(ESP_PLATFORM)
    // Latch the power-off levels for the whole MCU deep sleep.
    forEachControlPin([](int pin) { if (pin != -1) (void)gpio_hold_en((gpio_num_t)pin); });
    gpio_deep_sleep_hold_en();
#endif
  }
};
