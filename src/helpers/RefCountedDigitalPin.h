#pragma once

#include <Arduino.h>
#if defined(EVENT_DRIVEN_LOOP) && defined(ESP_PLATFORM) && defined(CONFIG_PM_SLP_DISABLE_GPIO)
  #include <driver/gpio.h>
#endif

class RefCountedDigitalPin {
  uint8_t _pin;
  int8_t _claims = 0;
  uint8_t _active = 0;
public:
  RefCountedDigitalPin(uint8_t pin,uint8_t active=HIGH): _pin(pin), _active(active) { }

  void begin() {
    pinMode(_pin, OUTPUT);
    digitalWrite(_pin, !_active);  // initial state
#if defined(EVENT_DRIVEN_LOOP) && defined(ESP_PLATFORM) && defined(CONFIG_PM_SLP_DISABLE_GPIO)
    // A power-gate pin (VEXT for the OLED/GPS rails) must keep its level in automatic
    // light sleep, where ordinary pads are isolated.
    gpio_sleep_sel_dis((gpio_num_t)_pin);
#endif
  }

  // Both set the level, then make the pin an output again, since other code may have left it
  // an input. On a RAK19007 with a RAK12501, WB_IO2 left as an input keeps 3V3_S in its last state.
  void claim() {
    _claims++;
    if (_claims > 0) {
      digitalWrite(_pin, _active);
      pinMode(_pin, OUTPUT);
    }
  }

  void release() {
    if (_claims == 0) return; // avoid negative _claims

    _claims--;
    if (_claims == 0) {
      digitalWrite(_pin, !_active);
      pinMode(_pin, OUTPUT);
    }
  }
};
