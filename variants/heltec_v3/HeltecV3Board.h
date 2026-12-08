#pragma once

#include <Arduino.h>
#include <helpers/RefCountedDigitalPin.h>
#include <helpers/ESP32Board.h>
#if defined(HELTEC_V3_LOW_POWER_PROFILE)
  #include <driver/gpio.h>
#endif

// built-ins
#ifndef PIN_VBAT_READ              // set in platformio.ini for boards like Heltec Wireless Paper (20)
  #define  PIN_VBAT_READ    1
#endif
#ifndef PIN_ADC_CTRL              // set in platformio.ini for Heltec Wireless Tracker (2)
  #define  PIN_ADC_CTRL    37
#endif
#ifndef ADC_MULTIPLIER            //default ADC multiplier
  #define ADC_MULTIPLIER 5.42
#endif
#define  PIN_ADC_CTRL_ACTIVE    LOW
#define  PIN_ADC_CTRL_INACTIVE  HIGH

class HeltecV3Board : public ESP32Board {
private:
  bool adc_active_state;

#if defined(HELTEC_V3_LOW_POWER_PROFILE)
  // Light sleep profile: with CONFIG_PM_SLP_DISABLE_GPIO every pad is isolated
  // in automatic light sleep unless it selects a sleep configuration. Keep the
  // few outputs that must not float driven at their current level.
  static void configureSleepOutputPin(int pin) {
#if defined(CONFIG_PM_SLP_DISABLE_GPIO) && CONFIG_PM_SLP_DISABLE_GPIO
    if (pin < 0) return;
    const gpio_num_t gpio = (gpio_num_t)pin;
    (void)gpio_sleep_set_direction(gpio, GPIO_MODE_OUTPUT);
    (void)gpio_sleep_set_pull_mode(gpio, GPIO_FLOATING);
    (void)gpio_sleep_sel_en(gpio);
#else
    (void)pin;
#endif
  }

  void configureLowPowerPins() {
    pinMode(PIN_USER_BTN, INPUT_PULLUP);   // active-low on GPIO0

    // radio deselected, battery divider off, TX LED off
    pinMode(P_LORA_NSS, OUTPUT);
    digitalWrite(P_LORA_NSS, HIGH);
    configureSleepOutputPin(P_LORA_NSS);
    configureSleepOutputPin(PIN_ADC_CTRL);
#ifdef P_LORA_TX_LED
    configureSleepOutputPin(P_LORA_TX_LED);
#endif

    // Optional unused GPIOs to bias (build flags); keep the lists conservative.
#ifdef LOW_POWER_UNUSED_GPIO_1
    pinMode(LOW_POWER_UNUSED_GPIO_1, INPUT_PULLDOWN);
#endif
#ifdef LOW_POWER_UNUSED_GPIO_2
    pinMode(LOW_POWER_UNUSED_GPIO_2, INPUT_PULLDOWN);
#endif
#ifdef LOW_POWER_UNUSED_PULLUP_GPIO_1
    pinMode(LOW_POWER_UNUSED_PULLUP_GPIO_1, INPUT_PULLUP);
#endif
  }
#endif

public:
  RefCountedDigitalPin periph_power;

#if defined(HELTEC_V3_LOW_POWER_PROFILE)
  HeltecV3Board() : periph_power(PIN_VEXT_EN, PIN_VEXT_EN_ACTIVE) { }   // the display switches VEXT: real polarity needed
#else
  HeltecV3Board() : periph_power(PIN_VEXT_EN) { }
#endif

  void begin() {
    ESP32Board::begin();

    // Auto-detect correct ADC_CTRL pin polarity (different for boards >3.2)
    pinMode(PIN_ADC_CTRL, INPUT);
    adc_active_state = !digitalRead(PIN_ADC_CTRL);

    pinMode(PIN_ADC_CTRL, OUTPUT);
    digitalWrite(PIN_ADC_CTRL, !adc_active_state); // Initially inactive

    periph_power.begin();
#if defined(HELTEC_V3_LOW_POWER_PROFILE)
    configureLowPowerPins();
#endif

    esp_reset_reason_t reason = esp_reset_reason();
    if (reason == ESP_RST_DEEPSLEEP) {
      long wakeup_source = esp_sleep_get_ext1_wakeup_status();
      if (wakeup_source & (1 << P_LORA_DIO_1)) {  // received a LoRa packet (while in deep sleep)
        startup_reason = BD_STARTUP_RX_PACKET;
      }

      rtc_gpio_hold_dis((gpio_num_t)P_LORA_NSS);
      rtc_gpio_deinit((gpio_num_t)P_LORA_DIO_1);
    }
  }

  uint16_t getBattMilliVolts() override {
    analogReadResolution(10);
    digitalWrite(PIN_ADC_CTRL, adc_active_state);

    uint32_t raw = 0;
    for (int i = 0; i < 8; i++) {
      raw += analogRead(PIN_VBAT_READ);
    }
    raw = raw / 8;

    digitalWrite(PIN_ADC_CTRL, !adc_active_state);

    return (ADC_MULTIPLIER * (3.3 / 1024.0) * raw) * 1000;
  }

#if defined(DISABLE_TX_LED) && (DISABLE_TX_LED != 0)
  void onBeforeTransmit() override { }   // no LED load during TX
  void onAfterTransmit() override { }
#endif

  const char* getManufacturerName() const override {
    return "Heltec V3";
  }
};
