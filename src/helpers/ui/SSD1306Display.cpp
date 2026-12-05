#include "SSD1306Display.h"

// Light sleep profile (EVENT_DRIVEN_LOOP): the panel is power-cycled through VEXT
// and the pads it uses must survive automatic light sleep. All of it compiles to
// nothing in the other builds.
#if defined(EVENT_DRIVEN_LOOP) && defined(ESP_PLATFORM)
  #include <driver/gpio.h>

  // Milliseconds the panel rail needs after VEXT is switched on.
  #ifndef OLED_POWER_ON_DELAY_MS
    #define OLED_POWER_ON_DELAY_MS 0
  #endif

  // Arduino's Wire.begin() enables the internal pull-ups on SDA/SCL. Those sit on
  // the always-on 3V3 rail, so once the panel rail is cut they keep trickling
  // current into the dead OLED through its ESD clamp diodes. Releasing them while
  // the panel is off removes that path. Only for boards where the OLED is the
  // sole device on that bus.
  #ifndef OLED_RELEASE_BUS_WHEN_OFF
    #define OLED_RELEASE_BUS_WHEN_OFF 0
  #endif

  static void oledPowerOnDelay() {
  #if OLED_POWER_ON_DELAY_MS > 0
    delay(OLED_POWER_ON_DELAY_MS);
  #endif
  }

  // With CONFIG_PM_SLP_DISABLE_GPIO ordinary pads are isolated in light sleep:
  // RESET would float and blank the panel, and the bus would lose its pull-ups.
  static void oledKeepPinsInSleep() {
  #if defined(CONFIG_PM_SLP_DISABLE_GPIO)
    #if PIN_OLED_RESET >= 0
    gpio_sleep_sel_dis((gpio_num_t)PIN_OLED_RESET);
    #endif
    #if defined(PIN_BOARD_SDA) && defined(PIN_BOARD_SCL)
    gpio_sleep_sel_dis((gpio_num_t)PIN_BOARD_SDA);
    gpio_sleep_sel_dis((gpio_num_t)PIN_BOARD_SCL);
    #endif
  #endif
  }

  static void oledBusPullups(bool enabled) {
  #if OLED_RELEASE_BUS_WHEN_OFF && defined(PIN_BOARD_SDA) && defined(PIN_BOARD_SCL)
    const gpio_num_t pins[] = {(gpio_num_t)PIN_BOARD_SDA, (gpio_num_t)PIN_BOARD_SCL};
    for (gpio_num_t pin : pins) {
      (void)gpio_set_pull_mode(pin, enabled ? GPIO_PULLUP_ONLY : GPIO_FLOATING);
    #if defined(CONFIG_PM_SLP_DISABLE_GPIO)
      // powered: normal control across light sleep; released: let the isolation take over
      if (enabled) gpio_sleep_sel_dis(pin); else gpio_sleep_sel_en(pin);
    #endif
    }
  #else
    (void)enabled;
  #endif
  }
#else
  static inline void oledPowerOnDelay() { }
  static inline void oledKeepPinsInSleep() { }
  static inline void oledBusPullups(bool) { }
#endif

bool SSD1306Display::i2c_probe(TwoWire& wire, uint8_t addr) {
  wire.beginTransmission(addr);
  uint8_t error = wire.endTransmission();
  return (error == 0);
}

// Color scheme
ColorVal UIColor::window_bkg = SSD1306_BLACK;
ColorVal UIColor::title_bkg = SSD1306_BLACK;
ColorVal UIColor::title_txt = SSD1306_WHITE;
ColorVal UIColor::primary_txt = SSD1306_WHITE;
ColorVal UIColor::secondary_txt = SSD1306_WHITE;
ColorVal UIColor::warning_txt = SSD1306_WHITE;
ColorVal UIColor::popup_bkg = SSD1306_BLACK;
ColorVal UIColor::popup_txt = SSD1306_WHITE;
ColorVal UIColor::corp_blue = SSD1306_WHITE;

bool SSD1306Display::begin() {
  if (!_isOn) {
    if (_peripher_power) {
      _peripher_power->claim();
      oledPowerOnDelay();
    }
    _isOn = true;
  }
  oledKeepPinsInSleep();
  #ifdef DISPLAY_ROTATION
  display.setRotation(DISPLAY_ROTATION);
  #endif
  bool success = display.begin(SSD1306_SWITCHCAPVCC, DISPLAY_ADDRESS, true, false);
  #ifdef OLED_CONTRAST
  if (success) {   // lower panel current, still readable
    display.ssd1306_command(SSD1306_SETCONTRAST);
    display.ssd1306_command((uint8_t)OLED_CONTRAST);
  }
  #endif
  #if defined(PIN_OLED_CS) && defined(PIN_OLED_DC)
  return success;
  #else
  return success && i2c_probe(Wire, DISPLAY_ADDRESS);
  #endif
}

void SSD1306Display::turnOn() {
  if (!_isOn) {
    if (_peripher_power) {
      _peripher_power->claim();
      oledPowerOnDelay();
      oledBusPullups(true);   // restore the bus before the first transaction
    }
    _isOn = true;  // set before begin() to prevent double claim
    if (_peripher_power) begin();  // re-init display after power was cut
  }
  display.ssd1306_command(SSD1306_DISPLAYON);
}

void SSD1306Display::turnOff() {
  display.ssd1306_command(SSD1306_DISPLAYOFF);
  if (_isOn) {
    if (_peripher_power) {
#if PIN_OLED_RESET >= 0
      digitalWrite(PIN_OLED_RESET, LOW);
#endif
      _peripher_power->release();
      oledBusPullups(false);
    }
    _isOn = false;
  }
}

void SSD1306Display::clear() {
  display.clearDisplay();
  display.display();
}

void SSD1306Display::startFrame(ColorVal bkg) {
  display.clearDisplay();  // TODO: apply 'bkg'
  _color = SSD1306_WHITE;
  display.setTextColor(_color);
  display.setTextSize(1);
  display.cp437(true);         // Use full 256 char 'Code Page 437' font
}

void SSD1306Display::setTextSize(int sz) {
  display.setTextSize(sz);
}

void SSD1306Display::setColor(ColorVal c) {
  _color = c;
  display.setTextColor(_color);
}

void SSD1306Display::setCursor(int x, int y) {
  display.setCursor(x, y);
}

void SSD1306Display::print(const char* str) {
  display.print(str);
}

void SSD1306Display::fillRect(int x, int y, int w, int h) {
  display.fillRect(x, y, w, h, _color);
}

void SSD1306Display::drawRect(int x, int y, int w, int h) {
  display.drawRect(x, y, w, h, _color);
}

void SSD1306Display::drawXbm(int x, int y, const uint8_t* bits, int w, int h) {
  display.drawBitmap(x, y, bits, w, h, _color);
}

uint16_t SSD1306Display::getTextWidth(const char* str) {
  int16_t x1, y1;
  uint16_t w, h;
  display.getTextBounds(str, 0, 0, &x1, &y1, &w, &h);
  return w;
}

void SSD1306Display::endFrame() {
  display.display();
}
