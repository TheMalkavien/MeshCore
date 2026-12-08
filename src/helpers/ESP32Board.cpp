#ifdef ESP_PLATFORM

#include "ESP32Board.h"
#include <target.h>

// The RTC backup of ESP32RTCClock, declared in ESP32Board.h.
RTC_NOINIT_ATTR uint32_t _rtc_backup_time;
RTC_NOINIT_ATTR uint32_t _rtc_backup_magic;

// 'start ota' keeps its stock ESP32 behavior: it spawns the WiFi AP + ElegantOTA
// web portal. Build with -D MESH_LORA_OTA to arm a mesh OTA session over LoRa
// instead (same protocol as the RP2040 targets — see helpers/ESP32OTA.cpp); that
// build drops the WiFi/AsyncWebServer stack, worth ~520KB flash and ~24KB RAM.
#if defined(MESH_LORA_OTA)
bool ESP32Board::startOTAUpdate(const char* id, char reply[]) {
  return ota.startSession(id, reply);
}

#elif defined(ADMIN_PASSWORD) && !defined(DISABLE_WIFI_OTA)   // Repeater or Room Server only
#include <WiFi.h>
#include <AsyncTCP.h>
#include <ESPAsyncWebServer.h>
#include <AsyncElegantOTA.h>

#include <SPIFFS.h>

#if defined(EVENT_DRIVEN_LOOP) && defined(CONFIG_PM_ENABLE)
#include <esp_pm.h>

// The event-driven profiles rely on automatic light sleep rather than on
// ESP32Board::sleep(), so inhibit_sleep alone does not keep the Wi-Fi AP and
// AsyncTCP awake. Held until the reboot that ends the OTA.
static void holdNoLightSleepForOTA() {
  static esp_pm_lock_handle_t lock = nullptr;
  static bool held = false;
  if (held) return;
  if (lock == nullptr &&
      esp_pm_lock_create(ESP_PM_NO_LIGHT_SLEEP, 0, "meshcore_ota", &lock) != ESP_OK) {
    return;
  }
  held = esp_pm_lock_acquire(lock) == ESP_OK;
}
#endif

bool ESP32Board::startOTAUpdate(const char* id, char reply[]) {
  inhibit_sleep = true;   // prevent sleep during OTA
#if defined(EVENT_DRIVEN_LOOP) && defined(CONFIG_PM_ENABLE)
  holdNoLightSleepForOTA();
#endif
  WiFi.softAP("MeshCore-OTA", NULL);

  sprintf(reply, "Started: http://%s/update", WiFi.softAPIP().toString().c_str());
  MESH_DEBUG_PRINTLN("startOTAUpdate: %s", reply);

  static char id_buf[60];
  sprintf(id_buf, "%s (%s)", id, getManufacturerName());
  static char home_buf[90];
  sprintf(home_buf, "<H2>Hi! I am a MeshCore Repeater. ID: %s</H2>", id);

  AsyncWebServer* server = new AsyncWebServer(80);

  server->on("/", HTTP_GET, [](AsyncWebServerRequest *request) {
    request->send(200, "text/html", home_buf);
  });
  server->on("/log", HTTP_GET, [](AsyncWebServerRequest *request) {
    request->send(SPIFFS, "/packet_log", "text/plain");
  });

  AsyncElegantOTA.setID(id_buf);
  AsyncElegantOTA.begin(server);    // Start ElegantOTA
  server->begin();

  return true;
}

#else
bool ESP32Board::startOTAUpdate(const char* id, char reply[]) {
  return false; // not supported
}
#endif

void ESP32Board::powerOff() {
  enterDeepSleep(0); // Do not wakeup
}

void ESP32Board::enterDeepSleep(uint32_t secs, int wake_pin, int wake_level) {
#ifdef MESH_LORA_OTA
  // Waking from deep sleep is a reset, and a reset is how an unconfirmed image
  // gets rolled back (or, on the bootloader's deep-sleep fast path, how its
  // countdown would restart for ever). So a timed deep sleep is refused until
  // the image is resolved; the caller simply comes back later, as it does when
  // light sleep is inhibited.
  if (!ESP32OTARollback::beforeDeepSleep(secs)) {
    delay(1);
    return;
  }
#endif
  // Power off the display if any
#ifdef DISPLAY_CLASS
  display.turnOff();
#endif

  // Power off LoRa
  radio_driver.powerOff();

  // Keep LoRa inactive during deepsleep
#ifdef P_LORA_NSS
  digitalWrite(P_LORA_NSS, HIGH);
#if defined(CONFIG_IDF_TARGET_ESP32C3) || defined(CONFIG_IDF_TARGET_ESP32C6)
  gpio_hold_en((gpio_num_t)P_LORA_NSS);
#else
  rtc_gpio_hold_en((gpio_num_t)P_LORA_NSS);
#endif
#endif

  // Power off GPS if any
  if (sensors.getLocationProvider() != NULL) {
    sensors.getLocationProvider()->prepareForDeepSleep();   // stop(), unless the provider overrides it
  }

  // Flush serial buffers
  Serial.flush();
  delay(100);

  // Clear stale wakeup sources to avoid ghost wakeup
  // This is required when Power Management and automatic lightsleep are enabled
  esp_sleep_disable_wakeup_source(ESP_SLEEP_WAKEUP_ALL);

  if (wake_pin >= 0 && rtc_gpio_is_valid_gpio((gpio_num_t)wake_pin)) {
    // Optional EXT0 wake on a button. Not used unless a board asks for it:
    // the default stays a deep sleep that only a reset ends.
    esp_sleep_pd_config(ESP_PD_DOMAIN_RTC_PERIPH, ESP_PD_OPTION_ON);
    rtc_gpio_set_direction((gpio_num_t)wake_pin, RTC_GPIO_MODE_INPUT_ONLY);
    if (wake_level == LOW) {
      rtc_gpio_pullup_en((gpio_num_t)wake_pin);
      rtc_gpio_pulldown_dis((gpio_num_t)wake_pin);
    } else {
      rtc_gpio_pulldown_en((gpio_num_t)wake_pin);
      rtc_gpio_pullup_dis((gpio_num_t)wake_pin);
    }
    (void)esp_sleep_enable_ext0_wakeup((gpio_num_t)wake_pin, wake_level == LOW ? 0 : 1);
  }

  if (secs > 0) {
    esp_sleep_enable_timer_wakeup(secs * 1000000ULL);
  }

  // Finally set ESP32 into deepsleep
  esp_deep_sleep_start(); // CPU halts here and never returns!
}
#endif
