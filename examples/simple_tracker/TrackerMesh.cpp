#include "TrackerMesh.h"

#include <base64.hpp>
#include <SHA256.h>
#include <limits.h>
#include <math.h>

#if defined(ESP32)
  #include <driver/rtc_io.h>
  #include <esp_sleep.h>

  // RTC time in microseconds; it keeps counting through deep sleep (private IDF header).
  extern "C" uint64_t esp_clk_rtc_time(void);
  // When the next tracking cycle is due, on that clock. Kept through deep sleep, 0 = not set.
  RTC_DATA_ATTR static uint64_t tracker_cycle_due_rtc_us = 0;
#endif

#include "tracker_peripherals.h"

static int batteryPercentFromMilliVolts(uint16_t batteryMilliVolts) {
  const int minMilliVolts = BATT_MIN_MILLIVOLTS;
  const int maxMilliVolts = BATT_MAX_MILLIVOLTS;
  int batteryPercentage = ((batteryMilliVolts - minMilliVolts) * 100) / (maxMilliVolts - minMilliVolts);
  if (batteryPercentage < 0) batteryPercentage = 0;
  if (batteryPercentage > 100) batteryPercentage = 100;
  return batteryPercentage;
}

template <typename T>
static auto enterBoardDeepSleep(T& b, uint32_t secs, int) -> decltype(b.enterDeepSleep(secs, 0), void()) {
  // No button wake here: the board helpers arm it as ext1 "any high", which fires at once
  // with an active-low button (idle high).
  b.enterDeepSleep(secs, -1);
}

template <typename T>
static auto enterBoardDeepSleep(T& b, uint32_t secs, long) -> decltype(b.enterDeepSleep(secs), void()) {
  b.enterDeepSleep(secs);
}

static void enterBoardDeepSleep(mesh::MainBoard& b, uint32_t secs, ...) {
  b.sleep(secs);
}

#if defined(ESP32) && (TRACKER_DEEP_SLEEP_RADIO_WAKE == 1) && defined(P_LORA_DIO_1) && defined(P_LORA_NSS)
  #define TRACKER_HAS_RADIO_WAKE 1
  #if defined(PIN_USER_BTN) && (PIN_USER_BTN >= 0)
    #define TRACKER_WAKE_BTN_PIN PIN_USER_BTN
  #elif defined(BUTTON_PIN) && (BUTTON_PIN >= 0)
    #define TRACKER_WAKE_BTN_PIN BUTTON_PIN
  #endif

// Deep sleep with the radio left in receive mode. Never returns: the wake is a reboot.
static void trackerDeepSleepRadioWake(uint32_t secs) {
  esp_sleep_disable_wakeup_source(ESP_SLEEP_WAKEUP_ALL);
  esp_sleep_pd_config(ESP_PD_DOMAIN_RTC_PERIPH, ESP_PD_OPTION_ON);

  // keep the DIO1 and NSS levels during deep sleep; DIO1 rises on a received packet
  rtc_gpio_set_direction((gpio_num_t)P_LORA_DIO_1, RTC_GPIO_MODE_INPUT_ONLY);
  rtc_gpio_pulldown_en((gpio_num_t)P_LORA_DIO_1);
  rtc_gpio_hold_en((gpio_num_t)P_LORA_NSS);
  esp_sleep_enable_ext1_wakeup(1ULL << P_LORA_DIO_1, ESP_EXT1_WAKEUP_ANY_HIGH);

  #if defined(TRACKER_WAKE_BTN_PIN)
  // The button gets its own source (ext0) and its own level: put in the ext1 "any high"
  // mask with DIO1, an active-low button (idle high) would wake the board at once.
    #if defined(USER_BTN_PRESSED) && (USER_BTN_PRESSED == HIGH)
  rtc_gpio_pullup_dis((gpio_num_t)TRACKER_WAKE_BTN_PIN);
  rtc_gpio_pulldown_en((gpio_num_t)TRACKER_WAKE_BTN_PIN);
  esp_sleep_enable_ext0_wakeup((gpio_num_t)TRACKER_WAKE_BTN_PIN, 1);
    #else
  rtc_gpio_pulldown_dis((gpio_num_t)TRACKER_WAKE_BTN_PIN);
  rtc_gpio_pullup_en((gpio_num_t)TRACKER_WAKE_BTN_PIN);
  esp_sleep_enable_ext0_wakeup((gpio_num_t)TRACKER_WAKE_BTN_PIN, 0);
    #endif
  #endif

  if (secs > 0) {
    esp_sleep_enable_timer_wakeup((uint64_t)secs * 1000000ULL);
  }

  Serial.flush();
  esp_deep_sleep_start();   // CPU halts here and never returns!
}
#endif

static void enterBoardSleep(uint32_t secs) {
#if defined(TRACKER_HAS_RADIO_WAKE)
  trackerDeepSleepRadioWake(secs);
#else
  enterBoardDeepSleep(board, secs, 0);
#endif
}

template <typename T>
static auto trackerRadioTxPending(T& radio, int) -> decltype(radio.isTxPending(), bool()) {
  return radio.isTxPending();
}

template <typename T>
static bool trackerRadioTxPending(T&, long) {
  return false;
}

template <typename T>
static auto trackerRadioWakeFromSleep(T& radio, int) -> decltype(radio.wakeFromSleep(), void()) {
  radio.wakeFromSleep();
}

template <typename T>
static void trackerRadioWakeFromSleep(T&, long) {
}

TrackerMesh::TrackerMesh(mesh::MainBoard& board, mesh::Radio& radio, mesh::MillisecondClock& ms, mesh::RNG& rng, mesh::RTCClock& rtc, mesh::MeshTables& tables)
  : SensorMesh(board, radio, ms, rng, rtc, tables) {
  _next_measure_millis = millis() + TRACKER_BOOT_GRACE_SECS * 1000UL;
  configureGroupChannel(TRACKER_DEFAULT_GROUP_PSK);
  TRACKER_DBG("boot defaults: interval=%lus timeout=%lus sleep=%s fix=%s min_sats=%u min_age=%lus grace=%lus",
    (unsigned long)_interval_secs,
    (unsigned long)_gps_timeout_secs,
    _sleep_enabled ? "on" : "off",
    _require_live_fix ? "live" : "cached",
    (unsigned)_min_sats,
    (unsigned long)_min_live_fix_age_secs,
    (unsigned long)TRACKER_BOOT_GRACE_SECS);
}

void TrackerMesh::begin(FILESYSTEM* fs) {
  SensorMesh::begin(fs);
  _cfg_fs = fs;
  loadTrackerConfig();
  if (!_group_ready) {
    // not a debug trace: an unconfigured tracker must say why it stays silent
    Serial.println("Tracker: no private group key set, position reports are DISABLED (tracker group.psk <key>)");
  }
#if defined(ESP32)
  if (esp_reset_reason() == ESP_RST_DEEPSLEEP) {
    // Only the timer and the button (ext0) start a cycle. Any other wake (a received packet,
    // ext1) only opens a short awake window, then the tracker sleeps again for what is left
    // of the interval: mesh traffic must not turn into GPS + transmit bursts.
    esp_sleep_wakeup_cause_t cause = esp_sleep_get_wakeup_cause();
    bool cycle_wake = (cause == ESP_SLEEP_WAKEUP_TIMER || cause == ESP_SLEEP_WAKEUP_EXT0);
    uint64_t now = esp_clk_rtc_time();
    uint64_t left_us = (tracker_cycle_due_rtc_us > now) ? (tracker_cycle_due_rtc_us - now) : 0;
    bool time_left = left_us > 2000000ULL && left_us <= (uint64_t)_interval_secs * 1000000ULL;
    if (_sleep_enabled && !cycle_wake && time_left) {
      _sleep_resume_pending = true;
      _sleep_waiting_for_queue_drain = true;
      _sleep_drain_started_millis = millis();
      _next_measure_millis = millis() + TRACKER_RADIO_WAKE_WINDOW_MS;
      TRACKER_DBG("wake from deep sleep (cause=%d): no cycle, %lus left in the interval",
        (int)cause, (unsigned long)(left_us / 1000000ULL));
    } else {
      tracker_cycle_due_rtc_us = 0;
      if (_sleep_enabled) {
        _next_measure_millis = millis() + TRACKER_SLEEP_DRAIN_RECHECK_MS;
        TRACKER_DBG("wake from deep sleep (cause=%d): schedule next cycle in %ums",
          (int)cause, (unsigned)TRACKER_SLEEP_DRAIN_RECHECK_MS);
      }
    }
  } else {
    tracker_cycle_due_rtc_us = 0;
  }
#endif
}

void TrackerMesh::queueImmediateCycle(const char* origin) {
  _sleep_waiting_for_queue_drain = false;
  _sleep_drain_started_millis = 0;
  _next_measure_millis = millis();
  TRACKER_DBG("immediate cycle queued (%s)", origin ? origin : "unknown");
}

void TrackerMesh::loop() {
  if (handleExternalPowerPolicy()) {
    SensorMesh::loop();
    return;
  }

#if defined(NRF52_PLATFORM)
  int32_t remaining_ms_i32 = _next_measure_millis ? (int32_t)(_next_measure_millis - millis()) : 0;
  bool cycle_due_or_late = (_next_measure_millis == 0) || (remaining_ms_i32 <= 0);
  const char* gps_state = sensors.getSettingByKey("gps");
  bool gps_enabled_now = (gps_state != NULL && gps_state[0] == '1');
  uint32_t pending_tx = _mgr->getOutboundCount(0xFFFFFFFF);
  bool radio_tx_active = trackerRadioTxPending(radio_driver, 0);
  if (_sleep_enabled &&
      !_tracking_in_progress &&
      !_sleep_waiting_for_queue_drain &&
      _next_measure_millis &&
      pending_tx == 0 &&
      !radio_tx_active &&
      !gps_enabled_now &&
      !trackerPeripheralsTxLedActive() &&
      !cycle_due_or_late) {
    uint32_t remaining_ms = (uint32_t)remaining_ms_i32;
    if (remaining_ms >= 1200UL && !trackerPeripheralsPowerButtonPressed()) {
      uint32_t sleep_secs = (remaining_ms + 999UL) / 1000UL;
      if (sleep_secs == 0) sleep_secs = 1;
      bool log_idle_sleep = (sleep_secs >= 2);
      if (log_idle_sleep) {
        TRACKER_DBG("idle sleep: remaining=%lums sleep=%lus", (unsigned long)remaining_ms, (unsigned long)sleep_secs);
      }
      trackerPeripheralsPrepareForIdleSleep();
      #if TRACKER_SLEEP_RADIO_POWEROFF == 1
      radio_driver.powerOff();
      #endif
      board.sleep(sleep_secs);
      #if TRACKER_SLEEP_RADIO_POWEROFF == 1
      trackerRadioWakeFromSleep(radio_driver, 0);
      #endif
      // No cycle is forced here: board.sleep() can return early (on any interrupt without
      // NRF52_SLEEP_STRICT_WAKE, on the button or VBUS with it). The cycle starts when
      // _next_measure_millis is reached; until then the next loop() goes back to sleep.
      // A button press asks for a cycle through the peripherals, VBUS through the
      // external power policy.
      if (log_idle_sleep) {
        TRACKER_DBG("idle wake");
      }
      return;
    }
  }
#endif

  SensorMesh::loop();

  if (_tracking_in_progress) {
    pollTrackingCycle();
  } else if (_next_measure_millis && millisHasNowPassed(_next_measure_millis)) {
    if (_sleep_waiting_for_queue_drain) {
      handleSleepQueueDrain();
      return;
    }
    TRACKER_DBG("next cycle due");
    _next_measure_millis = 0;
    startTrackingCycle();
  }
}

void TrackerMesh::pauseTrackingForExternalPower() {
  _sleep_waiting_for_queue_drain = false;
  _sleep_drain_started_millis = 0;
  _next_measure_millis = 0;
  _tracking_in_progress = false;
  _cycle_has_gps_snapshot = false;
  _cycle_start_gps_ts = LONG_MIN;
  _cycle_start_raw_lat = LONG_MIN;
  _cycle_start_raw_lon = LONG_MIN;
#if ENV_INCLUDE_GPS == 1
  sensors.setSettingValue("gps", "0");
#endif
}

bool TrackerMesh::handleExternalPowerPolicy() {
#if defined(NRF52_PLATFORM)
  board.setIgnoreVbusWake(_ignore_external_power);
#endif

  if (_ignore_external_power) {
    if (_external_power_paused) {
      _external_power_paused = false;
      TRACKER_DBG("external power override enabled: resume tracker GPS cycles");
      queueImmediateCycle("external-power-override");
    }
    return false;
  }

  bool external_powered = trackerPeripheralsIsExternalPowered();
  if (external_powered) {
    if (!_external_power_paused) {
      _external_power_paused = true;
      TRACKER_DBG("external power detected: pause tracker GPS cycles");
      pauseTrackingForExternalPower();
    } else {
#if ENV_INCLUDE_GPS == 1
      const char* gps_state = sensors.getSettingByKey("gps");
      if (gps_state != NULL && gps_state[0] == '1') {
        sensors.setSettingValue("gps", "0");
      }
#endif
    }
    return true;
  }

  if (_external_power_paused) {
    _external_power_paused = false;
    TRACKER_DBG("external power removed: resume tracker GPS cycles");
    queueImmediateCycle("external-power-removed");
  }

  return false;
}

void TrackerMesh::onSensorDataRead() {
}

int TrackerMesh::querySeriesData(uint32_t, uint32_t, MinMaxAvg[], int) {
  return 0;
}

TrackerMesh::GPSState TrackerMesh::getGPSState() const {
  GPSState s;
  s.location = sensors.getLocationProvider();
  s.has_provider = (s.location != NULL);
  if (s.has_provider) {
    s.enabled = s.location->isActive();
    s.valid = s.enabled && s.location->isValid();
    s.sats = s.location->satellitesCount();
    s.timestamp = s.location->getTimestamp();
    s.raw_lat = s.location->getLatitude();
    s.raw_lon = s.location->getLongitude();
    s.raw_alt = s.location->getAltitude();
    s.raw_speed = s.location->getSpeed();
    s.raw_course = s.location->getCourse();
    LocationProvider::LastFix last = s.location->getLastFix();
    s.has_last_fix = last.valid;
    s.last_fix_at = last.acquiredAt;
  }
  return s;
}

bool TrackerMesh::gpsSpeedValid(long raw_speed) const {
  return raw_speed != LONG_MIN && raw_speed >= 0;
}

bool TrackerMesh::gpsCourseValid(long raw_course) const {
  return raw_course != LONG_MIN && raw_course >= 0;
}

float TrackerMesh::gpsSpeedKmh(long raw_speed) const {
  return ((float)raw_speed * 1.852f) / 1000.0f;
}

float TrackerMesh::gpsCourseDeg(long raw_course) const {
  return (float)raw_course / 1000.0f;
}

void TrackerMesh::updateLiveFixState(bool gps_live_fix) {
  if (gps_live_fix) {
    if (!_last_live_fix_state || _live_fix_since_millis == 0) {
      _live_fix_since_millis = millis();
      TRACKER_DBG("gps live fix acquired");
    }
  } else {
    if (_last_live_fix_state) {
      TRACKER_DBG("gps live fix lost");
    }
    _live_fix_since_millis = 0;
  }
  _last_live_fix_state = gps_live_fix;
}

uint32_t TrackerMesh::getLiveFixAgeSecs() const {
  if (_live_fix_since_millis == 0) {
    return 0;
  }
  return (uint32_t)((millis() - _live_fix_since_millis) / 1000UL);
}

void TrackerMesh::formatGPSStatus(char* reply, size_t reply_len) {
  GPSState gps = getGPSState();
  bool cached = hasStoredPosition();
  uint32_t age = getLiveFixAgeSecs();
  char speed_buf[16];
  char course_buf[16];
  if (gpsSpeedValid(gps.raw_speed)) {
    snprintf(speed_buf, sizeof(speed_buf), "%.1fkm/h", gpsSpeedKmh(gps.raw_speed));
  } else {
    StrHelper::strncpy(speed_buf, "n/a", sizeof(speed_buf));
  }
  if (gpsCourseValid(gps.raw_course)) {
    snprintf(course_buf, sizeof(course_buf), "%.1fdeg", gpsCourseDeg(gps.raw_course));
  } else {
    StrHelper::strncpy(course_buf, "n/a", sizeof(course_buf));
  }
  // Kept short: a remote reply holds 160 chars (min_sats/min_age/mode are in 'tracker status').
  snprintf(reply, reply_len,
    "gps: prov=%d en=%d valid=%d sats=%d age=%lus cached=%d lat=%.6f lon=%.6f alt=%.1f spd=%s dir=%s ts=%ld",
    gps.has_provider ? 1 : 0,
    gps.enabled ? 1 : 0,
    gps.valid ? 1 : 0,
    gps.sats,
    (unsigned long)age,
    cached ? 1 : 0,
    sensors.node_lat,
    sensors.node_lon,
    sensors.node_altitude,
    speed_buf,
    course_buf,
    gps.timestamp);
}

void TrackerMesh::syncRTCFromGPS(const GPSState& gps) {
  if (!gps.valid) {
    return;
  }
  if (gps.raw_lat == 0 && gps.raw_lon == 0) {
    return;
  }
  if (gps.timestamp < 1577836800L) {
    return;
  }
  uint32_t rtc_now = getRTCClock()->getCurrentTime();
  long drift = (long)gps.timestamp - (long)rtc_now;
  long abs_drift = drift >= 0 ? drift : -drift;

  const uint32_t fallback_epoch = 1715770351UL;
  bool rtc_is_fallback = (rtc_now >= (fallback_epoch - 86400UL) && rtc_now <= (fallback_epoch + 86400UL));
  bool rtc_is_invalid = (rtc_now < 1577836800UL);

  if (abs_drift <= 2) {
    return;
  }
  if (!rtc_is_fallback && !rtc_is_invalid && abs_drift > 3600) {
    TRACKER_DBG("rtc gps sync skipped: large drift=%lds rtc=%lu gps=%ld",
      drift,
      (unsigned long)rtc_now,
      gps.timestamp);
    return;
  }
  if (drift < -2) {
    TRACKER_DBG("rtc gps sync skipped: backward/stale gps_ts=%ld rtc=%lu drift=%lds",
      gps.timestamp,
      (unsigned long)rtc_now,
      drift);
    return;
  }

  if (drift > 2) {
    getRTCClock()->setCurrentTime((uint32_t)gps.timestamp);
    TRACKER_DBG("rtc synced from gps: gps_ts=%ld rtc_prev=%lu drift=%lds",
      gps.timestamp,
      (unsigned long)rtc_now,
      drift);
  }
}

File TrackerMesh::openConfigForRead() {
#if defined(NRF52_PLATFORM) || defined(STM32_PLATFORM)
  return _cfg_fs->open(TRACKER_CONFIG_PATH, FILE_O_READ);
#elif defined(RP2040_PLATFORM)
  return _cfg_fs->open(TRACKER_CONFIG_PATH, "r");
#else
  return _cfg_fs->open(TRACKER_CONFIG_PATH, "r", false);
#endif
}

File TrackerMesh::openConfigForWrite() {
#if defined(NRF52_PLATFORM) || defined(STM32_PLATFORM)
  return _cfg_fs->open(TRACKER_CONFIG_PATH, FILE_O_WRITE);
#elif defined(RP2040_PLATFORM)
  return _cfg_fs->open(TRACKER_CONFIG_PATH, "w");
#else
  return _cfg_fs->open(TRACKER_CONFIG_PATH, "w", true);
#endif
}

bool TrackerMesh::persistTrackerConfig() {
  if (_cfg_fs == NULL) {
    return false;
  }

  TrackerConfigV3 file_v3;
  memset(&file_v3, 0, sizeof(file_v3));
  TrackerConfigV2& file_cfg = file_v3.v2;
  TrackerConfigV1& cfg = file_cfg.v1;
  file_cfg.ignore_external_power = _ignore_external_power ? 1 : 0;
  StrHelper::strncpy(file_v3.group_region, _group_region, sizeof(file_v3.group_region));
  cfg.magic = TRACKER_CONFIG_MAGIC;
  cfg.version = TRACKER_CONFIG_VERSION;
  cfg.interval_secs = _interval_secs;
  cfg.gps_timeout_secs = _gps_timeout_secs;
  cfg.reserved = _min_live_fix_age_secs;
  cfg.sleep_enabled = _sleep_enabled ? 1 : 0;
  cfg.group_psk_is_default = _group_psk_is_default ? 1 : 0;
  cfg.reserved2[0] = _require_live_fix ? 1 : 2;
  cfg.reserved2[1] = _min_sats;
  StrHelper::strncpy(cfg.group_name, _group_name, sizeof(cfg.group_name));
  StrHelper::strncpy(cfg.group_psk, _group_psk, sizeof(cfg.group_psk));

  _cfg_fs->remove(TRACKER_CONFIG_PATH);
  File file = openConfigForWrite();
  if (!file) {
    TRACKER_DBG("config save failed: open write");
    return false;
  }

  size_t written = file.write((const uint8_t*)&file_v3, sizeof(file_v3));
  file.close();
  if (written != sizeof(file_v3)) {
    TRACKER_DBG("config save failed: short write (%u/%u)", (unsigned)written, (unsigned)sizeof(file_v3));
    return false;
  }

  TRACKER_DBG("config saved");
  return true;
}

bool TrackerMesh::loadTrackerConfig() {
  if (_cfg_fs == NULL) {
    return false;
  }

  File file = openConfigForRead();
  if (!file) {
    TRACKER_DBG("config load: no saved config");
    return false;
  }

  TrackerConfigV3 file_v3;
  memset(&file_v3, 0, sizeof(file_v3));
  size_t read_len = file.read((uint8_t*)&file_v3, sizeof(file_v3));
  file.close();
  TrackerConfigV2& file_cfg = file_v3.v2;
  TrackerConfigV1& cfg = file_cfg.v1;
  if (read_len < sizeof(TrackerConfigV1)) {
    TRACKER_DBG("config load ignored: size mismatch (%u/%u)", (unsigned)read_len, (unsigned)sizeof(TrackerConfigV1));
    return false;
  }

  if (cfg.magic != TRACKER_CONFIG_MAGIC || cfg.version < 1 || cfg.version > TRACKER_CONFIG_VERSION) {
    TRACKER_DBG("config load ignored: bad header");
    return false;
  }
  if (cfg.version >= 2 && read_len < sizeof(TrackerConfigV2)) {
    TRACKER_DBG("config load ignored: truncated v2 file (%u/%u)", (unsigned)read_len, (unsigned)sizeof(TrackerConfigV2));
    return false;
  }
  if (cfg.version >= 3 && read_len < sizeof(TrackerConfigV3)) {
    TRACKER_DBG("config load ignored: truncated v3 file (%u/%u)", (unsigned)read_len, (unsigned)sizeof(TrackerConfigV3));
    return false;
  }

  // fields added after V1: defaults when the file predates them
  _ignore_external_power = (cfg.version >= 2) ? (file_cfg.ignore_external_power != 0) : false;
  if (cfg.version >= 3) {
    StrHelper::strncpy(_group_region, file_v3.group_region, sizeof(_group_region));
  }

  if (cfg.interval_secs >= 30 && cfg.interval_secs <= 86400) {
    _interval_secs = cfg.interval_secs;
  }
  if (cfg.gps_timeout_secs >= 30 && cfg.gps_timeout_secs <= TRACKER_GPS_TIMEOUT_MAX_SECS) {
    _gps_timeout_secs = cfg.gps_timeout_secs;
  }
  if (cfg.reserved <= 3600) {
    _min_live_fix_age_secs = cfg.reserved;
  } else {
    _min_live_fix_age_secs = TRACKER_DEFAULT_MIN_FIX_AGE_SECS;
  }
  _sleep_enabled = (cfg.sleep_enabled != 0);
  _group_psk_is_default = (cfg.group_psk_is_default != 0);
  if (cfg.reserved2[0] == 2) {
    _require_live_fix = false;
  } else if (cfg.reserved2[0] == 1) {
    _require_live_fix = true;
  } else {
    _require_live_fix = (TRACKER_DEFAULT_REQUIRE_LIVE_FIX == 1);
  }
  if (cfg.reserved2[1] <= 30) {
    _min_sats = cfg.reserved2[1];
  } else {
    _min_sats = TRACKER_DEFAULT_MIN_SATS;
  }
  StrHelper::strncpy(_group_name, cfg.group_name, sizeof(_group_name));
  // A key that was never customised is not taken from the file: the build default set up by
  // the constructor applies (none, unless given at build time). Files written by older
  // builds hold the Public key there.
  if (!_group_psk_is_default) {
    char stored_psk[GROUP_PSK_SIZE];
    char normalized_b64[GROUP_PSK_SIZE];
    StrHelper::strncpy(stored_psk, cfg.group_psk, sizeof(stored_psk));
    if (configureGroupChannel(stored_psk, normalized_b64, sizeof(normalized_b64))) {
      StrHelper::strncpy(_group_psk, normalized_b64, sizeof(_group_psk));
    } else {
      // unusable stored key (corrupt, or Public): no channel, no reports
      memset(&_group_channel, 0, sizeof(_group_channel));
      _group_psk[0] = 0;
      _group_ready = false;
    }
  }

  TRACKER_DBG("config loaded: interval=%lus timeout=%lus sleep=%s fix=%s min_sats=%u group=%s region=%s",
    (unsigned long)_interval_secs,
    (unsigned long)_gps_timeout_secs,
    _sleep_enabled ? "on" : "off",
    _require_live_fix ? "live" : "cached",
    (unsigned)_min_sats,
    _group_name,
    groupRegionLabel());
  return true;
}

bool TrackerMesh::hasStoredPosition() const {
  const double lat = sensors.node_lat;
  const double lon = sensors.node_lon;
  return lat >= -90.0 && lat <= 90.0 &&
         lon >= -180.0 && lon <= 180.0 &&
         !(lat == 0.0 && lon == 0.0);
}

int TrackerMesh::hexNibble(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return 10 + (c - 'a');
  if (c >= 'A' && c <= 'F') return 10 + (c - 'A');
  return -1;
}

bool TrackerMesh::isHexString(const char* s, size_t n) {
  if (!s || (n != 32 && n != 64)) {
    return false;
  }
  for (size_t i = 0; i < n; i++) {
    if (hexNibble(s[i]) < 0) {
      return false;
    }
  }
  return true;
}

bool TrackerMesh::hexToBytes(const char* s, size_t n, uint8_t* out) {
  if (!isHexString(s, n)) {
    return false;
  }
  for (size_t i = 0; i < n; i += 2) {
    int hi = hexNibble(s[i]);
    int lo = hexNibble(s[i + 1]);
    out[i / 2] = (uint8_t)((hi << 4) | lo);
  }
  return true;
}

bool TrackerMesh::decodeGroupSecret(const char* input, uint8_t* out_secret, int& out_len, char* canonical_b64, size_t canonical_b64_len) {
  if (!input || !input[0]) {
    return false;
  }

  // out_secret holds 32 bytes: a key is 16 or 32 bytes, nothing else is accepted.
  size_t in_len = strlen(input);

  if (isHexString(input, in_len)) {   // 32 or 64 hex digits
    if (!hexToBytes(input, in_len, out_secret)) {
      return false;
    }
    out_len = (int)(in_len / 2);
  } else {
    // base64 of a 16/32-byte key (24/44 chars), or of its hex text (44/88 chars).
    // Check the size before decoding: decode_base64() does not bound its output.
    uint8_t decoded[66];
    if (in_len > 88 || decode_base64_length((unsigned char*)input, in_len) > sizeof(decoded)) {
      return false;
    }
    int decoded_len = decode_base64((unsigned char*)input, in_len, decoded);

    if ((decoded_len == 32 || decoded_len == 64) && isHexString((const char*)decoded, decoded_len)) {
      if (!hexToBytes((const char*)decoded, decoded_len, out_secret)) {
        return false;
      }
      out_len = decoded_len / 2;
    } else if (decoded_len == 16 || decoded_len == 32) {
      memcpy(out_secret, decoded, decoded_len);
      out_len = decoded_len;
    } else {
      return false;   // includes a raw 64-byte value, which would not fit the secret
    }
  }

  if (canonical_b64 && canonical_b64_len > 0) {
    int enc_len = encode_base64_length(out_len);
    if (enc_len <= 0 || (size_t)(enc_len + 1) > canonical_b64_len) {
      return false;
    }
    encode_base64(out_secret, out_len, (unsigned char*)canonical_b64);
    canonical_b64[enc_len] = 0;
  }

  return true;
}

bool TrackerMesh::isPublicChannelSecret(const uint8_t* secret, int len) {
  // the well-known key of the "Public" channel (izOH6cXN6mrJ5e26oRXNcg==)
  static const uint8_t public_key[16] = {
    0x8b, 0x33, 0x87, 0xe9, 0xc5, 0xcd, 0xea, 0x6a, 0xc9, 0xe5, 0xed, 0xba, 0xa1, 0x15, 0xcd, 0x72
  };
  if (len != 16 && len != 32) {
    return false;
  }
  if (memcmp(secret, public_key, 16) != 0) {
    return false;
  }
  for (int i = 16; i < len; i++) {   // 32-byte form: Public key padded with zeroes
    if (secret[i] != 0) {
      return false;
    }
  }
  return true;
}

// Sets the report channel from a key. On failure the current channel is left as it was.
// This is the only place that makes the channel ready: without a valid private key
// (none set, bad key, or the Public key) the tracker sends nothing.
bool TrackerMesh::configureGroupChannel(const char* key_input, char* canonical_b64, size_t canonical_b64_len) {
  uint8_t secret[sizeof(_group_channel.secret)];
  memset(secret, 0, sizeof(secret));

  int len = 0;
  if (!decodeGroupSecret(key_input, secret, len, canonical_b64, canonical_b64_len)) {
    TRACKER_DBG("group channel config failed: no key or invalid key");
    return false;
  }
  if (isPublicChannelSecret(secret, len)) {
    TRACKER_DBG("group channel config refused: Public channel key");
    return false;
  }

  memcpy(_group_channel.secret, secret, sizeof(_group_channel.secret));
  mesh::Utils::sha256(_group_channel.hash, sizeof(_group_channel.hash), _group_channel.secret, len);
  _group_ready = true;
  TRACKER_DBG("group channel configured (secret_len=%d)", len);
  return true;
}

// Flood scope of the reports for a 'tracker group.region' value: "" = the node's
// 'region default', "*" = unscoped (null key), a region of the node's map by name, else a
// hashtag region, whose key depends only on its name. False when the region cannot be used
// (unknown private region, or one without a key): the report is then dropped rather than
// flooded outside the region that was asked for.
bool TrackerMesh::resolveGroupScope(const char* region, TransportKey& dest) {
  memset(dest.key, 0, sizeof(dest.key));
  if (region[0] == 0) {
    dest = getDefaultScope();
    return true;
  }
  if (strcmp(region, "*") == 0) {
    return true;
  }

  RegionEntry* r = getRegionMap().findByName(region);
  if (r && !r->isWildcard()) {
    return getRegionMap().getTransportKeysFor(*r, &dest, 1) > 0 && !dest.isNull();
  }
  if (region[0] == '$') {
    return false;
  }

  char tag[GROUP_REGION_SIZE + 1];
  snprintf(tag, sizeof(tag), "#%s", region[0] == '#' ? &region[1] : region);
  SHA256 sha;
  sha.update(tag, strlen(tag));
  sha.finalize(dest.key, sizeof(dest.key));
  return true;
}

const char* TrackerMesh::groupRegionLabel() const {
  return _group_region[0] ? _group_region : "default";
}

void TrackerMesh::sendTrackerFixJson(float lat, float lon, float alt, int sats, bool speed_ok, float speed_kmh, bool course_ok, float course_deg, bool cached, uint32_t cached_age_secs, uint32_t fix_secs) {
  char sats_txt[12];
  char speed_txt[16];
  char course_txt[16];
  char batt_txt[12];

  if (sats >= 0) {
    snprintf(sats_txt, sizeof(sats_txt), "%d", sats);
  } else {
    StrHelper::strncpy(sats_txt, "null", sizeof(sats_txt));
  }

  if (speed_ok) {
    snprintf(speed_txt, sizeof(speed_txt), "%.1f", speed_kmh);
  } else {
    StrHelper::strncpy(speed_txt, "null", sizeof(speed_txt));
  }

  if (course_ok) {
    snprintf(course_txt, sizeof(course_txt), "%.1f", course_deg);
  } else {
    StrHelper::strncpy(course_txt, "null", sizeof(course_txt));
  }

  const uint16_t batt_mv = board.getBattMilliVolts();
  int batt_pct = batt_mv > 0 ? batteryPercentFromMilliVolts(batt_mv) : -1;
  if (batt_pct >= 0) {
    snprintf(batt_txt, sizeof(batt_txt), "%d", batt_pct);
  } else {
    StrHelper::strncpy(batt_txt, "null", sizeof(batt_txt));
  }

  char extras_json[64];
  trackerBuildEnvExtrasJson(extras_json, sizeof(extras_json));

  char text[TRACKER_GROUP_TEXT_BUFFER];
  // Second pass drops the optional sensor extras if the report would not fit in one packet.
  for (int pass = 0; pass < 2; pass++) {
    const char* extras = (pass == 0) ? extras_json : "";
    if (cached) {
      // Not a fix from this cycle: say so explicitly. sat/spd/dir are unknown and left out
      // to keep room for the marker; "age" is seconds since that fix, when known.
      char age_txt[24];
      age_txt[0] = 0;
      if (cached_age_secs != UINT32_MAX) {
        snprintf(age_txt, sizeof(age_txt), ",\"age\":%lu", (unsigned long)cached_age_secs);
      }
      snprintf(text, sizeof(text),
        "{\"lat\":%.6f,\"lon\":%.6f,\"alt\":%.1f,\"fix\":\"cached\"%s,\"fix_s\":%lu,\"bat\":%s%s}",
        lat,
        lon,
        alt,
        age_txt,
        (unsigned long)fix_secs,
        batt_txt,
        extras);
    } else {
      snprintf(text, sizeof(text),
        "{\"lat\":%.6f,\"lon\":%.6f,\"alt\":%.1f,\"sat\":%s,\"spd\":%s,\"dir\":%s,\"fix_s\":%lu,\"bat\":%s%s}",
        lat,
        lon,
        alt,
        sats_txt,
        speed_txt,
        course_txt,
        (unsigned long)fix_secs,
        batt_txt,
        extras);
    }
    if (groupTextFits(text)) {
      break;
    }
  }
  sendGroupText(text);
}

void TrackerMesh::sendTrackerEventJson(const char* event_name, const char* reason) {
  char batt_txt[12];
  const uint16_t batt_mv = board.getBattMilliVolts();
  int batt_pct = batt_mv > 0 ? batteryPercentFromMilliVolts(batt_mv) : -1;
  if (batt_pct >= 0) {
    snprintf(batt_txt, sizeof(batt_txt), "%d", batt_pct);
  } else {
    StrHelper::strncpy(batt_txt, "null", sizeof(batt_txt));
  }

  char extras_json[64];
  trackerBuildEnvExtrasJson(extras_json, sizeof(extras_json));

  char text[TRACKER_GROUP_TEXT_BUFFER];
  if (reason && reason[0]) {
    snprintf(text, sizeof(text),
      "{\"event\":\"%s\",\"reason\":\"%s\",\"bat\":%s%s}",
      event_name,
      reason,
      batt_txt,
      extras_json);
  } else {
    snprintf(text, sizeof(text),
      "{\"event\":\"%s\",\"bat\":%s%s}",
      event_name,
      batt_txt,
      extras_json);
  }
  sendGroupText(text);
}

const char* TrackerMesh::groupSenderName() {
  NodePrefs* prefs = getNodePrefs();
  if (prefs && prefs->node_name[0]) {
    return prefs->node_name;
  }
  return "tracker";
}

// true if "<sender>: <text>" fits in one group datagram
bool TrackerMesh::groupTextFits(const char* text) {
  size_t total = strlen(groupSenderName()) + 2 + strlen(text);
  return total <= (size_t)TRACKER_GROUP_TEXT_MAX_LEN && total < (size_t)TRACKER_GROUP_TEXT_BUFFER;
}

void TrackerMesh::sendGroupText(const char* text) {
  if (!_group_ready) {
    TRACKER_DBG("skip group send: no private group key (set tracker group.psk ...)");
    return;
  }

  uint8_t data[5 + TRACKER_GROUP_TEXT_BUFFER];
  uint32_t timestamp = getRTCClock()->getCurrentTimeUnique();
  const char* sender_name = groupSenderName();
  NodePrefs* prefs = getNodePrefs();
  memcpy(data, &timestamp, 4);
  data[4] = 0;

  int written = snprintf((char*)&data[5], TRACKER_GROUP_TEXT_BUFFER, "%s: %s", sender_name, text);
  if (written < 0) {
    TRACKER_DBG("group text format failed");
    return;
  }
  if (written >= TRACKER_GROUP_TEXT_BUFFER) {
    TRACKER_DBG("group text truncated (%d/%u)", written, (unsigned)TRACKER_GROUP_TEXT_BUFFER);
  }
  int text_len = strlen((char*)&data[5]);
  if (text_len > TRACKER_GROUP_TEXT_MAX_LEN) {
    TRACKER_DBG("group text too long for packet (%d/%d), dropping", text_len, (int)TRACKER_GROUP_TEXT_MAX_LEN);
    if (_dropped_reports < UINT16_MAX) _dropped_reports++;   // shown by 'tracker status'
    return;
  }

  TransportKey scope;
  if (!resolveGroupScope(_group_region, scope)) {
    TRACKER_DBG("group text dropped: region '%s' unusable (unknown private region?)", _group_region);
    if (_dropped_reports < UINT16_MAX) _dropped_reports++;
    return;
  }

  auto pkt = createGroupDatagram(PAYLOAD_TYPE_GRP_TXT, _group_channel, data, 5 + text_len);
  if (pkt) {
    TRACKER_DBG("send group text (psk hash=%02X%02X%02X%02X region=%s sender=%s ts=%lu): %s",
      _group_channel.hash[0],
      _group_channel.hash[1],
      _group_channel.hash[2],
      _group_channel.hash[3],
      groupRegionLabel(),
      sender_name,
      (unsigned long)timestamp,
      (char*)&data[5]);
    trackerPeripheralsNotifyTx();
    uint32_t delay_millis = 0;
    sendFloodScoped(scope, pkt, delay_millis, prefs ? prefs->path_hash_mode + 1 : 1);
  } else {
    TRACKER_DBG("group packet alloc failed");
    if (_dropped_reports < UINT16_MAX) _dropped_reports++;
  }
}

// Sleeps until the next cycle is due: a full interval after a cycle, or what is left of
// the interval when a deep sleep was interrupted by something else than the timer.
void TrackerMesh::enterTrackerSleep() {
  uint32_t secs = _interval_secs;
#if defined(ESP32)
  uint64_t now = esp_clk_rtc_time();
  if (_sleep_resume_pending && tracker_cycle_due_rtc_us > now) {
    uint64_t left_secs = (tracker_cycle_due_rtc_us - now + 999999ULL) / 1000000ULL;
    if (left_secs < secs) {
      secs = (uint32_t)left_secs;
    }
    if (secs == 0) {
      secs = 1;
    }
  } else {
    tracker_cycle_due_rtc_us = now + (uint64_t)_interval_secs * 1000000ULL;
  }
  _sleep_resume_pending = false;
#endif
  TRACKER_DBG("enter deep sleep (%lus)", (unsigned long)secs);
  enterBoardSleep(secs);
}

void TrackerMesh::scheduleNextCycle() {
  if (_sleep_enabled) {
#if defined(NRF52_PLATFORM)
    _sleep_waiting_for_queue_drain = false;
    _sleep_drain_started_millis = 0;
    _next_measure_millis = millis() + _interval_secs * 1000UL;
    TRACKER_DBG("schedule: sleep=light next in %lus", (unsigned long)_interval_secs);
#else
    uint32_t pending = _mgr->getOutboundCount(0xFFFFFFFF);
    TRACKER_DBG("schedule: sleep=on pending=%lu interval=%lus", (unsigned long)pending, (unsigned long)_interval_secs);
    if (pending == 0) {
      enterTrackerSleep();
      _sleep_waiting_for_queue_drain = false;
      _sleep_drain_started_millis = 0;
    } else {
      _sleep_waiting_for_queue_drain = true;
      _sleep_drain_started_millis = millis();
      TRACKER_DBG("sleep deferred: outbound queue not empty, recheck in %ums", (unsigned)TRACKER_SLEEP_DRAIN_RECHECK_MS);
    }
    _next_measure_millis = millis() + TRACKER_SLEEP_DRAIN_RECHECK_MS;
    TRACKER_DBG("post-sleep wake window in %ums", (unsigned)TRACKER_SLEEP_DRAIN_RECHECK_MS);
#endif
  } else {
    _sleep_waiting_for_queue_drain = false;
    _sleep_drain_started_millis = 0;
    _next_measure_millis = millis() + _interval_secs * 1000UL;
    TRACKER_DBG("schedule: sleep=off next in %lus", (unsigned long)_interval_secs);
  }
}

void TrackerMesh::handleSleepQueueDrain() {
  uint32_t pending = _mgr->getOutboundCount(0xFFFFFFFF);
  uint32_t waited_ms = (_sleep_drain_started_millis == 0) ? 0 : (uint32_t)(millis() - _sleep_drain_started_millis);
  uint32_t waited_s = waited_ms / 1000UL;
  bool force_sleep = waited_ms >= (TRACKER_SLEEP_FLUSH_TIMEOUT_SECS * 1000UL);
  if (pending == 0) {
    TRACKER_DBG("sleep queue drained after %lus", (unsigned long)waited_s);
    enterTrackerSleep();
    _sleep_waiting_for_queue_drain = false;
    _sleep_drain_started_millis = 0;
    _next_measure_millis = millis() + TRACKER_SLEEP_DRAIN_RECHECK_MS;
    TRACKER_DBG("post-sleep wake window in %ums", (unsigned)TRACKER_SLEEP_DRAIN_RECHECK_MS);
  } else if (force_sleep) {
    TRACKER_DBG("sleep force after %lus with pending=%lu", (unsigned long)waited_s, (unsigned long)pending);
    enterTrackerSleep();
    _sleep_waiting_for_queue_drain = false;
    _sleep_drain_started_millis = 0;
    _next_measure_millis = millis() + TRACKER_SLEEP_DRAIN_RECHECK_MS;
    TRACKER_DBG("post-sleep wake window in %ums", (unsigned)TRACKER_SLEEP_DRAIN_RECHECK_MS);
  } else {
    _next_measure_millis = millis() + TRACKER_SLEEP_DRAIN_RECHECK_MS;
    TRACKER_DBG("sleep wait: pending=%lu waited=%lus retry in %ums",
      (unsigned long)pending,
      (unsigned long)waited_s,
      (unsigned)TRACKER_SLEEP_DRAIN_RECHECK_MS);
  }
}

void TrackerMesh::startTrackingCycle() {
  _tracking_in_progress = true;
  _sleep_resume_pending = false;   // a cycle starts a new interval
  _tracking_started_millis = millis();
  _last_wait_log_millis = _tracking_started_millis;
  TRACKER_DBG("tracking cycle started");
#if ENV_INCLUDE_GPS == 1
  GPSState before_enable = getGPSState();
  _cycle_has_gps_snapshot = before_enable.has_provider;
  _cycle_start_gps_ts = before_enable.timestamp;
  _cycle_start_raw_lat = before_enable.raw_lat;
  _cycle_start_raw_lon = before_enable.raw_lon;
  // Warm start: ne ré-active le GPS que s'il est éteint. Évite de rejouer
  // _location->reset() (qui relance une acquisition à froid) à chaque cycle
  // quand le GPS tourne déjà en continu (cas sleep off).
  const char* gps_state = sensors.getSettingByKey("gps");
  if (!(gps_state != NULL && gps_state[0] == '1')) {
    sensors.setSettingValue("gps", "1");
    TRACKER_DBG("gps enabled request sent");
  } else {
    TRACKER_DBG("gps already on, warm start (no reset)");
  }
#endif
}

void TrackerMesh::completeTrackingCycle() {
#if ENV_INCLUDE_GPS == 1
  if (_sleep_enabled) {
    sensors.setSettingValue("gps", "0");
    TRACKER_DBG("gps disabled for sleep");
  }
#endif
  _cycle_has_gps_snapshot = false;
  _cycle_start_gps_ts = LONG_MIN;
  _cycle_start_raw_lat = LONG_MIN;
  _cycle_start_raw_lon = LONG_MIN;
  _tracking_in_progress = false;
  TRACKER_DBG("tracking cycle complete");
  scheduleNextCycle();
}

void TrackerMesh::pollTrackingCycle() {
#if ENV_INCLUDE_GPS == 1
  GPSState gps = getGPSState();
  bool gps_live_fix = gps.valid;
  bool live_coords_ok = !(gps.raw_lat == 0 && gps.raw_lon == 0);
  bool gps_live_with_coords = gps_live_fix && live_coords_ok;
  // A position only counts for this cycle if it was obtained during this cycle.
  // Providers report the coordinates of their last stored fix, and isValid() can already be
  // true (e.g. on a valid RMC, before a GGA with satellites refreshes that fix): so "valid"
  // alone does not mean the coordinates are new. The fix time is what tells.
  bool gps_fresh_for_cycle = true;
  if (gps.has_last_fix) {
    gps_fresh_for_cycle = (int32_t)(gps.last_fix_at - _tracking_started_millis) >= 0;
  } else if (_cycle_has_gps_snapshot) {
    gps_fresh_for_cycle =
      (gps.timestamp != _cycle_start_gps_ts) ||
      (gps.raw_lat != _cycle_start_raw_lat) ||
      (gps.raw_lon != _cycle_start_raw_lon);
  }
  updateLiveFixState(gps_live_with_coords && gps_fresh_for_cycle);
  uint32_t live_age_secs = getLiveFixAgeSecs();
  bool sats_ok = (_min_sats == 0) || (gps_live_with_coords && gps.sats >= (int)_min_sats);
  bool age_ok = (_min_live_fix_age_secs == 0) || (gps_live_with_coords && live_age_secs >= _min_live_fix_age_secs);
  bool gps_live_accepted = gps_live_with_coords && gps_fresh_for_cycle && sats_ok && age_ok;
  if (gps_live_accepted) {
    uint32_t fix_elapsed_s = (uint32_t)((millis() - _tracking_started_millis) / 1000UL);
    float lat = (float)gps.raw_lat / 1000000.0f;
    float lon = (float)gps.raw_lon / 1000000.0f;
    float alt = (float)gps.raw_alt / 1000.0f;
    bool speed_ok = gpsSpeedValid(gps.raw_speed);
    bool course_ok = gpsCourseValid(gps.raw_course);
    float speed_kmh = speed_ok ? gpsSpeedKmh(gps.raw_speed) : 0.0f;
    float course_deg = course_ok ? gpsCourseDeg(gps.raw_course) : 0.0f;

    TRACKER_DBG("gps position ready (live fix): lat=%.6f lon=%.6f sats=%d",
      lat,
      lon,
      gps.sats);
    syncRTCFromGPS(gps);
    sendTrackerFixJson(
      lat,
      lon,
      alt,
      gps.sats,
      speed_ok,
      speed_kmh,
      course_ok,
      course_deg,
      false,
      0,
      fix_elapsed_s);
    completeTrackingCycle();
    return;
  }

  const unsigned long timeout_millis = _gps_timeout_secs * 1000UL;
  if (_last_wait_log_millis == 0 || (uint32_t)(millis() - _last_wait_log_millis) >= 5000UL) {
    _last_wait_log_millis = millis();
    char reason[64];
    reason[0] = 0;
    if (!gps.has_provider) {
      StrHelper::strncpy(reason, "no-provider", sizeof(reason));
    } else if (!gps.enabled) {
      StrHelper::strncpy(reason, "disabled", sizeof(reason));
    } else if (!gps_live_fix) {
      StrHelper::strncpy(reason, "no-fix", sizeof(reason));
    } else if (!live_coords_ok) {
      StrHelper::strncpy(reason, "zero-coords", sizeof(reason));
    } else if (!gps_fresh_for_cycle) {
      StrHelper::strncpy(reason, "stale-cycle-fix", sizeof(reason));
    } else if (!sats_ok) {
      StrHelper::strncpy(reason, "low-sats", sizeof(reason));
    } else if (!age_ok) {
      StrHelper::strncpy(reason, "fix-too-young", sizeof(reason));
    } else {
      StrHelper::strncpy(reason, "unknown", sizeof(reason));
    }
    TRACKER_DBG("waiting gps fix... elapsed=%lus timeout=%lus reason=%s enabled=%d valid=%d fresh=%d cached=%d sats=%d raw_lat=%ld raw_lon=%ld ts=%ld start_ts=%ld min=%u age=%lus min_age=%us mode=%s",
      (unsigned long)((millis() - _tracking_started_millis) / 1000UL),
      (unsigned long)_gps_timeout_secs,
      reason,
      gps.enabled ? 1 : 0,
      gps_live_fix ? 1 : 0,
      gps_fresh_for_cycle ? 1 : 0,
      hasStoredPosition() ? 1 : 0,
      gps.sats,
      gps.raw_lat,
      gps.raw_lon,
      gps.timestamp,
      _cycle_start_gps_ts,
      (unsigned)_min_sats,
      (unsigned long)live_age_secs,
      (unsigned)_min_live_fix_age_secs,
      _require_live_fix ? "live" : "cached");
  }
  if (millisHasNowPassed(_tracking_started_millis + timeout_millis)) {
    if (!_require_live_fix && hasStoredPosition()) {
      // 'cached' mode: no fix during this cycle, fall back to the last known position
      // and flag it as such, with its age when the provider knows it.
      uint32_t cached_age_secs = UINT32_MAX;
      if (gps.has_last_fix) {
        cached_age_secs = (uint32_t)(millis() - gps.last_fix_at) / 1000UL;
      }
      TRACKER_DBG("gps timeout: sending cached position lat=%.6f lon=%.6f age=%lds",
        sensors.node_lat,
        sensors.node_lon,
        cached_age_secs == UINT32_MAX ? -1L : (long)cached_age_secs);
      sendTrackerFixJson(
        sensors.node_lat,
        sensors.node_lon,
        sensors.node_altitude,
        -1,
        false,
        0.0f,
        false,
        0.0f,
        true,
        cached_age_secs,
        (uint32_t)((millis() - _tracking_started_millis) / 1000UL));
    } else {
      sendTrackerEventJson("timeout", "no_qualified_fix");
    }
    completeTrackingCycle();
    return;
  }
#else
  sendTrackerEventJson("gps_unavailable", "build_without_gps");
  completeTrackingCycle();
#endif
}
