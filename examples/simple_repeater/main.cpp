#include <Arduino.h>   // needed for PlatformIO
#include <Mesh.h>
#ifdef MLK_PIN_SERIAL_RX
// Boards that route the repeater console to a UART instead of USB CDC.
#define Serial Serial2
#endif
#include "MyMesh.h"

#if defined(MLK_DUAL_OTA)
#include "dual_ota/dual_ota_format.h"
#endif

#ifdef ETHERNET_ENABLED
  #define ETHERNET_CLI_BANNER "MeshCore Repeater CLI"
  #include <helpers/nrf52/EthernetCLI.h>
#endif

#if defined(EVENT_DRIVEN_LOOP) && defined(ESP32) && defined(ESP_PLATFORM)
  #include <helpers/esp32/ESP32EventLoop.h>
  #ifndef EVENT_LOOP_IDLE_MAX_MS
    #define EVENT_LOOP_IDLE_MAX_MS 500   // cap for UI/sensor housekeeping; LoRa DIO1 and the button wake the loop at once
  #endif
#endif

#if defined(DISABLE_SERIAL_CONSOLE)
  // No serial console in this build: the CLI code below talks to a stream that
  // is never opened, reads nothing and drops what is printed.
  class NullConsole : public Stream {
  public:
    void begin(unsigned long) { }
    int available() override { return 0; }
    int read() override { return -1; }
    int peek() override { return -1; }
    void flush() override { }
    size_t write(uint8_t) override { return 1; }
  };
  static NullConsole null_console;
  #define Serial null_console
#endif

StdRNG fast_rng;
SimpleMeshTables tables;

MyMesh the_mesh(board, radio_driver, *new ArduinoMillis(), fast_rng, rtc_clock, tables);

void halt() {
  while (1) ;
}

static char command[160];
#ifdef ETHERNET_ENABLED
static char ethernet_command[160];
#endif

// Suppress the echo of a command that is about to detach USB: printing to a
// detached CDC endpoint blocks until it times out.
static bool isUsbOffCommand(const char *cmd) {
  while (*cmd == ' ') cmd++;
  if (strlen(cmd) > 3 && cmd[2] == '|') cmd += 3;   // optional 'xx|' CLI prefix
  while (*cmd == ' ') cmd++;
  return strcmp(cmd, "usb off") == 0;
}

// For power saving
#if defined(RP2040_PLATFORM)
static uint32_t lastIdleProfileCheckMs = 0;
static uint32_t idleProfileCheckIntervalMs = 60000;
#else
unsigned long POWERSAVING_FIRSTSLEEP_SECS = 120; // The first sleep (if enabled) from boot
#endif

#if defined(PIN_USER_BTN) && defined(_SEEED_SENSECAP_SOLAR_H_)
static unsigned long userBtnDownAt = 0;
#define USER_BTN_HOLD_OFF_MILLIS 1500
#endif

void setup() {
#ifndef MLK_PIN_SERIAL_RX
  Serial.begin(115200);
  delay(1000);
#endif

  board.begin();
#if defined(EVENT_DRIVEN_LOOP) && defined(ESP32) && defined(ESP_PLATFORM)
  esp32_event_loop::disableUSBSerialJTAG();   // no-op unless DISABLE_SERIAL_CONSOLE; independent of Serial (UART0 here)
#endif

#ifdef MLK_PIN_SERIAL_RX
  // Console bridged to the companion ESP32 over UART1 (Serial2). Two constraints:
  //  - baud MUST match the ESP32 serial bridge (RP2040_SERIAL_BAUD = 921600 in
  //    the RP2040_WIFI_BLE_OTA firmware), which is also the serial-bootloader
  //    link speed;
  //  - Serial2 is clocked by clk_peri (= clk_sys), so begin() MUST run AFTER
  //    board.begin() has applied the 48 MHz active profile. Initialising it at
  //    the ~125 MHz boot clock bakes a wrong divisor and corrupts the baud.
  Serial.setRX(MLK_PIN_SERIAL_RX);
  Serial.setTX(MLK_PIN_SERIAL_TX);
  Serial.begin(921600);
  delay(1000);
#endif

#ifdef HAS_EXTERNAL_WATCHDOG
  external_watchdog.begin();
#endif

#if defined(MESH_DEBUG) && defined(NRF52_PLATFORM)
  // give some extra time for serial to settle so
  // boot debug messages can be seen on terminal
  delay(5000);
#endif

#ifdef DISPLAY_CLASS
  if (display.begin()) {
    display.startFrame();
    display.setCursor(0, 0);
    display.print("Please wait...");
    display.endFrame();
  }
#endif

  if (!radio_init()) {
    MESH_DEBUG_PRINTLN("Radio init failed!");
#if defined(ESP_PLATFORM) && defined(MESH_LORA_OTA)
    // An image that just came in over the mesh and cannot start its radio goes
    // back to the previous one instead of halting (returns if it is not such an image).
    ESP32OTARollback::radioInitFailed();
#endif
    halt();
  }

  fast_rng.begin(radio_driver.getRngSeed());

  FILESYSTEM* fs;
#if defined(NRF52_PLATFORM) || defined(STM32_PLATFORM)
  InternalFS.begin();
  fs = &InternalFS;
  IdentityStore store(InternalFS, "");
#elif defined(ESP32)
  SPIFFS.begin(true);
  fs = &SPIFFS;
  IdentityStore store(SPIFFS, "/identity");
#elif defined(RP2040_PLATFORM)
  LittleFS.begin();
#if defined(MLK_DUAL_OTA)
  // The dual-OTA shim (LFS_READONLY) no longer erases the applied LoRa command;
  // it detects "already applied" by CRC and leaves the files for the app to
  // clean up. Remove them here, through the full read/write LittleFS, so no
  // stale command record or ~app-sized firmware.bin lingers across reboots.
  LittleFS.remove(MLK_DUAL_OTA_COMMAND_FILE);
  LittleFS.remove(MLK_DUAL_OTA_STAGED_FILE);
#endif
  fs = &LittleFS;
  IdentityStore store(LittleFS, "/identity");
  store.begin();
#else
  #error "need to define filesystem"
#endif
  if (!store.load("_main", the_mesh.self_id)) {
    MESH_DEBUG_PRINTLN("Generating new keypair");
    the_mesh.self_id = radio_new_identity();   // create new random identity
    int count = 0;
    while (count < 10 && (the_mesh.self_id.pub_key[0] == 0x00 || the_mesh.self_id.pub_key[0] == 0xFF)) {  // reserved id hashes
      the_mesh.self_id = radio_new_identity(); count++;
    }
    store.save("_main", the_mesh.self_id);
  }

  Serial.print("Repeater ID: ");
  mesh::Utils::printHex(Serial, the_mesh.self_id.pub_key, PUB_KEY_SIZE); Serial.println();

  command[0] = 0;
#ifdef ETHERNET_ENABLED
  ethernet_command[0] = 0;
#endif

  sensors.begin();

  the_mesh.begin(fs);

#ifdef DISPLAY_CLASS
  ui_task.begin(the_mesh.getNodePrefs(), FIRMWARE_BUILD_DATE, FIRMWARE_VERSION, "< Repeater >");
#endif

#ifdef ETHERNET_ENABLED
  ethernet_start_task();
#endif

  // send out initial zero hop Advertisement to the mesh
#if ENABLE_ADVERT_ON_BOOT == 1
  the_mesh.sendSelfAdvertisement(16000, false);
#endif

#if defined(EVENT_DRIVEN_LOOP) && defined(ESP32) && defined(ESP_PLATFORM)
  esp32_event_loop::begin();
#endif

  board.onBootComplete();
}

void loop() {
#if defined(EVENT_DRIVEN_LOOP) && defined(ESP32) && defined(ESP_PLATFORM)
  // Block here, which is the end of the previous pass: until the dispatcher's
  // next deadline, capped for the UI. The SoC light-sleeps meanwhile, the
  // receiver stays on, and DIO1 or the button resume the loop at once. The
  // powersaving_enabled sleep at the bottom does nothing in this profile
  // (ESP32Board::sleep()).
  {
    uint32_t wait_ms = the_mesh.getIdleWaitMillis();
    if (wait_ms > EVENT_LOOP_IDLE_MAX_MS) wait_ms = EVENT_LOOP_IDLE_MAX_MS;
    esp32_event_loop::waitForEvent(wait_ms);
  }
#endif

  // Handle Serial CLI
  int len = strlen(command);
  // `command` must stay NUL-terminated within its bounds. If it ever isn't,
  // strlen() above can return >= sizeof(command) and the loop below would then
  // index past the buffer, so clamp defensively.
  if (len >= (int)sizeof(command)) {
    command[0] = 0;
    len = 0;
  }
  while (Serial.available() && len < sizeof(command)-1) {
    char c = Serial.read();
    if (c != '\n') {
      command[len++] = c;
      command[len] = 0;
      Serial.print(c);
    }
    if (c == '\r') break;
  }
  if (len == sizeof(command)-1) {  // buffer full: treat as a completed line
    command[sizeof(command)-2] = '\r';  // place end-of-line marker inside the buffer
    command[sizeof(command)-1] = 0;     // keep the buffer NUL-terminated
  }

  if (len > 0 && command[len - 1] == '\r') {  // received complete line
    Serial.print('\n');
    command[len - 1] = 0;  // replace newline with C string null terminator
    bool is_usb_off = isUsbOffCommand(command);
    char reply[160];
    reply[0] = 0;
#ifdef ETHERNET_ENABLED
    if (!ethernet_handle_command(command, reply)) {
      the_mesh.handleCommand(0, command, reply);
    }
    if (reply[0]) {
      Serial.print("  -> "); Serial.println(reply);
    }
#else
    the_mesh.handleCommand(0, command, reply);  // NOTE: there is no sender_timestamp via serial!
    if (reply[0] && !(is_usb_off && memcmp(reply, "OK", 2) == 0)) {   // USB was just detached, do not block on the echo
      Serial.print("  -> "); Serial.println(reply);
    }
#endif

    command[0] = 0;  // reset command buffer
  }

  board.loop();   // let the board feed its watchdog, run periodic housekeeping

#ifdef ETHERNET_ENABLED
  ethernet_loop_maintain();
  if (ethernet_read_line(ethernet_command, sizeof(ethernet_command))) {
    char reply[160];
    reply[0] = 0;
    if (!ethernet_handle_command(ethernet_command, reply)) {
      the_mesh.setLocalReplySink(ethernet_send_reply);  // async replies (eg. 'ping') go to the TCP console
      the_mesh.handleCommand(0, ethernet_command, reply);
      the_mesh.setLocalReplySink(NULL);
    }
    ethernet_send_reply(reply);
    ethernet_command[0] = 0;
  }
#endif

#if defined(PIN_USER_BTN) && defined(_SEEED_SENSECAP_SOLAR_H_) && !defined(DISPLAY_CLASS)
  // Hold the user button to power off the SenseCAP Solar repeater.
  int btnState = digitalRead(PIN_USER_BTN);
  if (btnState == LOW) {
    if (userBtnDownAt == 0) {
      userBtnDownAt = millis();
    } else if ((unsigned long)(millis() - userBtnDownAt) >= USER_BTN_HOLD_OFF_MILLIS) {
      Serial.println("Powering off...");
      board.powerOff();  // does not return
    }
  } else {
    userBtnDownAt = 0;
  }
#endif

  the_mesh.loop();
  sensors.loop();
#ifdef DISPLAY_CLASS
  ui_task.loop();
#endif
  rtc_clock.tick();

#ifdef HAS_EXTERNAL_WATCHDOG
  external_watchdog.loop();
#endif
#if defined(RP2040_PLATFORM)
  // Check after one minute regardless of the packet queue. If the radio is
  // transmitting, wait for that send to finish. The board checks USB and OTA.
  const uint32_t now = millis();
  if (the_mesh.getNodePrefs()->powersaving_enabled &&
      now - lastIdleProfileCheckMs >= idleProfileCheckIntervalMs &&
      !the_mesh.isTransmitting()) {
    board.sleep(0);
    lastIdleProfileCheckMs = millis();
    idleProfileCheckIntervalMs = 5000;
  }
#else
  if (the_mesh.getNodePrefs()->powersaving_enabled && !the_mesh.hasPendingWork()) {
#if defined(NRF52_PLATFORM)
    board.sleep(0); // nrf ignores seconds param, sleeps whenever possible
#else
    if (the_mesh.millisHasNowPassed(POWERSAVING_FIRSTSLEEP_SECS * 1000)) { // To check if it is time to sleep
      board.sleep(30); // Sleep. Wake up after a while or when receiving a LoRa packet
    }
#endif
  }
#endif
}
