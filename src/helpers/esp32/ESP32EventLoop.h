#pragma once

#include <stdint.h>

// Event-driven main loop for ESP32 builds that use automatic light sleep
// (ESP-IDF power management + tickless idle). Compiled only with
// -D EVENT_DRIVEN_LOOP=1; without it this header declares nothing and the
// firmware keeps its free-running loop().
//
// The loop task blocks in waitForEvent() and the SoC light-sleeps meanwhile.
// It is resumed by the LoRa DIO1 interrupt, the user button, wake() (BLE
// activity) or the timeout the caller asked for.

#if defined(EVENT_DRIVEN_LOOP) && defined(ESP32) && defined(ESP_PLATFORM)

namespace esp32_event_loop {

// Disconnect the ESP32-S3 USB Serial/JTAG pads when the build has no serial
// console (DISABLE_SERIAL_CONSOLE). Call first thing in setup().
void disableUSBSerialJTAG();

// Enable DFS + automatic light sleep and register the LoRa DIO1 / button wake
// sources. Call at the end of setup(), from the task that runs loop().
void begin();

// Resume the loop task from another task (not from an ISR).
void wake();

// Block the loop task until an event or for idle_ms at most. The wait is cut
// down to LOOP_BUSY_DELAY_MS while the radio still needs the loop (transmit in
// flight, IRQ not consumed yet, noise floor calibration) and to
// EVENT_LOOP_BUTTON_MAX_MS around a button press.
void waitForEvent(uint32_t idle_ms);

}  // namespace esp32_event_loop

#endif
