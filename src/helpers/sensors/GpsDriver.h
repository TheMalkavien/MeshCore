#pragma once

#include <stdint.h>

class GpsDriver {
public:
    virtual ~GpsDriver() = default;

    virtual void begin() = 0;
    virtual void reset() = 0;
    virtual void stop() = 0;
    virtual bool isActive() const = 0;
    virtual bool hasHardwareEnableState() const { return false; }
    virtual bool isHardwareEnabled() const { return true; }
    // Returns true when the switch explicitly enables GPS in software.
    virtual bool pollGpsSwitch() { return false; }
    virtual bool detect(uint32_t timeout_ms) = 0;
    // Called right before MCU deep sleep. Boards that keep the receiver powered in
    // standby (sleep pin) override this to latch their control pins.
    virtual void prepareForDeepSleep() { stop(); }
};
