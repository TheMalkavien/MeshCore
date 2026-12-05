"""Prints the -D flag that defines FIRMWARE_BUILD_DATE for every environment.

The one definition of the fork's build date: platformio.ini runs this through a
dynamic build flag (the '!' line in [arduino_base]), so `pio run`, the IDE,
build.sh and CI all get the same value, recomputed at each run.

The value has to fit the companion protocol's 12-byte field (11 characters and
the terminator): examples/companion_radio/MyMesh.cpp strcpy()s it into the
RESP_CODE_DEVICE_INFO frame, and anything longer runs into the manufacturer
name that follows. Hence the compact date - upstream's "05-Dec-2026" already
fills the field, leaving no room for the fork marker.

The date is the day only, on purpose: the flag changes once a day, so
everything is rebuilt once a day and not at each run.
"""

import time

FIELD_SIZE = 12
MARKER = "MLK"
# Not strftime('%b'): the result must not depend on the builder's locale.
MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun",
          "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")

now = time.localtime()
value = "%02d%s%02d-%s" % (now.tm_mday, MONTHS[now.tm_mon - 1], now.tm_year % 100, MARKER)
if len(value) >= FIELD_SIZE:
    raise SystemExit("FIRMWARE_BUILD_DATE %r does not fit in %d bytes" % (value, FIELD_SIZE))

print("-DFIRMWARE_BUILD_DATE='\"%s\"'" % value)
