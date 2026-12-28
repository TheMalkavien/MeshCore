# simple_tracker

`simple_tracker` is a GPS tracker node example built on top of `SensorMesh`.
It is intended for boards with integrated GPS such as Heltec Wireless Tracker devices.

## Behavior

1. Wake periodically (`tracker interval <seconds>`).
2. Try to acquire a GPS fix for up to `tracker timeout` seconds (max 180).
3. Send one GPS report as encrypted group text containing a JSON payload on a configured group channel (`tracker group.psk ...`).
4. Sleep between cycles when enabled (`tracker sleep on`).

If sleep is disabled (`tracker sleep off`), the node stays awake between measurements to
reduce GPS time-to-fix.

Tracker payload format (compact JSON):

`{"lat":..,"lon":..,"alt":..,"sat":..,"spd":..,"dir":..,"fix_s":..,"bat":..}`

A position is only reported as above when the fix was obtained during the current cycle.
In `tracker fix cached` mode, if no fix is obtained before the timeout, the last known
position is sent instead and flagged (`age` = seconds since that fix, when known):

`{"lat":..,"lon":..,"alt":..,"fix":"cached","age":..,"fix_s":..,"bat":..}`

## Report channel

There is no default channel. Until a private group key is set with `tracker group.psk <key>`
(16 or 32 bytes, base64 or hex), the tracker sends no report; `tracker status` then shows
`tx=OFF(no key)` and a notice is printed on the serial console at boot. The key of the
well-known Public channel is refused. A key can also be given at build time with
`-D TRACKER_DEFAULT_GROUP_PSK='"<key>"'`.

### Region

Reports are flooded in the region (flood scope) set with `tracker group.region`:

- `default` (the default): the node's own `region default`; unscoped if it has none
- `*`: always unscoped
- `name` or `#name`: a hashtag region (its key only depends on its name, the node does not need to know it)
- `$name`: a private region, which must already be in the node's region map with its key

If a private region later disappears from the map, reports are dropped (counted in `drop=`)
rather than sent outside it. Build-time default: `-D TRACKER_DEFAULT_GROUP_REGION='"name"'`.

## Custom commands

- `tracker` or `tracker status`
- `tracker interval <30-86400>`
- `tracker timeout <30-180>`
- `tracker group`
- `tracker group.name <name>`
- `tracker group.psk <base64-psk>`
- `tracker group.region <name|#name|$name|*|default>`
- `tracker sleep on|off`
- `tracker extpower`
- `tracker extpower ignore on|off`
- `tracker now` (or `tracker send`)

## Build target

- `Heltec_Wireless_Tracker_tracker`
