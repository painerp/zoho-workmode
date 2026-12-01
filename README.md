# workmode

One daemon that is the only Zoho client on the machine. It polls the Zoho Cliq check-in state, the Cliq
presence and the Zoho People attendance, opens and closes a dedicated LibreWolf work profile, and sends desktop
notifications for changes made elsewhere (phone, web). Bars, keybinds and scripts read its state over a Unix
socket instead of calling Zoho themselves, so the Zoho rate limits are spent once.

```
workmode daemon --config <path>        # the daemon (systemd user service)
workmode status [--json]               # current state
workmode start | stop                  # check in + open the work browser / check out + close it
workmode presence <code>               # available, busy, away, dnd, invisible
workmode browser open|focus|close
workmode refresh                       # poll Zoho now
workmode watch                         # state as JSON lines, now and on every change
workmode auth --region eu --client-id ID <grant-code>
workmode raw <me|status|statuses|attendance> --config <path>
workmode raw report <YYYY-MM-DD> <YYYY-MM-DD> --config <path>
```

Commands exit 0 on success and 1 with the message on stderr otherwise. `raw` prints the raw JSON of one read
call without the daemon, for checking response shapes; it never writes. `raw attendance` is today's entries,
`raw report` your attendance report for a date range (it asks `me` for your email first).

**Attendance writes are off by default** (`attendance_writes = false`): `start`/`stop` then only open/close the
browser and the daemon refuses to check in or out. Every changed time interval in Zoho People emails your
manager, so turn it on only once a read-only check (`status`, `raw`) looks right.

## Setup

1. In the API console of your region (<https://api-console.zoho.eu>), create a **Self Client** and note the
   client id and secret.
2. In the Self Client, **Generate Code** with scope
   `ZohoCliq.Profile.READ,ZohoCliq.Profile.UPDATE,ZohoCliq.Profile.CREATE,ZohoPeople.forms.READ,ZohoPeople.employee.READ,ZohoPeople.attendance.READ,ZohoPeople.attendance.UPDATE`
   and a duration of 10 minutes.
3. Exchange the code within those 10 minutes; the client secret is read from stdin, not from the command line:
   ```
   workmode auth --region eu --client-id 1000.XXXX 1000.grantcode...
   ```
   It prints `refresh_token = "..."`. The refresh token does not expire (Zoho allows 20 per user).
4. Put the three values into the credentials file (TOML, readable only by you, e.g. an agenix secret):
   ```toml
   client_id = "1000.XXXX"
   client_secret = "..."
   refresh_token = "1000...."
   ```

## Config

TOML; every key except `profile_dir` and `credentials_file` has a default. Unknown keys are rejected.

```toml
region = "eu"                     # default "eu"; Zoho hosts accounts/cliq/people.zoho.<region>
daily_hours = 8.0                 # default 8.0
weekly_hours = 40.0               # default 40.0
workdays = ["mon","tue","wed","thu","fri"]   # default Mon–Fri
start_pages = ["https://cliq.zoho.eu"]       # default this; opened only on the profile's first start
poll_interval = 60                # seconds, default 60, minimum 30
profile_dir = "/home/u/.librewolf/workmode"
browser = "librewolf"             # default "librewolf"
credentials_file = "/run/agenix/workmode-credentials"
attendance_writes = false         # default false

[presence_messages]               # optional; the text of each Cliq status, defaults below
available = "Verfügbar"
busy = "Bei der Arbeit"
away = "Abwesend"
dnd = "Nicht stören"
invisible = "Unsichtbar"
```

`presence <code>` sets the saved Cliq status whose text is `presence_messages[code]` (saved statuses carry no
code); if there is none, it creates it once. Only the five codes are allowed as keys; missing ones keep their
default. The other way round, the state's `presence.code` is the code whose text matches Zoho's current status
text, because Zoho's own `code` is unreliable for saved statuses (the green "Verfügbar" comes as `busy`); an
unconfigured text keeps Zoho's code. `presence.message` is Zoho's text as sent.

The daemon polls check-in state and presence every `poll_interval`, attendance every 15 minutes, after every
check-in/out and on startup, and once right after every command. Today's hours come from People's attendance
entries (no date, your own data), the week's earlier days from one attendance report per day. After an HTTP 429
or People's "threshold limit exceeded" (code 7209) the endpoint is not called again until its lock ends (5 min;
10 min for check-in/out and today's entries).

The access token is cached in `$XDG_RUNTIME_DIR/workmode/token.json` (0600) and shared by the daemon and `raw`,
because Zoho allows only a few token refreshes in a row: when it answers "too many requests", the daemon stops
asking for 10 minutes and shows `rate_limited` ("Zoho blocks token refreshes until HH:MM").

The work browser runs as its own transient systemd unit (`systemd-run --user`) with the app id
`workmode-browser`, so it survives daemon restarts and can be found in `hyprctl clients`. Its `user.js` keeps
cookies and history and restores the last session. Closing it closes its windows through Hyprland (a normal quit
that saves the session), falling back to SIGTERM.

## Socket protocol

`$XDG_RUNTIME_DIR/workmode.sock`, mode 0600, one JSON object per line.

Requests: `{"cmd":"status"}`, `{"cmd":"start"}`, `{"cmd":"stop"}`, `{"cmd":"presence","code":"busy"}`,
`{"cmd":"browser","action":"open"|"focus"|"close"}`, `{"cmd":"refresh"}`, `{"cmd":"watch"}`.

Replies: `{"ok":true,"state":<State>}` or `{"ok":false,"error":"<message>"}`. `start`, `stop` and `presence`
reply right after the write and the browser action; the follow-up refresh arrives via `watch`. `watch` replies
with one bare `<State>` line now, on every change and at least every 60 s. `workmode watch` prints those lines
and, while the daemon is unreachable, `{"daemon_running":false}` once per failed (re)connect, retrying every 2 s.

State:

```json
{"daemon_running":true,"checked_in":true,"checkin_since":1764486720,"checkin_text":"Remote In",
 "checkin_allowed":true,"attendance_writes":true,"last_checkout":null,"presence":{"code":"available","message":"Available"},
 "hours":{"today_secs":20520,"week_secs":83520,"daily_target_secs":28800,"weekly_target_secs":144000,"workday":true},
 "browser_running":true,"last_sync":1764507240,"rate_limited_until":null,"error":null}
```

`presence` and `last_sync` may be `null` before the first successful poll. Times are epoch seconds;
`last_checkout` is today's last check-out. `daily_target_secs` is `0` on non-workdays. While checked in,
`today_secs` and `week_secs` include the running session (counted from local midnight at most). `error` is
`{"kind":K,"message":M}` with K one of `auth`, `rate_limited`, `checkin_not_allowed`, `network`, `api`.

Notifications come from the daemon only, with the app name `Work mode`.

## Development

```
nix develop -c cargo test     # all Zoho traffic goes to a local mock server
nix build                     # result/bin/workmode
```
