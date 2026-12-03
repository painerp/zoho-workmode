# workmode

One daemon that is the only Zoho client on the machine. It polls the Zoho Cliq check-in state, the Cliq
presence and the Zoho People attendance, opens and closes a dedicated LibreWolf work profile, and sends desktop
notifications for changes made elsewhere (phone, web). Bars, keybinds and scripts read its state over a Unix
socket instead of calling Zoho themselves, so the Zoho rate limits are spent once.

```
workmode daemon --config <path>        # the daemon (systemd user service)
workmode status [--json]               # current state
workmode start | stop                  # check in + open the work browser / check out (+ close it once today reached the daily target)
workmode presence <code>               # available, busy, away, dnd, invisible
workmode browser open|focus|close
workmode browser open-url <url>        # a new tab in the work browser (starts it if needed)
workmode mail-settings --count on|off --notify on|off
workmode tailnet on|off                # the work tailnet by hand (until the next check-in/check-out)
workmode tailnet is-work <host>        # exit 0 if <host> is a work host for SSH (file only, prints nothing)
workmode tailnet nc <host> <port>      # stdin/stdout through the work tailnet gate (ssh ProxyCommand)
workmode refresh                       # poll Zoho now
workmode watch                         # state as JSON lines, now and on every change
workmode auth --region eu --client-id ID <grant-code>
workmode raw <me|status|statuses|attendance> --config <path>
workmode raw report <YYYY-MM-DD> <YYYY-MM-DD> --config <path>
workmode raw mail --config <path>      # mailflow's unread-counts and unread INBOX list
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

work_units = ["bitwarden-work.service"]   # optional, default []; see below

[presence_messages]               # optional; the text of each Cliq status, defaults below
available = "Verfügbar"
busy = "Beschäftigt"
away = "Abwesend"
dnd = "Nicht stören"
invisible = "Unsichtbar"

[mail]                            # optional; absent = no mail. All four keys required.
url = "https://mailflow.example.com"
token_file = "/run/agenix/workmode-mailflow-token"   # a mailflow API token, scope `read`
count = true                      # default for "Mail count in the bar"
notify = true                     # default for "Mail notifications"
```

**Mail** comes from [mailflow](https://github.com/maathimself/mailflow) with a read-only API token: the daemon only
sends `GET /api/mail/unread-counts` (the unread `total` of All Inboxes) and, while notifications are on,
`GET /api/mail/messages?folder=INBOX&unreadOnly=true&limit=20`. It polls every 60 s while `count || notify`, and
not at all while both are off. The first poll after a start, or after notifications get turned on, only records
what is there; afterwards every mail id not seen before is announced once, except unread mail older than the oldest item of a
full previous list (older backlog sliding into the 20-item window as newer mail gets read; so a delivery delayed
past that point is never announced): one new mail as sender / subject,
several in one poll as "N new mails" with the first senders. Clicking such a notification opens mailflow in the
work browser. `mail-settings` (the plugin's settings) applies at once and lasts until the daemon restarts; until a
client sends it, `count`/`notify` from the config apply. An unreadable `token_file` shows as a mail `auth` error.

```toml
[tailnet]                         # optional; absent = no work tailnet, no gate. Both keys required.
unit = "tailscale-work.service"   # the systemd user unit of a userspace work tailscaled
socket = "tailscale-work/tailscaled.sock"   # its LocalAPI socket; relative = under $XDG_RUNTIME_DIR
```

**Work tailnet.** A second tailscaled for the work tailnet (userspace networking, no TUN, routes or DNS changes;
no SOCKS/HTTP listener of its own) runs as a user unit next to the personal (system) one. The daemon starts it on
every check-in (also the first one it sees after its own start, from the phone included) and stops it on every
check-out; after each start it runs `tailscale --socket <sock> set --shields-up` (no inbound connections; if that
fails the unit is stopped again). `tailnet on|off` overrides this until the next check-in/check-out or daemon
restart.

All work traffic goes through a SOCKS5 gate in the daemon on `127.0.0.1:1055`. It forwards a connection only while
the work tailscaled is `Running` and the target is a work peer or a work Tailscale Service (short name, full
`*.ts.net` name or tailnet IP), dialling its Tailscale IP (100.64.0.0/10, fd7a:115c:a1e0::/48 only) through the work
tailscaled's LocalAPI (`/localapi/v0/dial`). Everything else is refused: never a fallback to the host (personal)
network, also not when tailscaled itself answers "dial it yourself". The snapshot behind it is refreshed every 2 s. Only
`*.ts.net` names count. If `127.0.0.1:1055` is already taken, the daemon does not start (whatever holds it would get
the work traffic).

- SSH and git over SSH: in the system ssh config, `Match exec "workmode tailnet is-work %h"` with
  `ProxyCommand workmode tailnet nc %h %p`. `is-work` reads only `$XDG_STATE_HOME/workmode/work-hosts`
  (default `~/.local/state/…`; one work name or IP per line, kept while the tailnet is down), never the daemon, and
  prints nothing; a name the personal tailnet also knows goes personal. Services work by their short name:
  `ssh git`, `git clone git@git:org/repo.git`. Use `workmode tailnet nc`, not `tailscale nc`: the latter dials
  non-tailnet addresses directly.
- The work browser's profile gets a static PAC (`work.pac`, written before each launch): plain names, `*.ts.net`
  names and Tailscale address literals go to the gate, everything else (mailflow too) direct; plus HTTPS-Only off and
  `browser.fixup.domainwhitelist.<name>` for the known work short names. With the work tailnet configured, `start`
  opens the work browser once the work tailnet is `Running` (at most 20 s later). Without `[tailnet]` the profile's
  proxy is reset.

`work_units` (systemd user units, e.g. a second Bitwarden Desktop for the work SSH agent) are started with
`systemctl --user start` on every check-in, wherever it is seen first (`start`, the phone, or the first poll after
the daemon's own start), and stopped at every check-out (`stop` or the phone) once today's hours reached the daily
target, like the work browser: after a lunch-break check-out they keep running, and a refused check-out stops
nothing. A failure notifies once (error kind `units`) and blocks nothing.

`presence <code>` sends one `POST /api/v2/statuses` with the code and `presence_messages[code]`: that sets both
Cliq's light and the text, and Zoho reuses the saved status with that text (`PUT statuses/{id}/set` would switch only
the text). Only the five codes are allowed as keys; missing ones keep their default. The other way round, the
state's `presence.code` is Zoho's `code` as sent (the light, whatever the text: green with "Bei der Arbeit" is
`available`), and `presence.message` is Zoho's text as sent.

The daemon polls check-in state and presence every `poll_interval`, attendance every 15 minutes, after every
check-in/out and on startup, and once right after every command. Today's hours come from People's attendance
entries (no date, your own data), the week's earlier days and the last check-out before today from one attendance report of the last 14 days,
fetched once per day. After an HTTP 429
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
`{"cmd":"browser","action":"open"|"focus"|"close"}`, `{"cmd":"browser","action":"open_url","url":"https://…"}`
(`url` only for `open_url`, http(s) only), `{"cmd":"mail_settings","count":bool,"notify":bool}` (ignored without
`[mail]`), `{"cmd":"tailnet","action":"on"|"off"}` (published before the reply), `{"cmd":"refresh"}`,
`{"cmd":"watch"}`.

Replies: `{"ok":true,"state":<State>}` or `{"ok":false,"error":"<message>"}`. `start`, `stop` and `presence`
reply right after the write and the browser action; the follow-up refresh arrives via `watch`. `watch` replies
with one bare `<State>` line now, on every change and at least every 60 s. `workmode watch` prints those lines
and, while the daemon is unreachable, `{"daemon_running":false}` once per failed (re)connect, retrying every 2 s.

State:

```json
{"daemon_running":true,"checked_in":true,"checkin_since":1764486720,"checkin_text":"Remote In",
 "checkin_allowed":true,"attendance_writes":true,"last_checkout":null,"presence":{"code":"available","message":"Available"},
 "hours":{"today_secs":20520,"week_secs":83520,"daily_target_secs":28800,"weekly_target_secs":144000,"workday":true},
 "browser_running":true,"last_sync":1764507240,"rate_limited_until":null,"error":null,
 "mail":{"enabled":true,"count":true,"notify":true,"url":"https://mailflow.example.com","unread":5,
         "last_check":1764507230,"error":null},
 "tailnet":{"active":true,"backend":"Running","manual":false,"error":null}}
```

`presence` and `last_sync` may be `null` before the first successful poll. Times are epoch seconds;
`last_checkout` is the latest check-out of today and the last 14 days (`null` if none). `daily_target_secs` is `0` on non-workdays. While checked in,
`today_secs` and `week_secs` include the running session (counted from local midnight at most). `error` is
`{"kind":K,"message":M}` with K one of `auth`, `rate_limited`, `checkin_not_allowed`, `network`, `api`, `units`.
`mail` is `null` without a `[mail]` table; `enabled` = `count || notify`; `unread` and `last_check` are `null`
until the first successful poll; `mail.error` has the same shape and kinds (Zoho's `error` stays separate).
`tailnet` is `null` without a `[tailnet]` table; `active` is the switch (what work mode or `tailnet on|off` wants,
set at once), `backend` what the work tailscaled reports (`Running`, `NeedsLogin`, `NeedsMachineAuth`, `Starting`,
`Stopped`; `null` while its unit is not running), `manual` whether `tailnet on|off` set it, `error` (kind
`tailnet`) when a start or stop failed.

Notifications come from the daemon only, with the app name `Work mode`.

## Development

```
nix develop -c cargo test     # all Zoho traffic goes to a local mock server
nix build                     # result/bin/workmode
```
