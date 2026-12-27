#!/bin/bash
# Set up a Mac as the self-hosted runner for amper-debug's ios-build. See "Self-hosted Mac" in docs/amper-ci.md.
# Run as root on the Mac, in this order:
#   setup_mac_runner.sh install TOKEN_FILE  account, runner and service (deletes TOKEN_FILE)
#   setup_mac_runner.sh check               prove signing and isolation work in a launchd session like the runner's
#   setup_mac_runner.sh xcode FILE.xip      install Xcode 27.1 and the iOS platform for the runner
#   setup_mac_runner.sh remove TOKEN_FILE   unregister (needs a removal token), then delete all but Xcode
# The runner is a LaunchDaemon because svc.sh's LaunchAgent needs the account to be logged in on screen.
# ci-runner is not an admin, has no password, and is not in "staff", which can read parts of other home folders.
set -euo pipefail

RUNNER_USER=ci-runner
RUNNER_HOME=/Users/$RUNNER_USER
RUNNER_DIR=$RUNNER_HOME/actions-runner
TOOLS=/usr/local/ci-runner            # root-owned, so builds cannot change it
LABEL=com.lascade.ci-runner
PLIST=/Library/LaunchDaemons/$LABEL.plist
CHECK_LABEL=$LABEL.check
CHECK_PLIST=/Library/LaunchDaemons/$CHECK_LABEL.plist
REPO_URL=https://github.com/Lascade-Co/actions
XCODE_VERSION=27.1
XCODE_APP=/Applications/Xcode_$XCODE_VERSION.app
RUNNER_VERSION=2.339.1                # the runner updates itself after this
RUNNER_SHA=7858ee3f0b31047857e4d2a5ab1858ac57dc585152033cc3c806434376826962
YQ_VERSION=v4.55.1
YQ_SHA=62907c8dd0e5b1679716271c7f9b1e21f09678f0a2d3b02cbad27d86b3189c13
# macOS's Python 3.9 cannot unpack our cache bundles (no tarfile filter), so builds get their own.
PYTHON_RELEASE=20261215
PYTHON_VERSION=3.13.18
PYTHON_SHA=d48c41b0e03bb060c3a87e18b00e4b1947671fb0286fa6c9066e1637f40c82c8
WWDR_SHA=dcf21878c77f4198e4b4614f03d696d89c66c66008d4244e1b99161aac91601f

die() { echo "error: $*" >&2; exit 1; }
as_runner() { sudo -u "$RUNNER_USER" -H "$@"; }

fetch() { # url dest sha256
  curl -fsSL --retry 3 --retry-delay 2 --retry-all-errors --connect-timeout 10 --max-time 600 -o "$2" "$1"
  [ "$(shasum -a 256 "$2" | cut -d' ' -f1)" = "$3" ] || die "checksum mismatch: $1"
}

read_token() { # file; sets token and deletes the file
  [ -s "${1:-}" ] || die "a non-empty token file is required"
  token=$(cat "$1")
  rm -f "$1"
  [[ "$token" =~ ^[A-Za-z0-9]+$ ]] || die "the token file does not hold a runner token"
}

free_id() { # first ID from 550 that no user or group has
  local id=550 used
  used=" $( (dscl . -list /Users UniqueID; dscl . -list /Groups PrimaryGroupID) | awk '{printf "%s ", $NF}')"
  while [[ "$used" == *" $id "* ]]; do id=$((id + 1)); done
  echo "$id"
}

create_account() {
  if id "$RUNNER_USER" >/dev/null 2>&1; then echo "Account $RUNNER_USER already exists"; return; fi
  local id key
  id=$(free_id)
  dscl . -create "/Groups/$RUNNER_USER"
  dscl . -create "/Groups/$RUNNER_USER" PrimaryGroupID "$id"
  dscl . -create "/Users/$RUNNER_USER"
  for key in "UniqueID $id" "PrimaryGroupID $id" "NFSHomeDirectory $RUNNER_HOME" 'UserShell /bin/bash' \
             'RealName CI-Runner' 'IsHidden 1' 'Password *'; do
    dscl . -create "/Users/$RUNNER_USER" "${key%% *}" "${key#* }"
  done
  mkdir -p "$RUNNER_HOME/Library/Keychains" "$RUNNER_HOME/Library/Preferences" "$RUNNER_HOME/Library/Logs"
  chown -R "$RUNNER_USER:$RUNNER_USER" "$RUNNER_HOME"
  chmod 700 "$RUNNER_HOME"
  echo "Created $RUNNER_USER (ID $id)"
}

write_plist() { # path label program log keep-alive
  cat > "$1" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>$2</string>
  <key>ProgramArguments</key><array><string>/bin/bash</string><string>$3</string></array>
  <key>UserName</key><string>$RUNNER_USER</string>
  <key>GroupName</key><string>$RUNNER_USER</string>
  <key>WorkingDirectory</key><string>$(dirname "$3")</string>
  <key>EnvironmentVariables</key>
  <dict>
    <key>HOME</key><string>$RUNNER_HOME</string>
    <key>USER</key><string>$RUNNER_USER</string>
    <key>LOGNAME</key><string>$RUNNER_USER</string>
    <key>ACTIONS_RUNNER_SVC</key><string>1</string>
  </dict>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><$5/>
  <key>SessionCreate</key><true/>
  <key>ProcessType</key><string>Interactive</string>
  <key>StandardOutPath</key><string>$4</string>
  <key>StandardErrorPath</key><string>$4</string>
</dict>
</plist>
PLIST
  chown root:wheel "$1"
  chmod 644 "$1"
  plutil -lint -s "$1"
}

install_tools() {
  mkdir -p "$TOOLS/bin"
  fetch "https://github.com/mikefarah/yq/releases/download/$YQ_VERSION/yq_darwin_arm64" "$work/yq" "$YQ_SHA"
  install -m 0755 "$work/yq" "$TOOLS/bin/yq"
  fetch "https://github.com/astral-sh/python-build-standalone/releases/download/$PYTHON_RELEASE/cpython-$PYTHON_VERSION%2B$PYTHON_RELEASE-aarch64-apple-darwin-install_only_stripped.tar.gz" \
    "$work/python.tar.gz" "$PYTHON_SHA"
  rm -rf "$TOOLS/python"
  tar -xzf "$work/python.tar.gz" -C "$TOOLS"
  # A killed job skips its cleanup, and the next import then fails because signing_temp already exists.
  cat > "$TOOLS/job-started.sh" <<'HOOK'
#!/bin/bash
security delete-keychain signing_temp.keychain >/dev/null 2>&1
rm -rf "$HOME/Library/Developer/Xcode/UserData/Provisioning Profiles"
exit 0
HOOK
  chmod 755 "$TOOLS" "$TOOLS/bin" "$TOOLS/job-started.sh"
  chown -R root:wheel "$TOOLS"
}

cmd_install() {
  read_token "${1:-}"
  [ ! -e "$RUNNER_DIR/.runner" ] || die "a runner is already set up in $RUNNER_DIR; use remove first"
  create_account
  install_tools
  fetch "https://github.com/actions/runner/releases/download/v$RUNNER_VERSION/actions-runner-osx-arm64-$RUNNER_VERSION.tar.gz" \
    "$work/runner.tar.gz" "$RUNNER_SHA"
  as_runner mkdir -p "$RUNNER_DIR"
  as_runner tar -xzf - -C "$RUNNER_DIR" < "$work/runner.tar.gz"
  # The token goes through stdin and the environment, never argv. No default labels, so `self-hosted` cannot match.
  # shellcheck disable=SC2016
  printf '%s\n' "$token" | as_runner /bin/bash -c '
    IFS= read -r ACTIONS_RUNNER_INPUT_TOKEN; export ACTIONS_RUNNER_INPUT_TOKEN
    cd "$1" && ./config.sh --unattended --url "$2" --name secondary-mac --no-default-labels --labels amper-ios --work _work
  ' _ "$RUNNER_DIR" "$REPO_URL"
  as_runner cp "$RUNNER_DIR/bin/runsvc.sh" "$RUNNER_DIR/runsvc.sh"
  printf '%s\n' "$TOOLS/bin:$TOOLS/python/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin" | as_runner tee "$RUNNER_DIR/.path" >/dev/null
  printf '%s\n' LANG=en_US.UTF-8 "DEVELOPER_DIR=$XCODE_APP/Contents/Developer" \
    "ACTIONS_RUNNER_HOOK_JOB_STARTED=$TOOLS/job-started.sh" | as_runner tee "$RUNNER_DIR/.env" >/dev/null
  write_plist "$PLIST" "$LABEL" "$RUNNER_DIR/runsvc.sh" "$RUNNER_HOME/Library/Logs/runner.log" true
  launchctl bootstrap system "$PLIST"
  echo "Runner service started. Next: check, then xcode."
}

cmd_check() {
  id "$RUNNER_USER" >/dev/null 2>&1 || die "run install first"
  local dir=$RUNNER_HOME/check home groups state
  rm -rf "$dir"
  as_runner mkdir -m 700 "$dir"
  trap 'launchctl bootout "system/$CHECK_LABEL" 2>/dev/null || true; rm -rf "$CHECK_PLIST" "$RUNNER_HOME/check" "$work"' EXIT
  as_runner tee "$dir/check.sh" >/dev/null <<'CHECK'
#!/bin/bash
# The same keychain steps as apple-actions/import-codesign-certs, with a throwaway self-signed certificate.
cd "$(dirname "$0")" || exit 1
trap 'rc=$?; security delete-keychain signing_check.keychain; echo "$rc" > result' EXIT
set -euxo pipefail
printf '[req]\ndistinguished_name=d\nx509_extensions=e\nprompt=no\n[d]\nCN=signing check\n[e]\nbasicConstraints=critical,CA:false\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=critical,codeSigning\n' > c.cnf
/usr/bin/openssl req -x509 -newkey rsa:2048 -nodes -days 2 -config c.cnf -keyout k.pem -out c.pem
/usr/bin/openssl pkcs12 -export -inkey k.pem -in c.pem -out c.p12 -passout pass:check
security create-keychain -p check signing_check.keychain
security set-keychain-settings -lut 600 signing_check.keychain
security unlock-keychain -p check signing_check.keychain
security import c.p12 -k signing_check.keychain -f pkcs12 -T /usr/bin/codesign -T /usr/bin/security -P check
security set-key-partition-list -S apple-tool:,apple: -k check signing_check.keychain >/dev/null
security list-keychains -d user -s signing_check.keychain login.keychain
hash=$(security find-identity -p codesigning signing_check.keychain | awk '/signing check/{print $2; exit}')
cp /bin/echo probe
codesign --force --sign "$hash" probe
codesign -dvv probe 2>&1 | grep 'Authority=signing check'
CHECK
  write_plist "$CHECK_PLIST" "$CHECK_LABEL" "$dir/check.sh" "$dir/log" false
  launchctl bootstrap system "$CHECK_PLIST"
  for _ in $(seq 1 60); do [ ! -s "$dir/result" ] || break; sleep 1; done
  if [ "$(cat "$dir/result" 2>/dev/null)" != 0 ]; then cat "$dir/log" >&2 || true; die "signing failed in the launchd session"; fi
  echo "ok: signing works in the launchd session"
  groups=" $(as_runner id -Gn) "
  case "$groups" in *' staff '* | *' admin '*) die "$RUNNER_USER is in staff or admin" ;; esac
  for home in /Users/*; do
    case "$home" in "$RUNNER_HOME" | /Users/Shared) continue ;; esac
    if as_runner ls "$home" >/dev/null 2>&1; then die "$RUNNER_USER can list $home"; fi
  done
  echo "ok: $RUNNER_USER cannot list other home folders"
  state=$(launchctl print "system/$LABEL")
  [[ "$state" == *'state = running'* ]] || die "the runner service is not running; see $RUNNER_HOME/Library/Logs/runner.log"
  echo "ok: the runner service is running"
}

cmd_xcode() {
  local xip=${1:-} dev=$XCODE_APP/Contents/Developer found certs
  if [ ! -d "$XCODE_APP" ]; then
    [ -s "$xip" ] || die "pass the Xcode $XCODE_VERSION .xip"
    # Expand next to /Applications so the move is a rename. xip checks Apple's signature.
    xwork=$(mktemp -d /Applications/.xcode-install.XXXXXX)
    trap 'rm -rf "$xwork" "$work"' EXIT
    (cd "$xwork" && xip --expand "$xip")
    found=$(/usr/libexec/PlistBuddy -c 'Print :CFBundleShortVersionString' "$xwork/Xcode.app/Contents/Info.plist")
    [ "$found" = "$XCODE_VERSION" ] || die "that is Xcode $found, not $XCODE_VERSION"
    mv "$xwork/Xcode.app" "$XCODE_APP"
  fi
  # DEVELOPER_DIR only: the Mac's global xcode-select setting stays as it is.
  export DEVELOPER_DIR=$dev
  xcodebuild -license accept
  xcodebuild -runFirstLaunch
  xcodebuild -downloadPlatform iOS
  fetch https://www.apple.com/certificateauthority/AppleWWDRCAG3.cer "$work/wwdr.cer" "$WWDR_SHA"
  security add-certificates -k /Library/Keychains/System.keychain "$work/wwdr.cer" || true  # fails if already there
  certs=$(security find-certificate -Z -a /Library/Keychains/System.keychain | tr '[:upper:]' '[:lower:]')
  [[ "$certs" == *"$WWDR_SHA"* ]] || die "Apple's WWDR G3 certificate is missing"
  as_runner env DEVELOPER_DIR="$dev" xcodebuild -version
  as_runner env DEVELOPER_DIR="$dev" xcrun --sdk iphoneos --show-sdk-version
}

cmd_remove() {
  read_token "${1:-}"
  launchctl bootout "system/$LABEL" 2>/dev/null || true
  # shellcheck disable=SC2016
  printf '%s\n' "$token" | as_runner /bin/bash -c '
    IFS= read -r ACTIONS_RUNNER_INPUT_TOKEN; export ACTIONS_RUNNER_INPUT_TOKEN; cd "$1" && ./config.sh remove' _ "$RUNNER_DIR"
  rm -rf "$PLIST" "$TOOLS" "$RUNNER_HOME"
  dscl . -delete "/Users/$RUNNER_USER"
  dscl . -delete "/Groups/$RUNNER_USER"
  echo "Removed. $XCODE_APP is still installed."
}

[ "$(id -u)" = 0 ] || die "run with sudo"
[ "$(uname -sm)" = 'Darwin arm64' ] || die "Apple silicon Mac required"
arg=${2:-}
[ -z "$arg" ] || case "$arg" in /*) ;; *) arg=$PWD/$arg ;; esac
cd /
work=$(mktemp -d /tmp/ci-runner-setup.XXXXXX)
trap 'rm -rf "$work"' EXIT
case "${1:-}" in
  install | check | xcode | remove) "cmd_$1" "$arg" ;;
  *) die "usage: $0 install TOKEN_FILE | check | xcode FILE.xip | remove TOKEN_FILE" ;;
esac
