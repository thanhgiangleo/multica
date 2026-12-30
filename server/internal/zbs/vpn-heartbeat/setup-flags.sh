#!/bin/sh
# Writes two yes/no setup flags for the heartbeat agent, which runs unprivileged
# and cannot see home directories: a VPN profile exists, a Multica runtime is
# logged in. No file name or content leaves this script.
dir=/run/zbs-setup
umask 022
while :; do
  profile=0 login=0
  for f in /etc/openvpn/*.conf /etc/openvpn/*.ovpn /etc/openvpn/client/*.conf /etc/openvpn/client/*.ovpn \
    /var/lib/openvpn3/configs/* /etc/openvpn3/autoload/*; do
    [ -e "$f" ] && profile=1
  done
  while IFS=: read -r _ _ uid _ _ home _; do
    { [ "$uid" = 0 ] || { [ "$uid" -ge 1000 ] && [ "$uid" -lt 60000 ]; }; } && [ -d "$home" ] || continue
    if [ $profile = 0 ] && [ -n "$(find "$home" -maxdepth 4 \( -name Trash -o -name node_modules -o -name .cache \
      -o -name 'multica_workspaces*' \) -prune -o -name '*.ovpn' -print -quit 2>/dev/null)" ]; then
      profile=1
    fi
    for c in "$home"/.multica/config.json "$home"/.multica/profiles/*/config.json; do
      grep -qs '"token": *"[^"]' "$c" && grep -qs '"server_url": *"[^"]' "$c" && login=1
    done
  done </etc/passwd
  printf '%s%s' "$profile" "$login" >"$dir/flags.new" && mv "$dir/flags.new" "$dir/flags"
  sleep 30
done
