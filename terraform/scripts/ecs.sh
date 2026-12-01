#!/bin/bash
set -e

# --- Swap setup ---
SWAPFILE=/swapfile
SWAPSIZE=256G   # swap size (adjust as needed)

# create swap file
fallocate -l $SWAPSIZE $SWAPFILE
chmod 600 $SWAPFILE
mkswap $SWAPFILE
swapon $SWAPFILE

# persist swap across reboots
echo "$SWAPFILE swap swap defaults 0 0" >> /etc/fstab

# --- Hold the instance out of ECS until boot-time setup has finished ---
# NGAP SSM associations (notably PIV-IDM-Setup, a FreeIPA client install) start
# ~30 s after boot and run up to ~2 min, reloading systemd and SELinux policy.
# A task placed on the instance during that window is killed (exit 137, no
# reason). The agent only registers once started, and ecs.service is ordered
# After=cloud-final.service (verified on a live instance), so simply not
# finishing this script keeps the instance out of the cluster.
#
# Do NOT run `systemctl start ecs` (or wait on it) from here: its job waits for
# cloud-final, which waits for this script, which deadlocks the instance. Do not
# `systemctl stop ecs` either; that would cancel the queued boot-time start job.
# (Plain $var only: this file is a Terraform template.)

# Floor: lets the associations start and finish (observed end: ~150 s uptime).
sleep 240

# Then wait out any setup still running, capped so a stuck process can't block
# the instance from ever joining the cluster.
waited=0
while pgrep -f 'install_idm_client|ipa-client-install' >/dev/null || pgrep -x 'dnf|rpm' >/dev/null; do
  if [ "$waited" -ge 360 ]; then
    echo "boot-time setup still running after 360 s extra; registering anyway"
    break
  fi
  sleep 5
  waited=$((waited + 5))
done

# --- ECS agent bootstrap ---
echo "ECS_CLUSTER=${ecs_cluster}" > /etc/ecs/ecs.config
# ecs.service starts by itself once this script (cloud-final) completes.
