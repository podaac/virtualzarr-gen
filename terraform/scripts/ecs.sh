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

# 1) Wait for the IDM setup script to start (normally ~30 s after boot), but
#    not forever: the association may not run on every instance.
seen=0
waited=0
while [ "$waited" -lt 90 ]; do
  if pgrep -f 'install_idm_client' >/dev/null; then
    seen=1
    break
  fi
  sleep 3
  waited=$((waited + 3))
done

# 2) Wait until the setup (and any package-manager work) is done, and has stayed
#    done for 15 s in a row (a reload can follow the last process exiting).
#    Capped so a stuck process can't keep the instance out of the cluster.
quiet=0
waited=0
while [ "$quiet" -lt 15 ]; do
  if pgrep -f 'install_idm_client|ipa-client-install' >/dev/null || pgrep -x 'dnf|rpm' >/dev/null; then
    quiet=0
  else
    quiet=$((quiet + 3))
  fi
  if [ "$waited" -ge 300 ]; then
    echo "boot-time setup still running after 300 s; registering anyway"
    break
  fi
  sleep 3
  waited=$((waited + 3))
done
echo "boot-time setup wait done: setup seen=$seen, waited=$waited s after it started"

# --- ECS agent bootstrap ---
echo "ECS_CLUSTER=${ecs_cluster}" > /etc/ecs/ecs.config
# ecs.service starts by itself once this script (cloud-final) completes.
