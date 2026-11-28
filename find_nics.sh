#!/bin/bash
for i in $(ls /sys/class/net); do
  if ethtool -i $i 2>/dev/null | grep -q mlx5; then
    echo "$i pci=$(ethtool -i $i | awk '/bus-info/{print $2}') \
mac=$(cat /sys/class/net/$i/address) \
numa=$(cat /sys/class/net/$i/device/numa_node) \
ip=$(ip -br -4 addr show $i | awk '{print $3}')"
  fi
done
