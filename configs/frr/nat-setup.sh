#!/bin/sh
# Full Cone NAT Setup Script for FRR Gateway
#
# Full Cone NAT allows:
# - Outbound connections from private network to internet
# - Inbound connections from any external host once port is opened by outbound traffic
#
# This is the easiest NAT type for P2P applications to traverse.

set -e

# Enable IP forwarding
echo 1 > /proc/sys/net/ipv4/ip_forward
echo 1 > /proc/sys/net/ipv4/conf/all/forwarding

# Clear existing rules
iptables -t nat -F
iptables -F FORWARD

# Auto-detect interfaces based on IP ranges
# Internet network is 10.0.0.0/24
# Home networks are 192.168.x.0/24
INTERNET_IF=""
HOME_IF=""

for iface in eth0 eth1 eth2; do
    if ip link show "$iface" >/dev/null 2>&1; then
        ip_addr=$(ip -4 addr show "$iface" 2>/dev/null | grep 'inet ' | awk '{print $2}' | cut -d'/' -f1)
        if [ -n "$ip_addr" ]; then
            case "$ip_addr" in
                10.0.0.*)
                    INTERNET_IF="$iface"
                    echo "Detected internet interface: $iface ($ip_addr)"
                    ;;
                192.168.*)
                    HOME_IF="$iface"
                    echo "Detected home interface: $iface ($ip_addr)"
                    ;;
            esac
        fi
    fi
done

if [ -z "$INTERNET_IF" ] || [ -z "$HOME_IF" ]; then
    echo "ERROR: Could not auto-detect interfaces"
    echo "  INTERNET_IF=$INTERNET_IF"
    echo "  HOME_IF=$HOME_IF"
    ip addr
    exit 1
fi

echo "Setting up Full Cone NAT: $HOME_IF -> $INTERNET_IF"

# NAT/Masquerade: Translate private IPs to gateway's public IP
iptables -t nat -A POSTROUTING -o "$INTERNET_IF" -j MASQUERADE

# Full Cone: Allow ALL forwarding in both directions
iptables -A FORWARD -i "$INTERNET_IF" -o "$HOME_IF" -j ACCEPT
iptables -A FORWARD -i "$HOME_IF" -o "$INTERNET_IF" -j ACCEPT

echo "Full Cone NAT configured successfully"
echo "  Internet interface: $INTERNET_IF"
echo "  Home interface: $HOME_IF"

# Execute the command passed to the script (typically FRR docker-start)
exec "$@"
