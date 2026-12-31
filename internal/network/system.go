package network

import (
	"strings"

	"github.com/shirou/gopsutil/v3/net"
)

func (c *Collector) getConnections() ([]ConnectionInfo, error) {
	conns, err := net.Connections("all")
	if err != nil {
		return nil, err
	}

	var connections []ConnectionInfo
	for _, conn := range conns {
		connections = append(connections, ConnectionInfo{
			Protocol:   protocolToString(conn.Type),
			LocalIP:    conn.Laddr.IP,
			LocalPort:  uint32(conn.Laddr.Port),
			RemoteIP:   conn.Raddr.IP,
			RemotePort: uint32(conn.Raddr.Port),
			State:      conn.Status,
			PID:        conn.Pid,
		})
	}

	return connections, nil
}

func (c *Collector) getInterfaceStats() ([]InterfaceStats, error) {
	stats, err := net.IOCounters(true)
	if err != nil {
		return nil, err
	}

	var interfaceStats []InterfaceStats
	for _, stat := range stats {
		interfaceStats = append(interfaceStats, InterfaceStats{
			Name:        stat.Name,
			BytesSent:   stat.BytesSent,
			BytesRecv:   stat.BytesRecv,
			PacketsSent: stat.PacketsSent,
			PacketsRecv: stat.PacketsRecv,
			ErrorsIn:    stat.Errin,
			ErrorsOut:   stat.Errout,
			DropIn:      stat.Dropin,
			DropOut:     stat.Dropout,
		})
	}

	return interfaceStats, nil
}

func isNetworkInterface(name string) bool {
	networkPrefixes := []string{
		"eth", "en", "wl", "ww", "wlan", "veth", "docker",
		"br-", "bond", "tun", "tap", "vmnet",
	}

	skipPrefixes := []string{
		"bluetooth", "dbus", "lo", "ham", "vmnet",
		"docker", "veth", "br-",
	}

	for _, prefix := range skipPrefixes {
		if strings.HasPrefix(name, prefix) {
			return false
		}
	}

	for _, prefix := range networkPrefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}

	return false
}

func protocolToString(p uint32) string {
	switch p {
	case 1:
		return "tcp"
	case 2:
		return "udp"
	case 3:
		return "tcp6"
	case 4:
		return "udp6"
	default:
		return "unknown"
	}
}
