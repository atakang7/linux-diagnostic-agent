package network

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/gopacket"
	"github.com/google/gopacket/layers"
)

// processPacket decodes a captured packet and queues it in Redis for batching.
func (c *Collector) processPacket(ctx context.Context, packet gopacket.Packet) error {
	packetInfo, ok := parsePacket(packet)
	if !ok {
		return nil
	}

	data, err := json.Marshal(packetInfo)
	if err != nil {
		return fmt.Errorf("failed to marshal packet info: %w", err)
	}

	// Store raw packet in the packet queue
	pipe := c.redisClient.Pipeline()
	pipe.LPush(ctx, packetQueue, data)
	pipe.LTrim(ctx, packetQueue, 0, maxQueueLength-1)
	_, err = pipe.Exec(ctx)

	return err
}

// parsePacket extracts IPv4 transport details. It reports false for
// non-IPv4 packets, which are ignored.
func parsePacket(packet gopacket.Packet) (PacketInfo, bool) {
	ipLayer := packet.Layer(layers.LayerTypeIPv4)
	if ipLayer == nil {
		return PacketInfo{}, false
	}

	ip, _ := ipLayer.(*layers.IPv4)
	packetInfo := PacketInfo{
		Timestamp: time.Now(),
		Length:    len(packet.Data()),
		Protocol:  ip.Protocol.String(),
		SrcIP:     ip.SrcIP.String(),
		DstIP:     ip.DstIP.String(),
	}

	// Set default payload size
	packetInfo.PayloadSize = 0
	if appLayer := packet.ApplicationLayer(); appLayer != nil {
		packetInfo.PayloadSize = len(appLayer.Payload())
	}

	if tcpLayer := packet.Layer(layers.LayerTypeTCP); tcpLayer != nil {
		tcp, _ := tcpLayer.(*layers.TCP)
		packetInfo.SrcPort = uint16(tcp.SrcPort)
		packetInfo.DstPort = uint16(tcp.DstPort)
		packetInfo.TCPFlags = fmt.Sprintf("SYN:%t ACK:%t FIN:%t RST:%t",
			tcp.SYN, tcp.ACK, tcp.FIN, tcp.RST)
	}

	if udpLayer := packet.Layer(layers.LayerTypeUDP); udpLayer != nil {
		udp, _ := udpLayer.(*layers.UDP)
		packetInfo.SrcPort = uint16(udp.SrcPort)
		packetInfo.DstPort = uint16(udp.DstPort)
	}

	if icmpLayer := packet.Layer(layers.LayerTypeICMPv4); icmpLayer != nil {
		icmp, _ := icmpLayer.(*layers.ICMPv4)
		packetInfo.ICMPType = uint8(icmp.TypeCode >> 8)
	}

	return packetInfo, true
}
