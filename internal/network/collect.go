// internal/network/collect.go
package network

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/google/gopacket"
	"github.com/google/gopacket/pcap"
)

const (
	packetQueue    = "network:packets:queue" // Raw packets waiting to be processed
	batchSize      = 1000
	maxQueueLength = 10000
)

type Collector struct {
	redisClient   *redis.Client
	metrics       chan NetworkMetrics
	interfaces    []string
	lastProcessed time.Time
	statsInterval time.Duration
}

func New(redisAddr string) (*Collector, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr: redisAddr,
		DB:   0,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("redis connection failed: %w", err)
	}

	interfaces, err := pcap.FindAllDevs()
	if err != nil {
		return nil, fmt.Errorf("failed to get interfaces: %w", err)
	}

	var ifaceNames []string
	for _, iface := range interfaces {
		if isNetworkInterface(iface.Name) {
			ifaceNames = append(ifaceNames, iface.Name)
		}
	}

	return &Collector{
		redisClient:   rdb,
		metrics:       make(chan NetworkMetrics, 100),
		interfaces:    ifaceNames,
		lastProcessed: time.Now(),
		statsInterval: 5 * time.Second,
	}, nil
}

func (c *Collector) Close() error {
	return c.redisClient.Close()
}

func (c *Collector) Start(ctx context.Context) {
	log.Println("Starting network collector...")
	var wg sync.WaitGroup
	for _, iface := range c.interfaces {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			c.capturePackets(ctx, name)
		}(iface)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		c.startBatchProcessor(ctx)
	}()
	<-ctx.Done()
	wg.Wait()
}

func (c *Collector) capturePackets(ctx context.Context, iface string) {
	handle, err := pcap.OpenLive(iface, 1600, false, 500*time.Millisecond)
	if err != nil {
		log.Printf("Failed to open interface %s: %v", iface, err)
		return
	}
	defer handle.Close()

	err = handle.SetBPFFilter("tcp or udp or icmp")
	if err != nil {
		log.Printf("Failed to set BPF filter on %s: %v", iface, err)
	}

	packetSource := gopacket.NewPacketSource(handle, handle.LinkType())
	for {
		select {
		case <-ctx.Done():
			return
		case packet, ok := <-packetSource.Packets():
			if !ok {
				return
			}
			if packet != nil {
				if err := c.processPacket(ctx, packet); err != nil {
					log.Printf("Failed to process packet: %v", err)
				}
			}
		}
	}
}

func (c *Collector) startBatchProcessor(ctx context.Context) {
	log.Println("Starting batch processor...")
	for {
		select {
		case <-ctx.Done():
			return
		default:
			if err := c.processNextBatch(ctx); err != nil {
				if err != redis.Nil {
					log.Printf("Batch processing error: %v", err)
					select {
					case <-ctx.Done():
						return
					case <-time.After(time.Second):
					}
				}
			}
		}
	}
}

func (c *Collector) processNextBatch(ctx context.Context) error {
	// Atomically get and remove a batch of packets
	var packets []PacketInfo

	// Use RPOP for atomic removal of processed packets
	results, err := c.redisClient.LPopCount(ctx, packetQueue, batchSize).Result()
	if err == redis.Nil || len(results) == 0 {
		time.Sleep(100 * time.Millisecond) // Prevent tight loop when no packets
		return redis.Nil
	}
	if err != nil {
		return fmt.Errorf("failed to pop packets: %w", err)
	}

	// Process the batch
	for _, result := range results {
		var packet PacketInfo
		if err := json.Unmarshal([]byte(result), &packet); err != nil {
			log.Printf("Failed to unmarshal packet: %v", err)
			continue
		}
		packets = append(packets, packet)
	}

	if len(packets) == 0 {
		return nil
	}

	// Collect system metrics only periodically
	var connections []ConnectionInfo
	var interfaceStats []InterfaceStats

	if time.Since(c.lastProcessed) >= c.statsInterval {
		var err error
		connections, err = c.getConnections()
		if err != nil {
			log.Printf("Failed to get connections: %v", err)
		}

		interfaceStats, err = c.getInterfaceStats()
		if err != nil {
			log.Printf("Failed to get interface stats: %v", err)
		}
		c.lastProcessed = time.Now()
	}

	metrics := NetworkMetrics{
		Timestamp:      time.Now(),
		Packets:        packets,
		Connections:    connections,
		InterfaceStats: interfaceStats,
	}

	// The agent's transport owns outgoing buffering. Do not duplicate it into
	// an unconsumed Redis list and delete it on a timer.
	select {
	case c.metrics <- metrics:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Collector) Metrics() <-chan NetworkMetrics {
	return c.metrics
}
