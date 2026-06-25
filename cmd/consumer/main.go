// Consumer のサンプルです（パーティション直接指定）。
// Consumer Groupを使わない、シンプルな受信方法です。
// 特定のパーティション・オフセットから読みたい場合に適しています。
package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/IBM/sarama"

	"sarama_sample/internal/config"
)

func main() {
	cfg := config.NewSaramaConfig()

	consumer, err := sarama.NewConsumer(config.Brokers, cfg)
	if err != nil {
		log.Fatalf("Consumerの作成に失敗しました: %v", err)
	}
	defer func() {
		if err := consumer.Close(); err != nil {
			log.Printf("Consumerのクローズに失敗しました: %v", err)
		}
	}()

	// パーティション0の最新メッセージから受信する
	// sarama.OffsetNewest: 新着メッセージのみ受信
	// sarama.OffsetOldest: 最初から全メッセージを受信
	partitionConsumer, err := consumer.ConsumePartition(config.Topic, 0, sarama.OffsetOldest)
	if err != nil {
		log.Fatalf("PartitionConsumerの作成に失敗しました: %v", err)
	}
	defer func() {
		if err := partitionConsumer.Close(); err != nil {
			log.Printf("PartitionConsumerのクローズに失敗しました: %v", err)
		}
	}()

	// Ctrl+C でグレースフルシャットダウン
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	fmt.Printf("メッセージの受信を開始します (topic=%s, partition=0)\n", config.Topic)
	fmt.Println("終了するには Ctrl+C を押してください")

	for {
		select {
		case msg := <-partitionConsumer.Messages():
			fmt.Printf(
				"受信: partition=%d, offset=%d, key=%s, value=%s\n",
				msg.Partition,
				msg.Offset,
				string(msg.Key),
				string(msg.Value),
			)
		case err := <-partitionConsumer.Errors():
			log.Printf("エラー: %v", err)
		case <-sigCh:
			fmt.Println("シャットダウンします...")
			return
		}
	}
}
