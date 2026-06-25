// Consumer Group のサンプルです。
// 本番環境で推奨される方式です。
// 複数インスタンスで起動するとパーティションが自動的に分散されます。
package main

import (
	"context"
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

	// オフセットの初期位置（グループ初回起動時）
	// sarama.OffsetNewest: 新着メッセージのみ
	// sarama.OffsetOldest: 最初から全件
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest

	// オフセットの自動コミット（デフォルトはtrue）
	cfg.Consumer.Offsets.AutoCommit.Enable = true

	consumerGroup, err := sarama.NewConsumerGroup(config.Brokers, config.GroupID, cfg)
	if err != nil {
		log.Fatalf("ConsumerGroupの作成に失敗しました: %v", err)
	}
	defer func() {
		if err := consumerGroup.Close(); err != nil {
			log.Printf("ConsumerGroupのクローズに失敗しました: %v", err)
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())

	// エラーを別goroutineで監視する
	go func() {
		for err := range consumerGroup.Errors() {
			log.Printf("ConsumerGroupエラー: %v", err)
		}
	}()

	// Ctrl+C でグレースフルシャットダウン
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("シャットダウンします...")
		cancel()
	}()

	handler := &ConsumerGroupHandler{}

	fmt.Printf("Consumer Group起動 (topic=%s, group=%s)\n", config.Topic, config.GroupID)
	fmt.Println("終了するには Ctrl+C を押してください")

	topics := []string{config.Topic}
	for {
		// Consume はリバランス発生時に自動的に再呼び出しが必要
		if err := consumerGroup.Consume(ctx, topics, handler); err != nil {
			log.Printf("Consumeエラー: %v", err)
		}
		if ctx.Err() != nil {
			return
		}
	}
}

// ConsumerGroupHandler は sarama.ConsumerGroupHandler インターフェースの実装です。
type ConsumerGroupHandler struct{}

// Setup はセッション開始時（リバランス後）に呼ばれます。
func (h *ConsumerGroupHandler) Setup(session sarama.ConsumerGroupSession) error {
	fmt.Printf("Setup: memberID=%s, claims=%v\n", session.MemberID(), session.Claims())
	return nil
}

// Cleanup はセッション終了時（リバランス前）に呼ばれます。
func (h *ConsumerGroupHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	fmt.Println("Cleanup: セッション終了")
	return nil
}

// ConsumeClaim はパーティションごとにメッセージを処理します。
func (h *ConsumerGroupHandler) ConsumeClaim(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
) error {
	for msg := range claim.Messages() {
		fmt.Printf(
			"受信: partition=%d, offset=%d, key=%s, value=%s\n",
			msg.Partition,
			msg.Offset,
			string(msg.Key),
			string(msg.Value),
		)

		// 処理が完了したらオフセットをマークする
		// AutoCommit.Enable=true の場合、定期的に自動コミットされる
		session.MarkMessage(msg, "")
	}
	return nil
}
